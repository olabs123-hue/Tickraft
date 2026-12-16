#!/usr/bin/env python3
"""M8 live operational probe checks on running three-node Raft + gateway."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from client_failover_test import ports, wait_for_stable_leader


def execute_probe(node_ports, gateway_port):
    cmd = [sys.executable, str(Path(__file__).resolve().parents[1] /
          "scripts" / "monitor_cluster.py"),
           "--peers", *map(str, node_ports), "--gateway", str(gateway_port),
           "--max-lag", "2"]
    completed = subprocess.run(cmd, text=True, capture_output=True, timeout=18)
    return completed.returncode, json.loads(completed.stdout)


def main(executable):
    assigned = ports()
    gateway_port = ports()[0]
    processes = {}
    with tempfile.TemporaryDirectory(prefix="tickraft-monitor-") as folder:
        try:
            for node in range(3):
                cmd = [executable, str(node), *map(str, assigned),
                       os.path.join(folder, f"node{node}.state")]
                processes[node] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                                   stderr=subprocess.DEVNULL)
            leader = wait_for_stable_leader(assigned, {0, 1, 2}, timeout=18)
            gateway_cmd = [
                sys.executable, str(Path(__file__).resolve().parents[1] /
                                    "scripts" / "tickraft_stream_gateway.py"),
                "--listen", str(gateway_port), "--peers", *map(str, assigned),
            ]
            processes["gateway"] = subprocess.Popen(
                gateway_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True)
            assert processes["gateway"].stdout.readline().strip() == (
                f"STREAM_READY {gateway_port}")
            # The sampled leader state may change during elections; verify
            # stable health observations before checking injected faults.
            deadline = time.monotonic() + 10
            while True:
                exitcode, healthy = execute_probe(assigned, gateway_port)
                if exitcode == 0:
                    break
                if time.monotonic() > deadline:
                    raise AssertionError(f"healthy probe never converged: {healthy}")
                time.sleep(.15)
            assert healthy["gateway_tcp_reachable"] is True
            assert healthy["gateway_subscription_healthy"] is True
            assert healthy["nodes_reachable"] == 3
            assert healthy["leader_claims"] == [leader]
            processes["gateway"].terminate()
            processes["gateway"].wait(timeout=3)
            exitcode, outage = execute_probe(assigned, gateway_port)
            assert exitcode == 2 and "STREAM_GATEWAY_UNREACHABLE" in outage["alerts"]
            assert outage["gateway_subscription_healthy"] is None
            follower = next(node for node in range(3) if node != leader)
            processes[follower].terminate()
            processes[follower].wait(timeout=3)
            exitcode, loss = execute_probe(assigned, gateway_port)
            assert exitcode == 2 and "NODE_UNREACHABLE" in loss["alerts"]
            assert "STREAM_GATEWAY_UNREACHABLE" in loss["alerts"]
            print("PASS live cluster health + gateway outage + follower outage "
                  "raise correct operational alerts", flush=True)
        finally:
            for process in processes.values():
                if process.poll() is None:
                    process.terminate()
            for process in processes.values():
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
                if process.stdout:
                    process.stdout.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: monitor_live_test.py <tickraft_auto_node>")
    main(sys.argv[1])
