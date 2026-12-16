#!/usr/bin/env python3
"""Cross-process automatic election and failover smoke test (loopback only)."""
import os
import selectors
import signal
import socket
import subprocess
import sys
import tempfile
import time


def free_ports():
    sockets = [socket.socket() for _ in range(3)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def expect_leader(selector, candidates, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for key, _ in selector.select(timeout=0.15):
            raw = key.fileobj.readline()
            if not raw:
                selector.unregister(key.fileobj)
                continue
            print(raw.rstrip(), flush=True)
            tokens = raw.strip().split()
            if len(tokens) == 3 and tokens[0] == "LEADER":
                leader = int(tokens[1])
                if leader in candidates:
                    return leader
    raise AssertionError("automatic leadership not observed")


def main(executable):
    ports = free_ports()
    with tempfile.TemporaryDirectory(prefix="tickraft-auto-") as directory:
        processes = {}
        selector = selectors.DefaultSelector()
        try:
            for node_id in range(3):
                command = [
                    executable, str(node_id), *map(str, ports),
                    os.path.join(directory, f"node-{node_id}.bin"),
                ]
                process = subprocess.Popen(
                    command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    text=True, bufsize=1,
                )
                processes[node_id] = process
                selector.register(process.stdout, selectors.EVENT_READ)
            leader = expect_leader(selector, set(range(3)), 8.0)
            assert processes[leader].poll() is None
            print(f"KILL_LEADER {leader}", flush=True)
            processes[leader].terminate()
            processes[leader].wait(timeout=3)
            selector.unregister(processes[leader].stdout)
            other = set(range(3)) - {leader}
            replacement = expect_leader(selector, other, 8.0)
            assert processes[replacement].poll() is None
            remaining = next(iter(other - {replacement}))
            processes[remaining].terminate()
            processes[remaining].wait(timeout=3)
            selector.unregister(processes[remaining].stdout)
            # The event log is diagnostic and can contain stale queued lines.
            # Assert actual leadership state after the minority loses quorum.
            from client_failover_test import status
            deadline = time.monotonic() + 8
            demoted = False
            while time.monotonic() < deadline:
                if processes[replacement].poll() is not None:
                    raise AssertionError("replacement process exited unexpectedly")
                try:
                    if not status(ports[replacement])["leader"]:
                        demoted = True
                        break
                except (OSError, RuntimeError, AssertionError, TimeoutError):
                    pass
                time.sleep(0.1)
            assert demoted, "surviving minority remained leader without quorum"
            # Confirm it stays demoted across several election/heartbeat cycles.
            for _ in range(5):
                time.sleep(0.12)
                assert not status(ports[replacement])["leader"], (
                    "minority regained leadership without quorum")
            print(f"PASS automatic replacement {leader} -> {replacement} and quorum-loss demotion")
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
            selector.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: auto_cluster_test.py <tickraft_auto_node>")
    main(sys.argv[1])
