#!/usr/bin/env python3
"""Exercise isolated leader, majority progress, and healing on actual processes."""
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(__file__))
from client_failover_test import ports, status, submit, wait_for_stable_leader, wait_for_committed
from replica_state_checks import assert_equal_committed_histories


def await_condition(predicate, timeout=12):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (OSError, AssertionError, RuntimeError):
            pass
        time.sleep(.1)
    raise AssertionError("partition convergence condition not reached")


def main(exe):
    cluster_ports = ports()
    with tempfile.TemporaryDirectory(prefix="tickraft-partition-") as root:
        directory = Path(root)
        processes = {}
        env = dict(os.environ, TICKRAFT_PARTITION_DIR=str(directory))
        try:
            for node in range(3):
                args = [exe, str(node), *map(str, cluster_ports),
                        str(directory / f"node{node}.state")]
                processes[node] = subprocess.Popen(
                    args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
            # Different bounded per-link delays create asymmetric message timing.
            # This exercises timing variation, not arbitrary packet reordering.
            for node in range(3):
                peer_delay = " ".join(
                    f"{peer} {10 + 5 * ((node + peer) % 3)}"
                    for peer in range(3) if peer != node
                )
                (directory / f"node{node}.delay").write_text(peer_delay)
            leader = wait_for_stable_leader(cluster_ports, {0, 1, 2})
            initial = b"before-partition"
            committed, _, index = submit(cluster_ports[leader], initial)
            assert committed and index == 1
            wait_for_committed(cluster_ports, {0, 1, 2}, 1, initial)
            majority = {0, 1, 2} - {leader}
            # Clear delays before partitioning: isolate topology effects.
            for delay_file in directory.glob("node*.delay"):
                delay_file.unlink()
            # Symmetric partition: old leader is excluded from a 2-node majority.
            (directory / f"node{leader}.block").write_text(
                " ".join(map(str, sorted(majority))))
            for node in majority:
                (directory / f"node{node}.block").write_text(str(leader))
            replacement = wait_for_stable_leader(cluster_ports, majority, timeout=15)
            await_condition(lambda: not status(cluster_ports[leader])["leader"])
            # Isolated former leader cannot commit. A minority cannot gain quorum.
            rejected, _, _ = submit(cluster_ports[leader], b"minority-attempt")
            assert not rejected, "isolated former leader committed without quorum"
            assert status(cluster_ports[leader])["commit"] == 1
            updated = b"majority-committed"
            accepted, _, commit_index = submit(cluster_ports[replacement], updated)
            assert accepted and commit_index == 2
            wait_for_committed(cluster_ports, majority, 2, updated)
            assert status(cluster_ports[leader])["commit"] == 1
            # Heal and verify all three replicas converge to the majority history.
            for path in directory.glob("node*.block"):
                path.unlink()
            wait_for_committed(cluster_ports, {0, 1, 2}, 2, updated, timeout=15)
            states = [status(port) for port in cluster_ports]
            assert all(s["commit"] == 2 and s["count"] == 2 for s in states)
            history = assert_equal_committed_histories(
                [directory / f"node{i}.state" for i in range(3)],
                minimum_entries=2,
            )
            assert [entry[1] for entry in history] == [initial, updated]
            print(f"PASS isolated leader={leader}, majority leader={replacement}, "
                  "minority rejected, healed 3/3 committed entries", flush=True)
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


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: partition_healing_test.py <tickraft_auto_node>")
    main(sys.argv[1])
