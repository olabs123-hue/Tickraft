#!/usr/bin/env python3
"""Verify quorum commits and full-log recovery with selected Raft RPC losses."""
import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, os.path.dirname(__file__))
from client_failover_test import ports, status, submit, wait_for_stable_leader, wait_for_committed
from replica_state_checks import assert_equal_committed_histories


def main(executable):
    assigned = ports()
    with tempfile.TemporaryDirectory(prefix="tickraft-drop-") as root:
        directory = Path(root)
        env = dict(os.environ, TICKRAFT_PARTITION_DIR=str(directory))
        processes = {}
        try:
            for index in range(3):
                command = [executable, str(index), *map(str, assigned),
                           str(directory / f"node{index}.state")]
                processes[index] = subprocess.Popen(
                    command, env=env, stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL)
            leader = wait_for_stable_leader(assigned, {0, 1, 2}, timeout=18)
            target = next(i for i in range(3) if i != leader)
            surviving_peer = next(i for i in range(3)
                                  if i != leader and i != target)
            loss_policy = directory / f"node{leader}.drop"
            # One outbound peer link is deliberately unusable. The leader
            # still needs an actual acknowledgment from the third node.
            loss_policy.write_text(f"{target} 1\n")
            value = b"drop-aware\x00market-tick"
            committed, _, index = submit(assigned[leader], value)
            assert committed and index == 1, "no quorum commit with one lost link"
            wait_for_committed(assigned, {leader, surviving_peer}, 1, value)
            # Stop suppressing the link; the lagging follower must catch up.
            loss_policy.unlink()
            wait_for_committed(assigned, {0, 1, 2}, 1, value, timeout=15)
            history = assert_equal_committed_histories(
                [directory / f"node{i}.state" for i in range(3)],
                minimum_entries=1,
            )
            assert [entry[1] for entry in history] == [value]
            print(f"PASS lost link {leader}->{target}, quorum ACK by "
                  f"{surviving_peer}, healed full committed history", flush=True)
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
        raise SystemExit("usage: packet_drop_test.py <tickraft_auto_node>")
    main(sys.argv[1])
