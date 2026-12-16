#!/usr/bin/env python3
"""Identified request retries survive leader failure without duplicate log entries."""
import os
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(__file__))
from client_failover_test import ports, rpc, status, wait_for_stable_leader
from replica_state_checks import assert_equal_committed_histories


def submit_id(port, request_id, payload):
    key = request_id.encode("ascii")
    wire = bytes([9]) + struct.pack(">I", len(key)) + key
    wire += struct.pack(">I", len(payload)) + payload
    response = rpc(port, wire)
    assert len(response) == 18 and response[0] == 6
    term, index = struct.unpack(">QQ", response[1:17])
    return (response[17] == 1), term, index


def wait_for_commit(port_list, expected, timeout=12):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if all(status(p)["commit"] == expected for p in port_list):
                return
        except (OSError, RuntimeError, AssertionError):
            pass
        time.sleep(.1)
    raise AssertionError("commit did not converge")


def main(executable):
    assigned = ports()
    with tempfile.TemporaryDirectory(prefix="tickraft-idempotency-") as root:
        directory = Path(root)
        processes = {}
        try:
            for i in range(3):
                cmd = [executable, str(i), *map(str, assigned),
                       str(directory / f"node{i}.state")]
                processes[i] = subprocess.Popen(
                    cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            leader = wait_for_stable_leader(assigned, {0, 1, 2})
            # A legacy anonymous request must not forge the durable ID envelope.
            forged = b"TID2" + bytes([7]) + struct.pack(">I", 4) + b"fake-id" + b"data"
            raw = rpc(assigned[leader], bytes([5]) + struct.pack(">I", len(forged)) + forged)
            assert len(raw) == 18 and raw[0] == 6 and raw[17] == 0
            assert status(assigned[leader])["count"] == 0
            marker = bytes([0]) + b"TRB2:term-barrier"
            raw = rpc(assigned[leader], bytes([5]) + struct.pack(">I", len(marker)) + marker)
            assert len(raw) == 18 and raw[17] == 0
            assert status(assigned[leader])["count"] == 0
            payload = b"request\\x00with-binary"
            ok, _, index = submit_id(assigned[leader], "clientA:seq-1", payload)
            assert ok and index == 1
            wait_for_commit(assigned, 1)
            # Lost-success-response simulation: send the identical request again.
            ok, _, again = submit_id(assigned[leader], "clientA:seq-1", payload)
            assert ok and again == 1
            conflict, _, conflict_index = submit_id(
                assigned[leader], "clientA:seq-1", b"different-payload")
            assert not conflict and conflict_index == 1
            assert status(assigned[leader])["count"] == 1
            # New leader must recover request IDs from the replicated durable log.
            processes[leader].terminate()
            processes[leader].wait(timeout=3)
            survivors = {0, 1, 2} - {leader}
            replacement = wait_for_stable_leader(assigned, survivors)
            ok, _, again = submit_id(assigned[replacement], "clientA:seq-1", payload)
            assert ok and again == 1
            ok, _, second = submit_id(
                assigned[replacement], "clientA:seq-2", b"after-failover")
            assert ok and second == 2
            wait_for_commit([assigned[x] for x in survivors], 2)
            # Restore stopped replica, then verify every committed envelope.
            cmd = [executable, str(leader), *map(str, assigned),
                   str(directory / f"node{leader}.state")]
            processes[leader] = subprocess.Popen(
                cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            wait_for_commit(assigned, 2)
            histories = assert_equal_committed_histories(
                [directory / f"node{i}.state" for i in range(3)],
                minimum_entries=2)
            assert len(histories) == 2
            assert histories[0][1].startswith(b"TID2") and payload in histories[0][1]
            assert histories[1][1].startswith(b"TID2")
            print("PASS identified retries, conflict rejection, leader failover, "
                  "restart and no duplicate committed entries", flush=True)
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
        raise SystemExit("usage: idempotency_failover_test.py <tickraft_auto_node>")
    main(sys.argv[1])
