#!/usr/bin/env python3
"""Test read-only subscriber pages across a three-process leader failover."""
import os
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(__file__))
from client_failover_test import ports, rpc, status, submit, wait_for_stable_leader
from idempotency_failover_test import submit_id
from replica_state_checks import assert_equal_committed_histories


def read_page(port, cursor=0, limit=2):
    result = rpc(port, bytes([10]) + struct.pack(">QI", cursor, limit))
    assert len(result) >= 22 and result[0] == 11, "invalid subscriber response"
    committed, next_index = struct.unpack_from(">QQ", result, 1)
    resync = result[17]
    count = struct.unpack_from(">I", result, 18)[0]
    offset = 22
    records = []
    assert resync in (0, 1) and count <= 32
    for _ in range(count):
        assert offset + 20 <= len(result)
        index, term, size = struct.unpack_from(">QQI", result, offset)
        offset += 20
        assert size <= 65535 and offset + size <= len(result)
        records.append((index, term, result[offset:offset + size]))
        offset += size
    assert offset == len(result)
    return committed, next_index, bool(resync), records


def main(executable):
    assigned = ports()
    with tempfile.TemporaryDirectory(prefix="tickraft-subscribe-") as root:
        base = Path(root)
        processes = {}
        try:
            for node in range(3):
                argv = [executable, str(node), *map(str, assigned),
                        str(base / f"node{node}.state")]
                processes[node] = subprocess.Popen(
                    argv, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            leader = wait_for_stable_leader(assigned, {0, 1, 2}, timeout=18)
            follower = next(node for node in range(3) if node != leader)
            unavailable = read_page(assigned[follower])
            assert unavailable[2] and unavailable[3] == []
            values = [b"first", b"binary\x00payload", b"third", b"fourth"]
            for index, value in enumerate(values, 1):
                if index == 2:
                    ok, _, result_index = submit_id(assigned[leader], "subscriber:2", value)
                else:
                    ok, _, result_index = submit(assigned[leader], value)
                assert ok and result_index == index
            page1 = read_page(assigned[leader], 0, 2)
            assert page1[:3] == (4, 2, False)
            assert [(i, p) for i, _, p in page1[3]] == [(1, values[0]), (2, values[1])]
            page2 = read_page(assigned[leader], page1[1], 2)
            assert page2[:3] == (4, 4, False)
            assert [(i, p) for i, _, p in page2[3]] == [(3, values[2]), (4, values[3])]
            empty = read_page(assigned[leader], 4, 2)
            assert empty == (4, 4, False, [])
            invalid = read_page(assigned[leader], 99, 2)
            assert invalid[2] and invalid[1] == 0
            processes[leader].terminate()
            processes[leader].wait(timeout=3)
            survivors = {0, 1, 2} - {leader}
            replacement = wait_for_stable_leader(assigned, survivors, timeout=18)
            cursor_page = read_page(assigned[replacement], 4, 2)
            assert cursor_page[0] == 4 and cursor_page[1] == 4
            assert not cursor_page[2] and not cursor_page[3]
            last = b"after-failover"
            ok, _, idx = submit(assigned[replacement], last)
            assert ok and idx == 5
            deadline = time.monotonic() + 12
            while True:
                page = read_page(assigned[replacement], 4, 2)
                if page[0] == 5 and len(page[3]) == 1:
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError("subscriber delta not observed after failover")
                time.sleep(.1)
            assert page[3][0][0] == 5 and page[3][0][2] == last
            assert_equal_committed_histories(
                [base / f"node{node}.state" for node in survivors], minimum_entries=5)
            print("PASS network snapshot pages, binary deltas, follower rejection, "
                  "cursor resumption, failover and durable history", flush=True)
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
        raise SystemExit("usage: subscriber_network_test.py <tickraft_auto_node>")
    main(sys.argv[1])
