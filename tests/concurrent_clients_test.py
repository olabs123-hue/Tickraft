#!/usr/bin/env python3
"""Four simultaneous TCP clients: every successful submit appears once in order.

The server currently serializes requests on one thread. This test checks
correctness under concurrent arrivals, not parallel execution or throughput.
"""
import concurrent.futures
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(__file__))
from client_failover_test import ports, status, submit, wait_for_leader
from replica_state_checks import assert_equal_committed_histories

CLIENTS = 4


def converge(port_list, expected, timeout=18):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            states = [status(port) for port in port_list]
            if all(s["commit"] == expected and s["count"] == expected
                   for s in states):
                return states
        except (OSError, TimeoutError, AssertionError, RuntimeError):
            pass
        time.sleep(.1)
    raise AssertionError("concurrent client commits did not converge")


def main(executable):
    assigned = ports()
    with tempfile.TemporaryDirectory(prefix="tickraft-concurrent-") as root:
        folder = Path(root)
        nodes = {}
        try:
            for i in range(3):
                args = [executable, str(i), *map(str, assigned),
                        str(folder / f"node{i}.state")]
                nodes[i] = subprocess.Popen(
                    args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            elected = wait_for_leader(assigned, {0, 1, 2})
            payloads = [f"client-{i:02d}".encode() + b"\\x00tick" for i in range(CLIENTS)]
            # Use binary NUL bytes, not the literal backslash escape sequence.
            payloads = [item.replace(b"\\x00", bytes([0])) for item in payloads]
            start = threading.Barrier(CLIENTS + 1)

            def worker(payload):
                start.wait(timeout=5)
                return payload, submit(assigned[elected], payload)

            with concurrent.futures.ThreadPoolExecutor(max_workers=CLIENTS) as executor:
                jobs = [executor.submit(worker, item) for item in payloads]
                start.wait(timeout=5)
                results = [job.result(timeout=16) for job in jobs]

            for payload, (committed, term, index) in results:
                assert committed, f"uncommitted client request {payload!r}"
                assert term > 0 and 1 <= index <= CLIENTS
            indexes = [result[2] for _, result in results]
            assert set(indexes) == set(range(1, CLIENTS + 1)), (
                f"missing or duplicate commit indexes: {indexes}")
            converge(assigned, CLIENTS)
            paths = [folder / f"node{i}.state" for i in range(3)]
            history = assert_equal_committed_histories(paths, minimum_entries=CLIENTS)
            actual = [entry[1] for entry in history]
            assert len(actual) == CLIENTS
            assert len(set(actual)) == CLIENTS, "duplicate committed client payload"
            assert set(actual) == set(payloads), "missing or unexpected committed payload"
            by_index = {index: payload for payload, (_, _, index) in results}
            assert actual == [by_index[i] for i in range(1, CLIENTS + 1)], (
                "commit indexes do not match durable log order")
            print(f"PASS {CLIENTS} simultaneous clients, unique commits, "
                  "full 3/3 binary-log equality", flush=True)
        finally:
            for node in nodes.values():
                if node.poll() is None:
                    node.terminate()
            for node in nodes.values():
                try:
                    node.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    node.kill()
                    node.wait(timeout=3)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: concurrent_clients_test.py <tickraft_auto_node>")
    main(sys.argv[1])
