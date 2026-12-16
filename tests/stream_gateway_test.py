#!/usr/bin/env python3
"""Two persistent TCP subscribers receive snapshot and deltas over leader crash."""
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(__file__))
from client_failover_test import ports, submit, wait_for_stable_leader, recv_exact
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from tickraft_stream_gateway import Gateway, parse_handshake, response_frame, needs_resync


def connect_stream(port, cursor=0, limit=4):
    connection = socket.create_connection(("127.0.0.1", port), timeout=5)
    connection.settimeout(14)
    payload = b"TRPC" + bytes([1, 10]) + struct.pack(">QI", cursor, limit)
    connection.sendall(struct.pack(">I", len(payload)) + payload)
    return connection


def next_page(sock):
    length = struct.unpack(">I", recv_exact(sock, 4))[0]
    assert length <= 1024 * 1024
    packet = recv_exact(sock, length)
    assert packet.startswith(b"TRPC" + bytes([1, 11]))
    committed, cursor, flag, count = struct.unpack_from(">QQBI", packet, 6)
    assert count <= 32 and flag in (0, 1)
    offset = 27
    records = []
    for _ in range(count):
        idx, term, size = struct.unpack_from(">QQI", packet, offset)
        offset += 20
        records.append((idx, packet[offset:offset + size]))
        offset += size
    assert len(packet) == offset
    return committed, cursor, bool(flag), records


def await_records(sock, value, timeout=14):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        page = next_page(sock)
        if any(payload == value for _, payload in page[3]):
            return page
    raise AssertionError("subscriber never received required delta")


def main(executable):
    assigned = ports()
    gateway_port = ports()[0]
    children = {}
    subscribers = []
    with tempfile.TemporaryDirectory(prefix="tickraft-stream-") as root:
        base = Path(root)
        try:
            for node in range(3):
                args = [executable, str(node), *map(str, assigned),
                        str(base / f"node{node}.state")]
                children[node] = subprocess.Popen(
                    args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            leader = wait_for_stable_leader(assigned, {0, 1, 2}, timeout=18)
            before = b"snapshot\x00binary"
            ok, _, index = submit(assigned[leader], before)
            assert ok and index == 1
            gateway_command = [
                sys.executable,
                str(Path(__file__).resolve().parent.parent / "scripts"
                    / "tickraft_stream_gateway.py"),
                "--listen", str(gateway_port), "--peers", *map(str, assigned),
                "--poll-interval", "0.05",
            ]
            children["gateway"] = subprocess.Popen(
                gateway_command, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True)
            assert children["gateway"].stdout.readline().strip() == f"STREAM_READY {gateway_port}"
            for _ in range(2):
                sock = connect_stream(gateway_port)
                subscribers.append(sock)
                first = await_records(sock, before)
                assert first[1] == 1 and not first[2]
            next_value = b"incremental\x00tick"
            ok, _, index = submit(assigned[leader], next_value)
            assert ok and index == 2
            for sock in subscribers:
                page = await_records(sock, next_value)
                assert page[1] == 2 and not page[2]
            children[leader].terminate()
            children[leader].wait(timeout=3)
            next_leader = wait_for_stable_leader(assigned, {0, 1, 2} - {leader}, timeout=18)
            after = b"new-leader-event"
            ok, _, index = submit(assigned[next_leader], after)
            assert ok and index == 3
            for sock in subscribers:
                page = await_records(sock, after, timeout=18)
                assert page[1] == 3 and not page[2]
            # State-limit decisions can be unit tested deterministically.
            assert parse_handshake(b"TRPC" + bytes([1, 10]) + struct.pack(">QI", 5, 4)) == (5, 4)
            encoded = response_frame(3, 3, False, [(3, 2, b"a\x00b")])
            assert len(encoded) == 4 + struct.unpack(">I", encoded[:4])[0]
            gate = Gateway(assigned, max_clients=2, max_backlog=1)
            assert gate.max_clients == 2 and gate.max_backlog == 1
            assert not needs_resync(100, 1, False, 2)  # initial snapshot catchup
            assert not needs_resync(6, 5, True, 2)
            assert needs_resync(8, 5, True, 2)
            assert needs_resync(4, 5, True, 2)  # stale cursor
            print("PASS 2 persistent clients: snapshot + binary delta + "
                  "leader-crash resumption, bounded framing", flush=True)
        finally:
            for sock in subscribers:
                sock.close()
            for child in children.values():
                if child.poll() is None:
                    child.terminate()
            for child in children.values():
                try:
                    child.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=3)
                if child.stdout:
                    child.stdout.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: stream_gateway_test.py <tickraft_auto_node>")
    main(sys.argv[1])
