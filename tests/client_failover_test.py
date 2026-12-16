#!/usr/bin/env python3
"""Verify committed binary client entries survive automatic leader replacement."""
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time

MAGIC = b"TRPC" + bytes([1])


def ports():
    listeners = [socket.socket() for _ in range(3)]
    try:
        for item in listeners:
            item.bind(("127.0.0.1", 0))
        return [item.getsockname()[1] for item in listeners]
    finally:
        for item in listeners:
            item.close()


def rpc(port, payload):
    with socket.create_connection(("127.0.0.1", port), timeout=3) as conn:
        conn.settimeout(6)
        request = MAGIC + payload
        conn.sendall(struct.pack(">I", len(request)) + request)
        header = recv_exact(conn, 4)
        size = struct.unpack(">I", header)[0]
        assert size <= 1024 * 1024
        data = recv_exact(conn, size)
        assert data.startswith(MAGIC)
        return data[5:]


def recv_exact(sock, size):
    result = bytearray()
    while len(result) < size:
        block = sock.recv(size - len(result))
        if not block:
            raise RuntimeError("truncated RPC response")
        result.extend(block)
    return bytes(result)


def status(port):
    result = rpc(port, b"\x07")
    assert len(result) >= 38 and result[0] == 8
    term, commit, count, last_term = struct.unpack(">QQQQ", result[1:33])
    leader = result[33]
    length = struct.unpack(">I", result[34:38])[0]
    assert len(result) == 38 + length
    return dict(term=term, commit=commit, count=count, last_term=last_term,
                leader=bool(leader), payload=result[38:])


def submit(port, data):
    result = rpc(port, bytes([5]) + struct.pack(">I", len(data)) + data)
    assert len(result) == 18 and result[0] == 6
    term, commit = struct.unpack(">QQ", result[1:17])
    return (result[17] == 1), term, commit


def wait_for_leader(ports_list, running, timeout=12):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = []
        for node_id in running:
            try:
                if status(ports_list[node_id])["leader"]:
                    leaders.append(node_id)
            except (OSError, RuntimeError, AssertionError):
                pass
        if len(leaders) == 1:
            return leaders[0]
        time.sleep(.1)
    raise AssertionError("no unique leader after election")



def wait_for_stable_leader(ports_list, running, timeout=15):
    """Require a consistent unique leader across several heartbeat intervals."""
    deadline = time.monotonic() + timeout
    candidate = None
    consecutive = 0
    while time.monotonic() < deadline:
        leaders = []
        for node in running:
            try:
                if status(ports_list[node])["leader"]:
                    leaders.append(node)
            except (OSError, TimeoutError, RuntimeError, AssertionError):
                continue
        if len(leaders) == 1 and leaders[0] == candidate:
            consecutive += 1
        elif len(leaders) == 1:
            candidate = leaders[0]
            consecutive = 1
        else:
            candidate = None
            consecutive = 0
        if consecutive >= 5:
            return candidate
        time.sleep(.13)
    raise AssertionError("no stable unique leader across heartbeat observations")


def wait_for_committed(ports_list, running, expected, payload, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            states = [status(ports_list[node]) for node in running]
            if all(s["commit"] >= expected and s["payload"] == payload for s in states):
                return
        except (OSError, RuntimeError, AssertionError):
            pass
        time.sleep(.1)
    raise AssertionError("committed entry did not converge on all surviving peers")


def main(exe):
    cluster_ports = ports()
    with tempfile.TemporaryDirectory(prefix="tickraft-client-") as directory:
        children = {}
        try:
            for i in range(3):
                cmd = [exe, str(i), *map(str, cluster_ports), os.path.join(directory, f"node{i}.state")]
                children[i] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            leader = wait_for_stable_leader(cluster_ports, set(children))
            data = b"market\x00tick:42"
            committed, _, index = submit(cluster_ports[leader], data)
            assert committed and index == 1, "leader did not quorum commit client entry"
            wait_for_committed(cluster_ports, set(children), 1, data)
            print(f"COMMITTED leader={leader} index={index}", flush=True)
            children[leader].terminate()
            children[leader].wait(timeout=3)
            remaining = set(children) - {leader}
            replacement = wait_for_stable_leader(cluster_ports, remaining)
            state = status(cluster_ports[replacement])
            assert state["commit"] >= 1 and state["payload"] == data
            print(f"REPLACED leader={replacement} retained-commit={state['commit']}", flush=True)
            committed2, _, index2 = submit(cluster_ports[replacement], b"after-failover")
            assert committed2 and index2 == 2, "new leader failed to commit subsequent entry"
            wait_for_committed(cluster_ports, remaining, 2, b"after-failover")
            # Restart the original leader from the same durable state file;
            # it must catch up from the new leader without losing committed data.
            cmd = [exe, str(leader), *map(str, cluster_ports),
                   os.path.join(directory, f"node{leader}.state")]
            children[leader] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                                stderr=subprocess.DEVNULL)
            wait_for_committed(cluster_ports, set(children), 2, b"after-failover")
            states = [status(port) for port in cluster_ports]
            assert all(s["commit"] == 2 and s["count"] == 2 for s in states)
            print("PASS failover commit and original-leader restart/catch-up", flush=True)
        finally:
            for p in children.values():
                if p.poll() is None:
                    p.terminate()
            for p in children.values():
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=3)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: client_failover_test.py <tickraft_auto_node>")
    main(sys.argv[1])
