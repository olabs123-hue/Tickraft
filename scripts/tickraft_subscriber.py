#!/usr/bin/env python3
"""Read committed market-data pages from a TickRaft leader via TCP polling.

Examples:
  python3 scripts/tickraft_subscriber.py 19000 --pages 1
  python3 scripts/tickraft_subscriber.py 19000 --cursor 4 --pages 5 --interval 0.5
The endpoint is currently a finite polling interface, not push streaming.
"""
import argparse
import socket
import struct
import time

MAGIC = b"TRPC" + bytes([1])


def recv_exact(sock, size):
    buffer = bytearray()
    while len(buffer) < size:
        block = sock.recv(size - len(buffer))
        if not block:
            raise ConnectionError("truncated subscriber frame")
        buffer.extend(block)
    return bytes(buffer)


def read_page(port, cursor, limit):
    message = MAGIC + bytes([10]) + struct.pack(">QI", cursor, limit)
    with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
        sock.settimeout(6)
        sock.sendall(struct.pack(">I", len(message)) + message)
        length = struct.unpack(">I", recv_exact(sock, 4))[0]
        if length > 1024 * 1024:
            raise ValueError("subscriber page exceeds TCP limit")
        response = recv_exact(sock, length)
    if not response.startswith(MAGIC + bytes([11])) or len(response) < 27:
        raise ValueError("invalid subscriber page response")
    payload = response[6:]
    commit, next_index = struct.unpack_from(">QQ", payload)
    resync = payload[16]
    count = struct.unpack_from(">I", payload, 17)[0]
    if resync not in (0, 1) or count > 32 or next_index > commit:
        raise ValueError("invalid subscriber metadata")
    offset = 21
    records = []
    for _ in range(count):
        if offset + 20 > len(payload):
            raise ValueError("truncated subscriber record")
        index, term, size = struct.unpack_from(">QQI", payload, offset)
        offset += 20
        if size > 65535 or offset + size > len(payload):
            raise ValueError("invalid subscriber payload size")
        records.append((index, term, payload[offset:offset + size]))
        offset += size
    if offset != len(payload):
        raise ValueError("trailing subscriber page bytes")
    return commit, next_index, bool(resync), records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int, help="current leader's loopback TCP port")
    parser.add_argument("--cursor", type=int, default=0, help="last read Raft index")
    parser.add_argument("--limit", type=int, default=16, help="records per page (1-32)")
    parser.add_argument("--pages", type=int, default=1, help="number of page requests")
    parser.add_argument("--interval", type=float, default=0.25, help="seconds between requests")
    args = parser.parse_args()
    if not 0 <= args.cursor < 2**64 or not 1 <= args.limit <= 32 or not 1 <= args.pages <= 100000 or args.interval < 0:
        parser.error("invalid cursor, page limit, page count or interval")
    cursor = args.cursor
    for n in range(args.pages):
        committed, next_index, resync, records = read_page(args.port, cursor, args.limit)
        if resync:
            print(f"RESYNC_REQUIRED committed_through={committed}; reconnect to leader and start from cursor=0")
            raise SystemExit(2)
        for index, term, payload in records:
            print(f"index={index} term={term} payload_hex={payload.hex()}")
        cursor = next_index
        print(f"page={n+1} committed_through={committed} next_cursor={cursor}")
        if n + 1 < args.pages:
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
