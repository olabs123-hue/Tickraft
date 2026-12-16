#!/usr/bin/env python3
"""Receive a persistent TickRaft snapshot-plus-delta TCP subscription.

Start the gateway first, then:
  python3 scripts/tickraft_stream_client.py 19100 --pages 5 --cursor 0

The client prints binary payloads as hex and the last committed cursor.
Reconnect with the last confirmed cursor; after RESYNC_REQUIRED restart at 0.
"""
import argparse
import socket
import struct

from tickraft_subscriber import MAGIC, recv_exact


def consume(port, cursor, page_limit, maximum_pages):
    handshake = MAGIC + bytes([10]) + struct.pack(">QI", cursor, page_limit)
    with socket.create_connection(("127.0.0.1", port), timeout=4) as conn:
        conn.settimeout(30)
        conn.sendall(struct.pack(">I", len(handshake)) + handshake)
        for _ in range(maximum_pages):
            length = struct.unpack(">I", recv_exact(conn, 4))[0]
            if length < 27 or length > 1024 * 1024:
                raise ValueError("invalid gateway response length")
            data = recv_exact(conn, length)
            if not data.startswith(MAGIC + bytes([11])):
                raise ValueError("gateway sent unexpected RPC")
            committed, next_cursor, flag, count = struct.unpack_from(">QQBI", data, 6)
            if count > 32 or flag not in (0, 1) or next_cursor > committed:
                raise ValueError("invalid gateway page metadata")
            offset = 27
            records = []
            for _ in range(count):
                if offset + 20 > len(data):
                    raise ValueError("truncated subscriber record")
                index, term, size = struct.unpack_from(">QQI", data, offset)
                offset += 20
                if size > 65535 or offset + size > len(data):
                    raise ValueError("invalid subscriber record size")
                records.append((index, term, data[offset:offset + size]))
                offset += size
            if offset != len(data):
                raise ValueError("trailing gateway response")
            if flag:
                print(f"RESYNC_REQUIRED committed_through={committed}; start again from cursor=0")
                raise SystemExit(2)
            if next_cursor < cursor:
                raise ValueError("subscriber cursor regressed")
            for index, term, payload in records:
                print(f"index={index} term={term} payload_hex={payload.hex()}", flush=True)
            cursor = next_cursor
            print(f"cursor={cursor} committed_through={committed}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int)
    parser.add_argument("--cursor", type=int, default=0)
    parser.add_argument("--limit", type=int, default=8)
    parser.add_argument("--pages", type=int, default=5)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or not 0 <= args.cursor < 2 ** 64:
        parser.error("invalid port or cursor")
    if not 1 <= args.limit <= 32 or not 1 <= args.pages <= 1000000:
        parser.error("invalid page limit or page count")
    consume(args.port, args.cursor, args.limit, args.pages)


if __name__ == "__main__":
    main()
