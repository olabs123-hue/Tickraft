#!/usr/bin/env python3
"""Loopback-only development client for TickRaft autonomous nodes."""
import argparse
import socket
import struct


def recv_exact(sock, count):
    buf = bytearray()
    while len(buf) < count:
        data = sock.recv(count - len(buf))
        if not data:
            raise ConnectionError("peer closed before complete response")
        buf.extend(data)
    return bytes(buf)


def exchange(port, payload):
    wire = b"TRPC\x01" + payload
    with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
        sock.settimeout(3)
        sock.sendall(struct.pack(">I", len(wire)) + wire)
        length = struct.unpack(">I", recv_exact(sock, 4))[0]
        if length > 1024 * 1024:
            raise ValueError("oversized reply")
        answer = recv_exact(sock, length)
    if not answer.startswith(b"TRPC\x01"):
        raise ValueError("invalid wire reply")
    return answer[5:]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int, help="Loopback port of a TickRaft auto node")
    parser.add_argument("command", choices=["status", "submit"])
    parser.add_argument("payload", nargs="?", help="UTF-8 data to submit")
    parser.add_argument("--request-id", help="Stable ID for safe identified retries")
    args = parser.parse_args()
    if args.command == "submit":
        if args.payload is None:
            parser.error("submit requires payload")
        data = args.payload.encode("utf-8")
        if len(data) > 65535:
            parser.error("maximum payload is 65535 bytes")
        if args.request_id:
            key = args.request_id.encode("utf-8")
            if not 1 <= len(key) <= 128 or len(key) + len(data) + 10 > 65535:
                parser.error("identified entry exceeds ID or log-entry size limit")
            message = bytes([9]) + struct.pack(">I", len(key)) + key
            message += struct.pack(">I", len(data)) + data
        else:
            message = bytes([5]) + struct.pack(">I", len(data)) + data
        result = exchange(args.port, message)
        if len(result) != 18 or result[0] != 6:
            raise ValueError("invalid submission response")
        term, index = struct.unpack(">QQ", result[1:17])
        committed = result[17] == 1
        print(f"term={term} commit_index={index} committed={committed}")
        if not committed:
            raise SystemExit(1)
    else:
        result = exchange(args.port, b"\x07")
        if len(result) < 38 or result[0] != 8:
            raise ValueError("invalid status response")
        term, commit, length, last_term = struct.unpack(">QQQQ", result[1:33])
        is_leader = result[33] == 1
        size = struct.unpack(">I", result[34:38])[0]
        if len(result) != 38 + size:
            raise ValueError("invalid committed-entry size")
        last = result[38:].decode("utf-8", errors="backslashreplace")
        print(f"term={term} leader={is_leader} commit_index={commit} "
              f"log_entries={length} last_committed_term={last_term} "
              f"last_committed_data={last!r}")


if __name__ == "__main__":
    main()
