#!/usr/bin/env python3
"""Receive a persistent TickRaft snapshot-plus-delta TCP subscription.

Start the gateway first, then:
  python3 scripts/tickraft_stream_client.py 19100 --pages 5 --cursor 0

The client prints binary payloads as hex and the last committed cursor.
Reconnect with the last confirmed cursor; after RESYNC_REQUIRED restart at 0.\nOptional --checkpoint stores a page cursor atomically; it provides at-least-once\nreplay after crashes, NOT exactly-once downstream delivery.
"""
import argparse
import json
import os
from pathlib import Path
import socket
import struct
import tempfile

from tickraft_subscriber import MAGIC, recv_exact



def load_checkpoint(path):
    """Read last fully processed page cursor; malformed files fail closed."""
    if not path.exists():
        return 0
    data=json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(data,dict) or data.get("schema")!=1 or
        type(data.get("cursor")) is not int or not 0<=data["cursor"]<2**64):
        raise ValueError("invalid checkpoint file")
    return data["cursor"]


def save_checkpoint(path,cursor):
    """Atomically publish a resume cursor after processing a complete page.

    The user must make output processing idempotent: crashes between emitting
    data and persisting the cursor can replay the just-emitted page.
    """
    if type(cursor) is not int or not 0<=cursor<2**64:
        raise ValueError("invalid checkpoint cursor")
    path.parent.mkdir(parents=True,exist_ok=True)
    fd,name=tempfile.mkstemp(prefix=".tickraft-cursor-",dir=path.parent)
    try:
        with os.fdopen(fd,"w",encoding="utf-8") as handle:
            json.dump({"schema":1,"cursor":cursor},handle)
            handle.write(chr(10))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name,path)
        # Make the rename crash-durable on POSIX filesystems that support it.
        dir_fd=os.open(path.parent,os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if os.path.exists(name):
            os.unlink(name)

def consume(port, cursor, page_limit, maximum_pages, checkpoint=None):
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
            if checkpoint is not None:
                save_checkpoint(checkpoint,cursor)
            print(f"cursor={cursor} committed_through={committed}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int)
    parser.add_argument("--cursor", type=int, default=0)
    parser.add_argument("--limit", type=int, default=8)
    parser.add_argument("--pages", type=int, default=5)
    parser.add_argument("--checkpoint",type=Path,help="durable last processed log-index cursor")
    parser.add_argument("--reset-checkpoint",action="store_true",help="start a new snapshot at index 0")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or not 0 <= args.cursor < 2 ** 64:
        parser.error("invalid port or cursor")
    if not 1 <= args.limit <= 32 or not 1 <= args.pages <= 1000000:
        parser.error("invalid page limit or page count")
    if args.reset_checkpoint and args.checkpoint is None:
        parser.error("--reset-checkpoint requires --checkpoint")
    if args.checkpoint is not None:
        if args.reset_checkpoint:
            save_checkpoint(args.checkpoint,0)
            args.cursor=0
        else:
            if args.cursor != 0:
                parser.error("choose --cursor or --checkpoint, not both")
            args.cursor=load_checkpoint(args.checkpoint)
    consume(args.port,args.cursor,args.limit,args.pages,args.checkpoint)


if __name__ == "__main__":
    main()
