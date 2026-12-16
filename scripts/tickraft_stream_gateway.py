#!/usr/bin/env python3
"""Loopback-only persistent TickRaft subscriber gateway (prototype).

A subscriber sends a framed TRPC type-10 SubscriberReadRequest ONCE and
receives repeated framed type-11 SubscriberReadResponse messages as new
committed entries appear. Each TCP connection has independent cursor and
bounded write buffering. The gateway is a separate process so stalled
subscribers cannot block the single-threaded Raft consensus event loop.

Usage:
 python3 scripts/tickraft_stream_gateway.py --listen 19100 --peers 19000 19001 19002

Only loopback is supported. No TLS, identity, or authentication is provided.
"""
import argparse
import asyncio
import contextlib
import socket
import struct
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from tickraft_subscriber import MAGIC, read_page
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))
from client_failover_test import status

MAX_CLIENTS = 8
MAX_BUFFER = 256 * 1024
MAX_BACKLOG = 64
PAGE_LIMIT = 8
POLL_SECONDS = 0.06
WRITE_TIMEOUT = 0.75
LEADER_REFRESH = 1.0


def response_frame(committed, cursor, resync, records):
    """Frame one page in the existing TRPC subscriber response protocol."""
    if not 0 <= cursor <= committed or len(records) > 32:
        raise ValueError("invalid gateway page")
    output = bytearray(MAGIC + bytes([11]))
    output.extend(struct.pack(">QQBI", committed, cursor, int(resync), len(records)))
    for index, term, payload in records:
        if len(payload) > 65535:
            raise ValueError("oversized subscriber record")
        output.extend(struct.pack(">QQI", index, term, len(payload)))
        output.extend(payload)
    if len(output) > 1024 * 1024:
        raise ValueError("oversized subscriber page")
    return struct.pack(">I", len(output)) + output


def parse_handshake(frame):
    if len(frame) != 18 or not frame.startswith(MAGIC + bytes([10])):
        raise ValueError("expected TRPC subscriber request")
    cursor, limit = struct.unpack_from(">QI", frame, 6)
    if limit < 1 or limit > 32:
        raise ValueError("invalid subscriber page limit")
    return cursor, limit


def needs_resync(committed, cursor, caught_up, max_backlog):
    """After catching up, crossing a bounded lag requires a new snapshot."""
    return caught_up and (committed < cursor or committed - cursor > max_backlog)


class Gateway:
    def __init__(self, peers, max_clients=MAX_CLIENTS, poll_interval=POLL_SECONDS,
                 max_backlog=MAX_BACKLOG):
        if not peers or max_clients < 1 or poll_interval <= 0 or max_backlog < 1:
            raise ValueError("invalid gateway configuration")
        self.peers = tuple(peers)
        self.max_clients = max_clients
        self.poll_interval = poll_interval
        self.max_backlog = max_backlog
        self.active = 0
        self._leader = None

    async def discover_leader(self):
        # Discover only among actual reported leaders; avoid stale follower reads.
        for port in self.peers:
            try:
                info = await asyncio.wait_for(asyncio.to_thread(status, port), timeout=2.0)
                if info["leader"]:
                    self._leader = port
                    return port
            except (OSError, RuntimeError, AssertionError, asyncio.TimeoutError):
                continue
        self._leader = None
        return None

    async def handle(self, reader, writer):
        if self.active >= self.max_clients:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            return
        self.active += 1
        writer.transport.set_write_buffer_limits(high=MAX_BUFFER, low=MAX_BUFFER // 2)
        sock = writer.get_extra_info('socket')
        if sock is not None:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 64 * 1024)
        try:
            size = struct.unpack(">I", await asyncio.wait_for(reader.readexactly(4), 4))[0]
            if size > 128:
                return
            frame = await asyncio.wait_for(reader.readexactly(size), 4)
            cursor, limit = parse_handshake(frame)
            caught_up = False
            # One connection, repeated frames. Never hold the Raft node's sockets open.
            while not reader.at_eof():
                if self._leader is None:
                    if await self.discover_leader() is None:
                        await asyncio.sleep(self.poll_interval)
                        continue
                try:
                    committed, next_cursor, resync, records = await asyncio.wait_for(
                        asyncio.to_thread(read_page, self._leader, cursor, min(limit, PAGE_LIMIT)),
                        timeout=8.0,
                    )
                except (OSError, ConnectionError, RuntimeError, ValueError, AssertionError, asyncio.TimeoutError):
                    self._leader = None
                    await asyncio.sleep(self.poll_interval)
                    continue
                if resync:
                    # A follower/old leader may have been contacted at a term boundary.
                    # Re-discover once before treating this as a stale cursor.
                    previous_leader = self._leader
                    leader = await self.discover_leader()
                    if leader is None:
                        await asyncio.sleep(self.poll_interval)
                        continue
                    if leader != previous_leader:
                        continue
                    # Out-of-range cursor or leader unavailable: fail closed.
                    writer.write(response_frame(committed, 0, True, []))
                    await asyncio.wait_for(writer.drain(), WRITE_TIMEOUT)
                    break
                if needs_resync(committed, cursor, caught_up, self.max_backlog):
                    writer.write(response_frame(committed, 0, True, []))
                    await asyncio.wait_for(writer.drain(), WRITE_TIMEOUT)
                    break
                if next_cursor != cursor or records or not caught_up:
                    if writer.transport.get_write_buffer_size() > MAX_BUFFER:
                        break
                    writer.write(response_frame(committed, next_cursor, False, records))
                    await asyncio.wait_for(writer.drain(), WRITE_TIMEOUT)
                    cursor = next_cursor
                caught_up = cursor >= committed
                # Don't busy-spin when there are no new entries.
                if caught_up:
                    await asyncio.sleep(self.poll_interval)
        except (ValueError, EOFError, asyncio.IncompleteReadError,
                asyncio.TimeoutError, ConnectionError, BrokenPipeError, OSError):
            pass
        finally:
            self.active -= 1
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()


async def serve(args):
    gateway = Gateway(args.peers, args.max_clients, args.poll_interval, args.max_backlog)
    server = await asyncio.start_server(gateway.handle, host="127.0.0.1", port=args.listen,
                                        limit=128 * 1024)
    actual_port = server.sockets[0].getsockname()[1]
    print(f"STREAM_READY {actual_port}", flush=True)
    async with server:
        await server.serve_forever()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen", type=int, required=True)
    parser.add_argument("--peers", type=int, nargs=3, required=True)
    parser.add_argument("--max-clients", type=int, default=MAX_CLIENTS)
    parser.add_argument("--max-backlog", type=int, default=MAX_BACKLOG)
    parser.add_argument("--poll-interval", type=float, default=POLL_SECONDS)
    args = parser.parse_args()
    if not 1 <= args.listen <= 65535 or any(not 1 <= x <= 65535 for x in args.peers):
        parser.error("ports must be between 1 and 65535")
    if not 1 <= args.max_clients <= 128 or not 1 <= args.max_backlog <= 100000:
        parser.error("invalid client or backlog limit")
    if not 0.01 <= args.poll_interval <= 3:
        parser.error("invalid polling interval")
    asyncio.run(serve(args))


if __name__ == "__main__":
    main()
