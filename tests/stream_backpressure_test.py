#!/usr/bin/env python3
"""Deterministic actual-socket tests for gateway backlog resync and client caps.

Uses a controlled fake committed-log backend, rather than relying on OS timing
to produce a congested Raft node. Verifies real asyncio TCP framing and close.
"""
import asyncio
import contextlib
import socket
import struct
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from tickraft_stream_gateway import Gateway, response_frame, MAX_BUFFER
from tickraft_subscriber import MAGIC


class FakeLog:
    def __init__(self):
        self.payloads=[b"first\x00payload"]
    def read(self, port, cursor, limit):
        commit=len(self.payloads)
        if cursor>commit:
            return commit,0,True,[]
        entries=[(i,1,self.payloads[i-1]) for i in
                 range(cursor+1,min(commit,cursor+limit)+1)]
        return commit,cursor+len(entries),False,entries


async def receive(reader, timeout=4):
    size=struct.unpack(">I",await asyncio.wait_for(reader.readexactly(4),timeout))[0]
    assert 27<=size<=1024*1024
    message=await asyncio.wait_for(reader.readexactly(size),timeout)
    assert message.startswith(MAGIC+bytes([11]))
    committed,cursor,resync,count=struct.unpack_from(">QQBI",message,6)
    offset=27
    records=[]
    for _ in range(count):
        index,term,length=struct.unpack_from(">QQI",message,offset)
        offset+=20
        records.append((index,term,message[offset:offset+length]))
        offset+=length
    assert offset==len(message)
    return committed,cursor,bool(resync),records


async def subscribe(port,cursor=0):
    reader,writer=await asyncio.open_connection("127.0.0.1",port)
    payload=MAGIC+bytes([10])+struct.pack(">QI",cursor,8)
    writer.write(struct.pack(">I",len(payload))+payload)
    await writer.drain()
    return reader,writer


async def run():
    fake=FakeLog()
    gateway=Gateway([19991],max_clients=2,poll_interval=.02,max_backlog=2)
    async def discover():
        gateway._leader=19991
        return 19991
    gateway.discover_leader=discover
    with patch("tickraft_stream_gateway.read_page",side_effect=fake.read):
        server=await asyncio.start_server(gateway.handle,"127.0.0.1",0)
        port=server.sockets[0].getsockname()[1]
        writers=[]
        try:
            first,one=await subscribe(port)
            writers.append(one)
            assert await receive(first)==(1,1,False,[(1,1,b"first\x00payload")])
            second,two=await subscribe(port)
            writers.append(two)
            assert await receive(second)==(1,1,False,[(1,1,b"first\x00payload")])
            # A third concurrent connection is rejected; active streams
            # remain healthy and do not block the listening socket.
            rejected,three=await subscribe(port)
            writers.append(three)
            try:
                assert await asyncio.wait_for(rejected.read(),3)==b""
            except ConnectionResetError:
                pass  # OS may reset a deliberately rejected connection
            assert gateway.active==2, gateway.active
            # Produce a burst greater than backlog. Both caught-up clients
            # must receive an explicit fail-closed RESYNC frame and EOF.
            fake.payloads.extend([f"burst-{i}".encode() for i in range(5)])
            for reader in (first,second):
                commit,cursor,resync,records=await receive(reader)
                assert commit==6 and cursor==0 and resync and not records
                assert await asyncio.wait_for(reader.read(),3)==b""
            await asyncio.sleep(.05)
            assert gateway.active==0
            # Snapshot restart is possible after overflow.
            fresh,again=await subscribe(port,cursor=0)
            writers.append(again)
            page=await receive(fresh)
            assert page[0]==6 and page[1]==6 and not page[2]
            assert [x[2] for x in page[3]]==fake.payloads
            # Deliberately malformed first message closes only that client.
            bad_reader,bad_writer=await asyncio.open_connection("127.0.0.1",port)
            writers.append(bad_writer)
            bad_writer.write(struct.pack(">I",5)+b"wrong")
            await bad_writer.drain()
            try:
                assert await asyncio.wait_for(bad_reader.read(),3)==b""
            except ConnectionResetError:
                pass  # malformed handshake is closed immediately
            print("PASS 2 live streams, max-client rejection, overflow RESYNC, "
                  "EOF, new snapshot and malformed-session isolation",flush=True)
        finally:
            for writer in writers:
                writer.close()
                with contextlib.suppress(ConnectionResetError, BrokenPipeError, OSError):
                    await writer.wait_closed()
            server.close()
            await server.wait_closed()


if __name__=="__main__":
    asyncio.run(run())
