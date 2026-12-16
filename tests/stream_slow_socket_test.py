#!/usr/bin/env python3
"""A non-reading socket must not stall an independent live stream.

Uses a fake committed-log backend and real TCP sockets. This isolates the
gateway's transport backpressure from Raft election/replication timing.
"""
import asyncio
import contextlib
import struct
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from tickraft_stream_gateway import Gateway
from tickraft_subscriber import MAGIC

COUNT=500
PAYLOAD=b"z"*(32*1024)


def fake_read(_port,cursor,limit):
    count=min(limit,COUNT-cursor)
    records=[(cursor+i,1,PAYLOAD) for i in range(1,count+1)]
    return COUNT,cursor+count,False,records


async def connect(port):
    reader,writer=await asyncio.open_connection("127.0.0.1",port)
    wire=MAGIC+bytes([10])+struct.pack(">QI",0,8)
    writer.write(struct.pack(">I",len(wire))+wire)
    await writer.drain()
    return reader,writer


async def one_frame(reader):
    size=struct.unpack(">I",await asyncio.wait_for(reader.readexactly(4),5))[0]
    assert size<=1024*1024
    message=await asyncio.wait_for(reader.readexactly(size),5)
    assert message.startswith(MAGIC+bytes([11]))
    committed,cursor,resync,count=struct.unpack_from(">QQBI",message,6)
    assert committed==COUNT and not resync and count==8
    assert 1<=cursor<=COUNT
    return cursor


async def main():
    gateway=Gateway([19000],max_clients=2,poll_interval=.02,max_backlog=1000)
    async def leader():
        gateway._leader=19000
        return 19000
    gateway.discover_leader=leader
    with patch("tickraft_stream_gateway.read_page",side_effect=fake_read):
        server=await asyncio.start_server(gateway.handle,"127.0.0.1",0)
        port=server.sockets[0].getsockname()[1]
        writers=[]
        try:
            # Intentionally never read from the first TCP connection.
            slow_reader,slow=await connect(port)
            writers.append(slow)
            await asyncio.sleep(.1)
            fast_reader,fast=await connect(port)
            writers.append(fast)
            last=0
            for _ in range(3):
                next_cursor=await one_frame(fast_reader)
                assert next_cursor>last
                last=next_cursor
            assert last==24, "healthy subscriber was blocked by slow peer"
            fast.close()
            await fast.wait_closed()
            deadline=asyncio.get_running_loop().time()+10
            while gateway.active:
                if asyncio.get_running_loop().time()>deadline:
                    raise AssertionError("slow reader retained its session despite bounded writes")
                await asyncio.sleep(.05)
            # All client slots have been released, even though one stopped reading.
            assert gateway.active==0
            del slow_reader
            print("PASS non-reading TCP consumer disconnected; independent "
                  "subscriber received 24 ordered updates",flush=True)
        finally:
            for writer in writers:
                writer.close()
                try:
                    await asyncio.wait_for(writer.wait_closed(),.5)
                except (Exception, asyncio.TimeoutError):
                    writer.transport.abort()
            server.close()
            await server.wait_closed()


if __name__=="__main__":
    asyncio.run(main())
