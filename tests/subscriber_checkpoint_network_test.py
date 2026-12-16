#!/usr/bin/env python3
"""M6: a network subscription resumed from the last fsynced CLI page cursor."""
import socket
import struct
import sys
import tempfile
import threading
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from tickraft_stream_client import consume,load_checkpoint
from tickraft_stream_gateway import response_frame
from tickraft_subscriber import MAGIC,recv_exact


def exercise(initial_cursor,index,payload,checkpoint):
    with socket.socket() as server:
        server.bind(("127.0.0.1",0))
        server.listen(1)
        port=server.getsockname()[1]
        observations=[]
        errors=[]
        def responder():
            try:
                conn,_=server.accept()
                with conn:
                    conn.settimeout(4)
                    size=struct.unpack(">I",recv_exact(conn,4))[0]
                    frame=recv_exact(conn,size)
                    assert frame.startswith(MAGIC+bytes([10]))
                    cursor,limit=struct.unpack_from(">QI",frame,6)
                    observations.append(cursor)
                    assert cursor==initial_cursor and limit==4
                    conn.sendall(response_frame(index,index,False,[(index,1,payload)]))
            except Exception as error:
                errors.append(error)
        thread=threading.Thread(target=responder)
        thread.start()
        consume(port,load_checkpoint(checkpoint),4,1,checkpoint)
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert not errors,errors
        assert observations==[initial_cursor]
        assert load_checkpoint(checkpoint)==index


def main():
    with tempfile.TemporaryDirectory(prefix="tickraft-cli-resume-") as directory:
        checkpoint=Path(directory)/"client.cursor"
        exercise(0,1,b"first\x00record",checkpoint)
        exercise(1,2,b"second\x00record",checkpoint)
        assert checkpoint.is_file()
    print("PASS live framed TCP page delivery and durable resume at next committed index")


if __name__=="__main__":
    main()
