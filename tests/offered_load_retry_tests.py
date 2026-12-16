#!/usr/bin/env python3
"""Scheduled-load retry test: same durable request ID across temporary rejection."""
import sys
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
import benchmark_offered_load as benchmark


def main():
    attempted=[]
    original_submit=benchmark.submit_id
    original_status=benchmark.status
    original_sleep=benchmark.time.sleep
    try:
        def send(port,request_id,payload):
            attempted.append((port,request_id,payload))
            if len(attempted)==1:
                return False,1,0
            return True,1,7
        benchmark.submit_id=send
        benchmark.status=lambda port:{"leader":port==222}
        benchmark.time.sleep=lambda _:None
        n,index,started,finished,attempts=benchmark.one_submission(
            [111,222],111,b"binary\x00payload",3,"bench:3")
        assert (n,index,attempts)==(3,7,2)
        assert started<=finished
        assert attempted==[
            (111,"bench:3",b"binary\x00payload"),
            (222,"bench:3",b"binary\x00payload"),
        ]
        print("PASS idempotent retry retains payload and request ID, "
              "discovers new leader and counts attempts")
    finally:
        benchmark.submit_id=original_submit
        benchmark.status=original_status
        benchmark.time.sleep=original_sleep


if __name__=="__main__":
    main()
