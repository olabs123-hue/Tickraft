#!/usr/bin/env python3
"""Measure committed-submit-to-subscriber delivery through three real Raft nodes.

Scope: Linux loopback, three local processes, separate asyncio stream gateway,
one elected Raft leader, and up to 8 simultaneous subscriber connections.
This measures client-observed latency from just BEFORE submit RPC to completed
receipt of that event's subscriber frame, including Raft commit, gateway
polling, buffering, and client scheduling. It is NOT wire-only latency or a
sustained throughput benchmark.

Example:
 python3 scripts/benchmark_subscribers.py ./build/tickraft_auto_node \\
   --subscribers 1 2 4 --events 12 --interval-ms 30 \\
   --output build/subscriber-report.json
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"tests"))
from client_failover_test import ports, submit, wait_for_stable_leader, recv_exact
from replica_state_checks import assert_equal_committed_histories

MAGIC=b"TRPC"+bytes([1])


def percentile(samples, percent):
    ordered=sorted(samples)
    position=(len(ordered)-1)*percent/100
    lo=int(position)
    hi=min(len(ordered)-1,lo+1)
    return ordered[lo]+(ordered[hi]-ordered[lo])*(position-lo)


def recv_page(connection):
    length=struct.unpack(">I",recv_exact(connection,4))[0]
    if length<27 or length>1024*1024:
        raise AssertionError("invalid stream frame length")
    packet=recv_exact(connection,length)
    if not packet.startswith(MAGIC+bytes([11])):
        raise AssertionError("invalid subscriber stream response")
    committed,cursor,resync,count=struct.unpack_from(">QQBI",packet,6)
    if resync:
        raise AssertionError(f"subscriber unexpectedly required resync at {committed}")
    if count>32:
        raise AssertionError("unbounded stream response")
    offset=27
    records=[]
    for _ in range(count):
        if offset+20>len(packet):
            raise AssertionError("truncated stream record")
        index,term,size=struct.unpack_from(">QQI",packet,offset)
        offset+=20
        if size>65535 or offset+size>len(packet):
            raise AssertionError("invalid stream payload")
        records.append((index,term,packet[offset:offset+size]))
        offset+=size
    if offset!=len(packet):
        raise AssertionError("trailing stream bytes")
    return committed,cursor,records


def open_subscriber(port):
    conn=socket.create_connection(("127.0.0.1",port),timeout=3)
    conn.settimeout(16)
    wire=MAGIC+bytes([10])+struct.pack(">QI",0,8)
    conn.sendall(struct.pack(">I",len(wire))+wire)
    return conn


def read_all(conn,event_count):
    observed={}
    last_cursor=0
    last_index=0
    while len(observed)<event_count:
        committed,cursor,records=recv_page(conn)
        if cursor<last_cursor or committed<cursor:
            raise AssertionError("subscriber cursor regressed")
        last_cursor=cursor
        for index,_,payload in records:
            if index<=last_index:
                raise AssertionError(f"out-of-order subscriber index {index} after {last_index}")
            last_index=index
            if index in observed:
                raise AssertionError(f"duplicate subscriber event index {index}")
            observed[index]=(payload,time.monotonic_ns())
        if len(observed)>event_count:
            raise AssertionError("unexpected extra committed event")
    return observed


def stop_processes(processes):
    for p in processes:
        if p.poll() is None:
            p.terminate()
    for p in processes:
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=3)
        if p.stdout is not None:
            p.stdout.close()


def trial(executable,subscriber_count,events,interval_ms,scenario):
    assigned=ports()
    gateway_port=ports()[0]
    with tempfile.TemporaryDirectory(prefix="tickraft-fanout-") as folder:
        base=Path(folder)
        processes=[]
        subscribers=[]
        try:
            for node in range(3):
                args=[executable,str(node),*map(str,assigned),
                      str(base/f"node{node}.state")]
                processes.append(subprocess.Popen(
                    args,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL))
            leader=wait_for_stable_leader(assigned,{0,1,2},timeout=18)
            gateway=subprocess.Popen([
                sys.executable,str(ROOT/"scripts"/"tickraft_stream_gateway.py"),
                "--listen",str(gateway_port),"--peers",*map(str,assigned),
                "--max-clients",str(max(subscriber_count,8)),
                "--max-backlog",str(max(128,events*2)),
                "--poll-interval","0.03",
            ],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
            processes.append(gateway)
            ready=gateway.stdout.readline().strip()
            if ready!=f"STREAM_READY {gateway_port}":
                raise AssertionError(f"gateway startup failed: {ready!r}")
            for _ in range(subscriber_count):
                conn=open_subscriber(gateway_port)
                subscribers.append(conn)
                initial=recv_page(conn)
                if initial!=(0,0,[]):
                    raise AssertionError(f"expected empty initial snapshot: {initial!r}")
            payloads=[f"benchmark:{scenario}:{i:04d}".encode()+bytes([0])+b"tick"
                      for i in range(1,events+1)]
            submitted={}
            with ThreadPoolExecutor(max_workers=subscriber_count) as pool:
                readers=[pool.submit(read_all,conn,events) for conn in subscribers]
                begin=time.monotonic_ns()
                submit_finished=begin
                for index,payload in enumerate(payloads,1):
                    submitted[index]=time.monotonic_ns()
                    accepted,_,commit_index=submit(assigned[leader],payload)
                    if not accepted or commit_index!=index:
                        raise AssertionError(
                            f"leader commit failure: expected index {index}, "
                            f"got {commit_index}, accepted={accepted}")
                    submit_finished=time.monotonic_ns()
                    if interval_ms:
                        time.sleep(interval_ms/1000)
                received=[future.result(timeout=max(18,events*.2)) for future in readers]
                finished=max(item[1] for receiver in received for item in receiver.values())
            latencies=[]
            for receiver in received:
                if set(receiver)!=set(range(1,events+1)):
                    raise AssertionError("missing subscriber event indexes")
                for index,(payload,received_ns) in receiver.items():
                    if payload!=payloads[index-1]:
                        raise AssertionError(f"mismatched event payload at {index}")
                    latencies.append((received_ns-submitted[index])/1e6)
            if any(value<0 for value in latencies):
                raise AssertionError("negative client-observed latency")
            histories=assert_equal_committed_histories(
                [base/f"node{node}.state" for node in range(3)],
                minimum_entries=events)
            if len(histories)!=events or [x[1] for x in histories]!=payloads:
                raise AssertionError("durable committed event history mismatch")
            elapsed=max(1,finished-begin)/1e9
            submission_elapsed=max(1,submit_finished-begin)/1e9
            result={
                "subscribers":subscriber_count,"submitted_entries":events,
                "delivered_entries":events*subscriber_count,
                "duration_s":round(elapsed,3),
                "submit_phase_s":round(submission_elapsed,3),
                "achieved_unique_submit_rate_per_s":round(events/submission_elapsed,2),
                "observed_delivery_rate_events_per_s":round(events*subscriber_count/elapsed,2),
                "all_subscribers_in_order":True,
                "submit_to_receive_ms":{
                    "median":round(statistics.median(latencies),3),
                    "p95_sample":round(percentile(latencies,95),3),
                    "maximum":round(max(latencies),3),
                },
                "durable_history_verified":True,
            }
            return result
        finally:
            for connection in subscribers:
                connection.close()
            stop_processes(processes)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable")
    parser.add_argument("--subscribers",type=int,nargs="+",default=[1,2,4])
    parser.add_argument("--events",type=int,default=8)
    parser.add_argument("--interval-ms",type=int,default=30)
    parser.add_argument("--output",type=Path)
    args=parser.parse_args()
    if not 1<=args.events<=1000 or not 0<=args.interval_ms<=1000:
        parser.error("events must be 1..1000, interval 0..1000 ms")
    if not args.subscribers or any(not 1<=x<=8 for x in args.subscribers):
        parser.error("subscriber counts must be 1..8")
    executable=str(Path(args.executable).resolve())
    results=[]
    for scenario,count in enumerate(args.subscribers,1):
        measured=trial(executable,count,args.events,args.interval_ms,scenario)
        results.append(measured)
        print(f"subscribers={count}: delivered={measured['delivered_entries']}, "
              f"median={measured['submit_to_receive_ms']['median']} ms, "
              f"p95_sample={measured['submit_to_receive_ms']['p95_sample']} ms",
              flush=True)
    report={
        "scope":"3 local Raft TCP nodes, separate Python asyncio gateway; "
                "client-observed submit-start to full subscriber frame receipt; "
                "includes quorum commit and gateway polling",
        "limits":"Exploratory paced workload; p95_sample is an empirical within-run "
                 "percentile, not a population estimate or SLA. "
                 "Delivery rate includes fan-out copies; not sustained market-event ingest. "
                 "Zero interval is closed-loop sequential client requests, NOT an independently offered rate.",
        "events_per_scenario":args.events,
        "submission_interval_ms":args.interval_ms,
        "results":results,
    }
    if args.output:
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,indent=2),flush=True)


if __name__=="__main__":
    main()
