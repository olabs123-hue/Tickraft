#!/usr/bin/env python3
"""Open-loop scheduled arrival experiment for TickRaft subscriber fan-out.

A monotonic-clock scheduler releases requests at predetermined absolute times,
without waiting for the previous request to finish. Multiple worker threads
send synchronous client RPCs. Measures scheduled-start delay, commit throughput,
and submit-start -> full subscriber frame receipt for each distinct payload.

This is a bounded client-side offered-load approximation: Python scheduler
jitter, the GIL and OS scheduling are measured, not eliminated. It is not a
hardware-isolated or distributed load generator and does not establish SLOs.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import struct
import statistics
import subprocess
import sys
import tempfile
import time

from benchmark_subscribers import (
    ROOT, open_subscriber, percentile, read_all, recv_page, stop_processes,
)
sys.path.insert(0,str(ROOT/"tests"))
from client_failover_test import ports, status, wait_for_stable_leader
from idempotency_failover_test import submit_id
from replica_state_checks import assert_equal_committed_histories


def one_submission(node_ports, preferred_leader, payload, number, request_id):
    """Bounded retry of identical durable request ID after ambiguous rejection.

    The measured interval begins before the first attempt; retries count toward
    submit-to-subscriber latency, not silently removed from measurements.
    """
    started=time.monotonic_ns()
    deadline=time.monotonic()+12
    attempts=0
    last_error="no response"
    while time.monotonic()<deadline:
        candidate=preferred_leader
        if attempts:
            for port in node_ports:
                try:
                    if status(port)["leader"]:
                        candidate=port
                        break
                except (OSError,RuntimeError,AssertionError,TimeoutError):
                    continue
        attempts+=1
        try:
            ok,_,index=submit_id(candidate,request_id,payload)
            if ok and index>0:
                return number,index,started,time.monotonic_ns(),attempts
            last_error=f"not committed index={index}"
        except (OSError,RuntimeError,AssertionError,TimeoutError) as error:
            last_error=type(error).__name__
        time.sleep(.035)
    raise AssertionError(
        f"submission {number} did not commit after {attempts} attempts: {last_error}")


def trial(executable, subscribers_count, rate, events, workers, scenario):
    node_ports=ports()
    gateway_port=ports()[0]
    processes=[]
    connections=[]
    with tempfile.TemporaryDirectory(prefix="tickraft-offered-load-") as folder:
        folder=Path(folder)
        try:
            for node in range(3):
                processes.append(subprocess.Popen(
                    [executable,str(node),*map(str,node_ports),
                     str(folder/f"node{node}.state")],
                    stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL))
            leader=wait_for_stable_leader(node_ports,{0,1,2},timeout=18)
            gateway=subprocess.Popen(
                [sys.executable,str(ROOT/"scripts"/"tickraft_stream_gateway.py"),
                 "--listen",str(gateway_port),"--peers",*map(str,node_ports),
                 "--max-clients",str(max(8,subscribers_count)),
                 "--max-backlog",str(max(128,events*2)),
                 "--poll-interval","0.03"],
                stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
            processes.append(gateway)
            ready=gateway.stdout.readline().strip()
            if ready!=f"STREAM_READY {gateway_port}":
                raise AssertionError(f"gateway did not start: {ready!r}")
            for _ in range(subscribers_count):
                connection=open_subscriber(gateway_port)
                connections.append(connection)
                if recv_page(connection)!=(0,0,[]):
                    raise AssertionError("nonempty initial snapshot")
            payloads=[
                f"offered:{scenario}:{n:04d}".encode()+bytes([0])+b"market"
                for n in range(events)
            ]
            scheduled=[]
            with ThreadPoolExecutor(max_workers=subscribers_count) as readers:
                read_futures=[readers.submit(read_all,conn,events) for conn in connections]
                with ThreadPoolExecutor(max_workers=workers) as submitters:
                    origin=time.monotonic_ns()+100_000_000
                    pending=[]
                    period_ns=1_000_000_000/rate
                    for n,payload in enumerate(payloads):
                        deadline=origin+round(n*period_ns)
                        scheduled.append(deadline)
                        remaining=(deadline-time.monotonic_ns())/1e9
                        if remaining>0:
                            time.sleep(remaining)
                        pending.append(submitters.submit(
                            one_submission,node_ports,node_ports[leader],
                            payload,n,f"tickraft-benchmark:{scenario}:{n}"))
                    results=[future.result(timeout=25) for future in pending]
                received=[future.result(timeout=25) for future in read_futures]
            submitted_by_index={}
            committed_finish=[]
            delays=[]
            attempts_per_request=[]
            for n,index,started,completed,attempts in results:
                attempts_per_request.append(attempts)
                if index in submitted_by_index:
                    raise AssertionError(f"duplicate committed Raft index {index}")
                submitted_by_index[index]=(payloads[n],started,n)
                committed_finish.append(completed)
                delays.append((started-scheduled[n])/1e6)
            expected=set(range(1,events+1))
            if set(submitted_by_index)!=expected:
                raise AssertionError("missing/extra committed Raft indexes")
            durations=[]
            last_received=0
            for observer in received:
                if set(observer)!=expected:
                    raise AssertionError("subscriber missing expected records")
                for index,(payload,received_at) in observer.items():
                    expected_payload,started,_=submitted_by_index[index]
                    if payload!=expected_payload or received_at<started:
                        raise AssertionError(f"wrong/early subscriber payload {index}")
                    durations.append((received_at-started)/1e6)
                    last_received=max(last_received,received_at)
            histories=assert_equal_committed_histories(
                [folder/f"node{node}.state" for node in range(3)],
                minimum_entries=events)
            def envelope(sequence, payload):
                request_id=f"tickraft-benchmark:{scenario}:{sequence}".encode("ascii")
                return (b"TID2"+bytes([len(request_id)])+
                        struct.pack(">I",len(payload))+request_id+payload)
            expected_log=[
                envelope(submitted_by_index[index][2],submitted_by_index[index][0])
                for index in range(1,events+1)]
            if len(histories)!=events or [entry[1] for entry in histories]!=expected_log:
                raise AssertionError("committed histories diverged from scheduled submissions")
            submitted_span=max(1,max(committed_finish)-min(start for _,_,start,_,_ in results))/1e9
            delivered_span=max(1,last_received-min(start for _,_,start,_,_ in results))/1e9
            return {
                "subscribers":subscribers_count,
                "target_offered_rate_events_per_s":rate,
                "submission_workers":workers,
                "total_submit_attempts":sum(attempts_per_request),
                "requests_retried":sum(x>1 for x in attempts_per_request),
                "unique_committed_entries":events,
                "fanout_copies_received":events*subscribers_count,
                "achieved_commit_rate_events_per_s":round(events/submitted_span,3),
                "observed_delivery_rate_copies_per_s":round(
                    events*subscribers_count/delivered_span,3),
                "scheduler_release_delay_ms":{
                    "median":round(statistics.median(delays),3),
                    "p95_sample":round(percentile(delays,95),3),
                    "maximum":round(max(delays),3),
                },
                "submit_start_to_receive_ms":{
                    "sample_count":len(durations),
                    "percentile_method":"linear_interpolation_n_minus_1",
                    "median":round(statistics.median(durations),3),
                    "p95_sample":round(percentile(durations,95),3),
                    "p99_sample":round(percentile(durations,99),3),
                    "maximum":round(max(durations),3),
                },
                "ordered_delivery_and_durable_replicated_history":True,
            }
        finally:
            for connection in connections:
                connection.close()
            stop_processes(processes)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable")
    parser.add_argument("--subscribers",type=int,nargs="+",default=[4,8])
    parser.add_argument("--rates",type=float,nargs="+",default=[15.0,30.0])
    parser.add_argument("--events",type=int,default=20)
    parser.add_argument("--workers",type=int,default=4)
    parser.add_argument("--output",type=Path)
    args=parser.parse_args()
    if not 1<=args.events<=200 or not 1<=args.workers<=16:
        parser.error("events must be 1..200 and workers 1..16")
    if any(not 1<=x<=8 for x in args.subscribers):
        parser.error("subscribers must be between 1 and 8")
    if any(not 0<x<=500 for x in args.rates):
        parser.error("offered rates must be positive and <=500")
    executable=str(Path(args.executable).resolve())
    cases=[]
    for subscribers_count in args.subscribers:
        for offered in args.rates:
            outcome=trial(executable,subscribers_count,offered,
                          args.events,args.workers,len(cases)+1)
            cases.append(outcome)
            print(f"{subscribers_count} clients @ {offered:g}/s: "
                  f"commit={outcome['achieved_commit_rate_events_per_s']}/s, "
                  f"p95(observed)={outcome['submit_start_to_receive_ms']['p95_sample']}ms, "
                  f"copies={outcome['fanout_copies_received']}",flush=True)
    report={
        "method":"absolute monotonic-clock scheduled submission release; "
                  "multiple client workers; idempotent retry of ambiguous failures; three local C++ Raft processes; "
                 "separate asyncio subscriber gateway",
        "caveat":"This is a client-side scheduled offered-load experiment, "
                 "not a guaranteed independent network arrival process; "
                 "scheduler release delays are reported. Each scenario is "
                 "a short sample, not sustained saturation or SLA evidence.",
        "cases":cases,
    }
    if args.output:
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,indent=2),flush=True)


if __name__=="__main__":
    main()
