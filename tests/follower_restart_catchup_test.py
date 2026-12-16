#!/usr/bin/env python3
"""Exercise follower process restarts and catch-up without sacrificing quorum.

The leader stays alive for each commit. Both followers are stopped and
restarted sequentially from their original durable WAL paths. This tests
catch-up after missed entries, not simultaneous two-node quorum loss.
"""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parent))
from client_failover_test import ports, status, submit, wait_for_stable_leader, wait_for_committed
from replica_state_checks import assert_equal_committed_histories


def main(executable):
    assigned=ports()
    processes={}
    with tempfile.TemporaryDirectory(prefix="tickraft-restart-catchup-") as root:
        paths={i:Path(root)/f"node{i}.state" for i in range(3)}
        def start(node):
            processes[node]=subprocess.Popen(
                [executable,str(node),*map(str,assigned),str(paths[node])],
                stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        try:
            for node in range(3):
                start(node)
            leader=wait_for_stable_leader(assigned,{0,1,2},timeout=18)
            followers=[x for x in range(3) if x!=leader]
            expected=[]
            for follower in followers:
                processes[follower].terminate()
                processes[follower].wait(timeout=3)
                for _ in range(3):
                    payload=f"missed-by-{follower}:{len(expected)}".encode()+b"\x00tick"
                    accepted,_,index=submit(assigned[leader],payload)
                    assert accepted and index==len(expected)+1, (
                        "quorum commit failed with one follower offline")
                    expected.append(payload)
                start(follower)
                wait_for_committed(assigned,{0,1,2},len(expected),expected[-1],timeout=15)
                check=assert_equal_committed_histories(
                    [paths[x] for x in range(3)],minimum_entries=len(expected))
                assert [entry[1] for entry in check]==expected
            for node in range(3):
                state=status(assigned[node])
                assert state["commit"]==len(expected) and state["count"]==len(expected)
            print(f"PASS sequential follower restarts; {len(expected)} committed "
                  "binary entries persisted identically across 3 WALs",flush=True)
        finally:
            for process in processes.values():
                if process.poll() is None:
                    process.terminate()
            for process in processes.values():
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)


if __name__=="__main__":
    if len(sys.argv)!=2:
        raise SystemExit("usage: follower_restart_catchup_test.py <tickraft_auto_node>")
    main(sys.argv[1])
