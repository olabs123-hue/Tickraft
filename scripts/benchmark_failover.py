#!/usr/bin/env python3
"""Measure actual 3-process leader recovery and committed-log survival.

Usage: python3 scripts/benchmark_failover.py ./build/tickraft_auto_node
       python3 scripts/benchmark_failover.py ./build/tickraft_auto_node --trials 5 --output failover.json

These are loopback wall-clock observations from the test client, NOT wire
latency, CPU benchmarks, or guaranteed upper bounds. Failed trials fail the run.
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from client_failover_test import ports, status, submit, wait_for_stable_leader, wait_for_committed
from replica_state_checks import assert_equal_committed_histories


def run_trial(executable, trial_number):
    network_ports = ports()
    with tempfile.TemporaryDirectory(prefix="tickraft-measured-failover-") as root:
        base = Path(root)
        children = {}
        try:
            for node_id in range(3):
                argv = [executable, str(node_id), *map(str, network_ports),
                        str(base / f"node{node_id}.state")]
                children[node_id] = subprocess.Popen(
                    argv, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            first_leader = wait_for_stable_leader(network_ports, {0, 1, 2}, timeout=18)
            first_payload = f"trial-{trial_number}:before".encode()
            committed, _, index = submit(network_ports[first_leader], first_payload)
            if not committed or index != 1:
                raise AssertionError("first client entry was not committed at index 1")
            wait_for_committed(network_ports, {0, 1, 2}, 1, first_payload, timeout=12)
            children[first_leader].kill()
            children[first_leader].wait(timeout=3)
            failure_at = time.monotonic_ns()
            survivors = {0, 1, 2} - {first_leader}
            next_leader = wait_for_stable_leader(network_ports, survivors, timeout=18)
            elected_at = time.monotonic_ns()
            second_payload = f"trial-{trial_number}:after".encode()
            accepted, _, next_index = submit(network_ports[next_leader], second_payload)
            if not accepted or next_index != 2:
                raise AssertionError("replacement failed to commit the next entry")
            wait_for_committed(network_ports, survivors, 2, second_payload, timeout=12)
            recovered_at = time.monotonic_ns()
            history = assert_equal_committed_histories(
                [base / f"node{node_id}.state" for node_id in sorted(survivors)],
                minimum_entries=2)
            if [entry[1] for entry in history] != [first_payload, second_payload]:
                raise AssertionError("replacement lost or reordered committed data")
            return {
                "trial": trial_number,
                "failed_leader": first_leader,
                "replacement_leader": next_leader,
                "leader_recovery_ms": round((elected_at - failure_at) / 1e6, 3),
                "next_commit_ms": round((recovered_at - failure_at) / 1e6, 3),
                "committed_entries_survived": 2,
            }
        finally:
            for child in children.values():
                if child.poll() is None:
                    child.terminate()
            for child in children.values():
                try:
                    child.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=3)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable")
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.trials <= 100:
        parser.error("--trials must be 1..100")
    executable = str(Path(args.executable).resolve())
    trials = []
    for n in range(1, args.trials + 1):
        result = run_trial(executable, n)
        trials.append(result)
        print(f"trial {n}/{args.trials}: recovery={result['leader_recovery_ms']} ms, "
              f"next_commit={result['next_commit_ms']} ms", flush=True)
    leader = [result["leader_recovery_ms"] for result in trials]
    end_to_end = [result["next_commit_ms"] for result in trials]
    report = {
        "scope": "3 local TCP processes; SIGKILL of elected leader; "
                 "time begins after kill and reap; stable-leader polling, "
                 "then next majority commit and durable-history comparison",
        "trials": trials,
        "successful_trials": len(trials),
        "leader_recovery_ms": {
            "median": round(statistics.median(leader), 3),
            "maximum": max(leader),
        },
        "next_commit_ms": {
            "median": round(statistics.median(end_to_end), 3),
            "maximum": max(end_to_end),
        },
    }
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
