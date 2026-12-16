#!/usr/bin/env python3
"""Repeat scheduled offered-load experiments and preserve per-run observations.

Each repetition uses fresh three-node Raft WALs and a new gateway. Median and
observed min/max across runs are descriptive, not confidence intervals.
"""
import argparse
import json
from pathlib import Path
import statistics

from benchmark_offered_load import trial


def summarize(rows):
    if not rows:
        raise ValueError("no observations")
    expected=(rows[0]["subscribers"], rows[0]["target_offered_rate_events_per_s"],
              rows[0]["unique_committed_entries"])
    for row in rows:
        assert (row["subscribers"],row["target_offered_rate_events_per_s"],
                row["unique_committed_entries"])==expected
        assert row["ordered_delivery_and_durable_replicated_history"] is True
        assert row["fanout_copies_received"]==row["subscribers"]*row["unique_committed_entries"]
    field_names={
        "commit_events_per_s": lambda r:r["achieved_commit_rate_events_per_s"],
        "delivery_p95_sample_ms":lambda r:r["submit_start_to_receive_ms"]["p95_sample"],
        "delivery_p99_sample_ms":lambda r:r["submit_start_to_receive_ms"]["p99_sample"],
        "delivery_max_ms":lambda r:r["submit_start_to_receive_ms"]["maximum"],
        "scheduler_delay_max_ms":lambda r:r["scheduler_release_delay_ms"]["maximum"],
    }
    return {
        "subscribers":expected[0],
        "target_offered_rate_events_per_s":expected[1],
        "events_per_repetition":expected[2],
        "repetitions":len(rows),
        "all_ordering_and_durable_history_verified":True,
        "descriptive_statistics":{
            name:{
                "median":round(statistics.median(fn(r) for r in rows),3),
                "minimum":round(min(fn(r) for r in rows),3),
                "maximum":round(max(fn(r) for r in rows),3),
            } for name,fn in field_names.items()
        },
        "runs":rows,
    }


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable")
    parser.add_argument("--subscribers",type=int,default=8)
    parser.add_argument("--rate",type=float,default=60.0)
    parser.add_argument("--events",type=int,default=60)
    parser.add_argument("--workers",type=int,default=8)
    parser.add_argument("--repetitions",type=int,default=3)
    parser.add_argument("--output",type=Path)
    a=parser.parse_args()
    if not 1<=a.subscribers<=8 or not 1<a.rate<=500:
        parser.error("invalid subscriber count or rate")
    if not 1<=a.events<=200 or not 1<=a.workers<=16 or not 2<=a.repetitions<=10:
        parser.error("invalid event/worker/repetition count")
    observed=[]
    for i in range(a.repetitions):
        row=trial(str(a.executable.resolve()) if isinstance(a.executable,Path) else str(Path(a.executable).resolve()),
                  a.subscribers,a.rate,a.events,a.workers,i+1)
        observed.append(row)
        print(f"repetition={i+1} committed={row['unique_committed_entries']} "
              f"delivered={row['fanout_copies_received']} "
              f"p95_sample_ms={row['submit_start_to_receive_ms']['p95_sample']}",flush=True)
    summary=summarize(observed)
    report={
        "scope":"Independent restarted 3-node local Raft clusters on one CI host; "
                "scheduled offered load; short repetitions, not a soak/SLA",
        "result":summary,
    }
    if a.output:
        a.output.parent.mkdir(parents=True,exist_ok=True)
        a.output.write_text(json.dumps(report,indent=2)+chr(10))
    print(json.dumps(report,indent=2),flush=True)


if __name__=="__main__":
    main()
