#!/usr/bin/env python3
"""Validate existing TickRaft CI benchmark JSON and emit a scoped acceptance report.

Exits nonzero when an input is missing, malformed, contradictory or contains a
failed test-integrity flag. Does not invent SLA bounds or performance targets.
"""
import argparse
import datetime
import hashlib
import json
import math
from pathlib import Path


def require(condition, label):
    if not condition:
        raise ValueError(label)


def positive(value, label, allow_zero=False):
    require(isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and (value >= 0 if allow_zero else value > 0),
            f"invalid {label}")
    return value


def timing(obj, label):
    require(isinstance(obj, dict), f"invalid timing block {label}")
    values = [positive(obj[key], f"{label}.{key}", allow_zero=True)
              for key in ("median", "p95_sample", "maximum") if key in obj]
    require(len(values) >= 2, f"insufficient timing values {label}")
    require(values[0] <= values[-1], f"inconsistent timing {label}")


def validate_failover(data):
    trials = data["trials"]
    require(isinstance(trials, list) and trials, "empty failover trials")
    require(data["successful_trials"] == len(trials), "failed failover trials")
    for item in trials:
        require(item["failed_leader"] != item["replacement_leader"],
                "failed leader re-elected")
        require(item["committed_entries_survived"] == 2, "lost committed entry")
        positive(item["leader_recovery_ms"], "leader recovery")
        positive(item["next_commit_ms"], "next commit")
        require(item["next_commit_ms"] >= item["leader_recovery_ms"],
                "commit occurs before leader recovery")
    for name in ("leader_recovery_ms", "next_commit_ms"):
        summary = data[name]
        positive(summary["median"], name + " median")
        positive(summary["maximum"], name + " max")
        require(summary["maximum"] >= summary["median"], "invalid recovery summary")
    return {"trials": len(trials), "all_committed_histories_survived": True}


def validate_fanout(data):
    rows = data["results"]
    require(isinstance(rows, list) and rows, "empty fanout results")
    for item in rows:
        subscribers = item["subscribers"]
        entries = item["submitted_entries"]
        require(isinstance(subscribers, int) and subscribers > 0, "invalid subscriber count")
        require(isinstance(entries, int) and entries > 0, "invalid submitted count")
        require(item["delivered_entries"] == entries * subscribers,
                "fanout missing or extra copies")
        require(item["all_subscribers_in_order"] is True,
                "out-of-order subscriber delivery")
        require(item["durable_history_verified"] is True,
                "durable history mismatch")
        positive(item["observed_delivery_rate_events_per_s"], "fanout rate")
        timing(item["submit_to_receive_ms"], "fanout latency")
    return {"scenarios": len(rows), "all_copies_delivered": True}


def validate_offered(data):
    cases = data["cases"]
    require(isinstance(cases, list) and cases, "empty offered-load cases")
    for item in cases:
        entries = item["unique_committed_entries"]
        subscribers = item["subscribers"]
        require(isinstance(entries, int) and entries > 0, "invalid offered entry count")
        require(isinstance(subscribers, int) and subscribers > 0,
                "invalid offered subscriber count")
        require(item["fanout_copies_received"] == entries * subscribers,
                "offered-load missing/extra delivered copies")
        require(item["ordered_delivery_and_durable_replicated_history"] is True,
                "offered-load consistency check failed")
        positive(item["target_offered_rate_events_per_s"], "target rate")
        positive(item["achieved_commit_rate_events_per_s"], "commit rate")
        positive(item["observed_delivery_rate_copies_per_s"], "delivery rate")
        timing(item["scheduler_release_delay_ms"], "scheduler delay")
        timing(item["submit_start_to_receive_ms"], "submit-to-delivery")
        latency = item["submit_start_to_receive_ms"]
        require(latency.get("sample_count") == entries * subscribers,
                "observed latency sample count mismatch")
        require(latency.get("percentile_method") == "linear_interpolation_n_minus_1",
                "unknown observed percentile estimator")
        if "p99_sample" in latency:
            positive(latency["p99_sample"], "submit-to-delivery p99", allow_zero=True)
            require(latency["p95_sample"] <= latency["p99_sample"] <= latency["maximum"],
                    "invalid observed p99 order")
    return {"scenarios": len(cases), "all_copies_and_histories_verified": True}


INPUTS = {
    "failover": ("failover-report.json", validate_failover),
    "paced_fanout": ("subscriber-fanout-report.json", validate_fanout),
    "closed_loop_fanout": ("subscriber-load-report.json", validate_fanout),
    "scheduled_load": ("offered-load-report.json", validate_offered),
    "high_rate_load": ("offered-load-high-rate.json", validate_offered),
    "extended_load": ("offered-load-extended.json", validate_offered),
}


def collect(folder):
    evidence = {}
    for label, (filename, validator) in INPUTS.items():
        path = folder / filename
        raw = path.read_bytes()
        data = json.loads(raw.decode("utf-8"))
        checked = validator(data)
        evidence[label] = {
            "source_file": filename,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "validated": True,
            **checked,
        }
    return {
        "report_type": "tickraft_ci_measurement_integrity_v1",
        "created_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "status": "PASS",
        "meaning": "Benchmark JSON contents present and internally consistent; "
                   "all asserted delivery and durability flags were true.",
        "limitations": "No production security assessment, external-cluster validation, "
                       "saturation limit, p99 guarantee, or sustained-load SLA established.",
        "evidence": evidence,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = collect(args.input_dir)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
