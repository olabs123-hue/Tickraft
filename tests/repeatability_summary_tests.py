#!/usr/bin/env python3
"""M7 repeated benchmark summary rejects corrupt event counts and failed replicas."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from benchmark_repeatability import summarize


def sample(rate):
    return {
        "subscribers":2,
        "target_offered_rate_events_per_s":30.0,
        "unique_committed_entries":10,
        "fanout_copies_received":20,
        "ordered_delivery_and_durable_replicated_history":True,
        "achieved_commit_rate_events_per_s":rate,
        "submit_start_to_receive_ms":{"sample_count":20,
                                       "percentile_method":"linear_interpolation_n_minus_1",
                                       "p95_sample":20.0,"p99_sample":24.0,"maximum":25.0},
        "scheduler_release_delay_ms":{"maximum":0.5}
    }


def main():
    result=summarize([sample(29.0),sample(30.0),sample(31.0)])
    assert result["all_ordering_and_durable_history_verified"]
    assert result["descriptive_statistics"]["commit_events_per_s"]=={
        "median":30.0,"minimum":29.0,"maximum":31.0}
    assert result["descriptive_statistics"]["delivery_p99_sample_ms"]["median"]==24.0
    corrupted=sample(31.0)
    corrupted["fanout_copies_received"]=19
    try:
        summarize([sample(30.0),corrupted])
    except AssertionError:
        pass
    else:
        raise AssertionError("missing subscriber deliveries accepted")
    corrupted=sample(31.0)
    corrupted["ordered_delivery_and_durable_replicated_history"]=False
    try:
        summarize([sample(30.0),corrupted])
    except AssertionError:
        pass
    else:
        raise AssertionError("false integrity flag accepted")
    print("PASS repeated-load summary and corrupted evidence rejection")


if __name__=="__main__":
    main()
