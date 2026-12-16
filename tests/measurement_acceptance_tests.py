#!/usr/bin/env python3
"""M8 acceptance evidence must reject missing copies and false integrity flags."""
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from validate_measurements import INPUTS, collect


def valid_fixture():
    summary={"median":2.0,"p95_sample":3.0,"maximum":4.0}
    failover={
        "trials":[{"failed_leader":0,"replacement_leader":1,
                   "committed_entries_survived":2,
                   "leader_recovery_ms":2.0,"next_commit_ms":3.0}],
        "successful_trials":1,
        "leader_recovery_ms":{"median":2.0,"maximum":2.0},
        "next_commit_ms":{"median":3.0,"maximum":3.0},
    }
    fanout={"results":[{
        "subscribers":2,"submitted_entries":3,"delivered_entries":6,
        "all_subscribers_in_order":True,"durable_history_verified":True,
        "observed_delivery_rate_events_per_s":7.0,
        "submit_to_receive_ms":summary}]}
    offered_summary={**summary,"p99_sample":3.5,
                     "sample_count":6,
                     "percentile_method":"linear_interpolation_n_minus_1"}
    offered={"cases":[{
        "unique_committed_entries":3,"subscribers":2,
        "fanout_copies_received":6,
        "ordered_delivery_and_durable_replicated_history":True,
        "target_offered_rate_events_per_s":6.0,
        "achieved_commit_rate_events_per_s":5.0,
        "observed_delivery_rate_copies_per_s":9.0,
        "scheduler_release_delay_ms":summary,
        "submit_start_to_receive_ms":offered_summary}]}
    return failover,fanout,offered


def main():
    failover,fanout,offered=valid_fixture()
    with tempfile.TemporaryDirectory(prefix="tickraft-acceptance-test-") as directory:
        folder=Path(directory)
        for label,(filename,_) in INPUTS.items():
            sample=failover if label=="failover" else (
                fanout if "fanout" in label else offered)
            (folder/filename).write_text(json.dumps(sample))
        result=collect(folder)
        assert result["status"]=="PASS"
        assert len(result["evidence"])==6
        # An actual missing subscriber copy must cause a hard failure.
        path=folder/INPUTS["extended_load"][0]
        data=json.loads(path.read_text())
        data["cases"][0]["fanout_copies_received"]=5
        path.write_text(json.dumps(data))
        try:
            collect(folder)
        except ValueError as error:
            assert "missing/extra" in str(error)
        else:
            raise AssertionError("missing delivery was incorrectly accepted")
        # Reject fabricated sample totals even when copy counts look valid.
        data["cases"][0]["fanout_copies_received"]=6
        data["cases"][0]["submit_start_to_receive_ms"]["sample_count"]=5
        path.write_text(json.dumps(data))
        try:
            collect(folder)
        except ValueError as error:
            assert "sample count" in str(error)
        else:
            raise AssertionError("fabricated latency sample count was accepted")
        data["cases"][0]["submit_start_to_receive_ms"]["sample_count"]=6
        # Reject a tail quantile that falls below the reported p95.
        data["cases"][0]["fanout_copies_received"]=6
        data["cases"][0]["submit_start_to_receive_ms"]["p99_sample"]=2.5
        path.write_text(json.dumps(data))
        try:
            collect(folder)
        except ValueError as error:
            assert "p99" in str(error)
        else:
            raise AssertionError("invalid p99 summary was accepted")
        data["cases"][0]["submit_start_to_receive_ms"]["p99_sample"]=3.5
        data["cases"][0]["fanout_copies_received"]=6
        data["cases"][0]["ordered_delivery_and_durable_replicated_history"]=False
        path.write_text(json.dumps(data))
        try:
            collect(folder)
        except ValueError as error:
            assert "consistency" in str(error)
        else:
            raise AssertionError("false durable history flag was accepted")
    print("PASS evidence hashes and all six reports; reject missing deliveries "
          "and failed durable-history flags")


if __name__=="__main__":
    main()
