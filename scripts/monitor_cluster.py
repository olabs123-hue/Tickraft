#!/usr/bin/env python3
"""Read-only one-shot TickRaft operational health probe.

Check three local Raft status endpoints plus a local TCP stream-gateway socket.
Exit 0 on healthy state, 2 on detected alert, 3 on malformed configuration.
JSON output is suitable for external scheduled monitoring; this command does
NOT schedule itself, send notifications, or prove formal consensus correctness.
"""
import argparse
import json
import socket
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from client_failover_test import status


def gateway_reachable(port, timeout=1.0):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except OSError:
        return False


def assess(states, gateway_ok, max_lag=2):
    """Use sampled statuses to detect unavailability, split leader claims and lag."""
    if max_lag < 0:
        raise ValueError("negative lag threshold")
    alerts = []
    reachable = {node: observation for node, observation in states.items()
                 if observation is not None}
    if len(reachable) < 2:
        alerts.append("RAFT_QUORUM_UNREACHABLE")
    leaders = [node for node, info in reachable.items() if info["leader"]]
    if len(leaders) > 1:
        alerts.append("MULTIPLE_REPORTED_LEADERS")
    if not leaders:
        alerts.append("NO_REPORTED_LEADER")
    if len(reachable) != len(states):
        alerts.append("NODE_UNREACHABLE")
    if reachable:
        top_commit = max(info["commit"] for info in reachable.values())
        if any(top_commit - info["commit"] > max_lag for info in reachable.values()):
            alerts.append("COMMIT_INDEX_LAG")
    else:
        top_commit = 0
    if not gateway_ok:
        alerts.append("STREAM_GATEWAY_UNREACHABLE")
    return {
        "status": "ALERT" if alerts else "OK",
        "alerts": alerts,
        "nodes_checked": len(states),
        "nodes_reachable": len(reachable),
        "leader_claims": leaders,
        "maximum_reported_commit_index": top_commit,
        "nodes": {str(node): {
            "reachable": info is not None,
            **({"leader": bool(info["leader"]), "term": info["term"],
                "commit_index": info["commit"], "entry_count": info["count"]}
               if info is not None else {})
        } for node, info in sorted(states.items())},
        "gateway_tcp_reachable": gateway_ok,
    }


def run(ports, gateway, max_lag):
    states = {}
    for node, port in enumerate(ports):
        try:
            states[node] = status(port)
        except (OSError, RuntimeError, AssertionError, TimeoutError):
            states[node] = None
    return assess(states, gateway_reachable(gateway), max_lag)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--peers", nargs=3, type=int, required=True)
    parser.add_argument("--gateway", type=int, required=True)
    parser.add_argument("--max-lag", type=int, default=2)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if any(not 1 <= port <= 65535 for port in [*args.peers, args.gateway]):
        parser.error("ports must be between 1 and 65535")
    if args.max_lag < 0:
        parser.error("--max-lag must be nonnegative")
    measurement = run(args.peers, args.gateway, args.max_lag)
    measurement["timestamp_unix_ms"] = int(time.time() * 1000)
    measurement["scope"] = (
        "One-point-in-time loopback TCP/status sampling; gateway TCP connect "
        "is not a functional subscription check; follower lag may be transient"
    )
    serialized = json.dumps(measurement, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(serialized)
    print(serialized, end="", flush=True)
    raise SystemExit(0 if measurement["status"] == "OK" else 2)


if __name__ == "__main__":
    main()
