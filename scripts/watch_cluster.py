#!/usr/bin/env python3
"""Bounded TickRaft health-watch process with JSONL samples and transition alerts.

Invocations are explicit and foreground-only: this script is not a scheduler,
does not install a service, and never sends external data without --webhook-url.
Webhook delivery requires an explicit HTTPS URL and uses stdlib urllib. Do not
include secrets in the URL; optional bearer credentials come from an env var.

Example:
 python3 scripts/watch_cluster.py --peers 19000 19001 19002 --gateway 19100 \\
   --interval 2 --samples 30 --consecutive 2 --output build/health.jsonl
"""
import argparse
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

sys.path.insert(0,str(Path(__file__).resolve().parent))
from monitor_cluster import run


def alert_transition(previous, current, failures, consecutive):
    """Emit only state changes after a configured consecutive-alert threshold."""
    if current["status"] == "OK":
        if previous == "ALERT":
            return "RECOVERED", "OK", 0
        return None, "OK", 0
    failures += 1
    if failures >= consecutive and previous != "ALERT":
        return "FIRING", "ALERT", failures
    return None, previous, failures


def safe_webhook_url(url):
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname or parts.username or parts.password:
        raise ValueError("webhook must be a non-empty HTTPS URL without embedded credentials")
    if parts.fragment:
        raise ValueError("webhook URL must not contain a fragment")
    return url


def notify_webhook(url, event, token=None, timeout=3.0):
    # No full cluster status, node addresses, logs or secrets leave the process.
    body = json.dumps({
        "source": "tickraft-health-watch",
        "transition": event["transition"],
        "alerts": event["alerts"],
        "timestamp_unix_ms": event["timestamp_unix_ms"],
    }).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    request = Request(safe_webhook_url(url), data=body, headers=headers, method="POST")
    with urlopen(request, timeout=timeout) as response:
        if not 200 <= response.status < 300:
            raise RuntimeError(f"webhook returned HTTP {response.status}")


def watch(peers, gateway, *, interval, samples, consecutive, output,
          webhook_url=None, token=None, sampler=None, sleeper=time.sleep,
          clock=time.time, notifier=notify_webhook):
    if consecutive < 1 or samples < 1 or interval < 0:
        raise ValueError("invalid watch cadence or threshold")
    if webhook_url:
        safe_webhook_url(webhook_url)
    sampler = sampler or (lambda: run(peers, gateway, 2))
    previous = "OK"
    failures = 0
    transitions = []
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("a", encoding="utf-8") as stream:
        for index in range(samples):
            result = sampler()
            if result.get("status") not in ("OK", "ALERT"):
                raise ValueError("monitor returned unknown status")
            timestamp = int(clock()*1000)
            record = {"sample": index+1, "timestamp_unix_ms": timestamp, **result}
            stream.write(json.dumps(record, sort_keys=True) + "\n")
            stream.flush()
            transition, previous, failures = alert_transition(
                previous, result, failures, consecutive)
            if transition:
                event = {
                    "transition": transition,
                    "timestamp_unix_ms": timestamp,
                    "alerts": result.get("alerts", []),
                }
                transitions.append(event)
                print(json.dumps(event, sort_keys=True), flush=True)
                if webhook_url:
                    # A delivery failure is recorded; the process keeps checking
                    # health but never misreports a notification as delivered.
                    try:
                        notifier(webhook_url, event, token)
                    except Exception as error:
                        failure = {"event": "WEBHOOK_DELIVERY_FAILED",
                                   "timestamp_unix_ms": timestamp,
                                   "error_type": type(error).__name__}
                        stream.write(json.dumps(failure, sort_keys=True) + "\n")
                        stream.flush()
                        print(json.dumps(failure, sort_keys=True), file=sys.stderr,
                              flush=True)
            if index+1 < samples:
                sleeper(interval)
    return transitions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--peers", type=int, nargs=3, required=True)
    parser.add_argument("--gateway", type=int, required=True)
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--samples", type=int, default=30)
    parser.add_argument("--consecutive", type=int, default=2)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--webhook-url", help="explicit HTTPS alert receiver")
    parser.add_argument("--token-env", help="name of env variable holding bearer token")
    args = parser.parse_args()
    if any(not 1<=port<=65535 for port in [*args.peers,args.gateway]):
        parser.error("invalid port")
    if not .1<=args.interval<=3600 or not 1<=args.samples<=100000:
        parser.error("invalid interval or sample count")
    if not 1<=args.consecutive<=args.samples:
        parser.error("invalid consecutive alert threshold")
    if args.webhook_url:
        try:
            safe_webhook_url(args.webhook_url)
        except ValueError as error:
            parser.error(str(error))
    if args.token_env and (not args.webhook_url or not os.getenv(args.token_env)):
        parser.error("--token-env requires webhook URL and nonempty variable")
    watch(args.peers,args.gateway,interval=args.interval,samples=args.samples,
          consecutive=args.consecutive,output=args.output,
          webhook_url=args.webhook_url,
          token=os.environ.get(args.token_env) if args.token_env else None)


if __name__=="__main__":
    main()
