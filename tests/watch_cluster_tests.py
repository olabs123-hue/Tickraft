#!/usr/bin/env python3
"""Deterministic health watch alert transition, recovery, and webhook tests."""
import json
from pathlib import Path
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from watch_cluster import watch, safe_webhook_url


def check():
    sequences=[
        {"status":"OK","alerts":[]},
        {"status":"ALERT","alerts":["NODE_UNREACHABLE"]},
        {"status":"OK","alerts":[]},
        {"status":"ALERT","alerts":["STREAM_GATEWAY_UNREACHABLE"]},
        {"status":"ALERT","alerts":["STREAM_GATEWAY_UNREACHABLE"]},
        {"status":"ALERT","alerts":["STREAM_GATEWAY_UNREACHABLE"]},
        {"status":"OK","alerts":[]},
    ]
    delivered=[]
    times=iter(range(100,107))
    with tempfile.TemporaryDirectory(prefix="tickraft-watch-test-") as root:
        destination=Path(root)/"watch.jsonl"
        items=iter(sequences)
        events=watch([1,2,3],4,interval=0,samples=len(sequences),
                     consecutive=2,output=destination,
                     webhook_url="https://example.org/alerts",
                     sampler=lambda: next(items),
                     sleeper=lambda _duration:None,
                     clock=lambda:next(times),
                     notifier=lambda url,event,token:delivered.append((url,event,token)))
        assert [event["transition"] for event in events]==["FIRING","RECOVERED"]
        assert [event["transition"] for _,event,_ in delivered]==["FIRING","RECOVERED"]
        assert all(x[0]=="https://example.org/alerts" and x[2] is None for x in delivered)
        lines=[json.loads(line) for line in destination.read_text().splitlines()]
        assert len(lines)==len(sequences)
        assert [line["sample"] for line in lines]==list(range(1,8))
        # Alerts are emitted only after two consecutive failures; a transient
        # fault never causes a false notification.
        assert events[0]["alerts"]==["STREAM_GATEWAY_UNREACHABLE"]
        for rejected in ("http://example.org/alerts","file:///tmp/x",
                         "https://user:secret@example.org/a","https://example.org/#frag"):
            try:
                safe_webhook_url(rejected)
            except ValueError:
                pass
            else:
                raise AssertionError("unsafe webhook URL accepted")
        safe_webhook_url("https://example.org/alerts")
        # Failed notifications are represented as failures, never successes.
        destination2=Path(root)/"failed.jsonl"
        broken=[{"status":"ALERT","alerts":["NO_REPORTED_LEADER"]}]*2
        watch([1,2,3],4,interval=0,samples=2,consecutive=2,output=destination2,
              webhook_url="https://example.org/alerts",
              sampler=lambda:broken.pop(0),sleeper=lambda _:None,
              notifier=lambda *_: (_ for _ in ()).throw(ConnectionError("offline")))
        output=[json.loads(line) for line in destination2.read_text().splitlines()]
        assert len(output)==3 and output[-1]["event"]=="WEBHOOK_DELIVERY_FAILED"
    print("PASS alert debounce, recovery, JSONL samples, explicit HTTPS webhook "
          "and notification error recording",flush=True)


if __name__=="__main__":
    check()
