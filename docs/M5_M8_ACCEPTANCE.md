# M5–M8 experimental acceptance report

**Date:** 2026-12-16  
**Scope:** merged PR #1 on `main`, tested three-node Linux loopback TCP cluster with separate Python subscriber gateway.  
**Decision:** Accept M5–M7 as experimentally implemented and tested; accept M8 measurement tooling as partially implemented. **Do not classify the system as production-ready.**

## Verification sources and pass criteria

| Check | Evidence | Decision |
| --- | --- | --- |
| 41 registered CTest entries | `CMakeLists.txt`, `ctest -N`; [head CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49861606316) | Pass on tested PR head `93a99c6` and on [post-merge main CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49863349327) |
| Raft quorum, failover and committed-log history | `tests/auto_cluster_test.py`, `client_failover_test.py`, `partition_healing_test.py`, `replica_state_checks.py` | Pass in controlled local scenarios |
| Subscriber snapshots, deltas, bounded queue and restart/resume | `tests/subscriber_network_test.py`, `stream_gateway_test.py`, `stream_backpressure_test.py`, checkpoint tests | Pass in tested scope |
| Synthetic fault scenarios | crash, isolate, heal, RPC drop/delay and follower restart CTest coverage | Pass for exercised scenarios only |
| Scheduled subscriber fanout | [extended offered-load CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49852128209) | 1,600/1,600 expected copies **per** 200-event, 8-subscriber scenario, with matching durable history |
| Evidence manifest | six distinct benchmark JSON reports, with SHA-256 and internal consistency checks; [evidence CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49853812932) | Integrity of reported test output checked; no independent proof |
| Health monitoring | cluster status checks and alert-transition tests | Available as local process, not an externally deployed monitoring service |

## Recorded measurements (single-run examples)

| Target offered rate | Observed unique commits/s | Observed submit-start-to-subscriber-receipt sample p95 | Expected copies |
| --- | ---: | ---: | ---: |
| 60 events/s | 60.150 | 27.561 ms | 1,600/1,600 |
| 120 events/s | 119.769 | 37.972 ms | 1,600/1,600 |

The experiment counts subscriber **copies**, not 1,600 independent committed entries. Both experiments contained 200 unique committed entries each and eight subscribers. The latest measurement code additionally records sample-count and a linear-interpolated empirical p99, and verifies count and quantile ordering. **No reproducible numerical p99 result is included in this report**, and no p99 latency guarantee can be claimed.

The CI workflow also runs a 10-trial SIGKILL leader-failover campaign and a 3-repetition local scheduled-load experiment. Raw per-run distributions should be read from the respective CI artifacts before quoting median failover timings or p99 values. Do not invent those values.

## Boundaries and remaining M8 work

- CI demonstrates local scoped correctness and measurement integrity, **not** formal Raft safety, a complete long-partition/corruption matrix, or power-failure durability across arbitrary filesystems.
- No multi-machine workload, statistically grounded p99 under sustained load, multi-hour soak or independent high-volume generator evidence.
- No TLS/service identity/access control for production external interfaces, ongoing externally delivered alerts or deployment security review.
- No universal exactly-once subscriber acknowledgement/replay guarantee. Request-ID deduplication is limited to identified client submissions in tested cases.
- Alert/watch scripts run on demand; they are not themselves an installed background service or production operator integration.

## Portfolio-appropriate description

> Implemented a three-node C++17 Raft-replicated market-data log with quorum commit, persistent state and automatic failover. Built a Python TCP subscriber gateway with snapshot-plus-delta replay, bounded buffers and resumption. In a short Linux-hosted loopback experiment, delivered 1,600/1,600 expected subscriber copies (200 committed entries × eight subscribers), observing 119.769 commits/s and 37.972 ms sample p95 at a 120/s target; developed 41 registered CTest tests and bounded operational probes.

This description applies to the experimental implementation and must not be interpreted as a production exchange feed or an SLA.
