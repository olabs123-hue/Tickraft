# TickRaft benchmark evidence — experimental only

As of 16 December 2026, the **development branch** `feature/m5-tcp-transport` contains CI-backed local-process measurements. These are not production benchmarks, SLOs or independent exchange-feed capacity claims. The main branch has not yet incorporated this work.

## Recorded observations

| Test scope | Observation | Interpretation |
| --- | --- | --- |
| Scheduled offered load, 8 subscribers, 200 committed entries, target 60 events/s | 60.150 unique commits/s; 27.561 ms submit-start-to-subscriber-receipt sample p95 | One short local-run observation |
| Scheduled offered load, 8 subscribers, 200 committed entries, target 120 events/s | 119.769 unique commits/s; 37.972 ms sample p95 | One short local-run observation |
| Delivery integrity, above scenarios | 1,600 of 1,600 expected subscriber copies, with agreeing durable committed histories per scenario | Valid only for observed cases; no general losslessness guarantee |
| Leader crash failover | CI campaign includes 10 restarted SIGKILL trials with committed-history checks | Run-to-run recovery distribution must be read from its raw artifact |
| Repeatability tooling | Three independently restarted scheduled-load repetitions and descriptive median/min/max reports | Not a confidence interval or long-duration soak |

The 1,600-copy figure is **per scenario** (8 subscribers × 200 entries). These numbers are sourced from the current [acceptance status](ACCEPTANCE_STATUS.md), which links to specific successful GitHub Actions runs.

## Reproduce locally on Linux

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure
python3 scripts/benchmark_failover.py ./build/tickraft_auto_node --trials 10 --output build/failover-report.json
python3 scripts/benchmark_offered_load.py ./build/tickraft_auto_node --subscribers 8 --rates 60 120 --events 200 --workers 8 --output build/offered-load-extended.json
python3 scripts/benchmark_repeatability.py ./build/tickraft_auto_node --subscribers 8 --rate 60 --events 60 --workers 8 --repetitions 3 --output build/repeatability-report.json
```

CI additionally generates fanout, higher-rate and scheduled-load reports and validates six measurement JSON files using `scripts/validate_measurements.py`. Original reports are CI artifacts, not committed fixtures. Consult the exact CI run for host configuration and timestamps.

## Missing evidence before stronger claims

- Longer multi-hour soak and independently generated load, with repeated trials at documented message sizes.
- p99 methodology, full raw sample distributions, tail uncertainty, host and compiler controls.
- Multi-machine network conditions, corruption/power-failure matrix and formal Raft safety analysis.
- External TLS/authenticated deployment, continuous telemetry, alert routing and security review.

Never extrapolate isolated local-host p95 results into a guaranteed p99 latency, exchange capacity, or zero-loss SLA.
