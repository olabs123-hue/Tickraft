# TickRaft acceptance status — 2026-12-16

**Scope:** merged PR [#1](https://github.com/olabs123-hue/Tickraft/pull/1) on `main`, with verified [post-merge CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49863349327), three local Linux TCP Raft processes, separate Python asyncio streaming gateway. **Not a production acceptance or a guarantee.** Measurements are hardware/runner-dependent and must not be represented as independent financial exchange feed capacity.

## Verified experimental capabilities

| Area | Tested scope | Evidence |
| --- | --- | --- |
| Three-node TCP leader election and replacement | CTest consensus, failover, partition-healing, deterministic client history, identified-client retry and suffix overwrite paths | [Stable CI after leader test fix](https://github.com/olabs123-hue/Tickraft/actions/runs/49854369029) |
| Committed market-data snapshot + delta delivery | TCP snapshot pages, cursor resumption, binary payload, persistent gateway with two subscribers across leader failure | [M6 CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49844565599) |
| Slow-client handling | Maximum subscriber caps, backlog resync, independent healthy subscriber despite non-reading client | [M6 backpressure CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49846076320) |
| Three-node crash failover | Ten independently started SIGKILL trials per CI campaign, with committed history checks | [Failover baseline](https://github.com/olabs123-hue/Tickraft/actions/runs/49840681169) |
| Eight-subscriber scheduled load | 200 committed entries per case; all 1,600 subscriber copies delivered and durable histories agreed in one 60/s and one 120/s experiment | [Extended load CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49852128209) |
| Measurement integrity | Six CI benchmark JSON reports validated with source SHA-256 hashes, no missing copies or false durable history accepted | [M8 evidence CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49853812932) |
| Operational fault detection | One-shot status-based quorum/leader/lag checks and gateway outage detection in simulated + three-process integration tests | [M8 monitoring CI](https://github.com/olabs123-hue/Tickraft/actions/runs/49853812932) |

The extended eight-client experiment measured **60.150** and **119.769** unique commits/s at configured rates of 60 and 120/s, respectively. Client submit-start to subscriber receipt sample p95 was **27.561 ms** and **37.972 ms**, respectively. These are short, single-run observations, **not sustained throughput or an SLA**.

## Automated test-suite scope

The main branch registers **41 CTest tests** in `CMakeLists.txt` (C++ executables and Python-driven integration/regression tests). This number is a count of registered CTest entries, **not** the number of assertions or distinct fault-injection trials, and does not by itself certify every test on the latest commit as passing. Reproduce the registration count with `ctest --test-dir build -N` after CMake configuration and a build; check GitHub Actions for actual execution results.

## Outstanding before a production-readiness claim

- External deployment, TLS, service identity, authentication/authorization and network access restrictions; tests currently use loopback.
- Operational metrics emitted continuously, external alerts delivered to an operator, dashboards, log retention and scheduled synthetic probes. The one-shot script does **not** schedule itself.
- Raft protocol hardening, full fault matrix (corruption, long partitions, simultaneous process restart, state snapshots/compaction, resource exhaustion), independent specification/model checking.
- Independent concurrent offered-load generators, longer soak runs, controlled multi-machine hardware, repeatability across trials, and statistically justified tail latency.
- Subscriber acknowledgments and durable replay cursors; no general end-to-end exactly-once claim. Stalled TCP sessions can be disconnected without a guaranteed resync frame.
- Operational runbooks, secrets handling, resource ceilings, graceful rolling upgrades and a security review.

**Decision:** the observed development tests justify describing TickRaft as an experimental fault-tolerant C++ market-data log with persistent subscriber fan-out. They do **not** justify calling it a production exchange system, formally verified Raft, universally lossless, or capable of a particular p99 latency.

PR #1 was squash-merged into `main` for the experimental milestones. Do not mark M8 production-complete solely because CI is green.
