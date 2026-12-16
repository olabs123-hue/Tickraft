# TickRaft

[![C++17 build and tests](https://github.com/olabs123-hue/Tickraft/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/olabs123-hue/Tickraft/actions/workflows/ci.yml)

An **experimental** C++17 sequenced market-data log with three-node loopback TCP Raft replication, persistent binary state, snapshot-plus-delta subscriber delivery, and controlled fault-injection tests.

**Status (16 December 2026): M1–M7 implemented and tested in a scoped local Linux environment; M8 measurement/monitoring tooling is partially implemented. Not production-ready. Consult the [experimental acceptance report](docs/M5_M8_ACCEPTANCE.md), and check [GitHub Actions](https://github.com/olabs123-hue/Tickraft/actions) for the current commit's verification.**

## Current functionality

- Binary CRC32-checked feed protocol, deterministic generator, ordered recovery and fsync-backed local WAL.
- Three independent loopback TCP processes with autonomous Raft election, quorum commits, durable follower catch-up and committed-history recovery.
- Optional identified-client request IDs with replicated-log deduplication for tested retries; anonymous submissions do not have this protection.
- TCP snapshot pages, cursor resumption and a separate persistent asyncio streaming gateway with bounded subscriber queues and slow-client isolation.
- Controlled crash, partition, delay, RPC drop, concurrent submission and restart testing; CI includes short-run subscriber-load, failover and repeatability experiments.
- Operational one-shot monitor and status checks. **No external secure deployment, sustained production SLA, or universally exactly-once subscriber delivery is claimed.**

## Build and test

~~~sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./build/tickraft_tests
./build/tickraft_raft_tests
~~~

The main branch registers **41 automated CTest tests** in `CMakeLists.txt`, covering C++ unit-style checks and Python-driven integration/regression scenarios. This counts **CTest registrations**, not every individual assertion or test case inside an executable. Run `ctest --test-dir build -N` to inspect the registration list and `ctest --test-dir build --output-on-failure` to execute it. GitHub Actions runs these checks on pushes and pull requests.

No external dependency or GoogleTest installation is required yet; the test executable uses a lightweight assertion harness.

## Architecture

```text
synthetic feed -> binary protocol + CRC32 validation -> three TCP Raft replicas
                                                       -> quorum commit + persistent logs
                                                       -> snapshot/delta RPC pages
                                                       -> asyncio subscriber gateway
                                                       -> bounded subscriber sockets
```

The M3/M4 in-process models remain as earlier test components; the network runtime is a separate later implementation. See the [architecture diagram](docs/ARCHITECTURE.md).

## Milestones — experimentally verified scope

- [x] **M1:** binary codec, CRC32, deterministic feed and gap/duplicate/reorder handling.
- [x] **M2:** local fsync WAL, restart replay and incomplete-tail recovery.
- [x] **M3:** persistent election-only Raft model.
- [x] **M4:** synchronous in-process replication and follower catch-up model (not networked).
- [x] **M5 (tested development scope):** three autonomous TCP Raft processes, quorum commits, failover and durable catch-up.
- [x] **M6 (tested development scope):** snapshot-plus-delta, streaming fanout, bounded queues and resumption/checkpoint tests.
- [x] **M7 (tested development scope):** crash, network partition, RPC loss/delay, repeated failover and restart tests.
- [ ] **M8 (partially implemented):** benchmark evidence and operational checks exist; independent, sustained and security/production acceptance remain outstanding.

See [acceptance status](docs/ACCEPTANCE_STATUS.md) for exactly what the tests establish. Checked items mean **implemented and tested in their stated experimental scope**, not production-ready.

## Documentation

- [Protocol and ordering semantics](docs/protocol.md)
- [Raft not-yet-implemented scope](docs/raft-notes.md)
- [Measured benchmarks and limitations](docs/benchmarks.md)
- [Acceptance evidence and outstanding work](docs/ACCEPTANCE_STATUS.md)
- [M5–M8 consolidated experimental acceptance](docs/M5_M8_ACCEPTANCE.md)
- [Architecture diagram and failure boundaries](docs/ARCHITECTURE.md)

## Safety and limitations

Synthetic data and loopback TCP only; the system has not undergone external deployment, TLS/authentication, formal verification, comprehensive fault-matrix testing or production security review. The local WAL relies on POSIX fsync semantics under tested conditions; no power-loss durability promise is implied. The network node processes are simple prototypes with synchronous operations. Short-run CI numbers are runner-dependent observations, not capacity or p99 guarantees. Subscriber checkpoints and request IDs help retries but do not establish universal end-to-end exactly-once behavior. Earlier milestone notes below are **historical snapshots**; use the current status and [acceptance status](docs/ACCEPTANCE_STATUS.md) for present capabilities.

## Development history

Earlier milestone implementation notes and evolving limitations are archived in [Development history](docs/DEVELOPMENT_HISTORY.md). For the verified current scope, use [M5–M8 acceptance](docs/M5_M8_ACCEPTANCE.md) and the latest GitHub Actions runs.
