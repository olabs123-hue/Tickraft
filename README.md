# TickRaft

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

The development branch currently registers **41 automated CTest tests** in `CMakeLists.txt`, covering C++ unit-style checks and Python-driven integration/regression scenarios. This counts **CTest registrations**, not every individual assertion or test case inside an executable. Run `ctest --test-dir build -N` to inspect the registration list and `ctest --test-dir build --output-on-failure` to execute it. GitHub Actions runs these checks on pushes and pull requests.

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

## M4 implementation notes

The new `ReplicatedCluster` in `include/tickraft/replication.hpp` and `src/replication.cpp` models synchronous RPC rounds, explicit elections and durable per-replica term/vote/log/commit state. Ten individual local tests cover majority commits, uncommitted minority writes, stale candidates, follower catch-up, restart and divergent suffix repair. This is an **in-process simulation**, not a deployed three-node service. M3 timer elections and M4 replication are separate; no TCP transport, snapshot gateway, benchmarks, asynchronous message-loss model, or complete Raft safety proof is claimed.

## M5 TCP transport (feature branch; not integrated into Raft state machines)

The M5 branch adds a loopback TCP listener/client and bounded length-prefixed binary framing (1 MiB maximum), plus versioned Raft RPC encoding and decoding. RPC types include `VoteRequest`, `VoteResponse`, `AppendRequest`, and `AppendResponse`. The codec checks lengths, versions, message types, booleans, truncation, and trailing bytes. Unit tests cover framing, round trips, and malformed data.

**Important:** these messages are not yet dispatched into M3/M4 Raft state machines across separate processes. Consequently there is still no networked leader election, quorum-committed data, or failover guarantee. The transport binds only to loopback for the test foundation. Next: implement a live node runtime and integrate vote/append handling with persisted Raft state.

## M5 candidate-side milestone (feature branch)

`PersistentRaftReplica::begin_election(own_id)` durably increments the term and records a self-vote, returning a RequestVote with local log freshness metadata. `append_as_leader` durably stages an entry for a prospective leader, and `commit_through` enforces local bounds and the current-term commit restriction. Tests cover restart persistence, one-vote-per-term, and local commit guards.

These are **building blocks, not proof of consensus**: the caller is responsible for collecting an actual majority of VoteResponses before invoking leader-side operations, and majority AppendResponses before advancing commit. An automatic election scheduler, network leader replication loop, quorum-vote enforcement, and failover tests are still outstanding. Do not use these primitives as a production cluster.

## M5 manually driven TCP election/heartbeat (feature branch)

`NetworkCampaign` connects to separate loopback `tickraft_node` follower processes and sends encoded `VoteRequest` RPCs, counts majority votes, and sends empty `AppendRequest` heartbeats. A peer's higher term is persisted locally and invalidates leadership. The cross-process test starts two follower processes and verifies the majority election, heartbeat acknowledgment, and rejection of an isolated minority candidacy.

**Scope limitation:** This is a manually invoked, synchronous election/heartbeat driver, **not** a self-organizing cluster. It does not run randomized election timers, continuously maintain heartbeats, dynamically reconfigure peer membership, or replicate proposals over the network. A local candidate proposal is not a quorum-committed network entry. Integration of a continuous Raft event loop, follower catch-up, quorum-based commit advancement, and crash/partition recovery remains required before M5 can be marked complete.

## M5 synchronous TCP log replication (feature branch)

`NetworkCampaign::propose` durably appends an entry on the elected candidate and synchronously sends bounded, one-entry `AppendEntries` RPCs. `synchronize_peer` backs up to a matching prefix on a lagging follower, then streams the missing suffix. Only successful same-term acknowledgements from a majority allow the leader's commit index to advance; a follow-up heartbeat propagates the committed index. Process integration tests exercise a three-member cluster, an offline follower recovering its missing entry, and a minority proposal that must remain uncommitted.

**Not yet complete:** These operations are invoked manually; the node processes remain follower RPC servers without their own election timeout or continuous peer loop. Election timeout randomization, leader failure detection, automatic failover, concurrent/partition safety tests, and metrics are still necessary. The peer transport is loopback-only and handles one connection at a time. No production guarantees are claimed.

## M5 automatic node runtime (feature branch)

The `tickraft_auto_node` executable runs an independent loopback TCP listener and drives its own election deadlines, majority vote collection, and periodic 110 ms heartbeats. On a higher term or loss of quorum it relinquishes leadership. Its timer offsets are currently **deterministic per node/term**, not hardened randomized election timeouts. The process smoke test starts three auto nodes and verifies an elected leader is replaced after termination. A separate minority-quorum test checks demotion if both peer processes stop.

Build with CMake and run three terminals using distinct state files:
```sh
./build/tickraft_auto_node 0 19000 19001 19002 /tmp/tickraft-node0.state
./build/tickraft_auto_node 1 19000 19001 19002 /tmp/tickraft-node1.state
./build/tickraft_auto_node 2 19000 19001 19002 /tmp/tickraft-node2.state
```
The autonomous runtime now also accepts `ClientSubmit` and read-only `StatusRequest` messages over the same loopback TCP port. Only a currently elected leader attempts a client proposal, and it responds `committed=true` only after quorum acknowledgments. The read-only status includes local term, role, committed index, log length and last committed entry. A Python development client is provided:
```sh
python3 scripts/tickraft_client.py 19000 status
python3 scripts/tickraft_client.py 19000 submit "market-data-tick-001"
```
Submit to the current leader's port; non-leaders reject the submission. The `client_commit_survives_failover` integration test verifies that a binary client entry is committed, the leader is terminated, and a replacement leader preserves that committed entry and commits another. This remains a minimal demo protocol: no request IDs, deduplication, redirect discovery, snapshotting or production client retry semantics. The simple single-threaded event loop can block on outbound network attempts, lacks structured membership/configuration and external client access, and has not undergone distributed partition and adversarial safety verification. Do not interpret it as production-ready Raft.

## M5 election hardening and recovery regression (feature branch)

`tickraft_auto_node` now draws each new election deadline independently from a bounded 350–750 ms pseudorandom distribution. Seeds combine `std::random_device`, a monotonic clock sample, process ID and node ID; tests additionally verify deterministic seeded sequences, range checking and variation. This replaces the earlier deterministic per-node election stagger, while retaining the 110 ms heartbeat interval. The recovered-leader process integration test now restarts the original leader after a replacement has committed a second entry and checks that all three replicas converge on the same two committed entries.

**Remaining safety work:** randomized timeouts reduce election collisions but do not establish a formal safety or liveness guarantee. The synchronous single-threaded RPC loop, adversarial partitions/delays, repeated seeded crash trials, durable corruption checks, ambiguous client timeouts, and recovery/replay under injected failures still require stronger testing.

## M5 controlled TCP partition test (feature branch)

The test-only environment variable `TICKRAFT_PARTITION_DIR` enables dynamic symmetric or asymmetric link-blocking for **Raft peer traffic only**. For node `N`, place whitespace-separated peer IDs in `$TICKRAFT_PARTITION_DIR/nodeN.block`. The runtime checks the file before outgoing TCP peer RPCs and before processing inbound RequestVote/AppendEntries. Removing the files heals links; without the environment variable the hook is inactive.

The `raft_partition_healing` CTest integration scenario starts three autonomous processes, commits an initial entry, isolates the current leader from both followers, checks that the 2-node majority can elect a replacement and commit a second entry, rejects an isolated minority proposal, then heals links and checks all three nodes converge on the same committed log indexes and last committed entry. This is **a small deterministic topology experiment**, not an exhaustive network safety proof. Client traffic remains allowed for observation and rejection checks. Real packet loss, reorder, latency, repeated splits, concurrency, and correlated filesystem faults are not yet modeled.

## M5 bounded delay injection and durable full-log verification (feature branch)

The opt-in `TICKRAFT_PARTITION_DIR` hook additionally supports `node<N>.delay` files containing rows of `peer_id delay_ms` (bounded to 0–100 ms). The fault handler applies this delay to incoming and outgoing **peer Raft RPCs**, not status/client traffic. Different per-link delays provide asymmetric timing but **do not** implement arbitrary packet reordering, duplication or loss.

The partition-healing process regression now starts with asymmetric 10–20 ms link delays, then isolates a leader, verifies majority-side progress and minority rejection, heals the partition, and parses the durable `TRN1` state files to compare **every committed entry's term and binary payload** across all three nodes. This strengthens the earlier last-entry/index-only comparison. It is a single controlled scenario, not proof against every interleaving.

## M5 deterministic outbound RPC-loss regression (feature branch)

With `TICKRAFT_PARTITION_DIR` enabled, `node<N>.drop` files contain rows `peer_id every_n`. The test-only coordinator discards every `N`th **outbound Raft RPC attempt** from that node to the selected peer. For instance, `1 3` in `node0.drop` drops every third Raft attempt from node 0 to node 1; `1 1` drops all attempts. Removing the file restores the link. This rule does not affect client or status requests.

`deterministic_packet_drop_tests` verifies exact periodic drop decisions, disabled rules and recovery. `quorum_commit_with_packet_loss` runs three TCP Raft processes, suppresses one leader-to-follower outbound link, commits a binary entry through the remaining 2/3 quorum, heals the link, and compares the **full persisted committed-entry histories**, not just the commit index. The transport is still single-threaded and this is an RPC-level loss simulator rather than a packet-level network emulator. Arbitrary message reordering, duplication, concurrent-client safety and exhaustive split-brain histories remain out of scope.

## M5 simultaneous client-request consistency test (feature branch)

`concurrent_client_committed_history` starts three autonomous Raft processes, then releases four TCP client submissions simultaneously at the elected leader. Each client sends a unique binary payload. The regression requires all four responses to report success with distinct indexes 1–4; all three persisted replicas must contain identical ordered committed histories, with each payload appearing **exactly once** and each response index matching its durable log position.

**Important:** the prototype node is single-threaded, so network requests are accepted concurrently but processed serially inside one process. This test checks correctness for concurrent arrivals, **not** parallel request execution, production throughput, or exactly-once semantics for retried requests. The protocol still lacks client request IDs and durable deduplication, so an ambiguous client timeout must not be retried without application-level safeguards.

## M5 durable identified-client retries (feature branch)

An optional `IdentifiedSubmit` wire request (type 9) carries a stable client-provided request ID (1–128 bytes) and binary payload. The leader embeds both fields into a bounded `TID2` log entry. Because the request ID lives in the replicated persistent log, a restarted leader or a newly elected follower can find previously committed requests without a separate ephemeral deduplication map. A retry with the same ID and identical payload returns the **original log index** without appending another entry; reusing that ID with different payload bytes is rejected. Existing anonymous `ClientSubmit` requests remain available but are **not idempotent**.

```sh
python3 scripts/tickraft_client.py 19000 submit "tick-001" --request-id feed-A:42
# Retry the same request ID with the same payload after reconnecting to the leader.
```

`identified_client_retry_failover` tests same-leader duplicate retries, conflicting-payload rejection, leader failure, deduplication by a successor, a new unique request and full-log convergence after the old leader restarts. **Limits:** identified messages consume a small portion of the 65,535-byte entry limit. An *uncommitted* request from an older term cannot be directly committed by the retry routine; it returns failure until a current-term entry establishes commitment, and the prototype does not yet implement that automatic recovery. A false result after a network failure can therefore mean unknown/in-progress, not a definitive rejection. The ID envelope is reserved by convention; anonymous raw payloads are not separately namespace-isolated. This is a development-stage idempotency protocol, not a complete exactly-once client contract or proof of Raft correctness.

## M5 earlier-term retry recovery (feature branch)

An identified request retained in a leader's **uncommitted prior-term log suffix** can now be resolved without re-appending the client request. Under Raft's current-term commitment rule, a leader cannot directly count replication of a previous-term entry as committed. The identified retry path therefore durably stages an internal empty-data barrier marker in the **current term**, replicates that marker and its entire preceding log prefix to a majority, commits through the barrier, then returns the original request's index. A subsequent identical retry returns that original index, and a mismatched payload under the same request ID is rejected. An uncommitted current-term barrier at the log tail is reused on subsequent retries to avoid repeatedly appending barriers.

The `older_term_identified_retry` process integration test stages an uncommitted identified entry in term 1, elects the same persistent candidate in term 2 with two real TCP followers, retries the entry, verifies the current-term barrier commit, and checks no duplicate entry, follower convergence, and restart persistence. This test does **not** establish exhaustive failover safety. Internal term-barrier records must be excluded by any future market-data subscriber view. An unsuccessful identified retry can mean uncommitted/unknown: the test protocol does not implement full client transaction status discovery, deduplication retention limits, or proof of exactly-once external effects.

## M5 cross-leader recovery of ambiguous uncommitted submissions

The `cross_leader_ambiguous_retry` test simulates a client request that has been persisted on the original leader and one follower but **not committed** when that leader becomes unavailable. The follower with the retained request campaigns in a newer term and, on retry of the same stable request ID, replicates a current-term internal barrier so the original entry becomes committed without appending a duplicate client event. It then tests the same-ID retry, conflicting-payload rejection, and old leader catch-up after restart.

This is more demanding than recovering an uncommitted entry after restarting the **same** leader. It does not guarantee retention of a truly uncommitted entry if a new leader is elected without that entry; Raft may legitimately overwrite uncommitted suffixes. Clients must retain request IDs and handle uncertain responses. A future client API should distinguish a durable negative response from `unknown/in-progress`, and automatically recover current-term barrier entries without exposing them as market-data.

## M5 internal log namespace isolation (feature branch)

The legacy anonymous client submission endpoint now rejects payloads that are byte-for-byte valid `TID2` identified-request envelopes or the reserved `TRB2` current-term barrier marker. Previously, a crafted anonymous payload could imitate a durable client request ID, allowing later identified-client retries to misclassify an anonymous entry as their original request. Identified submissions continue to use wire type 9 and the replicated ID envelope. The `identified_client_retry_failover` regression now verifies that these two forged anonymous submissions are rejected without advancing the log, while genuine identified binary submissions and retry/failover behavior remain operational. This is namespace isolation for the current prototype, not authentication or authorization of client identities.

## M5 measured crash recovery (feature branch)

Run a reproducible, three-process loopback leader-crash experiment:

```sh
python3 scripts/benchmark_failover.py ./build/tickraft_auto_node --trials 10 --output reports/failover-local.json
```

Every independent trial starts a fresh three-node cluster, commits a binary-safe entry to all replicas, **SIGKILLs the leader**, waits for a stable replacement leader, commits a second entry, and compares the surviving replicas' full persisted committed-entry histories (terms and payloads). The report includes every individual observation plus the median and maximum leader-recovery time and time to the next converged commit. CTest runs **three trials** as a smoke regression, while GitHub Actions additionally runs **ten independent trials** and uploads their JSON report. Ten observations remain exploratory, not enough for p99 claims. Values reported by the script are experimental observations, not fixed system properties or production SLAs.

**Timing definitions:** the timer begins after the operating system has reaped the killed process, and ends on the client's stable-leadership detection or post-failure committed-log convergence. Polling cadence, RPC blocking and client delays contribute to these observations. A sample of three cannot support a credible p99 or general performance guarantee. All figures should be copied from actual recorded report output, never substituted with placeholders or invented numbers.

### Verified three-trial baseline (2026-12-16)

GitHub Actions [run 49839607666](https://github.com/olabs123-hue/Tickraft/actions/runs/49839607666) completed all 23 CTests and produced an uploaded JSON artifact with three additional measured crash-recovery trials. The measured **stable-leader recovery** times were 1044.379, 915.960 and 913.986 ms (median **915.960 ms**, maximum **1044.379 ms**). Time to the **next converged committed entry** was 1049.454, 920.698 and 918.560 ms (median **920.698 ms**, maximum **1049.454 ms**). The three separate trial histories each contained both expected committed entries, in the same order on surviving replicas. These measurements start **after leader kill/reap**, include client polling, and are specific to GitHub's loopback runner. They are not failover SLA, p99, sustained throughput, or proof of zero loss under all faults.

## M6 subscriber projection foundation (feature branch)

`include/tickraft/subscriber.hpp` adds an **in-process** committed-log subscriber model, with `committed_snapshot(entries, commit_index)` returning a consistent snapshot cursor and an ordered list of visible entries, and `SubscriberQueue` serving incremental records with a bounded pending queue. The cursor is the underlying **Raft log index**; gaps are expected when internal current-term barriers are filtered. Identified client records are unwrapped into their original binary payloads. Uncommitted entries and internal term barriers are never delivered to subscribers.

When a consumer's queue fills, the queue is cleared and `resync_required()` becomes true. No silently dropped message is presented as valid: the consumer must obtain a fresh committed snapshot and call `reset_from_snapshot(cursor)` before receiving further deltas. Snapshots enforce a maximum record count, failing explicitly if exceeded; pagination/compaction remains for a later milestone. `subscriber_snapshot_delta_resync` verifies ordered snapshots, binary payload preservation, barrier filtering, bounded queues, overflow/resync and cursor correctness.

This is **M6 groundwork only**: it does not yet expose a TCP/WebSocket subscription endpoint, wire snapshot/delta protocol, per-client asynchronous buffers or persistent subscriber cursors. The existing single-threaded Raft prototype is unchanged.

## M6 read-only TCP subscriber pages (feature branch)

The autonomous three-node Raft process now accepts a **bounded, stateless read-only subscriber RPC** on the same loopback TCP port as the existing client API. Wire request type `10` specifies an exclusive Raft log cursor (`after_index`) and maximum record count (1–32). Wire response type `11` supplies `committed_through`, `next_index`, `resync_required` and ordered entries with original Raft indexes, terms and binary payloads. Calling with cursor `0` starts a paginated committed-log snapshot; passing the returned `next_index` on subsequent requests obtains incremental pages. The current node exposes pages **only from an elected leader**; followers return `resync_required`. Clients must rediscover the leader on failover. An out-of-range cursor also requires resync.

```sh
python3 scripts/tickraft_subscriber.py 19000 --cursor 0 --limit 16 --pages 5
```

Responses are capped at 32 entries and approximately 512 KiB of data per page to avoid exceeding the 1 MiB transport frame cap. The cursor uses actual Raft log indexes; it advances past internal current-term barriers, which are not exposed to subscribers. Identified-request envelopes are unwrapped and binary payloads preserved. The `subscriber_page_rpc_tests` and `subscriber_three_node_tcp_pages` regressions cover wire compatibility, bounded pagination, follower rejection, binary payloads, incremental reads and resuming after a leader crash.

**Scope:** this is **TCP request/response polling**, not a long-lived push stream. The in-memory `SubscriberQueue` slow-consumer resync model is not yet wired into a persistent per-client network session. The remaining M6 work includes asynchronous per-subscriber connections, explicit backpressure and overflow signaling, and integration of live snapshot-plus-delta push delivery. No throughput or stream-latency performance claims are made.

## M6 persistent TCP streaming gateway (feature branch)

The optional standalone asyncio gateway process provides a **persistent framed TCP connection** for each subscriber while deliberately leaving the single-threaded Raft consensus node unchanged. Start three Raft nodes, then run:

```sh
python3 scripts/tickraft_stream_gateway.py --listen 19100 --peers 19000 19001 19002
```

Each subscriber connects to port `19100`, sends a single framed `TRPC` **type 10** request with `after_index` and page limit, and keeps the same connection open. The gateway locates the current Raft leader, polls its **committed-only** page interface, and sends a sequence of framed **type 11** snapshot/delta responses without further subscriber requests. `after_index=0` begins a complete paginated snapshot; a remembered cursor resumes from the corresponding log index. On leader failover the gateway re-discovers the elected leader and continues from each subscriber's independent cursor.

Per-session limits: at most 8 concurrent subscribers by default, 8 records in each emitted page, a 256 KiB asyncio write-buffer high watermark, a 64 KiB socket send buffer and 750 ms write-drain timeout. After a client has caught up, if outstanding committed log indexes exceed `--max-backlog` (64 by default), the gateway emits a `resync_required` page and closes that session. If a blocked socket cannot transmit the resync page within its timeout, it is closed instead; the client must treat unexpected disconnect as requiring a new snapshot or resume check. Connections are loopback-only and have **no authentication or TLS**. This is a bounded prototype, not a production stream service.

`persistent_subscriber_stream_failover` tests two independent long-lived clients receiving an initial snapshot, a binary incremental update and a post-failover update without reconnecting. The same test covers the backpressure decision predicate and subscriber binary frame encoding. More extensive slow-socket stress tests, explicit downstream acknowledgements, hardened security and throughput measurements remain outstanding.

### M6 subscriber backpressure and socket-isolation regression

Two new CTest cases strengthen the persistent TCP gateway's negative-path coverage:

- `subscriber_stream_backpressure_sockets` uses real loopback sockets with a controlled committed-log backend. It verifies that only the configured maximum subscribers are admitted, a burst exceeding an already caught-up client's configured lag threshold produces a `resync_required` response followed by disconnection, and a new snapshot can be requested afterward. An invalid subscriber handshake closes only that connection.
- `subscriber_slow_tcp_socket_isolation` uses one intentionally **non-reading** TCP consumer, while a second consumer continues reading a burst of large binary records. It verifies that the healthy subscriber receives ordered data and that a stalled write is eventually terminated, freeing the subscription slot. This uses an artificial backend to isolate gateway transport flow control from Raft elections.

An explicit resync frame can only be guaranteed when the receiver is still able to accept writes. If the transport itself is blocked, the gateway enforces a bounded drain timeout and disconnects; **unexpected disconnects must be treated as an unknown delivery state** and the client must resume from its last fully processed cursor, or restart from a snapshot. The gateway currently does not accept downstream acknowledgments, and this test does not establish exactly-once delivery to external consumers.

## M7 paced subscriber fan-out measurements (feature branch)

`scripts/benchmark_subscribers.py` launches a fresh three-process TCP Raft cluster and a separate asyncio subscriber gateway for each configured client count. Every subscriber connects before measurements, consumes the empty initial snapshot, and then receives the same sequence of unique binary payloads. The test submits one event at a time through the elected leader, verifies each commit index, validates that **every subscriber** received exactly one copy of every submitted entry in the tested log-index sequence, and compares all three replicas' on-disk committed histories.

```sh
python3 scripts/benchmark_subscribers.py ./build/tickraft_auto_node \
  --subscribers 1 2 4 --events 12 --interval-ms 40 \
  --output reports/subscriber-fanout.json
```

The report contains client-observed **submit-start to complete subscriber-frame receipt** median, empirical within-run p95 and maximum, delivered event-copy count, and observed delivery rate. It includes **Raft commit, gateway polling, Python client scheduling and TCP loopback overhead**, not merely gateway transmission latency. Fan-out delivery rate counts every delivered client copy, whereas ingest counts each unique submitted market entry once. The small paced workload is an integration/measurement baseline, not saturation, sustained throughput, a statistically meaningful p99, or a production service-level guarantee.

CTest includes a short one/two-subscriber smoke run (`subscriber_fanout_benchmark_smoke`). GitHub Actions additionally measures 1, 2 and 4 subscribers with 12 entries per scenario and uploads `tickraft-subscriber-fanout` as a JSON artifact. Publish only **actual values from a successful completed run**; higher-load tests with larger samples and independently controlled pacing are still needed.

### Verified initial fan-out baseline (2026-12-16)

The first completed [GitHub Actions fan-out measurement](https://github.com/olabs123-hue/Tickraft/actions/runs/49847082158) passed its CTest suite, independently completed the 1/2/4-subscriber trial, and uploaded the [JSON report](https://github.com/olabs123-hue/Tickraft/actions/runs/49847082158/artifacts/17021793267). Twelve unique market entries were paced at 40 ms intervals per configuration:

| Subscribers | Delivered event copies | Median submit-to-receipt | Within-run sample p95 | Max |
| --- | ---: | ---: | ---: | ---: |
| 1 | 12/12 | 21.343 ms | 27.262 ms | 30.492 ms |
| 2 | 24/24 | 21.851 ms | 30.168 ms | 30.768 ms |
| 4 | 48/48 | 23.015 ms | 29.806 ms | 29.954 ms |

All three per-scenario committed Raft histories matched the expected binary event sequence. These are **single-run, paced GitHub-hosted loopback results** with small samples; the percentages describe the observed distribution only. The metrics are not low-level transport latency, not sustained maximum throughput, and do not establish a service-level target. In particular, fan-out copies are not independent ingested market events.

### M7 four/eight subscriber closed-loop campaign (feature branch)

In addition to the paced 1/2/4-subscriber baseline, CTest now exercises **eight simultaneously connected subscribers** receiving twelve unique events without duplicate, reordered or missing log indexes. GitHub Actions runs a separate **four-vs-eight subscriber**, **30-entry** closed-loop load experiment with `--interval-ms 0`, writing `build/subscriber-load-report.json` and uploading it as `tickraft-subscriber-load` after a successful run.

```sh
python3 scripts/benchmark_subscribers.py ./build/tickraft_auto_node \
  --subscribers 4 8 --events 30 --interval-ms 0 \
  --output build/subscriber-load-report.json
```

The report now separates **achieved unique Raft client submissions per second** during the submit phase from **fan-out copies delivered per second** across subscribers. It verifies strictly increasing indexes per consumer, unique payloads and full on-disk log agreement across all three replicas. Zero interval means the benchmark runs successive synchronous submit RPCs as quickly as this client can complete them; it does **not** create an independently controlled input arrival rate or establish peak/sustained capacity. Actual numeric results are recorded only after CI successfully completes.

### Verified four-vs-eight subscriber closed-loop baseline (2026-12-16)

A [successful 31-test GitHub Actions run](https://github.com/olabs123-hue/Tickraft/actions/runs/49848671910) completed the independent 30-entry, zero-inter-submit-delay comparison and archived a JSON report. These are actual GitHub-hosted loopback observations, not target numbers.

| Metric | 4 subscribers | 8 subscribers |
| --- | ---: | ---: |
| Submitted unique Raft entries | 30 | 30 |
| Delivered copies / expected | 120/120 | 240/240 |
| Median submit-to-complete-receipt | 24.250 ms | 21.613 ms |
| Within-run sample p95 | 49.594 ms | 35.283 ms |
| Maximum observed latency | 55.372 ms | 49.648 ms |
| Achieved unique submission rate | 163.43 entries/s | 163.51 entries/s |
| Observed fan-out delivery rate | 645.22 copies/s | 1232.67 copies/s |
| Subscriber order and durable Raft log match | Passed | Passed |

**Measurement caution:** both scenarios used 30 synchronous submissions, with no additional sleep between completed client-submit RPCs. The reported fan-out delivery rate counts multiple copies of the same committed record and cannot be described as market-data ingest throughput. The reported submission rates cover the short submission phase, not steady-state saturation. One run per configuration is insufficient to conclude statistically that eight subscribers reduce latency or to claim an SLO, p99, or sustained throughput. Future studies should use longer runs, independent offered-load generators, larger sample counts and reproducible machine specifications.

### Verified scheduled offered-load baseline (2026-12-16)

The first absolute-clock scheduled-arrival experiment completed in [GitHub Actions run 49850099611](https://github.com/olabs123-hue/Tickraft/actions/runs/49850099611) and uploaded [its JSON evidence](https://github.com/olabs123-hue/Tickraft/actions/runs/49850099611/artifacts/17023559172). All **32 CTests passed**. Three TCP Raft processes, a separate gateway, four client-submit workers and 20 unique events per configuration were used.

| Subscribers | Target offered unique events/s | Achieved commit events/s | Median submit-to-receipt | Within-run sample p95 | Expected copies delivered |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 | 15 | 15.721 | 14.366 ms | 30.778 ms | 80/80 |
| 4 | 30 | 31.325 | 5.727 ms | 19.854 ms | 80/80 |
| 8 | 15 | 15.726 | 6.422 ms | 20.147 ms | 160/160 |
| 8 | 30 | 31.300 | 8.543 ms | 23.845 ms | 160/160 |

Across these four configurations, scheduler-release delay was recorded separately, with observed maximum values ranging from 0.187 to 0.328 ms. All subscribers received in-order, matching payloads, with the durable history verified on all three replicas. Rates are estimated over finite measurement windows; in particular, 31.3/s at a nominal 30/s reflects the duration of the observed submission window, **not** the scheduler exceeding its requested long-run average.

**Limitations:** only 20 unique requests were used per configuration; these results do not establish saturation, hardware-independent capacity, sustained service levels or statistically supported p99. Python threads and a single CI host contribute scheduling and loopback variability. This open-loop approximation schedules client work at absolute monotonic deadlines, but is not a distributed offered-load appliance.

### Verified 60/s and 120/s scheduled-arrival eight-subscriber baseline (2026-12-16)

[GitHub Actions run 49851474289](https://github.com/olabs123-hue/Tickraft/actions/runs/49851474289) passed all 32 CTests, the existing lower-rate experiments, and both new high-offered-load scenarios. The [uploaded JSON report](https://github.com/olabs123-hue/Tickraft/actions/runs/49851474289/artifacts/17025257097) records:

| Eight subscribers | Nominal 60 unique events/s | Nominal 120 unique events/s |
| --- | ---: | ---: |
| Unique committed Raft events | 40 | 40 |
| Subscriber deliveries / expected | 320/320 | 320/320 |
| Achieved commit rate | 60.866 events/s | 120.767 events/s |
| Median submit-start-to-delivery | 20.182 ms | 20.409 ms |
| Within-run empirical p95 | 30.510 ms | 33.071 ms |
| Maximum measured latency | 34.009 ms | 34.481 ms |
| Observed fan-out copy delivery rate | 484.724 copies/s | 897.196 copies/s |
| Maximum scheduler release delay | 0.281 ms | 0.217 ms |
| Per-subscriber ordered delivery and durable log verification | Passed | Passed |

The same 40-event short-run design applies to both conditions. These figures are measured outcomes in a single GitHub Actions runner experiment, not claims that the cluster supports sustained 120 events/s or a formal p95 SLA. No maximum throughput, overload threshold, or saturation knee has yet been established.

### Extended eight-subscriber load validation (pending CI measurement)

The GitHub Actions workflow additionally runs an extended sample of **200 unique events per scenario** at target rates of 60 and 120 events/s, with eight submit workers and eight persistent subscribers. It validates all **1,600 expected subscriber copies** per scenario, strictly ordered subscriber log indexes, payload identity and the three replicas' durable committed-log histories. The JSON evidence is uploaded as `tickraft-subscriber-extended-load`.

```sh
python3 scripts/benchmark_offered_load.py ./build/tickraft_auto_node \
  --subscribers 8 --rates 60 120 --events 200 --workers 8 \
  --output build/offered-load-extended.json
```

This is a larger bounded sample (approximately seconds of scheduled traffic per rate), not a long-running soak test, a capacity knee or steady-state SLA verification. The extended experiment's numbers must not be presented as achieved until the corresponding CI run completes successfully.

### M8 measurement-evidence integrity gate

The CI workflow now runs `scripts/validate_measurements.py` after all six benchmark reports are produced. This gate reads the failover, paced fan-out, closed-loop, scheduled-arrival, high-rate and extended-load JSON files; verifies expected subscriber-copy counts, positive finite timing/rate values, ordered-delivery and durable-replica-history flags; and emits `build/measurement-acceptance.json`, including SHA-256 of each original evidence file. The CI artifact is named `tickraft-measurement-acceptance`.

```sh
python3 scripts/validate_measurements.py --input-dir build --output build/measurement-acceptance.json
```

`measurement_acceptance_validation` contains negative tests that deliberately corrupt a delivery count and a replica-history integrity flag, requiring the validator to reject both. The manifest says only that these **recorded experimental checks** are internally consistent; it does not claim to verify unobserved production failures, authentication, sustained peak throughput, p99, formal Raft proofs, or external-system delivery semantics.

### M8 read-only cluster and subscriber-gateway health probe

`scripts/monitor_cluster.py` runs a **one-shot**, loopback-only operational probe against the three Raft node status RPCs and stream gateway's TCP port and initial subscriber-frame handshake. Example:

```sh
python3 scripts/monitor_cluster.py --peers 19000 19001 19002 \
  --gateway 19100 --max-lag 2 --output build/cluster-health.json
```

Exit status `0` indicates no alerts in the sampled probe; `2` indicates at least one alert. The JSON response includes accessible nodes, reported leader claims, terms, committed indexes, TCP gateway reachability and individual alert codes. Alerts cover `RAFT_QUORUM_UNREACHABLE`, `NO_REPORTED_LEADER`, `MULTIPLE_REPORTED_LEADERS`, `NODE_UNREACHABLE`, `COMMIT_INDEX_LAG` `STREAM_GATEWAY_UNREACHABLE` and `STREAM_GATEWAY_SUBSCRIPTION_FAILED`.

CTest verifies classifications using deterministic fault fixtures (`operational_monitor_alert_classification`) and checks a real local three-node process cluster plus injected gateway/follower termination (`operational_monitor_live_outage_detection`). This **does not automatically schedule probes or send notifications**, and the gateway check verifies a valid initial snapshot frame but **not** continued delivery of an incremental stream record. A single sample can be transient during leader elections, and it cannot replace sustained monitoring, auth, TLS or a full production-readiness audit.

#### Functional gateway readiness check

The one-shot health probe additionally sends a read-only framed **type-10 subscriber request** with cursor `0` and page limit `1`, and requires a syntactically valid framed **type-11 subscriber response** with a non-regressing cursor and no resync error. A gateway that accepts TCP but returns an invalid or truncated response now produces `STREAM_GATEWAY_SUBSCRIPTION_FAILED`. The JSON includes `gateway_subscription_healthy`; a value of `null` indicates that the TCP gateway was unreachable, so no handshake was attempted. This is a minimal functional readiness check; it is **not a long-lived subscriber delivery test** or a substitute for external monitoring/alert delivery.

### M8 foreground health watcher and opt-in alert delivery

`scripts/watch_cluster.py` periodically runs the one-shot cluster health probe and appends timestamped **JSON Lines (JSONL)** status snapshots to a local file. It emits an alert transition only after the configured number of consecutive failing samples and a recovery notification when the next sample is healthy. Monitoring runs **only while this foreground command is active**; it does not create a daemon, install a scheduler or automatically notify anyone.

```sh
python3 scripts/watch_cluster.py --peers 19000 19001 19002 \
  --gateway 19100 --interval 2 --samples 30 --consecutive 2 \
  --output build/cluster-health-watch.jsonl
```

To optionally send state-transition notices to an **explicitly configured HTTPS receiver**, add `--webhook-url https://YOUR-ENDPOINT.example/alerts`; for bearer authentication use `--token-env TICKRAFT_ALERT_TOKEN` and supply that secret in the process environment. No webhook is called without this option. The HTTP request contains only transition name, alert codes and a timestamp; not the raw cluster status, addresses or logs. A webhook exception is written to JSONL as `WEBHOOK_DELIVERY_FAILED` and printed to stderr; notification delivery is best-effort, with no durable retry queue.

CTest `operational_health_watch_alert_transitions` tests transient-fault suppression, persistent-fault alert delivery, recovery, append-only health samples, HTTPS URL restrictions and handling of failed webhook delivery without claiming success. **Limits:** foreground sampling is not long-running production observability, the probe's gateway check validates an initial subscription frame rather than continuous delivery, and HTTP notification routing/TLS certificates/recipient configuration must be supplied and managed by an operator.

### M5–M7 extended verification (feature branch)

**M5 (TCP cluster failover and recovery):** `follower_wal_restart_catchup` terminates each follower in turn while a two-node quorum continues committing new binary records, then restarts it with its original durable state file, waits for replication convergence and compares all three persisted committed histories. This supplements leader SIGKILL and leader restart recovery tests; it is **not** an exhaustive proof of all Raft failure modes or disk corruption recovery.

**M6 (subscriber streaming):** the persistent `tickraft_stream_client.py` now optionally uses `--checkpoint PATH` to resume automatically at the last fully processed page cursor. The file is written via temporary-file fsync, atomic rename and directory fsync. Invalid JSON or out-of-range cursors fail closed. Explicit `--reset-checkpoint` starts over at cursor zero following a resync requirement:

```sh
python3 scripts/tickraft_stream_client.py 19100 --checkpoint build/subscriber-cursor.json --pages 20
python3 scripts/tickraft_stream_client.py 19100 --checkpoint build/subscriber-cursor.json --reset-checkpoint --pages 20
```

Checkpoint persistence occurs **after** printing a complete page: a crash after printing but before checkpoint fsync can replay the page. Downstream consumers must deduplicate by log index if they require exactly-once business effects. This is **client-side** durable resume state, not a replicated server-side acknowledgment ledger, exactly-once delivery, or unlimited retention.

**M7 (benchmark repeatability):** `scripts/benchmark_repeatability.py` starts a new local three-node cluster and subscriber gateway for each repetition, preserves every result, and records descriptive minimum, median and maximum of measured submit throughput, sample p95 receipt latency, maximum latency and scheduling delay. The CI job measures three independent eight-subscriber 60/s scenarios with 60 unique events each and archives `tickraft-subscriber-repeatability`:

```sh
python3 scripts/benchmark_repeatability.py ./build/tickraft_auto_node \
  --subscribers 8 --rate 60 --events 60 --workers 8 --repetitions 3 \
  --output build/repeatability-report.json
```

Variability across three short samples is reported, not hidden; it is **not** an independent machine measurement, confidence interval, long-running soak or p99/SLA guarantee. Only cite benchmark numbers after a successful CI run.
