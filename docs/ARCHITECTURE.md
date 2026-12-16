# TickRaft architecture (experimental local cluster)

```mermaid
flowchart LR
  Feed["Synthetic market-data generator"] --> Codec["Binary codec / CRC32 / sequence checks"]
  Codec --> Client["Identified client submit (optional ID)"]
  Client --> Leader["Elected Raft leader"]
  Leader <-->|"RequestVote / AppendEntries (TCP)"| F1["Follower 1"]
  Leader <-->|"RequestVote / AppendEntries (TCP)"| F2["Follower 2"]
  Leader --> W0[("Durable node state / WAL")]
  F1 --> W1[("Durable node state / WAL")]
  F2 --> W2[("Durable node state / WAL")]
  Leader -->|"Committed log pages"| Gateway["Python asyncio subscriber gateway"]
  F1 -.->|"On leader change"| Gateway
  F2 -.->|"On leader change"| Gateway
  Gateway --> S1["Subscriber A"]
  Gateway --> S2["Subscriber B ... H"]
  Monitor["Health watch / alert classification"] -.-> Leader
  Monitor -.-> Gateway
```

## Component boundaries

- **Feed validation:** versioned binary frames, CRC32, gap detection, duplicate suppression, bounded out-of-order handling.
- **Replicated log:** three separate C++17 loopback TCP processes; node-local durable state; leader election; quorum commit; follower catch-up; leader replacement.
- **Client semantics:** an identified submission embeds a stable request ID in replicated log entries and supports tested idempotent retries. Anonymous submissions are not idempotent.
- **Subscriber service:** separate Python asyncio process pages committed snapshot/delta data from Raft nodes, serves ordered subscriber frames, applies bounded queues and explicit resync paths.
- **Observability:** read-only status probe plus optional bounded health watcher and HTTPS webhook transitions. Notification delivery to an external operator is not a demonstrated deployment.

## Failure boundaries

- A leader may be terminated and replaced without loss of **previously committed entries in tested scenarios**.
- Network partitions, RPC drops and limited delays are injected through controlled test hooks; they do not simulate every real network failure.
- Slow subscriber clients can be isolated; disconnected clients must resume with cursors and **no universal exactly-once end-to-end delivery** is claimed.
- All published measurements use synthetic data and local loopback processes, not an independently deployed multi-host system.

See [Acceptance status](ACCEPTANCE_STATUS.md), [benchmark evidence](benchmarks.md), and the latest [GitHub Actions runs](https://github.com/olabs123-hue/Tickraft/actions).
