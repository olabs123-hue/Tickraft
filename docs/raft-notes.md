# M3 Raft election-only simulator — implementation status

**Implemented:** in-process 3-node RequestVote/VoteResponse and heartbeat timer messages, term/vote hard-state file with fsync and atomic rename, majority election, seeded election timeouts, simulated message delay/drop/partition, stop/restart.

**Tests (9):** leader election, stable leader heartbeat, leader kill and new election, minority isolation, complete lack of quorum, seeded packet loss, durable term/vote across restart, higher-term stepdown, duplicate-vote rejection.

**Not implemented:** Raft log entries or term/index, RequestVote log freshness, AppendEntries consistency, replication, majority commit, follower catchup, state machine, snapshots, TCP networking or subscriber gateway. All simulator logs are empty. The separate M2 feed WAL is not the Raft replicated log. Election-only behavior must not be described as a complete Raft implementation or distributed market-data service.

**Simulator scope:** synthetic time and message delivery; deterministic unit tests only, not production failover benchmarks.

Next M4: durable replicated log entries and last-log checks, follower match/next index management, append consistency and conflict repair, current-term majority commit, and seeded partition/recovery tests.

## M4 synchronous replication experiment

`ReplicatedCluster` is a **separate** in-process model with persistent logs, election-time log freshness, prev-entry checks, quorum commits, divergent suffix correction and restart catch-up. Tests cover representative scenarios only. It is **not yet integrated** with the M3 timer-driven election simulator and is not a TCP cluster. No end-to-end feed replication or leader failover latency is claimed.
