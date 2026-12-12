# Distributed KV Store

A Java-based distributed key-value store developed as a hands-on exploration of concurrency, networking, durable storage, replication, consensus, consistency, and fault tolerance.

The project began as a concurrent, single-node TCP server and has evolved into a three-node replicated system with persistent storage, majority-based commits, automatic leader election, failover, and follower recovery.

## Current Status

**V3 — Raft-Based Replication and Automatic Failover (In Development).**

The system currently supports:

- Three independently running Java server nodes
- Persistent, full-mesh TCP connections between nodes
- Dynamic leader-follower architecture
- Automatic leader election and failover
- Persistent election terms and voting state
- Log freshness validation during elections
- Client connections to any node
- Follower-to-leader forwarding of write operations
- Term-based, leader-ordered mutation replication
- Majority-based commits (2 of 3 nodes)
- Current-term commit restrictions
- AppendEntries-based replication and heartbeat messages
- Per-follower replication progress tracking
- Conflicting uncommitted log entry reconciliation
- Write-ahead logging (WAL) and durable operation storage
- Persistent snapshots and automatic checkpointing
- Recovery through snapshots and WAL replay
- Leader-driven follower catch-up using missing log entries or snapshot transfers
- Snapshot installation recovery using persistent installation intent markers
- Startup and reconnection synchronisation
- Read/write gating while followers are synchronising
- Concurrent TCP clients and per-key reader/writer coordination

### Current Limitations

This is an educational distributed systems implementation, not a production-ready database or a fully verified implementation of Raft.

- Writes require an available leader and a reachable majority.
- Follower reads are not guaranteed to be strictly linearizable.
- Follower reconnection can trigger unnecessary elections and leadership changes.
- Conflicting log histories and snapshot suffix reconciliation require further targeted testing.
- Network partitions and arbitrary crash points require further correctness verification.
- Crash recovery has been tested at selected process-exit points but does not establish complete power-loss durability.
- Full consensus correctness has not been formally established.

## Architecture

### Cluster Topology

The cluster consists of three nodes:

| Node | Role | Client Port | Cluster Port |
|---|---|---|---|
| Melchior (A) | Dynamic | 7001 | 8001 |
| Balthasar (B) | Dynamic | 7002 | 8002 |
| Casper (C) | Dynamic | 7003 | 8003 |

Nodes maintain persistent TCP connections for inter-node communication. Clients can connect to any node, while the currently elected leader coordinates mutation ordering and replication.

### Leader Election and Failover

Nodes operate as followers, candidates, or leaders.

When a follower experiences an election timeout, it can become a candidate, increment its current term, and request votes from other nodes.

Candidates must obtain a majority of votes to become leader. Voting decisions account for election terms, previous votes, and the freshness of the candidate's replicated log.

A newly elected leader appends a NO_OP entry in its current term and begins coordinating replication.

Election terms and voting state are persisted across restarts.

Nodes observing a higher election term relinquish outdated leadership or candidacy.

### Mutation Processing

1. A client submits a mutation to any node.
2. A follower forwards the mutation to the current leader, if necessary.
3. The leader assigns a log index and term and persists the operation.
4. The leader replicates the operation through AppendEntries messages.
5. Followers validate the preceding log index and term before accepting entries.
6. Followers persist accepted entries and acknowledge replication.
7. The leader tracks replication progress independently for each follower.
8. The leader advances the commit index once the majority and current-term commit requirements are satisfied.
9. Committed operations are applied to the in-memory state.
10. The client receives the operation result.

If a write times out, its commit status may be unknown to the client.

### Replication and Log Consistency

The leader maintains two replication indices for each follower:

- `nextIndex` — the next log entry to send.
- `matchIndex` — the highest log index known to have been successfully replicated.

Followers validate incoming entries against their local log history.

When inconsistencies are detected, the leader adjusts the follower's replication position and retries. Conflicting uncommitted entries can be removed and replaced with entries from the leader's log.

Each node also maintains:

- `logEnd` — the highest locally persisted log index.
- `commitIndex` — the highest known committed log index.
- `lastApplied` — the highest log index applied to the local state.

### Persistence and Recovery

Each node maintains durable operation history using a write-ahead log and snapshots.

On startup, persisted state is reconstructed using the latest snapshot and subsequent committed log entries.

Checkpointing reduces the amount of log history required for recovery. Snapshots preserve both the index and term of the last included log entry.

Checkpoint coordination protects state application and replication message preparation against concurrent log compaction.

### Snapshot Installation

When a follower falls behind the leader's compacted log boundary, ordinary log replication is no longer sufficient.

The leader transfers a snapshot containing the state and its associated boundary index and term through an InstallSnapshot message.

The follower determines whether its existing WAL suffix can be retained by comparing the incoming snapshot boundary against its local log history.

Following successful installation, ordinary AppendEntries replication resumes from the snapshot boundary.

Snapshot installation uses a persistent intent marker to support recovery from interrupted installations.

The marker records:

- Snapshot boundary index
- Snapshot boundary term
- Whether the existing WAL suffix should be retained

The marker is persisted before snapshot installation begins and removed after the snapshot, WAL, and replication metadata have been updated.

During startup, an outstanding marker allows the node to identify and recover an interrupted installation.

### Cluster Synchronisation

Followers synchronise with the current leader through AppendEntries and InstallSnapshot messages.

The leader determines the required catch-up mechanism using each follower's replication progress and the current snapshot boundary.

Followers reject client operations while synchronising and transition to `READY` once the required synchronisation has completed.

This prevents a synchronising follower from serving state known to be outdated. It does not guarantee linearizable follower reads during ordinary replication.

## Testing

The project has undergone manual integration, regression, and targeted crash-recovery testing.

Testing across development phases has covered:

- Cluster startup and inter-node connectivity
- Client operations through leaders and followers
- Cross-node replication
- Persistence across full cluster restarts
- Majority availability with one follower offline
- Write timeouts without a majority
- Follower disconnects and repeated reconnections
- WAL-based catch-up
- Snapshot recovery
- Automatic synchronisation after reconnection
- Leader election and automatic failover
- Former leader recovery and synchronisation
- Read and write readiness gating
- Concurrent writes to the same key
- Checkpointing during replicated operation processing
- Snapshot installation following log compaction
- Snapshot installation followed by WAL catch-up
- Interrupted snapshot installation before snapshot replacement
- Interrupted snapshot installation after snapshot and WAL modification

The October 8 regression campaign recorded 10 passing scenarios. A later campaign covered 26 numbered scenarios, with the final scenario's restart-persistence checks passing and its additional cross-node write check not run.

Subsequent V3 testing demonstrated automatic leader failover, snapshot-based follower recovery, and recovery from selected interrupted snapshot installation scenarios.

Unexpected elections were observed during some follower reconnections. State convergence and continued operation were observed despite these leadership changes. The underlying cause remains under investigation.

Earlier regression results have not all been rerun against the latest V3 implementation.

These are manually observed results rather than formal proofs of distributed consistency or exhaustive fault-injection testing.

See [Cluster Regression Test Report](docs/testing/cluster-regression-report.md).

## Documentation

- [Distributed Architecture](docs/distributed-architecture.md)
- [Multi-Node Operation Processing Audit](docs/multinode-operation-processing-audit.md)
- [Cluster Regression Test Report](docs/testing/cluster-regression-report.md)

## Version History

### V3 — Raft-Based Replication and Automatic Failover (In Development)

Extended the static leader-follower architecture with dynamic leadership and Raft-inspired replicated-log coordination.

Added:

- Automatic leader election and failover
- Persistent election terms and voting
- Candidate log freshness validation
- AppendEntries replication and heartbeats
- Per-follower replication progress tracking
- Term-based log entries
- Current-term commit restrictions
- NO_OP entries following leader election
- Conflicting log reconciliation
- Snapshot boundary term persistence
- Leader-driven snapshot installation
- Checkpoint and replication coordination improvements
- Persistent snapshot installation intent markers
- Interrupted snapshot installation recovery
- Targeted integration and crash-recovery testing

### V2 — Multi-Node Replication and Recovery

Extended the persistent single-node implementation into a three-node distributed system.

Added:

- Leader-follower replication
- Persistent cluster connections
- Follower write forwarding
- Leader-ordered operation logging
- Majority-based commits
- Replication indices and commit tracking
- Automatic follower catch-up
- Snapshot-based cluster recovery
- Connection lifecycle management
- Startup and reconnection synchronisation
- Client readiness gating
- Multi-node integration and fault-recovery testing

### V1 — Persistence and Checkpointing

Extended the single-node server with durable storage and crash recovery.

Added:

- Append-only mutation logging
- Ordered log replay
- Persistent snapshots
- Automatic checkpointing
- Background checkpoint worker
- Coordination between checkpoints and client operations
- Snapshot and log-tail recovery
- Atomic snapshot replacement
- Length-prefixed persistence encoding
- Storage durability improvements

### V0 — Concurrent In-Memory Server

Initial implementation focused on networking and concurrency.

Added:

- TCP client/server communication
- PUT, GET and DELETE operations
- Multiple concurrent client connections
- Per-key reader/writer locking
- Concurrent reads and exclusive writes

## Roadmap

### Completed

- [x] Concurrent single-node server
- [x] Persistent operation log
- [x] Crash recovery and WAL replay
- [x] State snapshots and automatic checkpointing
- [x] Persistence hardening
- [x] Three-node cluster networking
- [x] Static leader-follower replication
- [x] Majority-based commits
- [x] Follower forwarding
- [x] Automatic follower catch-up
- [x] Snapshot-based recovery
- [x] Startup and reconnection synchronisation
- [x] Multi-node regression testing
- [x] Leader failure detection and election protocol
- [x] Persistent leader terms and voting
- [x] Automatic leader failover
- [x] AppendEntries-based replication
- [x] Replicated-log consistency mechanisms
- [x] Leader-driven snapshot installation
- [x] Checkpoint coordination refactoring
- [x] Interrupted snapshot installation recovery

### Planned

- [ ] Structured election and leadership transition logging
- [ ] Investigation of unnecessary reconnection elections
- [ ] Targeted conflicting log history testing
- [ ] Snapshot WAL suffix retention and removal testing
- [ ] Additional crash-injection and recovery testing
- [ ] Persistence failure handling
- [ ] Network partition testing
- [ ] Full V3 regression testing
- [ ] Stronger follower-read consistency guarantees
- [ ] Further consensus correctness verification

## Project Goals

The primary objective is to understand distributed systems by implementing their underlying mechanisms rather than relying on existing distributed database frameworks.

Development prioritises correctness, durability, fault recovery, and understandable architecture over throughput or large-scale deployment.

The current development phase focuses on strengthening and verifying the Raft-based replication architecture, particularly under leadership changes, conflicting log histories, network partitions, and interrupted persistence operations.
