# Distributed KV Store

A Java-based distributed key-value store developed as a practical exploration of concurrency, networking, persistent storage, distributed consensus and fault tolerance.

The project began as a concurrent, single-node TCP server and was incrementally extended into a three-node replicated system supporting automatic leader election, majority-based commits, persistent storage and recovery following node failures.

The primary objective was to develop an understanding of distributed systems through the implementation of their underlying mechanisms, rather than relying on existing distributed database frameworks.

## Key Features

- Three-node cluster with persistent, full-mesh TCP connections.
- Raft-inspired leader election and automatic failover.
- Leader-ordered replication and majority-based commits.
- Client connections to any node, with follower-to-leader write forwarding.
- Conflicting log entry detection and reconciliation.
- Write-ahead logging, persistent snapshots and automatic checkpointing.
- Automatic follower recovery through log replication or snapshot installation.
- Recovery mechanisms for interrupted persistence operations.
- Concurrent client connections and per-key reader/writer coordination.
- External cluster configuration and interactive client node selection.

The system is implemented using standard Java libraries without external dependencies.

## Getting Started

### Requirements

- Java Development Kit (JDK) 17 or later.
- Java and javac available on PATH.
- Windows for the provided build and launch scripts.

### Building the Project

From the project root, run:

```cmd
build.bat
```

This compiles the Java source files into the `bin` directory without requiring an IDE.

### Launching the Cluster

```cmd
KV_Launcher.bat
```

The launcher starts all three server nodes and opens an interactive client. The client presents the available nodes and allows the user to select which node to connect to.

### Launching an Individual Node

Individual nodes can also be started manually:

```cmd
java -cp bin kv.server.KVNode configs/cluster.properties Melchior-1
```

### Launching a Client

```cmd
java -cp bin kv.client.KVClient configs/cluster.properties
```

Alternatively, a target node can be specified directly:

```cmd
java -cp bin kv.client.KVClient configs/cluster.properties Balthasar-2
```

### Client Commands

The client supports the following commands:

```text
PUT <key> <value>
GET <key>
DELETE <key>
RESET
```

Command names are case-insensitive.

For example:

```text
PUT name Alice
GET name
DELETE name
```

`RESET` clears all stored key-value pairs and should be used with caution.

## Cluster Configuration

Cluster configuration is defined in `configs/cluster.properties`, allowing node identities, host addresses and ports to be modified independently of the implementation.

The default configuration is:

| Node | Host | Client Port | Cluster Port |
|---|---|---|---|
| Melchior-1 | localhost | 7001 | 8001 |
| Balthasar-2 | localhost | 7002 | 8002 |
| Casper-3 | localhost | 7003 | 8003 |

Node roles are determined dynamically through the election protocol rather than assigned through configuration.

The provided launcher uses the default node identities. If these identities are modified, the corresponding launcher arguments must also be updated.

## System Architecture

### Leader Election and Replication

The system employs a Raft-inspired replication protocol in which nodes operate as followers, candidates or leaders.

Leadership is established through majority voting, with voting decisions accounting for election terms, previous votes and the freshness of each candidate's log. Election metadata is persisted across restarts.

Mutation requests received by followers are forwarded to the current leader, which establishes operation ordering and coordinates replication. Entries are persisted locally and replicated to followers through AppendEntries messages.

The leader maintains independent replication progress for each follower and advances the commit index subject to majority and current-term commit requirements. Committed operations are subsequently applied to the local state.

Conflicting uncommitted entries are reconciled against the leader's log following leadership changes or follower reconnection.

### Persistence and Recovery

Each node maintains a write-ahead log, persistent snapshots, replication metadata and election metadata.

Automatic checkpointing periodically captures the applied state and compacts the corresponding log history, reducing the amount of replay required during recovery.

Followers that fall behind the leader are recovered through ordinary log replication where sufficient log history remains available. Where the required history has been compacted, the leader transfers a snapshot before resuming log replication.

Persistent installation intent markers allow interrupted snapshot installations to be identified and recovered during startup. Additional recovery mechanisms address interrupted checkpointing, conflicting log truncation and inconsistencies between persisted replication metadata and the operation log.

### Concurrency and Consistency

Concurrent client requests are coordinated through per-key reader/writer locking, while broader coordination mechanisms protect state application and replication against concurrent checkpointing.

Read operations are served from the local state of the connected node. This avoids the additional communication overhead associated with forwarding every read to the leader, but does not provide strictly linearizable reads.

Nodes undergoing synchronisation reject client operations until the required recovery process has completed.

## Testing and Reliability

Development was supported by manual integration testing, regression testing and targeted fault injection.

Testing has covered:

- Concurrent client operations and cross-node replication.
- Persistence across full cluster restarts.
- Majority availability and write timeouts following quorum loss.
- Automatic leader election, failover and former leader recovery.
- Conflicting log histories following leadership changes.
- WAL-based and snapshot-based follower recovery.
- Interrupted checkpointing and snapshot installation.
- Snapshot suffix retention and removal.
- Persistence failures during log and metadata operations.
- Simulated network partitions and repeated node failures.
- Cluster operation with alternative node identities and ports.

Selected persistence failure scenarios were reproduced through deliberate process termination and injected I/O exceptions, allowing recovery behaviour to be examined at specific stages of persistence operations.

Detailed testing procedures, observations and results are retained in the [testing documentation](docs/testing/).

These results demonstrate the observed behaviour of the implementation under the scenarios examined, rather than establishing formal consensus correctness or exhaustive fault tolerance.

## Design Trade-offs and Limitations

The scope of the project was deliberately constrained to prioritise understandable architecture, persistence and fault recovery over scalability and performance optimisation.

The principal limitations are:

- Cluster membership is fixed at three nodes.
- Writes require an available leader and a reachable majority.
- Local reads are not guaranteed to be linearizable or to provide cross-node read-your-writes consistency.
- A timed-out mutation may have an unknown commit outcome from the client's perspective.
- Unnecessary elections may occur during network disruption or reconnection.
- Recovery testing does not establish complete power-loss durability.
- The replication protocol has not been formally verified against the complete Raft specification.

The system is an educational implementation and is not intended for production deployment.

## Documentation

Technical documentation is organised according to its purpose:

- [Architecture](docs/architecture/) — system architecture, configuration decisions and consistency trade-offs.
- [Audits](docs/audits/) — examinations of component responsibilities and operation processing.
- [Refactoring](docs/refactor/) — architectural changes and their underlying rationale.
- [Testing](docs/testing/) — regression reports, fault-injection procedures and recovery observations.

Documentation from earlier development phases has been retained to illustrate the architectural evolution of the system. Some historical documents therefore describe implementations that have since been superseded.

## Development History

| Version | Development Focus |
|---|---|
| V0 | Concurrent single-node TCP server and in-memory storage. |
| V1 | Persistent operation logging, snapshots and checkpoint recovery. |
| V2 | Three-node replication, majority commits and automatic follower recovery. |
| V3 | Dynamic leadership, Raft-inspired log replication, conflict reconciliation and strengthened failure recovery. |

The final development phase consolidated node startup, externalised cluster configuration and introduced standalone build and launch scripts.

Throughout development, the emphasis remained on understanding the relationship between concurrency, persistence, replication and failure recovery, and on examining the trade-offs that arise when extending a local storage system into a distributed one.