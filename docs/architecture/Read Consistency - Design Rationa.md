# Read Consistency - Design Rationale & Trade-offs

## Current Design

In the current implementation, read operations are handled entirely
locally by the node that receives them. Unlike mutating operations,
reads do not need to undergo replication or persistence, as they do
not introduce any changes to the state of the system.

However, this design introduces a notable limitation in terms of
consistency. Due to the nature of majority-based commitment, not all
nodes will necessarily have applied the latest committed operation
at the point at which a read is performed. Consequently, a client
may retrieve a stale value despite the corresponding mutation having
already been committed.

While this window of staleness is expected to be relatively small
under normal operating conditions, this is not a guarantee.
Circumstances such as network partitions may prolong this window
significantly.

## Alternative Approaches

One approach considered was to forward all read operations to the
leader, similarly to how mutating operations are currently handled.
This would mitigate the issue of staleness arising from follower
replication lag. However, this would require extending the cluster
communication protocol and introducing additional execution paths
for what is otherwise a very simple operation.

Furthermore, this approach does not fully address the consistency
problem. An isolated leader may continue to serve stale reads,
unaware that another leader has been elected elsewhere in the
cluster.

A more comprehensive approach would be to treat reads similarly to
mutating operations, whereby they undergo replication and majority
commitment before execution. This could provide linearizable reads,
but at the added cost of persistence overhead, additional execution
time and exposure to persistence-related failures for operations
that do not actually mutate state.

Alternatively, a mechanism such as Raft's ReadIndex could be
implemented, whereby the leader verifies its authority through
quorum communication and ensures that the necessary committed
operations have been applied before servicing a read. This would
remove the need to persist read operations, though it would still
introduce communication overhead and additional complexity to
the system.

## Design Rationale

Ultimately, the decision was made to retain entirely local reads.
The main advantage of this approach is that read operations remain
simple and inexpensive, without introducing dependencies on the
replication and persistence mechanisms of the system.

This is not an ideal solution in terms of usability, as the
possibility of retrieving stale values introduces friction for
clients that depend on strong consistency. However, given the
scope of the project, the benefits of introducing stronger read
guarantees were not considered sufficient to justify the
additional complexity and overhead.

As such, the system prioritises the simplicity and performance
of read operations, while maintaining stronger safety mechanisms
for operations that mutate state.

## Future Work

A potential extension to the system would be to provide multiple
read consistency modes. This would allow clients to select between
inexpensive local reads and linearizable reads, depending on the
consistency requirements of their use case.

A mechanism such as ReadIndex would be particularly suitable for
the latter, as it would provide stronger consistency guarantees
without introducing unnecessary persistence overhead.

## Consistency Guarantees

- Reads are performed against the locally applied state.
- Linearizable reads are not guaranteed.
- Read-your-writes consistency across nodes is not guaranteed.
- Staleness is not bounded by a guaranteed time interval.