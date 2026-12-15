# Cluster Configuration - Design Rationale

## Fixed Cluster Size

The system operates on a fixed cluster size of three nodes.
While a potential extension would be to support arbitrary cluster
sizes, scalability in distributed systems is not simply a matter
of introducing additional nodes.

For example, the system currently employs a full-mesh topology,
whereby the number of connections grows quadratically with the
number of nodes. Furthermore, extending the cluster size would
require revisiting aspects of the replication and election
mechanisms.

As the primary aim of the project is to explore the fundamental
concepts behind distributed systems, the existing three-node
architecture is considered sufficient within the project scope.

## Startup Configuration

Currently, each node has its own entry point, despite the
underlying startup logic being largely identical. This introduces
unnecessary duplication, increasing the maintenance overhead
of the system.

The proposed solution is to consolidate these entry points into
a single KVNode class, whereby node-specific parameters are
externalised into configuration files. This would allow multiple
instances of the same node implementation to be executed with
different identities, ports, peer addresses and persistence
directories.

Ultimately, the purpose of this refactor is to improve the
maintainability, portability and ease of use of the system,
rather than to extend its distributed capabilities. As such,
the fixed three-node architecture will be retained.