# Raft Failure and Partition Testing

**Date:** 12 December 2026  
**Branch:** `feature/leader-election`

## Objective

Verify the persistence fail-stop handlers introduced on 10 December and exercise cluster recovery under live message partitions, quorum loss and repeated leader failures.

## Results

| Test | Observed result | Status |
| --- | --- | --- |
| WAL append failure | Casper terminated; failed entry absent from WAL; caught up after restart. | Pass |
| WAL truncation failure | Conflicting-history recovery scenario passed with an injected exception between metadata persistence and WAL truncation. | Pass |
| Election metadata persistence failure | Casper did not vote during the failed attempt; cluster recovered and Casper recognised the current leader's term. | Pass |
| Metadata failure after application | Persisted commitIndex and lastApplied remained unchanged; Casper caught up after restart. | Pass |
| Committed WAL loading failure | Entry persisted in WAL without advancing persisted commitIndex or lastApplied; restart recovered. | Pass |
| Live leader partition | Majority elected a replacement leader, committed a competing write and reconciled the isolated leader after healing. | Pass |
| Loss and restoration of quorum | Writes unavailable without quorum; operation and convergence restored after reconnecting followers. | Pass |
| Repeated leader failures | Cluster recovered, replication metadata converged and latest committed value was retained. | Pass |
| Final regression suite | Passed after removal of temporary partition instrumentation. | Pass |

## Persistence failure injection

Temporary IOException injections exercised the existing fail-stop handlers. Injections were removed before recovery. No additional production fixes were required during this session.

## Live partition testing

Temporary checks in ClusterReaderThread and ClusterWriterThread discarded cluster messages whenever a node-specific marker file existed in the project root. JVM system properties supplied the node identifiers. Client communication and node processes remained active. Removing the marker restored cluster messaging.

Melchior was isolated and Balthasar became leader. The majority committed `PUT name correct`, reaching logEnd, commitIndex and lastApplied of 8. Melchior retained an uncommitted conflicting entry at index 7, with commitIndex and lastApplied at 6. After healing, Melchior recovered and converged with the majority.

A second test isolated both followers, then restored one follower to regain quorum before restoring the other. The test passed.

## Repeated leader failures

Successive leader failures and recovery were exercised with changes to the same key. During loss of quorum, the remaining node stayed in SYNCING. After reconnecting the nodes, synchronisation completed, replication metadata matched and the latest committed value was available on all three nodes.

## Cleanup and regression

Temporary partition checks, JVM arguments and marker files were removed. The normal regression suite passed with the clean code.

## Limitations

These are manually reported scenario results, not an exhaustive automated test suite or formal proof of Raft correctness. The partition mechanism simulates bidirectional message loss, not TCP disconnection. Injected IOExceptions do not establish resilience to real disk faults or power loss. Election message ordering was not independently verified by packet capture. The regression suite's individual cases and logs were not supplied for this report.
