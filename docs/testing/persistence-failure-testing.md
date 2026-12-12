# Persistence failure testing

**Date:** 10 December 2026  
**Scope:** Fail-stop handling for snapshot installation, ordinary checkpointing, WAL operations and replication/election metadata persistence; targeted replication and election safety review.

## Results

Results are based on manual testing reported during development and source review, not an independently executed automated test suite.

| Test | Status | Evidence / observation |
|---|---|---|
| Interrupted snapshot installation with IOException | Passed | Casper initially remained alive and repeatedly disconnected and reconnected. |
| Snapshot installation fail-stop and recovery | Passed | After adding fatal exception handling, Casper terminated and recovered on manual restart. |
| Ordinary checkpoint fail-stop and recovery | Passed | Two nodes terminated on checkpoint failure; the remaining node lacked a majority. Cluster recovered after restart. |
| WAL append failure | Pending | Fail-stop handler implemented; targeted injection deferred. |
| Conflicting WAL truncation failure | Pending | Fail-stop handler implemented; targeted injection deferred. |
| Election metadata persistence failure | Pending | Centralised fail-stop handler implemented; targeted injection deferred. |
| Replication metadata failure after applying a committed operation | Pending | Fail-stop handler implemented; targeted injection deferred. |
| WAL loading failure during committed entry application | Pending | Fail-stop handler implemented; targeted injection deferred. |
| Checkpoint coordination simplification | Regression verification pending | Redundant admission gate identified for removal; final cleanup and regression result not confirmed. |

## Failure handling policy

Network failures are recoverable through reconnection. Persistence failures that may leave memory and disk inconsistent are treated as fatal. The node reports the error, prints the exception stack trace and terminates with exit code 1. Startup recovery is responsible for reconciling recoverable interrupted writes. This policy does not guarantee recovery from permanent storage failure or arbitrary corruption.

## Test 1 - Snapshot installation failure

### Method

An IOException was injected in StorageManager.writeSnapshot() immediately after atomic snapshot replacement and before WAL compaction. Casper was disconnected while the remaining nodes checkpointed, then restarted with the injection enabled to trigger snapshot catch-up.

### Initial observation

- The new snapshot was persisted.
- The original WAL and replication metadata remained unchanged.
- The pending snapshot installation marker remained present.
- Casper remained running while its connection to Melchior repeatedly disconnected and reconnected.

The observed behaviour demonstrated that a persistence exception could interrupt the connection without terminating the node. Startup recovery could not execute while the process remained alive.

### Change and retest

Added IOException handling inside OperationProcessor.installSnapshotCatchUp(), within the exclusive checkpoint scope. The handler reports a fatal persistence failure and terminates the JVM, leaving the pending marker available for startup recovery.

The scenario was repeated. Casper terminated as intended. After removing the injected failure and manually restarting Casper, its state recovered successfully.

**Result: Passed.**

## Test 2 - Ordinary checkpoint failure

### Method

The same IOException injection point was used to interrupt ordinary checkpointing. All three nodes were launched with the injection enabled and writes were issued until checkpointing occurred.

### Change

Replaced the previous non-fatal IOException handling in OperationProcessor.performCheckpoint() with fatal error reporting and JVM termination.

### Observation

- Two nodes encountered the checkpoint failure and terminated.
- Balthasar did not reach the checkpoint failure and could not continue committing writes without a majority.
- After removing the injection and restarting the cluster, recovery succeeded.
- Two NO_OP entries were observed in the recovered WAL, consistent with leadership activity during the scenario.

**Result: Passed.** This was a multi-node failure test, not an isolated leader-only checkpoint failure test.

## Additional persistence protection

| Method | Change |
|---|---|
| persistOperation() | Terminate on WAL append IOException; preserve existing WAL rollback and replication metadata retry mechanisms. |
| truncateUncommittedFrom() | Terminate if metadata persistence or WAL truncation fails; preserve metadata-before-truncation ordering and committed-entry guard. |
| persistElecState() | Terminate on election metadata persistence failure through the shared persistence method. |
| applyCommittedOperation() | Terminate if replication metadata cannot be saved after applying an operation. |
| applyCommittedThrough() | Terminate if loading committed WAL entries throws IOException, preventing continued operation with an advanced commit index and unapplied entries. |

These changes were reviewed during development. Their targeted runtime failure tests were deliberately deferred.

## Replication and election safety review

The review considered one vote per term, persistence of votes and terms before communication, vote deduplication, candidate log freshness, higher-term step-down, majority commitment, current-term commitment restrictions, committed-entry truncation protection and snapshot boundary validation.

The WAL loading failure path in applyCommittedThrough() was identified as an additional concern and protected as described above. The review was not a formal correctness proof or a substitute for network partition testing.

## Follow-up testing

- Inject WAL append failure and verify rollback, termination and restart recovery.
- Inject conflicting WAL truncation failure and verify termination and reconciliation on restart.
- Inject election metadata persistence failure and verify that no unpersisted vote or term is communicated.
- Inject replication metadata persistence failure after applying a committed operation and verify termination and state reconstruction.
- Inject WAL loading failure during committed entry application and verify termination and recovery.
- Verify checkpoint coordination cleanup with a normal checkpoint regression test.
- Investigate election deadline handling on step-down and replication recovery when nextIndex falls below a follower's snapshot boundary.
- Perform network partition, leader failure and broader regression testing.

## Milestone assessment

Snapshot installation and ordinary checkpoint failure handling were successfully exercised through injected IOExceptions and manual restart recovery. Additional persistence paths now have fail-stop protection, but their targeted failure tests remain outstanding. The changes represent a development milestone, not exhaustive crash safety or proof of complete Raft correctness. Injected exceptions and process termination do not establish power-loss durability.
