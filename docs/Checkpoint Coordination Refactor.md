# Checkpoint Coordination Refactor

## Motivation

Previously, checkpoint protection did not cover the entire
committed operation lifecycle. A checkpoint could capture
updated state before lastApplied had been advanced.

## Changes

- Transferred checkpoint coordination from StateManager
  to OperationProcessor.
- Introduced scoped locking using AutoCloseable and
  try-with-resources.
- Protected state application, lastApplied advancement
  and replication metadata persistence within one scope.
- Retained exclusive locking for RESET and checkpoint creation.
- Removed blocking read-lock acquisition from the
  coordinator's synchronized block.
- Routed client reads and checkpoint worker operations
  through OperationProcessor.

## Testing

- Basic regression tests passed.
- Reduced checkpoint thresholds exposed an issue with
  AppendEntries requesting previously compacted WAL entries.

## Known Limitations

- InstallSnapshot RPC is not yet implemented for Raft.
- AppendEntries preparation is not yet protected against
  concurrent WAL compaction.
- Persistence exception handling requires further review.

## Next Steps

- Implement snapshot-based follower recovery.
- Ensure consistent AppendEntries preparation during compaction.
- Repeat checkpoint and replication regression tests.
