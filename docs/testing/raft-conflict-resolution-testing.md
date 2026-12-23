# Raft Conflict Resolution Testing

**Date:** 8 December 2026
**Development phase:** V3 - Raft Replication

## Objective

Validate the resolution of conflicting log histories following
a leadership change, including recovery from process crashes
during uncommitted log truncation.

## Implementation Changes

Previously, WAL truncation occurred before the reduced logEnd
was persisted. A crash during this interval could leave
replication metadata ahead of the durable WAL.

The persistence ordering was changed to:

1. Retreat logEnd to the last retained index.
2. Persist replication metadata.
3. Truncate the conflicting WAL suffix.
4. Append the replacement entry.

This allows the existing startup reconciliation mechanism
to handle interrupted truncation without introducing
additional recovery logic.

## Test Results

| Test | Result |
| --- | --- |
| Conflicting history following leadership change | PASS |
| Crash before WAL truncation | PASS |
| Crash after WAL truncation | PASS |

## Test 1 - Conflicting Log Resolution

A leader was isolated by shutting down both followers.
A subsequent write timed out but remained in its WAL
as an uncommitted entry.

The old leader was stopped and the remaining two nodes
established a new leader and committed a competing history.

Upon restarting the old leader:

- The conflicting uncommitted entry was removed.
- The replacement history was replicated.
- The old leader successfully caught up.

## Test 2 - Crash Before WAL Truncation

A process exit was injected immediately after persisting
the reduced replication metadata, but before WAL truncation.

Inspection confirmed that:

- The persisted logEnd had been reduced.
- The conflicting WAL entry remained on disk.

After removing the crash injection and restarting the node,
startup reconciliation and subsequent replication successfully
resolved the conflicting history.

## Test 3 - Crash After WAL Truncation

A process exit was injected after WAL truncation but before
appending the replacement entry.

Inspection confirmed that:

- Replication metadata reflected the reduced logEnd.
- The conflicting WAL suffix had been removed.
- Replacement entries had not yet been appended.

After removing the crash injection and restarting the node,
the missing entries were replicated successfully.

## Conclusion

All three conflict resolution tests passed.

The revised persistence ordering allows recovery from both
tested interruption points using existing startup recovery
and Raft replication mechanisms.

## Limitations

- Tests simulate process termination, not physical power loss.
- Storage I/O failures were not injected.
- Conflicting histories involving snapshot installation
  require separate testing.