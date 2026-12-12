# Snapshot installation and checkpoint testing

**Date:** 2–9 December 2026  
**Scope:** Raft-lite checkpoint coordination, snapshot transfer,
WAL catch-up, interrupted snapshot installation recovery,
follower reconnection stability, ordinary checkpoint recovery
and WAL suffix reconciliation.

## Results

Results are based on manual testing reported during development,
not an independently executed automated test suite.

| Test | Status | Evidence / observation |
|---|---|---|
| Basic client operations | Previously passed | Earlier regression tests; not fully rerun against this revision. |
| Leader/follower replication | Previously passed | Earlier regression tests; successful replication also observed during current tests. |
| Leader election and failover | Previously passed | Earlier regression tests; leadership changes observed during current tests. |
| Normal checkpoint and compaction | Passed | Threshold 3; successful writes, snapshot boundary 9 and remaining WAL entry 10 observed on Casper. Original missing-WAL-entry exception did not recur. |
| Majority writes with follower offline | Passed | Remaining nodes continued accepting writes and checkpointing. |
| Snapshot catch-up | Passed | Casper installed snapshot at index 12, term 1, and converged with peers. Unexpected election initially occurred; subsequent reconnection timing adjustment mitigated this behaviour in repeated tests. |
| Snapshot followed by WAL catch-up | Passed | Casper recovered a newer snapshot and subsequent WAL entry. Successful repeat without election. |
| Full cluster restart | Passed | Successful election, new NO_OP and synchronised recovered state reported. |
| Interrupted installation after snapshot/WAL update | Passed | Injected exit after writeSnapshot; pending marker observed at boundary 30, term 6, retainSuffix=false. Restart recovered state, removed marker and converged. Leadership changes observed. |
| Interrupted installation before snapshot replacement | Passed (end-to-end) | Injected exit after intent write; restart caught up and marker absent, with no unexpected election. Intermediate disk state was not inspected, so the precise recovery branch was not independently verified. |
| Follower reconnection and election stability | Passed | Five repeated follower restart trials across different checkpoint and WAL states produced no unnecessary leadership changes after reducing the reconnection interval. |
| Interrupted ordinary checkpoint | Passed | Injected exit after snapshot replacement but before WAL compaction. Startup recovery completed compaction and the cluster subsequently converged. |
| Matching local WAL suffix retention | Passed (component test) | Snapshot boundary matched local index and term. Entries 4 and 5 were preserved and replication metadata advanced to 3, 3, 5. |
| Conflicting local WAL suffix removal | Passed (component test) | Snapshot boundary term differed from the local term. Existing WAL was discarded and replication metadata became 3, 3, 3. |
| Interrupted installation with matching suffix | Passed (component test) | Injected exit after snapshot persistence and WAL compaction. Startup recovery reconciled metadata, preserved the retained suffix and removed the pending marker. |

## Follower reconnection investigation

**Date:** 3 December 2026

### Issue

Restarting a disconnected follower occasionally caused
unnecessary term increases and leadership changes despite
the incumbent leader remaining operational.

### Investigation

Inspection of the node initialisation, connection management
and election logic identified a timing mismatch:

- Heartbeat interval: 200ms.
- Randomised election timeout: 800–1500ms.
- Original TCP reconnection interval: 2000ms.

The reconnection interval exceeded the maximum election
timeout, allowing a restarting follower to potentially
initiate an election before receiving a heartbeat from
the incumbent leader.

Even if the follower's log was insufficiently up to date
to win an election, its higher term could cause the
incumbent leader to step down.

### Changes

- Reduced the TCP reconnection interval from 2000ms to
  200ms across all three nodes.
- Suppressed repetitive reconnection console messages,
  retaining one notification per reconnection cycle.
- Left heartbeat and election timeout intervals unchanged.

### Retesting

Casper was repeatedly terminated and restarted while the
remaining nodes continued processing operations.

| Scenario | Status |
|---|---|
| Disconnect with a fresh WAL and reconnect after checkpointing and two subsequent WAL entries | Passed |
| Disconnect one operation before checkpointing and reconnect after the next operation triggers checkpointing | Passed |
| Reconnect after checkpointing with one subsequent WAL entry | Passed |
| Disconnect and reconnect within the same checkpoint cycle | Passed |

Five trials were performed across different cluster states,
with the four scenarios above recalled during documentation.
No unnecessary leadership changes were observed.

### Conclusion

The results support the hypothesis that the original
reconnection interval contributed to disruptive elections
during follower recovery.

The reduced interval successfully mitigated the observed
behaviour under the tested conditions. However, it does not
eliminate the possibility of disruptive elections under
other network conditions. PreVote remains a potential
future improvement.

## Interrupted ordinary checkpoint recovery

**Date:** 3 December 2026

### Issue

An interruption after atomic snapshot replacement but
before WAL compaction could leave entries in the WAL
that were already represented by the persisted snapshot.

This caused startup WAL continuity validation to fail
because it expected the first remaining entry to follow
the snapshot boundary.

### Changes

Introduced recoverInterruptedCheckpoint(), executed
during node startup before WAL continuity validation.

The recovery mechanism:

1. Retrieves the persisted snapshot boundary and term.
2. Determines whether the WAL contains entries at or
   before the snapshot boundary.
3. Validates the corresponding WAL boundary entry's term.
4. Completes WAL compaction through the snapshot boundary.

This mechanism does not require an additional pending
checkpoint marker and does not reset replication metadata
to the snapshot boundary.

### Testing

A process exit was injected immediately after snapshot
replacement but before WAL compaction.

Both Melchior and Casper terminated after reaching the
injected exit. Balthasar remained operational but could
not establish a majority.

After removing the crash injection and restarting the
terminated nodes:

- Interrupted WAL compaction was recovered.
- The cluster established a leader.
- Replication and state convergence resumed successfully.

Numerous election attempts occurred while Balthasar was
isolated, resulting in a substantial term increase.

### Result

**Passed.**

The interrupted checkpoint was recovered successfully
without requiring manual modification of persisted data.

## Snapshot WAL suffix reconciliation

**Date:** 9 December 2026

### Objective

Validate the two branches of snapshot installation:

- Retain the local WAL suffix when the incoming snapshot
  boundary matches a local entry in both index and term.
- Discard the existing WAL when the boundary does not
  match the local history.

Additionally, verify that interrupted snapshot installation
recovery preserves a matching suffix.

### Testing methodology

The tests were performed as isolated component tests
using Melchior.

WAL and replication metadata were manually prepared
while all nodes were stopped.

A temporary invocation of installSnapshotCatchUp() was
inserted into node startup after OperationProcessor
initialisation but before networking and election
threads were started.

This allowed snapshot installation to be tested
deterministically without election timing or network
communication influencing the results.

These tests validate snapshot installation and recovery
behaviour rather than the leader's decision to transmit
a snapshot.

### Initial test state

WAL:

    1 1 NO_OP
    2 1 PUT 4:name5:jagla
    3 1 PUT 3:age2:21
    4 1 PUT 4:city6:london
    5 1 PUT 4:name6:wiktor

Replication metadata:

| Field | Value |
|---|---|
| lastApplied | 2 |
| commitIndex | 2 |
| logEnd | 5 |

Entries 3–5 represented an uncommitted local suffix.

### Test 1 - Matching snapshot boundary

An incoming snapshot was installed with:

- Boundary index: 3.
- Boundary term: 1.
- Snapshot contents: name=jagla, age=21.

The incoming boundary matched the local WAL entry at
index 3 in both index and term.

Under Raft's Log Matching Property, the matching boundary
establishes a common history through that index.

The subsequent WAL entries can therefore be retained
for later reconciliation through AppendEntries, without
implicitly committing them.

#### Observed snapshot

    snapshot last applied = 3
    snapshot last term = 1
    4:name5:jagla
    3:age2:21

#### Observed WAL

    4 1 PUT 4:city6:london
    5 1 PUT 4:name6:wiktor

#### Observed replication metadata

| Field | Value |
|---|---|
| lastApplied | 3 |
| commitIndex | 3 |
| logEnd | 5 |

#### Result

**Passed.**

The snapshot replaced the state through index 3,
the corresponding WAL prefix was compacted and the
subsequent uncommitted suffix was preserved.

### Test 2 - Conflicting snapshot boundary

The original test data was restored.

An incoming snapshot was installed with:

- Boundary index: 3.
- Boundary term: 2.
- Snapshot contents: name=jagla, age=25.

The local entry at index 3 belonged to term 1, while
the incoming snapshot boundary belonged to term 2.

The mismatch indicated that the local history had
diverged by the snapshot boundary. The subsequent WAL
suffix could not safely be retained.

#### Observed snapshot

    snapshot last applied = 3
    snapshot last term = 2
    4:name5:jagla
    3:age2:25

#### Observed WAL

Empty.

#### Observed replication metadata

| Field | Value |
|---|---|
| lastApplied | 3 |
| commitIndex | 3 |
| logEnd | 3 |

#### Result

**Passed.**

The incoming snapshot was installed successfully,
the conflicting WAL was discarded and all replication
indexes were reconciled to the snapshot boundary.

### Test 3 - Interrupted installation with matching suffix

The original test data was restored and the matching
snapshot from Test 1 was used.

A process exit was injected immediately after
writeSnapshot(), following snapshot persistence and
WAL compaction but before in-memory state installation
and replication metadata persistence.

#### Observed state immediately after interruption

Snapshot:

    snapshot last applied = 3
    snapshot last term = 1
    4:name5:jagla
    3:age2:21

WAL:

    4 1 PUT 4:city6:london
    5 1 PUT 4:name6:wiktor

Replication metadata:

| Field | Value |
|---|---|
| lastApplied | 2 |
| commitIndex | 2 |
| logEnd | 5 |

Pending snapshot installation marker:

    boundaryIndex = 3
    boundaryTerm = 1
    retainSuffix = true

The persisted snapshot and WAL reflected the incoming
installation, while replication metadata still reflected
the previous state.

#### Recovery

The injected exit and temporary snapshot installation
invocation were removed.

Melchior was restarted without manually modifying any
persisted files.

Startup recovery detected the pending installation,
completed the metadata reconciliation and removed the
pending marker.

#### Observed state after recovery

| Component | Result |
|---|---|
| Snapshot | Unchanged |
| WAL | Entries 4 and 5 preserved |
| lastApplied | 3 |
| commitIndex | 3 |
| logEnd | 5 |
| Pending installation marker | Removed |

#### Result

**Passed.**

Interrupted snapshot installation recovery successfully
preserved the matching WAL suffix and reconciled
replication metadata.

### Conclusion

Both snapshot boundary reconciliation branches behaved
as intended.

The matching boundary branch preserved the subsequent
uncommitted WAL suffix, while the conflicting boundary
branch discarded the incompatible local history.

Recovery from an interrupted matching-suffix installation
also completed successfully.

No implementation changes were required during these
three component tests.

## Known observations and follow-up

- Unnecessary leadership changes during follower reconnection
  were mitigated by reducing the TCP reconnection interval.
  Five subsequent trials passed without unnecessary elections.
- Consider structured election and leadership transition
  logging if unexplained term increases recur.
- Consider PreVote as a future improvement to election
  stability under network partitions and prolonged
  disconnections.
- Verify interrupted snapshot installation between snapshot
  replacement and WAL modification, and after metadata
  persistence but before marker removal.
- Verify ordinary checkpoint recovery where commitIndex
  exceeds the snapshot boundary.
- Verify fail-stop behaviour on partial installation I/O
  failure and repeated crashes during recovery.
- Matching and conflicting suffix reconciliation have been
  validated through isolated component tests, not targeted
  end-to-end network scenarios.
- Run a full regression suite before treating this phase
  as fully verified.
- Current crash injection uses System.exit(99); this is
  process-exit testing, not proof of power-loss durability.

## Milestone assessment

The original observed compaction failure did not recur.
Snapshot transfer, subsequent WAL catch-up, restart and
interrupted snapshot installation scenarios demonstrated
successful recovery.

The subsequent reconnection investigation identified a
plausible timing-related cause of unnecessary elections.
Reducing the reconnection interval produced successful
recovery without unnecessary leadership changes across
five repeated trials.

Interrupted ordinary checkpoint recovery was implemented
and successfully tested.

Targeted component testing subsequently validated matching
WAL suffix retention, conflicting suffix removal and
recovery from interrupted installation with suffix retention.

The tested snapshot installation and recovery mechanisms
behaved as intended without requiring further implementation
changes during the suffix reconciliation tests.

Suitable for a development milestone commit, subject to
removing all temporary test invocations and injected exits.

This is not a claim of complete Raft correctness or
exhaustive crash safety.