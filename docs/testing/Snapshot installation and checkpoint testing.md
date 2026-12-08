# Snapshot installation and checkpoint testing

**Date:** 2–3 December 2026  
**Scope:** Raft-lite checkpoint coordination, snapshot transfer, WAL catch-up, interrupted snapshot installation recovery and follower reconnection stability.

## Results

Results are based on manual testing reported during development, not an independently executed automated test suite.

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
| Matching local WAL suffix retention | Not tested | Requires targeted scenario. |
| Conflicting local WAL suffix removal | Not tested | Requires targeted conflicting history; retainSuffix=false was exercised during catch-up but does not establish conflicting suffix coverage. |

## Follower reconnection investigation

**Date:** 3 December 2026

### Issue

Restarting a disconnected follower occasionally caused unnecessary term increases and leadership changes despite the incumbent leader remaining operational.

### Investigation

Inspection of the node initialisation, connection management and election logic identified a timing mismatch:

- Heartbeat interval: 200ms.
- Randomised election timeout: 800–1500ms.
- Original TCP reconnection interval: 2000ms.

The reconnection interval exceeded the maximum election timeout, allowing a restarting follower to potentially initiate an election before receiving a heartbeat from the incumbent leader.

Even if the follower's log was insufficiently up to date to win an election, its higher term could cause the incumbent leader to step down.

### Changes

- Reduced the TCP reconnection interval from 2000ms to 200ms across all three nodes.
- Suppressed repetitive reconnection console messages, retaining one notification per reconnection cycle.
- Left heartbeat and election timeout intervals unchanged.

### Retesting

Casper was repeatedly terminated and restarted while the remaining nodes continued processing operations.

| Scenario | Status |
|---|---|
| Disconnect with a fresh WAL and reconnect after checkpointing and two subsequent WAL entries | Passed |
| Disconnect one operation before checkpointing and reconnect after the next operation triggers checkpointing | Passed |
| Reconnect after checkpointing with one subsequent WAL entry | Passed |
| Disconnect and reconnect within the same checkpoint cycle | Passed |

Five trials were performed across different cluster states, with the four scenarios above recalled during documentation. No unnecessary leadership changes were observed.

### Conclusion

The results support the hypothesis that the original reconnection interval contributed to disruptive elections during follower recovery.

The reduced interval successfully mitigated the observed behaviour under the tested conditions. However, it does not eliminate the possibility of disruptive elections under other network conditions. PreVote remains a potential future improvement.

## Known observations and follow-up

- Unnecessary leadership changes during follower reconnection were mitigated by reducing the TCP reconnection interval. Five subsequent trials passed without unnecessary elections.
- Consider structured election and leadership transition logging if unexplained term increases recur.
- Consider PreVote as a future improvement to election stability under network partitions and prolonged disconnections.
- Verify ordinary checkpoint recovery when a crash occurs between snapshot replacement and WAL compaction.
- Verify interrupted snapshot installation between snapshot replacement and WAL modification, and after metadata persistence but before marker removal.
- Verify fail-stop behaviour on partial installation I/O failure and repeated crashes during recovery.
- Run targeted suffix retention/removal tests and a full regression suite before treating this phase as fully verified.
- Current crash injection uses `System.exit(99)`; this is process-exit testing, not proof of power-loss durability.

## Milestone assessment

The original observed compaction failure did not recur. Snapshot transfer, subsequent WAL catch-up, restart and two interrupted-installation scenarios demonstrated successful recovery.

The subsequent reconnection investigation identified a plausible timing-related cause of unnecessary elections. Reducing the reconnection interval produced successful recovery without unnecessary leadership changes across five repeated trials.

Suitable for a development milestone commit, subject to removing all injected exits. This is not a claim of complete Raft correctness or exhaustive crash safety.