# Snapshot installation and checkpoint testing

**Date:** 2 December 2026  
**Scope:** Raft-lite checkpoint coordination, snapshot transfer, WAL catch-up and interrupted snapshot installation recovery.

## Results

Results are based on manual testing reported during development, not an independently executed automated test suite.

| Test | Status | Evidence / observation |
|---|---|---|
| Basic client operations | Previously passed | Earlier regression tests; not fully rerun against this revision. |
| Leader/follower replication | Previously passed | Earlier regression tests; successful replication also observed during current tests. |
| Leader election and failover | Previously passed | Earlier regression tests; leadership changes observed during current tests. |
| Normal checkpoint and compaction | Passed | Threshold 3; successful writes, snapshot boundary 9 and remaining WAL entry 10 observed on Casper. Original missing-WAL-entry exception did not recur. |
| Majority writes with follower offline | Passed | Remaining nodes continued accepting writes and checkpointing. |
| Snapshot catch-up | Passed with observation | Casper installed snapshot at index 12, term 1, and converged with peers. Unexpected election occurred. |
| Snapshot followed by WAL catch-up | Passed | Casper recovered a newer snapshot and subsequent WAL entry. Successful repeat without election. |
| Full cluster restart | Passed | Successful election, new NO_OP and synchronised recovered state reported. |
| Interrupted installation after snapshot/WAL update | Passed | Injected exit after writeSnapshot; pending marker observed at boundary 30, term 6, retainSuffix=false. Restart recovered state, removed marker and converged. Leadership changes observed. |
| Interrupted installation before snapshot replacement | Passed (end-to-end) | Injected exit after intent write; restart caught up and marker absent, with no unexpected election. Intermediate disk state was not inspected, so the precise recovery branch was not independently verified. |
| Matching local WAL suffix retention | Not tested | Requires targeted scenario. |
| Conflicting local WAL suffix removal | Not tested | Requires targeted conflicting history; retainSuffix=false was exercised during catch-up but does not establish conflicting suffix coverage. |

## Known observations and follow-up

- Some follower reconnections caused unnecessary term increases and leadership changes. Replication converged and operations continued successfully in observed tests. The cause remains unconfirmed.
- Hypothesis: a reconnecting follower starts an election before receiving a heartbeat, advertises a higher term, and disrupts the incumbent leader despite having an older log. Investigate with structured election and leadership transition logging; consider PreVote if confirmed.
- Verify ordinary checkpoint recovery when a crash occurs between snapshot replacement and WAL compaction.
- Verify interrupted snapshot installation between snapshot replacement and WAL modification, and after metadata persistence but before marker removal.
- Verify fail-stop behaviour on partial installation I/O failure and repeated crashes during recovery.
- Run targeted suffix retention/removal tests and a full regression suite before treating this phase as fully verified.
- Current crash injection uses System.exit(99); this is process-exit testing, not proof of power-loss durability.

## Milestone assessment

The original observed compaction failure did not recur. Snapshot transfer, subsequent WAL catch-up, restart and two interrupted-installation scenarios demonstrated successful recovery. Suitable for a development milestone commit, subject to removing all injected exits. This is not a claim of complete Raft correctness or exhaustive crash safety.
