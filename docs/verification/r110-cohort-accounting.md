# R-110: counting a delete cohort's reclaimed records

Status: development record (2026-12-12). This file creates no campaign, run,
ledger or approval. It is the basis of the cohort accounting in
`benchmarks/linux/r110/cap.py` (protocol revision "R2-acct", item 6) and of
the observation the controller adds for it (item 5).

## 1. The question

A CAP phase deletes a cohort of `n` objects (one 2+1 chunk each, so three
shard records each). It must show, from what was sampled, that the cohort's
`3n` records were reclaimed, and when. The controller's
`arca_controller_reclaimed_total` counts every record reclaimed, whatever
its source. So a lower bound of the cohort's share is needed that is never
above the truth.

Earlier rules (r110-c3, r110-c4 CAP1) asked for a quiet base and no
contaminating counter in the window. Three reviews of the c4 revision found
paths those rules did not cover (§15 "2026-12-12, after c4 CAP1"). The
table below goes through every path from the source (H, `6fa65b39`, the
same at `main` for these paths).

## 2. Paths and what observes them

"Records" means shard records a storage node retires and the reclaim pass
later counts. "Ledger" is the load's attempt ledger (main and smoke loads).

| Path (where in H) | Cohort? | Records it can leave | What observes it | Update time, unit | Restart, reset, gap | Before base, reclaimed after? |
|---|---|---|---|---|---|---|
| PUT refused by admission before `begin_put` (`backend.rs` `put_object`: `admit_write`, `admit_data`) | no | 0 (no generation) | ledger `refused` (503 `SlowDown`); `arca_gateway_admission_rejected_total` | at the response | gateway restart resets the counter | no |
| PUT refused by `reserve_chunk` before a chunk's shards (`write.rs`) | no | 0 (a generation with no shards; aborted, best effort) | ledger `refused`; the same `rejected` counter | at the response | as above | no records |
| PUT failing placement for capacity (`capacity_exhausted`) | no | 0 from the failed chunk; shards a node stored before another node of the group refused for capacity | `arca_gateway_placement_capacity_failures_total`; `arca_gateway_node_capacity_refusals_total` (one per refused shard write) | at the refusal | gateway restart resets | yes (aborted generation, or pending if the abort fails) |
| PUT refused by the commit queue after its shards (`backend.rs` commit turn) | no | up to 3 | `arca_gateway_commit_queue_refused_{full,wait}_total` | at the refusal | as above | yes |
| PUT failing on `MetaError::TooManyRetries` after placement (append, lease renewal, commit; `meta_err` → `SlowDown`) | no | up to 3 | `arca_gateway_meta_txn_exhausted_total` (`kv.rs` `transact_inner`; every metadata transaction of the process, so an upper bound) | at the error | as above | yes |
| PUT failing with 503 `ServiceUnavailable` (shard write `Failed`, commit outcome unknown or unresolved, no such generation, cluster state) | no | up to 3 | ledger `unknown` (the load records 503 without `SlowDown` as `unknown`, `s3.py`) | at the response | — | yes |
| PUT with no answer (timeout, connection lost; a load stopped by its guard) | no | up to 3 | ledger `unknown` or no outcome | — | — | yes |
| any other 5xx | — | — | the load stops the run | — | — | — |
| PUT acknowledged, new key | no | 0 until deleted | ledger `ack` | — | — | — |
| PUT acknowledged over an existing key | no | 3 (the old generation) | ledger: a key written before | — | — | yes |
| commit outcome unknown, resolved committed | no | as an acknowledged PUT | gateway `meta_txn_unknown_retries` (resolved ones) | — | — | — |
| abort succeeded | no | the shards it placed (≤ 3) | not exported; its cause is one of the rows above | — | — | yes |
| abort failed or not attempted | no | the same, once its lease expires | not exported; its cause is one of the rows above; the pending index (item 5) | — | — | yes |
| generation pending, lease running | no | none yet; ≤ 3 after expiry | **not exported by H**; added: the pending index's count (item 5) | — | — | yes |
| shards stored but not appended (a failure between `write_shards` and the append) | no | orphans | reconciliation's log `reconcile pass deleted=N` | at the pass's end | log read whole or not evaluable | yes (`min_orphan_age` 900 s, then a pass) |
| DELETE of an existing key (the cohort's, or another stage's) | cohort's own: yes; else no | 3 | ledger (op_id), result not `refused` / `not-sent` | — | — | other stages': yes |
| DELETE of a missing key | — | 0 | ledger (counted as 3: an upper bound) | — | — | — |
| smoke loads (stage 2: heartbeat, limit, ops) | no | as the rows above | the smoke loads' own ledgers in the evidence | — | — | yes |
| probes (stage 5 PUT probe, baseline GETs) | no | as the rows above | ledger, `kind=probe` | — | — | yes |
| GC: expiry of a pending lease (`expire_pending`) | — | moves a generation to the retired queue | counted in the snapshot (item 5) | each GC pass | — | — |
| GC: retired generation waiting (grace 600 s) | — | ≤ 3 | `arca_controller_gc_backlog`: **paged over several transactions, kept when its read fails**; added: one consistent count with its times (item 5) | end of a GC pass | — | yes |
| GC: deferred (node error), `Deleted` with finish deferred, batch error | — | stays in the retired queue, or shards already retired | retired-queue count; `arca_controller_task_errors_total` for a failed pass | — | — | yes |
| GC: shards deleted | — | retires 1 record per shard on its node | the nodes' `arca_node_reclaim_pending_records` | node scrape | node restart: the deferred log persists | — |
| reconciliation removal (orphan or former member) | no | 1 per shard | the log (one line per pass, at its end); task errors (counted after the running mark clears); `arca_controller_reconcile_errors_total`; unreachable in the log | pass end | process restart: not evaluable | yes |
| repair, migration, rebalance | no | 1 per source shard deleted | `arca_node_written_bytes_total{kind="repair"|"migration"}`: any rise is not evaluable | node scrape | — | — |
| retirement ended because the record is needed again | — | 0 (never reclaimed) | the pending gauge falls | — | — | — |
| reclaim of a retired record | cohort or not | counts 1 | `arca_controller_reclaimed_total`, added at the end of the pass for each node (`process.rs` `reclaim_pass`); a node's failed pass counts nothing | pass end | controller restart resets: not evaluable | **the pass may span the base** |
| reclaim retried after a lost answer | — | 0 more (the node refuses a record no longer retired) | `reclaim_refused_total` | — | — | — |

## 3. What cannot be told apart from H's exports

- **A stale backlog of zero.** `gc_pass` stores the backlog only when its
  paged read succeeds (`process.rs`, `if let Ok`). After a failed read the
  gauge keeps its last value. Nothing shows the failure.
- **A pending generation.** A write whose abort failed, or whose outcome
  stayed unknown, is in the pending index until its lease expires. It is
  not in the retired queue and is not counted anywhere.
- **A counterexample.** All exported values are equal in the two states
  below, yet in (B) three records of another generation are reclaimed
  inside the next phase's window, and in (A) none:
  - (A) every P1 delete's generation collected and reclaimed; one PUT
    refused by admission (no generation).
  - (B) one P1 delete's generation deferred by a transient node error, the
    backlog read after it failed (the gauge still 0 from the read before);
    one PUT refused by `reserve_chunk` (a shard-free generation, collected).
  - The same in both: the backlog gauge, every node's pending records, the
    reclaimed count at the base, `gc_collected_total` (one collected in
    each), `admission_rejected_total` (one in each), and the ledger (one
    refused PUT, the same deletes).
- **Counting generations ever created against `gc_collected_total`.** Only
  the number of generations ever created could tell (A) from (B), and it is
  not known: an admission refusal and a `reserve_chunk` refusal increment
  the same counter and give the same answer.

## 4. The bound

For a phase with cohort deletes from `t_s` on, pick:

- `s_i`: each node's last sample at or before `t_s`;
- a GC snapshot (item 5) with `finished ≤ min s_i`: its retired-queue count
  `Q`, its pending count `P` and its `started` time `b0`. Every such
  snapshot gives a valid bound, so the analysis takes the largest of them
  (a PUT in flight during a snapshot is counted in `P`: safe, but a
  margin);
- `c`: the first controller sample whose read started after `max s_i`
  showing no reclaim pass running that started at or before `max s_i`;
- `c2`: the first controller sample whose read started after `c`'s read
  ended. H renders `reclaimed_total` before the running mark, so a pass
  ending between the two is in `c2`'s count.

Then for a controller sample `t`, every term an upper bound:

```
LB(t) = [R(t) − R(c2)]
        − Σ_i pending_i(s_i)          records retired by s_i, not counted by c2
        − 3·(Q + P)                   generations queued or pending at the snapshot
        − 3·E(b0, t)                  generations the load retired after b0
        − 3·F(t)                      shard-bearing failures the counters show
        − RC(t)                       reconciliation removals after min s_i
```

- `E(b0, t)` counts, from every ledger (main and smoke):
  - DELETEs not of the cohort, not refused or unsent;
  - acknowledged PUTs of a key written before;
  - PUTs whose result is neither `ack`, `refused` nor `not-sent`;

  each with its outcome at or after `b0` (or none).
- `F(t)` is the rise of node capacity refusals, the commit queue's two
  refusals, `meta_txn_exhausted` and `refused_write_settle_timeouts` from
  the run's first gateway sample to `t`, with no gateway restart.
- `RC(t)`: removals logged after the last log sample read before
  `min s_i`, up to the log sample read after the first controller sample
  (read after `t − 540 s`) showing no reconcile pass running that started
  before `t − 540 s`. Over that span there must be no task error,
  reconcile error or unreachable node (read up to a controller sample read
  after that one), and no leadership or fence change.

**Why it is a lower bound of the cohort's records counted by `t`.**
- Every record counted in `(c2, t]` was reclaimed on its node by a pass
  that started after `max s_i`, so after `s_i`.
- Such a record that is not the cohort's was:
  - either retired by `s_i`: it is in `pending_i(s_i)`;
  - or retired after `s_i` (`finished ≤ s_i`): its generation was queued or
    pending at the snapshot (`Q + P`), or entered the queue after `b0` from
    a load event (`E`), or from a shard-bearing failure (`F`), or it is a
    reconciliation removal (`RC`).
- Each generation has at most 3 records.
- Records counted by `c2` are not in `R(t) − R(c2)`.
- Cohort records cannot be counted before `t_s + 540 s`.
- Double counting in the subtracted terms only lowers the bound.

**When it is evaluable.** In a run without failures, the subtracted terms
are the true numbers:
- `pending(s)`, `Q`, `P`, `E` and `F` are 0, or exact (a generation of
  three records);
- `RC` is the logged removals (which are reclaimed too).

So `LB` reaches `3n` when the cohort is reclaimed. A shard-free
`SlowDown` (the common refusal) adds nothing. A shard-bearing failure with
fewer than 3 records left, or a queued shard-free generation, keeps the
bound below `3n`. The phase is then not evaluable (safe, not a pass).

**Not evaluable:**
- a required sample missing or not read whole;
- a counter going back, or a process's CPU time going back;
- a leadership or fence change, or a repair or migration write;
- no snapshot meeting the conditions, or a truncated snapshot;
- `meta_txn_exhausted` not sampled.

## 5. The observation added to the controller

**What H lacks.** A count of the retired queue and of the pending index
taken in one transaction, with the times around it. `gc_backlog` is paged
and kept on failure, and the pending index is not counted at all.

**What is added** (`metadata::ops::gc::snapshot_counts`, the controller's
GC pass). After each pass, one read-only transaction reads both ranges, up
to a cap (10,000 each). The values are exported from one locked snapshot:

- `arca_controller_gc_snapshot_retired_generations`;
- `arca_controller_gc_snapshot_pending_generations`;
- `arca_controller_gc_snapshot_truncated` (1 if either range reached the
  cap);
- `arca_controller_gc_snapshot_started_unix_ms` and
  `arca_controller_gc_snapshot_finished_unix_ms`;
- `arca_controller_gc_snapshot_failures_total`.

A failed read leaves the snapshot unchanged, so its times show its age.

**What is unchanged:**
- GC, reclaim, admission, retention, lease and fence;
- the S3 answers;
- the persistent format and the metadata schema;
- every existing metric.

**Cost.** One read transaction of at most 2 × 10,000 keys per GC pass
(30 s interval). The cost is measured in item 7.

## 6. The protocol revision

The revision is named in the configuration and the approval of a future
campaign. Runs and campaigns before it keep their rules.

- **P1 and P2:** the phase ends at the first controller sample where
  `LB(t) ≥ 3n` and every other R5 validity check holds. The rate is `3n`
  over R2's window.
- **"Base not quiet" and "other records in the count" replaced.** The
  earlier "base not quiet" rule, and the reconciliation, capacity and
  commit-queue "other records in the count" rules, are replaced by the
  bound for P1 and P2. Each of those is a term of the bound, so its
  effect is accounted, not assumed absent.
- **P1's refusal-free rule (R5a) is kept.** It defines the scenario, not
  the count.
- **P3** keeps its rules.
- **A run without the added observation** (H `6fa65b39`, or any run before
  the revision) is not evaluable under it. CAP1 of r110-c4 has no snapshot
  and no `meta_txn_exhausted`. A replay of it is diagnostic only and never
  admissible.

## 7. Verification

The bound is checked against an independent model of generations and shard
records (`tests/test_accounting.py`): every create, abort, expiry,
collection, retirement and reclaim is an event in it. The true set of the
cohort's reclaimed records is the oracle; the analyser sees only sampled
values. The model's cases, the controller's own test of the exported
snapshot, and the measured cost are recorded in the PRs that add them.
