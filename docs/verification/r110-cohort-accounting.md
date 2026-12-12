# R-110: counting a delete cohort's reclaimed records

Status: development record (2026-12-12). This file creates no campaign, run,
ledger or approval. It is the basis of the cohort accounting in
`benchmarks/linux/r110/cap.py` (the cohort accounting revision, §6) and of the
observation the controller adds for it (§5).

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
| abort failed or not attempted | no | the same, once its lease expires | not exported; its cause is one of the rows above; the pending index (§5) | — | — | yes |
| generation pending, lease running | no | none yet; ≤ 3 after expiry | **not exported by H**; added: the pending index's count (§5) | — | — | yes |
| shards stored but not appended (a failure between `write_shards` and the append) | no | orphans | reconciliation's log `reconcile pass deleted=N` | at the pass's end | log read whole or not evaluable | yes (`min_orphan_age` 900 s, then a pass) |
| DELETE of an existing key (the cohort's, or another stage's) | cohort's own: yes; else no | 3 | ledger (op_id), result not `refused` / `not-sent` | — | — | other stages': yes |
| DELETE of a missing key | — | 0 | ledger (counted as 3: an upper bound) | — | — | — |
| smoke loads (stage 2: heartbeat, limit, ops) | no | as the rows above | the smoke loads' own ledgers in the evidence | — | — | yes |
| probes (stage 5 PUT probe, baseline GETs) | no | as the rows above | ledger, `kind=probe` | — | — | yes |
| GC: expiry of a pending lease (`expire_pending`) | — | moves a generation to the retired queue | counted in the snapshot (§5) | each GC pass | — | — |
| GC: retired generation waiting (grace 600 s) | — | ≤ 3 | `arca_controller_gc_backlog`: **paged over several transactions, kept when its read fails**; added: one consistent count with its times (§5) | end of a GC pass | — | yes |
| GC: deferred (node error), `Deleted` with finish deferred, batch error | — | stays in the retired queue, or shards already retired | retired-queue count; `arca_controller_task_errors_total` for a failed pass | — | — | yes |
| GC: shards deleted | — | retires 1 record per shard on its node | the nodes' `arca_node_reclaim_pending_records` | node scrape | node restart: the deferred log persists | — |
| reconciliation removal (orphan or former member) | no | 1 per shard | the log (one line per pass, at its end); task errors (counted after the running mark clears); `arca_controller_reconcile_errors_total`; unreachable in the log | pass end | process restart: not evaluable | yes |
| repair, migration, rebalance | no | 1 per source shard deleted | `arca_node_written_bytes_total{kind="repair"|"migration"}`: any rise is not evaluable | node scrape | — | — |
| retirement ended because the record is needed again | — | 0 (never reclaimed) | the pending gauge falls | — | — | — |
| reclaim of a retired record | cohort or not | counts 1 | `arca_controller_reclaimed_total`, added at the end of the pass for each node (`process.rs` `reclaim_pass`); a node's failed pass counts nothing | pass end | controller restart resets: not evaluable | **the pass may span the base** |
| reclaim retried after a lost answer | — | 0 more (the node refuses a record no longer retired) | `reclaim_refused_total` | — | — | — |

## 3. What H's exports cannot give, and why it matters

- **No consistent count of what is still outstanding.** `gc_pass` stores
  `arca_controller_gc_backlog` from a read paged over several transactions,
  and only when that read succeeds (`process.rs`, `if let Ok`): after a
  failed read the gauge keeps its last value, and nothing shows the
  failure. The pending-generation index (a write whose abort failed, or
  whose outcome stayed unknown, until its lease expires) is counted
  nowhere.
- **Soundness alone does not need more.** A bound with `b0` at the run's
  start, counting every retiring event and shard-bearing failure of the
  run (§4's `E` and `F` from the start) on a fresh cluster, is a valid
  lower bound from H's exports.
- **But it is never evaluable.** Records counted before the base are not
  in `R(t) − R(c2)`, yet their generations stay in `E`:
  - P1: the smoke stage's 100 deletes alone keep the bound 300 records
    below `3n` for ever;
  - P2: stage 4's D1 deletes (15,881 in c4 CAP1, reclaimed before P2's
    base) keep it 47,643 below.
- **What is needed** is a later `b0`: an instant at which the set of
  generations that may still put records on the nodes is known, so that
  every event before it is either in that set or already done. H has no
  such instant. The snapshot (§5) is one: the retired queue and the
  pending index counted in one transaction, with the times around it.
  It is added for evaluability; soundness rests on §4's argument.

## 4. The bound

Clocks: the controller, the nodes, the gateway, the sampler and every
load run on one host (HOST_B, the plan's layout), so their wall clocks
are one clock. A margin `δ` = 1 s covers its slewing. A run whose
processes are not on one host is not evaluable under this revision.

For a phase with cohort deletes from `t_s` on, pick:

- for each node, its last sample read by `t_s` (within the gap), with its
  read's start `s_i⁻` and end `s_i⁺`; the node's value was read at some
  moment in `[s_i⁻, s_i⁺]`;
- a GC snapshot (§5) with `finished + δ ≤ min s_i⁻`, not truncated: its
  retired-queue count `Q`, its pending count `P` and its `started` time
  `b0`. Every such snapshot gives a valid bound, so the analysis takes
  the largest bound over them (a PUT in flight during a snapshot is
  counted in `P`: safe, but a margin);
- `c`: the first controller sample whose read started after `max s_i⁺`
  showing no reclaim pass running that started at or before `max s_i⁺`;
- `c2`: the first controller sample whose read started after `c`'s read
  ended. H renders `reclaimed_total` before the running mark, so a pass
  ending between the two is in `c2`'s count.
- Only the leader's samples (`arca_controller_leader` 1, its token
  constant): a follower exports zeros, and a former leader keeps its last
  snapshot.

Then for a controller sample `t`, every term an upper bound:

```
LB(t) = [R(t) − R(c2)]
        − Σ_i pending_i(s_i)          records retired by the node's read, not counted by c2
        − 3·(Q + P)                   generations queued or pending at the snapshot
        − 3·E(b0 − δ, t)              generations the load retired after b0
        − 3·F(t)                      shard-bearing failures the counters show
        − RC(t)                       reconciliation removals after the base
```

- `E(b0 − δ, t)` counts, from every ledger (main and smoke), the attempts
  requested by `t` whose outcome is at or after `b0 − δ`, or that have
  none:
  - DELETEs not of the cohort's operations (a retry of the cohort's own
    is the cohort's), not refused or unsent;
  - acknowledged PUTs of a key with any earlier PUT attempt whose result
    is not `refused` or `not-sent` (an `unknown` one may have committed);
  - PUTs whose result is neither `ack`, `refused` nor `not-sent`.
- `F(t)` is the rise, summed over every gateway, of node capacity
  refusals, the commit queue's two refusals, `meta_txn_exhausted` and
  `refused_write_settle_timeouts`, from each gateway's first sample to its
  first sample read after `t`, with no gateway restart.
- `RC(t)`: removals logged after the last log sample read before
  `min s_i⁻`, up to the log sample read after the first controller sample
  (read after `t − 540 s`) showing no reconcile pass running that started
  before `t − 540 s`. Over that span: no task error, reconcile error or
  unreachable node (read up to a controller sample read after that one),
  no leadership or fence change, and at least one `reconcile pass` line
  (a log that hides it, or a stalled reconciliation, is not evaluable).
  Former members' shards (a `StaleEpoch` retry, a membership change) are
  removed by reconciliation and counted here.

**Why it is a lower bound of the cohort's records counted by `t`.**
- Every record counted in `(c2, t]` was reclaimed on its node by a pass
  that started after `max s_i⁺`, so after node `i`'s read.
- Such a record that is not the cohort's was:
  - either retired by node `i`'s read: it is in `pending_i(s_i)`;
  - or retired after it, so after the snapshot's read version
    (`≤ finished`, `finished + δ ≤ s_i⁻`). Its generation was then queued
    or pending at the snapshot (`Q + P`), or entered the queue after
    `b0` from a load event (`E`) or a shard-bearing failure (`F`), or the
    record is a reconciliation removal (`RC`).
- Each generation has at most 3 records.
- Records counted by `c2` are not in `R(t) − R(c2)`.
- Double counting in the subtracted terms only lowers the bound.

(A remark on evaluability, not on the bound: the cohort's own records are
reclaimable no earlier than `t_s + 540 s`, so none is counted by `c2`.)

**When it is evaluable.** In a run without failures, the subtracted terms
are the true numbers:
- `pending(s)`, `Q`, `P`, `E` and `F` are 0, or exact (a generation of
  three records);
- `RC` is the logged removals (which are reclaimed too).

So `LB` reaches `3n` when the cohort is reclaimed. A shard-free
`SlowDown` (the common refusal) adds nothing. A shard-bearing failure with
fewer than 3 records left, an unrelated metadata conflict, or a queued
shard-free generation keeps the bound below `3n`. The phase is then not
evaluable (safe, not a pass).

**Not evaluable:**
- a required sample missing or not read whole;
- a counter going back, or a process's CPU time going back;
- a leadership or fence change, or a repair or migration write;
- no snapshot meeting the conditions, or a truncated snapshot;
- a failure counter or the reconcile log not sampled;
- processes on more than one host.

## 5. The observation added to the controller

**What is added** (`metadata::ops::gc::queue_counts`, called at the end
of the controller's GC pass). After each GC pass that completes, one
read-only transaction reads both ranges, up to a cap (10,000 each). The
values are exported from one locked snapshot:

- `arca_controller_gc_snapshot_retired_generations`;
- `arca_controller_gc_snapshot_pending_generations`;
- `arca_controller_gc_snapshot_truncated` (1 if either range exceeded the
  cap: the counts are then lower bounds);
- `arca_controller_gc_snapshot_started_timestamp_seconds` and
  `arca_controller_gc_snapshot_finished_timestamp_seconds` (Unix seconds,
  millisecond resolution; 0 before the first);
- `arca_controller_gc_snapshot_failures_total`.

A failed read leaves the snapshot unchanged and counts the failure. A GC
pass that fails earlier takes no snapshot. Either way the snapshot's times
show its age. Only the leader runs GC: a follower exports zeros, and a
former leader keeps its last snapshot.

**What is unchanged:**
- GC, reclaim, admission, retention, lease and fence;
- the S3 answers;
- the persistent format and the metadata schema;
- every existing metric.

**Cost.** One read transaction of at most 2 × 10,001 keys per GC pass
(30 s interval). The cost is measured in §7.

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
