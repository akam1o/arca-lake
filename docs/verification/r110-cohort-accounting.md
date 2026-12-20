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
| cache copies (a bucket with a cache tier; `gc.rs` `delete_cache_copies`) | no | more than 3 per generation | `arca_node_written_bytes_total{kind="cache"}`: any rise is not evaluable (R-110 configures no cache tier) | node scrape | — | — |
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

- a **base**: for each node, its last sample read by a time `T` (within
  the gap of `T`), with its read's start `s_i⁻` and end `s_i⁺`; the
  node's value was read at some moment in `[s_i⁻, s_i⁺]`. `T` may be any
  time from the gap before `t_s` while `max s_i⁺ + δ < t_s + grace`
  (600 s): before any of the cohort's records can be retired on a node.
  Every base gives a valid bound; the analysis takes the largest;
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
        − 3·(max(0, Q − S − K) + P)    other generations queued or pending at the snapshot
        − 3·E(b0 − δ, t)              generations the load retired after b0
        − 3·F(b0 − δ, t)              shard-bearing failures the counters show after b0
        − RC(t)                       reconciliation removals after the base
```

- `E(b0 − δ, t)` counts, from every ledger (main and smoke), the attempts
  requested by `t − 1,140 s + δ` (a generation's records are counted no
  earlier than its retirement plus the GC grace and the retention less
  the skew; the gateway never deletes shards) whose outcome is at or
  after `b0 − δ`, or that have none. An `unknown` result (no answer, or a
  503 other than `SlowDown`) counts as none: the gateway has no request
  deadline, and a metadata commit whose outcome was unknown may still
  apply, so the server may act after the client recorded it:
  - DELETEs not of the cohort's operations (a retry of the cohort's own
    is the cohort's), not refused or unsent;
  - acknowledged PUTs of a key with any earlier PUT attempt whose result
    is not `refused` or `not-sent` (an `unknown` one may have committed);
  - PUTs whose result is neither `ack`, `refused` nor `not-sent`.
- `S` counts the retired generations the snapshot checked (the first 256
  of the queue) and found with no chunk record and no cache placement, and
  whose header is not a multipart root's. GC deletes the shards those
  records name and nothing else (collecting a multipart root retires its
  parts, so a root is never in `S`), and a retired generation takes
  no new record of either kind (an append requires it pending; cache
  population and tier switches require it committed), so GC retires no
  record of theirs; shards they stored but never appended are orphans,
  counted by `RC`. A `reserve_chunk` refusal (throttled) leaves such a
  generation.
- `K` counts the cohort's deletes acknowledged by `b0 − δ` that are
  proven to have retired an existing generation: the key's last earlier
  attempt (in any ledger) is an acknowledged PUT that ended before the
  delete was requested, and no earlier attempt on the key is `unknown`
  (it may act later). Such a generation was retired before the
  snapshot's read version and is in `Q`, unless already collected (then
  its records are in the base's pending count or were counted by `c2`,
  which the bound already does not credit). `Q − K` is therefore an
  upper bound of the other generations in `Q`.
- `F(b0 − δ, t)` is the rise, summed over every gateway, of node capacity
  refusals, the commit queue's two refusals, `meta_txn_exhausted` and
  `refused_write_settle_timeouts`, from each gateway's last sample read by
  `b0 − δ` to its first sample read after `t`, with no gateway restart or
  counter reset over that span. (Unlike `E`, `F` is not delayed: a
  failure's counter can increase after its generation was retired.)
  The repair and migration check runs from the earliest snapshot's
  `b0` less a gap; snapshots before the first sample of every node and
  the gateway are not used. A failure counted earlier belongs to a
  generation that began before the snapshot's read version: it is in
  `P` or `Q`, or its records are in the pending count or counted by
  `c2`.
- `RC(t)`: removals logged after the last log sample read before
  `min s_i⁻`, up to the log sample read after the first controller sample
  (read after `t − 540 s`) showing no reconcile pass running that started
  before `t − 540 s`. Over that span: no task error, reconcile error or
  unreachable node (read up to a controller sample read after that one),
  no leadership or fence change, and at least one `reconcile pass` line
  (a log that hides it, or a stalled reconciliation, is not evaluable).
  Former members' shards (a `StaleEpoch` retry, a membership change) are
  removed by reconciliation and counted here.

**Why it is a lower bound of the cohort's records counted by `t`** (for
one base and one snapshot; the largest over valid choices is then one of
them).
- Every record counted in `(c2, t]` was reclaimed on its node by a pass
  that started after `max s_i⁺`, so after node `i`'s read.
- Such a record that is not the cohort's was:
  - either retired by node `i`'s read: it is in `pending_i(s_i)`;
  - or retired after it, so after the snapshot's read version
    (`≤ finished`, `finished + δ ≤ s_i⁻`). Its generation was then queued
    or pending at the snapshot (`Q − K` other ones, and `P`), or began
    after `b0`: a load event (`E`) or a shard-bearing failure (`F`); or
    the record is a reconciliation removal (`RC`).
- Each generation has at most 3 records.
- Records counted by `c2` are not in `R(t) − R(c2)`.
- Double counting in the subtracted terms only lowers the bound.

(A remark on evaluability, not on the bound: the cohort's own records are
reclaimable no earlier than `t_s + 540 s`, so none is counted by `c2`.)

**Preconditions on the load.** The proof takes a `SlowDown` from
admission, `reserve_chunk` or placement as shard-free: true for an object
of one chunk, which every configuration enforces (`object_size ≤
chunk_bytes`, §12.1 of r110-next-plan.md). `S` and `K` are disjoint only
if every object the load writes has a non-empty body (a zero-byte object
has no chunk record, so its generation could be in both): every
configuration fixes `object_size` at 1,024. The loads upload no multipart
object (`Q`'s 3 records per generation and `S` both assume it).
A binary that exports the snapshot without the shardless count (built
before it was added) gives no bound: every snapshot key is required.

**The end's delay.** The bound reaches `3n` once the cohort and every
other generation it subtracts have been counted. Another generation
reclaimed after the cohort (a pending lease that expires after the base,
a write with no answer) delays the end, by up to its own chain: the
window is then longer and the rate lower than the truth, on the safe
side for the gate's conditions 13 and 14.

**P2's viability.** P2's cohort deletes last longer than the GC grace,
and a snapshot taken during them holds cohort generations `K` cannot
credit (acknowledged within `δ` of `b0`); an older snapshot taken while
stage 4's fill had PUTs in flight counts them as pending (`P`), and one
before D1's collection counts D1 in `E`. So P2 usually rests on a
snapshot of the refusal's last seconds before stage 5, whose queue holds
the throttled `reserve_chunk` refusals: `S` takes them out
(`tests/test_accounting.py`, `test_p2_after_throttled_refusals_with_a_long_cohort`:
evaluable with `S`, never without). A generation left in that queue
*with* a chunk record and fewer than 3 records (a write failed after a
partial placement) still keeps P2 short: not evaluable, never passed.
The result records, per base and snapshot, what was subtracted.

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

### 4.1 Two revisions after r110-c6's CAP1 (2026-12-20)

r110-c6's CAP1 (r110-next-plan.md §15) had 31 reconciliation removals
that never reached `R`: `arca_controller_shards_deleted_total` ended 31
above `arca_controller_reclaimed_total`, which equalled 3 × the ledgers'
deletes of existing keys exactly. The bullet above ("`RC` is the logged
removals, which are reclaimed too") does not hold for them, and P2 ended
31 records short for good. Why they retired nothing on their nodes is not
established; both revisions below hold whatever the reason.

**RC never credited (every run under the revision).** For a reading early
in the window, `RC(t)`'s end can be a log sample read before a late
base's own log sample, and `rc_end − l0` was then negative: removals that
retired no record were added back, with no pending count to offset them
(`test_a_removal_before_a_late_bases_log_sample_is_never_credited`: above
the truth before the fix). `RC` is now `max(0, rc_end − l0)`: only ever
more subtracted. No earlier run is affected: r110-c5's runs had no
removal, and r110-c6 CAP1's analysis as run is unchanged.

**The run's closure (`campaign.CLOSURE_REVISION`, r110-c6's CAP2 and S1
only).**
- *Proven retirements* `G` (`accounting.proven_retired`), from every
  ledger, keys written by one ledger only: an acknowledged DELETE whose
  key's last earlier attempt not refused or unsent is an acknowledged PUT,
  every earlier attempt having ended before the delete was requested; a
  key's history stops at its first attempt with no outcome or an unknown
  one. Each is a distinct generation with all 3 shards stored (the
  gateway acknowledges a write only when every shard is durable,
  `write_shards`: `m_ack = m`).
- *The closure* `T`: the first controller sample such that a leader's
  snapshot started after the last proven acknowledgement (less `δ`) shows
  no retired and no pending generation; every node's first pending read
  started after that snapshot finished (plus `δ`) shows 0; and `T` reads
  the count after every reclaim pass begun by those reads had ended (a
  base's `c` and `c2`). Over the run up to `T`: `R` and the controller's
  CPU time never go back from its first sample; every node's CPU time
  never goes back; no repair, migration or cache write, no quarantined
  record and no quarantine log write (the quarantined gauge lags: it is
  read after a compaction pass), no damaged reclaim history, and a
  retention constant and above 0 on every node; and from the first proven
  retirement's request on, no reclaim error or refusal, no leadership or
  fence change, and no node the controller counts as not deferring (a
  node that does not defer removes a record on delete, never counted:
  `R(T)` would then hold fewer than `3G` proven records and the cap be too
  small). Every proven retirement was requested after the controller's
  first sample. The configured retention is above 0.
- *Product premise* (reviewed in the code of v0.4.0, `ec27c6e5`): GC
  collects a generation by deleting each member's shard of each chunk
  (`gc::delete_shards`); a node that defers deletes retires the live
  record (`DeleteShard`), which stays retired until reclaimed or kept as
  needed; a finished generation's shards are never needed; a reclaim is
  counted at its pass's end unless the pass fails on that node or the
  answer is lost (both counted as reclaim errors). So at `T` each proven
  generation's 3 records are in `R(T)`, and `R(T) − 3G` bounds every other
  record counted by `T`, reconciliation's included. Residual exceptions,
  not observed by the conditions and far-fetched in these runs: a retired
  record the reclaim judges still needed is made live again uncounted
  (only if GC's `finish` keeps failing for a retention, while snapshots
  show retired generations); a delete succeeds without retiring (a group
  or node missing from the map, `NotFound`, no live record), which needs
  a membership change or lost data (excluded by the repair, migration
  and restart conditions).
- *Proven, one to one.* A counted delete pairs with its acknowledged PUT;
  that PUT's generation is retired by the delete's acknowledgement (by
  the delete, or by a later write ordered before it). An overwrite proves
  only the generation the delete retires.
- *Use.* For a reading `t ≤ T`, `RC(t)` is replaced by
  `min(RC(t), R(T) − 3G)`; after `T`, and with no closure, `RC` as above.
  `R(T) < 3G` is a contradiction: no closure. The result records the
  closure or why there is none.
- On r110-c6 CAP1's evidence (diagnostic only; CAP1 stays Incomplete):
  `G` 97,592, `R(T)` 292,776, so the cap is 0; P2 evaluable at 4,440 s
  after its base, every CAP row passing.
- S1 has the same stage 7 (settle and quiet) as a CAP, where CAP1's
  closure was found; a run with no quiet end keeps the full `RC` (safe,
  possibly not evaluable).
- Tests: `tests/test_accounting.py` `Closure` (the model's reconciliation
  removals retiring nothing or reaching the count; random mixes always
  sound; each condition's failure leaving no closure), each condition
  with a mutation entry in `tests/mutate.py`.

## 5. The observation added to the controller

**What is added** (`metadata::ops::gc::queue_counts`, called at the end
of the controller's GC pass). After each GC pass that completes, one
read-only transaction reads both ranges, up to a cap (10,000 each). The
values are exported from one locked snapshot:

- `arca_controller_gc_snapshot_retired_generations`;
- `arca_controller_gc_snapshot_pending_generations`;
- `arca_controller_gc_snapshot_retired_shardless_generations` (of the
  first 256 retired generations, those with no chunk record and no cache
  placement, and not multipart roots, read in the same transaction; a lower
  bound; the number checked is `min(256, retired)`);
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

**Cost.** One read transaction of at most 2 × 10,001 keys and up to
3 × 256 one-key reads, made one after another, per GC pass (30 s
interval). The cost is measured in §7.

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
- **P2's refusal rules (R5a's carried refusal, its rise, a refusal
  beginning inside the window) are not applied**: a refusal adds no
  record the bound does not count (a shard-free `SlowDown`, or a counted
  failure). P2's admission course is recorded with the phase. This
  changes what a CAP P2 accepts as its scenario, and needs the
  maintainer's approval with the campaign that adopts the revision.
- **Rehearsals** refuse the revision too (`campaign.validate`); a host
  rehearsal of the sampler and the snapshot needs the same approval.
- **P3** keeps its rules.
- **A run without the added observation** (H `6fa65b39`, or any run before
  the revision) is not evaluable under it. CAP1 of r110-c4 has no snapshot
  and no `meta_txn_exhausted`. A replay of it is diagnostic only and never
  admissible.

## 7. Verification

- **Oracle.** `tests/acct_model.py` models H's paths event by event
  (generations created, committed, aborted or left pending, expired,
  collected or deferred; shards retired, reclaimed per node, counted at a
  pass's end; reconciliation removing and logging at its pass's end; the
  sampler reading each target over an interval, the count before the
  running marks). The true set of the cohort's records counted at each
  controller read is the oracle; the bound sees only the samples and the
  ledgers (`tests/test_accounting.py`).
- **Soundness**: in every case, adversarial and random ones included, the
  bound is never above the truth, and the phase never ends before the
  truth reaches `3n`.
- **Evaluability**: it reaches `3n` in the realistic cases: a clean run;
  many shard-free refusals; counted failures with a failed abort; unknown
  outcomes, overwrites and other deletes; a deferred generation with
  failed snapshot reads; orphans; another cohort before; a reclaim pass
  across the base with slow reads. A shard-bearing failure leaving fewer
  than 3 records keeps it short (safe).
- **Unknowns** give no bound: a missing ledger, snapshot or counter, a
  truncated or follower's snapshot, a restart or reset, an error or a
  leadership change, a repair or migration, no reconcile pass logged, a
  log sample not read whole.
- **Mutation entries** (`acct:`, `cap acct:`) remove each term and check.
  Equivalent changes are not entries: a base later than `t_s + grace`
  (still sound, by `K`'s argument above), a node sample older than the
  gap and a failure counter missing (both already refused by the
  coverage checks of the repair/migration and gateway counters), and
  dropping the clamp `max(0, Q − S − K)` (`S` and `K` count disjoint
  generations each in `Q` under the non-empty-body precondition, so the
  difference is never negative).
- **The product's export** is tested by itself (PR #131): the metadata
  count, the controller's export, the real GC pass through `/metrics`,
  and a FoundationDB count and cost sample (CI, #131: p50 9.6 ms at
  2 × 10,000 keys, against 6.3 ms for the existing paged backlog read;
  with the shardless check of 256 entries, the figure CI prints for this
  PR is recorded in its merge).
