# R-110: P1 for the refusal-first stage 4 (condition 3)

Status: **design for review; no run, no campaign, no approval.** Written
2026-12-19 against main `21ccb263`, revised the same day after an
independent review. It answers condition 3 of
[r110-stage4.md](r110-stage4.md) ("Conditions for a live
implementation"): a P1 for the refusal-first order, the unrelated
reclaims it must bound, whether D1 reclaims before its last
acknowledgement, and the live-key and attempt budgets. Closed campaigns,
their run IDs and their judgements keep their rules; nothing here applies
to them. Every new rule below is keyed to a configuration that names
`stage4_order: refusal-first` (refused by every campaign so far) and to a
stage-4 timeline marked `order: refusal-first`.

## 1. The order

Stage 4 becomes: the fill (`put-until-refused`, 10/s, new `p` keys) until
admission refuses; the first rejecting gateway sample recorded; D1's
deletes (20/s, the first `d1` keys of L0) under the refusal; the hold
(one PUT a second, new `h` keys) from D1's last acknowledgement until the
first sample out of the refusal; then the wait for D1's chain (quiet) from
1,500 s to 3,000 s after D1's last acknowledgement. Condition 1's rules
(watch admission during the deletes, never join two refusals, no restart
of the clock) and condition 2's deadlines are unchanged.

## 2. What ends the refusal

**Observed.** The refusal the fill reaches at 1 KiB is not a free-space
one. In the three CAPs that reached it, the controller's free fraction
stayed between 43 % and 45 % throughout, and
`arca_controller_admission_excluded_groups` went from 0 to 2 at the
refusal and back to 0 about 60 to 75 s before the state left 3. The
controller excludes a group whose fullest member has less headroom than
`group_min_shards` (64) of the largest shard (`campaign.SETTINGS`'s 1 MiB
`admission_max_chunk_bytes` / k 2 = 512 KiB, so 32 MiB); with no writable
group the state is `WriteRejected` (`evaluate`,
`crates/controller/src/backpressure.rs`). That check carries no
hysteresis margin; the dwell (60 s, restarted by any flap) and the
one-step recovery apply (`step_inner`).

**Not derived.** A node's headroom is its free space less in-flight
writes and its reserve, which includes one tombstone per held record
(`crates/storage-node/src/capacity.rs`, `service.rs`). A reclaim appends
a padded tombstone and lowers the reserve by about as much, so a reclaim
alone frees little; segment compaction returns the space. Which term
moved when the exclusion ended is not in the samples read for this
design. That the first reclaim pass ends the exclusion is an observation,
not a consequence of the source.

**The analogue.** Every CAP so far ran the situation once, in stage 5: the
fill's refusal carried into stage 5, whose deletes run at 20/s from its
start. From each run's samples (reclaim passes counted by controller
reads that ended before the start of the last rejecting gateway scrape,
the bracket `cap.refusal_first_window` uses):

| run | passes inside the bracket (records) | inside, total | share of 3 × 15,881 | slack after the second pass's read |
|---|---|---|---|---|
| r110-c3 CAP1 | 2,352; 4,237 | 6,589 | 13.8 % | 15 s |
| r110-c4 CAP1 | 1,068; 4,178 | 5,246 | 11.0 % | 45 s |
| r110-c5 CAP1 | 1,812; 5,409 | 7,221 | 15.2 % | 15 s |

The pattern repeated: the pass that ended the exclusion (1,068 to 2,352
records: only the earliest deletes were eligible), one full pass about
75 s later (about 75 s of deletes), and the bracket's end 90 to 120 s
after the first pass. The next pass fell outside every time. The second
pass's count was read one sampling interval (15 s) before the bracket
ended in two of the three runs: a timing race, not a structural margin.

These are raw counter rises. For r110-c5 CAP1, the only one of the three
sampled for the cohort accounting, P2's bound (stage 5's cohort,
`accounting.Bound` with the smoke ledgers) equals the raw rise at every
read inside the bracket: 0, then 1,812, then 7,221 at the read 15 s before
the bracket's end. r110-c3 and r110-c4 lack the GC snapshot, so their
bound is not computable. Elsewhere the bound can subtract more: 3 per
outcome-unknown attempt of the whole run, 3 per rise of the gateway's
failure counters since the snapshot, the pending records at the base.

**Transfer to D1 (an estimate).** Stage 5's first deletes are the fill's
newest `p` keys (`driver.py`, stage 5); D1 deletes L0's oldest keys, in
older sealed segments. The mechanism (a delete stream at 20/s starting
under the fill's refusal) is the same; the timing is not proven for D1. A
later recovery is safe for C1a (more passes inside the refusal) but
lengthens the hold. The CAP's row 13a (§5) decides.

**Consequence for C1a.** C1a needs 10 % of D1's records attributable
inside the refusal. With D1 = 0.15 R_b (15,881 at R_b 105,876) that is
4,764 records: the second pass plus part of the first. The analogues
cleared it by 482 to 2,457 records. A first pass under about 590 records
with c4's second pass would miss it, and so would any run whose second
pass is read after the bracket's end. A missed threshold with the
refusal ending well before D1's chain (1,500 s after its last
acknowledgement) is **Inconclusive** (`judge._c1a`), so S could not pass.

The refusal also re-formed after its end in one analogue: r110-c4 CAP1's
stage 5 went from 3 to 2 and back to 3 for 60 s, with no excluded group
in the 15 s samples (a short exclusion between two reads, or another
cause: not determined). §4.7 records such a refusal; it never joins it to
the first.

## 3. D1's size (D14): decided, D14a

The maintainer chose **D14a** on 2026-12-19. It binds the new campaign's
plan only; no campaign so far changes.


The pass size is set by the delete rate (the bucket's 20/s is a ceiling,
`budget.CEILINGS`), not by D1. The share one pass covers is set by D1.

- **D14a (recommended): D1 = 3/40 of R_b** (7,940 at R_b 105,876). 10 %
  is 2,382 records. In every analogue the second pass alone covers it
  (4,178 or more, 1.75 times); the first pass alone (1,068 to 2,352) does
  not. So C1a would miss only if the second pass is read after the
  bracket's end, not also when the first pass is small. This
  **reduces the alignment risk; it does not remove it.** Costs:
  - row 13 (`(t_end - t_e) + 75 s <= 1,200 s`) and C1b test half the
    reclaim workload of D14b;
  - P1's drain rate rests on about 5 or 6 passes instead of about 11, so
    the 75 s pass granularity weighs about twice as much;
  - `S_FRACTIONS` is one module constant read by gate row 4 and the
    `test_c3`/`test_c4` fixtures: the new campaign needs its own table,
    keyed by campaign;
  - stage 5's baseline deletes grow by the same 7,941 keys (C2's cohort
    and the attempt model are unchanged: D1 cancels there, §7).
- **D14b: keep 0.15 R_b.** No value changes; C1a needs the second pass
  read inside the bracket *and* a first pass of at least about 590
  records (margins 1.1 to 1.5 in the analogues).
- Not proposed: a delete rate above 20/s (a load ceiling change and a
  different load), a lower C1a threshold (condition 2 keeps 10 %), a
  shorter sampling interval (every coverage rule changes), or any write
  that refills the freed room (it would join two refusals).
- **For L** ([r110-l-design.md](r110-l-design.md): D1 = 150,000 at
  100/s) one pass of about 75 s is about 5 % of D1, so by this mechanism
  C1a cannot reach 10 % inside such a refusal. D13 needs its own answer
  for L; neither option here gives it.

## 4. P1 for the refusal-first order (P1R)

P1R replaces P1 for a refusal-first CAP; P2 and P3 keep their rules. It
needs the cohort accounting revision and its preconditions: one gateway,
every process on one host (`accounting.DELTA_MS`).

1. **Cohort.** Stage 4's DELETE operations (kind `op`) not shown refused,
   `n` (an unknown outcome counts as a delete), as in R1.
2. **Refusal before D1.** The recorded refusal start is the onset of the
   refusal in force at D1's first intent: gateway0's first rejecting read
   after its last read that did not reject, ending strictly before that
   intent (then no D1 record can be counted in it). A shorter refusal
   earlier in the fill that ended is counted (`fill_refusals_ended`), never
   taken as the start. Otherwise P1R is not evaluable.
3. **The bound covers the fill.** `accounting.Bound` as it is. Its retiring
   events (E) read every ledger whole, the fill included; E and the
   gateway's shard-bearing failures (F) count from its GC snapshot's start
   less `DELTA_MS` (`b0`), whose base precedes D1's first possible
   retirement. Whatever was retired or pending before `b0` is in the
   snapshot's counts. Nothing restarts at D1's end, unlike `judge._c1a`'s
   `sub_from`. The fill's aborted writes (a node's capacity refusal after
   shards were stored, the commit queue's refusals, metadata conflicts,
   settle timeouts) are such terms. The offline model
   (`test_refusal_first_fill_can_fake_ten_percent_progress`) shows why: 25
   aborted PUTs before the first rejected probe raise the raw counter by
   60 records while the bound stays at zero.
4. **The refusal bracket.** `cap.refusal_first_window`: from the end of
   the first rejecting scrape to the start of the last rejecting scrape
   of the same continuous refusal (gaps up to two intervals; a later
   refusal never extends it), at least 600 s long.
5. **The progress witness (row 13a; S's C1a uses the same witness).** The
   earliest controller read wholly inside the bracket whose bound reaches
   10 % of `3n`. Checks:
   - the whole bracket clean (`cap.rehearsal_window_clean`: per-metric
     coverage, restarts, leadership, one adopted fence; reclaim errors
     and refusals unchanged from the last read before the bracket to the
     first read that started after it);
   - GC collection shown between reads wholly inside the bracket;
   - R5's window checks from the base to the witness read.

   Outcomes: a witness with clean checks passes; failed checks leave it
   not evaluable; no witness with clean checks and the bound known at a
   read ending within one interval of the bracket's end is a finding (row
   13a fails); a known bound only at earlier reads is not evaluable. For S's C1a, the
   same finding is **Failed** only if the refusal lasted past D1's chain
   (`t_d + 1,500 s`, a real stall) and otherwise **Inconclusive**, as
   `judge._c1a` decides today.
6. **The drain witness (rows 13 and 14).** The first controller read where
   the bound reaches `3n`, with R5's window checks from the base (as
   `cap.phase_accounted`). Rows 13 (`(t_end - t_e) + 75 s <= 1,200 s`) and
   14 (`(t_end - last ack) + 75 s <= 3,000 s`) are computed from it as
   before. It may fall after the recovery. Joining it to the driver's
   quiet point (zero backlog and nothing pending from reads that started
   at or after D1's last acknowledgement + 1,500 s) is S's C1b, not the
   CAP's.
7. **No refusal-free rule.** R5a's `REFUSAL_FREE` does not apply to P1R:
   the refusal is the design. A refusal after the first one ends is
   recorded (`later_refusal`, None when the state was not sampled to the
   stage's end; the admission course) and never joined to
   the bracket; it adds no record to reclaim (the gateway refuses before
   any shard exists), so it does not void the drain witness.
8. Unknowns are never 0 and never a pass (R9).

## 5. The gate for a refusal-first CAP

Rows 11, 14 and the churn are kept; row 13 is kept on P1R's drain
witness. New row **13a**: P1R's progress witness (§4.5) and a bracket of
at least 600 s; not evaluable when P1R or the witness's checks are not;
FAIL when there is no witness; the bound at the witness (or at the
bracket's last read) over the threshold is reported as its margin, with
the passes inside the bracket. S is not approved on a CAP whose row 13a
does not pass.

## 6. D1 before its last acknowledgement

A D1 record is reclaimable no earlier than its delete's commit + 600 s
grace + 540 s (retention less skew): 1,140 s, 1,139 s with the 1 s clock
margin. The delete retires its generation at its commit time
(`keys::retired(now_ms, ..)`, `crates/metadata/src/ops/object.rs`) and GC
collects it after the grace (`collectable_entries`). D1 at 20/s takes
about 794 s (D14b) or 397 s (D14a), so at the planned rate no D1 record
is reclaimed before the last acknowledgement; retries or a slow gateway
could stretch D1 past 1,139 s.

Neither witness of §4 depends on it: both count from `b0` and treat early
reclaims as D1's. **This departs from the rehearsal**:
`rehearse_refusal_first` stops when D1 spans 1,139 s, because its
last-ACK baseline would credit too early. The live driver records
`early_reclaim_possible` and goes on.

If the refusal ends during D1 (an early recovery), the driver sends no
hold, records the recovery's sample as the refusal's end, and still waits
for D1's quiet point (C1b). The hold's skipped-tick count stays unknown,
so C1a is never Passed (`judge.ticks_sent`). At the planned rate the
bracket is then under 600 s or ends before any D1 record is eligible; a
D1 slower than 1,139 s can leave a witness, but C1a is still not Passed.

Neither a recovery nor a gap in the admission samples stops the stage: a
gap of more than two intervals ends the hold (`refusal_ended_by`
"admission gap": a write could land unseen) and leaves the bracket
invalid, and the driver still waits for D1's quiet point, which C1b and
stage 5's clean baseline need.

## 7. Live keys and attempts

From r110-c5 CAP1 (R_b 105,876): the old order's fill added 54,098 keys
(142 retries) before the refusal, with D1's 15,881 already reclaimed.
Without that room the fill needs about 54,098 - 15,881 = 38,217 keys
(**E**, about 3,820 s at 10/s):

| | old order (measured) | refusal-first, D14b | refusal-first, D14a |
|---|---|---|---|
| fill keys | 54,098 | about 38,200 | about 38,200 |
| live at the refusal | about 101,700 | about 101,700 | about 101,700 |
| fill cap (`stage4_max_new`) | 63,525 | 63,525 | 63,525 |
| live cap (`max_live` = 2 × L0) | 127,050 | 127,050 | 127,050 |
| D1 | 15,881 | 15,881 | 7,940 |
| hold attempts (to recovery) | 25 | about 600 | about 1,000 |

The live set peaks at the refusal (D1 runs after it), about 25,000 keys
under its cap; the fill's cap is about 25,000 above its need. The fill's
live slots are `max_live - l0 - 1 - live_headroom`, as in the rehearsal.
The hold sends one attempt a second until the driver sees the recovery:
1,140 s + 0 to 60 s (the pass's phase) + 90 to 120 s (the analogues'
time from the first pass to the bracket's end) after D1's first delete,
less D1's duration.
Hold PUTs acknowledged between the gateway's recovery and the driver's
next poll (up to about two intervals) are new keys: no retiring event.
Stage 4's run time is about 3,820 + 30 + D1 + up to 3,000 s, under its
12,000 s maximum.

The gate's attempt model (`gate.py`, `att_m`) gives 446,170 of the run's
500,000 at R_b 105,876; it counts the fill at `stage4_max_new` and D1
cancels in it (D1's deletes, stage 5's baseline deletes and the
verification), so neither the order nor D14 changes it. The hold's
attempts fit its 3,600 allowance.

## 8. What changes, and in what order

1. This design reviewed (done twice) and D14 decided (D14a, 2026-12-19).
2. Tools for the CAP of the new order (offline only; no campaign takes
   them; `campaign.validate` refuses `stage4_order` for every campaign so
   far):
   - `driver.Run.s4_refusal_first`, dispatched when the configuration
     names `stage4_order: refusal-first`: condition 1 and 2's rules from
     `rehearse_refusal_first`, D1's first request and last
     acknowledgement from the ledger, `early_reclaim_possible` and D1's
     acknowledged count recorded, the refusal's onset after any earlier
     refusal of the fill, a gap ending the hold but not the stage, the
     hold's skipped ticks read as the live `s4` reads them
     (`tests/test_cap.py` `LiveRefusalFirst`);
   - P1R (`cap.phase_refusal_first`, `refusal_first_progress`) and row 13a
     in `cap.gate` for a timeline marked `order: refusal-first`
     (`tests/test_cap_accounting.py` `RefusalFirstP1`: a clean positive
     control, the refusal after D1's first request, a short refusal early
     in the fill, early recovery during the deletes, recovery before 10 %,
     an unknown or stale bound at the bracket's end, a missed admission
     sample, a later refusal and an unsampled one, flat GC, an error first
     read after the bracket, aborted fill writes, no accounting revision).
   Not yet covered: an end-to-end run of the live driver's timeline
   through `cap.analyse` (the simulated cluster lacks the GC snapshot
   families).
3. Tools for S's judgement of the new order (offline only, as above):
   - `judge.c1a_refusal_first` and `c1b_refusal_first`, used by
     `judge.judge` for a timeline marked `order: refusal-first` (every
     other timeline keeps `c1a` and `c1b`): C1a is P1R's progress witness
     (§4.5), Failed on a reclaim refusal or error rising inside the
     bracket, or on no witness after a refusal lasting past D1's chain;
     C1b is the quiet point's window and samples as before, joined to
     P1R's drain witness read by two intervals after it. Both need the
     cohort accounting revision, so S of the new campaign needs it too
     (`tests/test_cap_accounting.py` `RefusalFirstJudge`);
   - `driver.hold_ledger_complete`: the live hold's ledger, tick by tick
     (one never-retried PUT per slot of the load's schedule anchored at the
     first tick, fresh operations, an ACK or a refusal for each, the counts
     equal to the result's); an incomplete ledger leaves the hold's
     skipped-tick count unknown, so C1a is never Passed.
4. A plan for the new campaign (M, CAP on the new order, S), its values
   and its approval. Only then a run.
