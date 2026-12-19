# R-110: making stage 4 observable

**Open, proposed order under offline rehearsal.** No new campaign or host run. The
live driver, CAP gate, C1 judgements and closed campaigns retain
their original rules. This is the S prerequisite in
[L design §5.5, D13](r110-l-design.md), not a plan to start L.

## Reproduce the timing problem offline

From `benchmarks/linux`, run `python3 -m r110.cap report <evidence-directory>`
on a saved CAP run. The `c1_timing` diagnostic compares the recorded
refusal and quiet point with the configured judgement windows. It lists
missing timestamps separately. Neither an empty issue list nor passing
gate rows 13/14 proves that S can pass: timing cannot attribute reclaimed
records to D1, check counter coverage or prove that hold probes ran.

The regression fixture uses [c5 CAP1's timeline](r110-next-plan.md) (§15):
relative to the final D1 delete, the drain completed at 964 s, refusal
lasted from 5,455 to 5,480 s and quiet was recorded at 5,482 s. The
refusal was shorter than 600 s and saw none of D1's drain. The driver
did not check quiet by 3,000 s. That last observation is not evidence
that the product took 5,482 s to reclaim the data.

## Rehearse the candidate order

From `benchmarks/linux`, run the focused offline checks:

```sh
python3 -B -m unittest \
  r110.tests.test_cap.RefusalWindow \
  r110.tests.test_cap.RefusalFirst \
  r110.tests.test_accounting.Oracle.test_refusal_progress_needs_covered_gc_clean_edges_and_open_fences \
  r110.tests.test_accounting.Oracle.test_refusal_progress_and_full_drain_have_separate_witnesses
```

`Run.rehearse_refusal_first` uses the real stage wrapper, protection checks,
load interface and a rehearsal-specific quiet check with a fake clock and one simulated
gateway. It is not reachable from campaign dispatch. The simulation
models a fill lasting 5,455 s, not an estimate of a reordered run's cost.
It reserves a baseline probe slot and the load's live headroom before
the fill. Before D1 it checks the simulated fill's sequential PUT keys,
attempts and outcomes against the capped key budget and reported counts.
The refusal flag alone is insufficient: two refused completions must
span at least 30 seconds strictly after the last ACK, if any. A tied
timestamp does not prove order. This checks the endpoints of the load's
refusal interval; continuous admission coverage still needs the scrapes.

It checks D1 against the acknowledged key set and anchors the
deadline to the ledger's last ACK, not when the driver retrieves it.
In this single-attempt simulation each planned D1 key needs one distinct
DELETE intent and exactly one matching ACK. Concurrent operations may
finish out of order. Every ACK must follow its own intent in the ledger
and have a timestamp between that intent and the driver's poll. A
duplicate intent cannot borrow another operation's ACK to start a hold.

The rehearsal requires a rejecting sample strictly before the first D1
intent. For the last-ACK baseline, it stops if the delete span reaches
the earliest plausible count: 600 s GC grace + 600 s retention − 60 s
skew − 1 s clock margin = 1,139 s with these settings. This matches the
[cohort accounting](r110-cohort-accounting.md) time allowance. It is a
guard against premature credit, not a shorter quiet-point deadline.

The tests exercise C1a and C1b on synthetic, uncontaminated counters.
An observed recovery during D1 prevents starting a hold on a later
refusal. The driver can still observe quiet for C1b. A gap beyond the
sampling tolerance stops the rehearsal. Before returning success the
fake-clock driver also checks the conservative refusal bracket. With
recovery detected at 615 s, a last rejecting read ending at 600 s
qualifies if instantaneous but falls short if it took 1 ms. Both cases
can have a complete hold and timely quiet. A completed stage alone says
nothing about whether 10% of D1 was reclaimed under refusal.

The fake-clock hold starts a tick at dispatch and then once per second
strictly before the driver's stop signal. Its result must account for
every scheduled attempt with an ACK or refusal. A missing result, a short
schedule, a live-limit skip or an unknown or unsent PUT prevents credit
even if quiet was observed later. The driver snapshots the ledger after
D1 and checks that the hold only appends new operations, one per slot,
with no reuse of fill or D1 operation IDs. The final response can arrive
after the stop signal but must be observed by result collection. This
checks dispatch spacing, not continuous admission refusal. The exact
dispatch clock is a simulation assumption.

For quiet, the rehearsal now requires a zero GC backlog and zero pending
records on every node from reads that **started** at or after the chain
floor (1,500 s from the final D1 ACK). Each read must end by the poll
and within one sampling interval of it, matching C1b's freshness limit.
A read straddling the floor cannot establish quiet just because the poll
occurred later. The driver waits for fresh evidence within the original
3,000 s deadline.

## Proposed refusal-first attribution (offline only)

Use the [cohort lower bound](r110-cohort-accounting.md) with all smoke
ledgers and the entire main ledger, including the fill. Do not start
subtracting failed writes at D1 completion. In `test_accounting.Oracle`
(`test_refusal_first_fill_can_fake_ten_percent_progress`), 25 aborted
three-record PUTs precede the first rejected probe. The raw counter rises
by at least 60 records (10% of 200 deletes × 3) while **zero** D1 records
have been counted. The bound stays at zero there, later reaches 60 during
the probe series, and ultimately reaches 600. The model checks attribution,
not the continuity of admission state between probes.

For a future single-gateway revision require the first rejecting sample
before the first D1 intent. Then no D1 record can already be in that
sample. For C1a take a covered controller read wholly inside that same
continuous refusal, before recovery, and compare its D1 bound with the
10% threshold. Do not subtract two lower bounds or use a read straddling
recovery. For P1 separately find the first proven full drain (3n), even
if later than recovery, retaining the chain floor, window and fence checks.
Missing attribution is inconclusive, not evidence of a stall. Neither
calculation depends on a last-ACK baseline: early D1 deletes can progress
while later ones are outstanding.

The test-only `refusal_first_witnesses` in `test_accounting.py` isolates
these two thresholds. With 200 synthetic deletes spread over 200 seconds,
the first qualifying progress sample can precede the full drain. Ending
the supplied interval one millisecond before that sample ends removes
the progress evidence but leaves the later drain unchanged. Conversely,
ending observation before full drain can leave only the progress
evidence. Missing smoke accounting supplies neither.

`cap.refusal_first_window` brackets the synthetic single-gateway interval
from the **end** of the first rejecting scrape through the **start** of
the last rejecting scrape. A gateway may read its state anywhere inside
a scrape. Neither the remainder of the last scrape nor the time until
the first recovery sample earns credit. A gap over two sampling intervals
invalidates coverage; a later refusal cannot extend the first one. The
screen distinguishes a missing metric from a reported recovery with no
scrape start. Omitting the latter could join two refusals across an
otherwise permissible 30 s gap. Ambiguous timestamps, coincident ends
and overlapping reads through the first recovery invalidate the bracket.
The 600 s minimum applies to the bracket itself. This bounds what the samples
show, not unobserved transitions between them. The offline helper does
not issue a verdict or certify GC, hold ticks or fences.

The test-only `guarded_progress` exercise combines this bracket with
the cohort bound and the existing CAP window checks. It requires coverage
of each required controller and node metric, including fence state.
GC growth must be visible between scrapes wholly inside the bracket.
For reclaim errors and refusals, unchanged counters must instead span
the bracket from **outside**: a rise on the first read after the end
cannot be ruled out as occurring during refusal. The exercise withholds
credit for that ambiguity, flat GC, a closed fence or missing coverage
even when the D1 lower bound is sufficient.

For the two reclaim counters the rehearsal inspects the original records
including partial scrapes. A rise with a missing start followed by a reset
could otherwise disappear when selecting complete reads within the gap
budget. Between the outside witnesses it rejects missing or reversed read
bounds, overlapping reads, duplicate end times and values other than
nonnegative integral counters below 2^64. This check applies only to
the candidate order; historical campaign judgments use their original rules.

The same model now includes 1,300 admission-refused hold PUTs, one per
second after D1. The shared `rehearsal_hold_complete` check compares the driver's aggregate against
the synthetic hold ledger: each scheduled key needs a distinct operation,
one intent in its slot and a matching outcome before the next dispatch.
Repeated keys, early dispatch, retries, mismatched outcomes and an omitted
last tick can invalidate this evidence despite unchanged aggregate counts.
The model knows the dispatch clock and exact ledger slice. A live
implementation still needs to establish both, including how to handle
delayed attempts. This exercise is not a campaign verdict.

`corroborated_drain` joins the same model's full cohort count to a quiet
poll. In this fixture the final D1 ACK is 199.050 s after the first
intent. The lower bound reaches all 600 records at 1,385.951 s, but
the hold ending at 1,500 s is still too early for quiet: the floor is
1,699.050 s. The test checks a later poll against only the samples then
available. A busy node or nonzero GC backlog cannot be excused by a
subsequent zero. As in C1b, the controller count alone can lag the poll
by two sampling intervals (30 s); another millisecond fails the check.
GC backlog in this accounting model is a stub, so the test injects the
nonzero case explicitly.

The full-drain check independently brackets reclaim errors and refusals
from the final D1 ACK through the quiet poll. A counter increase after
admission recovers can invalidate drain evidence without invalidating
the earlier progress witness. The first read starting at or after quiet
must still show the same count; a later increase is outside this check.
The post-poll read closes the counter interval only. It cannot supply
missing zero-backlog or pending-record observations at the poll.

`cap.rehearsal_window_clean` now applies the same per-metric coverage,
restart, leadership and fence checks independently to each interval.
In the synthetic hold case, dropping two consecutive node fence readings
or observing loss of controller leadership after recovery invalidates the
drain evidence even with a quiet final poll. The earlier refusal-progress
witness remains valid. This check is outside historical CAP judgements.
The rehearsal also requires the controller and every node to report
the same positive fence generation. A node can report a constant but
different generation for the entire interval; per-process restart checks
alone would miss that disagreement. Zero indicates no adopted fence.

Validate node, controller and process reads before indexing by end time.
Previously a node fence or process CPU sample with no start could count
toward coverage. Within each target the rehearsal rejects missing or
reversed bounds, duplicate ends and overlaps. Different targets may be
sampled concurrently. Fence and count values must be unsigned integers;
CPU and pass durations can be fractional. A boolean is not a numeric
observation, even when it compares equal to the required state.
The admission check also distinguishes an absent metric in a partial
scrape from a malformed values container. The former consumes the gap
budget; the latter invalidates the witness. A boolean cannot mark recovery
and close an otherwise long enough refusal interval.

## Conditions for a live implementation

1. **Fill before D1.** In a new campaign only, fill until admission
   refuses writes. Record the first rejecting sample. Submit D1 deletes
   against the predetermined live keys, watching admission throughout
   the deletes as well as the hold. Never join disjoint refusal windows
   or silently restart the clock after a natural recovery.
2. **Preserve the deadlines.** Record the last acknowledged D1 delete.
   Observe the first confirmed quiet point from chain time (1,500 s)
   through the deadline (3,000 s) relative to that delete, independently
   of when the hold stops. Keep C1a's 600 s minimum and 10% attributable
   progress requirement. Preserve error checks, skipped-tick detection
   and the clean stage-5 baseline.
3. **Review attribution before changing the driver.** CAP P1 currently
   requires refusal-free drain. Define a new P1 for the refusal-first
   order, bounding unrelated reclaims from the preceding fill, including
   aborted writes. Verify whether D1 can start reclaiming before its last
   acknowledgement. Review the live-key and attempt budgets for a fill
   that no longer benefits from D1's freed space. A reordered list of
   driver steps alone would invalidate the evidence. Proposed in
   [r110-refusal-first-p1.md](r110-refusal-first-p1.md) (for review). In
   the stage-5 analogue of three CAPs the refusal ended about one reclaim
   pass and a dwell after the deletes' records became reclaimable, with
   the second pass read 15 s before the bracket's end in two of the three
   runs; it asks to decide D1's size.
4. **Extend the driver and judge rehearsal to the reviewed P1.** Include early
   recovery during deletes, a missed admission sample, an incomplete
   hold, a late quiet point, a timely drain with no overlap and a clean
   positive control. Keep historical replays reproducible. Only after
   review should a fresh CAP on the new order precede S. A passing S is
   required before reconsidering L.

The existing PR workflow runs the offline Python suite. Keep sustained
capacity tests separate: they require a continuous observation window,
isolated storage, host monitoring and retained evidence. A short CI job
or several disconnected jobs cannot stand in for a complete S or L run.
