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

From `benchmarks/linux`, run `python3 -m unittest r110.tests.test_cap.RefusalFirst`.
`Run.rehearse_refusal_first` uses the real stage wrapper, protection checks,
load interface and quiet predicate with a fake clock and one simulated
gateway. It is not reachable from campaign dispatch. The simulation
models a fill lasting 5,455 s, not an estimate of a reordered run's cost.
It reserves a baseline probe slot and the load's live headroom before
the fill. It checks D1 against the acknowledged key set and anchors the
deadline to the ledger's last ACK, not when the driver retrieves it.

The tests exercise C1a and C1b on synthetic, uncontaminated counters.
An observed recovery during D1 prevents starting a hold on a later
refusal. The driver can still observe quiet for C1b. A gap beyond the
sampling tolerance stops the rehearsal. A completed stage alone says
nothing about whether 10% of D1 was reclaimed under refusal.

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
   driver steps alone would invalidate the evidence.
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
