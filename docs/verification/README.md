# Verification evidence

These reports describe specific code, environments, workloads, and failure
conditions. A completed development phase does not mean every acceptance
criterion passed. Use the [known limitations](../guide/known-limitations.md)
and [current roadmap](../roadmap/README.md) for a current summary; follow the
reports for reproduction details and the boundaries of each conclusion.

## Recent scalability work

| Report | Scope and qualification |
| --- | --- |
| [Phase 4.1: access records (ADR-0034)](phase-4.1-adr34.md) | Bounded recording and batching; the commits/GET target passed, but GET throughput remained 7–14% below recording disabled in the final campaign. Includes unresolved failure classifications and deferred work |
| [Phase 4.1: background passes (ADR-0033)](phase-4.1-adr33.md) | Batched reconciliation and reclaim, cycle measurements, and capacity-pressure work whose convergence criteria remain incomplete |
| [Phase 4.1: R-110 capacity retest plan](phase-4.1-r110-retest-plan.md) | Criteria, budgets, load limits, stop rules and judgement for a small-allotment capacity-pressure retest |
| [R-110: next campaign plan](r110-next-plan.md) | A counted pre-measurement and a small-object, record-bound step (about 10⁵ objects, sized by the busiest node); r110-c3 and r110-c4 ran under it and closed, R-110 unresolved (§15); r110-c5 to r110-c7 ran under plans built on it, and r110-c7's S1 Passed the record-bound step, R-110 open (§15); the 10⁶-object step outlined only |
| [R-110: fifth campaign plan](r110-c5-plan.md) | r110-c5: M, CAP under the cohort accounting, S1; closed after M1 and CAP1, both Complete, with CAP2 and S1 not run: S's stage-4 order cannot judge C1a or C1b at 1 KiB objects (r110-next-plan.md §15 "2026-12-13, r110-c5: M1 and CAP1 Complete; S's stage 4 cannot judge C1 at 1 KiB; r110-c5 closed (R-110 unresolved)") |
| [R-110: sixth campaign plan](r110-c6-plan.md) | r110-c6: refusal-first stage 4, D1 = 3/40 R_b; M1 Complete, CAP1 Incomplete, CAP2 Complete, S1 Failed on C3b during a stall of the shared VM storage (r110-next-plan.md §15 "r110-c6 closed") |
| [R-110: seventh campaign plan](r110-c7-plan.md) | r110-c7: r110-c6's rules with per-host disk sampling (evidence only); M1 and CAP1 Complete, the gate MET, S1 Passed C1a to C5 on the v0.4.0 archive: the record-bound step verified, R-110 open until L (r110-next-plan.md §15 "r110-c7: what S1's pass verifies") |
| [R-110: stage 4](r110-stage4.md) | Offline CAP timing diagnostic and proposed S trial order; R-110 remains open |
| [R-110: L design](r110-l-design.md) | The 10⁶-object step: placement options with their capacity, load, time, tooling and risks; for approval, not run |
| [R-110: L plan](r110-l-plan.md) | The 10⁶-object step on S's placement (O1), refusal-first with stage 4's D1 = 3/80 R_b, at most four runs (LM1, LM2, LCAP1, L1), the v0.4.0 archive; approved 2026-12-25, not run |
| [Representative-workload performance plan](performance-plan.md) | Workloads covering each size class and operation, baselines from earlier reports, A/B reporting rules; for approval, not run; separate from R-110 |
| [0.2.0: R-110 campaign plan](0.2.0-r110-plan.md) | At most three new main runs of plan version 3 on the 0.2.0 binary, with the amendments for its scrub classes, strict write ownership and commit queue; the three runs were made |
| [0.2.0: R-110 campaign results](0.2.0-r110-results.md) | Run 3 on the 0.2.0 release binary Passed every criterion (small-allotment step only; R-110 stays open); run 1 Inconclusive and run 2 not judged, both on a superseded candidate, for causes outside the product |
| [Phase 4.1: R-110 capacity retest results](phase-4.1-r110-retest-results.md) | Plan version 1 run twice (2026-11-21: one run interrupted by the operator at stage 3 for a tooling finding, one ended in stage 4), both Inconclusive; in the second, GC and reclaim worked under refusal and their returned space ended it before D1 matured, so C1 could not be judged |
| [Phase 4.1: access records where tiering acts (ADR-0035)](phase-4.1-adr35.md) | Option A measured (quiet controller background passes only) and integration-verified with two controllers and two gateways; R-109 stays Medium; residual resets tracked as R-118 |
| [Phase 4.1: concurrent overwrites (R-112)](phase-4.1-r112.md) | S3 contention and commit-outcome investigation, fixes, and remaining hot-key availability limits |
| [Phase 4.1: restore-test failures (R-113)](phase-4.1-r113.md) | Test-race classification, gateway restart ordering, and the separate residual product behavior |
| [Phase 4.0 scalability](phase-4.0-scalability.md) | Baseline object-count, process, metadata, and background-work measurements; later reports above supersede individual findings |
| [Phase 4 readiness](phase-4-readiness.md) | The earlier assessment and entry conditions for scalability work |

## Recovery, integrity, and capacity

| Report | Subject |
| --- | --- |
| [Phase 3.14](phase-3.14-operational-hardening.md) | Operational hardening, differential repair verification, and capacity reservations |
| [Phase 3.13](phase-3.13-repair-liveness.md) | Repair liveness, retargeting, and deferred reclamation at scale |
| [Phase 3.12](phase-3.12-restore-architecture.md) | Restore architecture and the conditions on deferred reclamation |
| [Phase 3.11](phase-3.11-restore-safety.md) | Restore guards, managed recovery, and remaining limits at that point |
| [Phase 3.10](phase-3.10-recovery.md) | Rejoin fencing, downgrade protection, and recovery |
| [Phase 3.9](phase-3.9-data-safety.md) | Delete fencing and data-safety checks |
| [Phase 3.8](phase-3.8-hardening.md) | Capacity and operational hardening |
| [Phase 3.7](phase-3.7-admission.md) | Admission refinement and shared file-system handling |
| [Phase 3.6](phase-3.6-capacity.md) | Capacity admission and garbage-collection backpressure |

## Cross-cutting experiments

- [Network faults](network-faults.md): namespace-based network impairment
  and its distinction from cross-host physical-network validation.
- [Performance regression](performance-regression.md): measurements and
  interpretation of performance changes.
- [Benchmark harnesses and reports](../../benchmarks/README.md): how the
  preserved measurement data is produced.

Keep raw evidence, failure descriptions, and unfulfilled criteria when
summarizing reports. New measurements belong in a clearly dated follow-up;
they do not retroactively make an earlier incomplete run pass.
