# Roadmap and phase records

The [product roadmap](../../ROADMAP.md) covers native tiering for ordinary
S3 clients and planned placement for AI/ML training.

The active plan is [Phase 4](phase-4.md). arca-lake is experimental;
see the [0.3.0 release notes](../release/0.3.0-release-notes.md).
0.2.1 was a maintenance release of the 0.2 line (2026-11-30 (JST; 2026-11-29 23:15 UTC), [0.2.1 release](https://github.com/akam1o/arca-lake/releases/tag/v0.2.1));
0.2.0 is the second experimental release (2026-11-29, [0.2.0 release](https://github.com/akam1o/arca-lake/releases/tag/v0.2.0));
0.1.0, the first, was published on 2026-11-23 ([0.1.0 release](https://github.com/akam1o/arca-lake/releases/tag/v0.1.0)).
A delivered implementation or completed development phase does
not establish production readiness; each verification report states the
conditions it exercised and the criteria it did not meet.

## Current work

| Area | Current status | Evidence and next work |
| --- | --- | --- |
| Scalability baseline | Phase 4.0 delivered with limitations | [Report](../verification/phase-4.0-scalability.md); larger S3 object counts and dedicated-host scaling remain in Phase 4.2 |
| Concurrent overwrites and commit answers | R-112 investigated through S3; R-114 answer defects fixed; hot-key availability remains | [Report](../verification/phase-4.1-r112.md); the per-key commit queue followed in 0.2.0 ([ADR-0041](../adr/0041-hot-key-commit-queue.md)) |
| Restore-test failures | R-113 classified and tests corrected | [Report](../verification/phase-4.1-r113.md); separate residual product behavior is R-116 in the [risk register](../architecture/risks.md) |
| Reconciliation and reclaim | ADR-0033 implemented and measured; capacity-pressure criterion incomplete | [Report](../verification/phase-4.1-adr33.md); the later [integrity check](../verification/phase-4.1-adr34.md) recovered and verified the test cluster, but did not complete the capacity retest; the [retest plan](../verification/phase-4.1-r110-retest-plan.md) (version 1) was run twice on 2026-11-21, both runs Inconclusive ([results](../verification/phase-4.1-r110-retest-results.md)); plans version 2 and 3 were run on 2026-11-22 ([results](../verification/phase-4.1-r110-retest-results-2.md)): run 1 (v2) Failed on C5 only; run 2 (v3) Passed every criterion with an earlier 0.1.0 candidate (`73cbf390…`); run 3 (v3) with the 0.1.0 release binary was Inconclusive (test hosts unreachable in stage 6). Since then: the [0.2.0 campaign](../verification/0.2.0-r110-results.md)'s run 3 Passed (small-allotment step only); the campaigns r110-c3 and r110-c4 closed with R-110 unresolved; [r110-c5](../verification/r110-c5-plan.md) closed after its M1 and CAP1, both Complete, with S not run because S's stage-4 order cannot judge C1 at small objects ([next-plan](../verification/r110-next-plan.md) §15 "2026-12-13, r110-c5: M1 and CAP1 Complete; S's stage 4 cannot judge C1 at 1 KiB; r110-c5 closed (R-110 unresolved)"); [r110-c6](../verification/r110-c6-plan.md) closed with S1 Failed on C3b during a stall of the shared VM storage; [r110-c7](../verification/r110-c7-plan.md)'s S1 **Passed** C1a to C5 on the v0.4.0 archive (2026-12-22), which verifies the record-bound small-object step (about 10⁵ objects), not R-110 ([next-plan](../verification/r110-next-plan.md) §15 "r110-c7: what S1's pass verifies"); the 10⁶-object step is [designed, not run](../verification/r110-l-design.md). R-110 stays open |
| Access-record batching | ADR-0034 decisions 1–5, 7 and 8 implemented; commit-cost target met, GET-throughput target missed where tiering records reads | [Report](../verification/phase-4.1-adr34.md); decision 6 implemented as ADR-0035 option A ([report](../verification/phase-4.1-adr35.md): with tiering confirmed disabled, GET throughput within the spread of `off` in a quiet measurement; integration verified with two controllers and two gateways); two gateways contending on one hot generation and a FoundationDB stall under load remain unverified on the cluster |
| Remaining Phase 4.1 work | In progress | [Plan](phase-4.md): transactions and conflicts per request, map-version reads, gateway placement measurements, small-object capacity analysis and benchmark follow-ups |
| Scale-out and capacity efficiency | Phase 4.2 not started | [Plan](phase-4.md#phase-42--scale-out-and-capacity-efficiency): dedicated hosts, larger object counts, packing design, long-duration and physical power-loss validation |

The [known limitations](../guide/known-limitations.md) and
[risk register](../architecture/risks.md) describe current operating
boundaries. [Public repository readiness](../release/public-readiness.md)
tracks publication work separately from these implementation phases.

## Proposed work: evaluating native tiering

The [implementation plan](tiering-implementation.md) lists the first
code changes, dependencies and acceptance tests for both tracks.

Start with [ordinary S3 workloads](../architecture/object-lifecycle.md#choosing-tiers-for-ordinary-s3-applications):
bursty downloads, aging build artifacts and a one-pass restore. Compare
cache reuse and durable migration against a single tier. Measure both
the benefit to readers and the cost to other clients before tuning policy.

## Proposed work: dataset-aware tiering

The [engineering milestones](dataset-aware-tiering.md) start with a
training benchmark and a design for staging one dataset. Three questions
connect this proposal to Phase 4:

| Phase 4 work | Question for dataset staging |
| --- | --- |
| Metadata and read-access recording | How much of each batch wait comes from looking up objects and recording reads, even on a warm cache? |
| Capacity recovery and background processing | How much staging traffic can run alongside writes, repair and reclamation without starving them? |
| Scale-out and capacity efficiency | When more training workers read concurrently, which limits throughput first: gateways, metadata, storage or the network? |

## Historical phase records

These pages retain their original paths for existing references. Their
status tables and unverified items describe the named phase; use later
reports and current guides before applying them to today's code.

| Phase | Scope |
| --- | --- |
| [0](phase-0.md) | Initial architecture and proof-of-concept experiments |
| [1](phase-1.md) | Distributed object-storage integration |
| [1.2](phase-1-2.md) | Controller operations and failover |
| [2](phase-2.md) | Native multi-tier storage |
| [2.1](phase-2-1.md) | Cache protection and Linux validation |
| [2.2](phase-2-2.md) | Performance and resilience optimization |
| [2.3](phase-2-3.md) | Performance stabilization and scalability |
| [3](phase-3.md) | Reliability, recovery, capacity and operational hardening |

The complete earlier implementation log is in the
[development archive](../archive/README.md). ADRs retain the design
rationale; verification reports retain the evidence and its limits.
