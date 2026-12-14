# Native tiering implementation plan

**Implementation status.** [Phase 4](phase-4.md) remains active. This plan
breaks the [product roadmap](../../ROADMAP.md) into reviewable changes.
The IDs below are work items, not releases or issued RFC numbers.
[T1 counters](../architecture/object-lifecycle.md#measuring-get-amplification)
are implemented. T2 has a [verified GET replay harness](../../benchmarks/tier-replay.md)
and a [three-mode smoke comparison with checkpoint PUTs](../../benchmarks/reports/2026-12-14-tier-smoke.md).
[Ordered batch waits](../../benchmarks/tier-replay.md#ordered-reader-timing)
are measured on verified traces. A [batch size sweep](../../benchmarks/reports/2026-12-14-reader-pairs.md#batch-size-sensitivity)
verified 98,208 loopback GETs. Real training stalls, sustained
interference and heterogeneous media remain open.
T3 has an [operator guide](../guide/tiering.md). The first
[range experiment](../../benchmarks/reports/2026-12-14-range-ab.md)
reduced amplification but missed the concurrent PUT latency limit.
The [fixed-writer comparison](../../benchmarks/reports/2026-12-14-fixed-writer.md)
passed that limit but failed the standalone PUT control. With
[equal source setup](../../benchmarks/reports/2026-12-14-equal-setup.md)
the control still varied before any reads. Check repeatability before
reconsidering the 4 MiB default. T4 has an experimental
[read-only planner](../guide/tiering.md#estimate-cache-space-for-a-retained-dataset);
RFC review and live scale testing remain open. T5–T8 remain proposals.

### Evidence and next decisions (2026-12-15)

| Item | Evidence | Next decision |
| --- | --- | --- |
| T2 | The loopback reader measures time to first batch separately from later waits. At 64 reads per batch the short trace has just 15 waits. | Fix batch size and concurrency across modes. Use longer traces and a real compute consumer before drawing conclusions about training. |
| T3 | [Equal-source trials](../../benchmarks/reports/2026-12-14-equal-setup.md#pre-get-variation) reduced median paired amplification to 0.257 of baseline, but standalone PUT p99 was 1.457 times baseline before GETs. | Keep 4 MiB. Measure [same-layout repeatability](../../benchmarks/range-ab.md#repeatability-control) before a live crossover. The [counter rehearsal](../../benchmarks/range-ab.md#rehearse-the-counter-checks) reuses archived deltas and provides no new timings. |
| T4 | [Planner tests](../rfcs/RFC-016-versioned-dataset-planning.md#9-performance-considerations) cover 10,000 retained keys in memory. On private FoundationDB, [128 concurrent overwrites](../rfcs/RFC-016-versioned-dataset-planning.md#concurrent-current-key-updates) left all 1,024 requested versions and capacity estimates intact. | Measure sustained updates and remote lookup latency. Review operator audit requirements before expanding access. |
| R-110 | The [offline rehearsal](../verification/r110-stage4.md#rehearse-the-candidate-order) checks refusal duration, scheduled writes and quiet observations. | Review attribution for full drain separately from progress during refusal. The rehearsal does not qualify a live campaign. |

| Order | Deliverable | Depends on | First users |
| --- | --- | --- | --- |
| T1 | Byte accounting for GET and range reads | Existing cache counters | S3 operators |
| T2 | Repeatable tier comparison and training input trace | T1 | Operators and benchmark authors |
| T3 | Policy guidance and one measured improvement | T2 | Ordinary S3 clients |
| T4 | Reviewed staging contract and read-only dataset plan | RFC before implementation | Operators preparing a job |
| T5 | Version-bound cache fill and verification | T4 | Single-job prototype |
| T6 | Resumable staging with status and release | T2, T5, compatibility review | Single-job operators |
| T7 | Overlapping jobs and bounded reservations | T6 | Shared clusters |
| T8 | Windowed prefetch from reader hints | T7, measured reader trace | Datasets larger than cache |

T3 and T4–T5 can proceed independently. A controller-driven rollout
depends on evidence that foreground requests and reclamation still make
progress under pressure. Keep the [R-110 criteria](../verification/r110-l-design.md)
separate from performance comparisons.

## T1–T3: improve ordinary S3 access first

**T1 · First code PR.** Extend `CacheStats` and its snapshot in
[`backend.rs`](../../crates/gateway/src/cluster/backend.rs) and the read
path in [`read.rs`](../../crates/gateway/src/cluster/read.rs). Reuse the
existing hit, miss, fallback and rejection counters. Count logical chunk
bytes successfully assembled by source (cache or durable) and response
bytes handed to the stream after range clipping. Include cache-disabled
reads. Publish aggregate metrics without object keys or job IDs as labels.
Document cancellation and speculative reads; these are not wire or disk
byte counters.

Acceptance: with two full 4 MiB chunks, a 64 KiB range inside one and a
range crossing their boundary yield 4 and 8 MiB assembled respectively,
each with 64 KiB streamed. Cover cold, warm, corrupt-cache fallback and
cancelled reads. A failed cache attempt must not count as a successful
cache read. Include a metrics scrape test.

**T2 · Benchmark PRs.** First add deterministic request sequences and
content verification to [arcabench](../../benchmarks/arcabench/src/main.rs)
where existing workloads fall short. Then add a runner and report format
under `benchmarks/linux/`. Replay the same keys and request order on a
single durable tier, with read-through cache, and with durable migration.

| Trace | Decision it informs |
| --- | --- |
| A release download burst followed by a new release | Does the cache warm before demand shifts? |
| Recent builds, idle interval, then a rollback | Does demotion free useful space without repeated moves? |
| A one-pass restore alongside hot reads | Does scan traffic displace reusable data? |
| Repeated shard reads and shuffled ranges alongside checkpoint PUTs | Is the bottleneck storage, range amplification or metadata? |

Record topology, protection, cache budget, initial state and policy
timings. Separate cold and warm trials. Report p99 latency, T1 byte
counts, occupancy, migration bytes, admission refusals and impact on
unrelated GET/PUT traffic. Use `--batch-reads` to measure time to first
batch and subsequent waits for a zero-compute consumer. Compare against
a training reader with real decode and compute before inferring GPU stalls.

**T3 · Ship an operator guide first.** Use T2 to document when to enable
the cache, adjust `--cache-admit-after-misses`, or use durable migration.
If tuning is insufficient, select one bottleneck per PR. For example,
test admission changes in [`cache.rs`](../../crates/tiering/src/cache.rs)
for scan pollution, or movement policy in
[`tiering.rs`](../../crates/controller/src/tiering.rs) for repeated moves.
Set improvement and interference limits before the A/B run. Keep a change
only if it meets both and passes cache and tiering race tests. Publish a
negative result when the existing settings suffice.

## T4–T6: one job, one retained input set

**T4 · [RFC-016](../rfcs/RFC-016-versioned-dataset-planning.md), then a read-only planner.** Define manifest entries as bucket,
key and explicit retained version ID. Specify who authorizes each lookup,
what happens after access revocation or source deletion, and how readers
request those exact versions. Begin with operator-managed retention.
Reject unsupported mutable references rather than silently using the
current key. Do not claim an atomic cross-key snapshot.

The [admin dry run](../../crates/cli/src/dataset.rs) uses
[paged metadata lookups](../../crates/metadata/src/ops/dataset.rs).
It reports unique chunks, protected cache bytes needed, placements
already recorded and unresolved entries. An estimate neither reserves
capacity nor verifies availability. Before raising limits, measure memory
and transaction cost for large manifests and long version histories.

**T5 · Version-bound worker.** Extract the current-key resolution from
`all_chunks` in the gateway reader. Pass the resolved generation and
part identities through population and verification without resolving
the current key again. Reuse the cache admission and token checks.
Test an overwrite between lookup and fill, eviction during verification,
and an unreadable recorded copy. Compare returned bytes with a versioned
GET. Missing source data must never select a newer version.

**T6 · Controller and CLI, in separate PRs.** Review persistent job
records, upgrade/rollback and restore behavior before writing metadata.
Implement bounded, idempotent work batches and a resumable cursor under
the controller lease. Add submit, status, cancel and release operations
only after retry and cleanup tests pass. Report verified coverage and
its observation time; a lost copy invalidates readiness, not the source.
Respect pre-existing pins and avoid treating a shared boolean pin as job
ownership. Until T7, reject overlapping claims.

Acceptance: interrupt the controller mid-fill, retry submission, remove a
cache copy, exhaust the staging budget and cancel during a retry. Verify
bounded cleanup and correct versioned reads. Compare total time from
submission through training against T2, including staging time.

## T7–T8: share capacity, then stream beyond it

**T7 · Claims before scheduler integration.** Add expiring per-job claims
and transactional admission alongside [cache metadata](../../crates/metadata/src/ops/cache.rs).
Charge shared physical copies once. Test concurrent admission, expiry,
leader changes and release against the [cache model](../../crates/metadata/tests/cache_model.rs).
One job's cancellation must not unpin another's active data or a manual
pin. Integrate a scheduler only after the two-job scenario passes.

**T8 · Reader prototype before automatic policy.** Replay upcoming shard
IDs from one reader with a bounded lookahead window. Advance on consumed
inputs, discard stale hints after reshuffling and fall back to S3 when
hints stop. Compare against T2 at equal bandwidth and capacity. Use
[the workload milestones](dataset-aware-tiering.md) for the final
training evaluation, including unused prefetch bytes and job time.
