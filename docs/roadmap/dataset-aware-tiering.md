# Dataset-aware tiering: engineering milestones

**Proposed.** This plan develops the [product roadmap](../../ROADMAP.md)
into testable milestones. [Phase 4](phase-4.md) remains the active plan.
Its capacity and performance work informs the baseline below; the training
experiments and staging features are proposals, not Phase 4 exit criteria.

## The use case: dataset-aware tiering

Suppose a team stores 100 TB on HDDs. Tomorrow's training job will read
5 TB of that data, and the cluster has 10 TB of NVMe cache. The team knows
which objects it needs before the first GET. Today, read-through caching
can populate the cache as the job reads. We want the team to be able to:

1. **Select** a reproducible set of object versions for the job.
2. **Stage** those bytes on NVMe before allocating GPUs, with an estimate
   of the space needed and a way to see what is still missing.
3. **Train** through S3 against the selected versions, even if a key is
   overwritten or a cache node fails.
4. **Release** the job's claim on the cache when it finishes or expires,
   leaving shared data available to other jobs.

The sizes are illustrative. The harder case comes next: when the working
set exceeds the cache, keep the next batches ready as training progresses.

## What we can build on

The [object lifecycle](../architecture/object-lifecycle.md) separates an
immutable object generation from its physical chunk placements. Durable
tier migration changes where the authoritative data lives. A cache copy
can be discarded without reducing durability. These properties let us
change placement without changing S3 object identity.

Today the gateway supports read-through caching and has internal operations
to prefetch and pin a **current object**. Automatic durable tiering uses
generation-level access history and moves individual chunks. A job's
future reads, dataset membership and shared cache reservations are new
concepts. The first milestone for staging uses the cache; it does not
move the durable copy just because a job is scheduled.

## Milestones

### 1. Measure the cost of feeding a training job

Continue [Phase 4](README.md) work on capacity recovery,
metadata cost and scale-out. For R-110, revise the small-object test order
and pass the smaller run before considering the
[million-object test](../verification/r110-l-design.md).

Alongside the [general S3 performance plan](../verification/performance-plan.md),
define a repeatable training workload. Start with repeated sequential reads
of sharded datasets, then compare shuffled small objects and indexed range
reads. Measure cold and warm epochs with caching disabled and with
read-through caching. Include concurrent checkpoint writes.

**Exit:** Publish a reproducible baseline showing time to first batch,
samples/s, p99 batch wait, bytes fetched per byte requested, cache
occupancy and impact on unrelated S3 traffic. Use it to choose the first
read-path improvement and set acceptance thresholds before testing staging.
Report storage-only measurements separately from GPU training results.

### 2. Stage one dataset for one job

Start with a manifest listing explicit, retained S3 object versions and a
dataset that fits in the cache. Define how to resolve each entry once,
verify its availability and read that same version throughout the job.
An object list alone does not provide an atomic snapshot across keys.

Expose a small operator workflow: estimate space, stage, inspect progress,
cancel and release. Count only verified cache coverage toward readiness.
Bound background I/O and report partial completion or insufficient space.
Cache pinning must never be mistaken for retention of the source version.

**Exit:** Run the same job with staging and with read-through caching.
Verify identical input bytes across overwrites and cache loss, and report
missing source versions explicitly. Show the effect on first-epoch stalls,
including staging time and total elapsed time from submission to completion.

### 3. Share fast storage across jobs

Add expiring claims on cached data, admission limits and fair sharing of
capacity and bandwidth. Account for overlapping datasets once, while
tracking each job's claim independently. Make retries and recovery after
a controller restart safe. Integrate one scheduler once the operator
workflow is stable.

**Exit:** Run two jobs with overlapping inputs under cache pressure.
Cancel one, let another claim expire and restart the controller. Verify
that active claims survive, abandoned capacity becomes reusable, and
foreground S3 traffic stays within the agreed limits.

### 4. Stream datasets larger than the cache

Use a training reader's upcoming shard order to prefetch a bounded
window and release consumed data. Evaluate shuffled access, slow readers
and restarts. Fall back to ordinary reads when hints are absent or wrong.

**Exit:** On a dataset larger than the fast tier, compare windowed
prefetch with read-through caching at the same capacity and bandwidth.
Report GPU input stalls, end-to-end job time, unused prefetched bytes
and durable-tier traffic. Identify workloads where prefetch should stay off.

## How we decide what comes next

- **Optimize the measured bottleneck.** Range reads currently fetch whole
  overlapping chunks; small objects incur per-record capacity costs.
  Evaluate partial reads, packing and metadata optimizations against the
  relevant workloads before changing storage formats.
- **Preserve ordinary S3 access.** Keep scheduling hints optional and
  enforce the same authorization and version semantics. Consider
  compute-local caching or a specialized client only if measurements show
  where the shared gateway path falls short.
- **Validate reliability throughout.** Exercise repair, reclamation,
  restore and upgrades while staging competes with client I/O. Track
  long-duration and physical failure tests in [Phase 4.2](phase-4.md#phase-42--scale-out-and-capacity-efficiency).
  Training performance alone cannot establish production readiness.

## Next design decision

Write an RFC for the single-job workflow while establishing the baseline.
Resolve version retention, access checks, readiness after cache loss and
cleanup after cancellation before choosing a public API. Record measured
results in the [verification index](../verification/README.md) and
update the [engineering roadmap](README.md) as work is scheduled.
