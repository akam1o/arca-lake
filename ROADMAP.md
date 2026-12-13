# arca-lake roadmap

arca-lake is a general-purpose S3-compatible distributed object store.
Our goal is to give frequently used data the speed of fast storage
without paying to keep the entire collection there.

## Native tiering for everyday S3 workloads

An application should be able to keep using the same bucket and keys as
access patterns change. Consider two different reasons to use fast storage:

- **A release attracts a burst of downloads.** Keep the durable copy on
  capacity-oriented disks and serve repeat reads from a fast cache. When
  demand moves to the next release, reuse the cache space.
- **Recent build artifacts are busy for weeks, then rarely read.** Move
  their durable data to a lower-cost tier as they cool. If an old branch
  becomes active again, promote the data without rewriting application URLs.

Both use ordinary S3 requests. The cluster operator configures the tiers;
applications need no scheduler or dataset manifest. The [object lifecycle
guide](docs/architecture/object-lifecycle.md) explains what works today
and when the cost of copying data may outweigh the benefit.

We want operators to be able to tell **which data benefits from fast
storage and at what cost**. Compare tail latency, durable-tier reads,
fast-tier occupancy and bytes moved against a single-tier baseline.
Check that background transfers leave room for foreground I/O and repair.

## Why dataset-aware tiering?

**AI/ML training is our first target for planned placement.** A training
job often knows tomorrow's inputs today. A read-through cache
learns what the job needs only after the first read. We want operators to
use that advance notice to put the right data on fast storage before
allocating GPUs, then free the space for the next job.

The [architecture](docs/architecture/overview.md) already separates
durable placement from disposable cache copies. Staging a dataset should
change how quickly a job can read its inputs, never which bytes it reads
or how well the source is protected. Ordinary S3 clients should continue
to work without a scheduler.

## Dataset-aware tiering milestones

| Milestone | What we want to demonstrate |
| --- | --- |
| 1. Measure training I/O | Identify where jobs wait for data, from the first batch through repeated epochs. |
| 2. Stage one dataset | Prepare a fixed set of object versions, inspect readiness and release the cache after training. |
| 3. Share fast storage | Let concurrent jobs reuse common inputs without one job evicting another's reserved data. |
| 4. Go beyond cache capacity | Prefetch upcoming shards and release consumed ones as training progresses. |

The test is whether jobs spend less time waiting for data **at the same
storage cost**. Count preparation time as well as training time, and
measure the impact on other S3 clients.

## Where we are

arca-lake is experimental. [Phase 4](docs/roadmap/phase-4.md) is measuring
and improving metadata performance, capacity recovery and scale-out.
The proposed next steps are a repeatable training benchmark and a design
for staging one dataset. The milestones above have no assigned releases
or dates.

- [Implementation order, dependencies and tests](docs/roadmap/tiering-implementation.md)
- [Dataset-aware tiering: use case and completion criteria](docs/roadmap/dataset-aware-tiering.md)
- [Engineering roadmap and phase records](docs/roadmap/README.md)
- [Verification reports](docs/verification/README.md) and [known limitations](docs/guide/known-limitations.md)
