# From an S3 key to disk and back

Follow `s3://datasets/train-00001.tar`, a 1 GiB object written with one
PUT to a distributed cluster. The example uses the [CLI profile
defaults](../../crates/cli/src/main.rs). The sizes below are arithmetic,
not throughput measurements or a recommended training configuration.

## Who knows where the bytes are?

```text
S3 client ── PUT / GET ──► gateway ── shard RPCs ──► storage nodes
                              │                         │
                        metadata library           local segments
                              │
                         FoundationDB ◄── controller (leader)
```

The gateway streams bytes directly to and from storage nodes. It consults
FoundationDB for object identity and placement. The controller publishes
placement and admission state and coordinates background work; it does
not relay the client's data. A different gateway can serve the next GET.

```text
bucket + key + version → generation → ordered manifest
                                      ├─ chunk 0
                                      │  ├─ durable placement → stripe group → shards
                                      │  └─ optional cache placement → cache group
                                      ├─ chunk 1
                                      └─ … chunk 255
```

An S3 version identifies what the client can request. A generation
identifies the immutable body internally. Its manifest maps byte offsets
to chunks. Each [chunk record](../../crates/metadata/src/records.rs)
includes a length, checksum, coding scheme and durable placement. The
stripe group orders the members so a shard index identifies a destination.
The cache placement is separate. Moving a chunk changes its location,
not the object's version or contents.

## PUT: split, protect, then publish

The [gateway writer](../../crates/gateway/src/cluster/write.rs) creates a
pending generation with a lease. It streams chunks of at most 4 MiB,
computes checksums, selects eligible groups and writes shards in parallel.
The default failure-domain label is `host`; actual independence depends
on the deployment.

| Single PUT | Chunks | Protection | Shards across nodes | Shard payload total |
| --- | ---: | --- | ---: | ---: |
| 32 KiB | 1 | Three replicas | 3 | 96 KiB |
| 64 KiB | 1 | Reed–Solomon 2+1 | 3 | 96 KiB |
| 4 MiB | 1 | Reed–Solomon 2+1 | 3 | 6 MiB |
| 1 GiB | 256 | Reed–Solomon 2+1 | 768 | 1.5 GiB |

The replication threshold is **strictly below 64 KiB**. A short final
chunk of a larger single PUT does not qualify by itself. In our example
each full chunk becomes two 2 MiB data shards and one 2 MiB parity shard.
Any two intact shards of that group suffice to reconstruct the chunk.
Multipart uploads have their own part boundaries: completion references
the selected parts, whose manifests the reader resolves as needed.

Nodes acknowledge durable writes. Once the required acknowledgements and
manifest records are in place, the gateway commits the visible metadata
in FoundationDB. **This commit publishes the object.** A partial set of
shards cannot publish it. If the commit reply is lost, the gateway must
[resolve the outcome](../adr/0007-commit-resolution-and-gc-safety.md)
before treating the generation as abandoned.

## On disk: records, not S3 files

A node indexes a shard by `(group ID, chunk ID, shard index)`. The
[segment store](../../crates/storage/src/store.rs) appends records from
many objects to the same file. A lookup locates the segment and offset;
the node does not need to interpret `datasets/train-00001.tar`.

```text
segment header | record A | record B | record C | tombstone B | …
```

Payload size alone understates capacity needs. In the [Phase 4.0
small-object experiment](../verification/phase-4.0-scalability.md) (§7),
one 1 KiB object took three aligned 4 KiB records plus about 12 KiB of
delete reserve across nodes. That is about 24 KiB of capacity per object
under those conditions, **not** 24 KiB written to disk. The reserve leaves
room to delete records under pressure.

## GET: what a training reader pays for

The [gateway reader](../../crates/gateway/src/cluster/read.rs) selects
chunks overlapping the requested range. For each, it tries a valid cache
copy if caching is configured. Otherwise it reads the durable data shards,
using parity when reconstruction is needed. It verifies the chunk and
streams frames in object order. A miss can queue a bounded asynchronous
cache fill. A cache failure need not make the object unavailable.

Consider a reader fetching one 64 KiB sample from the middle of the file.
The gateway reads **whole overlapping chunks** and then slices the frames:

| Sample position | Chunk bytes assembled | Bytes returned | Ratio |
| --- | ---: | ---: | ---: |
| Within one full chunk | 4 MiB | 64 KiB | 64× |
| Across two full chunks | 8 MiB | 64 KiB | 128× |

These ratios describe the gateway's logical read path. They do not measure
disk I/O, network traffic or latency. Staging can change which device
serves the read; it does not remove this amplification. Measure sequential
reads and shuffled ranges separately when evaluating a training workload.

### Measuring GET amplification

On a distributed gateway built from this tree, scrape `--metrics-listen`.
For a window with nonzero streamed bytes, divide the sum of the first two
counter increases by the third:

| Counter | Counts |
| --- | --- |
| `arca_gateway_get_cache_bytes_total` | Whole chunks successfully assembled from validated cache copies |
| `arca_gateway_get_durable_bytes_total` | Whole chunks assembled from durable storage, including cache fallback and cache-disabled reads |
| `arca_gateway_get_streamed_bytes_total` | Bytes accepted by the GET body channel after range clipping |

Compute increases per gateway before summing across gateways. The counters
include full, ranged and part-number GetObject requests, not server-side
copies or operator prefetch. A corrupt cache attempt adds no cache bytes.
Completed speculative chunks still count if a later read fails or the
client cancels. Buffered frames count as streamed even if the client
disconnects before receiving them. Compare completed, isolated workloads
when attributing the ratio specifically to range reads.

## What changes when the data moves?

| Operation | What changes | What stays authoritative |
| --- | --- | --- |
| Cache fill or eviction | A disposable chunk copy appears or disappears | Existing durable placement |
| Durable migration | A verified target group replaces the source in metadata | Source until the switch, target afterwards |
| Overwrite | A new generation becomes current | Each retained version still names its own body |

Automatic tiering uses [generation-level access history](../../crates/controller/src/tiering.rs)
to decide when to promote or demote data. [Migration](../../crates/tiering/src/migrate.rs)
works one chunk at a time: copy, verify, switch placement transactionally,
then retire old shards safely. A generation can span tiers during a move.
Repeated reads of a small range therefore provide different information
from a list of exactly which chunks a future job needs.

An overwrite or delete does not immediately free disk space. Retained
versions and multipart references protect data. Garbage collection,
reconciliation and [deferred reclamation](../adr/0028-deferred-reclamation.md)
govern when old shards can be deleted. Tombstones record deletion;
compaction recovers space by copying live records out of old segments.

## Choosing tiers for ordinary S3 applications

The operator configures storage groups and policies. The application
continues to issue GETs against the same keys. A fast device can hold a
disposable copy, carry durable data, or serve neither purpose for a given
workload. Choose the role based on how long demand lasts.

| Access pattern | Starting point | What to check |
| --- | --- | --- |
| Many clients download the same package after a release | Keep durable bytes on HDD and enable a read-through SSD cache | Compare first and repeat GET latency, bytes served from cache and reads avoided on HDD. A cold miss still reads the source. |
| CI repeatedly fetches recent artifacts but keeps older builds for occasional rollbacks | Use fast and capacity-oriented durable tiers with age and read-count policies | Track fast-tier space freed, migration traffic, latency of the first rollback read and how often objects move back and forth. |
| A backup is written once and normally read only during restore | Start with a capacity-oriented durable tier and no cache for the workload | A one-pass restore may fill a cache without reusing a single byte. Test restore time and interference with other clients before adding a fast tier. |

These are deployment examples, not built-in per-application rules.
The [cache and tiering design](../rfcs/RFC-006-multi-tier-storage.md)
describes admission, eviction and migration. Read-through caching is
optional (`--cache-tier` on the gateway). It adds a copy, so it can
reduce repeated reads on the durable devices but does not free their
space. A durable move can eventually free fast-tier space, but it first
needs room for the new shards and bandwidth to write and verify them.
Repeated moves can cost more than the reads they accelerate.

Compare the same request sequence on a single durable tier, with a
read-through cache, and with durable migration. Keep protection and
request concurrency comparable. Report cold and warm latency separately,
including the latency of unrelated requests during cache fills and moves.
These comparisons are proposed evaluations, not measured speedups.

## From object caching to dataset staging

Today the gateway's internal prefetch and pin operations take a bucket
and key and work on the current version. A pin prevents normal cache
eviction; it does not retain an S3 version or pin a future overwrite.
An operator who lists keys and later prefetches them could therefore
pick up different inputs if a writer replaces a key in between.

The [dataset-aware tiering proposal](../roadmap/dataset-aware-tiering.md)
starts by identifying retained versions explicitly. It adds job readiness,
capacity accounting and release semantics above the existing cache.
These are proposed capabilities, not available S3 operations.
