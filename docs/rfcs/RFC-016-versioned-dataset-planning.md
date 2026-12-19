# RFC-016: Planning a dataset of retained object versions

- Status: draft
- Created: 2026-12-14
- Depends on: RFC-002, RFC-003, RFC-006, RFC-007, RFC-012
- Scope: [T4](../roadmap/tiering-implementation.md#t4t6-one-job-one-retained-input-set)

## 1. Problem

An operator needs to estimate the cache space required by a training
input list before scheduling the job. A list of current keys can change
between planning and reading. Summing object sizes also double counts
reused chunks and ignores protection.

## 2. Goals

Identify exact versions, estimate unique protected payload for one cache
tier, and distinguish already recorded copies from missing ones. Make
the estimate reproducible without reading object bodies.

## 3. Non-goals

No automatic retention, durable migration, cache mutation, job records,
claims, new S3 operations, GPU integration or atomic dataset snapshot.
The output is neither a reservation nor proof of readiness.

## 4. Requirements

- **Verified:** [version publication](../../crates/metadata/src/ops/object.rs)
  can use the mutable `null` slot. A non-null version can remain readable
  after an overwrite. Explicit deletion may remove it.
- **Verified:** [cache population](../../crates/tiering/src/cache.rs)
  charges protected bytes and records a placement separately from the
  durable chunk. A placement alone does not verify a copy.
- **Assumption:** a trusted operator controls the manifest, cluster
  credentials, allowed buckets and retention for the duration of the job.
- **Open:** delegating authority to tenants or long-running workers needs
  its own review. No such delegation in this interface.

## 5. Proposed design

### Input and authority

`arca-lake admin dataset-plan --manifest FILE --cache-tier TIER
--allow-bucket BUCKET` is an operator-only dry run. Repeat `--allow-bucket`
for every permitted bucket. The authority is the operator's direct
metadata access, **not** a gateway identity. The allow-list narrows scope;
it cannot grant access. Do not expose this command as a tenant API.
Check each entry against the exact, case-sensitive list before any
lookup of that bucket or key. Denied entries never disclose existence.

For a plan with any allowed entries, read the schema, write schema,
cluster state and map version together at each boundary. Use only those
four global keys: the startup gate also probes user-data ranges to
identify legacy stores, which is inappropriate for a scoped estimate.
Fail on a malformed map counter, an unreadable cluster or a change in
either schema, incarnation or map version. These two observations do
not establish a snapshot across the plan.

Version 1 is one UTF-8 JSON document:

```json
{
  "format": 1,
  "entries": [
    {"bucket":"inputs","key":"train/part-0","version_id":"01940427ab0070008000000000000001"}
  ]
}
```

Require at least one entry. Reject unknown fields, unsupported formats,
empty strings, missing or `null` IDs (JSON null or the literal S3 `null`)
and noncanonical IDs before metadata access. For this format use the
server's 32 lowercase hexadecimal characters. Apply the PUT key limit
before any lookup: 1–1,024 UTF-8 bytes after JSON escape decoding,
not the number of characters or JSON source bytes. Do not trim, normalize,
URL-decode or interpret keys as paths. Reject oversized input before
unbounded allocation. Bound bytes, entries, metadata rows per transaction
and total retained identities; publish limits with the implementation.

### Resolution and accounting

1. Deduplicate authorized `(bucket, key, version_id)` tuples. Resolve each
   in its bucket, never by object key alone. Check the current pointer
   for an exact ID or scan version records in bounded pages. Bind the
   bucket ID, version record and generation; a delete marker is not data.
   Revalidate the binding before including the entry. Never substitute
   a newer version, including after bucket recreation. Scope the history
   range to the exact key: an escaped NUL following the key in a longer
   name must not extend its version history.
2. Read committed chunk metadata in bounded pages. For multipart roots,
   page the ordered part references, then page the referenced parts.
   A multipart root cannot own chunks or cache placements. In the first
   reference transaction probe each of those root ranges for at most one
   row and reject any hit, including a sparse high index.
   Validate identity, offsets, counts and sizes. Count a shared physical
   chunk once by `(owning generation, chunk index)`, not by root, ETag
   or content hash. A zero-byte object contributes no payload. Do not
   use whole-manifest helpers that fetch unbounded part or placement
   ranges. Read cache metadata only for the page being processed.
   Issue the chunk and cache placement scans concurrently on FoundationDB
   in one transaction. Each range has its own 64-row limit and cursor:
   sparse cache entries cannot truncate the chunk page.
   When the final page contains exactly 64 chunks, probe the remaining
   chunk and cache ranges for one row each in that transaction. Reject
   any hit before emitting the page. For a 64-chunk object this reduces
   transaction starts after resolution from three to two in `MemKv`
   (one page and the final binding check).
3. Report recorded copies on the requested tier using their charged
   bytes. Flag conflicting placements on other tiers separately; a
   chunk has one cache placement slot. For absent copies use the same
   active-group selection and stripe alignment as population. Raw copies
   cost the chunk length; coded copies cost aligned shard length times
   the number of data and parity shards. Use checked arithmetic. Missing
   groups or unknown protection cannot yield a successful zero estimate.
   Check each group record's ID against its metadata key before filtering
   by tier. This prevents two rows from supplying conflicting protection
   for one ID across page boundaries. Only cache groups on the requested
   tier count toward the 4,096-group limit.
4. Emit JSON with format, tier, input and duplicate counts, unique chunk
   count, recorded chunks and charged bytes, additional protected bytes,
   total protected bytes and unresolved entries by input index and reason.
   Do not echo credentials, keys or object metadata. A nonempty unresolved
   list makes the estimate incomplete and the command unsuccessful.
   Exclude contributions of failed entries. On backend, decoding, overflow
   or limit failure abort instead of publishing a plausible partial total.

Each metadata page observes its own transaction read version. The final
binding check is an observation of that entry, not a global linearization
point. Both lookup keys are fixed at resolution, so the final transaction
can request the bucket name mapping and exact version record together
(`get_many`, concurrent point reads on FoundationDB). If the name now
maps to a different bucket ID, discard the provisional charge even if
the old record still exists. Visited chunks still consume the budget.
Cache eviction and group changes may make estimates stale. The
planner does not write access records, touch LRU, schedule repairs, pin
copies or contact storage nodes.

### Readers and revocation

Readers issue ordinary authenticated `GetObject` requests with the
manifest's exact `versionId` and their own credentials. The gateway
authorizes each request under its normal policy. A plan conveys no
credential. After a denial or deletion, stop the affected read; never
retry without the version. Recheck scope and retention on every new
plan. Revocation cannot recall bytes already returned. A future worker
must define reauthorization and cancellation before it may stage data.

## 6. Alternatives considered

- Prefix enumeration or current-key prefetch avoids managing versions
  but can silently change the input after overwrite.
- An atomic cross-key snapshot or persistent lease could give stronger
  guarantees but introduces lifecycle, GC and recovery obligations for
  a read-only estimate.

## 7. Failure scenarios

On process loss discard incomplete output and rerun. On partition,
corrupt metadata or incompatible schema fail closed. If a version is
deleted during traversal, report it unresolved or abort; never use a
partial generation. Unavailable disks and corrupt cache payloads may be
invisible to this metadata-only operation. A later reader must still
validate bytes and handle failures normally.

## 8. Consistency and durability guarantees

Immutable version identity survives ordinary overwrite while retained.
The operator must keep versions available separately. Planning adds no
durability, changes no storage format and creates no recovery dependency.

## 9. Performance considerations

**Hypothesis:** cost is dominated by scanned version, part and chunk
records and cache lookups. Deduplication trades memory for avoiding
duplicate charges. Measure page count, elapsed time and peak memory
against large and highly shared manifests before raising limits.

After checking bucket scope and removing exact duplicates, the CLI groups
requests by bucket and key. Up to 64 distinct IDs share one history walk;
each additional batch starts at the newest record. Each hit still needs
its own generation header and a binding check after chunk traversal.
The planner resolves up to eight consecutive single-ID batches for
distinct keys concurrently. A multi-ID batch runs alone, keeping the
window at or below 64 matching headers. Each walk retains its own page
and read version. The planner joins results in key order before visiting
chunks serially, sharing one observation budget and deduplication table.
Unresolved indices are reported in input order. In the `MemKv` regression
test, resolving the oldest 64 of 130 versions took 258 transaction starts
individually and 68 with a shared walk but separate header reads.
Batching the matching headers per page reduced this to six starts.
Combining the bucket and first page reduced this to five starts.
Fetching matching headers within each history page transaction now takes
three starts overall, including header batches of 62 and 2. This also
keeps each match and its header at one read version. The cursor and
results advance only after a successful transaction. Individual lookups
now take 130 starts instead of 194. Resolving the newest 64 together
takes one start. Each header still has its own key;
the transaction counts exclude chunk traversal and retries and are not
FoundationDB latency measurements. A missing ID
still requires scanning the entire history.

The CLI test `full_manifest_of_absent_keys_needs_one_lookup_per_key`
parses and estimates 10,000 distinct absent keys in one existing bucket.
It observed 10,003 transaction starts in `MemKv`: one per key, two
context checks and one group page. Separate bucket lookups would add
10,000 starts. All missing entries retained input order, with zero charge
and no store version change. One isolated Linux debug test process took
0.36 s and peaked at 15,604 KiB RSS (`/usr/bin/time`, including fixture
generation). This exercises the entry limit without any chunk traversal.

On 2026-12-15, `full_manifest_of_retained_shards_accounts_for_partial_cache`
exercised the same limit with 10,000 distinct retained keys in `MemKv`.
Each had one 4 KiB chunk. With replication two and every other chunk
cached, the planner matched the cache usage counter (40,960,000 bytes)
and estimated another 40,960,000 bytes, with no unresolved entries or
store version change. Combining history and header reads reduced the
transaction count from 40,003 to 30,003: history with header,
chunk/placement and final binding per key, plus three global reads.
Before combining reads, three isolated Linux debug runs had median parse and estimate
time 1.321 s (`--nocapture`); median process time 3.16 s and median
peak RSS 32,340 KiB include fixture creation and the in-memory store
(`/usr/bin/time`). This measures metadata only, without storage I/O,
FoundationDB network latency or concurrent writes.

On 2026-12-15 the same fixture with 1,024 keys ran against a dedicated
single-process FoundationDB on Linux loopback. Three consecutive debug
plans on that fixture took 2.029, 2.019 and 2.178 seconds for JSON parsing
and estimation (median 2.029 s, excluding setup). Each used 3,075
transaction attempts, with no retries or attempted writes. All entries
resolved; recorded and additional protected bytes were each 4,194,304.
With the eight-lookup window, three plans on a fresh instance using the
same fixture recipe took 1.004, 1.052 and 0.961 seconds (median 1.004 s).
Each again used 3,075 attempts with identical capacity results and no
retries or writes. These separate runs are not a paired benchmark.
The test rejects commits with buffered writes during planning. It does
not measure contention, remote network costs or data transfer.

The current test compares windows of one and eight in the same debug
binary on the same 1,024-key fixture. Only the lookup window varies.
The first arm alternates; no warmup or pair is discarded.

| Lookup order | Window 1 (s) | Window 8 (s) | Elapsed ratio (8 / 1) |
| --- | ---: | ---: | ---: |
| 1 → 8 | 1.836 | 1.216 | 0.6625 |
| 8 → 1 | 1.951 | 1.171 | 0.6001 |
| 1 → 8 | 1.996 | 1.245 | 0.6240 |
| 8 → 1 | 1.866 | 1.164 | 0.6238 |

On Linux loopback the median paired ratio was 0.6239. All eight plans
resolved the full manifest with the same byte counts and 3,075 attempts
each. The test checks accounting, not a timing threshold. The single
lookup control uses the same join code, not an earlier binary.

### Concurrent current-key updates

After the four pairs, the test runs an eight-lookup plan alongside a
writer that commits empty versions for 128 of the 1,024 keys, half of
them cached. Only the writer bypasses the planner's write guard and
attempt counter. The test repeats the plan after all commits so that
even keys read before their overwrite must resolve from history.

In a separate Linux loopback run on 2026-12-15, all 128 commits completed
during the 1.159 s plan. The post-update plan took 1.028 s. Both resolved
1,024 original chunks, including 512 recorded placements, with 4 MiB
recorded and another 4 MiB required. Each used 3,075 planner transaction
attempts without retries or writes. Peak RSS was 36,444 KiB for the entire
debug test process, including setup, the four pairs, writer and client
library, excluding the database server. This short burst does not
establish sustained update throughput or a per-key conflict rate.

The extended fixture then adds 64 newer versions each to `shard-0`
through `shard-7`, forcing the requested originals onto the next history
page. Four consecutive plans run with a round-robin writer on these
eight keys. Each must overlap at least one commit and finish before the
writer exhausts its 2,048-commit limit. `overlap` counts commits visible
to the test when the plan returns; `written` includes the in-flight
commit allowed to finish. A final plan with the writer stopped checks
the accumulated history cost. The attempt lower bound is three global
transactions, three per key and one per full page of 64 newer versions
before each requested original. Every plan checks the original byte and
placement totals under the same write guard. The regular in-memory test
uses 32 keys and the same history and overlap checks.

To reproduce the pairs and update test, point `ARCA_DATASET_TEST_CLUSTER_FILE` at a **dedicated,
empty** FoundationDB database. The ignored test initializes metadata
and leaves the fixture in place. It checks for existing user keys first.

```sh
cargo test --locked -p arca-lake --features fdb --bin arca-lake \
  retained_shards_on_private_fdb -- --ignored --nocapture
```

### Remote history growth

On 2026-12-15, run the same test with `--release` on a second Linux VM
against a fresh single-process FoundationDB on the first VM. Both VMs
share a physical host. In the [initial run](../../benchmarks/linux/results/t4-history/initial.txt)
the database reported available with issues immediately after setup.
The [repeat](../../benchmarks/linux/results/t4-history/healthy.txt)
waited for both database and data health in `fdbcli status json`.
The [before](../../benchmarks/linux/results/t4-history/before.txt) and
[after](../../benchmarks/linux/results/t4-history/after.txt) samples
were healthy. These are boundary samples, not continuous monitoring.

| Run | Median time ratio, window 8 / 1 before updates | Overlapping commits by plan | Total commits including in-flight | Plan times during updates (s) | Planner attempts |
| --- | ---: | --- | ---: | --- | --- |
| Initial | 0.603 | 225, 221, 220, 237 | 907 | 1.496, 1.363, 1.397, 1.526 | 3083, 3083, 3087, 3091 |
| Healthy repeat | 0.619 | 230, 101, 42, 202 | 579 | 1.443, 1.279, 1.268, 1.403 | 3083, 3083, 3083, 3083 |

All eight concurrent plans resolved all 1,024 original chunks, with
512 recorded copies and 4 MiB each of recorded and additional payload.
Neither planner triggered the write guard. The settled plans each used
3,091 attempts, exactly the 3,075 baseline plus two extra pages per hot
key. Concurrent attempts depend on when each key is visited. The writer
rate varied, so the plan times are not a fixed-rate comparison. These
metadata-only fixtures do not measure S3 body transfer or training waits.

### Paced updates at the manifest limit

Two more release-mode tests on 2026-12-15 used the same two-VM layout,
each with a new empty database. Both waited for healthy database and
data status and checked again at the end. Each key has one original
4 KiB chunk and half have recorded 8 KiB cache copies. A baseline plan
precedes 64 overwrites per hot key. During each of four window-8 plans,
one writer schedules an overwrite every 100 ms, starting at time zero.
It skips expired slots instead of sending a burst. The settled pass runs
after the final outstanding write completes.

| Entries and logs | Baseline (s) | Concurrent plans (s) | Median (s) | Slots / missed | Commits during plans | Settled (s) |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| [4,096](../../benchmarks/linux/results/t4-history/4096/) | 4.058 | 5.226, 4.870, 4.468, 4.919 | 4.895 | 197 / 0 | 197 | 4.704 |
| [10,000](../../benchmarks/linux/results/t4-history/10000/) | 13.290 | 13.006, 14.710, 12.714, 11.580 | 12.860 | 523 / 0 | 522 | 12.071 |

Every plan retained the original versions and byte accounting. The
10,000-key plans reported 40,960,000 bytes recorded and another
40,960,000 needed. One commit finished after the first timed pass.
The maximum dispatch lag was 4.581 ms. Planner attempts rose from
30,003 at baseline to 30,011 during each pass and 30,019 after all
523 updates. Peak RSS was 37,944 KiB for the entire 10,000-key test
binary (`/usr/bin/time`), including fixture creation, writer and FDB
client, excluding the server. These measurements do not bound memory
for large multipart entries or the separate chunk-observation limit.

A 2026-12-17 repeat on a private three-process database per fixture
kept all requested versions. At ten scheduled overwrites per second,
the four 4,096-entry passes took 4.050–4.357 s (median 4.204 s) and
the four 10,000-entry passes took 10.180–10.905 s (median 10.459 s).
The writers completed 170 and 422 updates with no skipped slots.
One of the 422 finished after its reader. Each 10,000-entry pass
used 30,011 attempts, including the final check after writes stopped.
The shorter elapsed times are observations from separate runs, not
a controlled comparison of planner implementations.

To reproduce, set `ARCA_DATASET_TEST_CLUSTER_FILE` to a **different
dedicated empty database for each test**. Use `paced_history_on_private_fdb`
for 4,096 entries and `full_manifest_paced_on_private_fdb` for 10,000:

```sh
cargo test --release --locked -p arca-lake --features fdb --bin arca-lake \
  "$test_name" -- --ignored --nocapture
```

### Multipart lookup cost

For multipart objects the planner validates each part header in the
transaction that reads its first chunk and placement page. The `MemKv`
test for 65 single-chunk parts counts 68 transactions after version
resolution: two part-reference pages, 65 part reads and one binding
check. Reading each header separately would require 65 more transactions.
The saving is in transaction starts, not the number of metadata records
read or a measured FoundationDB latency improvement.

On 2026-12-15, a [remote FoundationDB comparison](../../benchmarks/linux/results/t4-history/layouts/)
used equal logical inputs: 4,225 chunks of 4 KiB each in one ordinary
object or 65 parts of 65 chunks each. The fixture records two-way
replication on every 65th chunk. Both layouts reported 532,480 bytes
recorded and 34,078,720 additional bytes. The multipart fixture uses
a test-only minimum part size. This measures metadata, not S3 uploads.

| Layout | Transaction attempts | First pair (ms) | Reverse pair (ms) |
| --- | ---: | ---: | ---: |
| Ordinary | 72 | 74.742 | 73.384 |
| Multipart | 137 | 154.910 | 151.070 |

The ordinary layout requires 67 chunk pages. Multipart requires two
part-reference pages and 130 chunk pages, because each part starts a
new index space. Both include five more transactions for global checks,
resolution and the final binding. The two elapsed ratios (2.07 and 2.06)
apply to this page-boundary case. To repeat, use `equal_layouts_on_private_fdb`
with the release command and empty database above.

The 2026-12-17 repeat returned the same byte totals and transaction
counts in both orders. The ordinary runs took 54.182 and 54.373 ms;
the multipart runs took 103.161 and 95.776 ms. To run all four
planning fixtures on a disposable Linux host, the
[private database driver](../../benchmarks/linux/staging-fdb.sh)
can create and stop a separate database for each:

```sh
bash benchmarks/linux/staging-fdb.sh retained_shards_on_private_fdb \
  equal_layouts_on_private_fdb paced_history_on_private_fdb \
  full_manifest_paced_on_private_fdb
```

## 10. Open questions

Before acceptance, validate practical memory and transaction bounds,
behavior under heavy version churn and how operators audit direct
metadata access. Persistent manifests and delegated authorization are
separate future decisions.

## 11. Acceptance criteria

Test malformed input, denied lookups without metadata disclosure, old
versions after overwrite, delete markers, removal during pagination,
duplicate inputs, shared multipart references, page boundaries, empty
objects, missing groups, protection padding, overflow and limits.
Compare estimated protected bytes with actual cache charges on a test
cluster. Check that metadata and cache state do not change.

### Prototype evidence (2026-12-14–15)

`estimated_additional_bytes_match_version_bound_cache_fills` in the
[CLI suite](../../crates/cli/src/dataset.rs) compares the estimate with
cache usage after actual gateway fills on an in-process cluster. Two
versions of one key span five chunks with odd-sized tails. One manifest
entry repeats the older version. Before either fill, after filling the
old version, and after filling both, recorded usage plus the estimated
additional bytes equals the final charge for raw copies, two replicas
and RS 2+1. The estimate itself does not change cache usage.

The [FoundationDB integration tests](../../crates/metadata/tests/fdb.rs)
exercise committed metadata as well as buffered range reads. On a private
single-process Linux database, a lookup across 65 versions returned the
oldest version, an absent ID and the latest empty version in request order.
The oldest version consumed exactly 128 observations across two full pages,
with cache placements only at indices 0, 63, 64 and 127. The empty version
still resolved with zero budget left. Recorded cache usage was 32,768 bytes
after planning. This checks page boundaries, not production latency.

The [metadata tests](../../crates/metadata/tests/dataset.rs) include a
65-chunk version removed between two pages in the in-memory store. The
estimate discards the entry despite the newer version remaining readable.
Its 65 observed chunks still consume the plan's one-million-observation
budget. Repeated binding losses cannot bypass that bound. A separate
test prepends 64 newer versions before each of seven transactions after
the first history page. The scan of 130 original versions still needs
only three history pages: new ordinals sort before the cursor. Both
requested generations stay bound and an absent ID remains unresolved.
This deterministic interleaving does not measure live contention.
An injected conflict on the first commit of each of two history pages,
two chunk pages and the final binding check takes ten attempts. The
65 chunk observations arrive once each, in order, consuming exactly
65 budget units. Exhausting all retries on the final check instead
returns an error even after observing every chunk. These are simulated
commit faults, not measured FoundationDB retry rates.
The [CLI tests](../../crates/cli/src/dataset.rs) compare metadata before
and after planning, and check coded estimates against the encoder.

In a short Linux smoke test with private FoundationDB, EC 2+1 durable
storage, 4 MiB chunks and a two-copy cache, we wrote 4,194,321 bytes,
overwrote the key, and supplied the original version twice. The planner
reported one duplicate, two unique chunks and 8,388,642 additional
bytes. `admin cache-usage` stayed at zero through planning. After a
version-specific GET returned the original bytes, usage and the second
plan's recorded charge both reached 8,388,642 bytes, with zero additional
bytes. This checks a single replicated layout, not large-scale churn.

For input parsing alone, a release-mode Linux harness ran the CLI parser
ten times per process on the same compact JSON document (10,000 entries,
each with bucket `input`, a 300-byte ASCII key and a 32-character version
ID). The input was read before timing. Median elapsed time and peak RSS
over three processes, including the input buffer in RSS:

| Parser | Ten parses | Peak RSS |
| --- | ---: | ---: |
| Typed decode plus JSON tree (`a88fbae7`) | 139.47 ms | 22,624 KiB |
| Single named-object decode with entry cap | 50.70 ms | 10,608 KiB |

The harness checked the returned entry count on every iteration. This
measures parsing and validation before deduplication, metadata lookups
and chunk accounting. It does not bound the memory of a complete plan.

### Chunk accounting at the observation limit

The metadata walk validates each owner's contiguous chunk indices from
zero. The CLI therefore stores the end of the charged prefix per owner:
indices below it have already been counted, the next extends it, and a
gap aborts planning. This still identifies a chunk by generation and
index. A future sparse range planner would need a different representation.

An optimized Linux harness exercised `Estimate::include` with one raw
cache group and 1,000 vectors of 1,000 uncached chunks. Each run checked
1,000,000 unique chunks and 4,096,000,000 additional bytes. Medians of
three processes include vector generation in elapsed time and process
overhead in peak RSS. The baseline is `703c4774`.

| Chunks per owner | Per-chunk set: time / RSS | Per-owner prefix: time / RSS |
| --- | ---: | ---: |
| 1,000 | 257.85 ms / 67,184 KiB | 55.61 ms / 2,696 KiB |
| 1 | 258.02 ms / 67,192 KiB | 224.98 ms / 67,180 KiB |

Memory savings depend on repeated ownership. A million distinct owners
still require a million entries. This measures accounting alone, excluding
metadata I/O and per-entry staging.

The CLI now consumes observations as each metadata page arrives, outside
transaction retry closures. Instead of buffering every chunk and cache
placement of a large object, it stages counters and owner prefixes for
one entry (at most 10,000 multipart owners). A late tier conflict or
lost binding discards that entry's contributions, including the prefixes.
An invalid page aborts the plan. The metadata collection API remains
available for callers that need the entire vector.
