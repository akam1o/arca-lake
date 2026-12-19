# Choosing a read path for S3 workloads

Start with a single durable tier and a trace of the requests your clients
actually make. Separate two questions: **how much data is assembled per
response**, and **which tier supplies it**. Moving the same chunks to a
different device can help the second without changing the first.

| Workload | First experiment | Evidence to look for |
| --- | --- | --- |
| Release downloads or repeated training shards | Read-through cache on a separate faster device | On repeat, durable bytes fall and client latency or throughput improves |
| One-off restores mixed with recurring reads | Compare `--cache-admit-after-misses 2` with 1 | Less cache growth during the scan without losing useful hits on revisit |
| Sustained reuse of most of an object | Durable promotion, followed by an idle and rollback test | Enough reads **after** promotion to justify the move; no repeated moves near the idle threshold |
| Small random ranges in large objects | Check range alignment and chunk size first | Fewer assembled bytes per returned byte without hurting full reads or writers |

## Measure the baseline

Use an isolated gateway and [verified replays](../../benchmarks/tier-replay.md).
For a completed pass, take deltas of these gateway counters:

```text
D = arca_gateway_get_durable_bytes_total
C = arca_gateway_get_cache_bytes_total
S = arca_gateway_get_streamed_bytes_total
logical amplification = (D + C) / S
cache share of assembled bytes = C / (D + C)
```

Require nonzero denominators, correct responses, no resets and no unrelated
GETs. For multiple gateways sum the deltas before dividing. These are
[logical counts](../architecture/object-lifecycle.md#measuring-get-amplification),
not device bytes. Include p99, throughput, a PUT-only baseline and the
same writes alongside reads. Use multiple trials, and keep object contents,
request offsets and concurrency fixed.

## Read-through cache

Use cache groups for disposable copies. Configure matching cache tier and
capacity on gateway and controller. Budget for **protected** copies:
16 distinct 4 MiB chunks at replication two can occupy 128 MiB even if the
client requested only 64 KiB from each. A capacity of zero disables budget
eviction; it does not disable fills. Leave space for other device users.
Watch `arca_controller_cache_usage_bytes` over several eviction passes.
The high watermark triggers eviction; the low watermark is the target
once a pass starts. `arca_controller_cache_over_watermark` can therefore
be 1 even after usage falls below the high watermark. If deletion is
already fenced when the controller starts the pass, it checks only
the high watermark. Both gauges show the last tier processed. Check
the per-tier `evict pass` log and `admin cache-usage` for the tier of
interest. Concurrent fills can keep usage above the target even when
no entries were pinned and no shard deletes failed.

The default threshold of one permits a fill on the first miss. Fills are
asynchronous. With threshold two the second miss can still read durable
data. Measure a third pass and check
`arca_gateway_cache_admission_rejected_threshold_total` for deferrals.
Miss history is per gateway and chunk: traffic split over many gateways
can make a higher threshold counterproductive. Check the hot set again
after the scan, not just the scan's own hit rate.

For synchronous prefetch, pin and staging, compare the increase in
`arca_gateway_cache_sync_inserted_bytes_total` with
`arca_gateway_cache_sync_rejected_capacity_total` on the gateway performing
the work. The first counts logical bytes inserted even when a later chunk
fails. The second counts rejected chunk attempts, including retries.
Neither measures current occupancy or completed jobs. After freeing space,
retry against the same version: existing copies are checked and only
missing chunks need filling.

## Estimate cache space for a retained dataset

The experimental `admin dataset-plan` command reads cluster metadata
directly. Run it only as an authorized cluster operator on a trusted
manifest. It does not check a tenant's S3 policy. Limit the command to
the buckets you have approved with repeated `--allow-bucket` arguments.
Never expose this as a service for untrusted manifests.

Use explicit version IDs returned by the versioned bucket. Preserve the
original key string, including slashes and spaces. Keys must be 1–1,024
UTF-8 bytes after JSON escape decoding. Example `inputs.json`:

```json
{
  "format": 1,
  "entries": [
    {"bucket": "training", "key": "epoch/part 1", "version_id": "01940427ab0070008000000000000001"}
  ]
}
```

```sh
arca-lake admin --cluster-file "$CLUSTER_FILE" dataset-plan \
  --manifest inputs.json --cache-tier fast --allow-bucket training
```

Use a build with the `fdb` feature and the usual FoundationDB transport
configuration. Version IDs are 32 lowercase hex characters. The mutable
`null` version, omitted IDs, current-key aliases and unknown fields are
invalid. The command accepts at most 4 MiB of UTF-8 JSON, 10,000 entries,
4,096 groups on the chosen cache tier and 1,000,000 chunk observations
across distinct entries. Shared chunks count toward the traversal bound
before deduplication. Observations still count if a version disappears
before its final check. Metadata ranges are read in pages of up to 64 rows.

Allow time for planning before scheduling a job. In a [two-VM test](../rfcs/RFC-016-versioned-dataset-planning.md#paced-updates-at-the-manifest-limit)
with ten scheduled updates per second, planning 10,000 single-chunk
versions took 11.58–14.71 seconds. Long version histories and multipart
inputs can require additional metadata reads.

The JSON result counts duplicate entries after their first occurrence,
then charges each `(generation, chunk index)` once, including multipart
chunks. `protected_bytes` is the sum of `recorded_bytes` on that tier and
`additional_bytes` estimated using current active cache groups, including
replication or EC padding. It excludes metadata and storage-engine overhead.
No capacity is reserved. Recorded placements can be stale or unreadable.

Check **both** exit status and `unresolved`. A nonempty list gives
zero-based input indexes and reasons. The command exits unsuccessfully;
the reported totals cover only resolved entries.

| Reason | Operator check |
| --- | --- |
| `denied` | Check the approved bucket list. The planner did not look up this entry. |
| `missing` | Confirm the bucket, exact key and retained version ID with the dataset owner. |
| `delete_marker` | Request the intended data version ID. A marker has no payload. |
| `removed` | The final version check failed. Reconfirm retention before retrying the same manifest. |
| `other_cache_tier` | At least one chunk has a placement on another tier. Check the intended tier; the entire entry is excluded. |

Invalid input, inconsistent metadata, limits and missing protection for
a required fill can abort with no report. If the schema, cluster
incarnation or topology changes during planning, wait for a stable
cluster and rerun the whole plan. Do not add totals from split manifests:
shared chunks can be charged once in each report.

This is a read-only estimate, not an atomic snapshot. Retain the versions
separately and have readers use their own credentials with the same
`versionId` on every GET. Stop on a denial or missing version. The plan
does not populate, pin, verify or authorize reads.

## Stage or verify a retained dataset

`admin dataset-stage` is an experimental, foreground operator command
in the 0.4.0 development tree. The 0.3.0 archive provides `dataset-plan`
but does not include `dataset-stage`.
Use the same trusted manifest and bucket scope as for `dataset-plan`.
Configure FoundationDB transport and the **admin** node RPC certificate
as for integrity checks. The command bypasses S3 policy checks. Use
only an existing initialized cluster. Check the plan first, including
the protected space estimate and any other-tier placements.

```bash
stage=(arca-lake admin --cluster-file "$CLUSTER_FILE" dataset-stage
       --manifest inputs.json --cache-tier fast --allow-bucket training
       --max-chunks 4096 --max-bytes 1073741824)

# Default: read back existing cache copies without filling gaps.
"${stage[@]}"

# To populate missing chunks, explicitly request fill. Match the
# deployment's positive tier capacity and per-chunk limit (0 = unlimited).
"${stage[@]}" --mode fill --cache-capacity-bytes "$CACHE_CAPACITY_BYTES" \
  --cache-max-chunk-bytes "$CACHE_MAX_CHUNK_BYTES" --tier default
```

`--max-bytes` and `--max-chunks` are required for both modes. They
cover distinct logical inputs, including warm copies, not protected
space. The chunk ceiling is 1,000,000. Exact
duplicate entries are skipped after their first occurrence. A denied
bucket, missing binding or over-budget manifest fails before cache writes.
For many versions of one key, keeping those entries close together
lets the CLI share a history scan within each 64-entry window. It
still processes distinct versions in manifest order and reports the
original indices, including when an earlier entry was duplicated.
Each key is searched for the exact version ID, including versions
hidden by a newer version or delete marker.
If a history lookup fails, `cannot resolve version batch starting at
entry N` identifies the affected key's first request in the window.
Check metadata health before retrying; the message does not mean
that version N is missing. A matching history row with a malformed
ordinal key also fails lookup, even if the record value is intact.
After metadata recovery, retry the original manifest with `verify`;
do not substitute the current version. A missing version or delete marker
found at an earlier index is reported first.
The suffix `: metadata locked` means the store reported a lock during
that lookup. `: cluster changed` means the store rejected the cluster
state or incarnation. Wait for recovery, confirm the intended cluster
and retry the original manifest. Neither suffix contains backend details.

Preflight names `--max-bytes` if the unique versions exceed the logical
byte budget and `--max-chunks` if they exceed the traversal budget.
Multipart parts count toward the same chunk budget. Neither error means
the cache is full. Check the manifest and its limits before retrying;
changing cache capacity will not resolve either error.

`--preflight-parallelism` (1–8, default 8) limits how many key
histories the CLI looks up at once and then how many ordinary versions
it checks concurrently. Use `1` to serialize both steps when diagnosing
metadata contention. Windows containing multipart inputs are checked
serially. This is a limit on traversals, not individual database reads.
It does not change the byte or chunk budget, or the sequential
execution of the pass. The report echoes `preflight_parallelism`.

Fill also rejects a placement observed on another cache tier during
preflight. It cannot move or replace that copy. Before reading a missing
chunk from durable storage, `fill` checks the cluster state, bucket,
retained version, tier usage, placement and selected group at one
metadata read version. It repeats
the check after the read, before starting a cache write. If another
writer has published the chunk on this tier, `fill` skips the remaining
copy work and verifies the cache copy. A placement on another tier stops
the pass with `other_tier`. If still missing, the protected payload
(including replicas or EC padding) must fit the remaining cache space. The
metadata insertion checks capacity again after storage I/O. If another
writer changes tier usage before this transaction commits, `fill`
rechecks the budget in the metadata retry without rewriting shards.
Concurrent `dataset-stage fill` commands using the same limit cannot
both publish against the same remaining space. This is not a physical
reservation: both may have written shards. Ordinary read-through
populations still use snapshots and can overshoot the limit. Use the
same capacity setting across processes and monitor actual free space.

On a retry, `fill` checks the manifest again. For a fully populated
version it reads back all shards without rewriting them. If any chunk
needs filling, it looks up the first placement again before read-back,
even if another writer supplied the missing copy. A zero
`inserted_bytes` count alone does not establish coverage: check `error`,
`checked_chunks` and `checked_bytes`.

Publication also checks the bucket and retained version in the same
transaction as the placement and usage update. For multipart input,
the root version must still exist even if the part remains committed.
Deletion can stop the pass with `version_gone` after earlier chunks
were placed. Those bytes can still count toward usage. A lost commit
reply still yields `commit_unknown`; recheck the original version
before retrying.

An absent usage counter means zero. A malformed or negative counter
causes `admin cache-usage` to fail and stops new placements. `fill`
reports `check_failed` with `usage_unavailable` even if the counter
became invalid during shard I/O. Check `cleanup_unconfirmed_copies`
and reconcile the recorded usage with existing placements before
retrying. Raising the limit cannot repair the counter. Do not reset
usage to zero while placements exist.

Eviction and generation cleanup also stop if the usage they read is
invalid or too small to subtract the copies being removed. A missing
counter cannot cover a nonempty copy. Generation cleanup checks the
total across that generation's copies on each tier. These checks do
not audit the entire tier. If cleanup stalls, compare recorded usage
with protected placement bytes before retrying.

Fill checks the named durable tier's admission before each entry. For a
missing chunk, both the durable and cache tiers must have a fresh normal
or warning decision in the same controller record before and after the
durable read. The selected cache group must not be excluded. The cluster
must be active and past controller warm-up, without unresolved capacity
conflicts. This check
does not reserve space or interrupt an in-flight storage RPC. A change
observed between chunks stops the fill without crediting that entry.

Within one process, `fill` tracks the remaining lifetime of each
controller decision on a monotonic clock as well as checking wall time.
Rereading the same decision can shorten that deadline but cannot extend
it after a clock correction. If `stale_record` persists, check clock
synchronization and wait for a new controller decision. `verify` can
still check copies that were already placed.

`--metadata-priority background` (default `normal`) starts the
command's FoundationDB transactions with batch admission and
low-priority storage reads, and asks storage servers not to cache the
blocks it reads. This reduces competition with normal-priority
transactions but does not guarantee foreground latency or order
commits behind them. Avoiding the cache can increase disk reads for
repeated lookups. Under heavy load or while the database is degraded,
batch transactions can be refused repeatedly; the pass then fails with
a metadata error once retries or the transaction timeout run out.
Repeat it with the full manifest. The report echoes
`metadata_priority`. Storage node RPCs are unchanged.

Use `--min-entry-interval-ms 40` to space distinct entry starts at
least 40 ms apart during fill or verification (range 0–60000, default
0). The first entry starts immediately after preflight. Slow entries
do not earn credit for later bursts. `pacing_wait_ms` reports cumulative
time spent waiting. This setting does not pace chunks within one large
object or coordinate separate processes. Measure foreground latency
before choosing an interval; it is not a bandwidth or latency guarantee.
At a fixed batch rate, longer intervals can increase the time requests
overlap staging. In a [single-VM comparison](../roadmap/tiering-implementation.md),
35 ms between entries still increased GET p95 by 11.76% and 9.30%
in opposite run orders.

Check the exit status. Preflight errors can exit without a JSON report.
For automation, save each run separately and check a successful
`verify` against known totals from your dataset inventory. For example,
this Bash check uses `jq` and expects two distinct versions, three
chunks and 4,194,326 logical bytes. Replace those counts for your
dataset. Do not use the plan's `protected_bytes` for `checked_bytes`:
replicas and padding count toward storage space, not logical bytes.

```bash
report=$(mktemp) || exit 1
printf 'Verification report: %s\n' "$report" >&2
"${stage[@]}" --mode verify >"$report" || exit 1
jq -se '
  length == 1 and (.[0] |
    .format == 1 and .mode == "verify" and has("error") and .error == null
    and .checked == (.entries - .duplicates) and .checked == 2
    and .checked_chunks == 3 and .checked_bytes == 4194326)
' "$report" >/dev/null || exit 1
```

This checks one pass. It does not guarantee that all copies remain
resident after verification.

When a report is emitted, `timings_us` gives elapsed microseconds for
`metadata_open` (client configuration and open), `backend_open`
(existing cluster startup), `preflight` (including retries), `execution`
(including `pacing_wait_ms`) and `backend_shutdown`. Do not add pacing
again. Connections can be established lazily. These are wall times,
not CPU or network measurements, and exclude process startup, manifest
parsing, output and runtime teardown.

`execution_us` breaks down work **inside** `timings_us.execution`:
`records` covers retained record traversal, `fill` covers missing-copy
population, `readback` covers shard reads and integrity checks, and
`verification_checks` covers the remaining placement, map and binding
checks. These include work on a failed entry even when `checked` is
zero. Pacing and other loop overhead are outside these four counters.

If the placement map advances during preflight, `fill` compares the
target tier's cache groups and member records. A newer heartbeat alone
does not restart the pass, even alongside an unrelated map advance.
Changes to member IDs, addresses, labels, devices or first registration
times still count. A target change makes `fill` resolve
the entire manifest and check the budgets again once before writing.
`preflight_retries` reports zero or one. A second target change stops
the fill. `verify` can proceed across map advances because it checks
current placement on read-back. A map rollback, an incarnation change
or a schema change fails either mode.
During a pass, `checked`, `checked_bytes`, `checked_chunks` and
`last_checked_ms` describe the verified prefix. `inserted_bytes` includes
confirmed inserts in partial fills; `verified_inserted_bytes` covers
successful entries only.
Both count logical bytes. `cleanup_unconfirmed_copies` counts copies
whose immediate deletion this process could not confirm, for example
after losing a race for space or writing only some replicas. Two
unconfirmed shard deletes for the same partial copy count as one.
If placement metadata fails after the shard writes, the CLI leaves the
copy for the controller to check and counts it once. `commit_unknown`
is different: the transaction may own a published copy, so it does not
count as failed cleanup. A zero count is not an inventory of orphans. Check `admin
cache-usage` for recorded charges and `admin node status --node ID`
for the member's live shard count.
On failure `failed_index` is the zero-based original manifest index.
After preflight, Ctrl-C (or SIGTERM on Unix) interrupts a pacing wait
or requests a stop at the next chunk boundary. For `fill`, the command
also checks after the initial capacity probe, before reading durable
shards, and again after the read, before starting a cache write. An in-flight write
continues through its placement attempt. A cancelled pass exits
unsuccessfully with `error: "cancelled"` and `failed_index` points to
the first entry not fully verified. Its confirmed inserts count towards
`inserted_bytes`, but none of its chunks count towards `checked_chunks`.
If the last entry finishes, its result stands. A signal before batch execution or a
forced kill can leave no report. Retry the full manifest in either case.
Keep the original version IDs and full budgets. An empty report does
not imply zero inserts. The new process reads back recorded copies
before crediting them; check its exit status and verified totals.

If an unversioned GET now returns 404, a newer delete marker may be
hiding both the requested version and later writes. Check the original
version ID with a versioned GET. A retained data version remains eligible
for staging; a marker ID in the manifest rejects the entire pass before
any cache write. Staging does not remove the marker or change which
version an unversioned GET sees.

When switching S3 gateways, use a gateway on the same cluster and
repeat the GET with the original `versionId`. Compare the returned
bytes or checksum with the dataset source. A successful GET can come
from durable storage, so it cannot confirm cache coverage. Run
`admin dataset-stage` in `verify` mode against the same cluster file
and cache tier for that check. The staging command uses the admin
connection directly; stopping an S3 gateway does not cancel a running
staging command.

If the controller is also offline and `fill` reports `stale_record`,
run `verify` against the same manifest to inspect the verified prefix.
It can still read recorded copies without fresh write admission. A
`missing_copy` stops that pass at the first gap; later entries are
unknown. Once the controller publishes a fresh decision and the tier
accepts fills, rerun the full `fill`, then `verify`. Do not resume from
`failed_index` or count bytes from separate passes together.

`commit_unknown` means the metadata store could not confirm whether a
cache placement committed. The pass stops without crediting that chunk
or attempting to delete its shards. Even `inserted_bytes: 0` can mean
the placement is visible. Once metadata is healthy, rerun `fill` with
the same version IDs and budgets. It checks existing copies and fills
gaps. Do not subtract the reported byte count from the retry budget.

For `admission`, check `admission_reason`. `source_tier_mismatch` means
the source group is absent from the map or is not on the named durable
tier. Check the placement and `--tier`, including after a move. A
`cache_` prefix identifies the destination, for example `cache_throttled`
or `cache_group_excluded`. Check the controller's decision for that tier
before retrying. For `capacity`, check tier usage and free space.

For `check_failed`, use `check_reason` to choose the next step. This
field is `null` for other results and for unclassified failures. It does
not include keys, version IDs, node addresses or raw error text.

| `check_reason` | What to check |
| --- | --- |
| `missing_copy` | No placement was found. If the version is retained, run an admitted `fill` to populate it. |
| `other_tier` | A placement belongs to another cache tier. Confirm `--cache-tier`; fill cannot move that copy. |
| `read_back` | A recorded copy failed verification. Check member reachability and integrity, then retry `verify` after recovery. |
| `source_read` | The durable source read failed while the version was still bound. Check the source group's readable members and integrity findings before retrying `fill`. If the source disappears during collection and the binding check finds the version gone, the result is `version_gone` instead. |
| `cache_write` | A cache shard write or its checksum check failed. Check the target members, free space and `cleanup_unconfirmed_copies`, then retry `fill`. |
| `node_capacity` | A cache node returned `RESOURCE_EXHAUSTED`. Check that member's free space, reserves and concurrent writes. Raising `--cache-capacity-bytes` cannot override the node's decision. |
| `placement_conflict` | Placement retries were exhausted. Reduce concurrent fills on the tier, then rerun the manifest. |
| `placement_metadata` | Placement metadata could not be read or committed. Check metadata health and controller logs before retrying. |
| `metadata_locked` | The store reported a lock during placement or verification. Even a successful shard read needs a metadata check before it counts. Wait for recovery or the DR switch to finish, then confirm the active cluster and retained versions in a fresh invocation. |
| `cluster_changed` | The pre-read, publication or final read-back check rejected the cluster state. Check phase and incarnation. After recovery, start a fresh invocation and recheck the original version IDs before filling. |
| `binding_unreadable` | The binding check could not decode the cluster state, bucket or version record. Whether the version still exists is unknown. Check metadata health and recovery status. Once readable, run `verify` with the original IDs and full budgets before attempting a fill. |
| `target_changed` | The group or placement changed or is unusable. Wait for repair or map convergence and recheck the copy. |
| `version_gone` | The retained binding or generation disappeared. This includes deletion or replacement of the bucket after preflight. If a placement disappears or a shard read fails and the binding check also finds the version gone, the missing version takes precedence. The same applies when a multipart root is deleted and the destination is sealed before placement publication. Check the original version with the dataset owner. Never substitute the latest version. |
| `retained_metadata` | The exact version still exists on recheck, but traversal or read-back found missing or inconsistent records. Check the manifest, parts and placements. A chunk or placement key with a padded index can appear in a range scan but be absent from a point lookup. If the map changed during verification, also check node and group records: the refresh itself can fail before the next shard read. Retry `verify` after correcting the metadata. Retrying `fill` cannot repair metadata. |
| `usage_unavailable` | Run `admin cache-usage` and investigate metadata availability and counter validity before retrying. |
| `chunk_limit` | Check `--cache-max-chunk-bytes` against gateway policy and the missing chunk size. |
| `null` | Check metadata health, retained inputs, cache placements and member logs. |

After `cache_write`, a node may have stored a shard even if every
acknowledgement was lost. Without a returned delete token the CLI
cannot safely remove it. `cleanup_unconfirmed_copies: 0` can therefore
coexist with an unreferenced shard. Leave it to reconciliation and
retry the same manifest once storage is healthy. Do not manually delete
the shard: a later fill may already have reused its key.

Retry the same manifest after correcting the cause. A new process checks
the whole prefix again, reuses recorded
placements and fills only gaps. A recorded but unreadable copy fails
verification; this command does not repair it.
After a cache member replacement, wait for the controller to finish
repair, then retry `verify`. A repaired group can reuse the original
placement if every current shard verifies. A membership change during
read-back invalidates that check.
For the last chunk of each input, verification checks the cluster state,
placement, group, bucket and retained version at one metadata read version. For
multipart objects it checks the final part's copy against the root
version binding. If that version disappears during read-back, the
entry does not count toward the checked prefix. Earlier chunks can
still be evicted independently.

The final check also applies to empty inputs. `fill` requires `Active`
even when all copies were already present. `verify` can finish in
`ReadOnly`. Neither mode credits an input if the cluster incarnation
changed since startup, even if the restored cluster is already active
and the same version and placement records exist. A prefix checked
before a restore is not evidence of coverage after recovery.
If a cache group closes or changes after the shard writes but before
publication, the stale writer cannot record a new placement or charge
usage. Retry after an active target is available. Check
`cleanup_unconfirmed_copies` for any outstanding cleanup after rejection.

For `error: "admission"`, `admission_reason` captures the decision when
the command stopped. It is `null` for other results. Run `admin
check-config` against the same cluster before retrying.

| `admission_reason` | What to check |
| --- | --- |
| `no_record`, `stale_record`, `warming_up` | Check leader health, publication age and clock synchronization. Wait for a fresh, fully evaluated record. |
| `tier_missing` | Compare `--tier` with the durable tiers in `check-config`. |
| `capacity_conflict`, `capacity_unverified` | Resolve the node capacity and shared file system findings in `check-config`. |
| `throttled`, `write_rejected`, `recovery_only` | Wait for recovery to normal or warning. Increasing the staging budget does not change the controller decision. |
| `cluster_inactive`, `unknown_state` | Inspect `admin status` and cluster compatibility before retrying. |

Stopping the command leaves evictable copies. There is no durable job,
pin or reservation. A successful pass verifies each entry at its own
check time, not simultaneous residency. Keep reading explicit versions.

## Durable migration

Use this when the authoritative placement should change. Check the active
policy with `admin tiering status` and verify access recording. On current
schemas the stored policy takes precedence over controller startup flags;
see [operations](operations.md) and [access recording](configuration.md).
Compare the promotion threshold and window with observed reuse, and
choose a demotion delay longer than routine pauses between bursts.

If a move is skipped because the source changed, inspect the current
placement before planning another move. A previous attempt may already
have switched the chunk while the old shards await reconciliation.
Those old shards do not establish which copy is authoritative. Do not
delete either copy manually.

Measure `arca_node_written_bytes_total{kind="migration"}` across all
nodes, including during idle periods. Confirm the destination placement
before timing reads there. The [T2 smoke run](../../benchmarks/reports/2026-12-14-tier-smoke.md)
recorded 192 MiB of migration payload after a repeated 1 MiB range pass
over 128 MiB of objects with EC 2+1. A high request count can represent
very little reuse of the rest of a generation.

## Range-heavy clients

A 64 KiB read inside a full 4 MiB chunk assembles 64 times the response
size; straddling two full chunks doubles that. Cache hits still assemble
whole chunks. Where the application controls layout, keep frequently read
records within chunk boundaries and combine adjacent requests when the
extra bytes returned are worth the reduction in work.

`--chunk-bytes` is a write-profile setting. Changing it does not rechunk
existing generations. Test a matching storage group and gateway profile
with fresh uploads. Smaller chunks can mean more metadata and shard
operations per object. Compare full reads and checkpoint PUTs as well as
range bytes before selecting a profile.

In a [six-cluster crossover](../../benchmarks/reports/2026-12-15-crossover.md),
1 MiB chunks reduced 64 KiB range GET p99 in all six comparisons, but
the median concurrent PUT p99 ratio was 0.67 in one execution order
and 1.88 in the other. A [repeat with more headroom](../../benchmarks/reports/2026-12-15-crossover.md#repeat-with-12-gib-per-node)
showed smaller median write differences, but individual ratios still
reached 2.30. Keep 4 MiB as the starting point for mixed loads.
If testing smaller chunks for a range-heavy workload, run both orders
and measure the write tail alongside the read improvement.
