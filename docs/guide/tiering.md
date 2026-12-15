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

## Durable migration

Use this when the authoritative placement should change. Check the active
policy with `admin tiering status` and verify access recording. On current
schemas the stored policy takes precedence over controller startup flags;
see [operations](operations.md) and [access recording](configuration.md).
Compare the promotion threshold and window with observed reuse, and
choose a demotion delay longer than routine pauses between bursts.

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
