# T3: 1 MiB versus 4 MiB reads on the same cluster

**Keep the 4 MiB default.** The 1 MiB layout reduced the 64 KiB range
GET p99 in every cluster. Concurrent PUT p99 moved in opposite directions
depending on which layout ran first. This experiment cannot establish
that the smaller layout protects other clients.

## Method

Use the same VM roles, binaries and storage profile as the
[4 MiB A/A control](2026-12-15-repeatability.md). Run the
[crossover](../range-ab.md#within-cluster-crossover) on six fresh clusters.
For each seed, run 4 then 1 MiB on one cluster and 1 then 4 MiB on the
next. Upload both source sets once, always 4 MiB first. Only the read
source changes; all measured PUTs use 4 MiB chunks and new keys. Each
period starts with standalone PUTs, then full reads, then range reads
alongside PUTs. The second period inherits the first period's writes
and memory state. No page-cache flush or physical media comparison.

All twelve periods completed, with 1,536 full GETs, 73,728 range GETs
and 6,144 measured PUTs in total. The live runner checked both gateways'
cumulative counters after each phase. The [saved summaries](../linux/results/t3-cross/)
contain client reports and phase deltas, not raw gateway scrapes.

## Results

Ratios are **1 MiB / 4 MiB**, independent of execution order. For p99
lower is better; for throughput higher is better. The last column instead
compares standalone PUT p99 **second / first**, exposing variation even
before the reads in each period.

| Seed | Order (MiB) | Full MiB/s ratio | Range GET p99 | Concurrent PUT p99 | Standalone PUT p99, second / first |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 4 → 1 | 0.878 | 0.820 | 0.673 | 0.906 |
| 1 | 1 → 4 | 0.945 | 0.773 | 1.922 | 1.811 |
| 2 | 4 → 1 | 0.990 | 0.686 | 0.520 | 0.961 |
| 2 | 1 → 4 | 1.021 | 0.673 | 0.686 | 0.410 |
| 3 | 4 → 1 | 0.988 | 0.673 | 1.268 | 3.347 |
| 3 | 1 → 4 | 1.053 | 0.743 | 1.885 | 0.906 |

Median ratios by order:

| Order | Logical amplification | Full MiB/s | Range GET p99 | Standalone PUT p99 | Concurrent PUT p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 → 1 | 0.257 | 0.988 | 0.686 | 0.961 | 0.673 |
| 1 → 4 | 0.257 | 1.021 | 0.743 | 1.104 | 1.885 |

The read benefit is consistent here, but the 1 MiB-first order exceeds
the previous 1.05 writer limit for both PUT measurements. The sample is
too small to separate period effects from background variation. Next
run two **identical** 4 MiB read periods on each fresh cluster with the
same source preparation and writer schedule. Compare the per-period
writer phase deltas with those above before attributing the change to
layout. A/A across fresh clusters alone cannot isolate within-run drift.

Recompute from `benchmarks/linux` with Bash:

```bash
python3 -I range_ab.py crossover-summary results/t3-cross/cross-{0..5}.json
```

## Repeat with 12 GiB per node

After the [same-layout control](2026-12-15-drift.md#repeat-with-headroom),
repeat the six-cluster schedule with `NODE_CAP=12884901888` instead of
6 GiB. Use the same binaries, workload and controller policy. All six
[controller logs and trial pairs](../linux/results/t3-cross/headroom/)
passed the normal-startup and replay checks. No controller recorded a
transition away from normal. Keep this schedule separate from the first.

All columns below use **1 MiB / 4 MiB** regardless of order.

| Seed | Order (MiB) | Full MiB/s | Range GET p99 | Standalone PUT p99 | Concurrent PUT p99 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 4 → 1 | 0.975 | 0.700 | 1.000 | 1.546 |
| 1 | 1 → 4 | 1.052 | 0.804 | 1.104 | 0.700 |
| 2 | 4 → 1 | 1.039 | 0.647 | 0.610 | 0.888 |
| 2 | 1 → 4 | 1.028 | 0.700 | 0.942 | 2.297 |
| 3 | 4 → 1 | 0.923 | 0.647 | 1.082 | 0.686 |
| 3 | 1 → 4 | 1.033 | 0.773 | 0.673 | 1.040 |
| Median | 4 → 1 | 0.975 | 0.647 | 1.000 | 0.888 |
| Median | 1 → 4 | 1.033 | 0.773 | 0.942 | 1.040 |

Both orders meet the earlier median screens, including an amplification
ratio of 0.257. Range latency improved in all six comparisons. The write
tail remains uncertain: two concurrent PUT ratios exceed 1.5, while
the identical-layout control also varied substantially. Normal admission
does not establish that layout caused those outliers. Keep 4 MiB as the
default and test smaller chunks on representative range-heavy traces
with a separate foreground workload.

```bash
python3 -I range_ab.py crossover-summary --require-normal results/t3-cross/headroom/cross-{0..5}.json
```
