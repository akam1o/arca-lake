# T3: range amplification versus full reads and writes

Test the [T2 decision criteria](reports/2026-12-14-tier-smoke.md#operator-takeaway-and-next-experiment)
on a disposable single-tier cluster. This is a fixed-size regression
experiment, not a capacity test. It writes **272 × 8 MiB** per trial;
use a fresh namespace and sufficient free space. No automatic cleanup.

Use the [Linux setup](tier-replay.md#three-mode-comparison) for single
mode with default controller and gateway extra arguments (both empty).
Set `CHUNK` in bytes for **each new setup** according to the schedule.
This sets both group and gateway profiles. Keep K=2, M=1, SMALL=0 and
three storage nodes. Run only the client on a third Linux guest.

| Trial index | CHUNK | Seed |
| --- | ---: | ---: |
| 0 | 4194304 | 1 |
| 1 | 1048576 | 1 |
| 2 | 1048576 | 2 |
| 3 | 4194304 | 2 |
| 4 | 4194304 | 3 |
| 5 | 1048576 | 3 |

On the client, set `S3` to the gateway and `METRICS` to its forwarded
metrics URL. For each `i` after setup, run:

```bash
python3 -I benchmarks/linux/range_ab.py trial --index "$i" --prefix "t3-$i" \
  --endpoint "$S3" --metrics "$METRICS" > "trial-$i.json"
```

The prefix names three disposable buckets. A reused prefix can overwrite
data. Tear down each trial's cluster before the next. After all six:

```bash
python3 -I benchmarks/linux/range_ab.py compare trial-{0..5}.json
```

Each trial uploads 16 source objects and measures:

1. 128 independent PUTs without readers.
2. Eight full sequential passes (128 verified GETs, one client).
3. 1,536 verified 64 KiB random reads alongside another 128 PUTs in a
   separate bucket. Every fourth request crosses the shared 4 MiB
   boundary. The rest use uniform offsets, which may also cross a
   boundary. The GET client process must overlap at least 95% of the
   writer's measured time. This checks client overlap, not server timing.

Clients use concurrency one. Trials reject retries, client saturation
flags, incomplete transfers and logical-byte counts inconsistent with
the expected chunk geometry. Compare only successful original reports.
Within each pair check identical traces; summarize by median of the three
1 MiB / 4 MiB ratios, **not** pooled percentiles. Require amplification
≤0.50, full GET MiB/s ≥0.95, and both standalone and paired PUT p99
≤1.05. Range p99 is descriptive. Treat a near-threshold result cautiously:
128 writes give few tail samples. Do not infer performance on different
media or a production recommendation from this test alone.
