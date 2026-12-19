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
3. 3,072 verified 64 KiB random reads alongside another 128 PUTs in a
   separate bucket. Every fourth request crosses the shared 4 MiB
   boundary. The rest use uniform offsets, which may also cross a
   boundary. The GET client process must overlap at least 95% of the
   writer's measured time. This checks client overlap, not server timing.

Clients use concurrency one with no warmup. Check that peak in-flight
requests equal one and that both the measured and whole-run request
and HTTP attempt counts match the scheduled operation count. This also
applies to the live source uploads. Trials reject retries, client saturation
flags, incomplete transfers and logical-byte counts inconsistent with
the expected chunk geometry. Compare only successful original reports.
Within each pair check identical traces; summarize by median of the three
1 MiB / 4 MiB ratios, **not** pooled percentiles. Require amplification
≤0.50, full GET MiB/s ≥0.95, and both standalone and paired PUT p99
≤1.05. Range p99 is descriptive. Treat a near-threshold result cautiously:
128 writes give few tail samples. Do not infer performance on different
media or a production recommendation from this test alone.

## Fixed writer follow-up

To isolate source layout, keep **both** gateways on B throughout every
trial. Set `GATEWAYS=2`, `CHUNK=4194304` and set `GW1_CHUNK` to the
scheduled value in the table above. Gateway 1 (port 9001) only uploads
the source objects. Gateway 0 (port 9000, metrics 9500) serves all GETs
and writes the control and paired objects at 4 MiB. The two gateways
share the same durable group, EC shape, tier and metadata. Only the
maximum chunk length used to split the source uploads changes.

```bash
python3 -I benchmarks/linux/range_ab.py trial --index "$i" --prefix "fixed-$i" \
  --endpoint "$S3" --metrics "$METRICS" --source-endpoint "$SOURCE_S3" > "fixed-$i.json"
python3 -I benchmarks/linux/range_ab.py compare fixed-{0..5}.json  # after all six
```

Each trial now writes **528 × 8 MiB**: 16 sources and two bursts of 256
writes. Use 6,144 range reads to cover the longer burst. Keep all other
gates, including 95% client overlap and the same median ratio limits.
Do not mix protocols. Compare the two arms within this experiment.

`control_phases` and `paired_phases` contain deltas of gateway PUT
histogram counts, seconds and observations above 50 ms. Each burst must
show two shard placements per object, one commit and one successful PUT.
`shard_write` covers pipelined placement until collection, `append`
measures manifest batches and `commit` measures publication. These timers
can overlap; do not add them or infer a request p99 from them. No other
writes may reach the measured gateway.

## Equal source setup

To remove differences in preparation before the standalone PUT control,
use fresh clusters with `GATEWAYS=2 CHUNK=4194304 GW1_CHUNK=1048576`
**for every index**. Forward both gateway metrics (9500 and 9501).
Supply the second URL to enable this protocol:

```bash
python3 -I benchmarks/linux/range_ab.py trial --index "$i" --prefix "equal-$i" \
  --endpoint "$S3" --metrics "$METRICS" --source-endpoint "$SOURCE_S3" \
  --source-metrics "$SOURCE_METRICS" > "equal-$i.json"
python3 -I benchmarks/linux/range_ab.py compare equal-{0..5}.json  # after all six
```

Upload the same 16 objects first at 4 MiB via gateway 0 and then at
1 MiB via gateway 1. Total per trial: 544 × 8 MiB. Before sampling,
check both upload reports against the scheduled seed, object count,
fixed size, sequential keys, single bucket, endpoint and concurrency.
This includes the unused layout, whose contents no GET will verify.
The upload reports are not archived. Keep reader timing disabled on
all T3 GETs so the comparison uses the same client instrumentation.
Require three
gateway samples a second apart with 16 completed PUTs each, respectively
32 and 128 chunk placements, 16 commits, no PUT in flight, no assembled
or streamed GET bytes and no cache admission rejections. Recheck both
gateways' cumulative counts after the standalone PUTs and each GET phase.
Also check S3 request counters in those same scrapes. Successful
`PutObject` counts must match completed writes. Successful `GetObject`
counts on gateway 0 must progress from zero to 128 to 6,272; gateway 1
must stay at zero. Reject any 3xx, 4xx or 5xx for either operation,
including requests that contributed no body bytes. These sparse counters
appear only after the first request of an operation and status class.
Only gateway 0 should see further activity. These live checks can detect
traffic outside the phase windows; archived deltas alone cannot.
This checks gateway activity, not device or controller quiescence.
Only the source bucket selected for GETs varies within each pair.
Keep the fixed-writer traffic, order and acceptance limits above.

`compare` also regenerates each scheduled trace from its seed and checks
the archived hash, byte counts, chunk geometry, client settings, verified
operations, writer counts and overlap before computing ratios. A matching
pair of incorrect hashes is rejected. For each single-worker client,
the summed request latency must fit the measured duration and the
nearest-rank p50, p95, p99 and p99.9 bounds, allowing for the 2%
histogram buckets and maximum cap. At 16 source PUTs the p99 must
equal the maximum. These consistency checks cannot
establish the origin of a file or detect every change to a summary.

Use `python3 -I benchmarks/linux/range_ab.py control-spread equal-{0..5}.json`
to isolate variation **before the first GET**. This also accepts the six
A/A files below. It checks the full schedule, then uses only standalone
PUTs. Each number is the larger divided by the smaller within the pair.
Phase means use the gateway's sum divided by that phase's own count,
not the client operation count.
See the [archived comparison](reports/2026-12-14-equal-setup.md#pre-get-variation).

Use `python3 -I benchmarks/linux/range_ab.py order-ratios equal-{0..5}.json`
to retain direction across the standalone control, GETs and paired PUTs.
For each scheduled pair the denominator is the first trial, even when
the 1 MiB layout ran first. The same command accepts `repeat-{6..11}.json`
to show signed direction of drift under identical layouts. Inspect pairs
separately; these ratios do not replace the candidate/baseline limits.

## Repeatability control

Before attributing PUT variation to read layout, repeat the equal-source
protocol with **indices 6–11**. Each trial prepares both layouts but
reads only the 4 MiB source. Pairs (6,7), (8,9), (10,11) use seeds
1, 2, 3 respectively. Use fresh clusters and independent writer keys as
above. Collect all six trials, including slow ones.

```bash
python3 -I benchmarks/linux/range_ab.py trial --index "$i" --prefix "repeat-$i" \
  --endpoint "$S3" --metrics "$METRICS" --source-endpoint "$SOURCE_S3" \
  --source-metrics "$SOURCE_METRICS" > "repeat-$i.json"
python3 -I benchmarks/linux/range_ab.py repeatability repeat-{6..11}.json
```

The diagnostic reports each pair's larger value divided by its smaller
value, and the median of those three ratios. A ratio of 1 means identical
measurements. Opposite shifts cannot cancel. This measures variation
between fresh clusters under one layout; it cannot qualify a candidate.
`compare` rejects A/A indices and the A/B acceptance limits still apply.

## Within-cluster crossover

`python3 -I benchmarks/linux/range_ab.py crossover-plan` prints a schedule
and byte budgets without contacting a cluster. For each seed, plan two
fresh clusters: one reads 4 then 1 MiB, the other 1 then 4 MiB. Prepare
both sources once in the same order on each cluster. Each period uses a
distinct standalone and concurrent writer prefix at 4 MiB, with the same
control → full GET → range GET + PUT sequence. Both trace hashes must
match across all four periods for a seed. Byte budgets are logical:
1,408 MiB streamed per period, 4,352 then 8,448 MiB cumulative PUTs
per cluster, before protection and storage overhead.

The second period inherits the first period's writes and cache state.
Keep the two orders visible: compare the 1/4 MiB ratio within each
cluster and report standalone PUT drift by period. Do not pool periods
as independent fresh trials. A reversal by order suggests carryover or
time drift; identical hashes alone do not rule either out.

Use the [equal source setup](#equal-source-setup) for **each** cluster
index `i` from 0 to 5 in order. Confirm headroom for **8,448 MiB** of
logical writes per cluster plus protection and storage overhead. The
`crossover` command creates six buckets and executes both periods without
restarting gateways. Use a fresh cluster even when retrying a failed run.
The caller tears down the cluster after each invocation.

```bash
python3 -I benchmarks/linux/range_ab.py crossover --cluster "$i" \
  --endpoint "$S3" --metrics "$METRICS" --source-endpoint "$SOURCE_S3" \
  --source-metrics "$SOURCE_METRICS" > "cross-$i.json"
# After all six clusters:
python3 -I benchmarks/linux/range_ab.py crossover-summary cross-{0..5}.json
```

Each output file contains two periods. The live checks carry forward
absolute gateway counts and bytes across the period boundary. The offline
summary validates each archived period against the schedule and trace
geometry. It reports the **1 MiB / 4 MiB** ratios separately for every
cluster and the standalone PUT p99 **second / first** ratio regardless of
layout. It does not accept the independent A/B or A/A trial files.

### Within-cluster drift control

Repeat the crossover setup with one fresh cluster for each index `i`
from 0 to 2. Keep the same two uploads and four distinct writer buckets,
but read the **same 4 MiB source** in both periods. Seeds are 1, 2 and 3.
The same 8,448 MiB logical write budget and teardown rules apply.

```bash
python3 -I benchmarks/linux/range_ab.py drift --cluster "$i" \
  --endpoint "$S3" --metrics "$METRICS" --source-endpoint "$SOURCE_S3" \
  --source-metrics "$SOURCE_METRICS" > "drift-$i.json"
python3 -I benchmarks/linux/range_ab.py drift-summary drift-{0..2}.json
```

The report retains the direction of **second / first** and lists PUT
phase means in period order. These timers can overlap. This control
includes reuse of the first period's input, so it cannot by itself
distinguish memory effects from elapsed time or background work.

The [first drift schedule](reports/2026-12-15-drift.md) stopped on
incomplete PUTs. Preserve stderr for refused runs. For fixed-writer
client failures the runner includes before/after gateway pressure
samples when available. Counters are cumulative; compare their deltas.
Admission state and record age are instantaneous and can miss a
transition. A failed pair is not timing evidence.

Before teardown, including after a failed client, use the same harness
environment to save the controller's admission transitions:

```bash
bash benchmarks/linux/bench-cluster.sh admission-log > "admission-$i.txt"
```

The log covers the current controller process. Capture it before any
controller restart. The controller can throttle on projected time to full
even when the node has not refused any shard writes.

For the [headroom repeat](reports/2026-12-15-drift.md#repeat-with-headroom)
set `NODE_CAP=12884901888` before each setup. Save each log beside the
matching JSON file. Pass `--require-normal` to `drift-summary` or
`crossover-summary` to require exactly one normal startup for the default
tier per log, in increasing timestamp order. This assumes sequential
clusters on one controller host. The check cannot detect a truncated
log that retains only the startup event. Retain the original output and
do not substitute a successful retry for a failed trial.

### Rehearse the counter checks

From `benchmarks/linux/`, replay the six saved equal-source A/B summaries
in both planned orders, without starting clients or contacting gateways:

```bash
python3 -I range_ab.py crossover-rehearsal results/t3-equal/equal-{0..5}.json
```

Start each simulated cluster with the two uploads. Add the archived
PUT phase counts and GET byte deltas after each control, full and range
step. Check the cumulative totals against the trace geometry at all 36
boundaries. Carry counters into period two without repeating the uploads.
Use the archived clients' whole-run HTTP attempts as simulated successful
requests, after checking that no retries or failures occurred. These are
not historical gateway status samples. Starting with 16 source PUTs,
check the writer against these cumulative counts in either order:

| Period | After control (PUT / GET) | After full | After range |
| --- | ---: | ---: | ---: |
| 1 | 272 / 0 | 272 / 128 | 528 / 6,272 |
| 2 | 784 / 6,272 | 784 / 6,400 | 1,040 / 12,544 |

The writer ends with 1,040 PUTs, 2,080 placements and 2,952,790,016
streamed bytes. The other gateway stays at 16 PUTs and 128 placements.

| Seed | Final durable bytes, 4 then 1 MiB | Final durable bytes, 1 then 4 MiB |
| ---: | ---: | ---: |
| 1 | 42,826,989,568 | 42,826,989,568 |
| 2 | 42,833,281,024 | 42,833,281,024 |
| 3 | 42,766,172,160 | 42,766,172,160 |

The same deltas are reused in reverse order. Matching final totals check
the accounting only; they say nothing about latency or carryover.
