# T2: where repeated GET bytes come from

2026-12-14 · arca-lake and arcabench `19017e33`, harness `105649a9`.
This smoke test checks routing and accounting before choosing a
[T3](../../docs/roadmap/tiering-implementation.md) experiment.

## Observations

All 384 GETs verified; all 48 concurrent checkpoint PUTs completed.
The two passes had matching trace hashes across modes and with and
without PUTs. The byte counts below held both with and without PUTs.
All units are MiB per pass. Migration is the sum of node payload
counters; GET counts are logical bytes assembled at the gateway.

| Trace | Streamed | First pass, durable (all modes) | Repeat, single or migration, durable | Repeat, cache (durable / cache) | Cache usage increase on first pass | Migration writes on repeat |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 × 64 KiB ranges | 1 | 64 | 64 | 0 / 64 | 128 | 192 |
| 16 × 8 MiB objects | 128 | 128 | 128 | 0 / 128 | 256 | 192 |

No cache admission was rejected. Cache usage reached 768 MiB. Migration
writes were zero on each first pass. The second-pass writes match moving
all 16 objects with EC 2+1, even for the range trace. That window includes
three seconds after the clients finish; it does not establish that the
second GETs were served from the destination tier.

Observed GET p99 in ms (first / repeat; rounded to tenths):

| Trace | Single | Cache | Migration |
| --- | ---: | ---: | ---: |
| Ranges | 7.9 / 8.4 | 10.6 / 9.0 | 7.7 / 8.6 |
| Ranges + PUT | 19.8 / 22.0 | 21.2 / 18.5 | 19.2 / 15.2 |
| Objects | 20.3 / 19.3 | 31.2 / 21.6 | 18.7 / 20.0 |
| Objects + PUT | 28.6 / 30.9 | 49.5 / 33.8 | 32.6 / 31.6 |

Concurrent PUT p99 ranged from 53.3 to 89.9 ms. With only 16 GETs and
four PUTs per paired phase these tail samples are effectively maxima.
The clients overlapped for 0.22–0.37 s. This run cannot rank policies
by latency or isolate the cost to a writer without a PUT-only control.

## Method and limits

Three Ubuntu 26.04.1 LTS QEMU guests (kernel 7.0.0-44-generic), each
reporting Ryzen 7 PRO 4750GE, four vCPUs, one thread per core and
8,126,444 KiB RAM. Virtual networking (virtio); storage processes shared
one ext4 filesystem on a QEMU HARDDISK. Device labels did not change the
medium. Power settings unknown. Rust 1.99.1, locked release builds,
FoundationDB 7.3.77, Python 3.14.4.

Follow the [three-mode setup](../tier-replay.md#three-mode-comparison)
in table order. A ran private single-process FDB, controller and storage;
B ran one anonymous gateway. Cache had two 2 GiB nodes, replication 2,
admission on first miss and no eviction budget. The hot durable group
had three additional 6 GiB nodes. Use a fresh cluster per mode. On the
third guest, with `S3` pointing to B and forwarded metrics URLs in
`METRICS`, `CONTROLLER` and `NODES` (Bash array, all nodes), run:

```bash
args=(--mode "$mode" --metrics "$METRICS" --controller "$CONTROLLER" --settle-secs 3)
for url in "${NODES[@]}"; do args+=(--node "$url"); done
bench() {
  target/release/arcabench --endpoint "$S3" --bucket-prefix "$1" --workload "$2" \
    --concurrency 1 --size 8388608 --seed 1 --objects 16
}
for trial in ranges shards rangesput shardsput; do
  prefix=t2a$trial
  bench "$prefix" create-buckets
  bench "$prefix" put
  cp_args=()
  if [[ $trial == *put ]]; then
    bench "$prefix-ck" create-buckets
    cp_args=(--checkpoint-prefix "$prefix-ck")
  fi
  python3 -I benchmarks/linux/tier_replay.py --endpoint "$S3" --bucket-prefix "$prefix" \
    --trace "${trial%put}" "${args[@]}" "${cp_args[@]}" > "$mode-$trial.jsonl"
done
```

[Raw phase reports](../linux/results/t2-smoke/) include both client
histograms' percentiles and counter deltas. One run, no warm-up GETs,
fresh keys but cumulative cache occupancy. No core pinning or page-cache
flush; offline tests shared the client guest during part of the run.
These are not physical I/O, heterogeneous media or GPU measurements.

## Operator takeaway and next experiment

For repeated reads of the same chunks, inspect **durable bytes on repeat**
to check offload. A warm cache eliminated them here but left the range
assembly ratio at 64×. For sparse scans, account for both cache replicas
before admitting on first miss. Test `--cache-admit-after-misses 2`
against 1 if most chunks are touched once: the second miss may still
read durable data, so include a third pass. For promotion, compare
migration bytes with subsequent reuse of the **whole generation**.
Two small reads alone do not demonstrate a benefit from moving it.

First test smaller chunks on a fresh cluster with identical range offsets.
Target at least a 50% reduction in assembled bytes with no more than 5%
regression in full-object throughput or unrelated PUT p99. Include
boundary-crossing ranges, PUT-only controls and repeated independent
trials with enough samples for tail estimates before recommending a change.
