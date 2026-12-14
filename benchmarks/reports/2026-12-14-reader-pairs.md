# T2: ordered reader timing on loopback

2026-12-14 · release `arcabench` at `3122298a`, memory gateway at
`0b2cf6e0`, same four-vCPU Linux VM. The question here is how much
enabling `--batch-reads 4` changes client elapsed time in a short run.
There is no durable tier or disk cache in this experiment.

## Method

On an isolated memory gateway, use a fresh disposable prefix. The first
two commands create one bucket and populate 33 objects; the paired
runner only reads. The measured run used the default prefix `bench`.

```bash
target/release/arcabench --endpoint "$S3" --bucket-prefix bench \
  --workload create-buckets --objects 33 --size 262144 --seed 1 --concurrency 4
target/release/arcabench --endpoint "$S3" --bucket-prefix bench \
  --workload put --objects 33 --size 262144 --seed 1 --concurrency 4
python3 -I benchmarks/linux/reader_pairs.py --endpoint "$S3" --bucket-prefix bench
```

Each client reads all 33 keys 31 times, in strides of 17 modulo 33.
Full reads precede the 64 KiB range series (offset 4,113). A timed
client sees 256 batches including a final three-row batch, hence 255
waits. Four workers submit requests without a batch barrier. Each pair
starts two new clients, plain then timed in odd pairs, timed then plain
in even pairs. There is no warmup or discarded pair.

## Results

All 24,552 GETs verified without retries. Ratios are timed / plain
`measured_s` within each pair. Times below are medians across the six
timed clients, including the median of their individual wait p99s,
not a pooled latency distribution.

| Read | Elapsed ratios in pair order | Median ratio | First batch (ms) | Total subsequent wait (ms) | Wait p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| 256 KiB full | 1.017, 0.895, 0.966, 0.978, 1.062, 1.059 | 0.998 | 1.919 | 204.703 | 1.730 |
| 64 KiB range | 0.948, 1.029, 0.905, 0.992, 0.968, 0.968 | 0.968 | 1.128 | 127.886 | 1.044 |

Both series have ratios on either side of one. These short runs cannot
resolve a small instrumentation cost or establish a speedup. A reader
here consumes ready batches immediately: the waits include client
verification but no decode, training, or GPU work.

## Repeat with client checks (2026-12-15 JST)

With the same binaries and a fresh memory gateway, all 24,552 GETs
passed the additional client configuration, payload and throughput
checks with no retries. The checks run after each client exits.

| Read | Elapsed ratios in pair order | Median ratio | First batch (ms) | Total subsequent wait (ms) | Wait p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| 256 KiB full | 1.054, 1.136, 0.933, 1.113, 1.156, 1.146 | 1.125 | 1.634 | 186.941 | 1.676 |
| 64 KiB range | 0.939, 1.016, 1.077, 0.940, 0.794, 1.024 | 0.978 | 1.065 | 105.657 | 0.848 |

Five of six full-read pairs were slower with timing enabled. The shift
from 0.998 to 1.125 across runs rules out treating the earlier median
as evidence of negligible overhead. Keep timing enabled on both sides
of a tier comparison.

## Batch size sensitivity

A separate run used the same binaries and setup, with one fresh memory
gateway shared across four invocations. After populating the objects:

```bash
for n in 1 4 16 64; do
  python3 -I benchmarks/linux/reader_pairs.py --endpoint "$S3" \
    --bucket-prefix bench --batch-reads "$n"
done
```

All 98,208 GETs verified without retries. Both trace hashes stayed
constant across sizes. Each row summarizes six pairs as above; the wait
count is per timed client. The worker count stayed at four.

| Read | GETs/batch | Waits | Elapsed ratio | First batch (ms) | Subsequent wait total (ms) | Wait p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 1 | 1,022 | 0.991 | 1.61 | 190.47 | 1.08 |
| Full | 4 | 255 | 0.992 | 1.82 | 199.37 | 1.66 |
| Full | 16 | 63 | 0.945 | 5.00 | 187.43 | 4.20 |
| Full | 64 | 15 | 1.039 | 14.57 | 181.50 | 13.92 |
| Range | 1 | 1,022 | 0.970 | 1.02 | 123.26 | 0.59 |
| Range | 4 | 255 | 1.003 | 1.18 | 128.10 | 1.03 |
| Range | 16 | 63 | 1.002 | 3.05 | 122.68 | 2.50 |
| Range | 64 | 15 | 1.036 | 9.36 | 118.56 | 8.96 |

Larger batches delay first readiness and leave fewer waits to sample.
At 64 GETs per batch each p99 describes just 15 waits. A lower subsequent
wait total alone can reflect more time in the first batch. Keep batch
size fixed when comparing tiers. The fixed sweep order and loopback
backend limit conclusions about throughput or real training stalls.
