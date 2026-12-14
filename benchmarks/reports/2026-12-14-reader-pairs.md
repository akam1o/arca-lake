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
