# T3: change the source layout while keeping checkpoint writes at 4 MiB

2026-12-14 · server and arcabench `615e4204`, harness `6add14f4`.
The [first comparison](2026-12-14-range-ab.md) changed chunk size for
both readers' source objects and unrelated writes. This follow-up tests
whether smaller source chunks alone meet the same interference limits.

## Method

Three QEMU guests with Ubuntu 26.04.1 LTS, kernel 7.0.0-44-generic,
each reporting AMD Ryzen 7 PRO 4750GE, four vCPUs, one thread per core
and 7,935 MiB RAM. Virtio networking. All storage processes shared one
ext4 filesystem on a QEMU HARDDISK. Power settings unknown. No CPU
pinning, explicit cache flush or warm-up. The 128 MiB source set fits
in memory. This is a test of distributed software paths on virtual
devices, not a measurement of cold physical media.

Build with Rust 1.99.1:

```sh
cargo build --locked --release -j 3 -p arca-lake -p arca-lake-arcabench \
  --features arca-lake/fdb --bin arca-lake --bin arcabench
```

Use the [fixed writer commands and schedule](../range-ab.md#fixed-writer-follow-up).
A ran private single-process FoundationDB 7.3.77, the controller and
three storage processes in one EC 2+1 group. B ran two anonymous
gateways. Only the source uploader's chunk limit changed. C ran the
clients (Python 3.14.4); gateway metrics were forwarded separately.
Use a fresh cluster per trial, three matched seeds and alternating
order. Compare medians of **paired ratios**, not pooled latencies.
The earlier run used fewer writes, shorter traces and one gateway;
compare arms within this run, not absolute timings across runs.

## Results

All six [original reports](../linux/results/t3-fixed/) passed the
measurement checks. The clients verified 36,864 range GETs and 768 full
GETs. Across 3,072 measured PUTs, the measured gateway recorded exactly
two placements and one commit per PUT in every burst. Range p99 includes
the portion after the writer finished: the processes overlapped for
16.85–27.57 seconds of 50.15–77.73 seconds of range traffic.

| Trial | Source MiB/chunk | Assembled / streamed | Full MiB/s | PUT alone p99 ms | PUT with reads p99 ms | Range p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 4 | 80.39 | 364.0 | 57.0 | 214.8 | 19.2 |
| 1 | 1 | 20.64 | 381.5 | 89.9 | 172.8 | 13.4 |
| 2 | 1 | 20.66 | 367.6 | 156.5 | 89.9 | 13.4 |
| 3 | 4 | 80.39 | 371.4 | 54.8 | 294.9 | 20.0 |
| 4 | 4 | 80.22 | 347.6 | 59.3 | 198.5 | 18.8 |
| 5 | 1 | 20.66 | 329.8 | 89.9 | 325.6 | 14.5 |

Recompute from `benchmarks/linux/` in Bash:

```bash
python3 -I range_ab.py compare results/t3-fixed/fixed-{0..5}.json
```

| 1 MiB / 4 MiB | Median paired ratio | Required | Decision |
| --- | ---: | ---: | --- |
| Logical amplification | 0.257 | ≤0.50 | Pass |
| Full GET throughput | 0.990 | ≥0.95 | Pass |
| PUT p99 alone | 1.577 | ≤1.05 | Fail |
| PUT p99 with reads | 0.804 | ≤1.05 | Pass |
| Range GET p99 | 0.700 | Descriptive | — |

## What the PUT timers show

Mean milliseconds per observation, computed as the phase's seconds
delta × 1,000 divided by its count. Each burst had 512 `shard_write`
observations and 256 each for `append` and `commit`. Placement time
includes pipeline waits; commit includes the commit queue. These are
not independent device or FoundationDB timings.

| Trial | Placement alone | Append alone | Commit alone | Placement with reads | Append with reads | Commit with reads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 18.49 | 3.00 | 3.19 | 44.00 | 10.90 | 11.91 |
| 1 | 22.33 | 4.02 | 4.20 | 30.81 | 7.17 | 6.81 |
| 2 | 28.83 | 5.80 | 6.03 | 25.95 | 5.07 | 5.54 |
| 3 | 18.46 | 3.19 | 3.33 | 43.01 | 11.14 | 12.04 |
| 4 | 19.50 | 3.32 | 3.48 | 33.04 | 7.85 | 8.16 |
| 5 | 23.23 | 4.09 | 4.29 | 34.22 | 6.54 | 6.19 |

## Decision

**Keep the 4 MiB default.** Smaller source chunks cut assembly by 74.3%.
Concurrent PUT p99 passed on the median, but the ratios were 0.80, 0.30
and 1.64. The last pair regressed. More importantly, the standalone PUT
control missed the limit in all three pairs (1.58, 2.86, 1.52). Placement,
append and commit were already slower on average in each candidate control
before any GETs ran. Read contention cannot explain that difference.

The control followed source upload on a fresh cluster. Source setup
work differed (128 versus 32 chunks), and background activity was not
controlled. The data cannot distinguish residual setup work from other
run-to-run variation or attribute the tail to one phase. For the next
comparison, populate **both** layouts on every cluster in identical order,
establish a quiet baseline, then alternate the selected read set. This
keeps the initial write and metadata workload equal as well as the
checkpoint profile. Retain both PUT gates.
