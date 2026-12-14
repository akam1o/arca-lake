# T3: range reads after equal source preparation

2026-12-14 · arca-lake and arcabench `0b2cf6e0`, harness `77f7e0b1`.
The [fixed-writer experiment](2026-12-14-fixed-writer.md) observed a
standalone PUT difference **before reads began**. Here every fresh
cluster receives both layouts in the same order. Only the read set
changes within each matched pair.

## Method

Three Ubuntu 26.04.1 LTS QEMU guests (kernel 7.0.0-44-generic) reporting
AMD Ryzen 7 PRO 4750GE, four vCPUs, one thread per core and 7,935 MiB RAM
each. Virtio networking, storage on one virtual QEMU HARDDISK with ext4.
No CPU pinning or page-cache flush; power settings unknown. A hosted
private single-process FoundationDB 7.3.77, controller and three storage
processes (EC 2+1). B ran two anonymous gateways and C ran arcabench
and Python 3.14.4. Metrics were forwarded separately from S3 traffic.

Build with Rust 1.99.1:

```sh
cargo build --locked --release -j 3 -p arca-lake -p arca-lake-arcabench \
  --features arca-lake/fdb --bin arca-lake --bin arcabench
```

Follow the [equal setup commands](../range-ab.md#equal-source-setup).
Upload 16 × 8 MiB per layout, then check three samples on both gateways
for idle PUTs, initial placement counts and zero streamed GET bytes.
No warm-up reads. The control writes 256 × 8 MiB before any GET; the
paired burst writes the same amount alongside 6,144 verified ranges.
All measured writes use 4 MiB chunks. Apply the same median paired-ratio
limits as in the previous experiment. The two source sets together fit
in memory; this is not a cold-device or heterogeneous storage test.

## Results

All [six trials](../linux/results/t3-equal/) observed 32 and 128 initial
placements respectively on all three samples. In total, 36,864 verified
range reads, 768 verified full reads and 3,072 measured PUTs completed.
Range p99 includes requests after the writer stopped: the clients
overlapped for 25.28–30.21 s in range passes lasting 47.88–75.36 s.

| Trial | Read chunk MiB | Assembled / streamed | Full MiB/s | PUT alone p99 ms | PUT with reads p99 ms | Range p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 4 | 80.39 | 380.5 | 111.3 | 228.0 | 18.1 |
| 1 | 1 | 20.64 | 398.2 | 111.8 | 210.6 | 12.2 |
| 2 | 1 | 20.66 | 372.7 | 159.6 | 396.9 | 14.0 |
| 3 | 4 | 80.39 | 353.8 | 109.6 | 246.8 | 18.8 |
| 4 | 4 | 80.22 | 350.6 | 81.4 | 283.5 | 19.6 |
| 5 | 1 | 20.66 | 373.7 | 159.6 | 283.5 | 12.4 |

Reproduce the comparison from `benchmarks/linux/` in Bash:

```bash
python3 -I range_ab.py compare results/t3-equal/equal-{0..5}.json
```

| 1 MiB / 4 MiB | Median paired ratio | Required | Decision |
| --- | ---: | ---: | --- |
| Logical amplification | 0.257 | ≤0.50 | Pass |
| Full GET throughput | 1.053 | ≥0.95 | Pass |
| PUT p99 alone | 1.457 | ≤1.05 | Fail |
| PUT p99 with reads | 1.000 | ≤1.05 | Pass |
| Range GET p99 | 0.673 | Descriptive | — |

## Pre-GET variation

Reanalyzing the same six trials, without a new cluster run:

```bash
python3 -I range_ab.py control-spread results/t3-equal/equal-{0..5}.json
```

Larger / smaller within each seed pair, using only the standalone PUT
burst. Elapsed time and p99 come from the client; each gateway mean is
the phase's elapsed sum divided by its observation count.

| Trials | Client elapsed | PUT p99 | Placement mean | Append mean | Commit mean | Total PUT mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0/1 | 1.014 | 1.004 | 1.000 | 1.013 | 1.032 | 1.015 |
| 2/3 | 1.514 | 1.457 | 1.603 | 2.064 | 1.967 | 1.558 |
| 4/5 | 1.597 | 1.961 | 1.705 | 2.176 | 2.116 | 1.647 |

Trials 2 and 5 were slower than their partners across **all four**
gateway means. Even though no append or commit crossed 50 ms, their
means approximately doubled. Checking only the slow placement count
misses this broader shift. The phase timers can overlap, so these ratios
cannot apportion the slowdown or identify a device. The pre-read
controls do not measure repeatability of the later GET workload.

## Scheduled order

`python3 -I range_ab.py order-ratios results/t3-equal/equal-{0..5}.json`
reports the **second trial divided by the first** rather than sorting by
layout or by magnitude. These are the same archived fresh-cluster trials.

| Trials | Layout MiB | PUT alone p99 | Full MiB/s | PUT with reads p99 | Range p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| 0 → 1 | 4 → 1 | 1.0039 | 1.0464 | 0.9238 | 0.6730 |
| 2 → 3 | 1 → 4 | 0.6864 | 0.9493 | 0.6217 | 1.3459 |
| 4 → 5 | 4 → 1 | 1.9607 | 1.0661 | 1.0000 | 0.6342 |

The two 4 → 1 pairs show very different standalone PUT drift before any
GET, despite both showing lower range p99 in the second trial. The only
reversed pair also uses a different seed. These observations cannot
separate order from seed or cluster effects.

## Interpretation

The smaller layout reduced assembled bytes by 74.3% and range p99 by
32.7% on the median pair. Concurrent PUT p99 ratios were 0.92, 1.61 and
1.00. The median passed, but it hides one large regression.

The standalone control still failed. In trials 2 and 5 the gateway
observed respectively 52 and 48 of 512 placement operations above 50 ms,
versus 17 and 1 in their controls (3 and 4). No standalone append or
commit exceeded 50 ms in any trial. These timers include queueing and
do not identify a failing device. Both source layouts had already been
written, **and the selected source had not yet been read**. The
standalone difference cannot be attributed to the later read selection.
Three pairs do not explain the variation between fresh clusters.

Keep the 4 MiB default. Before considering another profile change,
measure repeatability with identical read sets and use a within-cluster
crossover with independent writer keys. Keep the original control and
interference limits; do not discard slow trials to pass them.
