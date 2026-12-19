# T8: stopping a versioned reader early

All 96 speculative-arm GETs hit cache, but the job took 2.92–3.18 times
as long as ordinary read-through. Do not enable blocking lookahead by
default. [Run log and database health samples](../linux/results/t8-stride/).

| Pair | First arm | GET sum ratio | GET p95 ratio | Job ratio |
| --- | --- | ---: | ---: | ---: |
| 1 | Ordinary | 0.895 | 0.908 | 2.916 |
| 2 | Ahead | 0.919 | 1.054 | 3.145 |
| 3 | Ordinary | 0.894 | 1.062 | 3.087 |
| 4 | Ahead | 0.996 | 0.925 | 3.182 |

Ratios are ahead / ordinary within each pair. The
[test](../../crates/testkit/tests/it/cache.rs) reuses the synthetic
[T2 stride](2026-12-14-reader-pairs.md) of 17 modulo 33, stopping after
24 distinct 256 KiB reads. Each arm starts a fresh in-process Linux
cluster with RS 2+1 storage, two cache nodes and a raw cache budget of
33 chunks. A separate VM on the same physical host runs single-process
FoundationDB. This uses the S3 backend directly, without HTTP, decoding,
training or a physical fast/slow media split.

Both arms start after fixture creation and version resolution. The
ordinary arm issues serial versioned GETs, with zero hits. Its job ends
without waiting for background cache writes. Ahead includes batch
preflight and first fill (30–36 ms), then joins each GET with a verified
fill of the next input before issuing another GET. GET time ends at body
collection; job time also includes byte comparisons and the wait for
each joined fill. The median paired GET sum ratio was 0.907, but the
median job ratio was 3.116. GET p95 moved in both directions.

In every ahead arm, 6 MiB of verified inserts were acknowledged and
256 KiB abandoned. The final acknowledgement performed no further fill.
Next measure a reader that can proceed without waiting for speculation,
including the effects of racing a fill or stopping mid-write.

Use a dedicated disposable database: each arm clears the arca-lake keyspace.

```sh
ARCA_FDB_TESTS=1 ARCA_FDB_CLUSTER_FILE="${private_cluster_file:?}" \
  cargo test --locked --release --features fdb -p arca-lake-testkit \
  --test it -- cache::trace::reader_stride_pairs --ignored --nocapture --test-threads=1
```

## Nonblocking follow

The [follow run](../linux/results/t8-stride/follow/) repeated the paired
comparison with `cache::trace::reader_follow_pairs` in the same command.
It retains preflight and one synchronous fill, then polls a single
speculative worker alongside the serial GET loop. The reader sends the
absolute consumed prefix after each checked body and closes the channel
after the 24th. It never waits for the next fill. The worker coalesces
updates and cancels outstanding work on closure.

| Pair | First arm | GET sum ratio | GET p95 ratio | Job ratio | Acknowledged inserts (chunks) | Hits / 24 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Ordinary | 1.473 | 1.644 | 2.182 | 5 | 1 |
| 2 | Ahead | 1.332 | 1.557 | 2.027 | 6 | 1 |
| 3 | Ordinary | 1.002 | 1.076 | 1.439 | 6 | 1 |
| 4 | Ahead | 1.012 | 1.094 | 1.425 | 4 | 1 |

All bodies matched. Each speculative arm hit only the synchronously
filled first chunk. Other verified inserts were passed by the reader
without yielding hits. Zero abandoned verified bytes does not mean zero
wasted work: these counters exclude interrupted fills and do not measure
duplicate reads. Setup alone took 31–52 ms. The median paired job ratio
was 1.733; even GET time alone was higher in every pair. The two runs
have independent baselines. Neither justifies enabling speculation on
this short, unpaced scan. Next test with decoding between reads and
measure how often speculation overlaps demand for the same input.

## Audio feature extraction

The [audio run](../linux/results/t8-stride/audio/) uses
`cache::trace::reader_audio_pairs` in the command above. After checking
each GET the consumer decodes the 256 KiB body as 131,072 signed
little-endian PCM samples at 16 kHz. A blocking worker computes a
129-bin power spectrum over 511 overlapping Hann windows by direct DFT.
Only then does the reader report consumption. Both arms perform the
same computation and compare all 24 feature vectors across all eight
arms. The bytes are deterministic noise, not recorded speech. This is a
CPU preprocessing workload, not a training run or an optimized FFT.

| Pair | First arm | GET sum ratio | GET p95 ratio | Job ratio | Ahead setup (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Ordinary | 0.930 | 0.760 | 1.042 | 43.908 |
| 2 | Ahead | 0.933 | 0.892 | 1.030 | 31.698 |
| 3 | Ordinary | 1.009 | 0.879 | 1.052 | 52.717 |
| 4 | Ahead | 1.243 | 1.219 | 1.061 | 33.293 |

All features matched. Computation including worker scheduling took
823–839 ms per arm. All 96 ahead GETs hit cache, versus zero ordinary
hits. Each ahead job acknowledged 6 MiB and abandoned 256 KiB. The
median paired GET sum ratio was 0.971, but the largest GET saving was
5.521 ms, below even the smallest setup cost. The median paired job
ratio was 1.047. Measure admission separately from the first fill before
changing the window or drawing conclusions about longer jobs.

## Bounded admission reads

Two further runs of `reader_audio_pairs` timed `StagingPool::admit`
separately. This includes traversal and checking the 33 already-resolved
bindings, plus pool accounting. Setup also includes constructing the
reader, setting the permutation and verifying the first fill.

| Preflight | Admission by pair (ms) | Median setup (ms) | Median paired job ratio |
| --- | --- | ---: | ---: |
| [Serial](../linux/results/t8-stride/audio-admit/) | 34.094, 28.868, 25.517, 23.326 | 35.971 | 1.047 |
| [Up to eight](../linux/results/t8-stride/audio-window/) | 4.903, 6.032, 6.489, 5.882 | 14.930 | 1.027 |

Admission accounted for 75–78% of serial setup. With bounded concurrent
metadata reads, median admission fell from 27.193 to 5.957 ms. These
are separate runs, not a randomized comparison between builds. Within
each run all ahead arms had 24 hits and matching features, yet every job
still took longer with lookahead. The change reduces startup work on the
critical path; it is not evidence of faster training.

The [mixed-input test](../linux/results/t8-stride/audio-window/mixed.txt)
also passed on remote FoundationDB. With nine one-chunk versions and one
three-chunk multipart version, a budget of 11 failed without a pool
charge and 12 succeeded, whether the multipart entry came first or ninth.

## Longer audio scan

The [240-read run](../linux/results/t8-stride/long-audio/) used
`cache::trace::reader_long_audio_pairs` in the same release command.
Each arm reads 60 MiB from 257 one-chunk versions with stride 17 and a
64.25 MiB cache budget. The long fixture uses distinct odd seeds because
the byte generator forces its seed's low bit on. The original short
fixture uses successive integers, so some different keys have identical
bodies. Compare arms within runs, not absolute timings across lengths.

| Pair | First arm | GET sum ratio | GET p95 ratio | Job ratio | Ratio excluding setup |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Ordinary | 1.114 | 1.120 | 1.025 | 1.020 |
| 2 | Ahead | 1.156 | 1.159 | 1.024 | 1.018 |
| 3 | Ordinary | 1.067 | 1.078 | 1.013 | 1.009 |
| 4 | Ahead | 1.061 | 1.175 | 1.015 | 1.010 |

All 1,920 bodies and their spectral features matched. Each ahead arm
hit on 240 GETs, acknowledged 60 MiB and abandoned 256 KiB. Ordinary
arms had zero hits. Median paired job time rose 1.97%, or 1.41% after
subtracting setup from each measured interval. GET sums rose 9.04%
and GET p95 rose 13.95% at the median. Setup alone does not explain
the loss. The experiment does not isolate the cost of serving hits
from contention with concurrent fills. Next compare a fully prewarmed
reader without speculative work on the same read path.

Recompute ratios from one complete log (including the libtest result):

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/long-audio/test.txt
```

## Prewarmed audio scan

The [warm run](../linux/results/t8-stride/warm-audio/) uses
`cache::trace::reader_warm_audio_pairs` and the same 257-key fixture.
For each warm arm, admit just the 240 requested versions in trace order,
fill and verify all 60 MiB, then release the batch before reading. No
speculation runs during the GETs. This assumes perfect knowledge of
where the reader will stop. The ordinary arm still does read-through
population on misses. Run `reader_window.py` on `warm-audio/test.txt`
to reproduce the warm / ordinary ratios.

| Pair | First arm | Setup (s) | GET sum ratio | GET p95 ratio | Job ratio | Ratio excluding setup |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Ordinary | 2.142 | 0.769 | 0.757 | 1.217 | 0.976 |
| 2 | Warm | 1.931 | 0.860 | 0.840 | 1.204 | 0.986 |
| 3 | Ordinary | 1.936 | 0.857 | 0.888 | 1.208 | 0.989 |
| 4 | Warm | 2.112 | 0.863 | 0.882 | 1.223 | 0.985 |

All 960 warm GETs hit and all 1,920 bodies and feature vectors matched.
Median paired GET sum fell 14.12%, p95 fell 13.90%, and elapsed time
after setup fell 1.45%. Including setup, jobs took 21.24% longer. This
contrasts with the slower GETs during concurrent lookahead, but separate
runs do not isolate the cause. Before recommending prewarming for reuse,
measure repeated epochs against ordinary read-through, which can also
serve hits after its first pass.

## Three epochs with reuse

The [repeat run](../linux/results/t8-stride/repeat-audio/) uses
`cache::trace::reader_repeat_audio_pairs` in the release command above.
Each arm starts fresh and keeps the same cluster across three passes over
the same 240 versions in the same order. Only the warm arm stages 60 MiB,
once before epoch one. Both arms retain evictable cache entries. There
is no waiting for background population between epochs. Hit counts are
deltas. Job ratios divide the sum of the three timed intervals for each
arm, including setup once and excluding inter-epoch test assertions.

| Pair | First arm | GET sum ratio E1 | E2 | E3 | Three-epoch job ratio |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Ordinary | 0.898 | 0.973 | 0.972 | 1.069 |
| 2 | Warm | 0.942 | 1.027 | 0.982 | 1.074 |
| 3 | Ordinary | 0.853 | 1.009 | 0.995 | 1.071 |
| 4 | Warm | 0.800 | 0.861 | 0.880 | 1.050 |

All 5,760 bodies and feature vectors matched. Each ordinary arm recorded
0, 240 and 240 hits; each warm arm recorded 240 in every epoch. The
median paired three-epoch GET sum fell 5.38%. Elapsed time after setup
fell 0.65%, but including setup it rose 7.00%. Even with reuse, staging
did not recover its cost in this capacity-fit workload. Do not project
first-pass savings onto later epochs: ordinary read-through also warms
the cache. Next test a working set larger than the cache with bounded
eviction, measuring admission failures and hit retention separately.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/repeat-audio/test.txt
```

## Working set larger than cache

The [pressure run](../linux/results/t8-stride/pressure-audio/) uses
`cache::trace::reader_pressure_audio_pairs` in the release command above.
Each arm reads 96 of 97 versions (24 MiB) in stride-17 order twice with
an 8 MiB cache. The ahead arm admits a fresh two-input reader each epoch
and verifies the first fill synchronously. Both retain cache contents
between epochs. After every eight feature vectors, including the last
batch, the consumer calls `evict_tier` before sending its prefix. This
includes the eviction delay in job time. Above 20 chunks, it evicts
least-recently-used entries down to 12. This is a controlled cadence,
not a controller running independently of foreground reads.

| Pair | First arm | GET sum ratio | Two-epoch job ratio | Eviction time, ordinary / ahead (ms) |
| --- | --- | ---: | ---: | ---: |
| 1 | Ordinary | 1.071 | 1.015 | 594 / 608 |
| 2 | Ahead | 1.119 | 1.022 | 588 / 616 |
| 3 | Ordinary | 1.041 | 1.013 | 615 / 601 |
| 4 | Ahead | 1.058 | 1.011 | 564 / 573 |

All 1,536 bodies and feature vectors matched. Ordinary reads missed
even on the second pass; all 768 ahead reads hit. Per pair, ordinary
and ahead evicted 172 and 174 chunks respectively. Ahead abandoned one
verified 256 KiB insert per epoch. Maximum sampled usage before eviction
was 7 MiB ordinary and 7.25 MiB ahead. Samples are not continuous peaks.
No gateway capacity rejection or shard deletion failure was observed,
and all reader steps succeeded. GET sums rose 6.43% and jobs took 1.41%
longer at the median. Keep speculation opt-in. Test pacing fills away
from foreground GETs before using hit rate as a scheduling signal.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/pressure-audio/test.txt
```

## Hint after body collection

The [compute run](../linux/results/t8-stride/compute-audio/) uses
`cache::trace::reader_compute_audio_pairs` with the same two-epoch
pressure fixture. After the initial synchronous fill, a one-entry window
stays full until the reader has collected and checked the current body.
The consumer then sends its prefix before dispatching spectral analysis.
This opens one slot during CPU work. The reader never waits for that fill
before the next GET, so slow fills can still overlap demand. The previous
run used two slots and sent the prefix after computation and eviction.
The two changes are evaluated together against a fresh ordinary baseline.

| Pair | First arm | GET sum ratio | Two-epoch job ratio | Eviction time, ordinary / ahead (ms) |
| --- | --- | ---: | ---: | ---: |
| 1 | Ordinary | 0.8320 | 0.9984 | 592 / 602 |
| 2 | Ahead | 0.8814 | 1.0073 | 559 / 597 |
| 3 | Ordinary | 0.8249 | 0.9977 | 593 / 594 |
| 4 | Ahead | 0.8960 | 1.0141 | 590 / 633 |

GET sums fell in all eight epoch comparisons (median across the four
two-epoch pairs: −14.33%). Job time rose 0.28% at the median. The
ordinary-first pairs took 0.19% less time with lookahead, while the
ahead-first pairs took 1.07% more. This does not establish a job speedup.
All 1,536 bodies and feature vectors matched. All 768 ahead reads hit;
ordinary reads had no hits. Each ahead epoch abandoned the last 256 KiB
insert. Capacity rejections and deletion failures remained zero. Next
test a known end position and let the first GET use ordinary read-through
to avoid synchronous startup and the unused final fill.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/compute-audio/test.txt
```

## Known end without an initial fill

The [bounded run](../linux/results/t8-stride/bounded-audio/) uses
`cache::trace::reader_bounded_audio_pairs` on the same pressure fixture.
Both arms start with ordinary GET. In the ahead arm the consumer still
admits all 97 bindings each epoch, but `ReaderWindow::follow_after_first`
waits for a positive consumed prefix and stops before position 96.
The single slot opens after body collection, before spectral analysis.
This tests both boundary changes together against fresh read-through
baselines, not their individual contributions.

| Pair | First arm | GET sum ratio | Two-epoch job ratio | Ratio excluding setup |
| --- | --- | ---: | ---: | ---: |
| 1 | Ordinary | 0.8671 | 1.0042 | 1.0004 |
| 2 | Ahead | 0.7888 | 0.9878 | 0.9846 |
| 3 | Ordinary | 0.7511 | 0.9809 | 0.9776 |
| 4 | Ahead | 0.7619 | 0.9832 | 0.9800 |

All 1,536 bodies and feature vectors matched. Ordinary arms had no hits.
Each ahead epoch had 95 hits, 23.75 MiB of acknowledged inserts and zero
abandoned verified bytes. The first read is outside speculative accounting.
Each two-epoch arm evicted 172 ordinary or 173 ahead chunks. Maximum
sampled occupancy was 7 MiB in both arms. No capacity rejections or shard
deletion failures were observed.

Median paired GET sums fell 22.47% and job time fell 1.45% including
admission. Median job time fell 0.75% with ordinary first and 1.45% with
ahead first, but pair 1 was 0.42% slower with ahead. Four synthetic pairs
are insufficient to enable this by default. Repeat with independent
foreground requests to test whether the gain comes at their expense.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/bounded-audio/test.txt
```

## Independent foreground requests

The [foreground run](../linux/results/t8-stride/foreground-audio/) uses
`cache::trace::reader_foreground_audio_pairs`. Each bounded scan runs
alongside a second gateway backend in the same process with its own
clients and cache disabled, sharing metadata and durable nodes. Each
epoch starts one GET and one PUT stream, each scheduling 120 requests
at 25 ms intervals. GET checks a fixed 64 KiB body. PUT writes 120
distinct 64 KiB bodies to separate keys, all read back after the timed
interval. Requests within a stream are serial. Latency starts at the
scheduled deadline, so queueing counts. Maximum dispatch lag was
2.245 ms. Both streams finished before their reader in every epoch.

The predeclared guard requires both foreground p95 ratios to be at most
1.05 in **each** execution order. For each operation and arm, take the
nearest-rank p95 of all 240 samples across two epochs; divide ahead by
ordinary within pairs, then take the median for each order.

| Pair | First arm | Foreground GET p95 ordinary / ahead (µs) | Foreground PUT p95 ordinary / ahead (µs) | Reader job ratio |
| --- | --- | ---: | ---: | ---: |
| 1 | Ordinary | 4249 / 4178 | 12819 / 13154 | 0.9892 |
| 2 | Ahead | 4573 / 3982 | 14444 / 12651 | 0.9800 |
| 3 | Ordinary | 3858 / 4549 | 11758 / 13261 | 1.0055 |
| 4 | Ahead | 4431 / 4109 | 12911 / 13133 | 0.9993 |

**Guard failed.** Ordinary-first median ratios were 1.0812 GET and
1.0770 PUT, versus 0.8990 and 0.9465 ahead-first. The pooled median of
pair ratios would hide this. Reader GET sums fell 15.43% at the median
and job time fell 0.57%. All 1,920 timed foreground GETs and 1,920 PUT
read-backs matched, as did the 1,536 reader bodies and feature vectors.
The order effect and small sample do not establish causation. Keep
lookahead opt-in and repeat with identical ordinary arms to quantify drift.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/foreground-audio/test.txt
```

## Ordinary versus ordinary

The [drift run](../linux/results/t8-stride/drift-audio/) uses
`cache::trace::reader_drift_audio_pairs` with the same foreground
schedule, eviction cadence and two-epoch workload. Both arms use ordinary
read-through on fresh clusters. The analyzer requires explicit position
markers, no speculation and no staging cost. It always divides second
by first, even in pairs 2 and 4.

| Pair | GET p95 first / second (µs) | PUT p95 first / second (µs) | Reader job ratio |
| --- | --- | --- | ---: |
| 1 | 4480 / 4980 | 12885 / 13142 | 1.0100 |
| 2 | 5069 / 4680 | 16007 / 13236 | 0.9999 |
| 3 | 5041 / 4114 | 13776 / 12647 | 0.9875 |
| 4 | 4698 / 4732 | 13196 / 13162 | 1.0032 |

Both arms missed all reader GETs. All reader bodies, features and
foreground operations verified. Maximum dispatch lag was 2.020 ms.
Three GET pairs and two PUT pairs moved outside ±5%. GET p95 changes
ranged from −18.39% to +11.16% and PUT from −17.31% to +1.99%.
Reader elapsed time changed by −1.25% to +1.00%. These are individual
pair spreads, not confidence intervals or a replacement for the previous
order-specific guard. The guard still failed; the short comparison
cannot reliably attribute its observed differences to lookahead alone.
Next measure repeated windows on a live cluster with disjoint inputs
and explicit cache reset, retaining the same foreground schedule.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/drift-audio/test.txt
```

## Same-cluster ordinary windows

The [resident run](../linux/results/t8-stride/resident-audio/) uses
`cache::trace::reader_resident_audio_pairs`. Each pair shares one reader
backend, metadata store and set of storage nodes. Positions use disjoint
reader keys and foreground buckets, with identical payloads and schedules.
The uncached foreground backend still starts separately for each epoch.
Both positions start with zero cache usage. Each had 192 completed
populations, zero hits, 172 evictions during the scan and 20 more during
the untimed reset. The analyzer checks the reset totals and final usage.

| Pair | GET p95 first / second (µs) | PUT p95 first / second (µs) | Reader job ratio |
| --- | --- | --- | ---: |
| 1 | 4334 / 4926 | 12756 / 13567 | 1.0063 |
| 2 | 4906 / 4596 | 13644 / 13180 | 1.0032 |
| 3 | 4815 / 4232 | 13465 / 12678 | 0.9966 |
| 4 | 4361 / 3884 | 13305 / 1219534 | 1.1680 |

Sharing the cluster did not stabilize p95: all four GET pairs and three
PUT pairs moved outside ±5%. Pair 4's second position accumulated a
write backlog. In epochs one and two, 92 and 50 PUTs respectively took
more than 25 ms from scheduled start to completion. Maximum PUT dispatch
lag was 1,395,509 µs; maximum GET lag in that position was 1,628 µs.
The 91.66× PUT p95 ratio includes this queueing; it is not a service-time
ratio. All requests verified. Database health was sampled at suite
boundaries only. Keep this result and instrument dispatch and completion
per operation before attributing the stall to a storage or metadata path.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/resident-audio/test.txt
```

## Dispatch and single-chunk PUT timing

The [instrumented repeat](../linux/results/t8-stride/timed-audio/) runs
`cache::trace::reader_resident_audio_pairs` again. The scheduled latency
still includes queueing. Subtract each request's dispatch lag before
computing request percentiles. The isolated backend has one serial PUT
stream, so consecutive histogram sum deltas give per-operation timings
without the setup PUT. `phases_us` lists gateway total, shard write,
append and commit, in that order. Commit includes waiting for a turn.

| Duration (µs), 1,920 observations each | p50 | p95 | Max |
| --- | ---: | ---: | ---: |
| GET dispatch lag | 1033 | 1791 | 2049 |
| GET request | 2394 | 3526 | 5579 |
| PUT dispatch lag | 1040 | 1795 | 2069 |
| PUT request | 10286 | 12146 | 20354 |
| Gateway PUT | 10276 | 12137 | 20336 |
| Shard write | 1117 | 1520 | 2144 |
| Append | 2862 | 3553 | 7507 |
| Commit | 3072 | 3661 | 8493 |
| Other gateway time | 3137 | 3682 | 13254 |

Other time is calculated per single-chunk request before aggregation.
It includes `begin_put`, body handling, encoding and other gateway work.
The slowest PUT took 21,124 µs from its deadline: 770 µs dispatch lag,
20,354 µs request time. Its 20,336 µs gateway total included 1,465 µs
shard write, 2,684 µs append and 2,933 µs commit, leaving 13,254 µs.
Measure `begin_put` directly before attributing that remainder.

No PUT exceeded the 25 ms period in this repeat. The prior backlog
remains unexplained. Scheduled p95 still moved outside ±5% in three GET
pairs and one PUT pair. Keep the two runs separate.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/timed-audio/test.txt
```

## Opening a generation

The [begin run](../linux/results/t8-stride/begin-audio/) repeats the
same-cluster ordinary comparison with `begin_put` appended as the fifth
`phases_us` value. This measures the metadata call before body streaming.
Each PUT advanced the isolated gateway's begin and total counts by one.
The analyzer accepts the earlier four-column format separately and rejects
mixed formats. Other time now excludes `begin_put`.

| PUT duration (µs), 1,920 observations | p50 | p95 | Max |
| --- | ---: | ---: | ---: |
| Dispatch lag | 1090 | 1824 | 2028 |
| Request | 10539 | 12432 | 20158 |
| Gateway total | 10529 | 12424 | 20149 |
| Begin | 3102 | 3731 | 13210 |
| Shard write | 1170 | 1636 | 2290 |
| Append | 2919 | 3510 | 7999 |
| Commit | 3139 | 3828 | 8283 |
| Other gateway time | 119 | 133 | 176 |

The longest request also had the longest begin. Its 20,149 µs gateway
time consisted of 13,210 µs begin, 1,345 µs shard write, 2,804 µs append,
2,669 µs commit and 121 µs other time. All PUTs completed within 25 ms
of schedule. No GET pair and one PUT pair moved outside ±5% on scheduled
p95. The earlier backlog did not recur; this run cannot identify its cause.
Check metadata retry counts during slow operations before tuning writes.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/begin-audio/test.txt
```

## Transaction retries during a write backlog

The [transaction run](../linux/results/t8-stride/txn-audio/) repeats
`cache::trace::reader_resident_audio_pairs` with the testkit's metadata
`request-stats` feature. Each PUT records `[attempts, conflicts,
unknown_retries, exhausted]` from the transaction loop while polling that
request. This excludes concurrent reads, separate tasks and retries
internal to the database client. GET has no transaction series. The
fault-injection test `transaction_scope_counts_retries_without_sibling_activity`
checks that two conflicts and a lost commit reply produce four attempts
without counting a concurrent request.

All 1,920 PUTs used three attempts each (5,760 total), with no conflicts,
unknown retries or exhaustion. Pair 4, second position, epoch 1 was the
only window with PUTs exceeding 25 ms from schedule; all 120 did.
Maximum dispatch lag was 1,389,549 µs. The two-epoch scheduled PUT p95
rose from 13,289 to 1,389,444 µs. The queue drained before the reader
finished, and the next epoch had no overruns.

| p95 (µs) | Pair 4 first position, epoch 1 | Second position, epoch 1 |
| --- | ---: | ---: |
| Gateway PUT | 12309 | 91072 |
| Begin | 3560 | 29903 |
| Shard write | 1604 | 1415 |
| Append | 3625 | 28763 |
| Commit | 3683 | 30834 |

The slowest request took 110,839 µs after dispatch, with 60,728 µs
in begin, 28,354 µs in append, 20,344 µs in commit and 1,282 µs in
shard writes. The three metadata phases slowed together without
application-level retries. This does not establish the underlying cause
or explain the earlier uninstrumented stall. Next capture FoundationDB
commit latency and storage queue measurements aligned with each epoch.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/txn-audio/test.txt
```

## Database probes during foreground PUTs

The [probe run](../linux/results/t8-stride/probe-audio/) wraps the same
release test in `benchmarks/linux/reader_fdb.py`. On the reader host,
set `ARCA_FDB_TESTS=1` and `ARCA_FDB_CLUSTER_FILE` to the dedicated test
database (the test clears its keyspace). Run:

```sh
python3 benchmarks/linux/reader_fdb.py probes.jsonl "$TEST_BINARY" \
  cache::trace::reader_resident_audio_pairs --ignored --nocapture --test-threads=1
```

The wrapper requests `status json` once per second, recording the call's
start and end on the same clock as the PUT schedule. It saves only selected
fields. Queue sizes are FoundationDB's `qos.worst_queue_bytes_storage_server`
and `qos.worst_queue_bytes_log_server`, not OS disk queues. Commit is
`latency_probe.commit_seconds`, not the gateway's commit timer. Status may
reflect an earlier internal sample. Polling can itself affect the workload.

All 78 calls returned healthy and available. Of those, 47 fit entirely
inside the 16 PUT windows (two or three per window). The table shows the
window with the largest value of each metric. PUT p95 includes dispatch
lag; the three database columns are maxima within the window.

| Pair / position / epoch | PUT p95 (µs) | Commit (µs) | Storage queue (B) | Log queue (B) |
| --- | ---: | ---: | ---: | ---: |
| 1 / 1 / 1 | 17010 | 2264 | 2150011 | 248676 |
| 4 / 1 / 1 | 16204 | 3226 | 3380860 | 2758156 |
| 3 / 1 / 2 | 12408 | 2848 | 3538029 | 2148171 |
| 4 / 2 / 1 | 13243 | 2692 | 3332190 | 3171326 |

All 1,920 PUTs finished within one period and used three transaction
attempts each without retries. Request p95 after dispatch was 13,329 µs.
Three GET and four PUT pairs still moved outside ±5% on scheduled p95.
The previous backlog did not recur. These samples cannot identify its
cause. Repeat with probes and track the database host's disk latency.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/probe-audio/test.txt \
  --probes benchmarks/linux/results/t8-stride/probe-audio/probes.jsonl
```

## Database host disk timing

Three independent ordinary runs used the database probes above plus
`reader_disk.py` on the database host. Start it before the test with
the dedicated server's data directory and an absent stop-file path;
create that file after the test. Redirect its output to `disk.jsonl`
on the operator host. The sampler resolves the data partition to its
whole virtual disk and reads Linux block statistics every 200 ms.
Both guests reported NTP synchronization. Cross-guest clock offset was
not independently bounded. The analyzer rejects counter decreases,
clock steps, gaps and incomplete window coverage. Only intervals fully
inside a PUT window contribute. Each run had 223 such intervals.

| Run | Matched / total DB probes | PUT request p95 / max (ms) | PUTs over period | Flush mean, median / max across intervals (ms) | Write mean, median / max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| [1](../linux/results/t8-stride/disk-audio/) | 48 / 77 | 11.997 / 19.766 | 0 | 0.429 / 0.594 | 0.360 / 0.473 |
| [2](../linux/results/t8-stride/disk-audio-2/) | 47 / 80 | 12.956 / 82.516 | 5 | 0.432 / 2.964 | 0.356 / 1.250 |
| [3](../linux/results/t8-stride/disk-audio-3/) | 45 / 77 | 11.932 / 15.937 | 0 | 0.438 / 0.613 | 0.368 / 0.485 |

Each run verified 1,920 foreground PUTs with no application transaction
retries. Request durations exclude dispatch lag; overruns include it.
In run 2, pair 1, second position, epoch 1, PUT index 6 spent 73.328 ms
in metadata append out of 82.516 ms after dispatch. Indices 7–10 took
10.507–12.952 ms after dispatch but started 18.215–58.688 ms late.
All five overlapped the same disk interval, which recorded 83 ms for
28 flushes and 105 ms for 84 writes. These were the highest interval
means in that run. The maximum database commit probe for the window
was 2.090 ms; a once-per-second probe can miss short stalls.

These guest disk totals include unrelated I/O. They do not identify an
individual slow flush or explain the earlier seconds-long backlog. Next
compare a dedicated database on a separate virtual disk using the same
sampling and workload. Keep the existing foreground guard.

```sh
run=benchmarks/linux/results/t8-stride/disk-audio-2
python3 -I benchmarks/linux/reader_window.py "$run/test.txt" \
  --probes "$run/probes.jsonl" --disk "$run/disk.jsonl"
```

## Separate virtual disk

Three new runs used a fresh data directory on a second virtual disk for
each FoundationDB server. Trace logs stayed on the root disk. The disk
sampler records whether the whole block device matches the root device.
Earlier samples without this field are reported as `unrecorded`. The two
series were run consecutively, not randomized or paired; separate guest
devices need not have independent physical storage.

| Run | Matched / total DB probes | Disk intervals | PUT request p95 / max (ms) | Over period | Maximum interval mean flush / write (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| [1](../linux/results/t8-stride/separate-audio-1/) | 48 / 78 | 224 | 12.628 / 21.651 | 0 | 0.829 / 0.526 |
| [2](../linux/results/t8-stride/separate-audio-2/) | 47 / 77 | 224 | 12.478 / 21.645 | 0 | 0.862 / 0.500 |
| [3](../linux/results/t8-stride/separate-audio-3/) | 47 / 80 | 226 | 13.780 / 153.798 | 120 | 14.000 / 8.583 |

Each run had 1,920 verified PUTs with zero application transaction retries.
In run 3, pair 2, first position, epoch 1, all 120 PUTs exceeded 25 ms
from schedule. Only 30 exceeded 25 ms after dispatch. Scheduled PUT p95
was 1,063.974 ms versus 108.254 ms after dispatch. GET request p95 was
3.140 ms. Gateway p95s were 27.069 ms begin, 36.142 ms append, 36.047 ms
commit and 1.625 ms shard write.

The same window contained a 20.421 ms database commit probe and a 14 ms
mean flush interval; all other windows in that run peaked at 3.027 ms
and 0.773 ms respectively. The two peaks need not be simultaneous.
Moving data off the root disk did not prevent the backlog. This is
evidence of a metadata latency spike coinciding with slower virtual disk
I/O, not proof of a particular physical bottleneck. Do not relax the
foreground guard or infer a disk-placement speedup from these runs.

```sh
run=benchmarks/linux/results/t8-stride/separate-audio-3
python3 -I benchmarks/linux/reader_window.py "$run/test.txt" \
  --probes "$run/probes.jsonl" --disk "$run/disk.jsonl" --disk-summary
```

## Mid-scan capacity refusal

`staging_reader_capacity_fallback` is a correctness test, not a latency
comparison. The [dedicated FoundationDB suite](../linux/results/t8-stride/reader-capacity/)
passed all 21 cases, including this case. To reproduce, use the same
isolated database setup and run the release integration binary with
`cache_fdb:: --nocapture --test-threads=1`. The in-memory equivalent is
`cargo test --locked -p arca-lake-testkit --test it staging_reader`.

Three versions of one key each contain 262,137 bytes. The pool accepts
all three, but the cache fits only two. The reader visits original indices
0, 2, 1. After the read-through fill of index 0, prefix 1 opens two slots.
The follower verifies index 2 and receives a capacity refusal for index 1.
At channel closure the pool has no reservations, and the cache holds
524,274 bytes. The reader then gets index 2 from cache and index 1 from
durable storage. Both bodies match the requested versions.

`follow_after_first_report` returns consumed prefix 1, failed batch index
1, zero pending or acknowledged bytes and 262,137 abandoned bytes.
Abandonment describes the last accepted hint at shutdown. The later hit
on index 2 shows why it cannot be treated as proven wasted traffic.

## Shared reader recovery

`staging_shared_reader_recovery` uses two reader windows over three
versions of the same key. They consume two job slots but share a single
786,411-byte logical charge. A manual pin on the current version and an
evictable copy of the oldest version fill the 524,274-byte cache. Both
readers are refused when they try to stage the middle version.

One reader drops out and a replacement joins. After eviction frees one
slot, the remaining reader retries the same prefix concurrently with the
replacement. Each verifies the middle version. Together they report
262,137 inserted bytes, and both versioned GETs hit and return the expected
body. Finishing the first reader retains the full logical charge; finishing
the second releases it. Another eviction leaves only the manual pin,
including on the storage nodes.

`shared_reader_wakes_after_interrupted_batch_fill` pauses a batch after
placement and before read-back. A verification-only job completes while a
reader requesting a fill waits. Cancelling the active step wakes the
reader, which verifies the existing placement without claiming new bytes.
The batch remains admitted and its cursor has not advanced.

The [Linux release run](../linux/results/t8-stride/reader-shared/) passed
22 dedicated FoundationDB cases and five in-memory fault cases. Run the
release test binary with `cache_fdb:: cache::staging:: --nocapture
--test-threads=1` using an isolated test database. The matching local
command is `cargo test --locked -p arca-lake-testkit --test it cache::`.
These checks establish correctness, not a throughput gain. Each pool
serializes fill-mode steps per generation through verification, so readers
of a hot generation may queue even when the placement is already warm.

## Concurrent readers of one generation

The [fan-in run](../linux/results/t8-stride/reader-fanin/) used the ignored
release test `cache::trace::reader_fan_in` with a dedicated FoundationDB.
Eight rounds rotate widths 1, 2, 4, 8 and 16. Each group uses a different
256 KiB input. Each reader has its own admitted one-entry batch in the
same pool. All check the same version concurrently with `join_all`.
The cold pass permits fills, then two warm passes alternate which goes
first: fill-enabled or verify-only. A final versioned GET checks the
body and must hit. This measures one staging step, excluding admission,
foreground GET and training. It is not a comparison of GET throughput.

Each sample is `[completion_us, fill_wait_us, acknowledged_bytes]` from
a common start for the group. `ReaderStats::fill_wait` counts time
waiting for a contended generation lock on successful steps. Take the
maximum completion and maximum wait separately within a group, then
the median of eight groups at that width. The ratios use paired warm
completion times within each execution order.

| Readers | Cold fill (ms) | Warm fill (ms) | Warm lock wait (ms) | Verify only (ms) | Warm / verify, fill first | Verify first |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9.292 | 3.929 | 0 | 3.614 | 1.15 | 1.10 |
| 2 | 13.093 | 7.945 | 3.806 | 3.776 | 2.08 | 2.13 |
| 4 | 21.484 | 16.020 | 12.009 | 4.599 | 3.40 | 3.64 |
| 8 | 35.697 | 26.304 | 23.177 | 5.640 | 5.41 | 5.05 |
| 16 | 57.848 | 63.691 | 59.703 | 9.407 | 5.95 | 6.95 |

All 744 reader steps completed. Each cold group credited exactly one
insert and warm groups credited none. All 40 GETs matched. At width 16
the warm fill path took nearly six to seven times as long as verification
alone. Verify-only cannot recover a missing placement. Next let readers
verify existing copies concurrently while serializing only missing fills;
retain per-reader checks for eviction, version loss and damaged redundancy.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/reader-fanin/test.txt
```

## Parallel verification of warm placements

The [parallel run](../linux/results/t8-stride/reader-parallel/) repeats
the same eight rounds. Fill-mode readers now fetch the retained records
before taking the generation lock. A complete placement proceeds directly
to verification. A missing placement requires the lock and a fresh
metadata traversal, even if the lock was immediately available. This
closes the race with a fill completed after the initial snapshot. Readers
release the lock before checking shards, placement identity and continued
existence of the version. Each reader still performs its own checks.

| Readers | Cold fill (ms) | Cold lock wait (ms) | Warm fill (ms) | Verify only (ms) | Warm / verify, fill first | Verify first |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 8.270 | 0 | 2.580 | 2.603 | 1.004 | 0.979 |
| 2 | 9.536 | 5.344 | 2.861 | 2.837 | 1.011 | 0.984 |
| 4 | 11.901 | 7.905 | 3.421 | 3.459 | 0.998 | 1.001 |
| 8 | 17.559 | 13.149 | 4.845 | 4.955 | 1.017 | 0.931 |
| 16 | 27.977 | 23.260 | 8.362 | 8.227 | 0.983 | 1.041 |

No warm group reported a lock wait at microsecond resolution. All 744
steps and 40 final GET checks passed, with one credited insert per cold
group. At width 16 the warm median fell from 63.691 to 8.362 ms across
separate runs. The more direct comparison is against verify-only within
each run: both execution orders are now within 5% at width 16. This does
not establish an end-to-end training speedup or pass the foreground guard.

The [cache suite](../linux/results/t8-stride/reader-parallel/cache.txt)
passed 22 dedicated FoundationDB cases and six in-memory fault cases.
Before publication, cancelling the writer releases the waiting reader to
fill the missing copy. After publication a second reader verifies the copy
while the writer is still paused, without claiming an insert. The remaining
cold lock wait motivates measuring the cost of repeated metadata traversals.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/reader-parallel/test.txt
```

## Sharing a completed cold fill

The [coalesced run](../linux/results/t8-stride/reader-coalesced/) repeats
the fan-in schedule. A reader samples the pool generation's completion
counter before loading its retained chunk records. If the counter changed
by the time it acquires the fill lock, another writer finished a pass.
The reader skips the second manifest traversal and proceeds to verify
the placement, shards and version itself. A cancelled or failed pass
does not advance the counter. A later cold scan after eviction sees the
current counter and can fill again.

| Readers | Cold fill (ms) | Cold lock wait (ms) | Warm fill (ms) | Verify only (ms) | Warm / verify, fill first | Verify first |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9.160 | 0 | 3.088 | 3.209 | 0.869 | 0.975 |
| 2 | 9.645 | 5.675 | 3.339 | 3.355 | 0.990 | 0.988 |
| 4 | 10.225 | 5.641 | 4.108 | 4.060 | 0.994 | 1.007 |
| 8 | 11.572 | 5.660 | 5.661 | 5.664 | 1.022 | 1.004 |
| 16 | 15.407 | 5.901 | 8.664 | 8.982 | 0.981 | 0.977 |

At width 16 the cold median was 44.93% lower than in the previous run
and the wait median was 74.63% lower. Widths 1 and 2 were 10.76% and
1.14% slower on cold data. These are separate runs, not paired effects.
All warm groups recorded zero wait at microsecond resolution.

Samples append transaction attempts, conflicts and unknown-outcome
retries to the original three fields. Only work in `advance` is counted.
Each of 40 cold writers made ten attempts. All 208 cold peers, 248 warm
readers and 248 verification-only readers made six attempts each, with
no conflicts or unknown retries. The earlier runs did not record counts.
All 40 final GETs hit and matched. The [28-case suite](../linux/results/t8-stride/reader-coalesced/cache.txt)
also exercised eviction and refill in a new epoch with both handles live.
The single-chunk fixture does not measure the cost of traversing a large
multipart manifest or a partially warm version.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/reader-coalesced/test.txt
```

## Partially warm multipart fan-in

The [multipart run](../linux/results/t8-stride/reader-multipart/) uses
`cache::trace::reader_multipart_fan_in` on the same width rotation and
alternating warm order. Each of 40 inputs has two parts of 524,281 and
262,155 bytes. A two-byte Range GET spanning the part boundary populates
only chunk 1 of the first part and chunk 0 of the second. The fixture
checks both placements, overwrites the key with a different body, then
resolves the original version. The pool admits one generation, four
chunks and 786,436 logical bytes regardless of reader count.

| Readers | Partial fill (ms) | Lock wait (ms) | Warm fill (ms) | Verify only (ms) | Warm / verify, fill first | Verify first |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17.667 | 0 | 7.258 | 7.306 | 0.995 | 0.999 |
| 2 | 18.962 | 10.129 | 8.398 | 8.593 | 0.995 | 0.952 |
| 4 | 20.450 | 9.668 | 10.530 | 10.478 | 0.954 | 0.996 |
| 8 | 25.086 | 9.884 | 15.521 | 15.008 | 1.003 | 1.002 |
| 16 | 35.867 | 10.246 | 25.416 | 25.320 | 1.024 | 1.011 |

Every partial group credited one reader with 262,155 inserted bytes:
the first 256 KiB chunk and the final 11 bytes. The 40 writers used 21
transaction attempts each; 208 peers and 496 warm checks used 14 each,
with no conflicts or unknown retries. No warm group recorded lock wait.
The 40 final exact-version GETs matched all original bodies and hit on
all 160 chunks. Final cache usage was 31,457,440 bytes. The
[28-case suite](../linux/results/t8-stride/reader-multipart/cache.txt)
also passed. The single-chunk run has different byte and chunk counts,
so its timing is not a baseline for multipart overhead.

```sh
python3 -I benchmarks/linux/reader_window.py \
  benchmarks/linux/results/t8-stride/reader-multipart/test.txt
```

## Capacity refusal on the last multipart chunk

`staging_multipart_tail_retry` ran on MemKv and in the [Linux release
suite](../linux/results/t8-stride/reader-tail/cache.txt) with dedicated
FoundationDB. A temporary 256 KiB copy shares a 1,048,586-byte cache
with a 786,443-byte retained version. A range read warms the two middle
chunks before overwrite. A batch and a reader then target the old version.

The first chunk added 262,144 bytes, leaving ten bytes for an eleven-byte
tail. Both attempts failed with a capacity rejection. Neither advanced
job progress. The synchronous counters recorded the prefix once and two
rejections. Evicting the unrelated copy allowed both handles to retry.
They credited eleven bytes in total, the old body matched with four hits,
and dropping both handles released the shared budget. This checks cache
admission, not durable-storage capacity recovery under R-110.

## Recorded PyTorch loader order

[Capture](../linux/record_loader.py) records dataset `__getitem__` indices
from PyTorch 2.9.1 `DataLoader` and checks them against the delivered
batches. A single worker in the main process, seed 1215, shuffle enabled,
batch size 16 and `drop_last=True` give six batches from 97 entries in
each of two epochs. Repeating capture reproduced the [orders](../linux/results/t8-stride/reader-recorded/orders.json)
byte for byte. The omitted indices were 21 and 3. The replay appends the
omitted index for the permutation API but limits both paths to 96 reads.

The [Linux release replay](../linux/results/t8-stride/reader-recorded/)
uses the bounded audio setup: a fresh cluster per arm, 256 KiB per input,
8 MiB cache, eviction checks every eight reads and at most one speculative
fill during feature extraction. The second epoch keeps the cache. Each
arm checks versioned bodies and compares spectra with the reference for
that epoch. Only the access order comes from PyTorch. The reader already
knows this order; neither worker timing nor model training is replayed.

| Pair | First | GET sum ratio | Job ratio | Ordinary eviction (ms) | Ahead eviction (ms) |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Ordinary | 0.8245 | 0.9903 | 578.373 | 559.817 |
| 2 | Ahead | 0.7776 | 0.9882 | 624.414 | 612.741 |
| 3 | Ordinary | 0.8244 | 0.9918 | 631.633 | 617.418 |
| 4 | Ahead | 0.8410 | 0.9103 | 1342.190 | 607.633 |

Ratios divide ahead by ordinary after summing both epochs. Median GET
time fell 17.56% and total job time fell 1.07%. The job ratios by first
arm were 0.9911 (ordinary) and 0.9493 (ahead). Pair 4 includes an unusually
long ordinary eviction interval; the other three improvements were below
1.2%. Ordinary hits were 0 then 3 and ahead hits 95 then 95 in each pair.
No capacity rejection or abandoned bytes were reported. All 1,536 GETs
completed. The independent foreground latency guard remains open.

From the repository root, reproduce capture and summarize the saved log:

```sh
uv run --no-project --python 3.13 --with torch==2.9.1 --with numpy \
  benchmarks/linux/record_loader.py | cmp - benchmarks/linux/results/t8-stride/reader-recorded/orders.json
python3 -I benchmarks/linux/reader_window.py benchmarks/linux/results/t8-stride/reader-recorded/test.txt
```

For a fresh replay use the dedicated FoundationDB procedure above with
the ignored test `cache::trace::reader_recorded_audio_pairs` and set
`ARCA_READER_ORDERS` to the absolute path of `orders.json`.

## Recorded shuffle with foreground traffic

The [comparison](../linux/results/t8-stride/reader-recorded-load/foreground.txt)
and subsequent [ordinary-only control](../linux/results/t8-stride/reader-recorded-load/drift.txt)
replayed the same two loader orders. Each test ran four pairs with fresh
clusters per arm. An independent uncached gateway issued 120 GETs and
120 PUTs of 64 KiB per epoch, one serial stream per operation on a 25 ms
schedule. Both streams finished within the reader window. All PUT bodies
were checked after timing. Each test covered 1,920 scheduled requests per
operation and 1,536 versioned reader GETs. Pool the two epochs per arm
for each p95, then compare arms. The guard uses scheduled-to-completion
time; post-dispatch p95 is an additional diagnostic.

| First arm | Reader GET sum | Reader job | Foreground GET p95 | Foreground PUT p95 | GET after dispatch p95 | PUT after dispatch p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Ordinary | 0.8708 | 1.0054 | 1.0253 | 1.0983 | 1.1223 | 1.1154 |
| Ahead | 0.8413 | 0.9960 | 0.9784 | 1.0365 | 1.0278 | 1.0383 |

Ratios are median ahead / ordinary within each order. Across all four
pairs, reader GET time fell 14.82%, but total job time fell only 0.07%
and improved in two pairs. Each ordinary arm hit 0 then 3 times; ahead
hit 95 then 95. The ordinary-first PUT p95 exceeded the 5% guard. Keep
lookahead opt-in.

In the separate ordinary-only control, second / first p95 fell outside
0.95–1.05 in two GET pairs and three PUT pairs. In pair 4 the arm PUT
p95 rose from 11.113 to 247.419 ms. In its final epoch 80 PUTs exceeded
25 ms, with dispatch lag p95 279.963 ms and post-dispatch p95 56.768 ms.
Each test recorded 5,760 foreground PUT transaction attempts and zero
application retries. No comparison PUT exceeded 25 ms. These separate
observations do not isolate a causal effect of lookahead; retain the
slow control and repeat under a steadier baseline.

Use the same dedicated database procedure and `ARCA_READER_ORDERS` as
above with `reader_recorded_foreground_audio_pairs` and
`reader_recorded_drift_audio_pairs` separately. Summarize with:

```sh
for mode in foreground drift; do
  python3 -I benchmarks/linux/reader_window.py \
    "benchmarks/linux/results/t8-stride/reader-recorded-load/$mode.txt"
done
```

## Offsetting foreground GETs

The [four ordinary-only runs](../linux/results/t8-stride/reader-offset/)
keep both serial streams at 40 requests/s. PUTs retain the original
schedule. GETs start either on the same tick or 12.5 ms later. The order
was aligned, offset, offset, aligned, with four fresh-cluster A/A pairs
per run. All used the same recorded loader indices. Each row is a separate
run. Overlap counts PUTs whose dispatch-to-completion interval intersects
any GET interval, including a GET from another tick. These are client
intervals, not measurements of simultaneous disk I/O.

| Run | GET offset (ms) | PUTs overlapping GET / 1,920 | GET pairs outside ±5% | PUT pairs outside ±5% | PUT post-dispatch p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1-drift | 0 | 1,920 | 2/4 | 1/4 | 12.074 |
| 1-staggered | 12.5 | 29 | 1/4 | 3/4 | 11.282 |
| 2-staggered | 12.5 | 18 | 4/4 | 3/4 | 9.845 |
| 2-drift | 0 | 1,920 | 3/4 | 2/4 | 10.665 |

The pair counts compare second / first scheduled-to-completion p95 over
240 requests per arm. The last column instead pools post-dispatch times
within a run. No PUT exceeded its 25 ms period or retried a metadata
transaction. Shifting GETs removed nearly all overlap but did not make
either control reproducible within 5%. Keep the original load schedule.
Next quantify p95 uncertainty at the current sample count before using
longer measurement windows. These runs did not enable lookahead.

Run the ignored tests `reader_recorded_drift_audio_pairs` and
`reader_recorded_staggered_audio_pairs` separately in the order above
with the same dedicated database and `ARCA_READER_ORDERS` procedure.

```sh
for run in 1-drift 1-staggered 2-staggered 2-drift; do
  python3 -I benchmarks/linux/reader_window.py \
    "benchmarks/linux/results/t8-stride/reader-offset/$run.txt"
done
```

## Longer ordinary controls and p95 sensitivity

The [extended control](../linux/results/t8-stride/reader-extended/) repeats
the two recorded permutations four times per arm, keeping the cache across
eight epochs. GET and PUT again start on the same tick. This gives 960
scheduled samples per operation per arm (nearest-rank p95 at 912), versus
240 (rank 228) in each earlier aligned control. It extends the number of
three-second windows, not the duration of a continuous foreground stream.
All 7,680 scheduled PUTs finished within 25 ms, with 23,040 transaction
attempts and no application retries. The reader verified 6,144 bodies.

`--block-size` resamples contiguous groups of 10 or 40 scheduled slots
with replacement, **within each epoch and arm**. GET and PUT use the same
selected slots. For each of 2,000 draws (seed 1215), pool each arm's
epochs, recompute p95, then divide second by first. The widths below are
the median across four pairs of the 97.5th minus 2.5th percentiles of
that ratio, in percentage points. Each run is summarized separately.

| Run | Requests per arm | GET width, 250 ms / 1 s | PUT width, 250 ms / 1 s | GET / PUT pairs outside ±5% |
| --- | ---: | ---: | ---: | ---: |
| 1-drift | 240 | 13.26 / 14.84 | 15.58 / 13.75 | 2 / 1 |
| 2-drift | 240 | 13.51 / 16.94 | 14.79 / 16.83 | 3 / 2 |
| Extended | 960 | 6.86 / 7.98 | 7.16 / 7.13 | 3 / 2 |

Extended GET ratios were 1.105, 1.091, 0.908 and 0.972; PUT ratios were
1.008, 0.874, 0.933 and 0.981. For either block size only one of eight
extended pair/operation ranges fit entirely within 0.95–1.05. These
conditional sensitivity ranges cannot estimate variation between runs,
or preserve dependence across block boundaries. More samples narrowed
them but did not stabilize the control. Compare shorter interleaved arms
with the same total request budget before attributing drift to lookahead.

Run `reader_recorded_extended_audio_pairs` with the dedicated database
and orders above. To reproduce the sensitivity ranges:

```sh
for run in reader-offset/1-drift reader-offset/2-drift reader-extended/test; do
  for n in 10 40; do
    python3 -I benchmarks/linux/reader_window.py --block-size "$n" \
      "benchmarks/linux/results/t8-stride/$run.txt"
  done
done
```

## Interleaving short ordinary controls

[Four chronological runs](../linux/results/t8-stride/reader-interleaved/)
each contain eight ordinary two-epoch slots. Each slot starts a fresh
cluster with an empty cache and replays the same two recorded orders.
Both groups have 960 samples per operation per run, as in the extended
control, but now the cache resets after every two epochs. No slot enables
lookahead. The preselected assignment is AB BA AB BA. For comparison,
group the **same** slots AAAA BBBB. These are two analyses of one sample,
not independent experiments. Pool the raw scheduled-to-completion times
before taking p95; ratios are B / A.

| Run | Blocked GET | Interleaved GET | Blocked PUT | Interleaved PUT |
| --- | ---: | ---: | ---: | ---: |
| 1 | 0.9970 | 0.9325 | 1.0654 | 0.9662 |
| 2 | 1.0031 | 1.0403 | 0.0280 | 0.0340 |
| 3 | 1.0630 | 0.9161 | 1.0618 | 0.9398 |
| 4 | 1.1183 | 1.0309 | 1.1072 | 1.0388 |

GET exceeded ±5% twice under each grouping. PUT exceeded it four times
when blocked and twice when interleaved. The median 250 ms / 1 s block
resampling widths in percentage points were 9.22 / 9.67 (blocked GET),
8.18 / 8.23 (interleaved GET), 9.80 / 11.15 (blocked PUT) and 8.81 / 9.48
(interleaved PUT). Interleaving alone did not establish a stable control.

All 95 PUTs over 25 ms occurred in run 2's first slot. Of these, 42 took
over 25 ms after dispatch and 53 crossed the threshold only with dispatch
delay included. Interleaved group A had scheduled PUT p95 382.102 ms,
dispatch delay p95 349.572 ms and request p95 22.819 ms (separate quantiles,
not additive). Maximum dispatch delay reached 999.020 ms. No application
retry occurred across 23,040 PUT transaction attempts. Preserve this
backlog in the comparison; an apparent reduction to 0.0340 occurred with
identical reader behavior. Lookahead remains opt-in.

Run `reader_recorded_drift_audio_pairs` four times in succession on the
dedicated database using the same orders, saving the complete logs as
`1-drift.txt` through `4-drift.txt`. The analyzer checks chronological
windows and identical loader orders before grouping.

```sh
for n in 10 40; do
  python3 -I benchmarks/linux/reader_window.py --interleaved --block-size "$n" \
    benchmarks/linux/results/t8-stride/reader-interleaved
done
```

## Bounding concurrent admission

Previously a burst could start multiple preflights while the live job
count was still zero. `StagingPool::admit` now counts each pending scan
against the job ceiling before the first metadata request. It transfers
that slot to the admitted batch under the same lock as the input budget
check. No accounting lock spans asynchronous I/O. Input bytes and chunks
are still charged only on admission.

The [Linux release test](../linux/results/t8-stride/reader-admission/test.txt)
submitted identical 97-version manifests using `join_all`, with four
job slots and a shared logical ceiling of 97 chunks (25,427,968 bytes).
All returned handles stayed live until the last result in the burst.
Each submission measured its own transaction attempts. The timer covers
admission through the last result, excluding fixture creation and fill.

| Submissions | Admitted | Refused | Admitted attempts | Refused attempts | Elapsed (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 4 | 0 | 776 | 0 | 28.018 |
| 16 | 4 | 12 | 776 | 0 | 26.102 |
| 64 | 4 | 60 | 776 | 0 | 27.066 |
| 64 | 4 | 60 | 776 | 0 | 27.501 |
| 16 | 4 | 12 | 776 | 0 | 27.289 |
| 4 | 4 | 0 | 776 | 0 | 28.168 |

All 144 excess submissions returned the job-limit error without starting
a transaction. Each burst charged 97 versions once and returned usage
to zero on release. These counts cover job-slot refusals; a later
logical input budget refusal can still incur preflight reads. The
[30-case suite](../linux/results/t8-stride/reader-admission/cache.txt)
includes an in-memory pause before a metadata transaction, a concurrent
refusal, cancellation and slot reuse while an earlier job stays admitted.
Run `cache::trace::staging_admission_burst` with `--ignored --nocapture
--test-threads=1` using the dedicated FoundationDB setup above.

Validate the six bursts and reproduce the totals with:

```sh
python3 -I benchmarks/linux/reader_window.py benchmarks/linux/results/t8-stride/reader-admission/test.txt
```

Across the 24 admissions the test recorded 4,656 attempts. The summary
retains each burst's observed attempt count and elapsed time in order;
it does not assume future successful submissions will be retry-free.
