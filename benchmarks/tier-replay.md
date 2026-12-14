# Replaying S3 reads across storage tiers

This is the S3 replay portion of [T2](../docs/roadmap/tiering-implementation.md).
It targets an isolated distributed test gateway accepting unsigned HTTP
requests. The runner does not provision a cluster, change policies, evict
cache entries or populate source objects. GETs can still trigger cache
fills and automatic tiering. By default it sends only GETs.

## Prepare a disposable dataset

Build `cargo build --release --locked -p arca-lake-arcabench --bin arcabench`.
Set `S3` and `METRICS` to the test gateway's S3 and metrics URLs. In a
fresh test namespace, create and populate the default set (16 × 8 MiB):

```sh
target/release/arcabench --endpoint "$S3" --workload create-buckets --bucket-prefix tierbench
target/release/arcabench --endpoint "$S3" --workload put --bucket-prefix tierbench \
  --objects 16 --size 8388608 --seed 1
```

Check the PUT summary for 16 successes and zero errors. Use the same
seed, size and key count on all configurations. In particular, do not
run an initial verification GET against a cache intended to start empty.

## Run one condition at a time

```sh
python3 -I benchmarks/linux/tier_replay.py --endpoint "$S3" --metrics "$METRICS" \
  --bucket-prefix tierbench --mode single --trace ranges > single-ranges.jsonl
```

`--mode` labels the operator's configuration. Repeat with `cache` or
`migration` on separately prepared clusters. For migration supply
`--node URL` once per storage node for migration payload counters.
Supply `--controller URL` for leader-reported cache occupancy. Omitted
measurements are null. Keep the gateway free of other reads, including
between phases. Discard trials with restarts, resets, errors or incomplete
output. A decrease detects some, but not all, counter resets.

Replay, archive comparison and reader timing pairs require exactly one
HTTP attempt per scheduled GET or checkpoint PUT in both the measured
and whole-run client counters. Warmup, retries and whole-run rejections
invalidate the comparison even when the final payload size is correct.

Before launching the next client, replay compares its opening counters
with the previous phase's closing counters. Any change in GET byte
counters or decrease in a sampled cumulative counter invalidates the run.
Background migration in `migration` and delayed cache admission rejections
in `cache` may advance in the gap; neither is charged to a phase. This
live check cannot be reconstructed from archived phase deltas alone.

Both replay and comparison reject cache reads, admission rejections or
nonzero sampled cache occupancy outside `cache`, and migration writes
outside `migration`. Migration requires a measured payload delta, which
may be zero. When supplied, occupancy must be sampled at both ends of a
phase; it may fall during eviction. These checks can expose a mislabeled
run, but zero activity does not establish the configured policy.

| `--trace` | Phases |
| --- | --- |
| `release` | Launch, repeat the same hot keys, then switch to new ones |
| `rollback` | Read recent artifacts repeatedly, idle for `--idle-secs N`, read again |
| `scan` | Warm a hot set, scan the remaining keys once, revisit the hot set |
| `shards` | Two sequential passes over all objects |
| `ranges` | Two identical shuffled passes, one `--sample` byte range per key (default 64 KiB) |

Compare phase names and trace SHA-256 values before comparing p99 latency
or [logical amplification](../docs/architecture/object-lifecycle.md#measuring-get-amplification).
`--concurrency 1` (default) preserves submission order. More workers
preserve the request set, not arrival order. Each phase starts a client
process. The rollback counters include the idle interval; client latency
does not. The repeated pass is not guaranteed to be warm: asynchronous
fills may still be pending. Record cache budget, protection, topology,
initial state and policy timings alongside the JSON lines. Keep a trial's
own configuration and source version with it.

## Ordered reader timing

Add `--batch-reads 4 --concurrency 8` to the replay command to group
consecutive trace rows in fours. The last batch can be shorter. Workers
still pull independently, with no barrier between batches. `arcabench`
also accepts `--batch-reads` directly with `--get-trace`.

On a complete verified phase, `arcabench.reader.first_batch_us` measures
from the client measurement start through verification of every row in
the first batch. This excludes trace parsing and process startup. For
later batches, readiness is the latest completion across **all** rows
through that batch. `wait_total_us`, `wait_max_us` and `wait_p99_ms`
describe successive readiness gaps, excluding startup. A later batch
already available behind a straggler contributes a zero wait. `waits`
counts all gaps and `positive_waits` counts gaps above zero microseconds.
One batch has no gaps and a null p99. The p99 is zero when at least
99% of the gaps are zero. Positive values use the same approximate
histogram as request latency.

Keep `tier_compare.py` beside `tier_replay.py` for every replay.
Before emitting each JSON line the runner checks verified GET counts,
wait counters, p99 and the measurement window using the same checks as
the offline comparison. A failed phase stops the run; discard any earlier
lines from that incomplete trial.

These are waits for an ordered consumer that takes no time to process a
batch. They include client verification, not data decoding, model compute
or GPU stalls. Compare the same trace, batch size and concurrency.

For a short instrumentation check, [reader pairs](linux/reader_pairs.py)
alternates the same verified trace with and without reader timing.
Each client must report 33 objects of 262,144 bytes, seed 1 and concurrency
4. Both arms check GET payload and throughput against the scheduled trace
and measured duration before computing the timed/untimed ratio.
Its `--batch-reads` accepts 1–1,022 (default 4) for the fixed 1,023
requests. At least two batches are needed to compare wait p99.
See the [loopback results and setup](reports/2026-12-14-reader-pairs.md).

## Concurrent checkpoint writes

Pass `--checkpoint-prefix` only on a disposable cluster. Create a fresh,
separate bucket first; the writer can overwrite existing keys. Example:

```sh
target/release/arcabench --endpoint "$S3" --workload create-buckets --bucket-prefix ckpt
python3 -I benchmarks/linux/tier_replay.py --endpoint "$S3" --metrics "$METRICS" \
  --bucket-prefix tierbench --mode single --trace shards --checkpoint-prefix ckpt \
  --checkpoint-objects 4 --settle-secs 3 > single-shards-put.jsonl
```

Each phase starts a second client with one writer, the same object size
and seed, and a fresh contiguous key range (0–3, then 4–7 above). The
runner checks PUT completion and byte counts, not subsequent readback.
Both the runner and offline comparison check the writer's seed and
size, concurrency, operation counts, errors, index range and positive
client overlap. The comparison rejects skipped bursts or repeated key
ranges even if all three modes contain the same mistake. Both checks
recompute PUT throughput from the writer's measured duration and require
the sum of its serial PUT latencies to fit that duration. For fewer
than 100 PUTs the nearest-rank p99 must equal the maximum. In particular,
the default four-PUT burst reports its slowest write, not a stable
estimate of a sustained workload's tail.
`checkpoint` contains its arcabench report, first index and overlap of
the two client processes in seconds, including startup. This is a finite
burst, not a constant write rate or proof of simultaneous server I/O.
Compare with a fresh GET-only trial and a standalone PUT baseline; keep
client CPU and network headroom in mind. A phase waits for both clients,
then includes `--settle-secs` in the counter window so asynchronous work
can be observed. Neither waiting time enters the client histograms.

## Three-mode comparison

On disposable Linux hosts the [cluster harness](linux/bench-cluster.sh)
can create each configuration. It **removes** `RUN_DIR` on both hosts
and `FDB_DATA` on A during setup and teardown. Use dedicated, fresh,
absolute paths, a private FDB port and a trusted test network. Set
`HOST_A`, `HOST_B` and `REMOTE_REPO` (same release build on both).
With `NODES_A=3`, `NODES_B=0`, EC 2+1 and 4 MiB chunks, use one row
per fresh setup:

| Mode | `CACHE` | `HOT_TIER` | `CONTROLLER_EXTRA_ARGS` |
| --- | --- | --- | --- |
| single | none | 0 | `--evict-interval-secs 1` |
| cache | repl | 0 | `--evict-interval-secs 1` |
| migration | none | 1 | `--evict-interval-secs 1 --tiering-tier default --tiering-tier hot --tiering-promote-reads 2 --tiering-interval-secs 1` |

Set `GW_EXTRA_ARGS="--access-flush-interval-ms 200"` for all three.
Run `bash benchmarks/linux/bench-cluster.sh setup`, prepare data, replay,
then run `bash benchmarks/linux/bench-cluster.sh teardown` with the same
paths. Forward loopback `/metrics` from B (gateway 9500) and A (controller
9901, nodes 9700–9702 plus 9800–9801 for cache or 9800–9802 for migration).
These tier names and device labels do not imply different physical media.
The short policy intervals help observe movement, not tune production.

```sh
python3 -I benchmarks/linux/tier_compare.py single-ranges.jsonl cache-ranges.jsonl \
  migration-ranges.jsonl > ranges.csv
```

The comparison checks phase completeness, trace hashes, client settings,
checkpoint ranges and observation intervals. It reconciles verified GET
counts with the expected hot set, scan or full pass for each phase,
even when every mode reports the same counts. Keep `tier_replay.py`
beside `tier_compare.py`: the comparison regenerates each trace and
checks its SHA-256 even if all three archives agree. It derives the
range length from streamed bytes per request and uses the recorded
seed and object size to reproduce offsets. Use the same Python version
for replay and comparison. Both accept 2–1,000,000 objects and unsigned
64-bit seeds. Replay checks these bounds before allocating the trace or
launching a checkpoint writer. Shard and range repeats
must preserve the first pass's trace hash and streamed bytes. The
rollback phase alone requires a positive idle window. It also checks
body bytes and throughput with streamed bytes and elapsed time, then
recomputes amplification from cache and durable deltas. These checks
also apply to archives without batch timings. Before writing each JSONL
row, replay checks the GET evidence against gateway bytes and compares
the client's object count, size, seed, concurrency and batch setting
with the requested configuration. When `reader` is present,
it checks uniform batch size, verified operations, wait counts, p99 bounds
and that first-batch time plus subsequent waits fits `measured_s`.
With 1–99 waits, nearest-rank p99 is the observed maximum. For longer
traces the comparison checks that the wait total is possible given the
p99 rank. An uncapped positive p99 must be an upper edge of arcabench's
2% histogram. If capped at the maximum, the ranked wait must fall in
the same bucket as that maximum. Use the same client build for all
trials: the measurement clock now starts
before worker launch, so very short runs can differ from older builds.
The CSV retains its existing columns; read batch timings from the JSONL.
Empty CSV cells mean omitted
measurements. Check topology, initial state, background work and policy
separately. A zero migration delta only covers the observation window.

## Custom traces

Use `arcabench --workload get --get-trace FILE` with the same dataset
arguments. Each line is an absolute decimal index, optionally followed
by a zero-based offset and **length**. For example:

```text
3                 # whole object
1 0 65536          # within a 4 MiB chunk
1 4161536 65536    # straddle the boundary
3                 # repeat a key
```

The entire trace is parsed before I/O. Every response must match the
expected bytes, including the requested range. The client regenerates
whole objects for verification, so check client CPU before interpreting
throughput. These traces do not measure GPU input stalls.
