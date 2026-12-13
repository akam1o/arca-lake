# Replaying S3 reads across storage tiers

This is the read-only portion of [T2](../docs/roadmap/tiering-implementation.md).
It targets an isolated distributed test gateway accepting unsigned HTTP
requests. The runner does not provision a cluster, change policies, evict
cache entries or populate source objects. GETs can still trigger cache
fills and automatic tiering.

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
throughput. These traces do not measure GPU input stalls or the impact
of concurrent checkpoint writes.
