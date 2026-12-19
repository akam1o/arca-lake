# Native tiering implementation plan

**Implementation status.** [Phase 4](phase-4.md) remains active. This plan
breaks the [product roadmap](../../ROADMAP.md) into reviewable changes.
The IDs below are work items, not releases or issued RFC numbers.
[T1 counters](../architecture/object-lifecycle.md#measuring-get-amplification)
are implemented. T2 has a [verified GET replay harness](../../benchmarks/tier-replay.md)
and a [three-mode smoke comparison with checkpoint PUTs](../../benchmarks/reports/2026-12-14-tier-smoke.md).
[Ordered batch waits](../../benchmarks/tier-replay.md#ordered-reader-timing)
are measured on verified traces. A [batch size sweep](../../benchmarks/reports/2026-12-14-reader-pairs.md#batch-size-sensitivity)
verified 98,208 loopback GETs. Real training stalls, sustained
interference and heterogeneous media remain open.
T3 has an [operator guide](../guide/tiering.md). The first
[range experiment](../../benchmarks/reports/2026-12-14-range-ab.md)
reduced amplification but missed the concurrent PUT latency limit.
The [fixed-writer comparison](../../benchmarks/reports/2026-12-14-fixed-writer.md)
passed that limit but failed the standalone PUT control. With
[equal source setup](../../benchmarks/reports/2026-12-14-equal-setup.md)
the control still varied before any reads. The [4 MiB repeatability
control](../../benchmarks/reports/2026-12-15-repeatability.md) also found
substantial variation in concurrent PUT p99. T4 has an experimental
[read-only planner](../guide/tiering.md#estimate-cache-space-for-a-retained-dataset);
RFC review and live scale testing remain open. T5 and the in-process
batch cursor from T6 support the [0.4.0 development CLI](../guide/tiering.md#stage-or-verify-a-retained-dataset).
Recovery starts a fresh pass over the original manifest. T7 has a local work budget.
T8 has a single-reader prototype. Persistent jobs, physical reservations
and automatic reader integration remain proposals.

### Evidence and next decisions (2026-12-15)

| Item | Evidence | Next decision |
| --- | --- | --- |
| T2 | The loopback reader measures time to first batch separately from later waits. At 64 reads per batch the short trace has just 15 waits. | Fix batch size and concurrency across modes. Use longer traces and a real compute consumer before drawing conclusions about training. |
| T3 | The [12 GiB crossover](../../benchmarks/reports/2026-12-15-crossover.md#repeat-with-12-gib-per-node) reduced median amplification to 0.257 and range GET p99 to 0.647 or 0.773 by order. Concurrent PUT p99 ratios reached 2.297 despite normal admission. The [same-layout control](../../benchmarks/reports/2026-12-15-drift.md#repeat-with-headroom) also varied (0.418–1.294). | Keep 4 MiB. Measure interference on separate foreground reads and writes. |
| T4 | [Remote FoundationDB plans](../rfcs/RFC-016-versioned-dataset-planning.md#paced-updates-at-the-manifest-limit) preserved 10,000 retained inputs during paced overwrites. [Equal 4,225-chunk inputs](../rfcs/RFC-016-versioned-dataset-planning.md#multipart-lookup-cost) took 72 ordinary or 137 multipart transaction attempts. | Measure longer histories and larger traversal budgets before raising limits. Review operator audit requirements before expanding access. |
| R-110 | The [offline rehearsal](../verification/r110-stage4.md#rehearse-the-candidate-order) checks refusal duration, scheduled writes and quiet observations. | Review attribution for full drain separately from progress during refusal. The rehearsal does not qualify a live campaign. |

| Order | Deliverable | Depends on | First users |
| --- | --- | --- | --- |
| T1 | Byte accounting for GET and range reads | Existing cache counters | S3 operators |
| T2 | Repeatable tier comparison and training input trace | T1 | Operators and benchmark authors |
| T3 | Policy guidance and one measured improvement | T2 | Ordinary S3 clients |
| T4 | Reviewed staging contract and read-only dataset plan | RFC before implementation | Operators preparing a job |
| T5 | Version-bound cache fill and verification | T4 | Single-job prototype |
| T6 | Resumable staging with status and release | T2, T5, compatibility review | Single-job operators |
| T7 | Overlapping jobs and bounded reservations | T6 | Shared clusters |
| T8 | Windowed prefetch from reader hints | T7, measured reader trace | Datasets larger than cache |

T3 and T4–T5 can proceed independently. A controller-driven rollout
depends on evidence that foreground requests and reclamation still make
progress under pressure. Keep the [R-110 criteria](../verification/r110-l-design.md)
separate from performance comparisons.

## T1–T3: improve ordinary S3 access first

**T1 · First code PR.** Extend `CacheStats` and its snapshot in
[`backend.rs`](../../crates/gateway/src/cluster/backend.rs) and the read
path in [`read.rs`](../../crates/gateway/src/cluster/read.rs). Reuse the
existing hit, miss, fallback and rejection counters. Count logical chunk
bytes successfully assembled by source (cache or durable) and response
bytes handed to the stream after range clipping. Include cache-disabled
reads. Publish aggregate metrics without object keys or job IDs as labels.
Document cancellation and speculative reads; these are not wire or disk
byte counters.

Acceptance: with two full 4 MiB chunks, a 64 KiB range inside one and a
range crossing their boundary yield 4 and 8 MiB assembled respectively,
each with 64 KiB streamed. Cover cold, warm, corrupt-cache fallback and
cancelled reads. A failed cache attempt must not count as a successful
cache read. Include a metrics scrape test.

**T2 · Benchmark PRs.** First add deterministic request sequences and
content verification to [arcabench](../../benchmarks/arcabench/src/main.rs)
where existing workloads fall short. Then add a runner and report format
under `benchmarks/linux/`. Replay the same keys and request order on a
single durable tier, with read-through cache, and with durable migration.

| Trace | Decision it informs |
| --- | --- |
| A release download burst followed by a new release | Does the cache warm before demand shifts? |
| Recent builds, idle interval, then a rollback | Does demotion free useful space without repeated moves? |
| A one-pass restore alongside hot reads | Does scan traffic displace reusable data? |
| Repeated shard reads and shuffled ranges alongside checkpoint PUTs | Is the bottleneck storage, range amplification or metadata? |

Record topology, protection, cache budget, initial state and policy
timings. Separate cold and warm trials. Report p99 latency, T1 byte
counts, occupancy, migration bytes, admission refusals and impact on
unrelated GET/PUT traffic. Use `--batch-reads` to measure time to first
batch and subsequent waits for a zero-compute consumer. Compare against
a training reader with real decode and compute before inferring GPU stalls.

**T3 · Ship an operator guide first.** Use T2 to document when to enable
the cache, adjust `--cache-admit-after-misses`, or use durable migration.
If tuning is insufficient, select one bottleneck per PR. For example,
test admission changes in [`cache.rs`](../../crates/tiering/src/cache.rs)
for scan pollution, or movement policy in
[`tiering.rs`](../../crates/controller/src/tiering.rs) for repeated moves.
Set improvement and interference limits before the A/B run. Keep a change
only if it meets both and passes cache and tiering race tests. Publish a
negative result when the existing settings suffice.

## T4–T6: one job, one retained input set

**T4 · [RFC-016](../rfcs/RFC-016-versioned-dataset-planning.md), then a read-only planner.** Define manifest entries as bucket,
key and explicit retained version ID. Specify who authorizes each lookup,
what happens after access revocation or source deletion, and how readers
request those exact versions. Begin with operator-managed retention.
Reject unsupported mutable references rather than silently using the
current key. Do not claim an atomic cross-key snapshot.

The [admin dry run](../../crates/cli/src/dataset.rs) uses
[paged metadata lookups](../../crates/metadata/src/ops/dataset.rs).
It reports unique chunks, protected cache bytes needed, placements
already recorded and unresolved entries. An estimate neither reserves
capacity nor verifies availability. Before raising limits, measure memory
and transaction cost for large manifests and long version histories.

**T5 · Version-bound worker.** The experimental gateway method
[`prefetch_version`](../../crates/gateway/src/cluster/read.rs) binds a
retained version, fills its exact chunks through ordinary cache admission,
then reads the cache directly and rechecks placement identity per chunk.
It checks the source binding again before returning. A failed run may
leave evictable copies. Success reports individual read-backs, not a
reservation or simultaneous coverage. Callers supply a maximum chunk count
and logical byte limit, including existing copies. The worker collects
validated descriptors from the planner's paged traversal, checking the
entire input before writing any copies. A multipart object that exceeds
the chunk budget on its last part leaves the first part untouched.
Physical capacity remains subject to cache admission.
The [cache suite](../../crates/testkit/src/suite_cache.rs) submits a
planner binding after an overwrite, compares single and multipart inputs
with versioned GETs, and exercises deletion before fill and unreachable
copies. A [controlled eviction](../../crates/testkit/tests/it/cache.rs)
removes the placement immediately after the verifier's lookup commits
but leaves the physical bytes readable. The successful read cannot earn
coverage because the final placement check fails.

For protected caches, [staging verification](../../crates/tiering/src/cache.rs)
reads every member of one stripe, checks data length, padding and CRC,
and recomputes parity or replicas for comparison. This costs additional
read bandwidth and encoding work. With a second replica or parity member
offline, both fill and verify fail without advancing coverage, even when
ordinary GET can still serve the data from the cache.

**T6 · Process-local batch prototype.** [`StagingBatch`](../../crates/gateway/src/cluster/staging.rs)
preflights up to 10,000 distinct retained generations and checks aggregate
logical bytes and chunks before storage I/O. `advance` processes one
entry. An error or cancellation leaves the cursor on that entry; retrying
reuses recorded copies and verifies them. `restart(Verify).await` resets
coverage without metadata I/O and reads without filling. Restarting in
`Fill` or `AdmittedFill` repeats the entire fill preflight before resetting
the cursor. This catches a lost later version before a cold earlier one
can be written. It uses the original concurrency limit and checks each
generation's chunk count against its existing charge. A rejected or
cancelled restart preserves the prior mode, progress, timings and pool
slot. A successful restart still requires the normal per-entry checks.
Progress records the checked prefix and time
of the last successful step, not simultaneous readiness. Dropping the
batch releases only process memory. It never owns pins, evicts copies,
or persists progress across a restart.

The [interruption test](../../crates/testkit/tests/it/cache.rs) drops a
pending step after population and before read-back, then retries without
increasing cache usage. The [two-input test](../../crates/testkit/src/suite_cache.rs)
checks aggregate limits, manual pins and retry after a missing placement.

The [Linux release run](../../benchmarks/linux/results/t5-cache/) on
2026-12-15 passed 20 cache cases against private FoundationDB on another
VM, plus three deterministic interruption/eviction cases using `MemKv`.
The gateway and storage nodes ran in the test process. Database and data
health were checked before and after the suite. To repeat, point
`ARCA_FDB_CLUSTER_FILE` at a dedicated disposable database: the starter
clears the arca-lake keyspace before each FDB case.

```sh
ARCA_FDB_TESTS=1 ARCA_FDB_CLUSTER_FILE="${private_cluster_file:?}" \
  cargo test --locked --release --features fdb -p arca-lake-testkit \
  --test it -- cache_fdb:: cache::staging:: --test-threads=1
```

In the capacity-refusal case two jobs share one old version. A manual
pin and an evictable copy fill the configured cache budget. The first
fill is refused without cursor progress. After eviction, the test drops
the retry between placement commit and read-back. The other job verifies
the copy without refilling, and a versioned GET returns the original
bytes. Releasing both jobs returns their logical budget; another eviction
removes the staged copy and keeps the manual pin. This exercises local
cancellation, not controller failure or disk exhaustion.

**T6 · Foreground operator command.** The experimental
[`admin dataset-stage`](../guide/tiering.md#stage-or-verify-a-retained-dataset)
executes a single bounded pass with explicit versions. It defaults to
verification. A fill needs an explicit positive capacity and a fresh
controller admission decision. Retrying revalidates bindings and copies
from the start. No persistent state or pin is added. In the
[admission interruption test](../../crates/testkit/tests/it/cache.rs),
throttling after the first chunk commits stops a two-chunk entry before
the second fill. The cursor remains at zero. When normal admission returns,
retry verifies both chunks and inserts only the 11-byte tail.

**Admission timing under interruption (2026-12-16).** Staging now
bounds each publication by its remaining TTL at observation, using a
process-local monotonic deadline. Refreshing the same decision cannot
extend it. In a simulated five-second wall-clock rollback, a 30-second
decision first seen at age 29 seconds still admitted at 999 ms and
refused at 1,000 ms. A fresh generation reopened admission. The
foreground skew allowance remains separate. For throttled PUTs, an
older request timestamp arriving after a newer one no longer moves
the refill clock backwards. At 1 MiB/s after a 3 MiB charge, a delayed
header no longer allows another chunk at 750 ms. At one second the
chunk qualifies with the maximum two-second wait.

The Linux TLS run used ordinary clocks and stopped the controller.
The first 11 bytes were verified before expiry. A new fill refused
the stale record, and verification credited 11 bytes before reporting
`missing_copy`. After controller recovery the marker input was rejected.
Retrying the original versions inserted 4,194,315 bytes and verified
4,194,326 bytes. Reverification inserted nothing. These checks do not
measure foreground p95.

A separate barrier test pauses a fill after placement commit but before
read-back. A second gateway overwrites the same key and reads the new
version, and eviction reclaims the entire three-byte cache. The paused
pass cannot count the vanished copy. Retrying the original binding
refills it and serves the old bytes from cache. This checks progress at
one controlled interruption, not throughput or repair under load.

The `staging_follows_repaired_membership_between_chunks` test pauses
after the first cache insert, replaces a failed member of the durable
2+1 group, then stops a different member. An uncached gateway reads
all 524,299 bytes using the rebuilt member. Before the fix the paused
fill reported only one readable shard: the group changed while the
chunk descriptor stayed the same. On a failed or degraded durable read,
the gateway now checks for a change in that group's members or alternate
readers and retries once against the updated map. The fill verifies all
three chunks without counting an unreadable read, then the version's bytes
are served entirely from cache.

**Version history lookup.** Staging deduplicates the manifest, then
groups up to 64 distinct requests at a time by bucket and key. Repeated
keys share one paged history walk per window, with up to eight walks in flight.
The CLI restores original order before checking for missing versions
and delete markers. A missing bucket is handled like a missing version
in both planning and staging. The later chunk and binding checks still
run; this does not provide a manifest-wide snapshot.

**Distinct-key experiment, withdrawn (2026-12-16).** An experimental
build grouped up to `--preflight-parallelism` distinct keys in one
bucket per transaction. It read the bucket once, probed the newest
history row for each key and fetched only matching data headers at
that read version. A different ID, even on a delete marker, needed a
separate exact history walk. The extra probes for old versions and
the slower paired measurement below did not justify this path.
Independent paged lookups remain in use for distinct keys.

The private FDB history fixture also checked 24 distinct single-version
keys, alternating eight-way independent lookups and shared probes in
ABBA order five times. Transactions fell from 24 to 3, but median
binding time **rose** from 3,236.5 to 3,430.5 µs (2/10 pairs faster;
median paired change +177 µs). This is an isolated binding comparison,
not a CLI wall-time measurement. A marker hiding one old version took
one extra history lookup with parallelism 3 or 8. At 1 the original
24-lookups path applied. An earlier marker or missing version took
precedence over a damaged later header. After restoring the header all
24 bindings resolved. In MemKv a conflict followed by concurrent marker
publication discarded the entire first result and left the neighboring
NUL-extended key independent.
After removing the experiment, tests still check all 24 IDs and indices
at parallelism 1, 3 and 8, marker and error ordering, and recovery after
header repair. The MemKv conflict fixture now deletes the exact version
between attempts and checks that only the NUL-extended key survives.

On 2026-12-16 a Linux release-mode test against dedicated three-process
FoundationDB interleaved 128 versions each of two keys and repeated one
entry across a window boundary. The original eight-way per-version
lookup took 384 transactions versus 12 grouped (32× fewer). In
original/grouped/grouped/original order, elapsed times were 120.073,
12.581, 12.735 and 113.211 ms. After adding missing-bucket ordering
coverage, a fresh run took 92.317, 11.876, 10.912 and 95.213 ms. Both
runs checked every binding and original index. This measures binding
only on version-heavy input, not fill throughput or foreground latency.
Run `bash benchmarks/linux/staging-fdb.sh` from the repository root on
a disposable Linux host with the FoundationDB server, client and Rust
toolchain. It builds the release tests, then runs the history, compatibility
gate reads, commit cadence, damaged
usage, competing fills, concurrent tail reuse, changes during source
reads, multipart root deletion during fill, lost shard reply, storage outage, deletion after
preflight, deletion, malformed placement, malformed map and restore during read-back,
a consumer prefix arriving during a failed reader step, uncontended pooled
fill transaction counts, a missing copy across
a chunk page boundary, map changes during preflight, unknown commit,
placement failure and chunk cancellation
fixtures against separate new loopback
databases on ports 14750–14752. Each test waits for healthy status,
requires an empty database and checks that exactly one test passed.
The script stops the servers and leaves each run directory under
`TMPDIR` for inspection. To limit disk use, pass exact fixture names,
for example `bash benchmarks/linux/staging-fdb.sh damaged_usage_fdb
competing_fills_share_tier_limit_fdb`. Unknown names fail before startup.
The four [planning benchmarks](../rfcs/RFC-016-versioned-dataset-planning.md)
are opt-in. For example, `bash benchmarks/linux/staging-fdb.sh
equal_layouts_on_private_fdb full_manifest_paced_on_private_fdb`
uses separate private databases for the layout and 10,000-entry runs.
`retained_shards_on_private_fdb` and `paced_history_on_private_fdb`
select the 1,024- and 4,096-entry cases. With no arguments the script
still runs only the 24 staging cases.
On a separate test host, set `STAGE_TEST_BIN` to the absolute path of
the matching prebuilt test harness. The script logs its SHA-256 and
checks every selected test name before starting a database. Two health
queries on the build host timed out before the cancellation test ran;
the same binary passed on the separate host. The timeout cause is open.

`staging_gate_reads_fdb` checks that a concurrent first bucket insert
conflicts with a writer relying on an empty bucket range. It then times
the five compatibility keys and first-bucket probe on the same private
database, alternating serial and concurrent reads. The 100 measured
pairs follow ten warm-ups. Times include transaction creation and
commit, excluding record decoding, connection setup and node RPCs.
On the private Linux database, median read time fell from 635.447 to
549.273 µs and p95 from 706.360 to 630.066 µs. Concurrent reads were
faster in 47/50 serial-first and 46/50 concurrent-first pairs. The
empty-range conflict check passed. With no bucket the gate still checks
for a generation before treating a store as empty. These results cover
the compatibility lookup, not a foreground PUT or GET.

`bash benchmarks/linux/staging-fdb.sh staging_commit_cadence_fdb`
isolates metadata write timing on a private plain three-process FDB.
It updates one versioned key in 120-slot phases at 125, 100, 100 and
125 ms. Each slot opens a pending generation, appends one synthetic
4 KiB chunk record and publishes the version. There is no gateway,
controller, storage I/O to shard servers, staging command or HTTP
traffic. The fixture uses fixed logical lease timestamps. It records
all monotonic times in memory and emits them after the last slot.
`python3 -I benchmarks/linux/staging-load.py --commit-cadence
RUN_DIRECTORY/test.log` reproduces `commit-cadence.json`. Each phase
reports finishes after the next scheduled start, extra transaction
attempts, mean, nearest-rank p95 and within-phase correlations at
lags 1–12. Compare lag 4 at 125 ms with lag 5 at 100 ms for the same
500 ms separation. `begin_commit` is nested in the opening operation;
`begin_other` is its residual. `total` excludes `start_lag`. This
control has no staging acceptance verdict.

For each late slot, `misses` splits elapsed nanoseconds from the due
time into `backlog_ns` (the previous update had not finished),
`dispatch_ns` (remaining delay before this update started) and `work_ns`.
The previous finish carries across period changes. `work_alone_late`
compares work with the slot budget. `on_time_without_backlog` subtracts
only the backlog, keeping observed dispatch and work durations. This
is arithmetic on a recorded schedule, not a prediction about a rerun.

On 2026-12-17 all 24 cases listed by `staging-fdb.sh` passed across
fresh three-process databases. Each had healthy status before the test
and no `DiskNearCapacity` event. In the metadata-only control, all
480 slots met their deadlines with no extra transaction attempts.
Opening commit p95 was 6.641, 2.800, 3.625 and 6.706 ms in order.
At 500 ms separation the corresponding correlations were 0.046, 0.670,
0.016 and 0.433. The higher p95 at 125 ms recurred without staging,
but these correlations do not establish a stable 500 ms cycle.

In a later run the space guard stopped the suite after 21 passes.
The remaining three fixtures passed on a separate host with the same
test binary. All 24 databases were healthy before use and none of the
72 trace files reported a capacity warning. The metadata-only control
missed 26 of 480 slots despite zero extra attempts. Seven updates alone
took longer than their slot; 19 more missed due to late starts. The
slowest took 681.804 ms, including 205.858 ms in the opening commit
and 465.195 ms in append. A workspace regression was also running on
the shared physical host. This is not an isolated performance result.
Replaying the 26 misses, subtracting only the preceding update's
unfinished time brought all 19 late-start misses within budget. The
largest carry-over was 556.888 ms.

After the cluster ID and epoch checks, all 24 fixtures passed on one
VM using six private databases on root and 18 on the data filesystem.
All were healthy before use and the 72 traces had no capacity warnings.
With the workspace regression finished, the root metadata control had
no misses or extra attempts across 480 slots. Opening commit p95 was
6.784, 3.531, 2.402 and 5.270 ms. Total update p95 was 14.334,
10.897, 8.955 and 11.401 ms. This run used a different VM from the
one with 26 misses, so the change cannot be attributed to concurrent
load alone.

An injected malformed bucket record at index 68 previously masked a
missing input at 65 because the failed lookup sorted first by bucket
name. The CLI now consumes lookup groups by first occurrence and checks
failures alongside missing versions and delete markers in manifest
order. The Linux fixture also moved the corrupt bucket to index 65,
confirmed a batch lookup error there, then cleared the injected record
and confirmed a missing-version result. All three fixtures passed on
2026-12-16. The history comparison retained the 384 versus 12 transaction
counts (81.398, 9.577, 9.206 and 80.479 ms in the original order).

**Failure diagnostics (2026-12-16).** The gateway tags staging failures
at the failed operation. The CLI uses these tags for `capacity` instead
of inferring it from a process counter, and maps known `check_failed`
causes to bounded `check_reason` codes. The Linux TLS smoke test reported
`missing_copy` for cold verification and `read_back` with the cache node
offline. Both stopped at index zero without inserts. Recovery refilled
4,194,315 bytes and verified both chunks. An oversized chunk and a copy
on another tier produced distinct preflight errors before any new write.

All four private FoundationDB fixtures passed after adding deletion
between preflight and execution. With a duplicate at index 1, deleting
the retained version at index 2 yielded `version_gone`, one verified
byte and one byte charged. A fresh invocation rejected index 2 as
missing before execution. The 44-byte latest object remained readable.

**Final read-back boundary (2026-12-16).** `Retained::confirm_readback`
reads the last placement and group together with the bucket and exact
version record using one `get_many`. Earlier chunks retain individual
post-read checks. A zero-chunk input still checks its binding separately.
For a warm two-version, three-chunk invocation, measured metadata
transactions fell from 21 to 19 on MemKv; Linux FoundationDB also took
19 after the change. The count covers `execute`, not backend startup.

`delete_during_readback_fdb` holds the last cache shard read, deletes
the retained version and releases the read. For both a two-chunk
ordinary input and a 1,025-byte two-part input, the pass reported
`version_gone` at original index 2, credited only the one-byte prefix
and inserted nothing. The multipart check uses the part generation for
the copy and the root for the binding. Rechecking the surviving version
worked and the 44-byte replacement remained readable. The read-back,
damaged usage and placement failure fixtures passed on private Linux FDB.

With `STAGE_CHURN=1 STAGE_KEEPALIVE=1 STAGE_FIXED=verify`, all 480
signed pairs matched within deadline, 4 MiB stayed cached and no
inserts or evictions occurred during measurement. CLI p95 was 73.238
and 74.169 ms. Foreground PUT p95 rose 44.92% and 6.42%; GET rose
19.02% and 5.88%. In the first comparison mean gateway `begin_put`
rose from 5.021 to 6.504 ms and shard writes from 2.407 to 3.018 ms.
Reducing transaction count did not bring this run within the 5% limit.

**Restore during read-back (2026-12-16).** With the final shard read
held, changing the incarnation and returning to `Active` while keeping
all version and placement keys initially produced no `cluster_changed`
diagnostic. The final `get_many` now also checks the cluster record
against the backend's startup incarnation. A missing state, `Restoring`
or an incarnation mismatch fails the input. Admitted fill requires
`Active` even on a cache hit. An already stale backend is rejected
before binding. A zero-chunk input checks the cluster and binding in
one transaction; the metadata test covers both phases and a new
incarnation.

On MemKv and dedicated Linux FoundationDB, a warm fill stopped when
the phase changed to `ReadOnly`; verification in that phase succeeded.
After `mark_restoring` and a fixture transition back to `Active` during
the last read, the old backend reported `cluster_changed` at index 2
with only the one-byte prefix checked. A new backend verified 262,156
bytes without insertion or a usage change. This exercises the metadata
transition, not backup restoration or node recovery. The separate
read-back deletion fixture still measured 19 warm transactions.

**Reuse between missing chunks (2026-12-16).** Previously a fill
rechecked placement before durable I/O only when the chunk would not
fit. `concurrent_tail_reuse_fdb` pauses one backend's first cache write
while another fills the entire 262,155-byte version. The 524,288-byte
limit leaves room for another tail. With durable reads of the 11-byte
tail faulted for the delayed backend, the original pass failed locally
with `source_read` even though the winner had already verified the tail.

`staging_probe` now reads placement and cluster state alongside usage
in the same transaction. On MemKv and dedicated Linux FoundationDB the
delayed backend issued no source read or cache write for the tail,
read it back once, and verified the whole version with zero insert
credit. Usage was 262,155 bytes and reconciliation found no orphan.
The first write was already in flight; the probe cannot eliminate
all duplicate I/O. In the same fixture, switching to `ReadOnly` after
preflight stopped a cold pass with `cluster_changed` before any shard
read or write. The competing capacity and damaged usage fixtures also
passed on separate private databases.

**Changes during durable reads (2026-12-16).** Holding the source
read for the last 11 bytes and switching to `ReadOnly` used to allow
one cache write before publication failed. Admitted fills now repeat
the probe after a successful durable read, adding one transaction per
such chunk. Both probes check the selected group when a copy is absent.
`changes_during_source_read_fdb` observed zero tail writes by the
delayed backend after a phase change, group sealing or another backend's
publication. The first two stopped with `cluster_changed` and
`target_changed`, respectively, leaving 262,144 bytes cached. The
winner added 11 bytes; the delayed pass verified 262,155 bytes without
insert credit. Reconciliation found no orphan. All 13 private Linux
FoundationDB fixtures passed.

With persistent signed HTTP and fixed fill (30 MiB per active interval),
all 480 foreground pairs matched, but 38 missed the 125 ms deadline
in the first active interval. PUT p95 rose 878.04% and 15.50%; GET
rose 19.32% and 8.61%. Mean gateway time increased across begin,
shard write, append and commit in the first comparison. This run does
not isolate the cost of the extra probe.

`late_slow_pair` counts pairs taking over 125 ms from actual PUT start
to GET completion (20); `late_start_only` counts the remaining misses
(18). Maximum start delay was 590.241 ms and scheduled-to-completion
p95 was 661.905 ms. Replaying 12,000 recorded pairs reproduced the
original deadline counts. A subsequent `STAGE_CONTROL=1` run had
zero misses across 480 pairs, yet PUT p95 varied +0.65% and +11.59%,
GET −2.94% and +6.30%. Keep the original all-pair 5% gate.

**Multipart deletion during fill (2026-12-16).** Deleting the root
while the last part's cache write was held used to allow the last
byte to be published before final verification failed (1,026 bytes
inserted instead of 1,025 including the one-byte prefix). Admitted
fills now read the exact bucket and root version keys in both source
probes and as conflict-bearing reads at publication. These reads use
the existing transactions. The part's committed generation alone is
insufficient.

`multipart_deleted_during_fill_fdb` on MemKv and private Linux
FoundationDB deleted three two-part roots at different boundaries.
During source I/O, the tail had no cache write. During cache I/O,
publication refused the tail. Both reported `version_gone` at index 2
with only the one-byte prefix verified. With publication delayed past
`commit_unknown`, deletion conflicted with the pending transaction;
reconciliation reclaimed one unreferenced shard. No tail placement
survived. Usage was 3,073 bytes (prefix and three earlier 1,024-byte
parts). Each retry rejected the deleted version before execution;
the survivor needed no new writes.

The rebuilt Linux CLI inserted 60 MiB in a fixed fill run, evicted
456 chunks and finished at 3 MiB. All 480 signed pairs matched within
deadline. PUT p95 changed +7.42% and −4.29%; GET changed +31.84% and
+8.04%. The latency gate still fails. This does not supersede the
earlier 38 misses or establish the cause of the variability.

**Linux pressure and verification batch size (2026-12-16).** Add
`STAGE_PRESSURE=1` to `STAGE_CHURN=1 STAGE_KEEPALIVE=1` to capture
`/proc/pressure` totals before and after each timed interval. Raw
snapshots are in `phase-N.json`. `pressure.stall_pct` in `churn.json`
uses elapsed monotonic time, not the kernel's rolling averages.
`some` means at least one task stalled. These are host-wide values,
not time attributed to staging. `child_cpu_ms` counts user and system
CPU of children reaped by the Python driver during the interval,
including usage probes, excluding the separately launched servers.

When `/sys/dev/block/<major>:<minor>/stat` is readable for the run
directory's filesystem, `pressure.block` also reports that device's
counter deltas. `write_sectors` uses 512-byte units. `write_ms` and
`flush_ms` are accumulated request times, not percentages of elapsed
time; concurrent requests can overlap. `busy_ms` and `weighted_ms`
are separate kernel I/O counters. Flush fields may be absent on older
kernels or zero for partitions. Missing device visibility leaves the
block record absent. These are not per-process measurements. Sampling
only at interval boundaries adds no per-pair probes. Replay checks
device identity, counter continuity, non-overlapping snapshot coverage
and agreement with saved pressure and PUT summaries. It recomputes
the maximum and p95 of start delay and scheduled response time as
well as all three deadline counts.

On the same Linux VM data volume with private FDB, 1,440 signed pairs
matched within deadline. The middle two intervals per run showed:

| Workload | CPU some (%) | I/O some (%) | PUT p95 change | GET p95 change |
| --- | --- | --- | --- | --- |
| `STAGE_CONTROL=1` | 0.358 / 0.341 | 2.201 / 2.057 | +3.58% / +0.09% | −0.79% / −8.88% |
| `STAGE_FIXED=verify` | 0.691 / 0.681 | 2.805 / 2.455 | +8.58% / +30.68% | +15.39% / +13.11% |
| `STAGE_FIXED=fill` | 1.222 / 1.173 | 4.188 / 4.034 | −3.26% / +13.59% | +17.13% / +8.95% |

Memory pressure rounded to zero. I/O stalls increased during fill,
but warm verification also missed the gate without placement churn.
The runs do not establish a single bottleneck.

`STAGE_VERIFY_GROUP=2` with fixed verify combines adjacent manifests:
15 commands at 940 ms instead of 30 at 470 ms. This also halves usage
probes. Each active interval still verifies 240 entries (30 MiB).
Replaying the recorded batch indices against the manifests confirmed
the original version sequence in each run. All 960 foreground pairs
matched within deadline. Paired then single runs used 1,702.634 and
2,549.077 ms total child CPU across both active intervals (33.2% less
with pairing). PUT p95 changed +5.76% / +4.87% versus +6.91% / +6.24%;
GET changed +8.84% / −3.17% versus +8.96% / −1.87%. Neither passed.

**Warm verify without external usage probes (2026-12-16).**
`STAGE_VERIFY_PROBE=0` is restricted to `STAGE_FIXED=verify`. It skips
only the pre-batch `cache-usage` subprocess. The harness still checks
usage, live shards and evictions at phase boundaries. Without probes,
`command_slip_*` measures start delay against the schedule. With
`STAGE_CHURN=1 STAGE_KEEPALIVE=1 STAGE_PRESSURE=1` on the Linux root
volume, both group sizes verified the same sequence of 240 entries per
active interval. All 960 signed pairs matched on time; occupancy stayed
at 4 MiB, with zero probes or evictions in the timed windows.

| Commands per active interval | Child CPU across both (ms) | PUT p95 change | GET p95 change |
| --- | ---: | --- | --- |
| 30 × 8 entries | 1,860.755 | −13.86% / +5.44% | +9.78% / +2.01% |
| 15 × 16 entries | 1,311.819 | −5.56% / +14.32% | −3.83% / −5.37% |

Pairing reduced child CPU by 29.5% even without usage probes. PUT
still missed the gate. The earlier probe-enabled runs used another
volume, so their difference cannot be attributed to the probes alone.

**First placement and map lookup (2026-12-16).** Read the first
placement and map version together when starting verification of
each nonempty input. If the map differs, reload it and fetch the
placement again before node I/O. Keep the checks after shard reads.
Warm verification of two versions and three chunks took 17 transactions
instead of 19 on MemKv and private Linux FDB. Sealing and reopening the
target refreshed the backend map each time and verified 262,156 bytes
without insertion. The deletion races still stopped at index 2.

On a second Linux VM, using one release binary and volume, compare
`STAGE_VERIFY_GROUP` × `STAGE_VERIFY_PROBE` with the warm workload
above. Each active interval checked 240 entries and retained 4 MiB
without eviction. All 1,920 foreground pairs matched.

| Group / probe in run order | Child CPU ms | PUT p95 change | GET p95 change | Late / 480 |
| --- | ---: | --- | --- | ---: |
| 1 / 1 | 2,425.787 | −71.31% / −1.20% | +13.13% / +7.74% | 2 |
| 1 / 0 | 1,668.126 | +8.20% / +0.81% | +5.61% / −4.92% | 0 |
| 2 / 0 | 1,246.669 | −14.38% / +2.59% | +2.25% / −5.11% | 0 |
| 2 / 1 | 1,612.655 | +4.11% / −0.82% | +11.75% / −5.77% | 0 |

Both misses were in the first idle interval (PUT p95 64.343 ms);
its large apparent improvement is not evidence of acceleration.
Only paired verify without probes met both 5% comparisons here.
It missed on the earlier VM. Repeat before drawing conclusions;
this matrix neither isolates the map change nor measures cold fill.

**Repeatability and pacing (2026-12-16).** `STAGE_FIXED=verify` now
accepts `STAGE_VERIFY_ORDER=ABBA` (default), `BAAB` or `AAAA`. A is
idle with the same 4 MiB prefilled, B runs verification. In
`verify-comparison.json`, each B is compared with its adjacent A
within the same half of the run. The all-idle control compares middle
to outer phases and reports a null verdict. The 5% decision uses the
integer nanosecond p95 of all 120 requests per operation per phase,
without rounding percentages or discarding late pairs. `late` is
reported separately. Run `python3 -I benchmarks/linux/staging_load_test.py`
for direction, threshold, control and deadline tests.

With `STAGE_CHURN=1 STAGE_KEEPALIVE=1 STAGE_PRESSURE=1 STAGE_FIXED=verify
STAGE_VERIFY_GROUP=2 STAGE_VERIFY_PROBE=0`, vary `STAGE_INTERVAL_MS`
(0–40) only for timed verification. Each active phase still schedules
15 commands at 940 ms intervals and verifies 240 entries. All 3,360
foreground pairs matched; occupancy stayed at 4 MiB without eviction.

| Interval ms / order | PUT p95 change | GET p95 change | Late / 480 |
| --- | --- | --- | ---: |
| 0 / AAAA | −5.78% / +14.27% | −3.90% / −5.72% | 0 |
| 0 / BAAB | −3.74% / −79.03% | −2.05% / +12.75% | 3 |
| 0 / ABBA | +6.38% / −8.15% | −1.05% / −5.71% | 0 |
| 10 / ABBA | −12.53% / +8.26% | +12.64% / +7.64% | 0 |
| 40 / BAAB | +4.51% / +3.24% | +5.55% / +7.47% | 0 |
| 40 / ABBA | +21.45% / +11.73% | +5.78% / −2.55% | 0 |
| 10 / BAAB | −2.24% / +2.48% | +8.55% / +1.40% | 0 |

The earlier pass did not repeat. All three misses occurred during
the second idle phase of unpaced BAAB (PUT p95 86.228 ms, I/O
`some` 6.336%). The first external control check misread the random
log suffix as part of the order; rechecking the original trace using
the explicit order confirmed no commands ran. Paced commands started
within 0.332 ms of schedule and completed inside their phase, but
neither pacing setting passed. Do not change the default interval.

**CLI timing split (2026-12-16).** `timings_us` measures disjoint CLI
phases. The load driver checks that their sum fits the command wall
time, retains the residual as `outside`, and sums each phase in
`command_total_ms` (the residual was subsequently split as below).
With eight warm inputs and no pre-batch probes,
60 commands averaged 1.506 ms for metadata open, 11.359 ms for backend
open, 4.020 ms for preflight, 25.405 ms for execution, 0.035 ms for
backend shutdown and 20.511 ms outside those timers. The residual
includes driver overhead, process startup and exit; it cannot all be
attributed to FoundationDB. All 480 pairs matched on time but PUT p95
rose 3.03% / 27.97% and GET rose 9.29% / 10.09%.

Before splitting out metadata open, mean execution for 8 / 16 warm
entries was 25.403 / 48.904 ms, versus 100.994 ms for eight cold
entries. Across those three runs all 1,440 pairs matched; six missed
deadline in the initial idle interval of the fill run. Expiry after
11 bytes returned `stale_record` with 31,987 ms pacing inside
32,000,978 µs execution. Retry inserted 4,194,315 bytes; verify added
zero.

**Process exit and batch size (2026-12-16).** The driver now timestamps
stdout readiness and child reaping for `dataset-stage`. `before_output`
is the time before readiness less the five CLI timers; `output_to_exit`
includes draining the pipe and waiting for the child; `after_exit`
includes JSON parsing and checks. Readiness is a parent observation,
not an exact timestamp of the child's write. A single 15 s deadline
covers both waiting for output and completion. The Linux path drains
the pipe before waiting on a pidfd, including when output exceeds the
pipe capacity. Nonzero exit after valid JSON still fails the benchmark.

For 60 eight-entry warm verifies without probes, the three residuals
averaged 4.556 / 16.563 / 0.046 ms with timed `communicate`, then
4.647 / 16.495 / 0.055 ms with pidfd. Both runs had zero late pairs;
GET p95 still rose 8.79% / 9.02% with pidfd. In a separate diagnostic
smoke run, nine traced commands reached `exit_group` 0.48–0.73 ms after
their last stdout write, but the tracer observed exit 13.39–31.03 ms
after the write. These timings do not identify a kernel cause. Keep
the existing runtime shutdown and FoundationDB exit protocol.

`STAGE_VERIFY_GROUP=3` cycles across the same four warm manifests,
including wraparound, in ten commands of 24 entries per active phase
at 1,410 ms intervals. Compare with group 2, both without probes or
pacing. All 1,920 pairs matched. The recorded manifests reproduced the
same sequence of 480 entries across the two active phases of each run.

| Group / order | PUT p95 change | GET p95 change | Late / 480 |
| --- | --- | --- | ---: |
| 2 / ABBA | +6.02% / +1.05% | +8.40% / +11.03% | 0 |
| 3 / BAAB | +4.37% / −4.36% | −5.66% / +0.76% | 0 |
| 3 / ABBA | −3.20% / +9.62% | −5.02% / +5.23% | 0 |
| 2 / BAAB | +489.60% / −23.98% | +10.24% / +13.57% | 6 |

Across both orders, grouping three reduced child CPU by 13.2% and
total output-to-exit time by 35.6% compared with two. Only one run
passed. All six late PUTs started outside the CLI windows in the first
active interval of 2 / BAAB (five slow pairs, one delayed start).
Host I/O `some` reached 8.862% versus 1.385% in the adjacent idle
interval. Temporal separation does not rule out delayed contention.

**Execution breakdown (2026-12-16).** The driver checks the nested
`execution_us` counters against execution time including pacing, and
reports `execution_total_ms`. In ABBA with 480 entries per run, warm
verification (group 3, no probes) averaged 1.120 ms for records, 0.580
ms for shard readback and 1.234 ms for other verification checks per
entry. Cold fill averaged 1.158 / 0.562 / 1.344 ms respectively plus
9.019 ms for population (60 MiB inserted). All 960 foreground pairs
matched on time. PUT / GET p95 changes were +11.89% / +4.41% and
+2.67% / +2.14% warm, +7.05% / +17.97% and −7.01% / +2.36% cold.
Neither passed. Record traversal and verification checks together
accounted for 80% of warm execution; these are wall times, not direct
measurements of database latency.

**First target at binding check (2026-12-16).** Read-only verification
now reads the first placement and map version in the final traversal
transaction with the bucket and root version. All visitor calls still
precede this transaction. A map mismatch forces refresh and reread;
fill still looks up placement after population. The final post-I/O
checks remain independent. Two versions / three chunks took 15 rather
than 17 transactions on private FoundationDB. Deletion, restore and
cancellation fixtures passed.

With group 3 and no probes, mean execution per entry was 2.544 ms
in ABBA (previous run 2.939 ms) and 2.462 ms in BAAB. The combined
lookup is now counted in `records`. All 960 foreground pairs matched
on time. ABBA passed (PUT +3.24% / +3.96%, GET +1.34% / −2.18%).
BAAB failed (PUT +4.09% / −3.87%, GET +12.78% / −0.41%).

**HTTP timing and fixed slots (2026-12-16).** With persistent HTTP,
`churn.json` now includes `http`: for each operation, the request at
the wall-time p95 rank, its elapsed nanoseconds before sending (including
signing), sending, receiving and parsing response headers, and reading
the body, plus the means over all requests. The four components are for
one request, not separate percentiles. Header time includes server and
client work; the client may buffer body bytes while reading headers.

Repeating group 3 with probes off and no pacing, `STAGE_CLI_WORKERS`
can now constrain just the timed verify processes, leaving initial fill
and servers alone. All 2,880 foreground pairs matched on time. Each
reported decomposition summed to the 114th of 120 wall times.

| Workers / order | PUT p95 change | GET p95 change | Child CPU ms |
| --- | --- | --- | ---: |
| default / BAAB | +0.29% / −15.15% | +3.23% / +1.34% | 1008 |
| default / ABBA | +2.32% / +15.89% | +10.36% / −1.88% | 1034 |
| 1 / ABBA | +13.38% / −1.23% | +7.99% / −7.30% | 961 |
| 2 / BAAB | −17.26% / +12.37% | +3.85% / +10.12% | 1000 |
| 2 / ABBA | −3.20% / +0.87% | +7.97% / −6.89% | 983 |
| 1 / BAAB | +4.82% / +2.40% | +7.87% / −5.04% | 987 |

Only default BAAB passed, reversing the previous result. In default
ABBA, response headers accounted for 263 µs of the first 301 µs GET
difference. Fewer workers did not consistently improve either p95.

**CPU affinity diagnostic (2026-12-17).** On the four-vCPU Linux VM,
`STAGE_CLI_WORKERS=4` and `STAGE_CLI_CPUS=0-3` or `0` applied `taskset`
only to timed verify commands (group 3, probes off). BAAB ran with
all CPUs then one; ABBA reversed that order. Both gate fields were
null. All 1,920 pairs met their deadlines; none of the 12 traces had
capacity warnings. In both configurations 7/16 GETs in the first
50 ms of scheduled command windows exceeded their interval p95.
Median differences from paired controls were +181 µs with four CPUs
and +264 µs with one. Among GETs starting before command output the
counts were 10/24 and 9/20. Restricting the CLI to CPU 0 did not
remove the concentration. Other processes could still use CPU 0.

`verify-comparison.json` also reports `scheduled`: match pair indices
against the adjacent control by planned offset. Split by whether the
pair was due in the first 100 ms after a scheduled batch start, not
actual overlap, and include the final idle tail in `rest`. This
exploratory split was chosen after measuring the runs. Replaying the
six traces above, the nine near-start slots had higher mean GET latency
in all 12 comparisons (+304 µs overall), versus −5 µs for the other
111 slots. PUT differences averaged +1,616 and −44 µs respectively.
An additional AAAA control with zero commands had near-start GET
differences of +257 / −502 µs. All 480 pairs matched but six were slow;
PUT p95 ranged from 21.749 to 97.938 ms with I/O `some` up to 5.754%.
The diagnostic does not establish causality or affect the full p95 gate.

**Multipart cleanup ownership (2026-12-17).** A damaged expiry record
could combine an old initiation timestamp with a newer upload ID. The
sweep now checks the stored key against the decoded bucket, object key
and upload ID. After completion, cleanup validates the root once per
nonempty batch. A retiring root can still own references. A missing
root, a root from another upload of the same key or a part used as a
root blocks cleanup. The GC reference check also verifies the owner of
a replacement part before treating a superseded generation as unused.
In the two-upload regression, restoring the original root and reference
let cleanup discard one redundant record, then zero on retry. Both
listed generations remained committed.

For a committed root, a missing reference is ambiguous: the part could
have been omitted from Complete or its reference could have been lost.
On the first such gap in a cleanup transaction, validate the declared
manifest (at most 10,000 references) and retain the sorted part numbers
and generation IDs for that transaction. Subsequent sealed records
use the validated index instead of rereading individual references.
The single-generation GC check searches the manifest directly without
building the batch index. Refuse retirement if the manifest is incomplete
or names the generation under another number. The GC check applies the
same rule in its own transaction. Fully listed batches need no extra
scan. A retiring root may already have been partially drained by GC.
Sparse uploads can incur another manifest scan in each cleanup batch
and in separate GC checks for unlisted parts.

On private FoundationDB, Complete selected the 256 even-numbered
parts of a 512-part upload. Redirecting sealed record 512 to part 2
made cleanup reject the batch and left all 512 records present.
After restoring that record, two cleanup calls processed 512 then
zero records, and the selected manifest still matched the original.

On private FoundationDB, a synthetic 10,000-part upload completed in
one transaction. Removing reference 512 caused cleanup of the first
512 sealed records to fail. Records 1, 511 and 512 were still present.
After restoring the reference, the entire manifest matched its original
contents and cleanup processed all 10,000 sealed records. After deletion,
all 10,000 part generations became collectable. This tested metadata
only, without writing the corresponding object payloads.

The Linux all-features test binary then exercised 40 multipart and
40 ordinary inputs on private FoundationDB, with one to 16 concurrent
readers. Across 744 reader steps per workload, readers collectively
credited exactly the missing 10,486,200 and 10,485,760 bytes respectively.
Warm fill and verify credited no new bytes. Reads after each group hit
all chunks. With a four-job pool, both 64-request admission bursts
refused 60 jobs before any metadata transaction. These are correctness
checks with a debug build, not foreground performance measurements.

**Retirement and pending lease boundaries (2026-12-17).** Injecting
older retirement queue entries for a deleted ordinary object and a
multipart root allowed three shard deletes during grace. Discovery
still uses the queue, but the controller now compares the generation
header's retirement time with the cutoff in the existing root-step
transaction, before even the first part reference can be cleared.
The repeat preserved all shards and the part reference until grace
elapsed, then collected both objects. The test removed its injected
queue entries before the positive control; GC does not repair them.

**Retired chunk identity.** In a test cluster a two-chunk object was
overwritten with a single chunk. Copying the live chunk record over
the last retired record redirected GC: nine shards fell to three.
The controller now decodes each chunk key and checks its recorded ID
against the generation prefix and index before issuing any delete for
that generation. This permits sparse aborted writes. It does not
distinguish generation IDs sharing the same 12-byte chunk ID prefix.
The repeat kept all nine shards for a foreign ID, a wrong index in the
same generation and a key with a trailing byte. After restoring the
records GC deleted the six old shards and the current GET matched.
Reconciliation and scrub also reject a record with a mismatched ID
instead of treating a different placement as proof that the queried
shard is unused. A batch still classifies its other valid rows.

The repair lookups and restore walk also check chunk identity. An
undecodable first generation key now stops the affected lookup or
restore walk instead of reporting absence. A malformed prefix in a
batch does not change the result for an unrelated empty prefix.

**Restore verification.** Two faults let the controller finish in
`ReadOnly` despite an unreadable chunk. The metadata walk skipped a
placement with no matching durable group. It also treated a shard with
the right chunk ID but the wrong member index as evidence that the
presence walk had checked the stripe. That walk considers only each
member's own index.

Verification now counts a missing durable group as unreadable without
queuing repair against an unknown membership. For a known group the
metadata walk seeks immediately before each expected shard key and
matches the full key in live and quarantine listings. An orphan with a
foreign index remains untouched. The presence walk also charges
unreferenced chunks against the page budget, so a run of orphans
cannot defer the next checkpoint indefinitely.

The same walk checks index continuity, byte offsets, declared count
and total length for committed objects and parts. A missing first or
last row previously left only well-formed IDs to inspect, and the walk
accepted a partial manifest. A layout error now stops the page before
the cursor advances. Pending appends do not have final totals, and a
multipart root carries its bytes in parts rather than inline chunks.

Two more restore fixtures used the wrong coding scheme on an intact
stripe and the wrong data/parity split on a stripe missing one member.
The controller previously finished in `ReadOnly`. Verification now
skips repair scheduling for a conflicting profile and reports each
chunk once in the records pass, including when no shard was listed.
With one entry per page it finished in `RecoveryRequired`, reported
both chunks, queued no repairs and retained all five remaining shards.

Replacing the parity member with the first data member's node ID
also let verification finish in `ReadOnly` with two intact data
shards. Verification now rejects repeated node IDs before scheduling
repairs and reports `profile-mismatch` in the records pass. All three
original shards remained intact. Cluster listings now check the same
node and group key bindings as the gateway map snapshot.

**Allocator and fencing boundaries.** A malformed group counter
previously selected ID 1 even on a populated cluster. Tests reset,
removed, truncated and exhausted both counters and attempted node
registration and both forms of group creation. Each operation now
fails without changing the routing records or map version. Allocation
checks the node listing or a one-row range starting at the proposed
group ID. This detects a counter behind live records, not reuse of
IDs whose records have all been deleted.

The restore walks now advance to the next phase after group `u64::MAX`
instead of trying to increment its ID. An exhausted **epoch** requires
a different outcome: there is no higher fence. With the maximum epoch
in metadata or on a responding member, the controller stayed in
`Restoring` and preserved the group and all three shards. Member
replacement uses the same checked increment before reserving capacity
or fencing nodes. An exhausted intent left by an older build cannot
be settled by wrapping its epoch to zero.

**Interrupted member replacement.** A stale settlement for another
slot or replacement at the same epoch could clear the recorded move.
The intent scan also accepted a value filed under a different group
ID. Both cases reproduced in metadata tests. The scan and point reads
now validate key ownership. Settlement and member commit compare the
slot and replacement with the open intent, and a callback cannot
publish an unrelated membership change. Refusal leaves the intent,
group and map version intact. A retry after the group has already
advanced still returns the newer group without applying the change.

**Repair capacity accounting.** A misfiled epoch intent could make
the reservation sweep release a pending move. A reservation filed
under the wrong group was also accepted during accounting. Point
reads and scans now check reservation ownership and byte counts;
the sweep checks the group and intent keys before treating a move
as finished. A full `u64::MAX` reservation previously left room for
one more byte when the target's room was also `u64::MAX`. The
admission sum now rejects overflow, and an unrepresentable per-node
total stops accounting. Only the aggregate monitoring gauge saturates.

**Failure-domain ownership.** A replacement of slot zero in group
one advanced its epoch from one to two using a failure-domain record
belonging to group two. Domain scans, operator updates and the move
transaction now reject a key/owner mismatch. The move also verifies
the node IDs of the target and remaining members before using their
labels. Injecting a wrong owner for the domain, a remaining node or
the target left the group, map version and pending intent intact.
Restoring the records allowed the original move to commit.

**Node removal.** A decommissioned record for a different node under
node one's key allowed an active node one to be unregistered. Point
lookups and scans now check the owning node on drain and retirement
records. A misfiled decommission or quarantine record blocks removal
and rejoin without changing the record or advancing the map. Removal
uses the same checked retirement read for its idempotence and state
checks.

**Node identity ownership.** A record for another node under the
requested key could be acknowledged when its token matched. Identity
lookups and scans now check the key against the embedded node ID.
Rejoin checks ownership before either keeping or clearing the identity.
A refusal preserves the retirement, identity and map version. Explicit
replacement by the existing operator or restore path remains possible.
The gateway still treats a failed identity scan as best effort: it
keeps the last successful observation rather than installing a partial
set of identities.

**Replacement completion.** The controller reads the group map before
it scans replacement requests. In a regression test, the map still
showed node one, while a new request named its successor, node four.
The controller incorrectly reported completion and erased the request.
It now checks the exact request and current group together before
clearing it. The group must be active and another node must hold the
specified slot. An absent group or slot is not evidence of completion.
An explicit cancellation remains separate. Both paths check that the
request belongs to the group named by its key.

**Drain completion.** A missing node in the controller's view used to
skip the check for shards still needed by a rebuilding group and allow
decommissioning. The repair pass now reads nodes, groups and the map
version together and retains group ID order. It defers completion when
the node is missing. The final transaction checks the map version and
the observed drain record, so a map change or a cancelled and restarted
drain with a different record requires a fresh pass.

**Interrupted member moves.** In a four-node test the spare was
quarantined after the nodes accepted the epoch fence. The old
controller still committed the membership and rebuilt the chunk on
that spare. Withdrawing the selected device at the same boundary also
allowed the move. The membership transaction now checks that the
target is active and still lists the device. A refusal retains the
intent. After quarantine, drain or device withdrawal, the next leader
settled the fenced epoch with the old membership, kept the operator
request pending and accepted a new write. The previous object read
back unchanged.

In a separate five-node test, an interrupted move to node four
consumed a later request for node five. When a healthy member is
being replaced on request, resumption now checks the original node
and the requested destination. The leader settled the first epoch
without moving the slot, used a second epoch to reach node five and
read all four objects back. Repair of unhealthy members and retargeting
an incomplete rebuild still take priority over operator requests.

**Repair observations and operator status.** Copying group one's
repair status under group two's key yielded two observations for
group one. The controller indexes these records by group and uses
them to exclude untrusted sources. Point reads, scans, updates and
removals now check the entire key against the encoded group ID.
An unreadable repair section previously let `admin status` exit
successfully. A test injects malformed repair, replacement, lifecycle,
domain, retirement, reservation and sweep records one at a time.
Each makes status fail, and the clean store succeeds again.

**Publication and retained history.** With two versions, setting the
next ordinal back to one let a delete marker replace the second
history row. Publication now rejects counter overflow and a zero
counter on a stored pointer. For enabled versioning it checks the
candidate and newer ordinals using a conflict-bearing range read
limited to one row. This adds a read to the publication transaction,
including on the first write, when a missing pointer alone cannot
prove an empty history. Measure its latency separately from the
earlier foreground runs. When preserving a null version or publishing
while suspended, the existing history scan checks the ordinal instead.
Deleting the latest version can restore an older null version without
resetting the counter; its original row remains valid across the gap.

In a release `MemKv` measurement on arm64, the first history check
raised median per-run p95 for begin, append and publish together
from 6.146 to 6.542 µs. The checked range now packs the prefix once
and reuses its exclusive end, minus the last byte, as the version
key. In a separate paired comparison this reduced publication p95
from 3.167 to 3.021 µs (lower in 18 of 20 pairs). A direct comparison
against the original unchecked implementation still showed a cost:
6.021 to 6.250 µs for all three steps with versioning enabled, and
5.646 to 5.666 µs with versioning disabled. Each comparison alternated
order over 20 pairs, discarded 100 warmups and measured 1,000 new
11-byte objects per mode per run, each in a fresh store. These times
exclude shard I/O and FDB network latency.

**History key aliases.** Two different tuple encodings can decode
to the same descending ordinal. In a damaged two-version fixture,
deleting the older version cleared the *current* version's canonical
history key and retired the older generation. History scans now
compare the ordinal bytes with the canonical encoding before using
them. The delete fails, both rows stay in place and the generation
remains committed. Listing and lookup of a version ID after an
uncertain commit also reject the alias. Restoring the original
history key allows the old version to be deleted and the current ID
to be resolved.

**Two versions pointing to the same data.** In a separate test an
older history row was changed to name another version's generation
under the same key. Both versions had the same size and ETag. Deleting
the old ID or replacing a historical null version while suspended
could put the other generation on the retirement queue. The deletion
transaction now checks the pinned generation against other rows and
the surviving pointer. Suspended publication checks both sides of the
null record in the history it already reads. If the generation only
becomes known partway through, it decodes the earlier rows again
without a second database scan. Tests cover current and noncurrent
victims and a pointer-only null version. The generation stayed
committed, the queue stayed empty, and after the metadata was restored
only the requested generation retired.

**Restoring the previous version.** Deleting the current version
could promote an older row pointing to another key's data, or a row
whose version ID also appeared in an earlier entry. Both deletes
succeeded in fault tests. The deletion now checks the prospective
current version for duplicate IDs and shared data generations in the
existing history scan. For a data version it also reads the generation
header in that transaction and validates its owner, state, kind, size
and ETag. Restoring a delete marker requires no generation read.
After correcting the history, deleting the current version restored
the original version identity. On FoundationDB, a foreign root caused
the transaction to abort after staging the history clear, generation
retirement and queue insertion. The current identity remained readable,
its generation stayed committed, and the queue entry was absent. After
repair the same delete succeeded and the queue entry appeared.

**Grace between GC transactions.** A stale queue entry selected a
committed object. A test deleted the object after GC's multipart
check but before its reference check. GC saw an unreferenced retiring
generation and immediately deleted all three shards, despite a
600-second grace period. The reference transaction now compares the
header's retirement time with the same cutoff used for discovery.
It deferred the generation, kept all three shards through the last
millisecond before the deadline and collected them at the deadline.

**Independent review follow-up.** A second reviewer read the version
deletion and GC changes and reproduced four further gaps in tests:

- After a bucket returned to `Disabled` through the metadata API, an
  overwrite retired a null version still named by history. The API now
  rejects that transition; S3 requests could never set it.
- A history row moved above the current version's ordinal was restored
  when the current version was deleted. Deletion now requires the
  restored row to sit below the current version, and the current
  version below `next_ordinal`.
- If a damaged pointer or null history row named the generation being
  published in a suspended bucket, the PUT succeeded with its new
  current version queued for GC. Publication now refuses that state.
- A stale earlier queue entry remained after its generation was
  collected and was counted as collected on every later pass. GC now
  removes only an entry with no retiring generation at that time and
  reports it separately as `stale_entries`.

Each new test failed with its fix removed and passed with it. A
remaining case needs a format change: in a suspended bucket, an unknown
commit outcome on deleting the only null delete marker can be retried
after another DELETE recreated an identical marker in the same
millisecond. The retry cannot tell the two apart and removes the new
marker. Distinguishing them needs a publication identity that is never
reused, which requires a reviewed metadata format change.

**Stale durable moves.** A second worker can plan the same move before
the first one switches, then obtain a new intent after the switch.
While the old source shards await reconciliation the copy can succeed.
The final switch refuses the outdated placement, but cleaning up the
second worker's writes then removes the *current* shards. A three-chunk
test dropped from 18 shards to 15 on a replay of the first chunk.

`begin_migration_from` reads the committed header and complete source
record in the transaction that acquires the intent. A stale plan is
skipped before contacting storage. Publication also checks the intent's
target and the chunk's identity, offset, length and checksum. The test
kept all 18 shards on replay, then reconciled the nine old shards and
verified the current GET. The intent format has not changed.

In a separate fault test the target became a cache group after the
copy but retained its epoch. The switch incorrectly published it as
durable. The switch now checks the stored group ID, durable role,
scheme and shard counts as well as epoch and active state. The repeat
kept the old placement and access count.

Epoch and coding checks alone still allowed a switch after two target
members exchanged shard positions without an epoch change. The migration
worker now passes the group used to verify the writes to the switch
transaction, which compares the complete group including member order.

A grace longer than the current timestamp admits no retirements, even
at timestamp zero. Both queues include the final representable
millisecond. PUT and UploadPart reject an overflowing initial lease
deadline before starting a transaction. No stored keys changed.

A stale pending index entry could fill a one-row scan indefinitely
when the header carried a later deadline. The expiry transaction now
moves the entry to the header's deadline before considering retirement
on a later scan. The regression removed the correct entry and inserted
an early one. The next pass reached a different expired write, and
the original write retired only at its actual deadline.

**Reference checks before multipart cleanup.** The controller's check
before deleting shards came too late to protect the part references
of a root incorrectly marked retiring. Each root cleanup transaction
now checks the current pointer and version history before removing
references. The completed-upload sweep checks them before discarding
sealed records for a retiring root. Individual part GC also checks
them when a missing reference could indicate an interrupted drain.
The regression restored a current pointer and a historical version
separately. In both cases the part stayed committed and its seal
survived even when its reference was missing. Cleanup succeeded once
the contradictory records were removed. The extra version scan is
per cleanup batch, not per sealed record.

On private FoundationDB, a 512-part fixture selected 256 parts.
Cleanup refused a cutoff before retirement. After the first 128
references were drained, restoring the version record blocked the
next step and all 128 remaining references matched byte for byte.
Removing the injected record allowed cleanup to finish, with all 512
part generations eligible for collection. A separate 10,000-part
fixture completed in one publication transaction and finished the
root in 1.898 s (39 full batches and a final partial batch).

Repeating the 512-part case with 256 newer committed versions put the
injected reference last in history. It still blocked the second batch.
Both successful 128-reference steps took about 23.2 ms each, including
the history check. The current pointer and all 256 newer records were
byte-identical after cleanup. These two timings do not isolate scan
cost or bound it for longer histories.

**LRU removal race (2026-12-17).** A pin committed after the LRU scan
but before removal previously lost a 204,800-byte copy. Eviction now
compares the entire scanned placement with the unpinned record in
the removal transaction, including on conflict retry. A changed
candidate yields no delete tokens. The integration test retained both
the placement and its shards, then evicted them after unpinning.
The scan rejects recency keys inconsistent with the placement's tier
or timestamp. This does not add a pin to staging or make a cache copy
durable.

**Eviction under concurrent fills (2026-12-17).** A recorded-order
audio replay stopped on an eviction assertion after 15 of 16 epochs.
The diagnostic repeat stopped after read 40 of the first epoch. The
pass began at 6 MiB, evicted twelve 256 KiB copies, and measured
4 MiB instead of the 3 MiB target. There were no skipped pins, deletion
failures or fence stops. The 1 MiB net increase during the pass is
consistent with asynchronous population. Neither incomplete run is
usable for the latency comparison.

A controlled test inserted one copy between a removal and its shard
delete. The previous estimate missed that insertion. The pass now
rechecks actual usage when its estimate first reaches the target and
continues from the same scan position if necessary. It corrects the
estimate only once; continued writes can still leave excess usage.
Separately, 64 pinned entries previously hid an unpinned 65th entry
with the same timestamp. Pagination now resumes after the complete
recency key, including when a page contains only dangling index rows.

The next recorded-order replay reached the 3 MiB target after removing
21 copies, but **started** that pass at 8.25 MiB, one 256 KiB chunk over
the 8 MiB test limit. It failed the capacity check after two completed
epochs. At the time, the reader used `Fill` and read-through population, both with
snapshot capacity checks. Concurrent publication can overshoot, but
the report does not identify the writers. This is not a measurement of
`dataset-stage` admitted fill. Keep the capacity check and exclude the
incomplete replay from the performance comparison.

**Completed recorded-order replay (2026-12-17).** After batching LRU
placement reads in groups of up to 64, both the foreground replay and
the ordinary-only control completed. Each checked 1,536 versioned
reads and issued 1,920 foreground GETs and 1,920 PUTs (64 KiB every
25 ms). Both sampled at most 7 MiB before eviction, with no reported
capacity rejections. One completed repeat does not establish that
snapshot races are resolved.

**Bounded reader publication.** In a controlled interleaving, a
retained `Fill` paused before publishing a three-byte copy. Another
population committed the last three bytes of space. The reader used
to publish anyway. With a nonzero limit, its insertion now checks
usage and the retained binding in the same transaction as publication.
Both `Fill` and `AdmittedFill` rejected the losing copy on retry,
with one shard write, zero checked entries and three bytes charged
to the winner. Only `AdmittedFill` requires controller admission.
Read-through population still uses a snapshot: the reverse commit
order can still overshoot. This test does not identify the writers
in the failed replay.

**Bounded reader repeat (2026-12-17).** On a different VM, all 16
foreground epochs completed, with a maximum sampled usage of 7 MiB
and no reported capacity refusals. Lookahead hit 756/768 reads
versus 12/768 ordinary reads. Median paired cumulative GET time fell
22.31%, but job time rose 0.95%. Ordinary-first foreground GET/PUT
p95 changed −3.63%/−15.65%; lookahead-first changed +3.41%/+22.74%.
Of 1,920 requests per operation, zero GETs and 47 PUTs exceeded
25 ms from their scheduled start. Ten PUTs still exceeded 25 ms
after subtracting start lag. The worst scheduled PUT took 145.940 ms,
including 85.093 ms in append and 45.954 ms writing shards.

The ordinary-only control failed in its fifth epoch. The PUT stream
took 6.138 s and outlasted the reader. Its samples were lost because
the overlap assertion ran before logging. The harness now prints both
streams before applying the same assertion. The incomplete run is
excluded; the completed foreground run alone cannot establish a
change in drift or attribute the delays to lookahead.

A separate retry of only the ordinary control on a fresh database
completed all 16 epochs with the same binary. No GET and 157 of
1,920 PUTs exceeded the 25 ms period. Of those PUTs, 58 still took
over 25 ms after dispatch. The largest scheduled latency was
2,256.173 ms, including 2,171.895 ms of start lag. The largest
post-dispatch duration was 518.848 ms, including 507.795 ms in
publication. All 5,760 PUT transaction attempts reported zero
conflicts, unknown retries and exhausted retry budgets. One GET
pair and two PUT pairs moved outside ±5%. This retry is not a
paired baseline for the earlier foreground run.

**Earlier completed replay, before the publication fix.** Across
four pairs, lookahead served 758 of 768 reads from cache versus
12 of 768 ordinary reads. The median paired change in cumulative GET
time was −22.18%, but total job time increased 0.78%. Foreground p95
changes below use rank 228 of 240 scheduled requests per arm, then
the median paired ratio by execution order.

| First arm | GET | PUT |
| --- | ---: | ---: |
| Ordinary | −8.11% | +6.65% |
| Lookahead | +5.30% | +9.08% |

Five PUTs exceeded 25 ms from their scheduled start (two ordinary,
three lookahead); no GET did. The ordinary-only control missed no
deadlines, but two GET pairs and one PUT pair moved outside ±5%.
Keep lookahead opt-in. This reader workload is separate from the
4 MiB, 125 ms fixed verification comparison.

**Three-VM recovery (2026-12-17).** Each VM hosted one durable member
of a 2+1 group and a three-replica group. Two gateway processes, a
single cache node, the controller and private FoundationDB shared the
first VM. A signed PUT through one gateway and overwrite through the
other produced two retained versions. After 11 bytes were placed, the
staging CLI was killed and the first gateway stopped. With the controller
offline and its decision expired, `fill` refused with `stale_record`
and `verify` credited only 11 bytes before `missing_copy`.

After controller recovery, a delete marker hid both versions. A fresh
fill added 4,194,315 bytes and verified 4,194,326 bytes across three
chunks. A second verification credited the same total with zero inserts.
Both versioned GETs through the surviving gateway matched the original
payloads; the unversioned GET returned 404. This exercised a manual
gateway switch and remote storage RPCs, not loss of the gateway host
or independent physical failure domains.

A repeat stopped the second durable member after the delete marker
and before resuming staging. With that member still offline, a signed
GET of the older version matched all 4,194,315 bytes. The surviving
gateway's `arca_gateway_degraded_reads_total` rose from 0 to 2 for
that one GET. Fill then added the two missing chunks, and verify
confirmed all 4,194,326 bytes with zero new inserts. The test stopped
one storage process; it did not interrupt the host or network.

The build with the restore profile checks repeated this scenario with
the same results. The test now asserts the two-chunk increase in the
degraded-read counter and checks that the test listeners on all three
VMs close after teardown.

With the ID and epoch checks, the three-VM run used SIGTERM instead.
The CLI reported `cancelled` at index 1 with one complete entry,
11 inserted and verified bytes and no unconfirmed cleanup. After the
gateway switch, controller expiry and restart, and remote member loss,
the surviving gateway reconstructed both chunks. The retry inserted
4,194,315 bytes. It and the subsequent zero-insert verification each
checked 4,194,326 bytes. The unversioned GET still returned 404.

**Two-filesystem retest (2026-12-17).** After multipart cleanup
hardening, the same release binary ran on one VM with the entire
run directory on either its root or its data filesystem. The order
was root BAAB, data BAAB, data ABBA, root ABBA, root AAAA, data AAAA.
The workload and adjacent comparisons were unchanged from the retest
below. All 2,880 pairs met the deadline, with no disk capacity warnings.

| Filesystem | Order | PUT p95 changes | GET p95 changes | Verdict |
| --- | --- | --- | --- | --- |
| Root | BAAB | +1.77%, −1.27% | +5.33%, +7.17% | failed |
| Root | ABBA | +2.17%, −0.24% | +1.77%, −1.38% | passed |
| Root | AAAA | +7.40%, +17.41% | +1.46%, −4.73% | diagnostic |
| Data | BAAB | +1.22%, +2.93% | +11.46%, +2.71% | failed |
| Data | ABBA | −6.74%, +15.78% | +1.56%, +0.30% | failed |
| Data | AAAA | +3.47%, +19.25% | −5.50%, −8.85% | diagnostic |

With controls fixed, the three failed GET comparisons needed at least
2, 3 and 2 shorter requests respectively. For data ABBA's second PUT
comparison, even correcting every request overlapping the verification
CLI would still require shortening three other PUTs by at least 3.957 ms
in total. These are rank sensitivities, not adjusted results. Neither
filesystem passed both orders. The VM disks need not be physically
independent, and these runs do not isolate the effect of cleanup changes.

Across the eight active intervals, 18 of 55 GETs overlapping the
verification process exceeded their respective control p95 × 1.05,
compared with 23 of 905 outside it. The three failed GET comparisons
had 2, 5 and 2 such overlapping requests, out of 7 overlaps each.
Longer requests can themselves increase the chance of overlap. In all
three comparisons, aggregate response-header wait also increased for
requests starting while the process was idle. This is not a measure
of the cost of decoding a replica.

For unpadded single-data-shard reads, the gateway can return the
primary's frame vector after length and logical CRC checks, without
a one-element join or a second frame vector. Resolve alternate addresses
only when needed. A missing primary and no suitable alternate still
trigger the parity path. The integration fixture checks an alternate
with an unavailable primary address, a mismatched manifest CRC, and
recovery with two of three nodes offline.

Repeating the same filesystem sequence with that read path gave:

| Filesystem | Order | PUT p95 changes | GET p95 changes | Verdict |
| --- | --- | --- | --- | --- |
| Root | BAAB | +6.58%, −24.35% | +9.36%, −0.05% | failed |
| Root | ABBA | +2.48%, +22.28% | −6.30%, +10.13% | failed |
| Root | AAAA | +4.93%, +296.05% | +5.72%, −5.84% | diagnostic |
| Data | BAAB | −22.45%, −0.94% | +2.97%, +11.25% | failed |
| Data | ABBA | −9.95%, +1.92% | −3.10%, −3.99% | passed |
| Data | AAAA | −80.73%, +0.44% | −2.96%, −6.32% | diagnostic |

All 1,920 formal pairs met their deadlines. The median of four active
GET p95s rose from 1.890 to 1.945 ms on root and fell from 1.903 to
1.866 ms on data. These successive runs do not establish a GET gain.
Both control-only runs missed deadlines. Root interval 2 had two slow
pairs and one carried delay; data interval 0 had two slow pairs.
The longest PUTs waited 193.461 and 139.028 ms for response headers.
All five late pairs and all seven highest-latency PUTs in each affected
interval fit inside the run's largest disk write-time observation
(4.026 and 2.260 s respectively over about 5 s). The data observation
crossed the interval boundary. `fdb_alignment.run_peak_coverage`
reports containment for this global observation separately from
`peak_coverage`, retaining each interval's own ranking. Neither
observation identifies which transaction waited or why.

**Repeat after batching LRU lookups (2026-12-17).** The same fixed
sequence completed 1,920 comparison pairs and 960 control-only pairs
without a missed deadline. Only data ABBA passed. This build predates
the cache removal counter checks. The workload verifies existing copies;
it does not isolate the cost of eviction.

| Filesystem | Order | PUT p95 changes | GET p95 changes | Verdict |
| --- | --- | --- | --- | --- |
| Root | BAAB | +19.96%, −17.56% | +8.49%, +6.42% | failed |
| Root | ABBA | +8.44%, +14.35% | +5.92%, −3.22% | failed |
| Root | AAAA | +4.95%, +8.22% | −2.82%, +5.91% | diagnostic |
| Data | BAAB | +9.27%, −5.33% | +2.88%, +10.80% | failed |
| Data | ABBA | −4.07%, −5.25% | −5.05%, +4.11% | passed |
| Data | AAAA | +0.16%, −4.96% | −10.58%, +0.20% | diagnostic |

`--verify-tails` now reports `http_sensitivity` for timed requests.
For each component independently, replace its duration with the
matching control slot's duration in **all 120 requests**, rerank and
report the signed distance from the original limit and crossings in
both directions. `headers_running_at_start` replaces response-header
wait only if the CLI was already running at the operation's start.
`headers_idle_at_start` does the same for the complementary set,
including requests that began before a command and finished during it.
The crossing counts add up to the all-slot counts, but p95s do not add.
These substitutions do not reschedule the GET after a PUT or change
the measured gate.

Replaying all three six-run sequences reproduced the original verdicts.
Among the active comparisons above and in the previous two sequences,
10 GET and 7 PUT comparisons exceeded their limits. Replacing header
wait across all slots brought all 17 within their limits. Restricting
that change to requests starting during the CLI brought only 4 GETs
and no PUTs within limits. In the latest run, replacing body time alone
also reversed all three failing root GET comparisons. These are not
unique causes: header wait includes network and server work, and
different changes can move the same rank. Profile the full interval,
including requests starting outside the verification commands.

**Fixed retest after multipart reference checks (2026-12-17).** With
profiling off, all 1,920 foreground pairs and 960 control-only pairs
met their deadlines. Only data BAAB passed both p95 comparisons.
Changes below are percent versus the paired control, in phase order.

| Filesystem / order | PUT p95 | GET p95 |
| --- | --- | --- |
| Root BAAB | +10.31 / −11.18 | +3.08 / +9.18 |
| Root ABBA | −22.96 / +13.99 | −1.50 / +4.50 |
| Data BAAB | +3.40 / −8.14 | +2.09 / +4.19 |
| Data ABBA | −6.63 / +13.91 | +3.78 / −6.19 |
| Root AAAA (diagnostic) | +1.00 / +8.22 | −0.34 / −8.74 |
| Data AAAA (diagnostic) | −4.19 / +12.58 | −3.33 / −1.26 |

Of 49 active-phase GETs starting during a command, 19 exceeded their
paired phase's limit, versus 22 of 911 other starts. Substituting
control durations only at those command-time slots moved the failing
GET rank from 77 µs above the limit to 17 µs below. The same substitution
for PUT left all three failing ranks above the limit by 0.46–0.83 ms.
The second comparison also exceeded 5% for PUT on both control-only
runs. This is a sensitivity check, not a change to the gate or proof
that the command caused the delay.

**Timing within the four intervals (2026-12-17).** Replaying four
successive unprofiled builds on both filesystems, the median PUT in
interval four was faster than in interval three in all eight ABBA
and all eight AAAA runs. Mean gateway PUT time also fell in seven
of eight BAAB runs, where the fourth interval *adds* verification.
Order alone therefore cannot attribute the difference to staging.

For GET, the same builds had 64 above-limit requests among 176
starting while the CLI had not yet produced output, 4 of 30 between
output and command completion, and 111 of 3,634 outside the command.
In the first group, mean paired time to response headers after send
increased by 165 µs on root and 162 µs on data. Reading the body
added 80 and 83 µs respectively. These HTTP intervals include waiting
for the gateway; they are not network-only measurements.

`STAGE_SETTLE_SECONDS=45` pauses after the four warm fills, before
checking occupancy and measuring foreground requests. Replay checks
the monotonic window and rejects a pause in an active order, a
cadence or stride experiment, or a timed interval. The following
AAAA runs used the same binary, in run order. Values are PUT medians
in ms, each over 120 requests.

| Filesystem / pause | First | Second | Third | Fourth |
| --- | ---: | ---: | ---: | ---: |
| Root / 0 s | 14.546 | 14.914 | 13.284 | 12.295 |
| Data / 45 s | 14.504 | 14.611 | 11.795 | 12.051 |
| Data / 0 s | 15.016 | 14.918 | 15.119 | 14.292 |
| Root / 45 s | 14.944 | 15.619 | 13.900 | 11.746 |

All 1,920 pairs met the deadline. Gateway counters showed no conflicts,
unknown retries or exhausted retries. In the paused runs, mean time in
opening and append commits plus the publication phase fell from
10.459 to 8.020 ms on data and 10.745 to 7.879 ms on root between
the first and last intervals. Waiting alone did not remove the drop.
These are diagnostic controls only; no samples were dropped from the
fixed test and the acceptance criterion is unchanged.

For a matched control, set `STAGE_SETTLE_PAIRS=360` together with
`STAGE_SETTLE_SECONDS=45` in fixed-cadence AAAA. This uses the same
foreground client to overwrite and read back `prime-*` payloads at
125 ms intervals during the preliminary window. The payload lengths
match three measured intervals, but the values differ so that a stale
response cannot pass the first measured read. Replay checks all 360
timestamps against the window and reports `settle_load` separately.
The four measured intervals still contain 120 pairs apiece.

The paired runs used the same build as the idle experiment. Each row
shows PUT medians in ms after the 45-second window, in run order:

| Filesystem / preliminary pairs | First | Second | Third | Fourth | Late measured pairs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Root / 360 | 14.048 | 11.583 | 12.081 | 13.801 | 0 |
| Data / 0 | 15.346 | 14.932 | 13.912 | 12.150 | 0 |
| Data / 360 | 14.022 | 12.877 | 12.112 | 12.372 | 0 |
| Root / 0 | 14.988 | 14.595 | 12.441 | 11.941 | 4 |

All 720 preliminary pairs met their deadlines. In both loaded runs
the first non-overlapping 60-pair block with a PUT median below 13 ms
started at measured pair 121 (481 including preliminary pairs). In
both idle runs it started at pair 301. This descriptive threshold
shows that the change did not line up at a common update count or
elapsed time. Preliminary load moved the drop earlier in the measured
intervals but did not produce a stable baseline.

In the idle root run, interval two had PUT p95 85.318 ms. Slots 50,
51 and 55 took longer than 125 ms in PUT alone. Slot 52 started
66.939 ms late and missed despite a 62.721 ms PUT. Only slot 50 was
inside the selected FDB disk-write peak. No staging command ran in
any of these intervals. These controls do not change the release gate.

**Do the same foreground slots also run slowly without staging?**
For four unprofiled builds, each filesystem contributed 16 active
intervals (two orders, two active intervals per order per build).
For each interval, mark the slots whose GET began after the staging
command started but before its output was available. Apply those same
slot numbers to the same interval position in the opposite order,
where staging is off, and in AAAA. In each interval count requests
strictly above **that interval's own** rank 114 of 120. This measures
where the slowest six requests fall, not whether the interval passed.

| Filesystem | Active GET | Opposite order, same slots | AAAA, same slots |
| --- | ---: | ---: | ---: |
| Root | 39/90 | 2/90 | 3/90 |
| Data | 36/86 | 4/86 | 4/86 |

Using PUT start times instead, the corresponding counts were 10/97,
4/97 and 4/97 on root and 15/103, 8/103 and 6/103 on data. GET tails
were more concentrated during command execution than the control
slots suggest. This is not a randomized comparison: the preceding PUT
affects GET start time, and a slow system can extend command duration.
The official comparisons still use adjacent controls and every slot.

`STAGE_VERIFY_SHIFT_MS=62` tests whether the concentration moves when
only the verify schedule moves. It requires group three with BAAB or
ABBA. Commands begin **no earlier than** 62 ms after the usual due
times and keep their 1,410 ms spacing. The foreground still starts at
zero with 120 pairs per interval at 125 ms. Replay checks the shift in
every interval and every command deadline, and uses the shifted origin
for scheduled windows. Both gate fields are null. For a comparison
independent of observed request lengths, the slots due in the first
50 ms after a scheduled command are 0, 34, 68 and 79 without the shift
and 12, 46, 57 and 91 with it (zero-based).

Replaying both schedules with the same binary gave the following
counts of GETs above their own interval's p95. Each cell covers
four scheduled slots in each of four active intervals. The last
two columns are median GET latency differences in µs against the
same slots in the paired control.

| Filesystem / command shift | Original slots | Shifted slots | Original Δ | Shifted Δ |
| --- | ---: | ---: | ---: | ---: |
| Root / 0 ms | 7/16 | 0/16 | +212 | +65 |
| Root / 62 ms | 0/16 | 7/16 | +36 | +174 |
| Data / 0 ms | 8/16 | 0/16 | +232 | +50 |
| Data / 62 ms | 1/16 | 6/16 | −11 | +221 |

The concentration moved with the command schedule on both filesystems.
In the newly aligned slots mean response-header wait increased by
120 µs on root and 178 µs on data; body time increased by 35 and
48 µs. The experiment does not isolate CPU scheduling, metadata or
shard traffic. The two schedules were run in separate series.

Ten of 1,920 shifted pairs missed the deadline. Five were in the
opening active root BAAB interval and five in the opening **control**
data ABBA interval. None overlapped a command. Seven PUTs alone took
over 125 ms; three more pairs started late. Neither interval recorded
a gateway conflict, unknown retry or exhausted retry. Only one root
miss and all five data misses fell in the selected FDB disk-write
windows. None of the twelve traces had capacity warnings.

**Repeat after migration hardening.** Both filesystems used the same
release binary, 4 MiB chunks, group three and no extra probes.
All 1,920 measured and 960 control-only pairs met their deadlines.
None of the 18 FDB traces reported a capacity warning. Percentages
below are p95 differences in the two adjacent comparisons per run:

| Filesystem / order | PUT | GET |
| --- | ---: | ---: |
| Root BAAB | −0.47%, −1.99% | +2.76%, +5.86% |
| Root ABBA | +9.51%, +5.98% | +2.89%, +17.41% |
| Data BAAB | +6.21%, −6.99% | +1.76%, +2.94% |
| Data ABBA | +8.43%, +3.94% | +10.05%, −3.80% |
| Root AAAA (diagnostic) | −1.46%, +18.14% | −3.65%, −6.55% |
| Data AAAA (diagnostic) | +4.52%, −6.22% | +7.07%, −2.71% |

Before command output, 9/21 root and 9/19 data GETs exceeded their
own interval's p95. At the same slots the opposite order had 0/21
and 0/19; AAAA had 0/21 and 2/19. Replacing requests that started
during a command with the paired control's same-slot latency moved
one of three failed GET comparisons and one of four failed PUT
comparisons below the limit. The other five still failed. This is a
sensitivity check, not a release result.

**Repeat after restore profile validation.** All 2,880 pairs met their
deadlines with no capacity warnings across 18 traces. Both orders
again missed the gate on both filesystems:

| Filesystem / order | PUT | GET |
| --- | ---: | ---: |
| Root BAAB | +9.65%, +3.03% | +8.03%, +5.94% |
| Root ABBA | −4.98%, −23.93% | +6.83%, +0.40% |
| Data BAAB | −1.68%, +12.02% | +3.41%, +10.71% |
| Data ABBA | +1.17%, +27.16% | +0.34%, −1.39% |
| Root AAAA (diagnostic) | −5.30%, +4.78% | −11.86%, −2.75% |
| Data AAAA (diagnostic) | −2.62%, +11.68% | −0.81%, −2.23% |

On **each** filesystem 12/21 GETs starting before command output
exceeded their own interval p95. The same slot numbers produced 1/21
in the opposite order and 0/21 in AAAA. Replacing command-time starts
with their paired controls removed all four root misses and none of
the three data misses. In data ABBA the final control PUT p95 was
15.204 ms versus 19.334 ms in the preceding active interval. Even
27 PUTs starting outside a command exceeded that control's 5% limit.
The average time in opening and append commits and publication was
9.449 ms active versus 7.532 ms control. Shard writes averaged 2.849
and 2.839 ms. These phase means do not explain individual tail events.

**Moving manifest rows into streams.** GET, CopyObject and UploadPartCopy
now transfer the validated chunk records, selected part references and
multipart header to the stream rather than cloning them. A full inline
read reserves its queue for the known chunk count. The repeat below
had no deadline misses in 2,880 pairs and no capacity warnings in 18
traces. It did not establish an end-to-end performance improvement.

| Filesystem / order | PUT p95 change | GET p95 change |
| --- | ---: | ---: |
| Root BAAB | +8.37%, +3.49% | +1.73%, +8.84% |
| Root ABBA | −7.95%, +16.59% | −0.14%, +4.86% |
| Data BAAB | +10.35%, −11.65% | +0.88%, +9.30% |
| Data ABBA | +2.87%, +11.13% | +8.66%, +1.98% |
| Root AAAA (diagnostic) | +3.49%, +25.57% | −4.81%, −6.60% |
| Data AAAA (diagnostic) | +10.03%, +14.18% | −4.97%, +2.01% |

For pairs due in the first 50 ms after a scheduled verify start,
10/16 root and 8/16 data GETs exceeded their interval p95, compared
with 0/16 on each filesystem at those slots in AAAA. Median differences
from paired controls were +294 and +292 µs. For pairs due 125–250 ms
after the scheduled start they were −2 and −8 µs. Substituting paired
control samples for requests starting during a command removed two
of three GET misses and none of four PUT misses. In root ABBA, 25 PUTs
that started outside commands exceeded the last control's 5% limit.

To reproduce the slot analysis, run `python3 -I benchmarks/linux/staging-load.py
--verify-tails RUN_DIRECTORY`. For fixed group-three timings each
comparison's `scheduled_tails` lists zero-based slots due in five
half-open windows around the ten scheduled starts: [−125, 0), [0, 50),
[50, 125), [125, 250) and [250, 375) ms. The offset includes any
configured verify shift. AAAA uses nominal starts only. The two counts
use each interval's own p95, with ties excluded. To pool comparable
intervals concatenate their `delta_ns` arrays (test minus paired
control) before taking the median. These windows do not change the
full-interval gate.

**Repeat after epoch and allocator checks.** ABBA passed on both
filesystems. BAAB failed on both, for different reasons. The root
run missed the p95 limits. The data run met the relative limits but
missed nine deadlines in the third interval, a control. All 960
active pairs and all 960 AAAA pairs met their deadlines. None of
the 18 traces had a capacity warning.

| Filesystem / order | PUT p95 change | GET p95 change |
| --- | ---: | ---: |
| Root BAAB | +0.73%, +9.59% | +5.99%, +6.84% |
| Root ABBA | −0.16%, +4.36% | +3.50%, +2.17% |
| Data BAAB | +0.45%, −83.24% | −1.89%, +3.30% |
| Data ABBA | +3.68%, +2.32% | +4.63%, −9.84% |
| Root AAAA (diagnostic) | +20.08%, −14.32% | −1.32%, −2.64% |
| Data AAAA (diagnostic) | +3.93%, +26.15% | −3.45%, +1.53% |

The apparent 83.24% decrease compares a 20.819 ms active PUT p95
with a 124.246 ms control. Six control PUTs alone exceeded 125 ms;
one more exceeded the period with its GET and two missed after late
starts. All nine fell within the selected five-second FDB disk-write
window. Mean opening commit, append commit and publication in that
interval summed to 30.973 ms, compared with 11.063 ms in the preceding
control. Mean shard write also rose from 2.770 to 7.024 ms. There were
no gateway conflicts or unknown retries. These observations do not
identify which component delayed any one request.

In root BAAB, replacing requests starting during verification with
their paired controls removed both GET misses. The final PUT p95
remained 0.881 ms above the limit; eight PUTs starting outside a
command already exceeded it.

**Single-header lookup repeat.** For a key with one requested version,
the CLI now borrows the ID rather than allocating a list. A single-key
FDB batch uses one conflict-bearing get without a join. Across 40
commands per filesystem, median preflight time changed from 8.656
to 8.594 ms on root and 8.381 to 8.015 ms on data. The builds include
other changes; these differences do not isolate the lookup cost.

| Filesystem / order | PUT p95 change | GET p95 change |
| --- | ---: | ---: |
| Root BAAB | +10.78%, +0.85% | +4.36%, +1.71% |
| Root ABBA | −4.91%, +4.52% | +5.97%, +5.14% |
| Data BAAB | −12.05%, −9.28% | +1.38%, +3.23% |
| Data ABBA | +11.76%, +13.19% | +6.43%, −7.64% |
| Root AAAA (diagnostic) | +0.18%, −13.16% | +3.40%, −5.29% |
| Data AAAA (diagnostic) | −1.95%, +8.99% | −0.10%, −3.47% |

Only data BAAB passed. All 2,880 pairs met their deadlines, with no
capacity warnings in 18 traces. Substituting paired controls for
requests starting during a CLI command removed all three GET misses
but none of the three PUT misses. In those PUT comparisons, 7, 11
and 9 requests starting outside commands already exceeded their
limits. The same-slot median GET difference in the first 50 ms
after a scheduled start was +229 µs on root and +216 µs on data.

**Borrowed FDB range bounds (2026-12-17).** Range selectors now borrow
the original half-open bounds. The result vector reserves room for
returned rows rather than the requested limit. A presence check keeps
the conflict-bearing range read but does not copy the first key and
value. Eleven tests on private FDB passed, including a reverse scan
of 130 rows, empty and populated presence checks and concurrent
insertion and replacement after a singleton read.

| Filesystem / order | PUT p95 change | GET p95 change | Missed deadlines |
| --- | ---: | ---: | ---: |
| Root BAAB | +0.15%, +2.39% | +3.62%, +1.75% | 0 |
| Root ABBA | −0.87%, +28.12% | +3.21%, +0.26% | 0 |
| Data BAAB | +81.73%, −2.34% | +5.96%, +4.13% | 33 |
| Data ABBA | +0.72%, −2.94% | +3.01%, −1.38% | 0 |
| Root AAAA (diagnostic) | −6.35%, +22.77% | +2.90%, +3.66% | 0 |
| Data AAAA (diagnostic) | −5.60%, +20.21% | −1.56%, −2.41% | 0 |

Only root BAAB and data ABBA passed. Median preflight across 40
commands per filesystem changed from 8.594 to 8.177 ms on root and
8.015 to 8.418 ms on data. The repeat does not establish a speedup.
Replacing requests starting during the command with paired controls
removed the GET miss but left PUT p95 3.662 ms above the limit on
root and 62.412 ms above it on data.

Data BAAB missed 27 deadlines in the first active phase and six in
the following control. In those phases 13 and three PUTs alone took
more than 125 ms; the remaining 14 and three misses came from delays
carried over from earlier pairs. Just four of the 16 slow PUTs
overlapped a staging command. All spent more than 99.5% of wall time
between sending the request and receiving the response headers.
Eight fell wholly inside a five-second FDB process observation with
4.014 s of disk write time. Seven fell inside the next observation
with 4.763 s, which crossed into the control phase. One crossed the
observation boundary. The gateway reported no conflicts or unknown
retries and 18 traces showed no capacity warnings. Neither the HTTP
wait nor a process-wide counter identifies the cause of an individual
commit delay.

`--verify-tails` now lists every PUT or GET that individually exceeded
the 125 ms period in each run of missed deadlines (`over_period_put`
and `over_period_get`). `starts_in_cli` uses the actual request start;
`cli_overlap_ns` can be positive even if the command started later.
Disk peak coverage reports `over_period_slots` for whole requests,
independently of the seven highest latency ranks. These diagnostics do
not filter the gate. Replaying 24 runs on the first host (11,520 pairs)
found 42 misses: 23 pairs too slow on their own and 19 due to backlog.
In 22 pairs the PUT alone exceeded the period. Four of those PUTs
overlapped a command, just one started inside it, and all 22 spent
over 99.5% of their time waiting for response headers. No GET alone
exceeded the period. This does not explain the smaller GET p95 shifts.

**Separate host, same workload (2026-12-17).** With the history
ordinal check, all 2,880 pairs on the third VM met their deadlines.
Only root BAAB passed both p95 checks. The largest increases were:

| Medium | Order | GET | PUT |
| --- | --- | ---: | ---: |
| Root | BAAB | +4.28% | −1.25% |
| Root | ABBA | +6.41% | +7.05% |
| Data | BAAB | +6.69% | −4.44% |
| Data | ABBA | +5.21% | +11.65% |

The four control-only intervals on the data disk also showed a
10.61% PUT difference. For each of the five failed comparisons, the
active p95 exceeded 105% of only two to four of the eight control
p95s on that medium (including AAAA). The original paired controls
still decide the result. In root ABBA, eight GETs above the limit
did not overlap any staging command. In data ABBA the corresponding
count was seven PUTs. With only six exceptions allowed, making every
overlapping request faster cannot by itself fix these two comparisons.

**RPC lookup cost.** Reusing the address key for read counters and
borrowing negotiated capabilities avoids copying strings for each
shard. A local arm64 release microbenchmark timed one read guard,
two cached protocol checks and one cached write-schema check, with
no network calls. Over 20 alternating pairs of 100,000 iterations,
median cost fell from 139 to 82 ns per iteration. This measures
client bookkeeping, not a millisecond-scale HTTP latency improvement.

The next six runs on the third VM included the RPC change and
intervening metadata fixes. All 2,880 pairs met their deadlines,
but none of the four active orders passed. The worst GET increase
was 19.77% (data ABBA) and the worst PUT increase was 14.88% (root
ABBA). Data AAAA also showed an 8.53% PUT difference. This comparison
does not isolate the effect of the RPC change.

Seven of eight failed operation comparisons still had more than six
exceedances completely outside command windows. Even extending every
window by 500 ms left four failures: root BAAB GET, root ABBA PUT,
and data ABBA GET and PUT. In the latter GET interval, 17 of the
21 exceedances were outside commands and 11 were still outside the
extended windows. The foreground release criterion remains unmet.

**Gateway component substitution (2026-12-17).** `--verify-tails` now
reports `gateway_sensitivity` for runs with per-request counters. For
GET description, routing and chunk reads, and for the non-overlapping
PUT components (opening commit and remainder, shard write, append
commit and remainder, publication, residual), it replaces one
component with the matching control slot in all 120 requests, or only
in requests starting while a command ran or while none ran, and reranks.
In three profiled runs on the second VM, all 1,440 pairs met their
deadlines and BAAB passed. ABBA exceeded the limit by 46 µs for GET and
516 µs for PUT. Replacing only requests that started while no command
ran, the opening commit brought PUT to 45 µs under the limit and
publication to 289 µs under; GET description brought GET 69 µs under.
In AAAA, which runs no commands, PUT differed by 82 µs above the limit;
the opening commit alone removed it. The remaining differences
therefore appear in metadata commits and reads even without a running
command. These counters do not show whether the database or the host
added the delay, and profiled runs are diagnostics only.

After the review fixes, six unprofiled runs on the first VM met 2,874
of 2,880 deadlines. No order passed on either disk. Three failures were
within 119 µs of the limit and exceeded at most three of the eight
control p95s on the same disk. In data ABBA, three PUTs over 125 ms
caused all six misses; two did not overlap a command, and the
FoundationDB process reported 2.339 s of disk writes in that 5 s window
versus 0.49–0.61 s in the others. The control-only AAAA runs differed
by up to 31.83% for PUT on the same host. This host also runs a system
FoundationDB, so the series is reported separately. With control
variation this large, the current gate cannot resolve a 5% difference
on these VMs. Changing the gate or the test environment is a release
decision; the gate is unchanged.

**The gate applied to idle-only runs.** Fourteen saved AAAA runs from
six build series on all three VMs ran no staging command at all.
Applying the gate's pairings to them anyway: PUT p95 exceeded its pair
by more than 5% in 19 of 56 comparisons (range −24.14% to +31.83%) and
GET in 7 of 56 (−9.62% to +10.65%). Only 7 of 28 orders passed both
operations, and none of the 14 runs passed both orders. Adding the
same six-run series repeated on the third VM (no system database, all
2,880 deadlines met, every active order failing on PUT by 5.71–32.11%)
gave 16 idle-only runs: 10 of 32 orders and 1 of 16 runs passed.

Pooling the gate's pairs across the seven saved series instead
separates a real effect from the noise. Comparing 64 staging pairs
with 64 idle-only pairs from the same series:

| Operation | Staging pairs above control | Median change, staging | Median change, idle | Rank test |
| --- | ---: | ---: | ---: | ---: |
| GET p95 | 50 of 64 | +3.22% | 0.00% | p ≈ 0.0006 |
| PUT p95 | 39 of 64 | +2.24% | 0.00% | p ≈ 0.29 |

Staging consistently raises GET p95 by about 3%, below the 5% limit at
the median but above it in 19 of 64 pairs (idle: 8 of 64). The PUT
changes are not distinguishable from idle-only variation here. The
pairs share builds, hosts and controls, so these p-values are
approximate. Further tuning should target GET contention during
verification rather than PUT. On these
VMs, a change with no foreground effect would therefore almost never
pass the current gate. Its failures alone cannot show that staging
harms foreground latency. Possible next steps are a quieter dedicated
host, more and longer intervals per arm, or a gate defined relative to
the measured idle-only spread. Choosing among them is a release
decision.

Replacing only the header waits of requests that started during a
command left all eight failures. Replacing only those that started
while the CLI was idle brought all four PUT and two GET comparisons
within their limits. Replacing header waits in every slot brought all
eight within their limits. Header wait includes server work and
transport; this replay does not identify which part was responsible.

**Profiled follow-up (2026-12-17).** Repeating the six orders with
per-request gateway counters enabled missed 10 of 2,880 deadlines,
all in the first active root BAAB interval. No late PUT started while
the CLI was running. Only the first late pair overlapped a command.
Seven PUTs took over 125 ms each; the other three pairs started
112.65–229.93 ms late. The seven slowest PUTs and all ten late pairs
fit inside a 5.00006 s FoundationDB process metrics interval reporting
5.00006 s of disk write time. The largest component of those seven
PUTs was publication three times, append commit twice, opening commit
once and shard write once. Substituting any single one of those four
components from the matched control still left PUT p95 at least
75 ms above the limit. These counters cannot identify individual
disk waits. All six profiled orders are diagnostics only.

Across the eight active intervals the largest PUT component at ranks
114–120 was the opening commit in 38 of 56 samples. Of 31 GETs above
their respective limits, 14 started during a command (50 such starts)
and 17 outside (910 starts). Only the last active root BAAB interval
exceeded the GET p95 limit, by 31 µs. Replacing the gateway chunk-read
times for slots starting outside the CLI with the paired control values
put that rank 21 µs below the limit. This does not isolate storage
from scheduling or transport costs.

In a separate metadata-only run with periods 125/100/100/125 ms,
opening commit p95 was 7.160/3.888/2.508/5.998 ms. A 270.080 ms
opening commit in the first 100 ms interval caused a missed deadline
and the following slot started 178.253 ms late. All 480 updates took
three transaction attempts each, with no retries. A lower p95 alone
would have missed this stall.

**Foreground retest after filesystem expansion (2026-12-17).** The
Linux release build ran against a fresh private database per order,
with 120 scheduled PUT/GET pairs per interval at 125 ms, four intervals
per order. B verified 240 versions in ten commands (group 3, no probe).
Positive values mean slower p95. Compare B with its adjacent A; the
all-A diagnostic uses the ABBA positions without running verification.

| Order | PUT changes | GET changes | Late pairs | Verdict |
| --- | --- | --- | ---: | --- |
| BAAB | −0.72%, −2.17% | +5.13%, −0.51% | 0 | failed |
| ABBA | +484.69%, +10.81% | −6.22%, +1.85% | 7 | failed |
| AAAA | +3.42%, +18.00% | −2.30%, +0.07% | 0 | diagnostic |

In the first B of ABBA, PUT p95 rose from 19.928 to 116.517 ms.
Five pairs exceeded the deadline on their own and two inherited delay.
Four of the five slow PUTs had no overlap with the verification CLI.
The longest PUT spent 163.886 of 164.218 ms waiting for response headers.
The same interval contained the peak FoundationDB disk write-time
observation (5.00002 s over 5.00002 s). Neither this aggregate nor the
HTTP timing identifies a specific transaction. All three runs had zero
disk capacity warnings. The expanded filesystems let testing resume,
but the two-order foreground gate remains unmet.

For fixed-cadence traces with usable clock alignment, `--verify-tails`
reports `fdb_alignment.peak_coverage` by interval. It selects the
highest disk write-time observation wholly within each interval and
counts requests wholly inside its uncertainty-adjusted interior.
It ranks PUTs and GETs over the original 120 slots **before** filtering
ranks 114–120 for containment. A late pair must fit from scheduled
start through GET completion. Missing windows are `null`. For the first
B above, 40 PUTs fit, including all seven tail PUTs. All seven late
pairs also fit. This is a timing association, not evidence of disk
saturation or a causal attribution to verification.

Two separate profiled runs (ABBA then BAAB) finished all 960 pairs
within deadline. For each interval, select PUT wall-time ranks 114–120
and compare non-overlapping components: opening commit wait, remaining
opening time, shard write, append commit wait, remaining append time,
publication and residual wall time. Opening commit wait was largest for
49 of 56 selected PUTs, publication for four and shard write for three.
Opening commit wait averaged 8.382 ms in those 56 versus 3.785 ms across
all 960. Publication averaged 3.642 versus 3.229 ms. These runs include
extra metrics scrapes and did not reproduce the seven missed deadlines;
they cannot identify the cause of those misses.

Replay of 138 saved runs preserved all recorded p95 decisions and
deadline counts. Across the five profiled runs with both commit timers,
the component sums matched the full interval and selected wall times.
Opening commit wait was the largest component in 23/28 and 40/56
selected PUTs on the two earlier builds, and 49/56 on the latest build.
Runs without both timers omit this breakdown.

**Unreadable binding during verification (2026-12-17).** A decode
failure on the isolated binding check used to leave `check_reason`
unset. `binding_unreadable` distinguishes an inconclusive check from
`version_gone` and from corrupt placement metadata with a confirmed
live version (`retained_metadata`). No additional read is required.

In both the in-memory and private FoundationDB CLI fixtures, corrupting
the version, bucket or cluster state during the last shard read stopped
both verify and warm fill at
original entry 2. Each credited only the earlier byte. After restoration
each pass verified all 262156 bytes in ten transactions with no new
insertion. With a damaged version or bucket, restarting an existing
batch in admitted fill mode and advancing its verify pass both failed
without changing progress. The original pass succeeded after repair.

To repeat just this case on a disposable Linux host with the FoundationDB
tools installed, run `bash benchmarks/linux/staging-fdb.sh unreadable_binding_during_readback_fdb`
from the repository root. The script creates an isolated database and
waits for healthy status before the test changes records.

**GET placement scan reuse (2026-12-17).** Keep the placement prefix
from the actual scan alongside the chunk prefix, including on speculative
reads. This supersedes the eight-row threshold: even one placement can
now be checked without packing another prefix or unpacking the full
tuple. Continue each full scan from its own last key. With 128 chunks
and 66 sparse placements, a malformed extension of the 65th placement
(index 90) failed both current and explicit GET with a PUT hint.
After repair both returned indices 90 and 127 at the end, and the
historical lookup after overwrite still passed.

Local arm64 release MemKv, 100 warm-ups and 1000 lookups per case,
20 alternating pairs. Median manifest p95 in ns (faster pairs):

| Chunks | Cached | Current with PUT hint | Explicit with PUT hint | Explicit without PUT hint |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 1854.5 → 1833.5 (10) | 1854 → 1834 (10) | 1833.5 → 1833 (8) |
| 1 | 1 | 1917 → 1875 (12) | 1917 → 1875 (11) | 1834 → 1792 (14) |
| 2 | 2 | 2042 → 1917 (14) | 2041.5 → 1917 (15) | 2021 → 1958 (17) |
| 63 | 63 | 9354.5 → 9333 (12) | 9375 → 9417 (10) | 9396 → 9375 (10) |
| 64 | 64 | 9500 → 9395.5 (10) | 9479 → 9375 (11) | 9562.5 → 9354.5 (13) |
| 65 | 65 | 10312.5 → 10250 (12) | 10396 → 10104 (15) | 10458.5 → 10187.5 (13) |

The one-chunk uncached result was inconsistent and the 63-chunk hinted
explicit median regressed. This does not establish a foreground HTTP gain.

**Staging scan reuse (2026-12-17).** The cursor retains both original
generation ranges for chunk and placement key validation. A later page
uses numeric scan bounds but checks keys against the original prefixes.
Execution preallocates ordinary descriptors up to the smaller of the
declared count, budget and one page. The one-extra-row check remains
in place. At 257 chunks, extra rows between indices 255 and 256 (a
tuple width change) failed both preflights, planning and execution for
both ranges. After repair all 257 placements were present through
index 256.

Same local setup as the binding comparison below, using its final
implementation as baseline. Median p95 in ns (faster pairs):

| Chunks | Verify preflight | Execution records |
| ---: | ---: | ---: |
| 1 | 1209 → 1145.5 (15) | 1459 → 1375 (16) |
| 4 | 1854 → 1500 (20) | 2083.5 → 1750 (20) |
| 64 | 9396 → 9021 (14) | 10145.5 → 9250 (18) |

These timings cover cached metadata, not shard reads or the fixed
foreground PUT/GET comparison.

**Repeated binding checks (2026-12-17).** Keep the already decoded
version's original buffer if its capacity is at most 128 bytes. Larger
buffers are dropped before fetching the generation headers. Each check
still reads both keys and validates the bucket ID first. Exact byte
equality skips a second version decode. Otherwise decode and compare
the complete record, including on a schema rewrite. With 32- and
256-byte ETags after an overwrite, the compatible schema passed, a
last-byte ETag change lost the binding, an unknown schema failed
decoding, and restoration recovered the original binding. This held
for presence, verify preflight and execution record lookup.

Local arm64 release MemKv, all chunks cached, 100 warm-ups and 1000
iterations per case, 20 alternating build pairs. Median p95 in ns
(faster pairs), timing each metadata call separately:

| Chunks | Resolve | Recheck | Verify preflight | Execution records |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1250 → 1208.5 (10) | 459 → 417 (18) | 1354.5 → 1292 (15) | 1584 → 1500 (16) |
| 4 | 1209 → 1229.5 (6) | 459 → 417 (18) | 1896 → 1937.5 (10) | 2125 → 2187.5 (11) |
| 64 | 1417 → 1416.5 (9) | 542 → 459 (20) | 10541.5 → 10479 (9) | 11354 → 11396 (9) |

Rechecks improved consistently; the four-chunk case regressed in the
other three medians. No foreground HTTP result follows from this test.

**Ownership before retirement (2026-12-17).** A damaged current pointer
could send another key's generation to GC on overwrite. Before retiring
an object from a pointer or version record, verify that its header is a
committed root of the requested bucket and key. With equal sizes and
ETags, a foreign pointer or historical row now fails the transaction.
Restoring the reference allowed the original pending PUT or version
delete to retire only the intended generation.

Part replacement and cleanup check bucket, key, upload, part number
and state before retirement. Root cleanup also checks that an existing
upload belongs to that completed root. In a same-key test, redirecting
the reference or sealed record into another upload failed cleanup and
rolled back earlier work in the batch. After repair, repeating cleanup
with a substituted open upload ID also failed. The other upload could
still complete. A missing upload remains valid after cleanup.

Retirement moves the decoded header instead of cloning its strings
and metadata. Local arm64 release MemKv, fresh bucket per sample,
overwrite an empty object with 16 user metadata values of 64 bytes
each using an 11-byte single-chunk PUT with lease renewal. Check
retired generation and new manifest outside timing. 100 warm-ups,
1000 samples, 20 alternating pairs, median p95 in ns (faster pairs):

| Versioning | Publish | Total PUT metadata |
| --- | ---: | ---: |
| Disabled | 4916.5 → 4437.5 (20) | 8271 → 7770.5 (20) |
| Suspended | 5146 → 4771 (20) | 8396 → 8083.5 (17) |

This isolates overwrites of metadata-rich objects. It does not measure
the fixed foreground workload or multipart cleanup latency.

**Root ownership on reads (2026-12-17).** A corrupted current pointer
could select another key's generation even when a speculative GET
agreed with the pointer. GET, HEAD and copy now check the committed
root's bucket ID, key, kind, size and ETag against the request and
resolved pointer in the same transaction. Inspection still allows
size and ETag discrepancies for diagnosis. Redirecting current and
historical rows to a different key with matching size and ETag failed
with and without the hint. Restoring the rows recovered both versions
and staging preflight. For ordinary and multipart historical versions,
changing the bucket, key, state or ETag rejected GET, CopyObject and
UploadPartCopy and preserved both destinations and the latest source.

Local arm64 release MemKv, uncached, 100 warm-ups and 1000 lookups,
20 alternating pairs, median manifest p95 in ns (faster pairs):

| Chunks | Current with PUT hint | Explicit with PUT hint | Explicit without PUT hint |
| ---: | ---: | ---: | ---: |
| 1 | 1854.5 → 1854 (11) | 1875.5 → 1833.5 (9) | 1834 → 1833 (9) |
| 2 | 1896 → 1854.5 (11) | 1917 → 1875 (9) | 1895.5 → 1916 (9) |
| 63 | 5604 → 5541.5 (11) | 6042 → 5771 (9) | 5854.5 → 5937.5 (9) |
| 64 | 5604.5 → 5709 (8) | 5667 → 5667 (6) | 5625 → 5750 (6) |
| 65 | 5959 → 6000 (5) | 6000 → 6021 (8) | 6021 → 6083.5 (9) |

No consistent speedup. The ownership check uses already fetched data;
the fixed foreground comparison remains outstanding.

**Deletion and retained versions (2026-12-17).** During pinning and
deletion, validate the whole history but retain only the decoded target
and, for removal of the current version, the newest other record.
The raw range is still read in full. Refuse duplicate target IDs and
current records that disagree with the pointer on generation, publish
time or marker status. A missing current record is valid only for
`null`. After restoring the damaged history and deleting the newer
version, the original ordinal and generation were restored and the
previously bound staging input passed preflight.

Local arm64 release MemKv, one-byte versions, 10 warm-ups and 100
samples per case, 20 alternating pairs. Replenishment and checking
the restored generation were outside deletion timing. Median p95 in
ns (faster pairs):

| Versions | Pin current | Delete oldest | Delete current |
| ---: | ---: | ---: | ---: |
| 2 | 1250 → 1396 (7) | 3687.5 → 3645.5 (11) | 3917 → 3854 (12) |
| 64 | 5458.5 → 5125 (15) | 13646 → 12458.5 (16) | 13208 → 12479.5 (16) |
| 256 | 18645.5 → 19249.5 (9) | 40729 → 41833.5 (10) | 39291.5 → 38375 (12) |

Results were mixed, especially at 256 versions. Keep the integrity
checks; these measurements do not establish a foreground speedup.

**Retrying completion after overwrite (2026-12-17).** A retry used to
accept a reference for part 1 stored under part 2's key. It now checks
that the committed root belongs to the requested bucket, key and upload,
and uses the same reference layout validation as GET. Historical lookup
keeps only the first matching version ID while still validating the
entire history. An incorrect reference key, a foreign upload ID and
corruption after the matching history row each failed the retry.
Restoring the records recovered the original root and version ID and
allowed staging preflight. After deletion the retry returned
`NoSuchUpload`, leaving the newer version current.

Local arm64 release MemKv, one-byte parts, 10 warm-ups and 100 retries
per case in 20 alternating build pairs. Median p95 in ns (faster pairs):

| Later writes | One part | 64 parts |
| ---: | ---: | ---: |
| 0 | 2625 → 3000 (2) | 7354 → 7167 (12) |
| 64 | 7958.5 → 7583 (16) | 12396 → 11792 (15) |
| 256 | 22541.5 → 20500 (19) | 26458 → 25625 (14) |

The current one-part case regressed. These are metadata retries only.

**Ordered multipart completion (2026-12-17).** The request is already
strictly ordered. Validate the sealed keys and values, then walk both
sequences once instead of searching from the beginning for every part.
Collect skipped numbers in order, including any remaining tail. The
scan allows one extra row beyond the 10000 valid numbers. Completion
rejects size overflow and noncanonical keys even on unlisted parts.
Listing and cleanup also reject padded numbers: clearing the canonical
key would leave the malformed row in place.

With parts 1, 2, 3, 7 and 8 sharing an ETag, selecting 2 and 7 failed
before publication both for a padded key at 8 and for a size overflow
at 7. After restoration the same request selected the original owners,
reported 1, 3 and 8 as unlisted, and cleanup retained only 2 and 7.
Reintroducing the padded key during cleanup failed the batch; after
repair all five records were still available for cleanup.

Local arm64 release MemKv with synthetic sealed part records, versioning
enabled, ten warm-ups and 100 completions per case, 20 alternating build
pairs. Median p95 in ns (faster pairs), timing only the metadata call:

| Sealed | All requested | Every fourth starting at 1 |
| ---: | ---: | ---: |
| 1 | 4333 → 3688 (17) | 3542 → 3416 (13) |
| 64 | 32188 → 26667 (20) | 17000 → 12979.5 (20) |
| 512 | 270396 → 203729.5 (20) | 115062.5 → 79375 (20) |

The two one-part cases select the same part. These results do not
measure ordinary foreground PUT or concurrent GET.

**Delayed multipart upload creation (2026-12-17).** The initial
`CreateMultipartUpload` transaction could land after its retry and
replace `Completed` with `Open`. Creation now reads the upload key for
conflict, including when absent. An applied retry is recognized only
by a matching initial record. In the local versioned RS 2+1 test the
late create conflicted both after completion and after abort. Timeouts
with and without application also allowed the retried upload to be
aborted. All four closed IDs rejected a new part with `NoSuchUpload`.
After sweep, GC and reconciliation the completed version passed staging
preflight, GET matched all 300 KiB, and exactly three shards remained.

An independent ordinary PUT experiment reused the generation key and
deferred decoding an existing header. On the local setup below, median
versioned begin p95 fell from 1875 to 1833.5 ns but total p95 rose from
6000.5 to 6041.5 ns (8/20 faster). Unversioned total fell from 5687.5
to 5563 ns (15/20). The experiment was reverted.

**Delayed PUT and part creation (2026-12-17).** Under injected commit
timeout, the original opening transaction could commit after its retry
had succeeded and the writer had already published or sealed the data.
The blind write reset a 4096-byte committed object to an empty pending
header. On multipart, both delayed schedules broke GET after Complete.
Opening now reads the generation header for conflict alongside bucket
lookup on every attempt, accepting an existing header only if identical
to the intended initial state. Late commit conflicted, the published
header survived, and further appends were refused. The multipart
timeout matrix passed with the strict part ownership checks enabled.

Metadata encoding starts with a capacity hint capped at 128 bytes
instead of growing from the schema byte. The schema, golden bytes and
transaction accounting by encoded length are unchanged. Local arm64
release MemKv, fresh bucket per sample, 11-byte single-chunk model,
lease renewal, 100 warm-ups and 1000 measured iterations per case,
20 alternating pairs. The explicit manifest check was outside timing.
Median p95 in ns, original versus both changes (faster pairs):

| Versioning | Begin | Append | Publish | Total |
| --- | ---: | ---: | ---: | ---: |
| Enabled | 1833.5 → 2041 (1) | 1604.5 → 1459 (19) | 3250 → 2917 (19) | 6646 → 6375 (14) |
| Disabled | 1750 → 2000 (1) | 1562.5 → 1417 (20) | 2750 → 2584 (19) | 6000 → 6000 (9) |

The extra conflict read increased begin latency. The allocation-only
comparison had lower total medians (6437.5 → 5854.5 and 5833.5 → 5604 ns)
but retained the delayed opening bug. No HTTP or FDB verdict follows.

**Dense cache lookups (2026-12-17).** For eight or more placement rows
in a scan or staging page, compare the expected generation prefix as
bytes and decode only the canonical index. Smaller results retain the
tuple decoder. Starting at four rows instead increased four-row p95
from 2292 to 2375 ns for staging and 2542 to 2583 ns for GET. A sparse
128-chunk test crossed from seven to eight placements per page. Both
paths rejected the malformed last key. Restoring it recovered all 15
indices, with the original groups in staging.

Local arm64 release MemKv, one-byte chunks, all copies present, ten
warm-ups and 100 measurements per case in 20 alternating build pairs.
Median per-run p95 in ns (faster pairs), original versus eight-row
threshold:

| Chunks | Staging record lookup | Explicit GET manifest |
| ---: | ---: | ---: |
| 1 | 1833 → 1812 (10) | 2188 → 2084 (11) |
| 4 | 2333 → 2333.5 (10) | 2542 → 2562.5 (9) |
| 8 | 3083.5 → 3000 (13) | 3271 → 3208 (13) |
| 16 | 4604.5 → 4270.5 (17) | 4625 → 4500 (16) |
| 63 | 12771 → 10542 (20) | 12792 → 10458.5 (20) |
| 64 | 12583 → 10521 (20) | 12188 → 10208.5 (20) |
| 65 | 14916.5 → 12750 (20) | 14229.5 → 11937 (19) |
| 128 | 24354 → 20792 (20) | 22333.5 → 18542 (20) |

Small results were mixed. This measures metadata only; it does not
establish a foreground GET or PUT improvement under concurrent staging.

**Continuing bounded GET scans (2026-12-17).** For a matching ordinary
generation the first 65 rows of each range are now retained. Only a
full window needs another read. Continue after the exact last key
in the same transaction, independently for chunks and placements.
Appending a zero byte rather than advancing the numeric index catches
malformed key extensions. An overwritten 128-chunk version with 66
placements rejected extensions immediately after chunk 64 and placement
90. Removing each extension restored the full original manifest.
The separate routing check above 64 chunks remains in place.

Same local setup and column definitions as the prefix test below,
comparing the prefix build against continuation. Median p95 in ns:

| Chunks | Current, predicted | Explicit, predicted | Explicit, bucket only |
| ---: | ---: | ---: | ---: |
| 1 | 1875 → 1792 (13) | 1812.5 → 1791.5 (10) | 1834 → 1833 (11) |
| 64 | 5937.5 → 6063 (6) | 5687.5 → 5687.5 (9) | 5750.5 → 5937.5 (6) |
| 65 | 8833.5 → 6187.5 (20) | 8500.5 → 6062.5 (20) | 8541 → 6166.5 (20) |
| 66 | 8458.5 → 6250 (20) | 8479 → 6187.5 (20) | 8541.5 → 6208.5 (20) |
| 128 | 11979.5 → 9792 (20) | 11938 → 9833.5 (20) | 12000 → 9854.5 (19) |

The 64-chunk current and bucket-only medians regressed. The fixed
foreground HTTP comparison has not been rerun on this build.

**Short GET prefix reuse (2026-12-17).** When the initial full scan
can be used, its start key now travels with the rows. This avoids
packing a second range just to decode the indices. The prefix is
discarded along with the rows on prediction mismatch or truncation.
Subrange starts include an index and are never used as bare prefixes.
With a recent PUT hint, both padded chunk and placement keys failed
explicit GET; restoring the canonical keys recovered the same manifest.

Local arm64 release MemKv, one-byte chunks, no cache placements,
100 warm-ups and 1000 lookups per case in 20 alternating build pairs.
The PUT hint was supplied before timing each lookup. The final column
uses the same bucket hint without a generation prediction. Values are
median per-run p95 in ns (number of faster pairs).

| Chunks | Current, predicted | Explicit, predicted | Explicit, bucket only |
| ---: | ---: | ---: | ---: |
| 1 | 2104.5 → 1896 (15) | 2042 → 1916.5 (16) | 2104 → 1916 (17) |
| 2 | 2104 → 1917 (17) | 2084 → 1959 (18) | 2042 → 1958 (14) |
| 63 | 5875 → 5625 (15) | 5958.5 → 5792 (12) | 6229 → 5791.5 (13) |
| 64 | 6000 → 5645.5 (17) | 6312.5 → 5875 (15) | 6625 → 6021 (15) |
| 65 | 8645.5 → 9167 (12) | 8500 → 8521 (9) | 8541.5 → 8708.5 (6) |

At this stage the 65-chunk path still rescanned, and all three p95 medians increased.
These measurements exclude PUT, shard reads, HTTP and FDB.

**Foreground deadline replay (2026-12-17).** `--verify-tails` now
groups consecutive misses and distinguishes slow work from inherited
delay. Replay verified the saved hashes and verdicts for 133 traces,
including 109 gated runs (436 independent rank checks). The latest
ABBA phase 1 missed 14 deadlines in two runs, slots 56–58 and 60–70.
Only 56, 60 and 61 took more than 125 ms from PUT start to GET end.
All 11 others needed previous work to exceed the deadline. Slot 60's
543.635 ms PUT included 543.287 ms awaiting response headers and no
verification command overlap. The peak overrun came one slot later,
430.672 ms at 61.

All three slow PUTs were fully inside the same disk observation
(offset spread 841 ns; 1501 writes, 5.00004 write seconds in 5.00004 s,
2.69704 idle seconds). This is one observer's counter, not device
utilization or individual commit latency. The run also logged 31
capacity warnings. Neither timing coincidence nor absence of direct
CLI overlap isolates the cause. Both execution orders still failed.

**Multipart owner checks (2026-12-17).** Substituting a complete part
reference from a later upload of the same key, including its ETag,
previously allowed an explicit GET of the old version to succeed.
GET, copy and prefetch now validate the committed part header against
the root upload, bucket, key and referenced number, size, chunk count,
ETag and checksum before reading shards. Staging uses the same check.
For parts of up to 64 chunks the gateway requests the header and both
bounded ranges together. Staging requests the header with the first
page. The integrity inspection path can still read unbound records.

With two 4096-byte versions, substitution failed both preflights,
explicit GET and copy, preserving the copy destination and current
source. Restoring the original reference recovered the old bytes.
On the 65 × 64 local fixture below, comparing unbound and checked
last-part reads in the same release binary (20 alternating pairs),
median per-run p95 increased from 12625 to 12979 ns (6/20 faster).
This is a local cost of the stricter path; FDB latency was not measured.

**Incomplete copy sources (2026-12-17).** Removing the final chunk row
of an older multipart version reproduced a successful `CopyObject`
despite missing source bytes. The gateway now checks the chunk count,
indices, generation-derived chunk IDs, contiguous offsets and byte total
before queuing reads for an ordinary object or an overlapping part.
Multipart traversal stays lazy: a later failure terminates the stream
with an error rather than a clean EOF. The checks use already fetched
records. Current-version prefetch also checks the layout and walks the
sorted placement list once.

The local RS 2+1 test used an overwritten 1 MiB + 11 B source, both
ordinary and multipart. Missing tail, overflowing offset, wrong chunk
ID and shortened length each failed explicit GET, `CopyObject` and
`UploadPartCopy`. The destination pointer, existing upload part and
latest source were preserved. After restoring the row, all three paths
returned the original bytes. The integrity diagnostic path can still
inspect offset and total-size mismatches without using them to select
stream ranges. A corrupted part 2 offset blocked GET while read-only
shard inspection and `--decode` retained the specific offset finding.

**Multipart GET and staging (2026-12-17).** A missing last reference
previously returned a shorter GET manifest. Before selecting a range,
GET now checks the declared part count, canonical reference keys,
increasing part numbers, contiguous offsets and total size. The scan
requests at most the declared count plus one. Part data remains lazy.
Staging also rejects nonminimal part-number encodings. A 65-part test
used numbers 1–64 and 10000. Missing, padded, mismatched, overlapping,
overflowing and short final references failed explicit GET and both
preflights. Restoring the reference recovered the same manifest for
explicit and current GET, with the original owners in staging.

For a separate local arm64 release MemKv fixture with 65 consecutive
parts of 64 one-byte chunks each, ten warm-ups and 100 measurements
per case over 20 alternating build pairs, median per-run p95 for the
explicit root lookup was 7375 → 7146 ns (14/20 faster). Reading the
last part's manifest reused the generation prefix and preallocated
the result: 8229.5 → 5437.5 ns (20/20 faster). These are separate
metadata calls, not an HTTP or FDB result.

**Canonical chunk indices (2026-12-17).** Range reads used to accept
the integer 1 encoded with a leading zero. A point read at index 1
would miss the same row. GET and staging now reject padded and extended
integer encodings for chunk and cache indices. The writer is unchanged.
Replacing either key with a padded alias failed explicit GET, both
preflight modes and execution record lookup. Restoring the original key
returned the original manifest and allowed preflight to proceed.

Full ordinary GET compares the generation prefix as bytes and decodes
only the index. Staging does the same for multi-row chunk pages. On
the sparse fixture below, compared with the previous borrowed-string
decoder, median per-run p95 in ns changed as follows (faster pairs):

| Chunks | Staging record lookup | GET manifest lookup |
| ---: | ---: | ---: |
| 1 | 1667 → 1625 (13/20) | 2229.5 → 2229 (9/20) |
| 63 | 8291.5 → 6708.5 (20/20) | 8604.5 → 6395.5 (20/20) |
| 64 | 8250 → 6520.5 (20/20) | 8584 → 6208 (20/20) |
| 65 | 10083.5 → 8250.5 (20/20) | 11334 → 8666.5 (20/20) |
| 128 | 16875 → 12854 (20/20) | 17104.5 → 12062.5 (20/20) |

Single-chunk GET showed no consistent improvement. The fixed foreground
gate remains open.

**Sparse placement lookup (2026-12-17).** GET and staging borrow the
fixed tuple strings when decoding chunk and placement indices. Both
decoders check the namespace, generation width, row tag and index width.
The staging cursor decodes each placement key once, even when many
missing copies precede it. A malformed last placement after a gap still
failed verification. Restoring it returned exactly the placements at
5, 63, 64 and 127, with the original group IDs.

Local arm64 release MemKv, one-byte chunks, only the last placement
present. Each of 20 alternating build pairs used ten warm-ups and 100
measurements per case. Median per-run p95 in ns, with faster pairs in
parentheses. GET requested the exact current version.

| Chunks | Staging record lookup | GET manifest lookup |
| ---: | ---: | ---: |
| 1 | 1709 → 1687 (12/20) | 2333 → 2292 (12/20) |
| 63 | 12938 → 8229.5 (20/20) | 9604.5 → 8584 (20/20) |
| 64 | 12979.5 → 8229 (20/20) | 9625 → 8542 (20/20) |
| 65 | 11250 → 10145.5 (20/20) | 12417 → 11395.5 (20/20) |
| 128 | 23354.5 → 17375 (19/20) | 20187.5 → 17437.5 (18/20) |

At 65 chunks the sole placement is in the second page, so there is
no repeated placement decode in the first. These timings exclude shard
reads, HTTP and FDB. The one-chunk results do not establish an improvement
for the fixed foreground workload.

**Full staging pages (2026-12-17).** The single-transaction path
described below for 0–63 chunks now includes 64 for verify preflight,
fill preflight and execution record lookup. Each pass reads fresh
metadata. Both ranges request one extra row even on a full page.
Previously an extra tuple element after index 63 sorted before index
64 and escaped both the 64-row scan and the numeric tail probe.
Non-final pages still end at the next numeric boundary. Final pages
scan to the subspace end, replacing the separate tail probes. A sparse
out-of-range row on a full final page still fails before the first
visitor callback for that page.

Tests rejected extra chunk and placement rows with 64, 65 and 128
chunks. Removing the offending row restored the complete record set.
For 64 ordinary chunks each internal lookup took one transaction
instead of two, including the exact binding. Public streaming visitors
still have a separate final binding check.

Local arm64 release MemKv `verification_records` with one-byte chunks
and no placements, ten warm-ups and 100 reads per case, 20 alternating
build pairs. Median per-run p95 in ns:

| Chunks | Before | After | Faster pairs |
| ---: | ---: | ---: | ---: |
| 63 | 10104.5 | 10417 | 7/20 |
| 64 | 11083.5 | 9812.5 | 18/20 |
| 65 | 11500 | 11270.5 | 13/20 |
| 128 | 19937.5 | 18791.5 | 17/20 |

The 63-chunk case regressed in this sample. These measurements cover
neither shard I/O nor the fixed foreground HTTP workload.

**Short verify preflight (2026-12-16).** Serializing group 3 with
`STAGE_PREFLIGHT=1` did not isolate the foreground. Instead,
`Retained::verify_preflight` checks ordinary objects of 0–63 chunks
in one transaction. Both scans request one extra row to expose sparse
tails, and read the bucket and exact version at the same read version.
The page decoder checks the same indices, offsets, chunk IDs, placement
records and size as the general traversal. There is no external visitor
in the fast path. Full pages, longer manifests and multipart roots keep
their paged traversal and final binding check. Execution still traverses
again and checks the binding after shard I/O. Fill and planning use the
original visitor contract.

Two versions / three chunks took 13 transactions rather than 15 on
private FoundationDB. Deletion after preflight, deletion during readback
and restore during readback passed, as did chunk cancellation, multipart
deletion during fill and unknown placement commit. In the group 3 warm runs below
(no probes, default CLI workers), all 1,920 pairs matched on time.

| Preflight / order | PUT p95 change | GET p95 change | Mean preflight ms per command by active phase |
| --- | --- | --- | --- |
| serial, previous build / ABBA | +12.58% / +11.34% | +10.56% / +2.65% | 52.501 / 45.902 |
| serial, previous build / BAAB | −7.96% / +2.62% | −7.61% / +13.04% | 44.737 / 50.615 |
| short, parallelism 8 / ABBA | +3.04% / +4.68% | +10.44% / +5.20% | 8.500 / 8.003 |
| short, parallelism 8 / BAAB | +14.03% / +1.73% | +7.86% / +4.76% | 8.266 / 8.427 |

At parallelism 8, mean preflight over 40 commands was 8.299 ms versus
9.045 ms in the two previous default-worker HTTP runs. This is a
cross-run observation. Neither order passed. GET mean differences in
the nine scheduled near-start slots were +457 to +513 µs on the new
build, so fewer transactions alone did not remove the overlap cost.

**Short pacing and trace replay (2026-12-16).** At group 3, probes
off, parallelism 8, all 1,920 foreground pairs matched. Six missed
deadline in the first idle phase of 4 ms ABBA (two slow pairs, four
delayed starts, PUT p95 74.242 ms, I/O `some` 4.550%). All four
runs missed the p95 gate.

| Interval / order | PUT p95 change | GET p95 change | CLI p95 ms |
| --- | --- | --- | --- |
| 4 ms / ABBA | −73.71% / +13.67% | +15.16% / +4.45% | 167.37 / 172.18 |
| 8 ms / BAAB | +1.90% / −7.04% | +5.32% / +13.18% | 267.21 / 261.49 |
| 8 ms / ABBA | −14.32% / +8.07% | −1.90% / +4.62% | 262.13 / 263.50 |
| 4 ms / BAAB | +7.88% / −11.14% | +3.54% / +3.37% | 163.57 / 170.78 |

Across the two orders per interval, mean GET differences for the nine
slots due in the first 100 ms were +487 / +259 / +186 µs at 0 / 4 /
8 ms. The next seven slots (100–200 ms) averaged +58 / +56 / +96 µs.
Spacing starts reduced the initial difference but extended the command;
keep the default at zero. These exploratory means do not replace p95.

Run `python3 -I benchmarks/linux/staging-load.py --recheck-verify RUN_DIRECTORY`
to recompute the comparison from `churn.json` and `phase-0.json` through
`phase-3.json` without starting a cluster, reading credentials or rewriting
evidence. It checks schedules, order, batch rotation, probe counts,
occupancy, deadlines, wall p95 and the HTTP split when present. It cannot
recheck response bytes from timing records. `scheduled.rest` covers all
slots outside the first 100 ms; `100_to_200ms`, `200_to_300ms` and
`later` subdivide that remainder. All 34 existing traces reproduced
their original verdicts. A fresh BAAB with 10 external probes per active
phase reproduced the full report offline (480 pairs on time, PUT
−5.67% / −22.05%, GET +15.46% / +6.44%, failed).

**Multi-chunk read-back (2026-12-16).** `VerifiedCopy::confirm_and_next`
checks the just-read placement and group together with the next owner's
placement and map version. It checks the current target first, so a
changed membership fails as `target_changed` rather than crediting a
partial entry. A missing next copy fails as `missing_copy`. The next
generation and index come from the validated manifest, including across
multipart boundaries. The cancellation checkpoint still precedes the
next shard read, a stale map forces refresh and reread, and the final
chunk still checks the root binding and cluster state after I/O.

If a non-final placement check fails or the next placement is missing,
staging now checks the cluster and root again before reporting the
failure. This later observation can identify a deleted version; it
cannot turn a failed read into success. A first missing placement
already observed with its binding needs no second check unless the
map was refreshed. The final check still uses a single read version.
In the 65-chunk MemKv fixture, deleting the pinned version while
reading index 63 and withdrawing placement 63 (warm fill) or 64
(verify) previously produced `target_changed` or `missing_copy`.
Both now report `version_gone`, credit nothing and reject a fresh
attempt at manifest binding. Removing only placement 64 still yields
`missing_copy`. Successful verification still uses 74 transactions.
The same failure-only binding check covers a failed shard RPC. A
separate local test holds the read and removes the physical shard
through the node client. With a live version and placement it reports
`read_back`. After withdrawing the placement and refilling, repeating
the loss together with version and placement deletion reports
`version_gone`. Neither failed verification advances the cursor.

For a cold admitted fill, the execution traversal's map version now
also selects the initial routing map. A writer that must refresh
under the generation lock uses the new traversal there. The pre- and
post-source probes, publication checks and fresh readback placement
remain mandatory. The MemKv two-version, three-chunk cold pass fell
from 23 to 21 transaction attempts. Warm fill and verify each used
10. These are local transaction counts, not foreground latency results.
Sealing the only target after preflight refreshed the map and failed
with `target_changed` and zero usage. Reactivating it and retrying
the same batch inserted one byte and completed the entry once.

On MemKv and dedicated FoundationDB, warm verification of two versions
and three chunks took 12 transaction attempts rather than 13. Counters
are scoped to the request, excluding background refresh tasks. Switching
the cache group between Active and Sealed during the first chunk read
failed the entry; retry verified all bytes without insertion. In
`readback_page_boundary_fdb`, 4 KiB **fixture** chunks put an 11-byte
tail on the second page. Removing only its placement while reading
index 63 left the physical shard intact but credited zero chunks.
Restoring the original placement and tokens in the isolated fixture let
verify check 65 chunks / 262,155 bytes in 74 attempts with no inserts.
Deletion and restore during read-back also passed.

For a paired comparison on one warmed TLS cluster, set `ARCA_BIN` to
the new CLI and `STAGE_VERIFY_BASELINE_BIN` to a compatible prior CLI
and run `bash benchmarks/linux/staging-smoke.sh`. Only the verifying
client changes. `verify-binaries.sha256` and `verify-pairs.jsonl` record
the binaries and all 40 commands (ABBA then BAAB, repeated five times).
Each read the same retained 4 MiB + 11 bytes with no fills.

| Median ms | Previous | Combined | Faster adjacent pairs |
| --- | ---: | ---: | ---: |
| Verification checks | 1.990 | 1.521 | 20/20 |
| Execution including read-back | 11.843 | 11.057 | 15/20 |
| CLI wall time | 49.958 | 47.389 | 16/20 |

This saves one transaction per non-final chunk on a stable map. It
does not change the single-chunk path used by the foreground p95 runs.

**Short verify execution (2026-12-16).** `Retained::verification_records`
collects a fresh page for ordinary objects of 0–63 chunks. The range
scans, exact bucket and version, and map version for nonempty inputs
share one transaction. No preflight observation is reused. Descriptors
are collected internally after the transaction, so no external visitor
sees provisional data. Public streaming visitors still complete before
the last binding check. Longer and multipart traversals retain their
final target lookup. Fill still rereads after population, and verification
still checks the current copy, group and root after the last shard read.

Two versions and three chunks now took 10 rather than 12 attempts on
MemKv and private FoundationDB. The 65-chunk MemKv case stayed at 74.
The private fixtures passed deletion after preflight and deletion and
restore during read-back. The first cache suite run failed the shared
reader wait assertion (69/70), reproducible in isolation: faster verify
released the paused writer before the reader reached its lock. The
fixture now waits for that reader's binding commit before polling the
verifier, retaining the contended-wait assertion. All 70 then passed.
An additional short-page eviction test removed the placement immediately
after the range transaction, leaving the shard readable. The first
attempt detected `target_changed` after read-back, and a retry returned
`missing_copy`. Neither credited the entry. All 13 staging tests passed.

Repeating the paired two-chunk comparison against the immediately
preceding CLI, median record traversal fell from 1.038 to 0.678 ms
(20/20 faster), execution from 10.211 to 9.795 ms (18/20) and CLI
wall time from 48.841 to 44.925 ms (16/20). The gateway still served
4,194,315 durable bytes when the cache node was stopped.

For single-chunk verification (group 3, no probes or pacing, parallelism
8), mean records and execution times were 0.776 and 2.106 ms per entry,
versus 1.209 and 2.534 ms in the unpaced short-preflight runs. These
are separate runs, not paired CLI measurements. All 960 foreground
pairs matched on time and both traces replayed exactly. Neither passed:

| Order | PUT p95 change | GET p95 change |
| --- | --- | --- |
| BAAB | −4.26% / +6.13% | −5.88% / +11.65% |
| ABBA | +2.22% / +13.21% | +13.89% / +2.15% |

**Overlapping short-page reads (2026-12-16).** In the same ordinary
transaction, FoundationDB now issues the two forward scans and ordered
point reads together for short verify preflight and execution. The two
scan limits remain independent; point reads retain conflicts. Guard,
fence and fault wrappers delegate the combined read. Other backends can
use the sequential default. Private FoundationDB tests covered buffered
writes, missing and duplicate keys, sparse ranges at limits 0/1/64/130
and paginated history. Both passed initially while startup status still
reported issues, then both passed on a new database after healthy status.

On the same warm two-chunk TLS fixture, paired median records went
from 639 to 520.5 µs (20/20 faster), preflight 2.333 to 2.124 ms
(19/20), execution 9.770 to 9.535 ms (12/20), wall 43.137 to 43.234 ms
(12/20). No end-to-end improvement is established. With single-chunk
group 3, no probes or pacing and parallelism 8, records averaged
0.665 ms per entry and execution 2.005 ms. All 960 foreground pairs
matched on time, but both orders failed:

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- |
| ABBA | −15.23% / +7.11% | +13.93% / +3.39% | 1 / 9 | 13 / 4 |
| BAAB | +1.61% / −10.06% | +5.13% / +4.75% | 3 / 1 | 7 / 5 |

**Explaining the gate offline.** Run `python3 -I benchmarks/linux/staging-load.py
--verify-tails RUN_DIRECTORY`. This validates the trace like `--recheck-verify`
and adds `tails` to stdout only. For each operation, the 114th ordered
time among 120 must be at most 105% of the adjacent control p95. Thus
at most six requests may strictly exceed `limit_ns` (integer floor).
`test_over`, `baseline_over` and `both_over` count same-slot exceedances
in the first 100 ms of scheduled commands and the rest. Where available,
`test_over_http_delta_ns` sums signed HTTP phase differences for test
exceedances versus those exact control slots. Divide by `test_over`
for averages. Selection by latency is diagnostic, not a causal estimate.

All 39 saved trials reproduced their recorded fields and verdicts,
including two AAAA controls with no verdict. Across the other 74
comparisons (mixed settings), 205/804 early GETs and 352/8,076 other
GETs exceeded the limit versus 14 and 163 in control slots. In 23/39
failed GET comparisons and 21/24 failed PUT comparisons, the remaining
slots alone already contained more than six exceedances. Smoothing
only the first 100 ms cannot resolve those observations. In the last
four trials (short execution and overlapping reads, both orders), mean
send-complete to response-header delay relative to matched controls
was +596/+587 µs for early/other GET exceedances (25/43 requests),
and +6.591/+6.973 ms for PUT (8/37). This includes gateway processing
and transport; it does not isolate a storage or metadata bottleneck.

**Foreground manifest reads (2026-12-16).** For ordinary manifests
declaring at most 64 chunks, `read_manifest_version` issues the chunk
and cache scans together in the original transaction. Larger objects
and multipart roots retain sequential reads to avoid buffering both
large raw ranges. The threshold selects a path, not a result limit.
Even an empty chunk range still returns all cache observations for the
selected generation. Tests at 1, 64 and 65 chunks covered overwritten
versions, sparse placements outside the range and malformed cache data.

Repeating group 3 with no probes or pacing, all 960 foreground pairs
matched on time. Mean send-complete to GET headers in idle/verify
intervals was 2.146/2.139 ms versus 2.232/2.279 ms in the preceding
separate runs. Both foreground and control used the new gateway.
Neither order passed; these runs do not establish a causal improvement.

| Order | PUT p95 change | GET p95 change |
| --- | --- | --- |
| BAAB | +9.83% / −26.30% | +4.54% / +11.80% |
| ABBA | +3.39% / +39.28% | −3.05% / −3.35% |

**Per-request PUT diagnosis.** Add `STAGE_PUT_PROFILE=1` to fixed
verify to scrape gateway counters after each foreground GET, including
in controls. `--verify-tails` reports signed `test_over_phase_delta_ns`
sums for the same PUT slots as the threshold analysis. Divide by `over`
when nonzero. `total` includes the individual phases. Replay requires
one observation per single-chunk phase, no lease renewal, monotonic
counters, non-overlapping scrapes and matching end counters. Scrapes
cost a median 5.29/5.23 ms per pair in ABBA/BAAB; the schedule remains
fixed and profiled runs have no gate verdict.

Across those two diagnostics, all 960 pairs matched on time. PUT
exceedance counts were 6/34 and 3/1. Of the mean +5.562 ms gateway
total difference across those 44 requests, `begin_put` accounted for
+3.492 ms, append +0.997 ms, commit +0.757 ms and shard write +0.315 ms.
An AAAA diagnostic without verification also showed 9/13 exceedances,
with `begin_put` contributing +6.225/+3.632 ms and PUT p95 ranging
from 16.235 to 21.682 ms. All 480 pairs were on time. The first
metadata transaction is a source of variation even in idle controls;
these observations cannot attribute that variation to staging.

**Slot dependence and drift (2026-12-16).** `--verify-tails` also
reports `wall_lag` for each interval. Each value is the Pearson
correlation between the first 120−k wall times and the last 120−k,
for lag k from 1 to 12 scheduled slots. No wrapping, cross-interval
pairs or sample exclusions; constant series yield `null`. For profiled
traces `put_drift` includes phase p95s, means per eight scheduled
slots, `begin_put` lag correlations and same-request correlations.
If both nested commit timers are available, `put_rank_components`
shows component sums in nanoseconds and counts of the largest component
for all 120 PUTs and separately for wall-time ranks 114–120. Equal
durations sort by original slot; tied largest components count once
under `tie`. This split assumes the single-chunk workload. Body and
encode timers are not added separately because they can overlap other
work. Publication includes queue and outcome resolution time.
These diagnostics leave the original p95 decision unchanged.

Across 41 unprofiled trials, PUT lag 4 (500 ms scheduled) was positive
in every interval. Median correlations at lags 1/4/8/12 were
−0.034/0.306/0.304/0.252 in 86 idle intervals and
−0.085/0.265/0.255/0.211 in 78 verifying intervals. Within each trial
the first and last intervals have the same arm. Mean gateway PUT time
was lower in the last interval in 37/41 trials (medians 14.911 and
13.668 ms); `begin_put` fell in 34/41 (4.898 and 4.190 ms), while
shard write fell in only 20/41 (2.477 and 2.473 ms). These trials mix
settings and builds. In all 12 intervals of the three profiled trials,
`begin_put` lag 4 was positive (median 0.394). Its median correlation
with total PUT was 0.886, versus 0.038 with append, 0.027 with commit
and 0.080 with shard write. Total includes begin. A recurring pattern
in controls does not identify a particular timer or prove causation.

**Locating the four-slot correlation (2026-12-16).** `--verify-tails`
adds `put_lag4` per interval. For client PUT wall time `W` and one
component `X`, the contribution is
`(cov(X₀,W₄) + cov(W₀,X₄)) / (2 sd(W₀) sd(W₄))`, where 0 and 4
denote slots 0–115 and 4–119. Each decomposition sums to the wall
correlation, not to one. Components can be negative. Constant wall
series yield null. HTTP and gateway decompositions are separate views
of the same requests. The latter uses only nested durations: begin,
gateway total minus begin, and wall minus gateway total. Adding all
pipeline counters instead could double-count overlapping work.

All 44 earlier runs replayed with unchanged verdicts and late counts.
The 88 unprofiled intervals with HTTP detail averaged 0.303675 wall
correlation, including 0.303789 from send-complete to response headers.
The 12 profiled intervals averaged 0.373468, split into 0.296921 for
`begin_put`, 0.075618 for the rest of the gateway PUT and 0.000929
outside it. These are correlations, not fractions of elapsed time
or of p95 exceedances. They do not isolate a specific FDB operation.

**Deletion followed by collection (2026-12-16).** A preflighted job
could return an unclassified error instead of `version_gone` after GC
removed the chunk records. Short verify now checks the binding before
decoding the page at that same read version. On a record decoding or
missing-generation error during execution, staging rechecks the exact
binding without replaying callbacks. A still-bound input reports
`retained_metadata`; a lost binding reports `version_gone`. Backend
errors and budget refusals do not trigger this fallback. The streaming
planner's work accounting is unchanged.

The extended `deletion_after_preflight_fdb` fixture and MemKv test
removed a live tail descriptor, restored it, deleted the old version,
collected it through the test cluster, then retried both verify and
admitted fill. Both distinguished the two failures, credited no work
for the victim and preserved the newer object and one-byte prefix.
The preceding parallel GET build also passed the ordinary TLS smoke:
two fallbacks served 4,194,315 durable bytes, the controller reclaimed
the orphaned shards and refill restored both hits.

**Routing snapshot (2026-12-16).** Gateway and staging startup and
refresh now read the map version, node table and group table in one
transaction instead of three. FoundationDB overlaps both scans and
the point read. Repair alternates still use separate membership reads.
Node and group keys must match record IDs. An absent counter still
means zero; malformed counters fail reads and increments. An exhausted
counter refuses an increment rather than wrapping. MemKv tests checked
one transaction, mismatched IDs and rollback of a group state change
on both malformed and exhausted counters.

The TLS smoke combined controller outage, stale admission, restart,
durable replacement from `[1,2,3]` to `[5,2,3]` at epoch 2, a partial
fill retry adding only 11 bytes, cache outage, durable fallback,
reconciliation, refill and version deletion. On the rebuilt cluster,
the paired warm verification comparison against the parallel GET build
reduced median backend open from 10.934 to 9.702 ms (19/20 faster).
CLI wall medians were 47.662 and 47.324 ms (11/20 faster), too close
to infer an end-to-end gain.

With group 3, parallelism 8, no probes or pacing, all 960 foreground
pairs matched on time and both saved reports replayed exactly. Both
orders failed. The four-slot PUT correlation remained positive in all
eight intervals (0.257–0.427).

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- |
| ABBA | +10.44% / +4.11% | +5.17% / −2.02% | 14 / 6 | 7 / 4 |
| BAAB | +0.35% / −4.67% | +6.09% / +9.59% | 6 / 2 | 9 / 12 |

**Startup controls (2026-12-16).** The compatibility gate now issues
its five point reads together. It still checks for a bucket first and
only probes for a generation if none exists. A malformed schema, write
format or incarnation counter fails the gate rather than appearing
absent. At gateway and staging startup, admission and the delete fence
share one transaction. Missing records still mean no published decision
and a closed fence. A decode failure in either prevents startup. During
periodic refresh the reads remain independent: a failed admission read
ages the last observation, while a failed fence read disables deletes.

The combined outage and repair smoke passed again, including stale
admission refusal, durable fallback for 4,194,315 bytes and both cache
hits after refill. Compared with the routing snapshot build in the
same run, warm backend open fell from 8.905 to 8.059 ms (medians,
20/20 pairs faster). CLI wall fell from 44.808 to 41.969 ms (14/20).

The next two unprofiled runs used the same group-3 settings. All 960
pairs matched on time and both reports replayed exactly. Neither
order passed. In both failing comparisons, requests scheduled outside
the first 100 ms of each verification launch alone exceeded the
allowance of six: eight GETs in BAAB and seven PUTs in ABBA.

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- |
| BAAB | +3.18% / −12.91% | −12.57% / +9.15% | 3 / 1 | 0 / 10 |
| ABBA | +6.21% / +4.71% | +3.41% / −2.76% | 7 / 6 | 5 / 2 |

**Foreground PUT guard (2026-12-16).** `begin_put` uses a write-intent
read of the bucket. The default is an ordinary read. `GuardedTx` reads
the cluster state alongside it with conflict tracking, reusing only a
successful check within that transaction. Set, clear, range clear and
atomic add touching the state key invalidate the check. A missing or
malformed state or a refused client write still goes through the
commit-time guard. Nothing is shared between attempts.

MemKv and `restore_during_readback_fdb` held a guarded foreground
write across a ReadOnly transition during warm fill. Commit conflicted,
the pending marker was absent and a new allocation was refused both
in ReadOnly and after restore to Active under another incarnation.
The restarted verifier confirmed all bytes without inserting any.

At the preceding settings all 960 pairs matched on time, both reports
replayed exactly, and only ABBA passed. The mean of eight interval
means for `begin_put` was 4.535 ms versus 4.697 ms in the preceding
startup-controls runs. Append and commit also fell (3.562 to 3.312
and 3.718 to 3.473 ms); separate runs do not isolate the guard effect.

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- |
| BAAB | +4.36% / +12.87% | −2.13% / +9.41% | 5 / 10 | 4 / 15 |
| ABBA | −1.96% / −8.00% | −2.56% / −2.89% | 3 / 2 | 1 / 2 |

**Actual command overlap.** `--verify-tails` reports `command_overlap`
for each operation separately. It counts each test operation intersecting
at least one half-open CLI wall interval `[start,end)` once, excluding
any preceding probe. `baseline_over` counts exceedances in the matching
control slots. Longer requests can be more likely to overlap. This is
descriptive and does not change the scheduled windows or gate.

All 50 saved runs reproduced the original verdict and late count. Across
90 unprofiled active/control comparisons (10,800 test pairs, mixed builds
and settings), 1,333 PUTs and 1,219 GETs overlapped. Of 627 PUT and 647
GET exceedances, 153 and 333 overlapped respectively (33 and 29 in
matching control slots). Non-overlapping requests alone exceeded six
in 22/29 failing PUT and 20/45 failing GET comparisons. In the latest
BAAB second comparison they accounted for eight PUTs and eleven GETs.

**Command age at foreground start (2026-12-16).** The `command_timing`
breakdown in `--verify-tails` assigns each operation to the first
intersecting CLI interval, if any. Age is measured at the operation's
own start, so the GET after a PUT can belong to a different cohort.
An exact start counts as active; an exact end does not. `delta_ns`
sums signed differences from the same control slots, including requests
below the limit. `scheduled_first_100ms` counts pairs in the original
scheduled window, independent of actual command duration.

Across the same 90 comparisons, all 50 run verdicts and late counts
replayed unchanged. The table shows counts above the test limit versus
the matched control counts and mean wall-time differences. The first
two rows classify commands already running; the third depends on the
request's eventual duration. Settings and builds varied.

| CLI at operation start | GET count | GET over (test/control) | GET Δ µs | PUT count | PUT over (test/control) | PUT Δ µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Active, age <100 ms | 746 | 277/17 | +379.48 | 813 | 97/20 | +1,432.95 |
| Active, age ≥100 ms | 426 | 41/11 | +94.66 | 405 | 31/9 | −21.23 |
| Starts during request | 47 | 15/1 | +290.99 | 115 | 25/4 | +3,876.63 |
| No overlap | 9,581 | 314/187 | +5.36 | 9,467 | 474/270 | +27.42 |

Only 641 of the 746 early active GETs had pair slots scheduled in the
first 100 ms. The concentration of exceedances also appears when the
CLI was already running at GET start, but that start follows a variable
PUT and the grouping is not a randomized treatment.

**Lower process priority (2026-12-16).** `STAGE_CLI_NICE=10` prefixes
only timed fixed verify commands with `nice -n 10` on Linux. The
driver starts at niceness zero; the default adjustment is zero, maximum
19. Warm-up, foreground, probes, gateways, storage and FDB retain their
priority. Replay checks the requested adjustment across rows and
commands. With the same foreground guard binary, group 3, no probes,
no pacing and parallelism 8, all 960 pairs matched on time. Both
reports replayed exactly and neither order passed.

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- |
| BAAB | +22.82% / −2.35% | +8.50% / −1.58% | 25 / 4 | 14 / 1 |
| ABBA | −14.28% / −0.02% | +10.68% / +5.89% | 0 / 2 | 11 / 8 |

Median command time over 40 launches was 90.126 ms versus 84.792 ms
in the earlier normal-priority runs. Early active GETs exceeded the
limit in 13/25 cases versus 7/26 previously. Separate runs do not
establish a priority effect or justify a default change.

**HTTP timing by process state (2026-12-16).** With both HTTP and
process timestamps, `command_http` splits each operation by its start
relative to observed stdout readiness and child reaping. An operation
starting outside a command stays in `idle_at_start` even if a command
launches during it. These are driver observations, not exact boundaries
of server work. The signed HTTP component deltas include all requests
in the cohort, relative to the corresponding control slots.

`execution_http` subdivides starts before stdout readiness when the
CLI also reported phase durations. Opening metadata and the backend
plus preflight give a lower bound on when batch execution began.
Subtracting shutdown and execution from stdout readiness gives an
upper bound. The same construction bounds the end. Starts that cannot
be assigned to one side of a boundary are `uncertain`. This allows
for unmeasured startup, reporting and timer truncation. Execution
includes metadata checks as well as shard reads.

Across BAAB and ABBA after the epoch and allocator checks, root GETs
exceeded the paired limit on 3/6 starts definitely before execution
and 7/11 definitely inside. On the data filesystem the counts were
3/7 and 1/11. Another four and five starts respectively were uncertain.
Median paired GET differences before/inside were +263/+264 µs on root
and +430/+146 µs on data. A request starting before execution can
still finish during it. The small cohorts do not isolate a single
phase to optimize.

`fully_contained` counts requests that also **finished** within the
same conservative window. Three of four such GETs before execution
on root and two of five on data exceeded the limit. None of the nine
paired controls did. During execution the counts were six of nine
and one of nine, with zero of 18 controls. Some slow GETs therefore
finished before the command could begin its batch reads. Optimizing
read-back alone would not address that overlap with startup and
preflight. Containment selects by duration, so these counts are
diagnostic only and do not replace the start-based comparisons.

Across the manifest-move, epoch-check and single-header builds, a
stricter bound also excludes preflight. Count only GETs that started
after the driver launched a command and finished by that start time
plus `metadata_open` and `backend_open`. Unmeasured startup time can
only move preflight later. Four of six such GETs on root and four of
eight on data exceeded the paired p95 limit, versus one and zero at
the corresponding control slots. Median paired GET differences were
+306 and +341 µs, including median header-wait differences of +176
and +197 µs respectively. The samples cannot distinguish process
startup from opening the metadata client or the backend. They do
show that even eliminating the history lookup would leave some slow
GETs outside that window.

All 52 saved verdicts and late counts replayed unchanged. In the 29
unprofiled active/control runs with both timelines, every comparison
accounted for 120 pairs and the HTTP deltas summed exactly to the
wall-time deltas. No operation started between child reaping and the
end of command processing. For GETs starting before stdout readiness,
the largest mean difference was waiting for response headers. This
interval includes transport and gateway work; it does not isolate
storage, metadata or scheduling.

| GET start | Count | Over (test/control) | Before send Δ µs | Send Δ µs | Headers Δ µs | Body Δ µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Before stdout readiness | 447 | 171/11 | +12.22 | +8.72 | +298.94 | +58.93 |
| Output to exit | 35 | 4/0 | +0.87 | +0.32 | +91.56 | +50.67 |
| Idle at start | 6,478 | 248/132 | +0.69 | +0.40 | −3.52 | +3.88 |

**GET phase diagnostics (2026-12-16).** Gateway metrics now include
`arca_gateway_get_phase_seconds{phase="describe|map|chunk"}` with
three fixed labels. Description covers manifest resolution, conditions
and part selection. Routing includes any refresh. Chunk timing starts
inside the read task and includes fallback, validation and retries;
it is not just network time. Range tests checked one description and
map lookup for both a one-chunk range and a two-chunk range, with one
and two chunk observations respectively.

`STAGE_PUT_PROFILE=1` captures GET phases from the same scrape when
available. The fixed foreground workload reads exactly one nonempty
chunk per GET. Replay requires one observation of each phase per pair,
nondecreasing sums, no extra observations after the last sample, and
phase durations fitting within wall time (1 ns rounding allowance per
phase). `--verify-tails` reports signed sums in `gateway_deltas` against
matching control slots. `other_ns` is the difference in uninstrumented
wall time. The over-limit and before-stdout subsets can intersect;
neither is a substitute for the full comparison. These diagnostics do
not apply to parallel multi-chunk reads.

Two profiled runs at normal priority, group 3, parallelism 8, without
probes or pacing checked all 960 payloads. All 54 saved runs reproduced
the original verdicts and deadline counts. For the two new runs the
verdict is null: the extra scrape cost a median 5.281 ms per pair.
Mean paired GET differences in microseconds:

| Test slots | Count | Wall | Describe | Map | Chunk | Other |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 480 | +53.65 | +21.50 | +18.30 | +6.91 | +6.94 |
| Above control p95 × 1.05 | 21 | +749.46 | +382.05 | +128.27 | +146.52 | +92.62 |
| Started during CLI before stdout | 21 | +524.09 | +239.59 | +112.55 | +100.00 | +71.95 |

ABBA had no late pairs. BAAB had 12, all in the two idle controls:
six pairs took longer than 125 ms and six missed only after including
start delay. Control PUT p95 reached 70.663 and 95.697 ms; both
metadata and shard writes slowed. Host I/O full pressure was 3.322%
and 4.367% there versus 1.265% and 1.389% in active intervals.
Both runs logged FoundationDB `DiskNearCapacity` (minimum reported
available ratios 0.158653 and 0.153219). These observations do not
establish the cause of the stalls. A comparison on another filesystem
needs a new control on that filesystem.

**Short GET routing lookup (2026-12-16).** `read_get_manifest` reads
the routing counter alongside the two scans for regular objects with
0–64 declared chunks. All three use the manifest transaction's read
version. A missing counter means version zero; a malformed counter
fails the lookup. GET reuses a cached map only on exact equality with
the observed version, otherwise it reloads the routing tables. This
observation is not a lease: a move or repair can still race a read.
The existing durable retry path checks current placement and membership
after a failed or degraded read. Larger objects and multipart roots
keep the separate map check. HEAD, copy-source resolution and other
manifest callers do not request the counter. The cost of fetching the
counter moves from `map` to `describe` for short GETs.

Metadata tests covered old and current versions, 0/64/65 chunks,
missing versions, multipart roots and malformed counters. In the
gateway range fixture, registering a spare left the cached map behind.
The next GET observed the spare after two request-task transactions
(manifest and reload). A subsequent 64 KiB GET spanning two chunks
needed one instead of the earlier manifest plus version check. Counts
exclude separately spawned tasks. The TLS recovery smoke exercised
expired admission, restart, replacement at epoch 2 and cache outage:
two fallback reads served 4,194,315 durable bytes, then both hits
returned after reconciliation and refill.

For a fresh comparison all run data, including the private FDB and
storage nodes, used a second virtual disk on the same VM. Both builds
ran BAAB then ABBA at normal priority, group 3, no probes, no per-pair
scrapes or pacing and parallelism 8. All 1,920 pairs matched within
their deadlines; all four reports replayed exactly. No FDB trace in
these four runs contained `DiskNearCapacity`. The builds ran in
sequence, not interleaved. Do not pool them with the root-disk runs.

| Routing | Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- | --- |
| Separate | BAAB | +5.55% / +2.65% | +4.85% / +4.09% | 7 / 5 | 6 / 5 |
| Separate | ABBA | +10.21% / −17.84% | +0.88% / −10.25% | 10 / 1 | 4 / 0 |
| Combined | BAAB | +0.16% / +19.18% | −2.43% / +10.75% | 4 / 19 | 4 / 17 |
| Combined | ABBA | +0.50% / +9.97% | +0.61% / +0.70% | 3 / 8 | 5 / 6 |

Median GET p95 across eight intervals per build fell from 2.859 to
2.346 ms; even the largest new p95 (2.438 ms) was below the smallest
old one (2.758 ms). Mean time from send completion to headers fell
from 2.125 to 1.542 ms. Absolute GET latency improved in this sample,
but neither build passed the relative gate. In the combined BAAB
second comparison, 17/19 PUT and 13/17 GET exceedances did not overlap
any verification command. Mean `begin_put` increased by 0.806 ms
while mean shard write decreased by 0.092 ms in that comparison.

**Pending PUT and publication reads (2026-12-16).** The guarded
pending-generation lookup now reads cluster state with the header for
append, renewal, PUT commit and multipart part sealing. Only successful
checks are reused within the same transaction. A renewal that does not
extend the lease remains read-only. PUT commit reads the bucket by ID
and the current pointer together after validating the pending lease.
Both reads track conflicts. A missing bucket takes precedence over an
undecodable pointer. A bucket record with a different ID is rejected
before evaluating conditions or publishing anything.

The restore-during-readback fixture now starts a foreground upload
before switching to ReadOnly. In both ReadOnly and the subsequent
restored Active incarnation, the old writer could neither extend the
lease nor append a chunk nor publish. No chunk appeared. A shorter
renewal remained a no-op and the expiry boundary returned LeaseExpired.
This passed on MemKv and private FoundationDB. A separate metadata
test rejected missing, mismatched and malformed publication inputs
and committed the same pending generation after correcting them.

**Gateway PUT publication (2026-12-16, follow-up).** The gateway now
passes the bucket ID from `begin_put` and the original key to
`commit_pending_put`. Each attempt issues conflicting reads of the
generation header, bucket, current pointer and guard state together.
It checks the stored pending state and lease first, then requires the
stored bucket ID and key to match the destination before using the
publication inputs. The initial lease is not a source of authority.
Generation-only callers still read the header first. Both routes
share preconditions, version publication and conflict backoff.
Append and publication remain separate commits.

MemKv tests rejected changed keys and bucket IDs, accepted a renewed
lease, rejected a forged expiry and let only one of two competing
create-only writes publish. The readback restore fixture checked both
commit routes under ReadOnly and after incarnation change. Neither
published a current pointer or left a chunk.

On the second virtual disk, repeating BAAB then ABBA with the same
settings as combined GET routing gave 960 matching pairs within their
deadlines, with no `DiskNearCapacity` trace. Means over eight equal
intervals per build (ms per PUT) changed from 3.682 to 3.263 for
append, 3.913 to 3.328 for commit and 14.986 to 13.871 for gateway
total. Median interval PUT p95 changed from 19.604 to 18.144 ms.
These sequential runs do not isolate a causal effect.

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- |
| BAAB | −1.56% / −19.04% | +13.81% / −0.11% | 4 / 2 | 10 / 3 |
| ABBA | −16.95% / +6.37% | +21.57% / +0.28% | 0 / 8 | 10 / 4 |

Neither order passed. `--verify-tails` now groups each operation by
zero-based pair index modulo four (`slot_mod4`), i.e. four positions
in a 500 ms schedule relative to each interval's start. This does not
measure an absolute clock phase. Each group retains 30 slots, counts
exceedances on both sides against the original interval limit, and
reports overlapping test exceedances and signed wall-time deltas.
The first ABBA comparison had 9/10 GET exceedances in position 3,
only one of those overlapping a command. In the previous build's
second BAAB comparison, 18/19 PUT exceedances fell in position 3,
two overlapping commands. This concentration is not universal: among
48 failing unprofiled GET comparisons with verification on the root
disk, none had even 75% in one position. Replay checked all 54 root
and six second-disk reports separately; verdicts, deadline counts,
exceedance totals, overlaps and signed time sums reconciled.

A subsequent same-disk AAAA control with this build completed 480 pairs
on time. Without any verification commands, PUT p95 changed by +10.21%
and +13.71%, GET by +2.55% and −3.56%. PUT lag-four correlations were
0.335, 0.333, 0.446 and 0.487. The second comparison's 19 PUT exceedances
split 3/9/0/7 across the four positions. Replay reproduced the null
verdict. This shows variation without verification, not a correction
factor for the two failed orders.

**Arrival cadence controls (2026-12-16).** To distinguish every fourth
request from a fixed 500 ms delay, run `STAGE_CHURN=1 STAGE_FIXED=verify` with
`STAGE_VERIFY_ORDER=AAAA` and `STAGE_CADENCE_ORDER=FMMF`, `MFFM`,
`FNNF` or `NFFN`. `F` is fixed 125 ms. `M` alternates ten 100 ms gaps
with ten 150 ms gaps; `N` alternates ten 124 ms gaps with ten 126 ms
gaps. Six cycles retain 120 pairs in a 15 s schedule. The response
budget is always 125 ms from the scheduled start, not time until the
next arrival. All intervals are warm and idle, with no verification
commands. Replay checks each due time, rejects these schedules with
active verification and returns a null verdict. `--verify-tails` emits
`cadence_lags` instead of command-relative windows for these controls.
The smoke launcher checks comparison settings before allocating a run
directory or starting FDB. Use `python3 -I benchmarks/linux/staging-load.py
--check-churn` to check the driver options alone without a cluster.
Run recovery and repair workloads separately from `STAGE_CHURN=1`.

Each interval contributes two sets of six ten-slot blocks, split the
same way for the fixed schedule. Within a set, pair samples one to
five positions apart without crossing block boundaries, then calculate
Pearson correlation over the resulting 54, 48, 42, 36 or 30 pairs.
The centered series subtracts each ten-slot block's own mean before
pairing. This can itself induce negative correlation: compare with
the corresponding fixed blocks rather than interpreting zero as a
threshold. Constant series return null.

The four orders on the second virtual disk used the pending-read
build, signed persistent HTTP, pressure sampling and no per-pair
scrapes. All 1,920 payloads matched within budget; maximum start
delay was below 0.147 ms. No private FDB trace contained
`DiskNearCapacity`. Means of four interval correlations per row:

| Comparison | Block | Gap (ms) | PUT lag 4 | Centered PUT lag 4 | GET lag 4 | Centered GET lag 4 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Wide | First fixed | 125 | 0.329 | 0.269 | 0.193 | −0.137 |
| Wide | First mixed | 100 | 0.086 | −0.281 | 0.149 | −0.148 |
| Wide | Second fixed | 125 | 0.419 | 0.381 | 0.195 | −0.160 |
| Wide | Second mixed | 150 | −0.146 | −0.279 | 0.132 | −0.137 |
| Narrow | First fixed | 125 | 0.305 | 0.243 | 0.349 | 0.009 |
| Narrow | First mixed | 124 | 0.216 | 0.095 | 0.043 | −0.272 |
| Narrow | Second fixed | 125 | 0.522 | 0.460 | 0.078 | −0.161 |
| Narrow | Second mixed | 126 | 0.443 | 0.353 | 0.170 | −0.160 |

PUT lag four persisted near 125 ms but weakened at 100 and 150 ms.
At 100 ms the same 500 ms separation is lag five; its mean PUT
correlation was 0.265 raw and 0.018 centered. Neither a fixed request
count nor a 500 ms timer alone is established by these controls.
Block order, instantaneous load and host activity remain confounders.
All 54 root-disk and 11 second-disk verdicts and deadline counts
replayed unchanged. The four cadence reports also matched in full.

**Startup identity scan and repeatability (2026-12-16).** After loading
the map and registering node IDs by address, the gateway now overlaps
the acknowledged-identity scan with the admission and delete-fence
transaction. The admission clock starts when the decision arrives.
Both finish before the first periodic refresh can overwrite either
observation. An identity scan failure remains best effort; a malformed
admission or fence record prevents startup. The staging fixture observed
two concurrent transaction starts and checked all three failure cases.
Gateway tests covered startup tokens, rejoin and partial-copy cleanup.

In one private TLS cluster on the second virtual disk, 20 alternating
warm CLI pairs verified the same retained 4,194,315 bytes with no
inserts. Compared with the pending-read build, median `backend_open`
fell from 8.493 to 7.951 ms (18/20 faster, median paired change
−0.605 ms). CLI wall medians were 46.940 and 44.967 ms, but only
11/20 pairs improved. Two stale fills returned `stale_record`; recovery
included a member replacement at epoch 2, durable fallback for both
chunks during cache outage and two cache hits after refill.

On that disk, run BAAB then ABBA, followed by a fresh ABBA then BAAB
with the same binary and settings (fixed verify, group 3, no probes,
normal priority, parallelism 8, persistent signed HTTP, pressure on,
no pacing or per-pair scrapes). All 1,920 pairs matched on time and
all four reports replayed exactly. No `DiskNearCapacity` trace was
observed. The first two orders passed; **both failed on repetition**.

| Run | Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- | --- |
| First | BAAB | −1.87% / −1.88% | +0.47% / −5.69% | 1 / 3 | 4 / 1 |
| First | ABBA | +4.35% / −4.67% | +3.01% / −3.25% | 6 / 2 | 5 / 1 |
| Repeat | ABBA | −4.24% / +6.45% | +9.96% / −11.28% | 0 / 7 | 13 / 1 |
| Repeat | BAAB | −1.18% / +7.78% | +10.33% / +8.24% | 6 / 10 | 10 / 11 |

Across 40 commands per two-order set, cumulative CLI wall time was
3.508 then 3.531 s, versus 3.366 s in the earlier pending-read runs.
GET overlaps numbered 27 then 28 versus 25 earlier. The paired startup
improvement did not translate into less measured overlap. From first
set to repeat, the median of four idle GET p95 values fell from
2.306 to 2.162 ms while the active median rose from 2.277 to 2.348 ms.
None of the 17 over-limit PUTs in the two failing PUT comparisons
overlapped a command. This does not rule out delayed effects.

As a sensitivity check, keep each active interval's 120 durations and
count exceedances against both the first and repeated control limits
for the same order and slot. Each cell below lists counts against the
first / repeated limits. The official counts are the first number in
the first sample and the second number in the repeat. Cross-run counts
are diagnostic only.

| Failed on repeat (zero-based active interval) | First / repeated limit (ns) | First sample | Repeat sample |
| --- | ---: | ---: | ---: |
| BAAB 0 GET | 2,363,542 / 2,272,482 | 4 / 5 | 8 / 10 |
| BAAB 3 PUT | 19,740,172 / 20,583,121 | 3 / 3 | 12 / 10 |
| BAAB 3 GET | 2,571,671 / 2,212,456 | 1 / 16 | 1 / 11 |
| ABBA 1 GET | 2,313,605 / 2,268,411 | 5 / 7 | 10 / 13 |
| ABBA 2 PUT | 22,137,616 / 20,047,791 | 2 / 7 | 3 / 7 |

For BAAB 3 GET and ABBA 2 PUT, either active sample would cross the
six-exceedance allowance only with the repeat limit. The other three
repeat samples exceeded six even under their first limits. Control
variation alone does not explain all five failures.

**Warm fill retries (2026-12-16).** Preflight collects a chunk count,
the largest missing chunk and whether any placement belongs to another
tier. For ordinary versions with 0–63 chunks, the two bounded ranges
and root binding share a read version. Longer and multipart inputs
keep the paged checks. Execution takes fresh records. If all placements
were present, `fill` can use the first target from that traversal just
like `verify`. Any gap discards this target before read-back, including
when a peer wins publication or completes while the caller waits. All
shards and the final binding still need verification. The MemKv fixture
for two warm versions (three chunks) fell from 16 to 10 attempts.

For a paired smoke, set `STAGE_FILL_BASELINE_BIN` instead of
`STAGE_VERIFY_BASELINE_BIN`. The script records `fill-binaries.sha256`
and `fill-pairs.jsonl` and checks that both clients verify both chunks
with no insertion or cleanup. This measures retry costs, not foreground
p95: the foreground verify workload does not execute the fill path.

In a private TLS cluster the old and new CLI alternately checked the
same 4,194,315 bytes at exactly that capacity. All 40 commands verified
both chunks without adding copies. The same smoke rejected two stale
retries, replaced a durable member at epoch 2, served both chunks from
durable storage during cache outage and hit both after recovery.

| Warm fill median (ms) | Previous | New | Faster adjacent pairs |
| --- | ---: | ---: | ---: |
| Preflight | 3.341 | 2.711 | 20/20 |
| Execution | 11.417 | 10.409 | 20/20 |
| Of which: records | 1.175 | 0.652 | 20/20 |
| Of which: verification checks | 2.073 | 1.512 | 20/20 |
| CLI wall | 47.216 | 46.980 | 13/20 |

The separate private FDB fixture measured 10 attempts each for warm
fill and verify over two versions and three chunks. Deletion during
ordinary and multipart read-back, restore during read-back and a peer
publishing the tail passed. The in-memory eviction fixture now removes
the placement just after the range read; no coverage is credited.

**Bucket loss after preflight (2026-12-16).** Removing the remaining
versions and then their bucket reproduced an unclassified staging
failure. A missing bucket now invalidates the bound version just like
a replacement bucket with another ID. This also takes the normal
rejection path at placement publication. A paged traversal losing
records to GC handles a missing bucket on its diagnostic lookup.
`still_present` retains the planner's `NoSuchBucket` error. MemKv and
private FDB fixtures retry both preflighted modes before and after recreating the
name: `version_gone`, no shard reads and zero credited or inserted bytes.

**Time since command completion (2026-12-16).** `--verify-tails`
now includes `command_state` for each operation, based only on events
up to its start. Use the last command started in the same interval.
Its measured end includes driver bookkeeping after process exit. At
that instant the elapsed-time bucket starts at zero; 125 and 500 ms
belong to the later bucket. An operation that runs into the next
command stays in its original bucket (`starts_during` counts those
cases). `before_first` and `no_commands` distinguish the two cases
without a previous start. Only populated buckets appear.

All 54 root and 15 second-disk verdicts and deadline counts replayed
unchanged, including four full cadence reports. Below are only the
10 second-disk runs with a non-null verdict (20 comparisons, multiple
builds). Counts above the adjacent control limit use the same slot in
each interval; mean differences include all requests in the bucket.

| At operation start | GET count | GET over (test/control) | GET Δ µs | PUT count | PUT over (test/control) | PUT Δ µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Running | 126 | 44/5 | +253.86 | 143 | 18/5 | +1110.86 |
| Ended <125 ms ago | 201 | 8/2 | +6.58 | 200 | 9/7 | −366.50 |
| 125 to <500 ms | 600 | 17/16 | −22.31 | 600 | 22/17 | −392.60 |
| ≥500 ms | 1473 | 51/27 | −9.43 | 1457 | 57/41 | −272.67 |

Of the 17 slow PUTs in the two failing repeat PUT comparisons above,
one started within 125 ms of completion, six in the next 375 ms and
ten at least 500 ms later. The corresponding sample sizes were 20,
60 and 145. This does not suggest a concentration immediately after
exit. The running cohort is not randomized and GET starts depend on PUT.

**Small GET header overlap (2026-12-16).** For a full manifest lookup
by the GET path, a current or retained pointer of at most 4 MiB now
starts both generation-wide scans alongside the generation header
and map counter. Each initial scan is capped at 65 rows. This build
discarded both scans if either filled or the header declared over 64
chunks. The December 17 continuation change above supersedes that
fallback for ordinary objects.
Tests cover a malformed record beyond the scan window in either range,
a 65-chunk object with a malformed speculative map counter, retained
versions and multipart roots. The GET transaction count is unchanged.

On the second disk, fixed verify with group 3, no probes, parallelism
8, normal priority and no pacing, all 960 pairs finished on time.
Both saved reports replayed exactly. No `DiskNearCapacity` was seen.

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- |
| BAAB | −0.48% / −18.12% | +6.61% / +9.33% | 3 / 0 | 8 / 10 |
| ABBA | +9.59% / +3.12% | +2.25% / +2.55% | 7 / 2 | 2 / 4 |

Compared with the two earlier identity-scan sets, median GET p95
across eight intervals was 2.030 ms versus 2.277 and 2.301 ms. Mean
response-header wait was 1.347 ms versus 1.553 and 1.548 ms. These
were separate runs, not an interleaved binary comparison. Eight of
21 GETs starting during a command exceeded the limit. Neither order
met the combined gate.

In the repair and outage smoke, the old 4 MiB + 11 byte version fell
back twice after cache shutdown. A signed range GET of bytes 2–6
with the explicit newer version ID then read 11 durable bytes, sent
the expected five bytes and recorded no cache hit or fallback. Both
old chunks hit after recovery; deleting the old version left the new
one readable.

**Distinct-key probes under foreground load (2026-12-16).** With
the same second-disk settings as the small GET runs, the shared
newest-row probes reduced binding transaction count but did not
improve the measured preflight. Across 40 commands per set, median
preflight was 8.430 ms versus 7.394 ms previously, cumulative command
wall time 3.575 versus 3.258 s and active-phase child CPU 1.852 versus
1.719 s. Execution also moved from 43.904 to 50.274 ms (medians).
These are separate runs. Both new reports replayed exactly.

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit | Late pairs |
| --- | --- | --- | --- | --- | ---: |
| ABBA | +3.27% / +20.17% | +15.24% / +0.56% | 5 / 24 | 19 / 4 | 0 |
| BAAB | −11.69% / +538.33% | −0.76% / +8.14% | 2 / 42 | 4 / 9 | 10 |

All ten late pairs occurred in the last active BAAB interval (PUT
p95 121.801 ms versus 19.081 ms control). Five exceeded 125 ms in
service and five missed only after including start delay. Only one
of those ten PUTs intersected a verify command. Response-header waits
were 110.69–172.73 ms, and all ten GETs took under 2.375 ms.
There were 31 PUTs above 50 ms, all in slots 53–88 (zero-based),
and none in the other seven intervals.

Host-wide full I/O pressure reached 9.31% in that interval. The last
two five-second `ProcessMetrics` samples in each FDB trace showed
1,611 then 1,635 disk writes, `DiskWriteSeconds` 0.541 then about
5.000, and `DiskIdleSeconds` 4.581 then 1.393. These are observations
of the same device, not three independent samples to add together.
No `DiskNearCapacity` was recorded. Disk contention is consistent
with the delay, but these counters cannot identify the writer or
establish that the probes caused it. Keep the failed run in full.

**Disk evidence across retained runs (2026-12-16).** In
`--verify-tails`, `mean_phase_delta_us` compares the rounded mean
gateway times per PUT in each active/control pair. It does not
apportion a percentile. In the final BAAB comparison the mean total
rose 24,017 µs; begin, append, commit and shard writes rose 6,751,
5,862, 7,588 and 3,817 µs respectively. Timers are rounded separately.
Multiple steps slowed together.

`fdb_disk_peak` selects the largest `DiskWriteSeconds` in the run's
`fdb/logs/trace*.xml` `ProcessMetrics` rows, with its own elapsed time,
idle time and write count. It is null without complete samples. The
observation count includes multiple processes watching the same disk.
Do not add their counters, align trace wall times directly with
monotonic request times or treat the peak as a phase measurement.
The peak covers startup and teardown as well as the four intervals.

All 73 saved decisions and late counts replayed unchanged, including
four complete cadence reports. The 292 intervals used different
builds and workloads. Of the 43 late pairs, 27 occurred in intervals
without verification. The table separates the two devices and gives
the range of whole-run peaks in seconds (roughly five-second samples).

| Device | No late pairs: runs / peak range | Late pairs: runs / peak range | Late intervals: active / idle |
| --- | --- | --- | --- |
| Root | 49 / 0.777–1.708 | 5 / 2.822–4.057 | 1 / 6 |
| Second disk | 18 / 1.060–2.408 | 1 / 5.00003 | 1 / 0 |

The peaks separated deadline outcomes in this sample but not p95
outcomes. Among on-time runs with a verdict, 40/44 on root and 11/13
on the second disk still missed the p95 gate. No peak or pressure
threshold is used to exclude trials or adjust the gate.

For those 57 on-time runs with verdicts, keep each original control
limit and all 120 slots. Count how often **more than six** active
requests already exceeded that limit without intersecting any verify
command (`over - command_overlap.test_over > allowed`). This is a
diagnostic count, not a percentile recomputed on a subset.

| Device | Comparisons per operation | GET failures / of which >6 outside | PUT failures / of which >6 outside |
| --- | ---: | ---: | ---: |
| Root | 88 | 44 / 18 | 28 / 21 |
| Second disk | 26 | 9 / 7 | 9 / 6 |

On the second disk, 57 of 160 GETs that started during verification
exceeded the limit versus five matched control slots. Direct overlap
remains relevant but shortening the command alone cannot clear the
seven GET and six PUT comparisons above if other durations stay fixed.

**Overlapping gateway publication reads (2026-12-16).** Repeated
the small GET baseline's BAAB then ABBA on the second disk, with
independent key histories, 24 entries per command, eight-way preflight,
no probe, no pacing and default priority. Both reports replayed
exactly. All 960 pairs completed within 125 ms; neither FDB trace set
reported `DiskNearCapacity`. The private FDB restore fixture rejected
the new publication route in both ReadOnly and the restored incarnation.

| Order | PUT p95 change | GET p95 change | PUT over limit | GET over limit |
| --- | --- | --- | --- | --- |
| BAAB | +17.13% / −7.07% | −1.11% / +8.11% | 10 / 4 | 3 / 17 |
| ABBA | +0.23% / −14.28% | −1.28% / +1.27% | 2 / 1 | 4 / 3 |

Across eight intervals per build, mean commit time was 3.670 then
3.5165 ms per PUT. Mean begin time rose from 4.583 to 4.979 ms and
gateway total from 14.455 to 14.804 ms. Median interval p95 rose
from 18.828 to 19.289 ms for PUT and 2.030 to 2.112 ms for GET.
These sequential runs do not establish an end-to-end improvement.
In the failing BAAB comparisons, all ten over-limit PUTs and 15 of
17 over-limit GETs fell outside CLI execution. Across the eight new
intervals the device recorded 1,104–1,740 flushes and 695–1,980 ms
of accumulated flush time. The largest flush time was in the last
ABBA control, also the highest PUT p95 (24.068 ms). Keep that control
in the comparison; a single passing order is insufficient.

**Deletion during final verification.** With the last multipart shard
read suspended, deleting the root version and removing the last part's
cache placement used to return `target_changed`. The final read now
checks cluster state, then the root binding, then the copy and group
at the same read version. This returns `version_gone` when both are
absent. A changed group on a retained version still fails verification.
Both MemKv and the private FDB fixture reported the missing root at
original index 2, credited only the preceding one-byte version and
inserted zero bytes. Warm fill and verify still used ten transactions
each for the two-version, three-chunk input.

**Sensitivity to the two controls (2026-12-16).** For runs with a
verdict, `--verify-tails` adds `control_sensitivity`. For each operation,
`spread_pct` is the difference between the two control p95s divided
by the smaller one, in percent. `over_controls` lists the zero-based
control indices whose 105% limits the active p95 strictly exceeded.
`over_both_outside` counts individual requests above the higher limit
that did not intersect any verify command. It uses all 120 slots and
integer nanoseconds. These diagnostics never change the paired gate.

All 75 saved verdicts and deadline counts replayed unchanged. Among
the 59 on-time runs with verdicts, the following counts pool different
builds and settings **within** a device. Each cell counts active
intervals exceeding both control limits, then the subset with more
than six requests above both limits outside commands.

| Device | Active intervals | GET both / >6 outside | PUT both / >6 outside |
| --- | ---: | ---: | ---: |
| Root | 88 | 25 / 5 | 13 / 11 |
| Second disk | 30 | 8 / 3 | 8 / 4 |

Of seven passing runs, only three had every active p95 within 5% of
both controls. In the publication BAAB, the first PUT and last GET
failed against both controls, with ten and five requests respectively
above both limits outside commands. In ABBA the PUT controls differed
by 24.92%. The second active interval passed its assigned control for
both operations but would miss against the first. This limits how
much evidence one passing order provides.

Separately, three earlier root-disk profile runs had verification and
no late pairs. Of 720 active PUTs, 20 exceeded both control limits.
Eighteen of those did not overlap a command. Relative to their original
matched control slots these 18 averaged +7.010 ms wall time, including
+4.442 ms in `begin_put`, +1.468 ms in append, +0.698 ms in commit
and +0.382 ms writing shards. `begin_put` had the largest increase in
13 of 18. Only one run had GET profiling and only one GET met both
filters. There were no second-disk profile runs. Profiling adds a
scrape after each pair, so these samples cannot establish a verdict
or characterize the newer publication build.

**Opening commit timing (2026-12-16).** The gateway records
`arca_gateway_begin_put_commit_seconds` once per returned generation
open, including failures. The transaction loop times `Txn::commit`
only for a timed open. A lost response after apply and a second unknown
outcome before apply still use the original generation and retry policy.
The fault fixture delays the first response and checks that its time
survives the successful retry. A missing bucket records no commit time.

The staging driver reads the additional sum and count in its existing
gateway scrapes. `begin_commit` includes guard work performed inside
commit and time awaiting completion, not just disk I/O. `begin_other`
is the remainder of `begin_put` including the bucket and state lookup,
preparation and retry overhead. Both are nested within `begin_put`.
The driver rejects inconsistent coverage, counts or a commit duration
larger than its parent. Earlier traces omit both fields. With
`STAGE_PUT_PROFILE=1`, `--verify-tails` also splits `put_lag4.opening`
into `begin_commit`, `begin_other` and `rest` (everything outside
`begin_put`). These signed contributions sum to the client wall
correlation. Profile runs still carry no acceptance verdict.

One BAAB profile on the second disk used group 3, eight-way preflight,
no probe, no pacing and the default worker count and priority. All
480 signed pairs met the deadline. The report replayed exactly.
`begin_put` averaged 4.817 ms: 4.033 ms (83.73%) awaiting commit and
0.784 ms elsewhere. The commit range was 1.805–15.149 ms, versus
0.554–1.111 ms for the remainder. The table uses 120 requests per row.

| Phase | Mean opening commit (ms) | Mean other opening (ms) | PUT lag 4 | Commit contribution | Other opening contribution |
| --- | ---: | ---: | ---: | ---: | ---: |
| B0 | 4.364 | 0.796 | 0.30094 | 0.23276 | −0.00175 |
| A1 | 3.974 | 0.798 | 0.26055 | 0.26458 | +0.00221 |
| A2 | 4.135 | 0.774 | 0.18357 | 0.21542 | −0.00111 |
| B3 | 3.658 | 0.766 | 0.42118 | 0.24943 | +0.00422 |

Mean client PUT lag-four correlation was 0.291557, comprising
0.240549 from opening commits, 0.000892 from the rest of `begin_put`
and 0.050116 from everything else. Both controls showed the pattern.
The slowest mean opening commit by slot modulo four moved between
positions 3, 0, 1 and 0. This does not identify a periodic writer.

`tails.put.opening_deltas` sums signed differences from the matched
control slots for over-limit PUTs, split by actual command overlap.
The three parts sum to `wall_ns`. Here the eight over-limit PUTs
averaged +8.321 ms wall time and +7.149 ms in opening commits. The
seven outside commands averaged +8.317 and +7.157 ms respectively.
Of 20 over-limit GETs, nine overlapped verification. Mean GET wall
time rose 420 µs in those 20 slots, including 288 µs in `describe`
and 63 µs in `chunk`. This is a diagnostic with an extra scrape per
pair, not evidence that a change passed either gate.

**GETs by command state at request start (2026-12-16).** The offline
`tails.get.gateway_deltas` breakdown now partitions `all` and `over`
using only the CLI state at GET start. Counts below are GETs in active
intervals. Values are mean differences in µs from matching control
slots, before the bucket hint change. `describe` includes metadata
lookup and request checks. Each run has 240 active and 240 control
pairs. The first root run had 12 late pairs; it is retained separately.

| Device | Late pairs | CLI running: count (over) | Wall / describe Δ (µs) | CLI not running: count (over) | Wall / describe Δ (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Root | 12 | 12 (4) | +400.64 / +168.71 | 228 (9) | +44.38 / +16.36 |
| Root | 0 | 13 (4) | +416.32 / +190.47 | 227 (4) | +23.85 / +9.20 |
| Second disk | 0 | 14 (9) | +301.68 / +179.56 | 226 (11) | +25.40 / +9.95 |

The number of GETs starting during commands is small. Start time
depends on the preceding PUT. These differences do not isolate the
effect of verification or predict an improvement in p95.

**Repeated GET bucket lookup.** Each gateway shares a single recent
bucket name and ID across its clones. On a name match, `GetBucketHint`
requests the bucket and current pointer with one `get_many` instead
of two sequential point reads. The transaction still reads both keys.
No lock is held during I/O. A miss or a busy hint may use the normal
lookup. A different bucket ID discards the speculative bytes before
decoding and reads the actual pointer at the same read version.
Explicit historical versions still use the resolved bucket's history.
The hint never supplies an object, authorization decision or routing
version. The local tests cover deletion, same-name recreation with
malformed old rows, a delete marker, and a conflict followed by a new
binding with the entire old history intact.

**Bucket hint comparison (2026-12-16).** With the previous test
filesystems below the space check, both builds ran on another VM's
data disk. Each run used a fresh private three-process TLS database.
No other runs from the earlier host are pooled here. The smoke driver
now saves `staging-inputs.sha256` in the private run directory before
launch, covering the binary, FDB server, launcher, workload scripts
and persistent signing client when used. All four inventories verified
and all four reports replayed exactly. Workload sources and FDB server
matched. The following rows are in execution order. The baseline is
the opening-commit build. The candidate also includes the staging
failure diagnostics and cold-fill routing change.

| Build | Order | GET p95 change | PUT p95 change | GET over limit | PUT over limit |
| --- | --- | --- | --- | --- | --- |
| Baseline | BAAB | −0.47% / −4.16% | +37.75% / −5.87% | 4 / 2 | 36 / 2 |
| Candidate | BAAB | +8.56% / +10.70% | +0.97% / −7.82% | 10 / 13 | 6 / 0 |
| Candidate | ABBA | +3.28% / −1.46% | +19.76% / +31.11% | 5 / 4 | 30 / 37 |
| Baseline | ABBA | +6.38% / −2.16% | +1.14% / +6.09% | 8 / 3 | 3 / 7 |

All 1,920 signed pairs met 125 ms, with no capacity events. Each B
verified 240 entries using 24 per command, eight-way preflight, no
probe or pacing, default workers and priority. Neither build passed
either order. Across eight intervals per build, median GET p95 was
2.093 then 1.985 ms and mean send-complete to headers was 1.367
then 1.276 ms. Median PUT p95 was 18.795 then 19.018 ms. The GET
medians fell more in controls (2.117 to 1.891 ms) than in active
intervals (2.093 to 2.032 ms). These are sequential observations.

In candidate BAAB the GET controls differed by only 0.28%. In the
two B intervals, five and 13 GETs outside CLI execution exceeded both
control limits. Relative to their matched slots those GETs averaged
+464 and +473 µs, of which +445 and +338 µs were between sending
the request and receiving the headers. This is a subset selected on
latency, not a decomposition of the change in p95.
In candidate ABBA, 24 and 15 PUTs outside the CLI
exceeded both controls. Mean opening commit time increased by 1.650
and 1.537 ms in those intervals relative to their matched controls.
The run's largest FDB write-time observation (4.430 s in 5.000 s)
ended about 64 s before the final phase file timestamp, before the
timed workload by this approximate comparison. The two active
intervals recorded 1,120 and 1,249 ms of device flush time. Do not
attribute the PUT changes to that whole-run peak.

The same candidate also passed the combined repair and admission
outage smoke. With cache storage offline, the retained 4,194,315-byte
object used two durable fallbacks. A range of the current version
returned five bytes from its own 11-byte durable chunk. The restored
old version used two hits and no durable bytes.

Three separate empty private databases passed the page-boundary,
readback-deletion and source-change fixtures. The 65-chunk warm
verify took 74 transaction attempts. Deleting the version and
withdrawing the next placement during the index-63 read reported
`version_gone`. The two-version cold fill took 21 attempts; warm
fill and verify each took 10. The physical shard deletion and
index-63 placement withdrawal variants remain local tests.

**Clock alignment and idle phase controls (2026-12-16).** Each phase
now brackets two wall-clock observations with monotonic timestamps,
one before its first scheduled slot and one after the work finishes.
`--verify-tails` reports `fdb_alignment` separately from the verdict.
Older runs have `null`. If the observed offset range exceeds 1 ms,
alignment is disabled. The diagnostic cannot detect every clock step
between observations. Neither file modification times nor wall-clock
timestamps participate in foreground scheduling or deadline checks.

For each `ProcessMetrics` record with a timestamp, the interval ends
at `Time` and spans `Elapsed`. `disk_peaks` selects the largest
`DiskWriteSeconds` observation wholly inside each phase from its
first due time to its last GET completion, allowing the offset range
and a 1 ms margin. A null entry means no qualifying record.
`peak_position` classifies the whole-run peak as a zero-based phase,
`before`, `after`, `boundary_or_gap`, or null without a timestamp.
No observer totals are combined. The longer latency windows remain
whole-run diagnostics.

The bucket-hint build ran four profiled trials on the new test host.
All 1,920 signed pairs met their deadlines. There were no capacity
events. The four reports replayed exactly and carry no verdict.
Each phase had six fully contained observations from three processes.
All four whole-run peaks crossed a boundary or fell in a gap.

| Order | Phase start spacing | Offset spread (ns) | Whole-run peak (s) | Contained disk peaks by phase (s) | PUT p95 differences |
| --- | --- | ---: | ---: | --- | --- |
| BAAB | normal | 932 | 1.183 | 0.476 / 0.426 / 0.499 / 0.599 | +12.18% / −9.36% |
| AAAA | normal | 821 | 1.267 | 0.506 / 0.505 / 0.552 / 0.622 | +19.86% / +17.31% |
| AAAA | 16 s | 973 | 1.284 | 0.464 / 0.481 / 0.756 / 0.752 | −1.17% / +16.38% |
| AAAA | 16.1 s | 641 | 1.346 | 0.499 / 0.475 / 0.499 / 0.718 | −22.67% / −15.01% |

In normal BAAB, 12 of 15 over-limit PUTs did not overlap the
command. Mean lag-four PUT correlation was 0.3815, including 0.3539
from opening commits. In normal AAAA it was 0.3688, including 0.3128
from opening commits. With no verification, the second phase's 26
over-limit PUTs averaged +5.273 ms against their matched slots,
including +4.959 ms awaiting the opening commit.

`STAGE_PHASE_STRIDE_MS=16000|16100` requires `STAGE_FIXED=verify`,
`STAGE_VERIFY_ORDER=AAAA` and no cadence override. It schedules the
four origins relative to the first one and refuses a missed origin.
Each phase retains 120 pairs at 125 ms spacing. Replay checks the
requested spacing against every origin. The 16 s control preserves
the scheduled offset modulo 500 ms; 16.1 s shifts it by 100 ms.
`put_drift[].slot_mod4_mean_ms` shows three consecutive blocks of
40 requests, each with four means of ten observations. In the 16 s
control the mean opening commits by slot in phase zero were 4.780,
2.576, 4.961 and 2.869 ms. In phase three they were 2.657, 4.531,
2.670 and 4.889 ms. The slower slots switched parity despite aligned
origins. These runs neither identify a periodic writer nor establish
a preferred schedule. Keep the original acceptance schedule.

**Gateway transaction counters and source collection (2026-12-16).**
The benchmark records the gateway's metadata counters in the existing
phase scrapes. Profiled runs also record them after each pair. Replay
rejects incomplete snapshots and counter decreases within and between
phases. Older traces omit `gateway_transactions`. These process-wide
counts include background work and exclude the staging CLI. A slot
identifies a scrape interval, not the request that issued a transaction.

Two more bucket-hint profiles (ABBA and AAAA) completed all 960 pairs
within budget, without capacity warnings. Both reports replayed exactly.
Across the eight phases, 5,224 gateway transaction attempts included
zero recorded conflicts, retries after unknown commits or exhausted
retry budgets. The maximum opening commit wait in each phase occurred
in a five-attempt interval (788 of 960 intervals had five attempts).
The longest wait was 13.770 ms. Gateway retries do not explain these
peaks. ABBA PUT p95 differences were −0.79% and −19.23%; AAAA showed
−3.27% and +6.34%. Neither profile counts toward acceptance.

An admitted fill that lost a durable source during collection used
to return `source_read`. On a degraded or failed source RPC, after
checking for a move, the gateway now checks cluster state and the
root version binding before recording an integrity finding. Healthy
reads need no extra transaction. In memory and on private FDB, deletion
and physical collection during a blocked source read returned
`version_gone`, with no new degraded or unreadable reads, no cache
writes and no checked bytes. Losing two durable members with a live
binding still returned `source_read` and recorded one unreadable read.

For short PUTs the streaming writer caps the initial receive allocation
at the exact remaining body length when available. It still reads to
EOF, applies admission to actual bytes and uses the same chunk limit.
Local round trips with known and unknown lengths covered zero, one,
and one byte either side of and exactly at a 256 KiB test boundary.

The resulting build completed 960 unprofiled pairs on the same host
with no missed deadlines or capacity warnings. BAAB passed (PUT
+1.34% / −11.98%, GET +0.38% / +2.27%). ABBA missed on PUT
(+7.89% / +6.36%, GET +0.70% / −2.81%). Its two idle PUT p95s
differed by 30.56%. No gateway metadata retry was recorded across
5,223 attempts. Both reports replayed exactly. Against the earlier
bucket-hint runs, mean `body_read` went from 5.262 to 4.880 µs;
the timer starts **after** initial allocation. Median interval GET
p95 was 1.985 then 1.982 ms and PUT p95 was 19.018 then 20.005 ms.
These separate runs do not establish a latency gain. Both orders must
still meet the original 5% bound.

**Shared stripe payloads (2026-12-16).** PUT, protected cache fill
and cache repair now slice immutable input bytes for stripes with no
padding. Replication uses the same payload for each destination.
Writes, receipts, delete tokens and capacity charges remain per shard.
Padded inputs, including empty chunks, use the original split.
Verification checks logical CRC and zero padding, compares each replica
directly with the full data shard and regenerates parity for RS.
Tests compared all shard bytes with canonical encoding on both sides
of alignment boundaries, including input slices at offset one.

Local arm64 release measurements below time encoding and dropping
the output only. Each cell is the median per operation across 20
paired batches after two warmups, alternating which path runs first.
Each batch used 20,000 / 64 / 3 repetitions respectively. Inputs were
already in memory. No RPC, storage, checksum or metadata time is included.

| Protection | 10 B (ns), split → shared | 128 KiB (µs) | 4 MiB (µs) |
| --- | ---: | ---: | ---: |
| Three replicas | 124.60 → 20.95 | 10.839 → 0.020 | 349.299 → 0.028 |
| RS GF8 2+1 | 172.71 → 175.46 | 31.827 → 29.972 | 1,050.667 → 980.187 |
| Leopard GF16 4+2 | 297.59 → 297.48 | 13.125 → 9.336 | 369.167 → 285.910 |

Both 10-byte RS cases needed padding. For 4 MiB, all three schemes
shared the input; three replicas avoided copying 12 MiB. This measures
payload preparation, not a foreground p95 improvement.

**Replica checksum reuse (2026-12-16).** When every encoded shard shares
the exact address and length of the immutable input, the PUT worker
uses the logical CRC-32C for all member acknowledgements, including on
placement retries. It still checks every reply. A prefix, a padded
shard or a shifted slice disqualifies the entire stripe from reuse.
An arm64 release microbenchmark compared the logical CRC plus three
expected member CRCs in 20 alternating pairs after two warm-ups. Median
time fell from 20.08 to 6.07 ns at 11 B, 7.856 to 1.971 µs at 64 KiB
and 491.630 to 124.098 µs at 4 MiB. The last size is a synthetic
replication case above the foreground configuration's threshold.
The 11 B saving is too small to explain millisecond-scale PUT variation.

With the same 125 ms schedule, group of three and external probe off,
all 960 pairs met deadlines. ABBA passed (PUT +1.34% / −4.65%, GET
+1.80% / −5.00%). BAAB failed (PUT +293.04% / −15.43%, GET +6.10% /
+7.06%). Each run recorded 2,611 gateway transaction attempts without
conflicts, unknown retries, exhaustion or FDB capacity warnings.
First BAAB PUT p95 was 67.443 ms against 17.159 ms. Of 27 PUTs above
the 5% limit, 25 were outside staging commands. All 15 PUTs longer
than 30 ms occurred in slots 102–119. Mean gateway time rose across
opening commit (+1.707 ms), shard write (+1.744 ms), append commit
(+1.985 ms) and publication (+1.340 ms). The run does not isolate
the cause of the burst or establish a foreground improvement.

**Continuous intervals without staging work (2026-12-16).** In that
first BAAB comparison, PUTs 103–109 each exceeded the paired limit.
The first started 88.338 ms after the last verification command ended.
The seven requests spanned 772.583 ms, enough to miss p95 even if all
other slots met the limit. This was unusual in the archived trials.
The table counts comparisons exceeding the paired p95 limit, then
the subset with seven exceedances in one continuous interval outside
all command and probe windows. Each scored run has two comparisons.

| Test host and filesystem | Scored runs | PUT misses | PUT subset | GET misses | GET subset |
| --- | ---: | ---: | ---: | ---: | ---: |
| First, root | 32 | 19 | 1 | 18 | 0 |
| First, data | 8 | 8 | 3 | 4 | 1 |
| Third, root | 47 | 30 | 1 | 48 | 2 |
| Third, data | 16 | 11 | 1 | 11 | 1 |

All 127 saved runs replayed with matching recorded fields, including
earlier reports with fewer schedule windows. The 24 diagnostic runs
are excluded from the table. Builds and grouping varied across runs;
these counts describe the archive, not relative filesystem performance.
Neither a gap nor overlap identifies the cause of a slow request.

**Concurrent compatibility reads, foreground check (2026-12-16).**
With the same 125 ms spacing, groups of three and external probe off,
all 960 pairs met deadlines. BAAB missed the gate (PUT +4.96% / +15.16%,
GET +14.52% / +28.65%), as did ABBA (PUT +15.10% / +7.19%, GET +8.93% /
+9.21%). The gateway recorded 2,610 and 2,612 attempts respectively,
without conflicts, unknown retries or exhaustion. Neither run had FDB
capacity warnings. The isolated lookup speedup did not establish a
foreground improvement.

In each of the seven missed comparisons, more than six requests exceeded
the limit outside the commands. In the second BAAB GET comparison, 36
of 41 exceedances were outside commands. Slots 69–75 spanned 750.649 ms
without a command. Compared with the same seven control slots, mean
time from request send completion to response headers rose from 1,186
to 1,501 µs and body time from 248 to 411 µs. These client timings
cannot isolate metadata latency from other server, network or client work.

**PUT group selection (2026-12-16).** Filter by state, coding, tier
and exclusions before sorting. With one candidate, room cannot affect
the ranking. Borrow the group from the current map instead of cloning
its strings and members. Multiple candidates still rotate in ID order
within 10% of the best room. Map freshness, epoch rejection, node
capacity checks and retries are unchanged.

In a local arm64 release comparison, 1,024 salts per configuration
matched the former selector. Median ns per selection across 20
alternating pairs of 10,000 calls, including synthetic room-map
construction when requested:

| Groups / candidates | Before | After | Faster pairs |
| --- | ---: | ---: | ---: |
| 3 / 1 | 336.0 | 29.1 | 20 |
| 3 / 2 | 335.6 | 217.8 | 20 |
| 32 / 4 | 1129.0 | 1001.6 | 20 |
| 32 / 32 | 1574.3 | 1561.6 | 14 |

At 125 ms, group three and external probe off, ABBA passed (PUT
−7.81% / +1.56%, GET −11.40% / −0.08%). BAAB failed on three
control deadlines in phase 2, slots 3, 7 and 8. PUT p95 by phase
was 18.371 / 89.664 / 96.794 / 18.774 ms. The apparent PUT reductions
(−79.51% / −80.60%, GET −6.44% / −16.35%) reflect slow controls.
All 36 PUTs over 30 ms fell in phase 1 slots 97–119 or phase 2 slots
0–13. Host full I/O stall time was 1.353 / 4.641 / 3.961 / 1.306%
by phase. The phase totals cannot attribute stalls to those PUTs.
Neither run showed transaction retries or FDB capacity warnings.
The selector saves CPU work; the foreground target remains open.

**Sensitivity to individual requests (2026-12-17).** Replay checked
the saved hashes and p95 and deadline decisions for 131 runs. For the
107 scored runs, an independent search for the largest duration cap
that reverses each comparison confirmed all 428 PUT/GET calculations.
For a pass, shorten control requests only; for a miss, shorten test
requests only. The table gives comparisons reversible by shortening
one request, divided by all comparisons with that outcome. A p95 pass
here does not imply meeting the deadline gate.

| Host and filesystem | PUT pass | PUT miss | GET pass | GET miss |
| --- | ---: | ---: | ---: | ---: |
| First, root | 2/50 | 2/22 | 1/50 | 6/22 |
| First, data | 0/8 | 2/8 | 0/12 | 0/4 |
| Third, root | 8/64 | 4/30 | 5/46 | 10/48 |
| Third, data | 1/21 | 3/11 | 2/21 | 0/11 |

The group-selection BAAB PUT ratios were not sensitive to just one
slow control. Reversing them required at least 25 and 24 control
reductions, totaling 774.737 and 477.699 ms respectively. For the
earlier concurrent-compatibility BAAB second GET miss, the cheapest
35 reductions totaled 6.919 ms. Excess time between sending the request
and receiving headers covered 6.823 ms of that amount, capping each
slot at its required reduction. Investigate the path to response
headers; the client observations do not isolate gateway or FDB time.

**Shared build, fixed foreground (2026-12-16).** The foreground
objects (`churn-{phase}-{slot}`, 9–11 B) use three replicas under the
64 KiB small-object threshold. The 128 KiB staging inputs use RS 2+1
on the durable tier and one raw cache copy. Two unprofiled runs used
the same disk, order, group of three and disabled external probe as
the receive-buffer runs. All 960 signed pairs met the 125 ms budget,
both reports replayed exactly, and neither run recorded a gateway
metadata retry or FDB capacity warning.

| Order | PUT p95 changes | GET p95 changes | Result |
| --- | --- | --- | --- |
| BAAB | +372.10% / +16.55% | +11.81% / +2.34% | Miss |
| ABBA | +0.63% / −17.05% | +3.40% / −0.20% | Pass |

Mean gateway `encode` fell from 2.934 to 1.325 µs between builds.
Median interval PUT p95 moved from 20.005 to 19.706 ms and GET from
1.982 to 1.973 ms. Neither median replaces the failed comparisons.
In BAAB phase zero PUT p95 reached 81.997 ms against 17.369 ms.
The mean gateway PUT difference was +9.569 ms, including opening
commit +2.298, shard writes +2.188, append +2.689 and publication
+2.392 ms. Phase three instead had +1.018 ms in opening commits
and no difference in shard writes at microsecond precision.

The first 19 slots in phase zero contained all 16 PUTs over 40 ms.
Only one intersected a verification command. The clock offset spread
was 662 ns. Two complete slow PUTs fell inside the whole-run disk
peak (3.162 s of writes in a window crossing the phase start), 13
inside the largest fully contained phase-zero sample (1.630 s), and
one crossed their boundary. This is temporal overlap, not attribution.
`fdb_alignment.peak_interior_ns` and each `disk_peaks[].interior_ns`
give conservative window interiors relative to **the first phase's**
first scheduled pair. They use the latest possible start and earliest
possible end with 1 ms removed on each side. An absent timestamp or
empty interior yields null.

`--verify-tails` also reports `outside_minimum` for each operation
with staging commands. Even if every intersecting request met its
limit, at most six outside requests may exceed it. Holding the original
comparison fixed, the smallest excesses beyond those six give a lower
bound on the total reduction needed outside command windows. BAAB's
two PUT comparisons required at least 15 and 19 such requests
(481.319 and 20.988 ms in total respectively). This bound cannot
predict the effect of rescheduling commands or delayed resource use.
Replay preserved verdicts and deadline counts on all 90 saved runs.

`minimum_extension_ns` measures how far each command's end would need
to move, giving every intersecting request full credit, to leave at
most six exceedances outside. It is zero if the original windows
already suffice and null if too many requests finished before the first
command. The intervals are half-open: a command ending at request
start needs one more nanosecond. This is a sensitivity check on the
recorded timestamps, not an estimate of how long interference lasts.
Across 36 saved runs on two hosts, replay checked all 96 active
operation comparisons at the reported bound and, for positive bounds,
one nanosecond below it.

**Foreground GET frame assembly (2026-12-16).** A durable miss used
to concatenate verified frames before checking size, miss threshold,
available groups and duplicate work. The GET now passes borrowed
frames to admission. Accepted jobs hold shared frame handles until the
first worker attempt consumes them and caches the contiguous buffer
for retries. Queue drops never concatenate. A degraded hit similarly
checks the repair permit before sharing frames with its repair task.
This trades longer frame lifetimes in the bounded queue for avoiding
an eager copy. The chunk CRC check still precedes delivery.
After injected node failures exhausted transport retries, both the
full chunk and the padded tail were cache hits on a second GET with
identical bytes and no durable traffic.

Local arm64 release, in-process test cluster, RS 2+1, 64 KiB cache
size cutoff, one chunk per GET. Four old/new pairs alternated order,
with five warmups and 60 measured requests per size per process. All
reads returned the expected bytes, counted a size rejection and queued
no population. Pooled times in milliseconds (240 samples per cell):

| Size | Gateway chunk p50 | GET p50 | GET p95 |
| --- | --- | --- | --- |
| 128 KiB | 0.216 → 0.205 | 0.258 → 0.238 | 0.398 → 0.382 |
| 4 MiB | 2.984 → 2.762 | 3.166 → 2.934 | 4.186 → 4.121 |

The 4 MiB GET median fell in all four pairs; the 128 KiB median fell
in three. This isolates a rejected multi-frame population. The fixed
foreground workload reads tiny replicated objects, so it can avoid a
frame-vector clone but had no multi-frame copy to remove. Only the
signed fixed-order comparison tests the staging interference gate.

**Fixed comparison on a separate filesystem.** To preserve disk
headroom and the original runs, both builds ran on the same host's
root filesystem in the order below. Keep these results separate from
the earlier data disk. All 1,920 pairs met their deadlines. Both builds
recorded 5,224 gateway transaction attempts apiece, with zero conflicts,
unknown retries or exhausted retries. No capacity warnings occurred.
Input hashes and all four comparison reports matched on replay.

| Build | Order | PUT p95 changes | GET p95 changes |
| --- | --- | --- | --- |
| Shared | BAAB | +0.48% / +35.50% | −5.08% / +6.98% |
| Deferred assembly | BAAB | +34.48% / −3.99% | −4.62% / +3.77% |
| Deferred assembly | ABBA | −3.52% / −0.47% | +5.87% / −1.14% |
| Shared | ABBA | −6.38% / +6.64% | −2.24% / −5.88% |

Neither build passed either order. Median interval GET p95 changed
from 1.950 to 1.935 ms, mean header wait from 1.245 to 1.255 ms and
median PUT p95 from 17.104 to 17.954 ms. In the deferred build's
first BAAB phase, PUT p95 was 23.467 vs 17.450 ms. Opening commit
wait accounted for 1.608 ms of the 2.080 ms **mean** gateway PUT
difference. Only 4 of 28 over-limit PUTs intersected commands. Even
discounting all four, at least 18 outside requests would have needed
to improve (40.105 ms total). In ABBA, seven GETs exceeded the first
limit, one more than allowed, four intersecting commands. These runs
do not establish a foreground benefit from deferred assembly.

**Metadata-only timing control (2026-12-16).** Two independent
`staging_commit_cadence_fdb` runs on that root filesystem completed
all 960 updates (2,880 transactions) before the next scheduled slot,
with no extra attempts. Maximum start delays were 108 and 99 µs.
The first harness used duration subtraction in its timing assertion,
the second used checked subtraction. Both traces replayed exactly.

| Run / phase | Period (ms) | Opening commit mean / p95 (ms) | Opening commit correlation at 500 ms | Three-step p95 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 1 / 0 | 125 | 4.678 / 5.816 | 0.086 | 12.786 |
| 1 / 1 | 100 | 2.453 / 2.914 | −0.006 | 10.359 |
| 1 / 2 | 100 | 1.873 / 2.010 | 0.207 | 9.214 |
| 1 / 3 | 125 | 3.697 / 5.281 | 0.261 | 10.528 |
| 2 / 0 | 125 | 3.795 / 5.810 | 0.465 | 12.650 |
| 2 / 1 | 100 | 2.447 / 2.843 | 0.300 | 9.638 |
| 2 / 2 | 100 | 2.285 / 2.810 | 0.887 | 9.784 |
| 2 / 3 | 125 | 3.225 / 5.188 | 0.766 | 10.547 |

The last 125 ms phase of run 2 alternated between fast and slow
opening commits without any staging or gateway process. Mean waits
by slot modulo four were 1.789, 4.764, 1.790 and 4.559 ms; lag 1
was −0.74 and lag 2 was +0.69. A large correlation at 500 ms alone
does not identify a 500 ms writer: the preceding 100 ms phase had
correlations of 0.79–0.90 at **every** lag from 1 to 12. The 125 ms
phases had higher opening p95 than the 100 ms phases in both runs.
This control changes request rate and uses synthetic metadata, plain
FDB and no shard writes. Keep the signed 125 ms acceptance test and
investigate timing separately from staging work.

Each control also yielded eleven consecutive five-second
`ProxyMetrics` observations from one FDB proxy. In every adjacent
window the counter changes for `TxnCommitIn`, `TxnCommitOutSuccess`,
`CommitBatchIn` and `CommitBatchOut` matched (totals 1,350 in run 1,
1,332 in run 2). `TxnCommitErrors` stayed at zero and `TxnConflicts`
stayed at two from the first observation onward. These process-wide
windows cover only part of each run and include system work. There
was no observed increase in conflicts or difference in aggregate
transaction and batch counts to explain the timing variation. The
counters do not measure time waiting for a batch.

**PUT input frames (2026-12-16).** The streaming writer now holds the
last nonempty frame until it either completes the chunk or needs another
frame. A whole chunk supplied by one frame uses a `Bytes` slice. For
fragmented bodies, only the bytes needed by this chunk are joined;
the remainder starts the next one. This can keep a large input frame
alive while placements use its slices. Length remains an allocation
hint, not a substitute for EOF or actual-byte admission. The existing
lease renewal, hashing, ordered placement and failure settlement still
apply. Round trips covered known, unknown and mixed frames, empty
frames between data, and one frame spanning multiple chunk boundaries.
An error after two full chunks and a buffered tail left the previous
object readable. The authentication test initially saw two connection
resets with separate writes of anonymous headers and a tiny body. Sending
both together removed that race in five consecutive runs, retaining
the status, error-body and unchanged-object checks.

An arm64 optimized assembly-only comparison alternated order across
20 pairs. For a single 4 MiB frame the median went from 65.434 µs to
0.028 µs; the returned byte range shared the input allocation. For
4 MiB split into 16 KiB frames it was 77.865 vs 78.010 µs (only
7/20 faster). This excludes streaming, hashing, encoding and storage.
The gateway `body_read` timer now includes a possible allocation when
a second frame arrives, but ends before the final frame is joined.
Use whole PUT times for comparisons across builds.

Four unprofiled runs on the same root filesystem, in execution order:

| Build | Order | PUT p95 changes | GET p95 changes | Late pairs |
| --- | --- | --- | --- | ---: |
| Deferred GET | BAAB | −9.29% / −11.44% | −5.01% / +5.78% | 0 |
| Shared PUT input | BAAB | −44.79% / −83.79% | +4.63% / +0.94% | 5 |
| Shared PUT input | ABBA | +5.88% / +14.33% | +6.12% / +1.33% | 0 |
| Deferred GET | ABBA | −17.56% / +6.46% | −1.65% / −2.75% | 0 |

None passed. All 1,920 pairs remained in the comparisons. The new
BAAB had control PUT p95s of 34.448 and 104.499 ms. The second control
accounted for all five missed deadlines, including two starts delayed
by 59.01 and 138.57 ms. Its full I/O stall fraction reached 9.39%.
Two of the five PUTs fell inside the run-wide FDB disk write peak
window, two inside the largest fully contained phase window and one
crossed the boundary. This does not identify the source of the stalls.
Both builds had zero gateway metadata retries (5,221 and 5,223 attempts)
and zero FDB capacity warnings. Median interval GET p95 moved from
1.929 to 1.963 ms and PUT from 17.025 to 18.545 ms. No signed foreground
improvement was established.

`order_gate` in the log and `--verify-tails` combines the existing
deadline and p95 requirements for **one** order. It is null for
diagnostics. The original `verify-comparison.json` format is unchanged.
Replaying 99 saved runs reproduced every p95 verdict and deadline
count. The new BAAB was the only scored run with passing ratios and
missed deadlines. The original two-order criterion still applies.

The same input build passed a separate SIGKILL plus controller outage
run. The killed CLI left no report and 11 B of recorded usage. With
expired admission the retry returned `stale_record`, and verification
confirmed 11 B before `missing_copy`. After recovery, fill added only
4,194,315 B. A fresh verification checked all 4,194,326 B across three
chunks without additional writes.

**Stopping before source I/O (2026-12-17).** A cancellation during
the first admitted-fill capacity probe used to start two durable shard
reads before observing the stop. Checking again after the probe reduced
this to zero in the local RS 2+1 fixture. The cursor and cache usage
stayed at zero; resuming the same batch inserted and verified one byte.
Multi-frame reads also check for cancellation before concatenation.
Writes already started still run through publication or cleanup.

**Rejected GET ownership change (2026-12-17).** Moving manifest rows
and response fields instead of cloning them failed to improve small GETs.
On local arm64 release with cache admission rejected by size, four
alternating build pairs each used five warm-ups and 60 timed reads per
size. Pooled wall p95 rose from 118.875 to 132.750 µs for 10 B and from
217.458 to 250.959 µs for 128 KiB. At 4 MiB it was 3.425 vs 3.424 ms.
The change was reverted. These are local backend timings, not the fixed
foreground HTTP comparison.

**Publishing over retained history (2026-12-17).** On suspended
buckets, PUT still reads and validates the full version range before
clearing displaced records. It keeps only decoded null versions for
retirement. Re-enabling versioning also avoids retaining every decoded
record when checking for an existing null. Ordinary PUT moves the
pending header's key into the committed header; versioned publication
reuses the pointer's strings after encoding it.

Local arm64 release MemKv measurements timed `commit_pending_put`
only, with one 1-byte chunk, a 32-byte ETag, ten warm-ups and 100
measurements per case. The table shows median p95 across 20 alternating
build pairs. The suspended cases overwrite the same key; history counts
exclude the current null pointer.

| Versioning and history | Before (ns) | After (ns) | Faster pairs |
| --- | ---: | ---: | ---: |
| Enabled, fresh keys | 4583.5 | 4583 | 9/20 |
| Suspended, 0 | 4709 | 4854.5 | 8/20 |
| Suspended, 2 | 4875 | 4812.5 | 13/20 |
| Suspended, 64 | 10729.5 | 10104.5 | 17/20 |
| Suspended, 256 | 27646 | 26229 | 13/20 |

Fresh keys showed no consistent benefit and the zero-history suspended
case regressed. These are not HTTP or FDB results. A corrupt older row
after a non-current null aborted publication, leaving the null committed
and the new generation pending. After repair, retry retired only the
null and the pinned historical GET still returned the original generation.

**Staging history key validation (2026-12-17).** A valid record value
under a malformed key could become a retained binding. Planning and
staging now check the exact tuple prefix and canonical descending
ordinal of each requested match before classifying a marker or fetching
the generation header. The check uses the fixed range end across pages
and requires no extra metadata reads. With 64 newer versions, replacing
the requested row with a copy under a key with an extra tuple element
failed lookup on page two. Removing the copy returned missing; restoring
the original row resolved the original generation. A malformed marker
likewise failed both commands until the original key was restored.

**Historical GET after overwrite (2026-12-17).** For an exact key's
history, compare the encoded prefix directly and decode just the
descending ordinal. GET, HEAD and version existence checks keep only
the newest matching decoded record. They still validate the entire
history, including keys and values after the match. The raw range is
still fetched in full at one read version. Callers needing all records
retain the original order. An explicit current GET now moves the
pointer instead of cloning its strings.

Local arm64 release MemKv manifest lookups used one-byte, one-chunk
versions. Each of 20 alternating build pairs took ten warm-ups and 100
measurements per case. Values are medians of the per-run p95s.

| History | Requested version | Before (µs) | After (µs) | Faster pairs |
| ---: | --- | ---: | ---: | ---: |
| 2 | Oldest | 2.792 | 2.708 | 10/20 |
| 64 | Oldest | 11.479 | 6.896 | 20/20 |
| 64 | Previous | 11.125 | 6.834 | 20/20 |
| 256 | Oldest | 36.125 | 19.167 | 20/20 |
| 256 | Previous | 38.188 | 18.480 | 20/20 |

These timings exclude HTTP, shard reads and FDB. A damaged older
record after the requested match still failed GET, HEAD and existence
checks. An extra tuple element after the ordinal also failed GET.
The capacity stop remains in effect for Linux private databases.

**One-shot GET after PUT.** A successful ordinary PUT of at most
4 MiB can seed one current GET on the same gateway. The existing
single bucket hint also holds randomized key and version hashes and
a generation ID. It retains no object key, pointer, payload, authorization
decision or placement. The first matching current lookup consumes the
generation hint before I/O. Contention skips the optimization. An
explicit GET can consume it if the version hash also matches. Before
decoding speculative rows, the current pointer must match the exact
requested version ID as well as the predicted generation. Otherwise
the regular history lookup decides the result.

On 2026-12-17 `pinned_get_lookup_fdb` alternated bucket-only and
generation hints for an explicit current version with one 4 KiB chunk.
After ten warm-up pairs, 99/100 improved. Median lookup time fell from
621.438 to 516.876 µs and p95 from 721.128 to 617.651 µs. This measures
manifest lookup, not HTTP or shard reads. A simulated hash collision
with a corrupt current header still returned the correct older version.

The unchanged unversioned foreground workload passed all GET comparisons
(BAAB +0.77% / −0.42%, ABBA +0.78% / −1.04%). PUT failed three (BAAB
+30.62% / +1.63%, ABBA +387.54% / +28.33%). BAAB met all deadlines.
ABBA missed 14 in active phase 1, with PUT p95 89.138 ms. Its three
traces contained 31 `DiskNearCapacity` warnings, minimum available ratio
0.296187. The run failed the capacity check as well. This does not
identify the cause of the delays. Further private runs on this volume
stopped; neither order qualifies.

The read requests the bucket, current pointer, generation header,
map version and both bounded ranges together at one read version.
The key hash only predicts which reads might be useful. The actual
bucket ID must match before decoding the pointer; the pointer must
name that generation, be a data version and satisfy the size limit
before interpreting the header or rows. A mismatch discards the
speculative rows, even if corrupt, and resolves the authoritative
target in the same transaction. Multipart roots discard the scans.
Matching ordinary generations now continue each full range separately.
A stale guess can cost two extra point reads and two bounded scans.
No lock spans a metadata call.

Local regression cases covered 2, 64 and 65 chunks, other keys,
explicit history, stale malformed headers and placements, same-name
bucket recreation, current placement corruption and deletion markers.
An injected conflict after a speculative hit followed by an overwrite
and map change returned all three new chunks and routing version 72.
Another conflict rebound the bucket while keeping the original history;
both explicit and latest reads returned missing under the new ID.

On the same root filesystem, the unprofiled signed test read each
key immediately after writing it on the same gateway. This favors the
one-shot hint. In execution order:

| Build | Order | PUT p95 changes | GET p95 changes |
| --- | --- | --- | --- |
| Shared PUT input | BAAB | −2.23% / −12.59% | −3.76% / +14.82% |
| One-shot GET | BAAB | +8.72% / −0.53% | +2.96% / +9.80% |
| One-shot GET | ABBA | −3.66% / +15.98% | +0.47% / −4.84% |
| Shared PUT input | ABBA | −0.34% / +6.82% | −1.15% / +1.11% |

All 1,920 pairs met their deadlines. The log and replay agreed on
all four failed order gates. There were no capacity warnings or
gateway transaction retries (5,222 baseline and 5,223 new attempts).
Mean response-header wait fell from 1.295 to 1.094 ms, with lower
means in all eight corresponding intervals and shorter waits in
907 of 960 matching schedule positions across separate runs. Median
interval GET p95 fell from 1.965 to 1.735 ms; PUT moved from 17.873
to 17.604 ms. These cross-build improvements do not establish the
within-build staging limit. In the new ABBA second comparison, only
two of twelve over-threshold PUTs overlapped a verification command.
Even eliminating both excesses would leave four more PUTs to improve.

A separate controller outage and repair run on the new build read the
pinned version from two cached chunks, fell back to 4,194,315 durable
bytes during cache loss and returned to two hits after recovery. The
current version still supplied a five-byte range from its own 11 bytes
while the cache was offline.

**First placement after fill.** Corrupting the head placement while
the last shard write was blocked reproduced a null `check_reason` on
the first fresh placement read. The post-fill and post-map-refresh
lookups now share the transition check: on decode failure, recheck
the cluster and retained root before returning `retained_metadata`.
Successful reads need no extra transaction. In memory and on private
FDB the current 256 KiB fixture reported 262,156 inserted bytes but only one
verified inserted byte, from the earlier entry. The failed input was
index 2. Restoring the original placement bytes in the fixture let
the next fill verify all 262,156 bytes without another insertion.

**Map refresh during read-back.** A corrupt node record in a newer
map used to leave `check_reason` unset. The refresh now rechecks the
cluster and root binding on decode failure, without another transaction
on success. In memory and on private FDB, advancing the map during
the first shard read of the second version left the prior map installed.
Both `verify` and warm `fill` returned `retained_metadata` at input 2,
crediting only the earlier byte. Restoring the node record and advancing
the map again let both retries verify 262,156 bytes with zero inserts.
Deleting the bound version during the fault returned `version_gone`.

**Matching cached chunks for GET and copy.** The two metadata ranges
are ordered by chunk index. Instead of searching the entire placement
list from the beginning for every chunk, advance a cursor and reset it
for each multipart generation. A range can start after cached chunks
and skip gaps. An optimized arm64 lookup-only comparison used synthetic
64-byte values, alternating order over 20 pairs. Median time for 4,225
chunks fell from 4.519 ms to 12.208 µs with every chunk cached and from
452.750 to 6.375 µs with every seventh cached. One chunk took about
3 ns in either case. This excludes metadata I/O, real placement string
cloning and data transfer; it does not predict the signed p95 gate.
A repeated two-byte range across a part boundary hit sparse placements
at part-local indices 1 and 0 without a durable read.

**Abandoned GETs.** The producer used to detect cancellation at its
next send. When the first shard read stalled, dropping an unpolled
body left the task waiting past a two-second test deadline. It now
monitors receiver closure throughout the pipeline. Dropping the queue
aborts both the awaited head and the other in-flight chunk tasks.
Only byte bounds accompany each handle; the worker owns the chunk
record. In local RS 2+1 tests we held both data reads of each of one
and four chunks before dropping the body. All holds were released
without granting permits, durable and streamed byte counters did not
advance, and the subsequent full reads returned the original bytes.
Already completed reads can still count toward traffic.

Four signed runs with the order reversed from the previous comparison
finished all 1,920 pairs on time. The reader build includes the first
placement check, ordered matching and cancellation changes. The short
foreground requests exercise neither large scans nor abandonment.

| Build | Order | PUT p95 changes | GET p95 changes |
| --- | --- | --- | --- |
| One-shot GET | ABBA | +0.35% / +7.98% | −0.44% / −4.93% |
| Reader | ABBA | +34.97% / +1.78% | +6.49% / +3.51% |
| Reader | BAAB | +7.98% / −11.92% | +7.79% / +5.04% |
| One-shot GET | BAAB | −4.43% / −9.66% | +7.23% / +0.86% |

No order passed. Median interval GET p95 moved from 1.778 to 1.794 ms
and PUT from 17.956 to 16.877 ms. Gateway attempts were 5,224 and
5,219 with no retries or FDB capacity warnings. In the reader ABBA
first comparison, the mean gateway PUT increase was 1.355 ms, including
1.124 ms in the opening commit. Of 21 over-limit PUTs only one overlapped
a CLI command; at least 14 outside would need to improve. Five of eight
over-limit GETs overlapped. This does not establish causation.

**Single remaining chunk.** When there is no earlier read in flight
and no following chunk or part, the producer reads the chunk directly.
This avoids a second task, backend clone and join. A failed read or
unwinding worker still produces a stream error. Both paths share frame
clipping, channel backpressure and cancellation. A range confined to
an unreadable chunk failed with no extra streamed bytes.

The arm64 release comparison changed only whether the last read took
this path. With RS 2+1, a one-byte cache admission limit, four alternating
runs and 240 measured direct backend GETs per size per variant, wall
p50/p95 in µs were:

| Size | Worker | Direct |
| --- | ---: | ---: |
| 10 B | 156 / 247 | 148 / 192 |
| 128 KiB | 262 / 435 | 248 / 444 |
| 4 MiB | 3,004 / 4,129 | 3,101 / 3,863 |

On Linux, signed GET body p95 across 960 requests per build moved
from 0.322 to 0.318 ms. Median interval GET p95 was 1.758 vs 1.749 ms,
PUT 18.602 vs 17.875 ms. All pairs met their deadlines, with zero
metadata retries or capacity warnings. Only the worker ABBA passed.

| Build | Order | PUT p95 changes | GET p95 changes |
| --- | --- | --- | --- |
| Worker | BAAB | +3.25% / −5.24% | −1.45% / +11.28% |
| Direct | BAAB | +12.17% / +0.77% | −1.50% / +19.50% |
| Direct | ABBA | −0.32% / +8.75% | −9.71% / +13.02% |
| Worker | ABBA | −11.75% / −16.55% | −1.42% / +4.13% |

The direct build also passed the controller outage and repair run,
including two pinned-version fallbacks, a five-byte current-version
range and two hits after recovery.

**Preflight budget and concurrency.** We tried replacing the groups of
eight ordinary traversals with a rolling window, still limited to eight.
On the same private database, 24 alternating pairs of 24-entry verifies
used the same four warm manifests. Every command verified 3 MiB with
zero insertions. Median preflight increased from 6.945 to 7.481 ms,
with only 9/24 pairs faster. Median CLI time went from 84.017 to
88.454 ms. The rolling window was withdrawn without a foreground run.

The batch still checks the sum of ordinary declarations against the
chunk budget before starting any traversal. After binding nine ordinary
versions totaling ten chunks, a limit of nine rejected the batch with
zero additional transactions. Multipart declarations do not supply
the total. Inserting a two-part version in the middle failed at 11 and
filled all 12 chunks at 12. Successful admission still validates the
records and binding of every version.

The CLI distinguishes logical `--max-bytes`, traversal `--max-chunks`
and the per-copy `--cache-max-chunk-bytes` limit. The mixed test also
moves the two-part input to the end to exercise a budget exhausted
inside the part walk. A lock reported by the traversal is a separate
preflight failure, not a suggestion to raise those limits.

**Cancelled reads and population priority.** Dropping the shard future
released its RPC but skipped the decrement of the per-node read count.
The population queue could then defer every job for a nonexistent read
(50 ms of requested sleeps, or 200 ms on an affected node). One guard
now counts a logical read across all attempts and releases it on drop.
The blocked RS 2+1 test timed out before this change. With the guard,
dropping an unpolled one- or four-chunk body returned the count from
two or eight to zero without releasing the barrier. The subsequent GET
returned the original bytes. The queue still yielded to a live held read.

**Budget diagnostic build, raw cache.** In the signed smoke, the pinned
4,194,315-byte version was rejected at 4,194,314 bytes or one chunk.
Both refusals identified the limit on stderr with empty stdout. The
outage and repair scenario recovered both chunks. After extracting
the execution reason mapping, all 960 foreground pairs met their
deadlines. The gateway recorded 5,225 transaction attempts, no conflicts,
unknown retries or exhausted transactions. ABBA passed and BAAB failed:

| Order | PUT p95 changes | GET p95 changes |
| --- | --- | --- |
| ABBA | −3.78% / −6.64% | −5.45% / −4.57% |
| BAAB | −19.82% / −6.87% | +0.29% / +9.95% |

In the last comparison GET wall p95 rose from 1,702,253 to 1,871,664 ns.
The two ranked samples had header waits of 1,186,623 and 1,275,531 ns
and body times of 289,730 and 359,813 ns. Only three of 14 over-limit
GETs overlapped CLI commands. Even if those three all met the limit,
five more outside the commands would need to improve by a combined
154,787 ns or more at the same control p95. This does not identify a
cause. The queue accounting change came after this build.

**Queue accounting build, raw cache.** The producer now reserves a
channel slot and increments the waiting gauge before publishing the
job. Previously a worker could take the job and subtract from zero
before the producer incremented the gauge. A full or closed queue still
rejects immediately and releases the deduplication marker. The full-queue
test waits for completions as well as zero gauges: a worker yielding to
reads or acquiring permits is between those gauges.

Running the two orders in reverse on the same host and filesystem
gave the following changes:

| Order | PUT p95 changes | GET p95 changes |
| --- | --- | --- |
| BAAB | +6.93% / −5.53% | +0.79% / −4.21% |
| ABBA | +1.37% / +1.40% | −2.47% / −1.12% |

All 960 pairs met their deadlines. The gateway recorded 5,222 attempts,
zero conflicts, unknown retries or exhausted transactions. Neither run
had a database capacity warning. ABBA passed. In BAAB the first PUT
comparison rose from 16,580,057 to 17,728,869 ns. Two of 11 over-limit
PUTs overlapped commands. At least three outside the commands would
still need to improve by a combined 189,856 ns. Mean gateway PUT time
rose by 869 µs, including 313 µs in opening commit wait, 215 µs in
append and 345 µs in publication. These are interval means, not a
breakdown of the ranked request. The changing operation and interval
that miss the limit do not establish a queue effect. Keep speculation
off by default.

With the same queue build, stopping the controller and interrupting
the CLI after the first placement left 11 bytes in use. SIGKILL left
empty stdout; SIGTERM reported `cancelled` with 11 bytes verified.
In both runs a stale retry refused admission, and `verify` confirmed
11 bytes before `missing_copy`. After controller recovery, `fill`
added 4,194,315 bytes and checked 4,194,326. The following verification
checked all three chunks with zero insertions.

**Recovery behind a delete marker.** With `STAGE_MARKER=1` and
`STAGE_OUTAGE=1`, both `STAGE_CANCEL=kill` and `STAGE_EXPIRY=1` left
11 bytes on the cache. The stale retry refused admission and a fresh
verification confirmed the 11 bytes before the first missing copy.
After the controller recovered, a signed DELETE hid both data versions.
A manifest listing the cold version followed by the marker failed at
index 1 with empty stdout. Usage was still 11 bytes and the cache node
still had one live shard. Retrying the original manifest inserted only
4,194,315 bytes and verified 4,194,326. A second pass inserted nothing.
Signed versioned GETs matched both payloads and an unversioned GET
still returned 404. These recovery runs do not score foreground latency.

The 2026-12-17 Linux release build repeated the controller outage and
delete-marker sequence with both SIGKILL and SIGTERM. SIGKILL left
empty stdout; SIGTERM reported `cancelled`. Both retries verified the
same original versions and filled only the missing 4,194,315 bytes.
Neither run logged a FoundationDB disk capacity warning.

An independent replay of the 115 saved comparisons used the raw scheduled
pairs, including the time before sending each request. For each interval
it selected rank 114 of 120 wall times and compared integer nanoseconds.
All saved p95 verdicts and deadline counts matched. Twenty comparisons
were diagnostic (AAAA or profiled); these have no gate. This checks
the calculations across builds and hosts, not a combined performance
result.

**Short PUT placement experiment (withdrawn, 2026-12-16).** With the
queue build and no staging commands, an additional 125 ms AAAA run
gave PUT p95 of 16.483, 17.594, 16.548 and 14.884 ms. Comparing the
middle phases to their adjacent outer phases gave +6.74% and +11.18%;
reversing the denominators gave −6.31% and −10.06%. All 480 pairs met
their deadlines. This is an idle diagnostic only.

For a first chunk followed by observed EOF, a candidate awaited placement
directly under the existing lease renewal loop. In alternating arm64
release runs (480 PUTs per size per build), wall p95 went from 11.920
to 10.899 ms at 11 bytes and from 12.560 to 13.016 ms at 128 KiB.
The Linux raw-cache comparison, in execution order, gave:

| Build and order | PUT p95 changes | GET p95 changes | Late pairs |
| --- | --- | --- | ---: |
| Queue BAAB | −4.75% / +0.63% | +5.67% / +5.46% | 0 |
| Direct PUT BAAB | +6.81% / −17.67% | −10.16% / +2.10% | 0 |
| Direct PUT ABBA | −9.70% / −2.70% | −2.52% / −0.27% | 0 |
| Queue ABBA | −72.80% / +2.31% | −0.20% / +2.65% | 3 |

Only direct PUT ABBA passed. Queue ABBA had three late pairs in the
first control interval (one due to start delay alone), where PUT p95
reached 66.097 ms. Neither build had a database capacity warning or
gateway transaction retry. Median interval PUT p95 went from 17.855
to 18.168 ms. The experiment did not establish a benefit. We kept the
worker path and tests for renewal during a 1.3 s shard delay with a
1 s lease and preservation of the previous version on placement panic.

**Append commit timing (2026-12-16).** The gateway now records
`arca_gateway_append_commit_seconds` once per successful append call.
It sums time awaiting transaction commits across retries and size-based
splits. A test forced two flushes and delayed the lost reply after the
first applied; the successful call retained that wait. `append_other`
is the residual, not another phase. Older traces omit both nested values.

With the same fixed 125 ms schedule, raw cache and three batches per
command, all 960 pairs met deadlines. Neither order passed:

| Order | PUT p95 changes | GET p95 changes | Commit share of append time |
| --- | --- | --- | --- |
| BAAB | +15.17% / −2.44% | −0.25% / −4.86% | 78.72% |
| ABBA | +4.53% / +5.48% | −1.41% / −1.53% | 78.53% |

Each run recorded 2,612 gateway transaction attempts with zero conflicts,
unknown retries, exhausted transactions or database capacity warnings.
In the two failing comparisons, mean gateway PUT rose by 1,330 and
1,169 µs. Opening commit wait rose by 813 and 725 µs, append commit
wait by 170 and 172 µs, respectively. These are interval means.

In a separate profiled BAAB run (480 pairs, none late, no gate), the
11 and 9 over-limit PUTs included one CLI overlap each. Compared to their
own control slots, gateway totals rose by 77.229 and 54.653 ms summed
over these requests. Opening commits accounted for 56.950 and 33.340 ms,
append commits for 9.410 and 15.588 ms. The selected slow slots do not
establish a cause. The timers include client-side waiting and do not
measure database disk flushes directly.

**Matched-slot sensitivity and backlog (2026-12-16).** In the profiled
BAAB above, replacing just the opening commit wait in all 120 PUTs
with the corresponding control wait moved the two p95s from 522 and
438 µs over the limit to 458 and 631 µs below it. A separate profiled
ABBA had no late pairs. Its second comparison was 163 µs over; replacing
both waits moved six requests under the limit but seven over it, leaving
p95 **200 µs above** the limit. These substitutions rerank all slots,
hold other times fixed and are diagnostic only.

With the same binary and profiling but no verification (AAAA), first
phase PUT p95 reached 92.627 ms. Slots 35 and 53 took 131.529 and
154.412 ms for PUT alone. Slot 54 inherited 31.361 ms from the prior
pair and another 6.556 ms through the prior metrics observation. Its
89.290 ms pair missed by 2.283 ms. All three misses remain recorded.
The phase had 650 gateway transaction attempts and no retries. Backlog
also occurred without profiling in the earlier queue ABBA control:
slot 90 inherited 140.629 ms before its own 31.789 ms pair. The
observation overhead cannot explain that run.

**Concurrent root deletion and sealing.** While the final part's
cache write was blocked, the fixture sealed the destination and deleted
the multipart root. The committed part header survived. Publication
previously reported `target_changed`. With no winning placement, the
transaction now checks the already-read root binding before the group.
A winner still takes precedence so a losing writer cannot trigger
cleanup of its shards. Both memory and private FDB returned
`version_gone` at input index 2, credited only the prior 1 B as checked,
retained the 1,024 B inserted for the first part and recorded no tail
placement. Replaying the manifest rejected the missing version. The
three-replica storage outage and recovery fixture also passed on private FDB.

**Later target changes during verification.** A local two-chunk
fixture replaced the tail placement while the first shard read was
blocked. The replacement selected a different tier or an absent group.
With a live version the errors remained `other_tier` and
`target_changed`. With concurrent deletion the former reported
`other_tier` before the fix. Both now report `version_gone` at index 2,
with only the earlier 1 B checked and no new writes. These target
errors recheck the cluster and root only if the observation did not
already share a read version with the binding. Successful verification
performs no additional reads.

The transition to the next chunk and the final read-back check also
handle undecodable placement metadata. With either the first or last
shard read held, corrupting only the tail placement previously
returned `check_failed` without a reason. On a
decode failure the verifier now checks cluster state and root binding
before reporting `retained_metadata` for a live version or `version_gone`
after deletion. In both cases only the preceding 1 B input was credited
and no new copy was written. Restoring the original metadata in the
isolated live fixture allowed a warm fill in ten transactions.

**FDB trace coverage and disk space.** `--verify-tails` reports
`fdb_capacity` (XML file count, `DiskNearCapacity` event count and
minimum reported available fraction among those events). No files
means no evidence. The second-disk profile recorded 31 severity-20
events, minimum fraction 0.24728. Further private FDB runs there
were paused. Both devices' existing evidence was retained.

Before creating a run directory, `staging-smoke.sh` and each selected
case in `staging-fdb.sh` check the filesystem of `${TMPDIR:-/tmp}`.
Run `python3 -I benchmarks/linux/staging-load.py --check-space DIRECTORY`
to check it separately without starting any processes in the cluster.
The check allows 1 GiB for the next run and requires at least 3 GiB
and 30% of total space to remain available to the test user. Reserved
blocks count only in the denominator. The earlier 25% of usable space
check admitted a run with capacity warnings at 29.62% of total. This is
a local test budget, not an FDB setting, reservation or limit on
actual growth. Both filesystems failed this check before expansion.
For a suite retaining multiple run directories, pass the planned count
as a final argument, e.g. `--check-space DIRECTORY 24` for the current
staging fixtures. This budgets 1 GiB per run above a shared floor and
reports how many fit if the check fails. The scripts still check each
run separately. After a stop, use the log to select only unstarted
fixtures on a filesystem with enough headroom. Offline replay still works.

`fdb_latency_peaks` selects the row with the highest reported p95
for each of `CommitLatencyMetrics`, `GRVLatencyMetrics` and
`AsyncFileKAIOSyncLatency`. The count, mean, maximum and elapsed
time belong to that row. `observations` counts complete nonempty
rows. These are database-wide windows, not per-PUT observations.
In each of 76 runs the first two had one roughly 60-second row
each and sync had six roughly 30-second rows. Startup is included
and the last part of a run may be missing.

On root, the largest reported sync p95 ranged from 1.718 to 2.500 ms
in 49 on-time trials and 15.171 to 19.609 ms in five late trials.
This did not generalize to the second disk. Its one late run had
a sync peak of 4.442 ms, within the 4.356–12.439 ms range of the
21 on-time runs. In that late run, the last sync and commit reports
were timestamped about 13.7 and 7.1 seconds before the last phase
file's modification time. That comparison is approximate and cannot
assign database samples to individual requests. Keep phase-level
block counters and the original deadline results alongside the peaks.

**Heartbeat during fill preflight (2026-12-16).** A health probe does
not advance the map, but a concurrent unrelated registration triggered
a comparison of full node records. A new `last_seen_ms` alone then
consumed the only full retry. The MemKv fixture reproduced one retry
instead of zero. `fill` now ignores only that timestamp when comparing
member records, and requires both records to exist. The group record
comparison remains exact. MemKv and `preflight_map_fdb` confirmed zero
retries on the unrelated change plus heartbeat, one each for a changed
member label and a changed group epoch, and zero additional insertions
on the two warm passes. The incompatible schema case still refused
before any placement.

**Partial replica cleanup (2026-12-16).** With two members of a 2+1
durable group stopped, `fill_storage_outages_fdb` reported `source_read`
and no writes. After restarting one source member, the test stopped the
third cache replica and injected transport failures on both cleanup
deletes. The first two members each held one unreferenced shard. Before
the fix `cleanup_unconfirmed_copies` was zero: partial writes counted
failed shard deletes but missed the per-copy counter. The corrected
`cache_write` report counted one unconfirmed copy and zero inserted
bytes. Recorded usage remained zero. The fixture supplies fresh admission
to isolate storage errors; it does not test controller decisions.

After restarting the cache member, a new backend reconstructed the
retained data with one source member still down. It verified 262,156
logical bytes in three chunks. Restoring the last source member and
rerunning inserted zero bytes. Each cache member held three live shards;
the three-replica charge was 786,468 bytes. All five fixtures passed on
dedicated Linux FoundationDB. Local ownership tests also checked one
copy counted for two refused deletes, one for two transport failures
and zero for successful cleanup.

**Replicated read-back.** The three-replica outage test also holds the
first two `GetShard` calls and returns `DATA_LOSS` on the third. The
result is `read_back`, with no credited version and no insert. Both
outstanding reads are cancelled, the in-flight count returns to zero,
and a fresh pass can reuse all copies. This passed on MemKv and private
FoundationDB before extending the test to a 512 KiB chunk.
The extended test passed on both stores with three chunks totaling
524,300 logical bytes and a three-replica charge of 1,572,900 bytes.
After the read failure the next pass inserted zero bytes.

Unpadded replicas now use the node's frames directly. Check each
length, verify the logical CRC on the first copy and compare every
other copy byte for byte across independent frame boundaries. Padded
and erasure-coded stripes still use contiguous shards. Tests vary
every split of a short payload, including empty frames, truncation,
extra bytes and corruption at either end.

An arm64 release microbenchmark compared the local verification work
on three independent buffers split into 256 KiB frames. In 20 alternating
pairs the median for 4 MiB went from 465.4 to 282.6 µs (20 faster),
128 KiB from 8.61 to 8.58 µs (14 faster), and 10 bytes from 63.4 to
49.4 ns (20 faster). At 4 MiB this avoids 12 MiB of concatenation per
chunk. These timings exclude transport and metadata. The foreground
comparison uses a raw cache, so it does not measure this optimization.

**Cache node refusal and lost write acknowledgements (2026-12-16).**
`cache_write_reply_loss_fdb` injects faults on the final 11-byte chunk
of a two-version pass. A simulated `RESOURCE_EXHAUSTED` previously
reported a generic `cache_write`. It now reports `node_capacity` after
one attempt. This is separate from the tier budget (`error: capacity`).
The first two placements remained charged at 262,145 bytes.

Losing all three replies after the node stored the tail reported
`cache_write`, not `commit_unknown`: the CLI never tried to publish
the tail. Usage was unchanged and three live shards were present.
There was no acknowledged tail token to clean up, so the immediate
cleanup counter was zero. Reconciliation removed one orphan, then zero.
All six dedicated Linux FoundationDB fixtures passed.

In an extended run on a fresh database the fixture repeated the lost
replies, then held the conditional delete after reconciliation found
the orphan. A new backend filled and verified the tail before the old
delete reached the node. The stale delete removed nothing. The next
pass verified all 262,156 bytes with zero new inserts. Both the in-memory
and Linux FoundationDB tests passed. These are injected RPC outcomes,
not a physical disk exhaustion test.

To exercise the actual CLI on Linux, build `arca-lake` with `--release
--locked --features fdb` and run `bash benchmarks/linux/staging-smoke.sh`
from the repository root on a disposable host. The
[smoke script](../../benchmarks/linux/staging-smoke.sh) creates its own
three-process FoundationDB with TLS, four storage nodes with mutual TLS,
a controller and a loopback gateway. It uses curl's SigV4 support and
checks the original version after an overwrite. A cache one byte short
must refuse the second chunk, reporting 4 MiB inserted but zero verified.
A fresh CLI process must then insert only 11 bytes. Verify and a second
fill must each insert zero. The script stops its processes on exit and
leaves the private run directory (including development keys) for local
inspection. Do not publish that directory.

The 2026-12-15 Linux release-mode run passed on a single VM. Cold
verification failed at index zero. An unevaluated tier returned `admission`
and a chunk limit one byte below the first chunk failed preflight, both
without filling. The capacity failure and retry produced the counts
above. Final cache usage was 4,194,315 bytes, and the signed S3 GET for
the old version matched the original file byte for byte. The gateway
used for the first run was uncached. A second run with gateway caching
enabled measured two hits and zero durable bytes for the old version.
A seven-byte range across the boundary assembled both cached chunks;
the current version read only its own 11 durable bytes. With the cache
node stopped, verification failed without changing usage. The signed
versioned GET fell back twice, returned the original bytes and caused
both placements to be invalidated. After restart and refill the same
GET again recorded two hits and zero durable bytes.

The follow-up run also rejected a mixed manifest during preflight:
the first version was cold, but the second already had a chunk on
another tier. Usage on the original tier stayed at 4 MiB. After the
recovery check, deleting the staged version by ID made both `verify`
and `fill` fail with `missing version` at index zero. The latest version
remained readable and unchanged.

With `STAGE_REPAIR=1 bash benchmarks/linux/staging-smoke.sh`, a fifth
storage process on port 14965 joins after group creation. On Linux the
controller moved the durable 2+1 group from `[1, 2, 3]` at epoch 1 to
`[5, 2, 3]` at epoch 2 between the capacity refusal and the retry.
The group returned to `Active`; the fresh CLI process inserted only
11 bytes. This tests replacement between passes, whereas the in-process
barrier test exercises a stale map within one pass.

That run also exposed a cleanup issue. The capacity check after shard
write rejected the tail, but the short-lived process's delete fence
was closed. The unrecorded shard was left to reconciliation. The CLI
now checks protected space before reading a missing chunk and reports
unconfirmed cleanup separately. A test with a one-byte budget, one-byte
input and 2+1 cache gets `capacity` even with two durable nodes stopped:
no unreadable chunk is reported.

The Linux rerun with `STAGE_REPAIR=1` and a three-second reconciliation
interval confirmed one live cache shard at the capacity refusal and two
after retry. All eight CLI pass reports had `cleanup_unconfirmed_copies`
equal to zero. After the cache outage, the test waited for recorded
usage to reach zero, restarted the node and observed zero live shards
before refilling. The refill restored two live shards. These are live
record counts, not evidence of segment compaction or free disk space.

**Concurrent staging capacity (2026-12-16).** Two backends staged
different generations under a shared 262,155-byte tier limit. Before
the fix, a delayed one-byte placement on MemKv committed after the
second backend had already used the entire budget. Admitted fills now
read the usage counter with conflict tracking alongside the generation,
placement and group in one `get_many`. An intervening usage change
invalidates the transaction. The read-through path retains its snapshot
check and atomic addition; it can still overshoot. This is not a disk
reservation or a persistent claim.

On MemKv and dedicated Linux FoundationDB the delayed commit conflicted.
The next attempt reported `capacity`; reconciliation removed one orphan
and then zero. The winning version still verified without insertion.
Raising the fixture limit by one byte admitted just that byte, bringing
usage to 262,156. All seven private database fixtures passed. A separate
in-process test paused publication until a competing prefetch consumed
the budget. The transaction retried, returned `capacity` and left no
placement for the loser; its shard write RPC ran exactly once.

**Usage corruption during I/O (2026-12-16).** The pre-read check
diagnosed negative usage correctly, but a malformed counter encountered
at publication was classified as a full tier. Placement rejection now
distinguishes invalid usage from a valid counter at its limit. Both
trigger conditional shard cleanup. The gateway uses typed rejection
reasons and counts invalid usage as a metadata failure on read-through.

On MemKv and private Linux FoundationDB, `damaged_usage_fdb`'s scenario
held the final 11-byte write and replaced the 262,145-byte counter with
seven bytes. The pass reported `usage_unavailable` at index 2, published
no tail placement and left the bad value untouched. Restoring the saved
counter and reconciling allowed a retry to insert just 11 bytes and
verify all 262,156. The competing-fill and unknown-commit fixtures also
passed. A separate FoundationDB metadata test distinguished short,
long and negative counters from a valid signed maximum.

**Placement failure after shard I/O (2026-12-16).** The first local
conflict-exhaustion test returned a null reason. `placement_failures_fdb`
now distinguishes 32 consecutive placement conflicts (`placement_conflict`),
an unavailable backend (`placement_metadata`) and a locked store
(`metadata_locked`). The fixture injects transaction outcomes on the
last placement key, not a live restore. Each failed pass sent one write
for the 11-byte tail regardless of transaction retries. A separate
barrier switched the actual fixture phase to `ReadOnly` during that
write. The commit guard rejected publication (`cluster_changed`).

Each failure left usage at 262,145 bytes with no tail placement. The
writer counted one unconfirmed copy and left it to reconciliation
instead of deleting against potentially replaced metadata. Once the
fault cleared and the cluster was active, reconciliation removed one
shard, then zero. A fresh attempt with 31 injected conflicts succeeded
on the last allowed attempt, inserting 11 bytes and verifying 262,156.
An unknown commit still counts neither an insert nor a failed cleanup.
The placement failure, unknown commit, damaged usage and competing fill
fixtures passed on MemKv and separate Linux FoundationDB databases.

**Corruption on retry.** A broken placement detected during read-back
reported `retained_metadata`, but the next invocation suggested checking
budgets. Preflight and execution now share the binding recheck for
malformed records and missing generation headers. A live root reports
inconsistent retained metadata, a lost root reports version loss. A
normal traversal needs no extra transaction. The malformed placement
fixture retries both modes before restoring the original bytes.

**Lock before verification.** Version resolution previously discarded
the store error before staging could distinguish a lock from a failed
lookup. The planner still reports its original generic lookup error.
Staging preserves the batch's first index and appends a fixed reason
for a lock or a rejected cluster state or incarnation. Earlier missing
versions and delete markers retain precedence. The same classification
applies to opening the backend, reading the context and refreshing the
map. No additional reads are needed. The placement failure fixture
injects a lock into both a history lookup and the initial context read.

**Lock during verification.** A lock injected after the first shard
read of the two-chunk version originally returned a null reason.
`placement_failures_fdb` also exercises read-only commit failures at
the transition to the tail and at final confirmation. Both must return
`metadata_locked`, credit only the preceding one-byte version and leave
zero unconfirmed copies. Neither path retries shard I/O. After clearing
the fault, warm verification checks all 262,156 bytes without inserting
anything. Both retries took ten transactions each on MemKv and private
FoundationDB. This exercises fault injection, not a live database lock.

With the updated Linux release binary, `STAGE_CHURN=1 STAGE_FIXED=fill
STAGE_KEEPALIVE=1` inserted 60 MiB and evicted 440 chunks (55 MiB).
All 480 signed foreground pairs matched and met their deadlines. PUT
p95 changed by −14.36% and +2.13%, GET by +9.49% and +9.43% (3.161
to 3.461 ms and 3.197 to 3.498 ms). GET still missed the 5% threshold.

**Damaged usage accounting (2026-12-16).** Previously a malformed or
negative counter appeared empty. The [counter fault test](../../crates/metadata/tests/support/cache_counter.rs)
now checks short, long, negative and signed-limit values on both MemKv
and dedicated Linux FoundationDB. Insertion leaves the counter, placement
and LRU index untouched even with the configured limit disabled. Recovery
restores the known empty fixture and inserts exactly eight bytes. The CLI
test stopped on the first input without inserting bytes and completed
the same manifest after restoration. A missing key still denotes zero;
this check cannot detect a lost key or a plausible but incorrect count.

The first FDB counter test passed, but the subsequent history fixture
reported `CommitUnknown` (1021) while committing an overwrite. Its
outcome was not inferred. Both tests passed on a fresh database after
`status json` indicated available and healthy. The staging smoke script
now requires both flags before setup; the cause of 1021 remains unknown.
With that check, the TLS cold-fill rerun rebuilt 482 chunks with no
missing or corrupt shards. A 3,250 ms inner repair window included 20
PUTs, 21 GETs and ten whole batches (80 versions, 7,864,320 bytes).
The final verification covered all 96 versions.

With `STAGE_OUTAGE=1 STAGE_REPAIR=1`, the Linux smoke test stopped its
controller after the first 4 MiB and waited for `admin check-config`
to report expiry of the 30-second decision. Two fresh CLI processes
each returned `admission` with `admission_reason: "stale_record"` at
index zero with zero inserted bytes. The unevaluated tier instead
returned `tier_missing`; all non-admission results carried `null`. The
cache still held one live shard and the signed versioned range GET
matched the first 11 bytes. After controller restart, fresh admission
and durable member replacement, retry inserted just the remaining 11
bytes. This tests leader loss **between** CLI passes; the in-process
admission test covers a change between chunks of one pass.

**Unknown placement commit.** On 2026-12-16 the [CLI fault test](../../crates/cli/src/dataset/stage.rs)
passed on MemKv and a healthy dedicated three-process Linux FoundationDB
in release mode. The wrapper injected a lost reply after applying a
one-byte placement, a dropped request on the next version and a timeout
with the transaction held until after retry. Each pass stopped with
`commit_unknown`, without attributing the uncertain bytes. The first
pass reported index 0; the next two verified the one-byte version and
reported index 2 (index 1 was a duplicate). The retry inserted 262,155
bytes. The delayed transaction conflicted, usage stayed at 262,156 bytes,
and both versions verified across three chunks with zero new writes.
These are controlled outcomes, not a diagnosis of the earlier 1021.

**Group closure during publication.** A second fault held the placement
commit after the shard write and sealed the selected cache group.
Before the fix the delayed transaction did not conflict. The population
path now reads the group and placement together with conflict tracking.
It accepts a new placement only against the same group record used for
the write. A stale writer gets a rejection and attempts cleanup by
shard token. An existing placement takes precedence over cleanup.

On 2026-12-16 the extended unknown-commit test passed on MemKv and
dedicated Linux FoundationDB: the delayed commit conflicted, usage
remained zero, the LRU index stayed empty and the reopened group accepted
the retry. A separate in-process barrier test exercised the transaction
retry and rejection path, then filled three bytes exactly once. The
first fix also rejected a protected-cache repair race that explicitly
populates the current rebuilding membership. The corrected check allows
that exact record while regular selection still requires `Active`.
All 61 local cache, protected-cache and deletion-token cases passed.

To reproduce, set `ARCA_DATASET_TEST_CLUSTER_FILE` to a dedicated,
empty test database and run `cargo test --release --locked -p arca-lake
--features fdb --bin arca-lake dataset::stage::tests::unknown_placement_commit_fdb
-- --exact --ignored --test-threads=1`. The fixture checks for an empty
user keyspace before populating it.

**Source and destination admission.** A normal source decision alone
used to allow a fill even when the selected cache group was excluded.
The admitted path now checks both tiers in one publication and matches
the source group against the named durable tier on every read attempt.
The two-chunk interruption test throttles the source, then the cache;
only after both recover does the retry insert the remaining 11 bytes.
On 2026-12-16 the Linux TLS smoke test using the cache tier as `--tier`
returned `source_tier_mismatch` at index zero with no inserts. With the
correct tier, all twelve cold batches (96 versions, 9,437,184 bytes),
28 PUTs and 29 GETs completed inside a 5,775 ms observed repair window.
All 482 chunks were rebuilt with no missing or corrupt shards.

**Expiry inside a pass.** On 2026-12-16 `STAGE_EXPIRY=1 bash
benchmarks/linux/staging-smoke.sh` stopped the controller while its
last decision was fresh. One CLI filled the 11-byte current version,
waited 31,981 ms of a 32-second start interval and refused index 1
with `stale_record`. Usage remained 11 bytes with one live shard. A
versioned GET matched the full older payload during the outage. After
controller restart the same manifest inserted only the missing 4,194,315
bytes. Verification covered both versions (three chunks, 4,194,326 bytes)
without inserting bytes.

**Operator cancellation.** `STAGE_CANCEL=1 bash benchmarks/linux/staging-smoke.sh`
sent SIGTERM to the staging CLI after observing the first 11 bytes in
the usage ledger. On Linux with dedicated FoundationDB the command
exited 1 with `cancelled`, one checked version and index 1 after 126 ms
of pacing wait. The same manifest reused that copy, inserted 4,194,315
bytes and verified all three chunks. The expiry case also passed again.
`StagingBatch::advance_interruptible` now also checks for cancellation
between chunk operations and after a source read before starting a write.
It does not drop an in-flight population future or put a deadline on
metadata traversal. A committed chunk can be visible before verification
so the failed index can name a partially filled version.

The 2026-12-16 `cancel_inside_retained_version_fdb` release test on a
dedicated Linux FoundationDB injected a stop after the first chunk of
the second distinct version committed. The CLI reported index 2 (one
duplicate), one checked byte and 262,145 inserted bytes, matching usage.
Retry inserted just 11 bytes, checking all three chunks and 262,156
bytes. A separate TLS `STAGE_CANCEL=1` run with a real SIGTERM stopped
in the pacing wait after 123 ms and verified both versions on retry.

**Forced CLI exit.** `STAGE_CANCEL=kill bash benchmarks/linux/staging-smoke.sh`
sent SIGKILL to the disposable CLI after observing 11 bytes charged.
It exited 137 with empty stdout. The cache node had one live shard;
the signed GET of the older version still matched. A separate invocation
with the full manifest added 4,194,315 bytes and checked 4,194,326 bytes
across three chunks. A further verify added zero. The SIGTERM and
expired-admission variants returned `cancelled` and `stale_record`
respectively and recovered with the same totals. This covers process
loss after publication, not a crash during a shard write.

**Interrupted retry during controller outage (2026-12-16).** Add
`STAGE_OUTAGE=1` to `STAGE_CANCEL=kill` or `STAGE_EXPIRY=1`. Both
fresh retries refused `fill` at index 0 with `stale_record`. Read-only
verification credited the first 11 bytes and returned `missing_copy`
at index 1. Neither command inserted data. Usage stayed at 11 bytes,
one live shard remained and the signed historical GET matched. After
controller restart, both runs added only 4,194,315 bytes and verified
all 4,194,326 bytes again with zero further insertion.

**Progress under repair.** Run `STAGE_LOAD=1 bash benchmarks/linux/staging-smoke.sh`
on the same disposable host to exercise the [bounded overlap workload](../../benchmarks/linux/staging-load.py).
This mode replaces a member during traffic rather than between passes.
One worker repeatedly overwrites and reads a separate key, checking every
response. Another fills 96 retained 96 KiB objects once and repeats
verification. The test adds 384 non-staged objects of the same size to
the durable group. The window starts after the first `Repairing` status
response and ends before the last `Repairing` status request. Require
a full staging pass and both foreground operations inside that window,
then an active replacement group and a final successful verification.

The initial 32 KiB trial measured 43 PUT and GET pairs between acceptance
and completion, but those inputs used the replication group. The first
EC trial rebuilt 98 chunks; its 576 ms inner window contained three PUTs
and three GETs but no full verification. With additional durable objects,
the next trial failed at preflight when the map advanced. One preflight
retry was insufficient for verification during repeated map changes.
Fill now repeats preflight at most once for changed cache targets with
unchanged schema and cluster incarnation. Verification checks the current
group and copy identity at read-back. Neither the earlier trials nor the
scheduler's queue time count as evidence of staging progress during repair.

The 2026-12-16 Linux rerun reconstructed 482 chunks (25,690,176 target
bytes) with no missing or corrupt chunks in the completeness check. In
14,012 ms from acceptance to observed completion there were 97 PUTs,
97 GETs, one fill and 17 full verifications. Within the narrower 2,930 ms
window bracketed by 20 `Repairing` observations, 18 PUTs, 18 GETs and
two full 96-version verifications completed. No whole fill fit inside
that window. This is short-run progress evidence on one VM, not a latency
comparison, a cold-fill overlap result or a sustained service guarantee.

**Cold fills during repair.** `STAGE_LOAD=1 STAGE_COLD=1 bash
benchmarks/linux/staging-smoke.sh` waits for the first `Repairing`
observation, then submits twelve disjoint batches of eight versions.
Each must insert and verify exactly 786,432 bytes. The first trial
stopped before writing batch one: repair cursor updates advanced the
global map twice during preflight. The CLI now compares the selected
cache tier's groups and member records before restarting preflight.

On 2026-12-16 the rerun observed `Repairing` 21 times. Within the
2,920 ms inner interval, 11 whole cold batches (88 versions, 8,650,752
bytes) and 19 foreground PUTs and 19 GETs completed. The controller
reconstructed 482 chunks with none missing or corrupt. All twelve
batches completed by the observed return to `Active`, with no preflight
retries, and the final 96-version verification inserted zero bytes.
The 15,707 ms acceptance-to-completion interval includes scheduler wait.
This single-VM test does not measure sustained eviction or latency impact.

**Space recovery and foreground latency.** On 2026-12-16, `STAGE_CHURN=1
bash benchmarks/linux/staging-smoke.sh` cycled through 128 retained
128 KiB versions in eight-entry batches on an 8 MiB single-copy cache
(6 MiB high, 3 MiB low, one-second eviction interval). Each of four
15-second phases scheduled 120 signed small overwrites and matching
reads at 125 ms intervals, in off/on/on/off order. The table compares
nearest-rank client p95 including curl startup against the adjacent
off phase. Late pairs finished after the next scheduled start.

| Entry interval | Order | Inserted MiB | Evicted chunks | PUT p95 change | GET p95 change | Late pairs on/off |
|---|---|---:|---:|---:|---:|---:|
| 0 ms | off/on | 59 | 440 | +15.18% | +21.88% | 0/0 |
| 0 ms | on/off | 60 | 472 | −1.86% | +12.33% | 0/0 |
| 40 ms | off/on | 35 | 256 | −0.10% | +14.60% | 0/0 |
| 40 ms | on/off | 31 | 237 | +701.67% | +11.70% | 31/2 |

With `STAGE_INTERVAL_MS=40`, the second on phase had nine PUTs over
125 ms (maximum 643 ms), delaying subsequent starts. One PUT also exceeded
125 ms in the following off phase. The cause is unresolved. Both runs
matched all foreground reads and reconciled the byte ledger with live
shards after each phase. Eviction reclaimed 114 MiB and 61.625 MiB,
respectively. Neither run met the 5% foreground criterion. The tests
include repeated CLI startup and usage queries in on phases; they do
not isolate storage service time or establish a safe default interval.

An instrumented rerun recorded curl `time_total` per operation and
subtracted it from each wall sample before computing separate p95s.
With `STAGE_CONTROL=1 STAGE_CHURN=1` (all phases off), comparing phases
1/0 and 2/3 gave PUT −4.21% and −21.17%, GET −11.42% and −0.56%.
With fills enabled in the middle phases (0 ms interval), PUT changed
by +1.80% and −6.71%, GET by +2.41% and +20.64%. GET transfer p95
increased 6.65% and 29.23%; time outside curl's transfer changed
−1.02% and +11.44%. Startup alone cannot account for the observed
difference. Neither component is server-only latency. The run inserted
121 MiB and evicted 118 MiB; all 960 foreground pairs across the two
runs matched and met their scheduled deadlines. The order dependence
and control variation leave the latency criterion open.

**Persistent foreground connection (2026-12-16).** Add `STAGE_KEEPALIVE=1`
to `STAGE_CHURN=1` to use the adjacent `three-host-client.py` signer
(requires botocore) and one warmed HTTP socket across all four phases.
Reconnection, a non-200 response or a body mismatch fails the run.
Transfer time excludes signing. The signed warm-up pair is not timed.
The A/A control (`STAGE_CONTROL=1`) changed PUT p95 by −2.84% and
+5.96%, GET by −4.07% and +0.61%, with no late pairs. With fills, PUT
changed by +10.73% and +6.92%, GET by +37.09% and +30.61%. Of 480
pairs, 41 exceeded 125 ms, including 22 in the final no-fill phase.
The longest PUT took 1.51 s. Reusing a connection did not eliminate
interference.

The harness now snapshots gateway PUT histogram counts and sums outside
each timed phase and checks for exactly 120 PUTs. `mean_ms_per_put` is
the phase sum delta divided by that count, **not** a tail percentile.
In the first instrumented persistent run PUT p95 changed by +350.92%
and +337.26%, GET by +46.12% and +18.58%. In the first comparison the
mean gateway PUT rose from 16.801 to 39.572 ms; `begin_put` alone rose
from 4.915 to 21.116 ms. The next curl run failed its cache accounting
check in phase 2. The exact discrepancy was not captured. The controller
publishes its eviction count only after a pass returns; the harness now
waits for cumulative inserts minus counted evictions, live shard bytes
and stable usage to agree, retaining the per-phase trace before checking.

Fresh runs after that change (first and reverse order, relative p95):

| Client | PUT | GET | Late pairs / 480 | Inserted / evicted MiB |
| --- | --- | --- | --- | --- |
| curl | −18.58%, +503.76% | +27.60%, +9.24% | 55 | 104 / 101 |
| Persistent | +358.03%, +7.02% | +44.81%, +17.82% | 2 | 122 / 119 |

In the slower curl comparison, mean `begin_put` increased from 7.233
to 32.740 ms and shard writes from 3.175 to 12.574 ms. Investigate
metadata transaction latency alongside storage latency. These single-VM
measurements cannot attribute individual slow requests to either one.

**Matched batch counts (2026-12-16).** With `STAGE_CHURN=1` and
`STAGE_KEEPALIVE=1`, set `STAGE_FIXED` to one of the workloads below.
Each middle phase schedules 30 operations at 470 ms intervals, so the
starts move across the 125 ms foreground cadence. Each operation checks
usage before starting the CLI; `usage` runs just that probe. `plan` and
`verify` rotate over four prefilled eight-version manifests; `fill` rotates
over 16 manifests, requiring exactly 1 MiB newly inserted per batch.
The harness checks that all work finishes within each 15 s phase. Start
times can slip; equal counts do not imply equal time spent running.

For `STAGE_FIXED=fill` or `verify`, set `STAGE_INTERVAL_MS` to 0–40 to vary entry
pacing at the same batch count. `churn.json` reports how late the
successful pre-batch probe started (`probe_slip_p95_ms`, `probe_slip_max_ms`)
and the CLI's wall time including pacing (`command_p95_ms`). Additional
probes that found insufficient space count as `blocked_probes`. In each active
fixed phase, `start_cohorts` splits foreground requests by when they
started: during the usage probe, during the command, or outside both.
The intervals include the start and exclude the end. Classifying by
start avoids selecting slow requests just because they ran long enough
to overlap the next command. The command includes startup and waits;
outside requests can still encounter eviction. These groups are
diagnostic only. Use all 120 pairs per phase for the acceptance test.

| Workload in run order | PUT p95 change, both orders | GET p95 change, both orders | Late pairs / 480 |
| --- | --- | --- | --- |
| verify | +4.48%, +0.19% | +21.03%, +9.75% | 0 |
| fill | +469.30%, +23.42% | +16.45%, −0.08% | 11 |
| plan | +2.59%, +5.87% | +19.10%, +6.60% | 0 |
| fill | −7.71%, +22.80% | +14.34%, +14.70% | 0 |
| verify | +2.97%, +8.75% | +16.03%, −4.66% | 0 |
| plan | −1.63%, +12.98% | +4.38%, +6.37% | 0 |
| usage | −5.21%, −1.39% | −4.06%, +3.66% | 0 |

All 3,360 signed PUT/GET pairs matched. The two fill runs each inserted
60 MiB and reclaimed 54 and 55.125 MiB respectively. All other runs kept
4 MiB and 32 live shards with zero evictions. The first metadata-only
plan raised GET p95 from 2.921 to 3.479 ms and 2.952 to 3.146 ms.
Thus regressions also occurred without staging shard I/O or eviction.
The usage-only control stayed within 5% in this run. CLI startup and
metadata work still overlap; these comparisons do not isolate their
individual contributions or meet the foreground acceptance criterion.

**Fixed fill volume, pacing and worker count (2026-12-16).** Four
fresh single-VM TLS runs used the same release build, `STAGE_CHURN=1
STAGE_KEEPALIVE=1 STAGE_FIXED=fill`, and an 8 MiB tier. The last two
set `STAGE_CLI_WORKERS` to override `TOKIO_WORKER_THREADS` only for
`dataset-stage`. Gateway, controller, node and usage probe settings
stayed the same. Each row compares both active phases with their
adjacent idle phases in the same run, not with another row.

| Entry interval / CLI workers | PUT p95 change | GET p95 change | CLI p95 (ms) | Evicted MiB |
| --- | --- | --- | --- | --- |
| 0 ms / default | −3.24%, +7.54% | +12.30%, +10.89% | 148.4, 147.5 | 55.125 |
| 35 ms / default | −11.05%, +7.74% | +11.76%, +9.30% | 314.4, 311.1 | 56.875 |
| 0 ms / 1 | −0.53%, +14.87% | +7.09%, +15.47% | 155.9, 162.1 | 57 |
| 0 ms / 4 | +1.46%, +8.50% | +14.52%, +5.82% | 160.1, 170.4 | 56 |

All 1,920 signed pairs matched and met the 125 ms deadline. Each run
inserted 60 MiB; recorded occupancy, live shards and evictions agreed.
Recomputing the percentiles and start groups from the phase traces
reproduced the summaries. At default settings, 58 of 240 active-phase
GETs started during the staging CLI. Their p95 was 3.782 and 3.834 ms,
versus 2.992 and 3.103 ms outside both commands and probes. At 35 ms,
145 started during the CLI, which reported 9.982 s of pacing waits
across both phases. Five extra usage probes were needed; the largest
successful probe start delay was 250.8 ms. Pacing spread the same
volume over longer command windows. Neither pacing nor a single Tokio
worker met the 5% limit. These observations do not isolate CPU,
metadata or storage contention.

**Preflight concurrency (2026-12-16).** `dataset-stage
--preflight-parallelism 1` serializes both history lookup and ordinary
version traversal. The default is 8. Grouping remains 64 requests per
history window. Each eight-version traversal window keeps its prepaid
chunk budgets and ordered results; a multipart window remains serial.
An instrumented store observed peaks of 1, 3 and 8 concurrent starts
at the corresponding limits. Nine versions of one key required ten
chunks at every setting; a nine-chunk budget failed before execution.
The Linux CLI rejected 0 and 9. The private FoundationDB placement
failure fixture ran at 1, including recovery after the read-only phase.
The history and deletion-after-preflight fixtures passed at the default.

Using the fixed fill settings above and `STAGE_PREFLIGHT=1` then `8`,
each run inserted 60 MiB and evicted 56 and 55 MiB respectively. All
960 signed pairs matched and met their deadlines, with no blocked
probes. Each percentage compares staging with the adjacent idle phase.

| Limit | PUT p95 change | GET p95 change | CLI p95 (ms) |
| --- | --- | --- | --- |
| 1 | −10.96%, +14.14% | +7.19%, +2.86% | 155.4, 176.4 |
| 8 | +8.07%, +7.48% | +21.82%, +19.56% | 157.1, 177.9 |

Neither setting met the 5% criterion for both operations and orders.
Separate runs with different idle baselines do not establish that
serializing preflight caused the lower GET ratios.

**Same CLI with and without lookups (2026-12-16).** Add
`STAGE_PLAN_ORDER=ABBA` or `BAAB` to the fixed persistent `plan` run.
Every phase issues the same 30 usage probes and 30 planner invocations
over the same sequence of eight-entry manifests. A denies the whole
manifest by bucket scope (exit 1, eight ordered denials, no planner
transactions as checked by the counting store); B resolves all eight
versions and confirms their placements. Both pay for starting the CLI,
opening the client, parsing input and emitting a report.

| Order | Median command duration by phase (ms) | PUT p95 B vs A | GET p95 B vs A |
| --- | --- | --- | --- |
| ABBA | 22.718, 37.599, 40.631, 22.826 | −4.66%, +1.56% | +4.11%, −4.49% |
| BAAB | 39.613, 24.567, 24.327, 37.504 | −1.97%, +26.85% | −1.22%, −5.39% |

All 960 signed pairs matched and finished by their deadlines. Occupancy
stayed at 4 MiB without eviction. Full planning took longer, but GET p95
did not consistently increase relative to the denied CLI. The last PUT
comparison exceeded 5%. Different report contents and phase variation
remain confounders; the denied CLI is not an idle baseline.

**Protected cache replacement.** The [controller repair cases](../../crates/testkit/src/suite_cache_ec.rs)
failed verification after a successful repair for both replication and
2+1 EC. The placement's creation epoch stayed unchanged when the group
epoch advanced. Staging now verifies all members of the current active
or sealed group and checks both placement identity and the group record
at the same metadata read version after each chunk. A check against the
superseded membership fails. A new verification and a fill on the repaired
group both succeed without inserting bytes or changing cache usage.
On 2026-12-16 all 20 protected-cache cases passed in release mode
against a dedicated three-process FoundationDB on one Linux VM (10
replication, 10 EC). Both replacement cases checked that the old
membership was rejected before verifying the rebuilt copy.

**T6 · Controller and durable job CLI, still proposed.** Review persistent job
records, upgrade/rollback and restore behavior before writing metadata.
Implement bounded, idempotent work batches and a resumable cursor under
the controller lease. Add submit, status, cancel and release operations
only after retry and cleanup tests pass. Report verified coverage and
its observation time; a lost copy invalidates readiness, not the source.
Respect pre-existing pins and avoid treating a shared boolean pin as job
ownership. Until T7, reject overlapping claims.

Acceptance: interrupt the controller mid-fill, retry submission, remove a
cache copy, exhaust the staging budget and cancel during a retry. Verify
bounded cleanup and correct versioned reads. Compare total time from
submission through training against T2, including staging time.

## T7–T8: share capacity, then stream beyond it

**T7 · Shared logical budget.** The gateway's experimental `StagingPool`
limits pending plus admitted jobs, logical bytes and chunks within one
pool. A job claims a slot before metadata preflight. Cancellation or
failure releases it. `pending()` reports preflights separately from
`usage()`; the two calls are independent snapshots. On success the
pool transfers the slot and admits all entries together under a lock.
[Burst admission](../../benchmarks/reports/2026-12-15-reader-window.md#bounding-concurrent-admission)
refused 60 of 64 submissions without issuing metadata reads for them.
Two handles sharing a retained generation consume its budget once. Different
versions of a key pay separately. Dropping the last handle returns the
charge without deleting or unpinning any copy. A completed handle still
counts until dropped. The cache suite races two jobs for the last slot
in the input budget and checks release after a refused overlapping job.
Within this pool a generation has one asynchronous fill lock shared by
batches and reader windows. Before the execution scan a fill takes a
nonblocking sample of the idle writer's attempt counter. It holds no
lock during that scan. Only a missing placement can make it wait.
Immediate acquisition with the same counter allows reuse of the scan.
Each writer increments the counter before any further I/O, so even a
cancelled writer invalidates an earlier sample. After contention or an
intervening attempt the reader refreshes under the lock, unless a peer
completed and it can proceed directly to fresh read-back.
Each reader verifies the shards outside the lock.
Cancellation releases the lock even when the batch stays
admitted. This does not reserve physical space, prevent eviction or
coordinate independent pools, ordinary GETs or separate gateways.

In the one-chunk MemKv case the first pooled fill fell from six
transaction attempts to five, matching a standalone fill. A warm peer
used two. A private FoundationDB run also measured five attempts for
each cold path and two for the warm peer. In a separate race the first
reader paused after scanning an
absent copy. A second reader published it and was cancelled before
receiving the commit response. The first then completed with just one
cache shard read, no writes and zero inserted bytes credited to it.

`advance_interruptible` checks for cancellation while queued behind a
same-generation writer. It keeps its queue position across 50 ms checks
and checks again on acquisition. This is a polling interval, not an I/O
deadline. Ordinary readers and non-interruptible batches wait without a
timer. In a MemKv test, pausing the owner before commit previously left
the waiter blocked past the two-second test timeout. The waiter now
returns `OperationAborted` while the owner remains paused, keeping its
cursor and pool charge. After the owner committed three bytes, retrying
the waiter verified all three and credited zero new bytes.
The single-process pool is not used by the foreground comparison CLI.

**T7 · Claims before scheduler integration.** Add expiring per-job claims
and transactional admission alongside [cache metadata](../../crates/metadata/src/ops/cache.rs).
Charge shared physical copies once. Test concurrent admission, expiry,
leader changes and release against the [cache model](../../crates/metadata/tests/cache_model.rs).
One job's cancellation must not unpin another's active data or a manual
pin. Integrate a scheduler only after the two-job scenario passes.

**T8 · Single-reader prototype.** `StagingBatch::reader` takes an epoch,
entry limit and logical byte limit. Each `advance(epoch, consumed)` checks
at most one upcoming version. Repeated calls can fill the window but do
not grow it. A reader that skips ahead leaves the gap cold. `reshuffle`
accepts a new permutation of the original indices with a higher epoch;
old notifications cannot advance the new order. No worker runs when
hints stop. The [cache suite](../../crates/testkit/src/suite_cache.rs)
checks limits, stale hints, verification retry and a versioned GET for
a skipped input. The pool charges the whole batch, not just the window.
`ahead_bytes` includes hits. `ReaderStats` separately tracks newly
inserted logical bytes in verified steps: pending, acknowledged by the
consumer prefix, or abandoned on reshuffle or explicit shutdown. A shared
warm version contributes no new bytes. Use `acknowledge` for a final
prefix without I/O, then `finish` to count outstanding inserts as abandoned
and release the batch. These counters omit interrupted and failed fills; they do not
prove hits or measure wasted network traffic.

The [early-stop stride experiment](../../benchmarks/reports/2026-12-15-reader-window.md)
hit cache on every speculative-arm GET but waiting for verified fills made
jobs slower in all four pairs. `ReaderWindow::follow` accepts a watch
channel of monotonic consumed prefixes for one epoch. Poll it alongside
GETs; it checks one input at a time, coalesces updates and cancels on
channel closure. The [nonblocking run](../../benchmarks/reports/2026-12-15-reader-window.md#nonblocking-follow)
only hit the initial synchronous fill. [PCM decoding and spectral analysis](../../benchmarks/reports/2026-12-15-reader-window.md#audio-feature-extraction)
allowed all 96 speculative GETs to hit but did not reduce job time.
For [ordinary versions](../../benchmarks/reports/2026-12-15-reader-window.md#bounded-admission-reads)
the worker budgets a window of up to eight inputs before issuing concurrent
metadata reads. Results retain manifest order. A window containing any
multipart root uses sequential traversal against the remaining budget.
Median admission for 33 inputs went from 27.193 to 5.957 ms in separate
runs. A [240-read synthetic audio scan](../../benchmarks/reports/2026-12-15-reader-window.md#longer-audio-scan)
was slower in both orders even excluding setup. With [all 240 inputs
prewarmed](../../benchmarks/reports/2026-12-15-reader-window.md#prewarmed-audio-scan)
and no concurrent fills, GET sums fell 14.12% but total elapsed time
rose 21.24% at the median. In [three epochs](../../benchmarks/reports/2026-12-15-reader-window.md#three-epochs-with-reuse)
ordinary read-through hit all repeated inputs; staging still cost 7% more
overall. [Two scans under eviction](../../benchmarks/reports/2026-12-15-reader-window.md#working-set-larger-than-cache)
hit 768 of 768 reads with lookahead but took 1.41% longer at the median.
[One slot released after body collection](../../benchmarks/reports/2026-12-15-reader-window.md#hint-after-body-collection)
cut GET sums by 14.33% at the median but did not reliably shorten jobs.
`ReaderWindow::follow_after_first` takes an exclusive end position in the
current order. It waits for the first consumed input, charges the entire
batch and never speculates beyond the requested prefix. The [bounded
scan](../../benchmarks/reports/2026-12-15-reader-window.md#known-end-without-an-initial-fill)
left zero abandoned verified bytes and cut median job time 1.45%, with
one slower pair. [Foreground GET and PUT p95](../../benchmarks/reports/2026-12-15-reader-window.md#independent-foreground-requests)
rose 8.12% and 7.70% at the ordinary-first median, exceeding the 5% guard.
[Identical read-through arms](../../benchmarks/reports/2026-12-15-reader-window.md#ordinary-versus-ordinary)
showed more than 5% absolute movement in three of four GET pairs and
two PUT pairs. [Same-cluster drift](../../benchmarks/reports/2026-12-15-reader-window.md#same-cluster-ordinary-windows)
included a 1.396 s PUT dispatch delay. [Per-request timing](../../benchmarks/reports/2026-12-15-reader-window.md#dispatch-and-single-chunk-put-timing)
separated dispatch from request time; the backlog did not recur.
[`begin_put` timing](../../benchmarks/reports/2026-12-15-reader-window.md#opening-a-generation)
is available in the gateway PUT phase histogram. [Request-scoped counters](../../benchmarks/reports/2026-12-15-reader-window.md#transaction-retries-during-a-write-backlog)
showed no transaction retries during a second backlog. [FoundationDB probes](../../benchmarks/reports/2026-12-15-reader-window.md#database-probes-during-foreground-puts)
covered all epochs in a run without a backlog. [Three disk-monitored runs](../../benchmarks/reports/2026-12-15-reader-window.md#database-host-disk-timing)
captured a 73.328 ms append during a spike in mean flush time. [Separate
disk runs](../../benchmarks/reports/2026-12-15-reader-window.md#separate-virtual-disk)
still showed a backlog. A failed verify-only follower releases the pool
and closes its notification channel; the reader can still GET the exact
version. [`follow_after_first_report`](../../benchmarks/reports/2026-12-15-reader-window.md#mid-scan-capacity-refusal)
returns the last accepted prefix, successful insert accounting, the error
and the original batch index of a failed staging step. Invalid hints have
no failed index. A physical capacity refusal after one successful fill
preserved subsequent cache and durable reads on both backends.
If the reader sends a prefix while the next speculative step is in
flight, the follower also checks that final notification on step
failure. A valid prefix can acknowledge earlier verified insertions
without changing the error or its original batch index. A stale or
out-of-bounds final notification cannot replace a staging failure.
The `reader_late_prefix_fdb` fixture holds the third source read until
the foreground has read and acknowledged the second position.
[Overlapping readers](../../benchmarks/reports/2026-12-15-reader-window.md#shared-reader-recovery)
recovered after eviction without double charging the fill. In the
[fan-in test](../../benchmarks/reports/2026-12-15-reader-window.md#concurrent-readers-of-one-generation)
the median maximum `ReaderStats::fill_wait` was 59.703 ms with 16 warm
readers. [Parallel warm verification](../../benchmarks/reports/2026-12-15-reader-window.md#parallel-verification-of-warm-placements)
removed measured warm waits. The same statistic was 23.260 ms on cold
fills. [Sharing a completed pass](../../benchmarks/reports/2026-12-15-reader-window.md#sharing-a-completed-cold-fill)
reduced this observation to 5.901 ms. Cold peers used the same six transaction
attempts as warm readers. [Multipart peers](../../benchmarks/reports/2026-12-15-reader-window.md#partially-warm-multipart-fan-in)
used 14 attempts each on a four-chunk input, matching warm verification.
[Mid-object refusal](../../benchmarks/reports/2026-12-15-reader-window.md#capacity-refusal-on-the-last-multipart-chunk)
preserved the prefix across retry. Synchronous fill counters include partial
work independently of verified job progress. [Recorded DataLoader indices](../../benchmarks/reports/2026-12-15-reader-window.md#recorded-pytorch-loader-order)
replayed two distinct shuffles with matching spectra. The [foreground repeat](../../benchmarks/reports/2026-12-15-reader-window.md#recorded-shuffle-with-foreground-traffic)
failed the PUT guard; three of four ordinary-only PUT pairs also moved by
more than 5%. Establish a stable control before drawing interference
conclusions. [Offsetting GETs](../../benchmarks/reports/2026-12-15-reader-window.md#offsetting-foreground-gets)
left three of four PUT pairs outside ±5% in both offset runs. [Longer controls](../../benchmarks/reports/2026-12-15-reader-window.md#longer-ordinary-controls-and-p95-sensitivity)
narrowed within-arm resampling ranges at 960 requests but did not resolve
drift. [Interleaving](../../benchmarks/reports/2026-12-15-reader-window.md#interleaving-short-ordinary-controls)
at the same request budget still left two of four pairs outside ±5% for
each operation. Retain scheduled latency and report dispatch delay and
post-dispatch time separately. Worker timing and
training remain untested.
Compare against T2 at equal bandwidth and capacity. Use
[the workload milestones](dataset-aware-tiering.md) for the final
training evaluation, including unused prefetch bytes and job time.
