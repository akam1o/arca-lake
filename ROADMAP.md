# arca-lake roadmap

arca-lake is a general-purpose S3-compatible distributed object store.
Our goal is to give frequently used data the speed of fast storage
without paying to keep the entire collection there.

## Development priorities (2026-12-19)

The experimental pre-release [0.4.0](docs/release/0.4.0-release-notes.md)
adds [one-shot staging](docs/guide/tiering.md#stage-or-verify-a-retained-dataset)
of retained versions to the read-only `admin dataset-plan` of 0.3.0.
The operator can verify existing cache copies or explicitly fill gaps.
We have tested recovery across three VMs, but foreground GET and PUT
p95 still exceed the 5% limit; 0.4.0 discloses this as unmet. In the latest fixed
comparison on the third VM, all 2,880 pairs met their deadlines but
neither execution order passed on either disk. Seven of eight failed
GET or PUT comparisons had too many slow requests entirely outside
the staging commands. Investigate those requests alongside startup
costs. Applying the same gate to 16 runs with no staging at all,
only one passed in both orders. The gate cannot separate a 5% effect from
VM noise; changing the gate or the test host needs a release decision.
Keep the 4 MiB default and lookahead off by default.

The proposed focus for 0.5.0 is concurrent jobs and scale, followed
by reader lookahead and operations in 0.6.0. The [gateway prototype](docs/roadmap/tiering-implementation.md#t7t8-share-capacity-then-stream-beyond-it)
shares a process-local budget. Persistent jobs and reservations require
separate recovery and compatibility review. No release dates are set.

Two related engineering priorities can proceed in parallel:

| Priority | Next work | How we decide what ships |
| --- | --- | --- |
| Recover space under pressure (Phase 4.1, R-110) | The retest at about 100,000 objects [passed on the v0.4.0 archive](docs/verification/r110-c7-plan.md) (r110-c7, 2026-12-22): the record-bound small-object step only; R-110 stays open until the one-million-object step. Next: decide whether to plan the [one-million-object step](docs/verification/r110-l-design.md). | Show separately that reclamation progresses while writes are refused and that the backlog drains afterward. Use the result to decide whether to attempt one million objects. |
| Find where tiering pays off (T2–T3) | The [12 GiB crossover](benchmarks/reports/2026-12-15-crossover.md#repeat-with-12-gib-per-node) improved range reads in both orders with normal admission. Write latency still varied substantially. Compare a single tier, read-through cache and durable migration with separate foreground traffic. | Keep the 4 MiB default while baseline PUT latency varies. Accept a change only if it improves reads within preset limits on unrelated GET and PUT latency. |

[Waiting for each speculative fill](benchmarks/reports/2026-12-15-reader-window.md)
slowed all four short jobs despite a 100% hit rate. [Nonblocking lookahead](benchmarks/reports/2026-12-15-reader-window.md#nonblocking-follow)
only hit the initial fill in an unpaced scan. With [audio preprocessing](benchmarks/reports/2026-12-15-reader-window.md#audio-feature-extraction)
all speculative reads hit, but setup outweighed GET savings.
[Concurrent preflight](benchmarks/reports/2026-12-15-reader-window.md#bounded-admission-reads)
reduced startup time. The [240-read scan](benchmarks/reports/2026-12-15-reader-window.md#longer-audio-scan)
still slowed down after setup. [Prewarming](benchmarks/reports/2026-12-15-reader-window.md#prewarmed-audio-scan)
cut GET time but increased total job time. Over [three epochs](benchmarks/reports/2026-12-15-reader-window.md#three-epochs-with-reuse)
read-through also hit every repeat and prewarming took 7% longer overall.
With [24 MiB of inputs in an 8 MiB cache](benchmarks/reports/2026-12-15-reader-window.md#working-set-larger-than-cache),
lookahead hit every read but still slowed jobs. [Hints after GET](benchmarks/reports/2026-12-15-reader-window.md#hint-after-body-collection)
reduced GET time but job results depended on order. [Skipping the first
and trailing fills](benchmarks/reports/2026-12-15-reader-window.md#known-end-without-an-initial-fill)
shortened three of four jobs. The [foreground comparison](benchmarks/reports/2026-12-15-reader-window.md#independent-foreground-requests)
failed the 5% p95 guard in one execution order. [Identical ordinary arms](benchmarks/reports/2026-12-15-reader-window.md#ordinary-versus-ordinary)
also moved by more than 5%. [Same-cluster windows](benchmarks/reports/2026-12-15-reader-window.md#same-cluster-ordinary-windows)
showed a PUT backlog. The [instrumented repeat](benchmarks/reports/2026-12-15-reader-window.md#dispatch-and-single-chunk-put-timing)
did not reproduce it. [Opening a generation](benchmarks/reports/2026-12-15-reader-window.md#opening-a-generation)
took 13.21 ms in the slowest PUT of a separate run. [The backlog recurred](benchmarks/reports/2026-12-15-reader-window.md#transaction-retries-during-a-write-backlog)
with no application transaction retries. [Database probes](benchmarks/reports/2026-12-15-reader-window.md#database-probes-during-foreground-puts)
covered all 16 PUT windows without a backlog. [Disk sampling](benchmarks/reports/2026-12-15-reader-window.md#database-host-disk-timing)
found a short append stall during elevated flush times. [A separate
virtual disk](benchmarks/reports/2026-12-15-reader-window.md#separate-virtual-disk)
did not prevent the backlog. Retain the foreground guard. [Capacity refusal
mid-scan](benchmarks/reports/2026-12-15-reader-window.md#mid-scan-capacity-refusal)
released the pool and preserved exact-version reads. [Shared readers](benchmarks/reports/2026-12-15-reader-window.md#shared-reader-recovery)
recovered after eviction with one credited insertion. [At 16 readers](benchmarks/reports/2026-12-15-reader-window.md#concurrent-readers-of-one-generation),
warm fill took 63.691 ms versus 9.407 ms for verification alone.
[Parallel verification](benchmarks/reports/2026-12-15-reader-window.md#parallel-verification-of-warm-placements)
reduced the observed warm median to 8.362 ms. [Sharing completed fills](benchmarks/reports/2026-12-15-reader-window.md#sharing-a-completed-cold-fill)
cut the observed cold median at width 16 to 15.407 ms. [Partially warm
multipart inputs](benchmarks/reports/2026-12-15-reader-window.md#partially-warm-multipart-fan-in)
filled only the missing chunks after overwrite. [Final-chunk refusal](benchmarks/reports/2026-12-15-reader-window.md#capacity-refusal-on-the-last-multipart-chunk)
recovered after eviction with only the missing eleven bytes charged on retry.
[Recorded PyTorch shuffle order](benchmarks/reports/2026-12-15-reader-window.md#recorded-pytorch-loader-order)
reduced median audio job time by 1.07%. [With foreground traffic](benchmarks/reports/2026-12-15-reader-window.md#recorded-shuffle-with-foreground-traffic)
the median gain was 0.07% and ordinary-first PUT p95 rose 9.83%.
Keep lookahead opt-in while ordinary-only latency remains unstable.
[Offsetting GETs](benchmarks/reports/2026-12-15-reader-window.md#offsetting-foreground-gets)
removed nearly all overlap with PUTs but did not stabilize p95.
[At 960 requests per arm](benchmarks/reports/2026-12-15-reader-window.md#longer-ordinary-controls-and-p95-sensitivity)
resampling ranges narrowed but ordinary GET p95 still varied by over 5% in three pairs.
[Interleaved short controls](benchmarks/reports/2026-12-15-reader-window.md#interleaving-short-ordinary-controls)
still exceeded ±5% twice each for GET and PUT, including a 95-PUT backlog.
[Bounded admission](benchmarks/reports/2026-12-15-reader-window.md#bounding-concurrent-admission)
now limits concurrent metadata preflights as well as admitted jobs.
With four slots, the 60 excess jobs in a 64-job burst made no transactions.
The [remote planner test](docs/rfcs/RFC-016-versioned-dataset-planning.md#paced-updates-at-the-manifest-limit)
preserved 10,000 requested versions at ten scheduled overwrites per second.
The [multipart comparison](docs/rfcs/RFC-016-versioned-dataset-planning.md#multipart-lookup-cost)
found equal capacity estimates but more transactions across part boundaries.
Measure longer histories and larger traversal budgets before raising limits (T4).
The [staging tests](docs/roadmap/tiering-implementation.md#t4t6-one-job-one-retained-input-set)
cover versioned reads after overwrite, capacity refusal and cancellation
during a shared retry (T5). The experimental
[`admin dataset-stage`](docs/guide/tiering.md#stage-or-verify-a-retained-dataset)
command now verifies a manifest or fills it under fresh controller
admission, stopping between chunks when either tier becomes throttled
or the selected cache group is excluded.
Operator cancellation at chunk boundaries reports the verified prefix;
rerunning the manifest reuses completed copies. `check_reason` now
distinguishes durable read, cache write and read-back failures, missing
copies and lost versions. Failed cleanup of several shards of one
partial copy now counts once. Node capacity refusals are distinct from
tier limits. A delayed orphan cleanup preserved a retried placement
after lost shard acknowledgements. A lost placement commit reply stops
the pass with `commit_unknown`; retry and late-commit
tests confirmed a single charge on FoundationDB.
Closing a cache group now conflicts with an in-flight placement commit,
preventing stale publication and its usage charge.
Concurrent admitted fills now recheck tier usage on conflict. A delayed
placement could not exceed the shared budget in the FoundationDB test.
Counter corruption during a shard write now reports `usage_unavailable`;
after restoring the recorded usage, the retry added only the missing 11 bytes.
Placement diagnostics now separate exhausted conflicts, store locks and
cluster changes. A switch to read-only during I/O prevented publication;
reconciliation reclaimed the unreferenced shard after recovery.
Read-through fills can still overshoot. With the updated check, fixed-rate
staging raised foreground GET p95 by 9.49% and 9.43% in opposite orders.
Grouping history reads for 256 interleaved versions of two keys reduced
binding transactions from 384 to 12 while preserving manifest order.
During a 2.93-second observed durable repair window, 18 foreground PUTs,
18 GETs and two full verifications of 96 versions completed. A separate
2.92-second repair window included 88 cold version fills and 19 PUTs
and GETs each. A bounded 8 MiB cache run reclaimed 114 MiB of 119 MiB
inserted. GET p95 exceeded the 5% regression limit in both orders, even
with optional entry pacing in a second run. A persistent signed HTTP
connection also missed the limit. At matched batch counts, metadata-only
planning also exceeded the GET limit without cache writes or evictions.
Against the same CLI with all inputs denied, full planning showed no
consistent GET regression, but one PUT comparison worsened by 26.85%.
At 60 MiB per run, neither 35 ms entry pacing nor one staging CLI worker
kept GET p95 within 5%. All 1,920 foreground pairs across four runs
matched and met their deadlines.
`--preflight-parallelism` now limits history and chunk traversals to
1–8 at a time. At 1, GET p95 rose 7.19% and 2.86%, but one PUT
comparison rose 14.14%. The default remains 8.
Combining the last copy and retained version check reduced a warm
two-version verification from 21 to 19 transactions. Deletion during
ordinary or multipart read-back stopped the pass at the affected entry.
Final verification now rejects a changed cluster incarnation even when
the same version and placement survive. A fresh backend verified all
262,156 bytes without reinsertion in the FoundationDB recovery fixture.
Before fetching a missing chunk, fill now checks for a concurrent
placement alongside usage and cluster state. A delayed fill verified
the winner's tail even with its own durable read path unavailable.
Repeating that check after durable reads prevented stale writes on
phase and group changes. Fixed fill missed 38 of 480 foreground
deadlines (20 slow pairs, 18 delayed starts); control missed none.
Multipart fill now checks the root binding through placement commit.
Deleting the root conflicted with delayed publication on FoundationDB.
The next fixed fill met all 480 deadlines but GET p95 still rose
31.84% and 8.04%.
Warm verification still exceeded the foreground latency limit.
Pairing verification batches reduced driver child CPU by 33.2% but
still missed the 5% gate. A fresh CLI recovered after SIGKILL with
no report, reusing the first 11 bytes and verifying 4,194,326 bytes.
Combining the map and first placement lookup reduced warm verification
from 19 to 17 transactions. Paired verification without external usage
probes met the latency gate on one VM but not consistently across runs.
The pass did not repeat in either phase order. Neither 10 nor 40 ms
entry pacing met the gate; even warm idle PUT p95 varied by +14.27%.
CLI output preceded observed exit by 16.5 ms on average. Grouping
24 rather than 16 warm entries reduced child CPU by 13.2%, but only
one of the two 24-entry runs met the foreground latency gate.
Combining first-target lookup with the root binding check reduced
warm verification to 15 transactions. Reverse-order GET still rose 12.78%.
On repeat the passing order reversed. Reducing CLI workers to one or
two did not pass; scheduled near-start pairs show higher mean GET time.
Short ordinary verify preflight reduced the same fixture to 13
transactions. Both orders still missed the gate at parallelism 8.
Four and eight millisecond pacing reduced near-start GET delay but
missed the gate. Offline replay reproduced 34 prior verdicts. After
interruption with stale admission, verify recovered the warm prefix
and fill added only the missing bytes once the controller recovered.
Combining non-final read-back checks with next-target lookup brought
the three-chunk fixture to 12 transactions. Median two-chunk verification
checks fell from 1.990 to 1.521 ms across 20 paired CLI runs.
Short verify execution reduced the same fixture to 10 transactions.
Single-chunk execution averaged 2.106 ms per entry, but foreground
GET p95 still rose by up to 13.89%.
Overlapping short-page reads brought mean execution to 2.005 ms,
but both orders still failed. Offline tail counts reproduced 39 trials;
23 of 39 failed GET comparisons already exceeded the allowance outside
the first 100 ms of scheduled commands.
Parallel short GET manifest scans reduced observed mean time to headers,
but neither order passed. Per-request PUT diagnostics found large
`begin_put` delays even in the idle-only control.
All 164 unprofiled intervals showed positive PUT correlation four
slots apart. Staging now distinguishes a missing descriptor on a live
version from a deletion followed by collection.
Loading map version, nodes and groups together reduced median backend
open from 10.934 to 9.702 ms. Combined outage and replacement recovery
passed, but neither foreground order met the gate.
Batching startup controls further reduced backend open in 20/20
pairs. Both orders still failed outside the initial 100 ms windows.
Overlapping the foreground bucket and recovery-state reads preserved
restore fencing. ABBA passed but BAAB failed for both GET and PUT.
Lowering verifier CPU priority failed both orders. Fill now preserves
its preflight retry across an unrelated map advance and heartbeat.
GET phase metrics showed the largest mean excess in manifest resolution
and request checks. Profiled BAAB missed 12 deadlines in idle controls.
Reading the routing version with short GET manifests cut the stable
request path from two metadata transactions to one. On a second virtual
disk, median interval GET p95 fell from 2.859 to 2.346 ms; neither
order met the relative gate.
Overlapping guarded pending-generation reads and PUT publication inputs
reduced median interval PUT p95 from 19.604 to 18.144 ms in the next
sample. Restore fencing passed on private FDB. Both orders still missed
the GET target; one comparison concentrated 9/10 slow GETs in one
position of the 500 ms schedule.
Idle controls showed that PUT lag-four correlation persisted at
124–126 ms spacing but weakened at 100 and 150 ms. The source of the
timing variation remains open.
Overlapping startup identity and admission reads shortened backend open
in 18/20 warm pairs. Both foreground orders passed once and both failed
on repetition; measured overlap did not fall.
Warm fill retries now use 10 rather than 16 transactions for two
versions and three chunks. All 20 paired retries shortened execution,
but only 13 shortened CLI wall time. Bucket loss after preflight is
reported as `version_gone`, including after same-name recreation.
Overlapping small GET header and range reads brought the median
interval GET p95 to 2.030 ms (previous two sets: 2.277 and 2.301 ms).
All 960 pairs met the deadline, but BAAB missed the GET target and
ABBA missed the PUT target.
Probing 24 distinct keys in three transactions instead of 24 reduced
transaction count but increased median binding time by 0.194 ms.
Staging therefore retains independent history walks for distinct keys.
Across 73 trials, all six with late pairs showed elevated peak disk
write time relative to on-time runs on the same device. Another 51
on-time trials still missed the p95 gate; disk stalls do not explain
the full variability.
Overlapping gateway PUT publication reads reduced mean commit time
from 3.670 to 3.517 ms across separate runs. All 960 pairs met the
deadline. ABBA passed, but BAAB missed both GET and PUT targets.
Final readback now reports a lost root version ahead of a concurrently
removed part placement.
In a 480-pair diagnostic, opening transaction commits accounted for
83.7% of `begin_put` time and most of its four-slot variation. All
pairs met the deadline. FDB reported low disk space, so further runs
on that device are paused. The diagnostic has no p95 verdict.
Local staging tests now cover collection during intermediate reads.
Reusing the execution map version reduced cold fill from 23 to 21
transaction attempts for two versions and three chunks on MemKv.
Repeated GETs for one bucket can now overlap the name and pointer
reads. Local tests cover bucket replacement during retry. On another
test host, median interval GET p95 fell from 2.093 to 1.985 ms, but
BAAB still missed the GET target and ABBA missed the PUT target.
Private FDB confirmed 21 cold and 10 warm attempts, and the combined
repair and admission outage passed with the new GET lookup.
Four diagnostic runs separated setup from foreground disk samples.
Even without verification, spacing phase starts exactly 16 seconds
apart left a 16.38% PUT p95 difference between two controls.
Two more profiles showed no gateway metadata retries in 5,224
attempts. A fill now checks the pinned version before reporting
an impaired source read; private FDB distinguished collection from
an outage of live shards.
Sizing the initial PUT buffer to short bodies passed BAAB but missed
ABBA on PUT (+7.89% and +6.36%); all 960 pairs met their deadlines.
PUT and protected cache writes now share immutable shard payloads
where padding permits. Private FDB also confirmed `version_gone` when
the multipart root vanished and the target was sealed during a write.
On the same disk, the shared build reduced mean foreground encoding
from 2.934 to 1.325 µs. ABBA passed; BAAB missed with a burst of slow
PUTs, 15 of 16 above 40 ms outside the verification commands.
GET now defers cache frame assembly to population and repair workers.
For 4 MiB misses rejected by the size cutoff, local median GET time
fell from 3.166 to 2.934 ms across four alternating pairs.
On a separate filesystem, all 1,920 signed pairs met deadlines but
neither build passed either order. The deferred build missed on BAAB
PUT (+34.48%) and ABBA GET (+5.87%).
Two private metadata-only controls reproduced variable opening commit
waits without staging. Across 960 updates, opening p95 was 5.188–5.816 ms
at 125 ms intervals and 2.010–2.914 ms at 100 ms. The gate stays at 125 ms.
Malformed tail placements now report the retained version's status at
both the chunk transition and final read-back, including after deletion.
Single-frame PUT chunks now reuse input bytes. Four signed comparisons
missed acceptance: the new BAAB met the ratios but had five late control
pairs, and ABBA missed on both operations. `--verify-tails` now reports
the per-order deadline and p95 decision together.
For current GETs directly after short PUTs, overlapping the predicted
generation reads with pointer validation reduced median interval GET
p95 from 1.965 to 1.735 ms. All 1,920 pairs met their deadlines, but
neither order met the 5% limits.
Cold fills now diagnose malformed placements on the first read-back.
Range GET and copy match ordered cache placements in one pass per
generation, including sparse multipart inputs.
Dropped GET bodies now cancel stalled shard reads. Direct single-chunk
delivery passed recovery, but both foreground orders missed the limits.
Over-budget ordinary manifests fail before chunk traversal. A rolling
preflight experiment was slower and was withdrawn. Reader accounting
now includes a final valid prefix received during a failed step.
Cancelled shard reads release their priority over background fills.
Replicated staging verifies unpadded copies directly across RPC frames.
Read-back reports metadata locks at both intermediate and final checks.
Preflight identifies locks during version lookup and distinguishes
inconsistent retained records from a lost version on retry.
In-process fill restarts recheck every binding before resetting progress
or allowing writes, including when switching from verification.
The queue accounting build initially met all 960 foreground deadlines
but missed the first BAAB PUT comparison (+6.93%). In a later comparison
it missed three deadlines without staging. Direct placement of short
PUTs did not improve Linux PUT p95 consistently and was withdrawn.
Separate append commit timing showed about 79% of append time inside
transaction commits. All 960 pairs met deadlines, but PUT p95 rose
15.17% in the first BAAB and 5.48% in the second ABBA comparison.
Reusing the chunk checksum for identical replicas reduced local CPU
work. ABBA passed, but BAAB missed both GET comparisons and first PUT
p95 reached 67.443 ms. All 960 pairs met deadlines.
Concurrent compatibility reads cut lookup p95 by 10.8% in isolation.
Both foreground orders still failed: seven of eight PUT/GET comparisons
exceeded 5%, despite all 960 pairs meeting deadlines.
Filtering write groups before sorting reduced local selection cost.
ABBA passed, but BAAB missed three deadlines without staging. Its
slow controls prevent treating the lower relative PUT p95 as a win.
For explicit current versions the one-shot hint cut manifest lookup
p95 from 721 to 618 µs. The unversioned comparison passed GET but
missed three PUT comparisons and 14 deadlines. Capacity warnings
stopped additional private runs on the test volume.
For a historical GET with 256 versions, local manifest lookup p95 for
the oldest version fell from 36.125 to 19.167 µs. Two-version results
were mixed. The foreground gate remains open.
Staging now detects extra metadata rows at full page boundaries.
For ordinary 64-chunk versions, preflight and execution each fetch
their own records and binding in one transaction instead of two.
With only the last of 64 chunks cached, local staging record lookup
p95 fell from 12.980 to 8.229 µs and explicit GET manifest lookup
from 9.625 to 8.542 µs. Single-chunk results were mixed in that test.
Reusing the scan prefix in a separate uncached, single-chunk test
reduced local manifest p95 after a PUT hint from 2.105 to 1.896 µs
for current GET and 2.042 to 1.917 µs for explicit GET. Continuing
full scans from the last key then reduced 65-chunk explicit GET
from 8.501 to 6.063 µs. Results at 64 chunks were mixed.
With all 64 chunks cached, reusing the placement key prefix reduced
local staging record lookup p95 from 12.583 to 10.521 µs and explicit
GET manifest lookup from 12.188 to 10.209 µs.
Exact comparison of freshly read version bytes reduced local binding
recheck p95 from 459 to 417 ns for one cached chunk. End-to-end
metadata lookup results were mixed at four and 64 chunks.
Reusing both scan prefixes and sizing the descriptor buffer then cut
four-chunk staging preflight p95 from 1.854 to 1.500 µs and record
lookup from 2.084 to 1.750 µs in the same local workload.
GET now reuses the placement scan prefix even for sparse results.
With two cached chunks, local current GET manifest p95 after a PUT
hint fell from 2.042 to 1.917 µs. Uncached one-chunk results were mixed.
Multipart GET, copy and staging now check that each selected part
belongs to the original upload, even after an overwrite of the same key.
GET, HEAD and copy also check that the committed root belongs to the
requested bucket and key, including on a read-after-write hint hit.
Overwrites and deletes check ownership before retiring a root. Part
cleanup rejects references to another upload of the same key. Moving
the old header instead of cloning it cut local unversioned overwrite
p95 from 8.271 to 7.771 µs with 16 user metadata entries.
PUT and part creation now prevent a delayed opening transaction from
reverting a published generation to pending. With bounded record buffer
allocation, local versioned PUT metadata p95 fell from 6.646 to 6.375 µs;
the unversioned median was unchanged.
Delayed multipart creation can no longer reopen an upload after
completion or abort. The retained version passed staging preflight
and read back intact after garbage collection.
Multipart completion now matches sealed and requested parts in one
ordered pass. Local metadata p95 for 512 listed parts fell from
270.396 to 203.730 µs.
Staging now distinguishes an unreadable version binding from a
confirmed deletion. After recovery, verify the original manifest
before filling gaps.
The Linux retest after filesystem expansion had no capacity warnings,
but BAAB missed the GET limit (+5.13%) and ABBA missed the PUT limit
with seven late pairs. Without verification, PUT p95 still moved by
18.00%. Investigate foreground variability before controller automation (T6).
After multipart cleanup hardening, all 2,880 scheduled pairs on two
filesystems met their deadlines. Only the root filesystem's ABBA run
passed both p95 limits; neither filesystem passed in both orders.
With the single-shard read change, only data ABBA passed. All 1,920
formal pairs met their deadlines, but five of 960 control-only pairs
missed. The foreground gate remains open.
After migration hardening all 2,880 pairs met their deadlines, but
neither order passed on either filesystem. The largest active GET
and PUT p95 increases were 17.41% and 9.51%. GET tails clustered
during command execution, but that overlap did not explain all misses.
After moving validated manifest rows into GET and copy streams, all
2,880 pairs again met their deadlines. Neither order passed on either
filesystem. Active GET and PUT p95 rose by up to 9.30% and 16.59%;
even the control-only PUT comparison moved by up to 25.57%.

For [Phase 4.2](docs/roadmap/phase-4.md#phase-42--scale-out-and-capacity-efficiency),
measure how throughput changes as gateways and storage nodes are added
on dedicated hosts. Use small-object space measurements to decide whether
packing is worth its complexity. Long-duration operation and physical
power-loss recovery remain separate validation goals.

## Native tiering for everyday S3 workloads

An application should be able to keep using the same bucket and keys as
access patterns change. Consider two different reasons to use fast storage:

- **A release attracts a burst of downloads.** Keep the durable copy on
  capacity-oriented disks and serve repeat reads from a fast cache. When
  demand moves to the next release, reuse the cache space.
- **Recent build artifacts are busy for weeks, then rarely read.** Move
  their durable data to a lower-cost tier as they cool. If an old branch
  becomes active again, promote the data without rewriting application URLs.

Both use ordinary S3 requests. The cluster operator configures the tiers;
applications need no scheduler or dataset manifest. The [object lifecycle
guide](docs/architecture/object-lifecycle.md) explains what works today
and when the cost of copying data may outweigh the benefit.

We want operators to be able to tell **which data benefits from fast
storage and at what cost**. Compare tail latency, durable-tier reads,
fast-tier occupancy and bytes moved against a single-tier baseline.
Check that background transfers leave room for foreground I/O and repair.

## Why dataset-aware tiering?

**AI/ML training is our first target for planned placement.** A training
job often knows tomorrow's inputs today. A read-through cache
learns what the job needs only after the first read. We want operators to
use that advance notice to put the right data on fast storage before
allocating GPUs, then free the space for the next job.

The [architecture](docs/architecture/overview.md) already separates
durable placement from disposable cache copies. Staging a dataset should
change how quickly a job can read its inputs, never which bytes it reads
or how well the source is protected. Ordinary S3 clients should continue
to work without a scheduler.

## Dataset-aware tiering milestones

| Milestone | What we want to demonstrate |
| --- | --- |
| 1. Measure training I/O | Identify where jobs wait for data, from the first batch through repeated epochs. |
| 2. Stage one dataset | Prepare a fixed set of object versions, inspect readiness and release the cache after training. |
| 3. Share fast storage | Let concurrent jobs reuse common inputs without one job evicting another's reserved data. |
| 4. Go beyond cache capacity | Prefetch upcoming shards and release consumed ones as training progresses. |

The test is whether jobs spend less time waiting for data **at the same
storage cost**. Count preparation time as well as training time, and
measure the impact on other S3 clients.

## Engineering plans and evidence

- [Implementation order, dependencies and tests](docs/roadmap/tiering-implementation.md)
- [Dataset-aware tiering: use case and completion criteria](docs/roadmap/dataset-aware-tiering.md)
- [Engineering roadmap and phase records](docs/roadmap/README.md)
- [Verification reports](docs/verification/README.md) and [known limitations](docs/guide/known-limitations.md)
