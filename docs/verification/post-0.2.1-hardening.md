# Post-0.2.1 hardening, part B: functional checks on a private cluster

## Summary (post-0.2.1 hardening, parts A, B and C)

Work on main after the published 0.2.1, from base B
`34ebcc300c9cbc29c35e1d5d007f82979ef46d7c` to the final main F (this
record's merge; main at the time of writing: `194f6482`). Nothing here
changes the published 0.2.1, its tag or its archive, and no schema,
protocol, record, segment or S3 behaviour changed. Part C is a plan
only: no R-110 run, rehearsal or calibration load was made. 0.2.1 stays
experimental and R-110 stays open.

| Item | PR | Merge | What |
| --- | --- | --- | --- |
| C plan | [#85](https://github.com/akam1o/arca-lake/pull/85) | `6285441b` | [next R-110 campaign plan](r110-next-plan.md), for approval, not run |
| B plan | [#86](https://github.com/akam1o/arca-lake/pull/86) | `d321fc92` | this document's plan for B1–B3 |
| B driver | [#87](https://github.com/akam1o/arca-lake/pull/87) | `941752c0` | `hardening-b.py`, a private TLS proxy, the client, local tests |
| Evict fence fix | [#90](https://github.com/akam1o/arca-lake/pull/90) | `2e95976d` | product: an evict pass does nothing until this process's delete fence is open |
| B1 plan note | [#91](https://github.com/akam1o/arca-lake/pull/91) | `3b426033` | the plan's B1 note on #90 |
| B driver fix | [#92](https://github.com/akam1o/arca-lake/pull/92) | `d13cdc66` | HOST_C's cluster file and the bucket name (after attempt `b1-1`) |
| B driver fix | [#93](https://github.com/akam1o/arca-lake/pull/93) | `055ee4b8` | the controller cases start from a fenced first evict pass (after `b1-2`) |
| B results | [#94](https://github.com/akam1o/arca-lake/pull/94) | `effd447f` | the Results below; B2 stores its per-generation table |
| A1 | [#88](https://github.com/akam1o/arca-lake/pull/88) | `6aaf39c7` | R-110 tooling: a lost or stuck baseline probe stops the run, never Passed |
| A2 | [#89](https://github.com/akam1o/arca-lake/pull/89) | `194f6482` | R-110 tooling: a churn cut short is never a completed stage 6 |

**Reviews.** Every PR #85–#94 had an independent review by
separate-context reviewer agents (not cross-model) before merge; none
was reviewed only after merge. Every High and Medium finding was fixed
in the PR. The review texts are in the coordinator's private records. A
summary of the review fixes appears in the PR itself for #88 and #89
(comments) and #90 (a comment and its description); #93's description
names one review nit only; no review summary appears in #85, #86, #87,
#91, #92 or #94.

**CI** (push runs on main, workflow CI): `6285441b` success; `d321fc92`
cancelled (superseded by the next push; its successor `941752c0`
success); `941752c0` success; `2e95976d` success; `d13cdc66` cancelled
(superseded; its successor `3b426033` success); `3b426033` success;
`055ee4b8` success; `6aaf39c7` cancelled (superseded; its successor
`effd447f` success, which contains it); `effd447f` success; `194f6482`
success (run 46456638812). F's own run is recorded with this PR.

### A1: a lost baseline probe (#88; tooling only)

- **Cause:** the thread behind `Load.start_probe` caught only `Stopped`,
  `LiveLimit` and `LedgerFailure`; any other exception ended it
  silently, and the run went on without the baseline GET probe that the
  R-110 plan (§6.2) requires, with nothing recorded.
- **Change:** any other end of the probe (an exception, or no answered
  tick for 3 intervals: `stuck`) stops the run as a tool failure
  (`load-error`, source `baseline-probe`; Inconclusive). The probe's
  state (`ended`, `run-stopped`, `probe-rule`, `failed`, `stuck`), its
  GETs and its longest gap on the monotonic clock are recorded; the
  judge never passes a marked timeline whose probe did not end normally
  or whose gap is missing. After review: one of the 4 concurrency slots
  is reserved for the probe while it runs, and (from #89's CI) a
  reserved permit takes the next rate token first. Both change the test
  conditions of future runs (0.2.0 plan §8, 2026-11-30).
- **Tests, fail before (B with the new tests) and pass after:**
  `test_load.BaselineProbeLoss` (failures 2, errors 2: `None !=
  'load-error'`, the load went on); `test_integration.BaselineProbeLost`
  with a real driver and `load.py` process (the load never exited);
  `test_driver` judge (`'Passed' != 'Inconclusive'`). **Positive
  controls:** a normal end records `ended` and the judge passes; a
  worker still takes the burst when no probe waits. **Negative
  controls:** mutation entries for each rule, all detected after the
  review fixes. Full tooling suite on Linux OK; on macOS only the two
  known `FinalStops` tests fail, as on main.

### A2: a churn cut short (#89; tooling only)

- **Cause:** stage 6's `churn` caught `LiveLimit` with `Stopped` and
  broke out; `Run.s6` set `completed` from the deadline and the stop
  only, so a churn cut by the live-set limit counted as completed and
  C3b and C4 could be judged on it.
- **Change:** the churn records its end (`schedule-done`, `stopped`,
  `stage-deadline`, `live-limit`) and its plan; stage 6 is completed
  only for `schedule-done` with at least 90 % of the planned iterations
  (`judge.churn_floor`, exact arithmetic), no error and the plan
  matching the configuration (a `stopped`, `stage-deadline` or
  `live-limit` end, an unknown end or an error is never completed); a
  `live-limit` end stops the run as a limit (Inconclusive). The churn runs on a fixed schedule. The judge
  keeps C3b and C4 Inconclusive otherwise. The per-600 s-window floor
  is T8 of the next plan, not implemented.
- **Tests, fail before and pass after:** `test_load.ChurnEnd` (`KeyError:
  'end_reason'`); `test_driver -k churn` (failures 7, errors 2: stage 6
  completed for a live-limit end, an unknown end, an error, a short
  schedule, 0 iterations, `stopped`); `test_integration.ChurnCutShort` with a real
  load (completed before; a `live-limit` stop and C3b/C4 Inconclusive
  after); the floor tests (4,000 and 4,859 iterations completed before).
  **Positive controls:** a schedule-done churn, a real 2 s churn, and
  4,860 and 5,262 iterations are completed. **Negative controls:** all
  A2 mutation entries detected. Runs 1–3 of 0.2.0 are not re-judged.

### The evict fence fix (#90; product)

Found while preparing B1. A new controller leader's evict passes ran
before its delete fence (ADR-0023) was open and removed cache
placements whose copies they could not delete (unreferenced cache
copies; no data at risk). An evict pass now does nothing until this
process's own delete fence is open (it counts
`arca_controller_evict_fenced_passes_total` and keeps the usage gauges
current). `evict_fence::a_leader_evicts_only_once_its_delete_fence_is_open`
fails before (`(evicted, refused) = (2, 2)`, expected `(0, 0)`) and
passes after; its phase 2 is the positive control (a leader with an
open fence evicts and deletes every copy). E1–E3 in
[after 0.2.0](../release/after-0.2.0.md#follow-ups-after-021) record
the windows it leaves.

### B: functional checks on a private cluster (results below)

- **Binary:** a release build of main `2e95976d` (#90 included), sha256
  `764e9c5dd1392ab9d33d189d6edd6f11eecb85620af5af3c3522795cfc8d6401`,
  **not the published 0.2.1** (it prints `arca-lake 0.2.1`, the
  workspace version at that commit).
- **Results:** B1 cleanup counters through real paths: `b1-3` PASS,
  every case (G1–G3, C1–C3), after two attempts that failed on driver
  causes (`b1-1`, `b1-2`; fixed by #92 and #93). B2 durable tier moves:
  `b2-1` PASS (every chunk in its predicted group, content unchanged).
  B3 repair-error redaction classes: `b3-1` PASS for M1–M9, M10
  recorded (the documented limits).
- **Live, synthetic, not exercised:** the processes, cleanup paths,
  fence refusals, transport failures, tier moves and repairs were live;
  B3's error messages were synthetic (a private TLS proxy); `admin
  integrity status` for B3's values and B2's stored per-generation table
  were not exercised (the driver stores the table from now on). See
  "What was live, synthetic, not exercised".
- **Evidence:** raw evidence is kept in the operator's private store, one
  directory per attempt with a manifest and SHA-256 sums; this record
  cites it without paths or host names.


Plan for additional functional checks beyond the 0.2.1 evidence. In the
0.2.1 three-host validation:

- F4 was checked for presence only;
- F1 was not exercised;
- F2 saw one message class (a transport error with no identifier).

This plan, with its conditions, increments, stop rules and envelope, is
fixed before any run, on base `34ebcc30` (origin/main, 2026-11-30). Any
change after the first run is recorded in the Results with its reason, and
every attempt is recorded, failed or aborted ones included. Nothing is
retried to pass.

Scenarios:

| Scenario | What it checks | Fix it follows up |
| --- | --- | --- |
| **B1** | the cleanup counters through real gateway and controller cleanup paths | F4 |
| **B2** | durable tier moves: count, target group, content, the move's phases | F1 |
| **B3** | repair-error redaction for the identifier classes F2 added | F2 |

Driver: `benchmarks/linux/hardening-b.py` (separate PR), with local tests.
It reuses the three-host driver's plumbing: private FoundationDB, the
`arca-lake tls` PKI, the SigV4 client and evidence sanitizing.

## Binary under test

A plain release build, `cargo build --release --locked -p arca-lake
--features fdb`. It is the main commit current when the hosts are
assigned: base `34ebcc30`, or the merge commit of this plan or the driver
if main moved; no product change is expected in between. It is built on
HOST_B by the driver's `build` command, which writes a build record (record
kind `rehearsal-build`: source commit, binary SHA-256, rustc). The record
is copied with the binary and kept in the evidence. It is **not** the
published 0.2.1 archive; the report names the commit and the binary
SHA-256. The target directory is removed after the build.

## Hosts and layout

The three hosts are VMs on one virtualisation host: three operating
systems, not three physical failure domains. No scenario uses power loss,
whole-host loss, network changes or partitions.

- **HOST_A is not used.** Its data file system has about 11 GB free, below
  the floor of max(10 GiB, 20 %) plus any test data; its root file system
  is never written.
- **HOST_B**, run area `/mnt/arca-fdb/v022h-v3h/`: private `fdbserver` (one
  process, own port, TLS), controller `ctl-1`, storage nodes `h0`, `h1`,
  `c0`, `c1`, `k0`.
- **HOST_C**, run area `~/r110-dev/v022h-v3h/` on the root file system, as
  the rules require for HOST_C: controller `ctl-2`, nodes `h2`, `c2`, `c3`,
  gateway `gw`, the S3 client, and for B3 the private proxy.
- **One trust domain, one test CA.** Mutual TLS for node RPCs and TLS to
  FoundationDB, as in the 0.2.x validation. S3 requests are SigV4-signed
  with one credentials file.
- **Labels** `node=<name>` and `device_class=hot|cold|nvme`; every group
  uses `--failure-domain node`. Two VMs cannot be two failure domains, so
  none is claimed.
- **Durable groups:**
  - tier `default`: `create-groups --tier default --device-class hot
    --count 1 --k 2 --m 1 --small-threshold 0`, one group on `h0`, `h1`,
    `h2`;
  - tier `cold`: `--tier cold --device-class cold --count 2 --small-threshold
    0`, two groups over `c0`–`c3`;
  - the gateway writes tier `default` with `--chunk-bytes 1048576
    --small-threshold 0`, so every object is EC 2+1 in 1 MiB chunks.
- **Cache (B1 only):** `create-cache-groups --tier fast --device-class nvme
  --protection none --failure-domain node` gives one raw group on `k0`.
  Gateway and controllers get `--cache-tier fast --cache-capacity-bytes
  4718592` (4.5 MiB) `--cache-admit-after-misses 1`.
- **Nodes:** `--capacity-bytes 1GiB`, `--segment-max-bytes 64MiB`,
  `--reclaim-retention-secs 86400` (the default, written out); in B1 also
  `--fence-lease-secs 300` (B1 § Sequencing).
  Controllers: `--failure-domain node --unhealthy-after-secs 600
  --health-interval-secs 5 --reconcile-interval-secs 30
  --min-orphan-age-secs 60 --scrub-interval-secs 0`, with scenario flags
  below (B1's controller cases: `--health-interval-secs 60`).

## Envelope (each of B1, B2, B3)

| Limit | Value |
| --- | --- |
| Wall time per scenario | ≤ 30 min (the driver aborts at 30 min and records the step reached) |
| Load-starting attempts | ≤ 3 per scenario; failed ones count; all of B ≤ 3 h of load. A ledger on the operator's machine (`~/r110-runs/hardening-b-attempts.json`) records each attempt after the preflight and before any process or load starts; the driver refuses a fourth (recorded NOT RUN, nothing started) |
| Live objects per attempt | ≤ 1,000 (B1: 8, B2: 24, B3: 12) |
| HTTP attempts per attempt, retries included | ≤ 20,000 (counted by the client; a hard stop) |
| Logical writes per attempt | ≤ 512 MiB (B1 8 MiB, B2 32 MiB, B3 12 MiB; the client's put budget is set to 512) |
| Request rate | ≤ 20 req/s (client throttle) |
| Concurrency | 4 |
| Test data + private FoundationDB + logs | ≤ 10 GiB per host |
| Free space | on every file system used, ≥ max(10 GiB, 20 % of the file system), checked before each attempt and every 60 s during it |

Only one load scenario runs on the hosts at a time.

**Stop conditions, any scenario:**
- a free-space floor is crossed;
- the envelope's time, attempt or write limit is reached;
- a host's boot id changes;
- a process this run did not start appears in the run area. Checked every
  60 s on both hosts: every process whose command line names the run
  directory must be one of the run's pid files (pid and start time,
  `/proc/<pid>/stat` field 22) or a command of this driver (an
  environment marker with the run id, set on every remote command). The
  run's own processes (nodes, controllers, gateway, FoundationDB, proxy)
  are started with `env -u` of that marker: only their pid file makes them
  known, so one left over after a failed stop and a restart (its pid file
  rewritten) is an unknown process. A stop that leaves the process running
  after SIGKILL is an error of the step;
- an assertion of the running sub-case fails: the scenario stops there,
  its later sub-cases are NOT RUN, and the evidence is kept.

**Teardown:** stop every process by pid file; a process is signalled only
when its pid, its start time (recorded in the pid file at start) and a
command line naming the run directory all match (also for every stop and
restart during a scenario). Confirm none is left, copy the logs and remove
the run directory, as the three-host driver does. The build output is removed
after the build.

## B1: cleanup counters through real cleanup paths

### Reach path

- **Counters:**
  - gateway `arca_gateway_cache_cleanup_refused_total` and
    `_failed_total` (`crates/cli/src/main.rs:5683-5686`);
  - controller `arca_controller_cleanup_refused_total` and
    `_failed_total` (`crates/controller/src/metrics.rs:1057-1063`);
  - both from the node pool's `RpcStats` through `note_cleanup_error`
    (`crates/protocol/src/client.rs:918-937`).
- **What counts:** a cleanup delete that fails. `FAILED_PRECONDITION` and
  `PERMISSION_DENIED` count as refused, any other code as failed.
  `NOT_FOUND` and `ABORTED` (the copy changed) count as neither.
- **Where cleanup deletes happen:**
  - `tiering::cache::delete_copy` (`crates/tiering/src/cache.rs:236-283`);
  - the partial-copy cleanup of a failed write, `delete_written`
    (`crates/tiering/src/durable.rs:441-462`).
  - A successful delete increments nothing.
- **Gateway, population over capacity:**
  - a population writes the copy, then the metadata insert finds the tier
    over `--cache-capacity-bytes` and deletes it again
    (`cache.rs:190-208`);
  - the gateway counts `arca_gateway_cache_admission_rejected_capacity_total`
    (`crates/gateway/src/cluster/read.rs:1027-1032`);
  - the gateway has no high-watermark check before populating
    (`read.rs:934-1009`).
- **Gateway, invalidation:** a cached read that fails (node error,
  unreadable, corrupt) falls back to the durable tier and invalidates the
  copy, deleting its shards (`read.rs:807-819`, `838-859`,
  `cache.rs:406-430`). It counts
  `arca_gateway_cache_fallback_node_total`.
- **Controller, eviction:** the leader's evict pass runs every
  `--evict-interval-secs` (`crates/controller/src/process.rs:730-749`,
  `3541-3577`). It removes LRU placements above the high watermark down to
  the low one and deletes their copies (`cache.rs:459-520`). It reports
  `evicted` and `delete_failures` in the log line `evict pass` and counts
  `arca_controller_cache_evicted_total`. Watermarks are process flags, so
  a crossing is produced by restarting the controllers with a lower
  `--cache-high-watermark`.
- **The cache group** is chosen by a hash of the chunk id among the tier's
  cache groups (`cache.rs:103-120`). There is one group on `k0`, so every
  copy lives on `k0`.

### Fault mechanisms

All are existing product features or private test processes:

- **Fence closed:** `admin delete-fence close --reason … --yes`, an
  existing operator command (ADR-0023), released afterwards with `admin
  delete-fence release`. Fencing is not removed or weakened; it is used as
  designed. Who refuses depends on who has learned of the close:
  - the command records a closed generation and pushes it to every node,
    exiting 0 only once every node acknowledged
    (`crates/cli/src/main.rs:2809-2814`). From then on a node refuses
    deletes with `FAILED_PRECONDITION "delete fence: node holds generation
    …"` and counts `arca_node_delete_fence_refusals_total`
    (`crates/storage-node/src/service.rs:517-549`);
  - the gateway re-reads the record every 2 s
    (`crates/gateway/src/cluster/backend.rs:276, 1124-1129`) and drops its
    own fence. A delete without one is refused inside the process with
    `FAILED_PRECONDITION "delete fence closed in this process: no delete is
    sent"` (`crates/protocol/src/client.rs:1612-1617`): nothing reaches a
    node;
  - the controller leader sets its own fence only in its health pass
    (`crates/controller/src/process.rs:1534`), so it learns of the close at
    its next health pass. Until then its deletes reach the nodes.
- **Transport failure:** the test's own `k0` process is stopped (SIGTERM),
  so deletes get `UNAVAILABLE` (connection refused). It is started again
  afterwards.

**Which path each case reaches:**

| Case | Path |
| --- | --- |
| G1 | the delete reaches `k0` and succeeds |
| G2 | local refusal in the gateway (its fence closed); nothing reaches `k0` |
| G3 | the delete is sent to the stopped `k0`: transport error |
| C1 | the deletes reach `k0` and succeed |
| C2 | the deletes reach `k0`, which refuses them: `k0`'s fence is closed, the leader's still open (no health pass between the close and the end of the evict pass) |
| C3 | the deletes are sent to the stopped `k0`: transport error |

### Sub-cases

| Sub-case | Setup | Event | Expected (from the code) |
| --- | --- | --- | --- |
| G1 gateway normal | controllers at `--cache-high-watermark 1.0 --cache-low-watermark 0.5` (they never evict); GET o1–o4 (4 copies, 4 MiB of 4.5) | GET o5: populated, then rejected over capacity, its copy deleted | `admission_rejected_capacity` +1; gateway refused +0, failed +0; no `cache copy not deleted` warning; the tier's recorded usage (`admin cache-usage`) unchanged; `k0`'s index entries recorded, not judged (a delete retires the record for the reclaim retention, so the count does not drop) |
| G2 gateway refused (local) | fence closed (`k0` reports it closed), then 10 s (5 gateway refreshes) | GET o6: rejected over capacity, delete refused in the gateway | gateway refused +1, failed +0; `admission_rejected_capacity` +1; one `cache copy not deleted` warning with `delete fence closed in this process`; `k0`'s fence refusals +0 (nothing reached it). Then release |
| G3 gateway transport | `k0` stopped | GET o1 (cached): read fails, falls back, invalidates, delete fails | GET 200 with o1's exact bytes; `fallback_node` +1; gateway failed +1, refused +0. Then start `k0` |
| C1 controller normal | Sequencing below; no fault | the second evict pass | leader `evict pass` lines: evicted ≥ 1, `delete_failures` 0, no `cache copy not deleted` warning; leader refused 0, failed 0; follower 0, 0 |
| C2 controller refused (node) | Sequencing below; fault: `delete-fence close` | the second evict pass | leader refused = Σ `delete_failures` (≥ 1), failed 0; one warning per failure, each with `delete fence: node holds generation` and none with `closed in this process`; `k0`'s fence refusals + Σ `delete_failures`; the leader's health pass count unchanged from the fault to the end of the pass; follower 0, 0. Then release (the fence open on every node again) |
| C3 controller transport | Sequencing below; fault: `k0` stopped | the second evict pass | leader failed = Σ `delete_failures` (≥ 1), refused 0; one warning per failure; follower 0, 0. Then start `k0` |

### Sequencing of the controller cases

A new leader holds no fence of its own until a whole round of node reports
in its term, then opens a new generation in its next health pass
(`crates/metadata/src/ops/delete_fence.rs:380-395`,
`process.rs:1534, 1893`); its evict scheduler starts with its other leader
tasks (`process.rs:580-...`, `730-749`), and the scheduler runs a pass at
once. At the base commit, an evict pass right after the restart with the
cache over the watermark removed its placements and then had every delete
refused locally; since #90 (below) such a pass evicts nothing. Either way
the judged pass must run with the leader's fence open. So each case:

1. **Before:** the previous controllers evicted nothing since the
   previous case's end (its sample taken after its read-back and
   recovery): the same processes; for a C case's controllers their evict
   pass count unchanged; for the setup's (watermark 1.0, evict every 5 s,
   unable to evict) evicted copies and cleanup counters unchanged.
   Otherwise the case FAILs as a sequencing error, named. The record's
   fence generation is read; the controllers are stopped (how is recorded:
   SIGTERM, or SIGKILL after 30 s); the cache's copies are read with no
   controller running.
2. **Restart** both controllers with `--cache-high-watermark 0.5
   --cache-low-watermark 0.25 --evict-interval-secs 150
   --health-interval-secs 60`; the nodes run `--fence-lease-secs 300`
   (B1 only), so a 60 s health interval never lets their rejoin lease
   lapse. The new leader is a lease holder other than the stopped one
   (`admin status` names `<id>@<instance>`), waited for up to 60 s, or
   90 s when a stop needed SIGKILL (that leader's lease, 10 s, stays in
   the record until it runs out); only then does the wait for the first
   evict pass start. Every other leader task that may send a delete or a reclaim to
   `k0` (a node counts both as fence refusals,
   `crates/storage-node/src/service.rs:1062, 1168`) gets a 600 s
   interval, so it runs only at the leader's start: `gc`, `reconcile`,
   `reclaim`, `repair`, `rebalance`, `tiering`, `stripe-repair`
   (`--<task>-interval-secs 600`). Not quieted: `health` and `scrub` (no
   delete; scrub is off) and `recovery`, which returns at once unless the
   cluster is Restoring or VerificationPending
   (`crates/controller/src/recovery.rs:85-90`).
3. **The first evict pass** (at the leader's start) deletes nothing, the
   leader's cleanup counters 0, in one of two ways: the cache was below
   the watermark (at most 2 copies; any build), or the pass was fenced
   (#90: `arca_controller_evict_fenced_passes_total` ≥ 1 and no copy
   gone). Otherwise the case FAILs. Every case's read-back GETs all 8
   objects, and each uncached GET populates the cache, so the cache is
   back at capacity (4 copies) before each controller case and the
   fenced form is the usual one (found in b1-2, below). Its end is
   observed from `arca_controller_passes_total{task="evict"}` and
   `arca_controller_pass_running_since_seconds{task="evict"}`
   (`crates/controller/src/metrics.rs:762-793`), polled every 0.5 s; the
   second pass is due 150 s later.
4. **Refill** through the gateway to 4 copies; a key whose population is
   rejected over capacity is passed over at once (the outcome per key is
   recorded).
5. **Fault slot:** at each health pass end
   (`arca_controller_passes_total{task="health"}`), the fault is applied
   when the second evict pass is ≥ 20 s away and the next health pass
   comes ≥ 10 s after it, and when the leader's fence is open: the
   leader's `arca_controller_delete_fence_open` 1 with a generation above
   the one read in step 1, and `k0`'s `arca_node_delete_fence_generation`
   equal to it and `arca_node_delete_fence_open` 1. With health passes at
   0, 60, 120 s and evict passes at 0, 150 s, that is the health pass at
   120 s. If no slot is left before the evict pass, the case FAILs
   (driver sequencing), recorded as such.
6. **The second evict pass** is judged (its `evict pass` line, the
   leader's counters, the warnings in its log since the restart). The
   leader's pass counts of every task are read at the fault and at the
   end of the pass; the tasks with a pass in that window are recorded.
   Every task of the list in step 2 must also show
   `arca_controller_pass_running_since_seconds` 0 at both reads (no pass
   running: a first pass still running would not show in the counts);
   otherwise the case FAILs, the task named.

**C2's attribution of `k0`'s refusals.** Cache reconciliation keeps a copy
whose delete `k0` refused without a log line or a counter
(`crates/tiering/src/cache.rs:589-591` at `2e95976d`), so an extra refusal could not be
attributed afterwards. C2 therefore passes only when no task of the list
in step 2 had a pass in the window and `k0`'s fence refusals in the window
equal Σ `delete_failures` exactly; any other difference is a FAIL,
recorded with the tasks that ran.

**The evict scheduler's fence check (#90, merged at
`2e95976dbc634765681ead33198ba9b775cde4b4`).** The evict pass now returns
without work while this process holds no delete fence, deciding once at
its start: `evict_pass` checks `clients.delete_fence()` before anything
else (`crates/controller/src/process.rs:3550`), and so does `evict_tier`
before touching a placement (`crates/tiering/src/cache.rs:480`). The pass
is still counted in `arca_controller_passes_total`, adds to
`arca_controller_evict_fenced_passes_total`, and keeps the usage gauges
current; its `evict pass` log line gains a `fenced` field after
`over_watermark` (the driver's parser does not depend on it). It gates on
this process's own fence, as B1 requires. The requirement, as stated
before the change landed: the fix
must gate on this process's own fence (the one its node clients hold, set
in its health pass), not on the fence record in the metadata: the record
can be open before this process's fence is (a new leader's, until its
round of reports), and closed while it still is (an operator close, until
the next health pass), which is exactly the window C2 uses. And it must
decide once, at the start of the pass, without blocking inside the pass
waiting for the fence: a pass that waits would run the judged deletes at
an unobserved time and hold the pass running. B1 stays valid with or without it: the
first evict pass is arranged to find the cache below the watermark, the
judged pass runs only once the leader's fence is observed open, and the
pass counts the sequencing reads go up either way.

**Base commit vs the build under test.** The plan was written against the
base `34ebcc30`, where a leader's evict pass before its fence opened
removed placements and counted every delete as refused locally (the
reason for step 1's precondition and step 5's fence check). The runs use a
build of `2e95976d` (main with #90): there such a pass is a counted no-op
(`evict_fenced_passes_total` +1), and step 1's precondition makes the
first pass a no-op on either code. The judged pass and C2's window are
unchanged by #90: C2's operator close reaches the leader's own fence only
at its next health pass, so its evict pass still finds its fence open and
sends the deletes to `k0`. The driver (as merged) does not sample
`arca_controller_evict_fenced_passes_total`; the controller logs are kept
with the evidence.

The evict path checks the cluster state only, not the fence record
(`crates/metadata/src/guard.rs:201-215`), and removes each placement before
deleting its copy (`crates/tiering/src/cache.rs:497-515` at `2e95976d`): the cache usage
drops whether or not the deletes succeed, so the next case starts below
the watermark.

**What counts as one increment:** one cleanup delete for one (copy,
member) pair that ends in an error other than `NOT_FOUND` or `ABORTED`,
a local refusal included (it is counted the same way).
- `delete_shard_if` runs through `with_faults`, not `with_retry`
  (`crates/protocol/src/client.rs:953-976, 1600-1620`): one RPC per
  (copy, member), never retried, whatever the error.
- A raw cache copy has one member, so one copy is one increment.

**Samples:** before and after each event. Each sample records:
- for each process (`gw`, `ctl-1`, `ctl-2`), all four counters, its pid
  and its start time (`/proc/<pid>/stat`);
- the leader (`admin status`);
- `k0`'s `index_entries`, `delete_fence_refusals_total`, and its fence
  generation and state;
- the leaders' pass counts (`evict`, `health`) and fence metrics;
- the gateway's cache counters;
- the RPC or event: the log lines of the event's window.

**Restarts:** a pid or start-time change between the before and after
samples is detected.
- An unplanned one (gateway in G1–G3, any process mid-sub-case) is a FAIL:
  a reset is never read as "no increment".
- A planned controller restart (C1–C3) starts a new process. Its counters
  start at 0, and the sub-case judges its absolute values since that start
  (the event happens after it by construction). The pre-restart values are
  recorded too.

**Integrity and recovery, after each sub-case:**
- every object o1–o8 reads back exactly (SHA-256) through the gateway;
- after G2, once the fence is released, reconciliation deletes the orphan
  within 70 s (the minimum orphan age, 60 s, plus a pass): Σ `reconcile
  pass deleted=` of the controllers in that window ≥ 1;
- after G3, a GET of the invalidated object populates it again
  (`populated_total` +1);
- after C2 and C3 the orphans are recorded (the controllers' reconcile
  lines), not judged.
- after C2, the fence is released and open on every node again before C3
  (`admin delete-fence status`).

Counter values for the cases the scenario does not reach are recorded, not
judged: there is no gateway `delete_written` failure and no
`PERMISSION_DENIED`.

## B2: durable tier moves

### Reach path

- **The pass:** the controller's tiering pass
  (`crates/controller/src/tiering.rs`) demotes a committed generation not
  read for `demote_after`. Policy: `--tiering-tier cold --tiering-tier
  default --tiering-demote-after-secs 120 --tiering-interval-secs 15
  --tiering-promote-reads 1000000` (no promotion in this window); the
  flags seed the tiering record.
- **Grace:** a generation counts as touched no earlier than the record's
  grace start plus the margin
  (`crates/metadata/src/ops/tiering.rs:24-37`: 10 s + 2 s + 30 s +
  skew), ADR-0035 §10.4.
- **Target group:** `target_group` (`tiering.rs:560-585`) takes the tier's
  Active durable groups with the source's scheme and shape, in id order,
  and picks `pool[tier_move_index(generation, len)]`
  (`tiering.rs:598-603`), where `tier_move_index = id_salt(generation) %
  len` (`crates/placement/src/lib.rs:201-209`, splitmix64 finalizer).
  This is a pure function of the 16-byte generation id: **the target group
  of every generation is predicted exactly**, with no statistical bound.
- **The move:** `migrate_chunk` (`crates/tiering/src/migrate.rs:1-5,
  69-...`) copies, verifies, then switches (the source stays referenced
  until the switch commits) and retires the source shards, eagerly or by
  reconciliation. A failure is logged `chunk migration failed`
  (`tiering.rs:485`).

### Setup and event

- **Setup check:** each of the two cold groups has a member in no other
  cold group (the node the mapping probe stops, condition 2). If not, the
  setup FAILs before any object is written.
- **Objects:** 24 written through the gateway, with a fixed user metadata
  header `x-amz-meta-b2` and a content type:
  - 20 of one chunk (sizes 100 kB to 1 MiB);
  - 4 of 3 chunks (3 MiB).
- **Before:**
  - for every object: GET (SHA-256), HEAD (`ETag`, `Content-Length`,
    `Content-Type`, `x-amz-meta-b2`), `integrity verify-object --decode`
    (exit 0) and its generation id;
  - `admin tiering objects --bucket hardening-b` shows tier `default` (the B2 objects are the keys under `b2/`);
  - every group scrubbed: verified, retained and the other classes.
- **Then no reads** of these objects: reads would reset their access
  records.
- **Wait** until `admin tiering objects` shows every object's chunks in
  `cold`, or **12 min** (a stop condition: FAIL).

### Success conditions

1. **Count moved:** all 24 generations (32 chunks; *corrected after
   b2-1: this plan said 36*, see § Corrections after the runs) in `cold`,
   none left in `default`. Σ `demoted_chunks` of the leader's tiering
   reports = 32. No `chunk migration failed` line, `skipped_chunks` 0.
2. **Group mapping, per generation:** for each of the two cold groups in
   turn, the driver stops a node that is a member of that group only
   (SIGTERM; read-only check, no load), runs `integrity verify-object` on
   every object (its not-whole chunks name their group) and starts the
   node again.
   - Every chunk of a generation must be in `pool[id_salt(gen) % 2]`, the
     cold groups sorted by id. The driver's `id_salt` is a port of the
     Rust function, tested against values computed from the Rust code.
   - No chunk may be in the `default` group.
   - The two stops are a read-only probe, not a fault on the move: the
     move has finished.
3. **Content and metadata:** GET SHA-256, `ETag`, `Content-Length`,
   `Content-Type` and `x-amz-meta-b2` are identical before and after, and
   `verify-object --decode` exits 0 for every object.
4. **Copy, verify, switch, retire:**
   - placed shards in the cold groups equal 3 × the chunks predicted for
     each group. "Placed" is scrub `verified` minus `retained`,
     `in_flight` and `UnexpectedShard`, after 150 s quiet: `verified`
     counts every classified shard, placed, in flight and retained alike
     (`crates/controller/src/integrity.rs:801-870`);
   - the `default` group holds no placed shard of these generations, and
     its `retained` count rose by 3 × 32 = 96 (*corrected after b2-1:
     this plan said 3 × 36*). A retired shard record stays
     until a reclaim observes it at least the node's
     `--reclaim-retention-secs` after its retirement
     (`crates/cli/src/main.rs:644-651`). The nodes run the default,
     86,400 s, written out on their command line; the scenario lasts at
     most 30 min, so no retired record of this run can be reclaimed;
   - every scrub has 0 errors, 0 `unclassified` and 0 findings, and 0 `in_flight` after the quiet period.

**One increment** is one chunk moved: its chunk record placed in a cold
group, as counted in `demoted_chunks`.

**No distribution test.** The rule is deterministic, and condition 2
checks every generation against it. The split between the two groups is
recorded, not judged.

## B3: repair-error redaction classes

### Reach path

- **The write:** a scrub finding (for example `ChecksumMismatch`) queues an
  integrity repair task. The repair worker (every
  `--stripe-repair-interval-secs`) rebuilds the shard and writes it to the
  member that held it.
- **On failure:** the task records
  `last_error = write_failure(status)`
  (`crates/controller/src/integrity.rs:1481-1490, 1804-1821`):
  - the fixed reasons `node schema`, `incarnation rejected`,
    `node rejected` and `capacity` are kept as such;
  - any other message is passed through `sanitised` (`integrity.rs:1854`),
    and the result is at most 256 bytes (`REASON_MAX`, `integrity.rs:1795`).
- **Where it is shown:** `fail` stores the value and logs it
  (`integrity.rs:1675-1699`). It appears in `admin integrity list` (every
  task) and `admin integrity status` (failed and unrecoverable tasks), and
  in the controller's warning `stripe repair attempt failed … why=…`.
- **How free text reaches it on a real cluster:** the error messages a
  real node or the transport produce do not carry configurable
  identifiers as standalone words.
  - Transport errors read like `Connection refused (os error 111)` (seen
    in 0.2.1 c3-j1).
  - The node's authorization refusal names a SPIFFE URI, which contains
    `/` and is redacted whole as a path.
  - So the classes F2 added (dotted host without port, digit-free IPv6,
    bracketed address, `<user>@<host>`) can only be **synthetic** here.

### Fault mechanism: a private TLS proxy

A private TLS proxy in front of node `h2`; `h2` is registered at the
proxy's address on HOST_C. It is a test process of this run, with no
product change and no new product API.

- **`pass` mode:** forwards bytes unchanged (TLS end to end).
- **`grpc-error` mode:**
  - it closes every proxied connection and terminates new ones itself:
    TLS with a node certificate for `h2`'s id from the run's test CA, and
    ALPN `h2`;
  - it answers every HTTP/2 stream with a trailers-only gRPC response
    (`grpc-status` and `grpc-message` from a list in its control file,
    rotating per stream), then resets the stream;
  - the client's node verifier accepts it, since the certificate names
    that node id under the trust domain.
- **Which call carries the message.** Before a shard write the node pool
  checks the node's schema from a `Health` answer at most 2 s old, and
  asks again otherwise (`crates/protocol/src/client.rs:431-434,
  1222-1238`). With the proxy answering every stream, the repair's
  `Health` call fails first. The write fails with that status, so the
  stored `last_error` is the proxied message of that `Health` stream, and
  no `PutShard` reaches the proxy. Proxied messages use `INTERNAL`, which
  the pool does not retry (`client.rs:1025-1034`), except the
  fixed-reason control below (`FAILED_PRECONDITION`, not retried either).
- **The rotation is per stream, across every caller of that node.** The
  leader's own health passes take messages from it too. So which message a
  given task stores is not controlled, and every message carries a marker
  word that identifies it. Failed tasks are attempted again after the
  worker's backoff (30 s × 2^attempts), so a message missed in one pass
  can be stored in a later one within the 5-minute window.
- **The proxy is synthetic.** Every message it sends is labelled
  synthetic. Any other error seen meanwhile (for example a transport
  error while the mode changes) is labelled natural and recorded, not
  judged as a class.

### Setup, event, conditions

- **Setup:**
  - 12 objects of 1 MiB in tier `default`, on the group of `h0`, `h1`,
    `h2`;
  - generations from `verify-object`;
  - `h2` stopped; chunk 0 of each object flipped at `h2`'s index with
    `storage-node corrupt-shard`; `h2` started;
  - the controllers run `--stripe-repair-interval-secs 600` until the
    event: their worker's first pass, at their start, found no task, so
    no repair runs while the tasks are created;
  - with the proxy in `pass`, `integrity scrub --group <it> --wait`;
  - **precondition:** 12 shards flipped and `admin integrity list` shows
    12 `ChecksumMismatch` tasks with `attempts 0`; otherwise B3 FAILs
    here, before the proxy changes mode.
- **Event:** proxy to `grpc-error` with the messages below, then the
  controllers restarted with `--stripe-repair-interval-secs 20` (the
  worker's first pass runs at the leader's start). Each attempt stores
  the message of the stream that failed it (above). The driver samples
  `admin integrity list` every 5 s for 5 min and keeps every distinct
  `last_error` with the attempt count it was seen at.
- **Only classes not yet stored are served:** as soon as a class's marker
  appears in `admin integrity list`, the driver rewrites the proxy's
  control file without that message; the proxy rotates over the rest.
  When every class is stored the proxy goes back to `pass`. The proxy's
  log records, per stream, the index and the head of the text served.
- **Messages:** 10, each carrying a unique ordinary marker word
  (`B3M1` … `B3M10`) by which the stored text is matched back to its
  message. The literal identifiers are generated in the driver from
  reserved names (`.example`, the IPv6 documentation prefix) so that they
  never appear in public files.

| Message | Class | Expected stored text |
| --- | --- | --- |
| M1 | dotted host name without port | marker kept; the host name replaced by `<redacted>`; the rest kept |
| M2 | digit-free IPv6 address | address replaced |
| M3 | bracketed IPv6 address with a port | replaced with the brackets and the port: `<redacted>` (*corrected after b3-1: this plan said "brackets kept around `<redacted>`"*) |
| M4 | bracketed address without a port | replaced with the brackets: `<redacted>` (*corrected after b3-1*) |
| M5 | `<user>@<dotted host>` | replaced |
| M6 | `<user>@<single label>` | replaced (`user@` always redacts) |
| M7 | fixed reason: `FAILED_PRECONDITION` `incarnation rejected: …` with an identifier after it | stored exactly `write failed: <code>: incarnation rejected` |
| M8 | ordinary text: version strings, a file name, `e.g.`, numbers | stored unchanged after the prefix |
| M9 | more than 400 bytes with identifiers spread through it | at most 256 bytes after `write failed: <code>: `, no identifier in what is kept |
| M10 | known limits: a single-label host without port or user, and a non-ASCII host name | recorded as limits: kept, as documented (`integrity.rs:1848-1853`); never a FAIL |

### PASS requires

For M1–M9, in each place where the value appears (`admin integrity list`,
`admin integrity status`, the controller's warning lines):

- the marker word is present;
- none of the message's synthetic identifiers appears, in any case;
- `<redacted>` is present where the table says;
- the fixed and ordinary texts are as stated;
- the 256-byte bound holds.

**Recovery:** the proxy back to `pass`; every task repaired within 5 min
(queue 0, 0 unrecoverable, 0 failed), `verify-object --decode` exit 0 and
the exact read-back of the 12 objects.

**NOT RUN** (never a pass) if no task received a proxied error. A class
whose message was never stored in the 5 minutes is NOT RUN for that class
(the per-stream rotation does not guarantee every class), recorded with
the messages that were stored. The result is labelled per class, for
example `PASS for M1,M2,M3,M5,M6,M7,M8,M9; NOT RUN for M4` (M10 recorded,
not judged); any judged class failing makes it `FAIL for M…`.

**One increment** is one repair attempt that stored a `last_error` from
one proxied message. This is usually the message of the attempt's
`Health` check (above), seen as a distinct (task, attempts, text) in the
samples.

## Not covered

- HOST_A.
- Power, host or network faults.
- The gateway's partial-copy cleanup (`delete_written`) failing, and
  `PERMISSION_DENIED` cleanup refusals.
- Promotion between tiers, and tier moves of replicated groups.
- Natural (non-synthetic) occurrences of the F2 identifier classes.
- Performance and scale.

## Pre-run changes

Changes made before any run, after an independent review of the plan and
driver (2026-11-30). No host was used.

1. **B1 G2** reached the gateway's local refusal, not `k0`: the gateway
   drops its own fence within its 2 s refresh. G2 now asserts that path
   (warning `delete fence closed in this process`, `k0` fence refusals
   +0); the earlier `k0` refusal check is dropped.
2. **B1 C1–C3** restarted the controllers straight into watermark 0.5:
   the new leader's first evict pass would run before its fence opened,
   with every delete refused locally. The cases now follow § Sequencing
   of the controller cases (long evict interval, fence open observed on
   the leader and `k0`, refill, fault in a slot before the second pass).
   C2 now reaches `k0` and checks it.
3. **B1 increment:** the statement that the pool retries a cleanup delete
   was wrong; `delete_shard_if` is never retried (one RPC per (copy,
   member)).
4. **B2:** a cold group without a member of its own now FAILs the setup;
   the reclaim retention behind "retained + 108" (*96: corrected after
   b2-1*) is stated and set on the command line.
5. **B3:** no repair pass while the tasks are created; a precondition of
   12 flipped shards and 12 unattempted `ChecksumMismatch` tasks; the
   proxy serves only classes not yet stored; results labelled per class.
6. **Envelope:** a persistent per-scenario attempt ledger refusing a
   fourth attempt; a stop on an unknown process in the run area; every
   stop and the teardown check pid, start time and command line.

After a re-review (2026-11-30):

7. **Unknown processes:** the run's own processes no longer inherit the
   driver's marker (`env -u`), so a leftover product process is caught
   by the periodic check; a stop that leaves its process running is an
   error.
8. **C2:** `k0`'s refusals are attributed: the other tasks that may send
   to `k0` run only at the leader's start, and C2 requires a window
   without them and an exact match; no unattributed difference passes.
9. **Driver tests:** the one test that reads `crates/` sources skips with
   its reason outside a full checkout.
10. **Evict scheduler fix:** its effect on B1 is stated (§ Sequencing).

After a third review (2026-11-30):

11. **C cases:** no quieted sender may have a pass running at the fault or
    at the end of the judged pass (`pass_running_since_seconds` 0),
    else FAIL with the task named.
12. **Evict scheduler fix:** the note states it must gate on this
    process's own fence, not the record, and must not block inside the
    pass.

## Results

Runs of 2026-11-30 on HOST_B and HOST_C (boot ids unchanged throughout;
HOST_A not used). Raw evidence is kept privately by the operator, one
directory per attempt with a manifest and SHA-256 sums.

**Binary under test:** a release build of main `2e95976d` (#90 included),
**not the published 0.2.1**; it prints `arca-lake 0.2.1` because that is
the workspace version at that commit. sha256
`764e9c5dd1392ab9d33d189d6edd6f11eecb85620af5af3c3522795cfc8d6401`, built
by `hardening-b.py build` on HOST_B with `cargo build --release --locked -p
arca-lake --features fdb`, rustc 1.99.1, record kind `rehearsal-build`;
copied to HOST_C and checked by SHA-256. It can be rebuilt from
`2e95976d` with that command and toolchain; a rebuild being bit-identical
was not checked.

**Attempts** (the operator's ledger; at most 3 per scenario):

| Attempt | Driver | Verdicts | Classification | Load |
| --- | --- | --- | --- | --- |
| B1 `b1-1` | `2e95976d` | setup FAIL | driver: HOST_C's cluster file written empty; the controller and gateway there exited (fixed in #92, which also renamed the bucket `hb`, too short for S3) | 34 HTTP attempts, 0 bytes, 209 s |
| B1 `b1-2` | `3b426033` | setup, G1, G2, G3 PASS; C1 FAIL at its precondition; C2, C3 NOT RUN | driver: the precondition "at most 2 copies" could not hold, every case's read-back refills the cache (fixed in #93) | 44, 8 MiB, 186 s |
| B1 `b1-3` | `055ee4b8` | setup, G1, G2, G3, C1, C2, C3 PASS | (last B1 attempt) | 68, 8 MiB, 714 s |
| B2 `b2-1` | `055ee4b8` | setup, tier moves PASS | | 97, 22 MiB, 471 s |
| B3 `b3-1` | `055ee4b8` | setup PASS; redaction PASS for M1-M9, M10 recorded | | 25, 12 MiB, 244 s |

Ledger at the end: B1 3 of 3, B2 1 of 3, B3 1 of 3. Every attempt stayed
inside the envelope (no stop condition; at most 24 live objects); every
teardown left no process and removed the run directories.

### B1 (`b1-3`)

| Case | Verdict | Evidence |
| --- | --- | --- |
| G1 gateway normal | PASS | population over capacity rejected (+1), its copy deleted on `k0`; gateway refused +0, failed +0; no warning; 4 copies before and after |
| G2 gateway refused (local) | PASS | fence closed (`k0` reports it closed); gateway refused +1, failed +0; one warning `delete fence closed in this process: no delete is sent`; `k0`'s fence refusals +0; after the release reconciliation deleted the orphan (`deleted=1`) |
| G3 gateway transport | PASS | `k0` stopped: 4 cached reads fell back with the exact bytes; `fallback_node` +4, gateway failed +4, refused +0 (`Connection refused`); a GET populated again after `k0`'s start |
| C1 controller normal | PASS | first evict pass fenced (4 → 4 copies); the judged pass: evicted 3, `delete_failures` 0; leader refused 0, failed 0; no warning |
| C2 controller refused at `k0` | PASS | fence closed 27.5 s before the pass, after the last health pass: evicted 3, `delete_failures` 3; leader refused 3, failed 0; `k0`'s fence refusals +3; three warnings `delete fence: node holds generation 10 (closed)`; health pass count unchanged over the window; no other sender with a pass in it; released afterwards |
| C3 controller transport | PASS | `k0` stopped 27.1 s before the pass: evicted 3, `delete_failures` 3; leader refused 0, failed 3 (`Connection refused`) |

In G1-G3 the gateway was one process throughout (pid and start time); in
C1-C3 the leader was `ctl-1`, one process from the fault to the end of the
judged pass; the follower stayed at refused 0, failed 0; every controller
stop was a SIGTERM and a new lease holder appeared at once. Besides
`evict`, only `recovery` and `upgrade` had passes in the C windows:
`recovery` returns at once outside a restore and `upgrade` only calls
`Health` on nodes (`crates/controller/src/upgrade.rs`), so neither sends a
delete or a reclaim. Every object read back exactly after every case.

Observed outside the judged windows (recorded, not judged): in C3's
read-back, 10 s after `k0`'s restart, `k0` refused four of the gateway's
cache deletes that carried its own open generation (`delete fence: node
holds generation 13 (open), request carries 13`). A restarted node holds
its rejoin lease in memory only and refuses deletes until the leader's
next fence push (`crates/storage-node/src/service.rs:517-549`, the lease
check); with the C cases' 60 s health interval that window is up to
60 s. Fail-closed as designed; the copies are left to reconciliation.
Recorded as follow-up E4 in `docs/release/after-0.2.0.md` § Follow-ups
after 0.2.1.

### B2 (`b2-1`)

PASS. All 24 generations moved to `cold` 424 s after the writes: Σ
`demoted_chunks` 32 (one tiering pass, `skipped_chunks` 0), no `chunk
migration failed`. Every chunk of every generation was observed in its
predicted group (`pool[id_salt(gen) % 2]`, probe by stopping `c2`, then
`c3`): no mismatch; 17 generations in group 2, 7 in group 3. ETag,
`Content-Length`, `Content-Type`, `x-amz-meta-b2` and the content
unchanged; `verify-object --decode` exit 0 before and after. Scrubs after
150 s quiet: `default` group verified 96, retained 96, placed 0; cold
groups placed 75 and 21 (= 3 × the predicted chunks); 0 errors, findings,
`unclassified`, `in_flight`.

### B3 (`b3-1`)

PASS for M1-M9; M10 recorded. Precondition met: 12 shards flipped, 12
`ChecksumMismatch` tasks with `attempts 0`. Five classes were stored in
the worker's first pass; the proxy then served the other five, stored
within a minute (75 streams answered in all). Values as stored (`admin
integrity list`) and logged (24 `stripe repair attempt failed … why=`
warnings), after `write failed: Internal error: ` unless shown:

| Message | Stored |
| --- | --- |
| M1 | `B3M1 upstream <redacted> closed the stream` |
| M2 | `B3M2 peer <redacted> reset` |
| M3 | `B3M3 connect <redacted> refused` |
| M4 | `B3M4 peer <redacted> refused` |
| M5 | `B3M5 denied for <redacted>` |
| M6 | `B3M6 denied for <redacted>` |
| M7 | `write failed: The system is not in a state required for the operation's execution: incarnation rejected` |
| M8 | unchanged |
| M9 | `B3M9 part0 <redacted> <redacted> part1 …`, within 256 bytes |
| M10 | kept, as documented (a single-label host and a non-ASCII host name) |

No synthetic identifier in any stored value or warning. Recovery: the
proxy back to `pass`, the queue drained (0 unrecoverable, 0 failed),
read-back exact, decode exit 0.

### What was live, synthetic, not exercised

- **Live:** every process (private FoundationDB with TLS, 8 nodes, 2
  controllers, gateway); every cleanup path judged in B1 (the gateway's
  population and invalidation deletes, the controller's eviction), `k0`'s
  own fence refusals (C2) and transport failures to the stopped `k0` (G3,
  C3); the B2 tier moves, scrubs and decodes; in B3 the scrub findings,
  repair tasks, repairs and the redaction itself.
- **Synthetic:** the B3 error messages, answered by the private TLS proxy
  (no natural error was seen meanwhile). The B1 faults are operator
  commands and stopped test processes, not injected errors.
- **Not exercised:** `admin integrity status` showed none of B3's values
  (it lists failed and unrecoverable tasks; these were only waiting for a
  retry), so that display is not covered. B2's per-generation table
  (generation, predicted and observed group per chunk) was compared in the
  run but not stored: `b2-1`'s evidence holds the mismatches (none) and
  the split only, and its raw logs hold no chunk locations to rebuild it
  from. The driver stores the table from now on.

### Corrections after the runs

Statements of this plan found wrong by the runs, corrected where they
stand (marked there) and listed here:

1. **B2 chunk count:** 20 objects of one chunk and 4 of three chunks are
   32 chunks, not 36; the `default` group's retained count rises by
   3 × 32 = 96, not 108. The driver judged the count it computed from the
   objects (32, 96); its description text said 36 and 108 and now uses the
   computed numbers.
2. **B3 M3 and M4:** a bracketed address is redacted with its brackets
   (and port): `connect <redacted> refused`, `peer <redacted> refused`.
   The product's tests specify exactly that: a bracketed IPv6 address,
   with or without a port, becomes `<redacted>` as a whole, brackets
   included (`crates/controller/src/integrity.rs:2008, 2011`); the plan's
   "brackets kept around `<redacted>`" was wrong. The driver's judge did
   not check brackets. (`sanitised`'s doc comment, which says leading `[`
   and trailing `]` are kept around the replacement, reads loosely for
   this case.)
