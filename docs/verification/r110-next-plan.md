# R-110, next campaign: plan for approval (not run)

Status: **plan reviewed, awaiting the maintainer's approval; no run
made, no host contacted for it** (written 2026-11-30 against main
`34ebcc30`; status 2026-12-02). The prerequisites A1 and A2 have merged
(#88, #89), and the tool changes T1–T8 (§13) are implemented and merged
(#101 T1, T2, T6, T7; #102 T3–T5; #103 T8; records in §15). The target
binary is the unpublished candidate H, by the user's instruction of
2026-12-01 (§3, §15). It is the "new plan and
new approval" that [after-0.2.0, R-110 next step](../release/after-0.2.0.md#r-110-next-step)
requires; it implies no budget of runs, host time or load until the
maintainer approves it (§14). After approval this file changes only by
dated sections in §15 (deviations and records), never by moving a value
after a result was seen.

Conventions. **E** marks an estimate (derived below from a named
source, not measured for this campaign); each E names the measurement
(**M1** … **M9**, §6) that replaces it before any judged run. **P** marks
a proposed value: it binds once approved. A value that is neither is
quoted from an earlier plan or result with its source.

## 1. Where R-110 stands

- The [0.2.0 campaign](0.2.0-r110-plan.md) used all 3 main runs; run 3
  (`r110-020-3-20261128T175812Z`, the published 0.2.0 archive) **Passed**
  C1a to C5 on four 1 GiB nodes at a small live set
  ([results](0.2.0-r110-results.md) §2). That verifies the
  small-allotment step only. R-110 stays open (Medium).
- Not verified: object scale (10⁶), the record-bound small-object step,
  a real full file system or `ENOSPC`, larger allotments, more hosts,
  long runs, physical devices, more than one FoundationDB process, an
  independent physical host failure ([results](0.2.0-r110-results.md) §5).
- Observed in run 3, not a finding: node0 and node1 held about twice the
  records of node2 and node3 (5,915 against about 2,800–3,000 live
  records at the refusal; 815 MB against about 410 MB allocated). The two
  2+1 groups over four nodes share node0 and node1, so each object has a
  record on both, and the busiest node reaches the admission boundary
  first. **Every size in this plan is derived from the busiest node.**

## 2. Stages of the campaign and what each verifies

The campaign has three parts with separate approvals of their load:

| Part | Objects | What it verifies | What it does not | Approved by this plan |
| --- | --- | --- | --- | --- |
| **M** pre-measurement (§6) | at most 2 × 10⁴ small objects (P) | nothing of R-110's criteria; it measures the values that replace the E's below (capacity per record, metadata size, process memory, rates, pass durations, scrub time) | no criterion is judged; never cited as a pass | yes: one counted run (§7) |
| **S** small objects, record-bound | about 10⁵ (E, sized by the busiest node, §4) | the criteria of plan v3 (C1a to C5, as amended for 0.2.0) where the **record count**, not bytes, reaches the admission boundary: the delete reserve (`(records + 1024) × 4 KiB`) dominating the reserve; GC, reclaim and reconcile passes over 10⁴–10⁵ records; compaction of segments of small records; the scrub over about 10⁵ objects | object scale 10⁶; anything in the "not verified" list of §1 except the record-bound step | yes: at most 3 counted runs (§7) |
| **L** object scale, 10⁶ objects | 10⁶ | R-110's object scale: the reclaim pass rate, the reconcile cycle and the delete reserve at 10⁶ records ([retest plan](phase-4.1-r110-retest-plan.md) §3, [ADR-0033's report](phase-4.1-adr33.md) §4c) | — | **no**: outlined only (§11); it needs its own plan and approval after S |

A pass of a stage is the result of that stage only: a Passed S run
verifies the record-bound step, **not** R-110. R-110 can only be
reconsidered after L, and even then the limits of §12 stay.

## 3. What is pinned

Recorded in each run's configuration and approval; the driver refuses a
run when any differs (the 0.2.0 tooling already checks the first three,
[0.2.0 plan](0.2.0-r110-plan.md) §3, §5):

| Item | Pinned to | Checked by |
| --- | --- | --- |
| Binary | **candidate H** (the user's instruction of 2026-12-01; §15 "Target changed to an unpublished candidate H"): the merge commit on main of the PR that records that change, built by `driver.py build-candidate` (`git archive` of the full commit on HOST_B, `cargo build --release --locked -p arca-lake --features fdb`, `CARGO_INCREMENTAL=0`, the pinned toolchain) with its build record (`published: false`). **Unpublished**: its `--version` prints 0.2.1 but it is **not** the published 0.2.1 archive, and no result of this campaign is a result of a published release. The same binary for **every** run (M included); its commit, sha256 and record sha256 are recorded in §15 before M. (Superseded: the published 0.2.1 archive, `b5acf8ee…540a2429`.) | the preflight reads the binary's sha256 and the build record on the host again and refuses any difference from the configuration and the approval; each service's `/proc/<pid>/exe` is hashed at stage 3's start and the binary file again at the run's end (a difference, or not read, keeps the run from Passed or Complete); the attempt ledger refuses another binary for a later run without a §15 record. The link from the commit to the binary rests on the build record the tool writes and on the approver pinning the sha256 values it prints (§15) |
| Driver, judge, load, sampler, guard, watchdog | one commit of `benchmarks/linux/r110/` on main, after A1, A2 and the tool changes of §13 have merged | the evidence manifest's `tools.tree` sha256, compared with the approval's `tools_sha256` (T6) |
| Configuration | its bytes | `config_sha256` in the approval, as before |
| Plan | this file's commit | named in the approval |

Changing any pinned item between runs makes it a new campaign plan
change (§15), recorded before the next run, and, for the binary or the
judge, it ends comparability: runs on different pins are reported
separately and never pooled.

## 4. Hosts, placement and capacity

### 4.1 Hosts and placement (S and M)

As run 3 (plan option 1): every test process and the load on **HOST_B**;
HOST_A and HOST_C are only read (memory, free space, load, boot ID;
`status minimal` of the system FoundationDB on HOST_A and HOST_B). The
driver and the watchdog run on the operator's machine.

- **Private FoundationDB** on HOST_B: one process, its own port and its
  data, log and trace directories under the run's directory tree on
  HOST_B's data mount (`<data>/r110-<run id>/fdb/{d,l}`), `--memory` and
  `--cache-memory` chosen at the preflight from M3 (run 3 used `3GiB` and
  `1GiB`); started and stopped by the run, removed by its teardown after
  the evidence (#54, #69).
- Four storage nodes, one controller, one gateway, the load, the guard,
  the sentinel and the sampler, as run 3. The node and group layout is
  run 3's (four nodes, two 2+1 groups, `--failure-domain node`), so that
  S changes only the object size and count against a passed run. A
  layout with disjoint groups (six nodes) would equalise the nodes but is
  a different system; it is not proposed for S.
- Never touched: the system FoundationDB (only `status minimal`),
  `p41-*` and other retained directories, other work streams' areas,
  host settings, mounts, reboots, a real `ENOSPC` or OOM.

The three VMs share one virtualisation host, which rebooted all three
several times (2026-11-22, 23, 24 and 28). They are three operating
systems, not three failure domains; nothing in this campaign claims a
host-independent result.

### 4.2 Capacity per node and the object count (S)

Basis (E): run 3's reserve figures (196 MiB per 1 GiB node with no
records; about 4 KiB more per live record, the delete reserve) and the
R-111 measurement (about 8 KiB of node capacity per small record: a
4 KiB-aligned record and the 4 KiB delete reserve),
[after-0.2.0](../release/after-0.2.0.md#estimate-for-the-second-step-small-objects-record-bound).

| Quantity | Value | Kind |
| --- | --- | --- |
| Allotment per node | 1 GiB (run 3's) | P |
| Object size | 1 KiB, one chunk (`--small-threshold 0`, as run 3), so every object is one record on each of its group's three nodes | P |
| Node capacity per small record, `c_r` | about 8 KiB | E → M1 |
| Records on the busiest node at the refusal, `R_b` | (1 GiB − 196 MiB) / `c_r` ≈ 1.06 × 10⁵; from M: r₀ + ⌊(h₀ − needed) / `c_r`⌋ + 1, the records the busiest node holds when the product first refuses a write, with `h` its headroom (available − reserved) and `c_r` the headroom's fall per record (§15 "R_b derivation fixed") | E → M1 |
| Objects at the refusal | ≈ `R_b` (each object has one record on the busiest node, as in run 3) | E → M1, M2 |
| Records on the other two nodes | about half of `R_b` each (run 3's 2 : 1) | E → M2 |

Values derived from `R_b` (each P, computed from the measured `R_b`
with these fractions, which are run 3's own ratios):

| Setting | Run 3 | S: fraction of `R_b` | S at `R_b` = 1.06 × 10⁵ (E) |
| --- | --- | --- | --- |
| L0 (fill) | 4,000 | 0.6 | 64,000 |
| D1 (identified deletes) | 1,000 | 0.15 | 16,000 |
| Stage 4 new objects, at most | 5,000 | 0.6 | 64,000 |
| L1 (stage 6 live set) | 2,000 | 0.3 | 32,000 |
| Live set, at most | 8,000 | L0 + stage-4 maximum | 128,000 |

Churn (stage 6): run 3's 1 PUT and 1 DELETE per second keeps about
1,400 records in the delete pipeline (GC grace, retention, reclaim,
compaction: about 1,400 s), about 1 % of `R_b`: it would not exercise
the record-bound pipeline. **P: a planned 5 PUT and 5 DELETE per second
for 5,400 s** (10 requests/s of the 20/s budget; about 7,000 records in
the pipeline, about 57 MB (54.7 MiB) at 8 KiB each). The 1 KiB churn
writes about 27.6 MB (26.4 MiB) in all.

The rate the load achieves at 1 KiB with concurrency 4 under the bucket
is an **E → M4** (run 3 achieved the planned 1+1/s at 256 KiB; nothing
measured 10/s of small requests next to the background passes). Stage 6
is **completed** only when all of these hold (the completion evidence of
A2, extended by T8):

- it ran its full 5,400 s and was not cut short by the live-set limit
  or a stop (A2);
- at least **90 %** of the planned operations were sent: ≥ 24,300 PUT
  intents and ≥ 24,300 DELETE intents in the ledger over the churn
  (5 × 5,400 × 0.9 each), and in every one of its nine 600 s windows at
  least 90 % of that window's planned 3,000 PUTs and 3,000 DELETEs
  (2,700 each). The windows start at the **churn step's start on the
  load's wall clock** (the clock of the ledger's intents), not at the
  driver's stage start, and are half-open (§15, T8);
- the live set stayed within ±5 % of L1 (as run 3).

Otherwise stage 6 is not completed, and C3b and C4 are not Passed: C4 is
Inconclusive; C3b's own rule (99 % of the PUTs acknowledged) is still
judged on the PUTs that were sent, so a churn short of its floor because
the product did not acknowledge PUTs is **Failed** on that rule, and only
a churn short of its floor with the rule met is Inconclusive (§15, T8). If M4 shows that 5+5/s cannot be sustained, S is not run
at a lower churn without re-approval (§6.4).

The run's other settings stay run 3's (segment maximum 64 MiB,
retention 600 s, skew 60 s, chunk 1 MiB, the admission and backpressure
defaults): the plan v3 time relations (D1's chain of about 25 min, C2's
chain) are unchanged.

## 5. Load limits and time (S)

### 5.1 Attempts, writes, rate, concurrency

Every data-plane HTTP attempt goes through the one token bucket, as
before ([retest plan](phase-4.1-r110-retest-plan.md) §6.1).

| Limit | Run 3 / 0.2.0 plan | S | Kind |
| --- | --- | --- | --- |
| Rate | 20/s, burst 5 | **unchanged** | — |
| Concurrency | 4 | **unchanged** | — |
| Retries after a 503 | at most 2, within 10 s | unchanged | — |
| HTTP attempts per run | 70,000 (run 3 used 35,895) | **500,000** | P, from the E below |
| Logical bytes written per run | 5 GiB (run 3: 3.21 GB) | **1 GiB** (planned about 0.3 GiB at 1 KiB) | P |
| Live set | 8,000 | **2 × L0** (128,000 at the E; at most 138,000, §5.3) | P |
| Requests per stage | — | each stage's own cap (§5.2), inside the run's | P |

Planned attempts at the E (before retries; computed as in
[after-0.2.0](../release/after-0.2.0.md#estimate-for-the-second-step-small-objects-record-bound)):
smoke 1,020; fill 64,000; D1 16,000; stage 4 at most 64,000 PUTs and the
hold (at most 3,600); stage 5 deletes at most 64,000 + 16,000 and the
probes (about 360); churn 54,000; the baseline GET probe 1 per 5 s over
at most 14 h (about 10,000); verification at most the live keys (32,000)
and every acknowledged delete (at most 16,000 + 80,000 + 27,000 =
123,000): **about 4.5 × 10⁵ at most**. The 500,000 cap leaves about
10 % for retries; any refusal beyond that ends the run (a limit:
Inconclusive).

### 5.2 Time (E → M4, M5, M6)

At the 20/s bucket, measured rates of small objects unknown (run 3:
10.2 PUT/s at concurrency 4 for 256 KiB, 19.8 keys/s verify):

| Stage | Work | E duration at 10–20 req/s | Maximum (P) |
| --- | --- | --- | --- |
| 1 Preflight | §8 | minutes (run 3: 0.1 min) | 30 min |
| 2 Smoke | as 0.2.0 | run 3: 2.6 min | 30 min |
| 3 Fill and baseline | L0 PUTs, then the settle as v3 | 53–107 min + settle | 150 min |
| 4 Pressure | D1 at ≤ 20/s (13 min), fill at ≤ 10/s to the refusal (at most 107 min), hold, D1's chain (25 min after D1, C1b deadline 50 min after D1) | 90–170 min | 200 min |
| 5 Drain and recovery | up to 80,000 deletes at ≤ 20/s (67 min), the C2 chain (about 24 min) and holds (10 min) | 100–120 min | 150 min |
| 6 Steady churn | 5,400 s | 90 min | 100 min |
| 7 Integrity | settle (25 min), verification of ≤ 155,000 keys at ≤ 20/s (≥ 130 min), manifests and the scrub of about 10⁵ objects (**unknown**: M6; budget what is left: 240 − 25 − 130 = 85 min) | ≥ 155 min + manifests and scrub | 240 min |
| Transitions, evidence | as 0.2.0 | — | 50 min |
| **Run** | | about 9–12 h (E) | **15 h** (P), counted from the run's start |

**Input from the tool (after-0.2.0 A1, #88).** From stage 3's
`start-probe` to the load's end, one of the 4 concurrency slots is kept
for the baseline GET probe, so every other request of the load has at
most 3. Stage 3's L0 fill runs before `start-probe` and keeps 4 (run 3's
10.2 PUT/s above). After it, a concurrency-limited step runs at about
3/4 of its 4-slot rate:

- In run 3, that applied only to stage 4's fill (0.63 s mean answer:
  about 4.8 instead of 6.4 PUT/s).
- Its deletes and verification were rate-limited at about 20/s, with
  answers of 1–3 ms.

M4 measures the rates and answer times with the probe running (3 slots
for the load after stage 3), and the durations above are set from those
measurements.

The approval window must contain the run and its 30 min drain (the
driver refuses otherwise), so at most 15.5 h of a 24 h window. After M a
stage maximum or the run maximum may only go **down** (recorded in §15
before S1); none goes up. Work that M shows cannot fit a maximum stops
the campaign at the gate of §6.4 for a new approval.

### 5.3 Ceilings of the values derived from `R_b`

The values of §4.2 are computed from M1's `R_b` with the stated
fractions, and never exceed these absolute ceilings (P), which are those
fractions at `R_b` = 1.15 × 10⁵:

| Value | Ceiling |
| --- | --- |
| L0 | 69,000 |
| D1 | 17,000 |
| Stage 4 new objects | 69,000 |
| L1 | 34,000 |
| Live set | 138,000 |

The upper end is set by the attempts cap: at `R_b` = 1.15 × 10⁵ the
planned attempts are about 4.75 × 10⁵, leaving 5 % of the 500,000 for
retries. **Re-approval** (S not run) when M1's `R_b` is outside
**[0.74 × 10⁵, 1.15 × 10⁵]**: below the estimate by more than 30 %, or
above it by more than 8.5 % (the ceilings; +30 % would exceed the
attempts cap).

## 6. Pre-measurement M (counted, bounded, not judged)

### 6.1 Why and what

The E's above rest on 256 KiB objects (run 3) and on R-111's record
cost; nothing has measured, on the pinned binary and HOST_B, the small
objects' rates, the private FoundationDB's size per object, process
memory, or the scrub's time at 10⁴–10⁵ objects. M measures them **once,
with every stop rule of a judged run on**, and the S limits are set from
it before any S run.

| # | Measures | Replaces |
| --- | --- | --- |
| M1 | node capacity used per live small record on each node (`arca_node_capacity_bytes{kind}` and `arca_node_live_bytes` against the ledger's live count; at 0, 10⁴, 2 × 10⁴ records; `kind` total, available, reserved, live, inflight and quarantined, each point quiet); the headroom, `c_r` and `R_b` derived as §15 "R_b derivation fixed" states (`campaign.derive_r_b`, `driver.py derive-s`) | `c_r`, `R_b` |
| M2 | records per node (the 2 : 1 ratio of node0/node1 against node2/node3) | the objects at the refusal |
| M3 | per-process RSS and CPU (FoundationDB, four nodes, controller, gateway, load, sampler) every 15 s; the host's available memory; the load's memory during its verification step, which reads the whole ledger (E: about 240 MB of ledger at 5 × 10⁵ attempts, at about 475 B per attempt from run 3; its in-memory size is not known) | `fdb_memory`; the memory feasibility at 10⁵ (§9) |
| M4 | fill rate and per-request latency of 1 KiB PUT, DELETE and GET at concurrency 4 under the 20/s bucket | stage 3–5 durations |
| M5 | GC, reclaim and reconcile pass durations (`arca_controller_pass_last_seconds`), backlogs, and the rate at which records are reclaimed (records per second, from `arca_controller_reclaimed_total` once the retention is over) after 10⁴ deletes (3 × 10⁴ records) | stage 4 and 5 durations; the C1b gate (§6.4) |
| M6 | the scrub's time over every group at 2 × 10⁴ objects, and `integrity verify-manifests`' time | stage 7 maximum |
| M7 | the private FoundationDB's data and log size (`du` of its directories every 15 s) per object | the test-directory cap (§9) |
| M8 | node data directories (`du`, as run 3) | the test-directory cap |
| M9 | evidence size: ledger bytes per attempt, samples per round | the evidence cap (§10) |

How M's stages make these measurements, and two ways they differ from S
that the feasibility report (§6.4) accounts for (M5's reclaim runs through
the 600 s churn; M's churn writes again deleted keys), are recorded in
§15 (T1).

### 6.2 M's limits (P, all inside S's)

- At most 2 × 10⁴ objects of 1 KiB (live set ≤ 20,000), 10⁴ deletes,
  then verification of every key and a scrub of every group.
- No refusal sought: M stops before the admission boundary (the fill is
  bounded at 2 × 10⁴, about 20 % of `R_b` at the E; if a node's admission
  state leaves 0, M's load stops at once: a finding for the plan, not a
  failure).
- HTTP attempts ≤ 70,000; logical bytes ≤ 256 MiB; rate 20/s, burst 5,
  concurrency 4; run time ≤ 4 h; the same watchdog, guard, sentinel,
  heartbeat, protection counters and evidence-before-teardown as S.
- Same binary, tooling, hosts, layout and settings as S (only the
  object count and the stages' work differ).

### 6.3 What M decides, and what it never does

- M produces numbers, recorded in the M run's evidence and in a dated
  §15 section **before** any S run: the values of §4.2 and §5 computed
  from them with the fractions stated there, the stage maxima, the caps
  of §9 and `fdb_memory`. Values only follow the stated formulas; a
  value outside its formula is a plan change needing the maintainer.
- M is not judged against C1 to C5, never cited as evidence of R-110,
  and its result is never "Passed". Its outcome is **Complete** (every
  M1–M9 measured), **Incomplete** (stopped or a measurement missing:
  the missing values are listed) or **Not run**.
- **No other load.** There is no rehearsal, calibration, diagnostic or
  dry run outside M and the S runs: any attempt that sends a data-plane
  request to a test cluster of this campaign is a counted run (§7). A
  rehearsal of M's stages under §13.1 on its own cluster (§15 "Rehearsal
  of M's stages at the host-smoke scale") is not a campaign run and
  calibrates nothing: it is a test of the tools, never a source of a
  value of this plan, never judged.

### 6.4 Gate after M (feasibility)

S is not run, and the campaign goes back to the maintainer, if M shows
any of these (each from M's numbers, extrapolated linearly to `R_b`;
linear extrapolation is an assumption that S itself bounds with its
caps):

- the private FoundationDB at `R_b` objects above its cap (§9), or the
  test directories above what HOST_B's data mount can hold above its
  floor;
- the processes' memory at `R_b` above HOST_B's memory less the guard's
  floor (1 GiB) and a 1 GiB margin;
- the run's work not fitting 15 h at the measured rates;
- **stage 7 not fitting its 240 min**: the settle (25 min), plus the
  verification of all of stage 7's keys at the `R_b`-derived counts (the
  live keys and every acknowledged delete) at M4's measured GET rate,
  plus the manifests' check and the scrub of every group at `R_b`
  objects (M6, extrapolated), above 240 min. At the 20/s bucket the
  verification alone is about 130 min, which leaves about 85 min for the
  manifests and the scrub; a GET rate below 20/s leaves less, so a slow
  verification stops S as a slow scrub does;
- **C1b's 3,000 s at D1** (M5): D1 (at most 17,000 deletes, so at most
  51,000 records; 48,000 at the estimate) must be reclaimed by C1b's
  deadline. The 3,000 s are counted from **D1's last acknowledged
  delete** (`d1_done_ms`; `judge.c1b`: `deadline = t_d + c1b_deadline_s`),
  not from D1's first. D1's own deletes take about 850 s at 20/s (17,000
  deletes) before that point and are not part of the 3,000 s. A record
  becomes reclaimable about 1,290 s after its delete (GC grace 600 s and
  a GC interval of 30 s, then the retention 600 s and a reclaim interval
  of 60 s). So D1's first records are reclaimable about 1,290 − 850 =
  440 s after D1's last delete, and its last ones about 1,290 s after it.
  This leaves about 2,560 s for the first records and **about 1,710 s**
  for the last ones before the deadline. The gate takes the
  conservative figure and ignores the earlier start: S is not run if M5's
  reclaim rate would take more than **1,200 s** (about 70 % of 1,710 s)
  to reclaim all of D1's records. C1b's value is never changed; a smaller
  D1 would be a plan change for the maintainer;
- the stage 6 churn of 5+5/s (§4.2) not sustained in M4's rate
  measurement;
- the private FoundationDB's size at `R_b` (M7) above its cap (§9), as
  in the first item.

## 7. Runs: how many, and how they count

- **At most 4 counted runs** in the campaign: **M1** (one) and **S1, S2,
  S3**. A run is counted once it made its first contact with a host
  (the ledger rule of the 0.2.0 plan §3, unchanged): failed, aborted,
  stopped, Inconclusive, not judged and operator-side failures all
  count. An attempt that never reached a host does not count and reuses
  its number with a new time.
- **M incomplete:** a second M attempt is allowed only by giving up S3
  (the campaign total stays 4); without it S is not run.
- **Reruns:** S2 and S3 need the previous run's cause, change and
  hypothesis recorded with its evidence and in the approval, the same in
  both, before the run (0.2.0 plan §3, driver-enforced). No rerun after a
  result loosens anything.
- **Final candidate:** the binary is pinned for the whole campaign (§3);
  if the maintainer replaces it by a new release, the run on the new
  archive needs a §15 record and the 0.2.0 rule applies (no interim run
  after a final one; the conclusion cites a run on the released
  archive).
- Run IDs: `r110-c3-m1-<UTC time>`, `r110-c3-s<n>-<UTC time>` (P; the
  third campaign; T1). The 0.1.0 and 0.2.0 IDs, approvals and evidence
  are not reused.
- L (§11) is not part of this count.

## 8. Preflight (each run, its own approval, read-only)

As the [0.2.0 plan](0.2.0-r110-plan.md) §5 and §8 (retained
directories of every host, the candidate archive extracted and compared,
every host's boot ID recorded and the watchdog seeded from it, the
system FoundationDB `status minimal` only), plus:

- free space: every file system the run writes and HOST_A's and HOST_B's
  `/` against the floors of §9, and HOST_B's data mount against the
  approved test-directory cap plus its floor;
- nothing of another work stream running on HOST_B (the hardening rules:
  one load at a time on the hosts), listed and identified, none stopped
  on a guess;
- HOST_B's memory: the M3-derived total plus the floors available.

## 9. Caps and floors

| Item | Cap or floor | Kind | Basis |
| --- | --- | --- | --- |
| Node data (4 nodes) | the allotments: 4 × 1 GiB | P | the product's limit (run 3 peak 2.45 GB) |
| Private FoundationDB data, logs and traces | **M7 at `R_b` × 1.5**, and at most 6 GiB | E → M7 | unmeasured at 10⁵. The only figure is a budget, not a measurement: the 0.1.0 plan's 2 GiB for at most 2 × 10⁴ objects ([retest plan](phase-4.1-r110-retest-plan.md) §4.2). Extrapolated linearly it gives about 10 GiB at 10⁵ objects, above the 6 GiB cap: **the M7 gate is a real risk**, and S does not run if M7 at `R_b` × 1.5 exceeds 6 GiB |
| Process logs, samples, ledger on HOST_B | 2 GiB | P | ledger about 475 B per attempt (run 3) → about 240 MB at 5 × 10⁵; samples about 20 KB per round → about 70 MB for 15 h; logs unmeasured (M9) |
| Test directories in total (watchdog `test-dirs`) | the sum of the three rows above | P | the stop rule of plan v3 §6.2 |
| Free space, every file system the run writes | stop below **max(10 GiB, 20 %)**; the preflight requires the test-directory cap above that | P | tightened from 3 GiB per the hardening rules (two real `ENOSPC` incidents) |
| `/` of HOST_A and HOST_B (system FoundationDB on `/`) | stop below **7 %** free; the preflight requires 10 % | P (T5) | run 1 of 0.2.0: the system FoundationDB stopped answering at 5 % free on `/` |

Free space at the time of writing (2026-11-30; re-read at each
preflight, never taken from here): HOST_A's `/` about 92 % free (109 GB
of 119 GB) against the 10 % preflight floor; HOST_B's data mount 29 GB
free of 32 GB. On HOST_B's data mount the floor is max(10 GiB, 20 % of
32 GB) = 10 GiB, which leaves about 17 GiB above it for the test
directories' at most 12 GiB (4 GiB of nodes, at most 6 GiB of
FoundationDB, 2 GiB of logs and evidence).
| Available memory, any host | stop below 1 GiB (unchanged); HOST_B's preflight requires M3's total plus 2 GiB | — / P | plan v3 |
| Load per CPU, swap, iowait, OOM, hung task | unchanged | — | plan v3 §6.2 |
| Evidence on the operator's machine | 2 GiB per run; the evidence root on a file system with ≥ 20 GiB free | P | run 3: 77 MB; at most about 0.5 GB expected |
| Collection limits | `--log-cap` and `--log-total-cap` set from M9 so that no log is capped (a capped log keeps the run on the host, #54); the ledger and samples are not logs and are never capped | P | evidence tooling |

## 10. Measurement and evidence

Sampled every 15 s with the host's clock, in addition to run 3's
families:

- **Per-process RSS and CPU** of every service, the load and the sampler
  (from `/proc/<pid>/status` and `/proc/<pid>/stat` of the recorded
  identities; T3).
- **Private FoundationDB size**: `du` (apparent and allocated) of its
  data and log directories (a `dir` target; T3).
- **Background passes**: `arca_controller_pass_last_seconds{task}`,
  `arca_controller_pass_running_since_seconds`, the GC backlog, records
  pending reclaim, compaction backlog (sampled already).
- **Client latency**: every attempt's `seconds` in the ledger (recorded
  already); reported per stage and next to the passes' running gauges,
  recorded and not judged (plan v3 §8.2).
- **The delete fence and cache clean-up** (E1–E4, after 0.2.1), evidence
  only, no criterion: each node's `arca_node_delete_fence_refusals_total`,
  generation, open and hold; the controller's fence generation, open,
  nodes current and stale, refusals, metadata behind,
  `arca_controller_evict_fenced_passes_total`,
  `arca_controller_evict_stopped_passes_total`, clean-up left and refused;
  the gateway's cache clean-up left and refused. A C1b or M5 shortfall can
  then be told apart from a fence that refused or held deletes. The
  refusals' reasons are not metrics: they are in the nodes' logs, which
  the evidence keeps.

Required as evidence of the load itself, each making the criteria that
rely on it never Passed when absent:

- **The baseline probe stayed alive** (A1): the probe's failure to run
  (an exception in it) stops the run instead of ending the probe
  silently, and a run whose probe stopped early, or whose probe ticks
  are not in the ledger every 5 s (no gap above 2 intervals) from stage
  3 to stage 7, is never Passed. Run 3's ledger shows 2,358 probe GETs
  over 11,786 s with no gap above 5.7 s, but that was read from the
  ledger after the run; the 0.2.0 judge did not check it.
- **The churn completed** (A2, T8): stage 6 is "completed" only under
  the three conditions of §4.2 (its full time, not cut short by the
  live-set limit; at least 90 % of the planned PUTs and DELETEs overall
  and in every 600 s window from the churn step's start on the load's
  clock; the live set within ±5 % of L1); otherwise C4 is Inconclusive
  and C3b is never Passed (Failed on its own rule, else Inconclusive).
- The hold's and the probes' skipped ticks (0.2.0 plan §8, 2026-11-29),
  unchanged.

A1 and A2 are tool changes of the current hardening work (A PRs, numbers
to be added in §15 when they are opened); S is not run before they are
merged and pinned (§3).

Stops and evidence as the 0.2.0 campaign, unchanged: the generator's
limits, the on-host guard (heartbeat 120 s), the operator-side watchdog
every 10 s (its rules and `host-reboot`), the sentinel from setup to
teardown, the protection counters (including
`arca_node_writes_unproven_total` and strict ownership), resource stops
that also stop the services, evidence collected and verified before any
teardown removes a directory (#54, #69), and the run-number ledger.

## 11. L: the 10⁶-object stage (outline; not approved here)

Why it is not an extension of S (E, from
[after-0.2.0](../release/after-0.2.0.md#estimate-for-the-second-step-small-objects-record-bound)
and §4):

- **Load:** 10⁶ PUTs and 10⁶ verification reads at 20/s take about 14 h
  each; with deletes and churn, about 3 × 10⁶ attempts, 6 times S's cap.
  L needs a higher rate (several gateways and load generators, likely
  more than one host), and the stop rules re-derived for it.
- **Capacity:** at about 8 KiB per record, 10⁶ records on the busiest
  node need about 7.6 GiB on that node; with run 3's overlapping groups
  about 30 GiB for four nodes, more than HOST_B's data mount holds above
  its floor. A layout with disjoint groups (each node in one group)
  halves the busiest node's records but needs more nodes.
- **Metadata:** the private FoundationDB at 10⁶ objects is unmeasured
  (S's M7 at 10⁵ gives the first figure).
- **Time:** more than one 24 h approval window at today's rates.

What L's plan must decide (none decided here): hosts and placement
(HOST_A's data mount, three hosts), node count and group layout, rate
and concurrency with their stop rules, allotment per node, run and
stage maxima, the scrub at 10⁶, the evidence size. Its precondition:
an S run Passed, and M's and S's measurements reviewed.

## 12. Judgement and outcomes

- **Criteria (S):** C1a, C1b, C2, C3a, C3b, C4 and C5 of plan version 3
  with the 0.2.0 amendments ([0.2.0 plan](0.2.0-r110-plan.md) §4 and §8:
  scrub classes, strict write ownership, the commit queue's refusals,
  reboots, skipped ticks), and the judgement values of run 3
  (`judge.VALUES`: C1a 600 s and 10 %, C1b 3,000 s, `d1_chain_s` 1,500 s,
  C2's fractions and hold, C3a 600 s and 60 probes, C3b 99 %, C4 1 %/h
  and 10 % of the allotment, segment 64 MiB, allotment 1 GiB). Only
  C2's `shard_bytes_per_object` changes with the object size (§12.1);
  **no threshold is loosened.** If C1b's 3,000 s or C2's chain cannot hold at 10⁵
  records that is a result (Failed), not a reason to change the value.
- **C2 at 1 KiB** see §12.1.
- **Established** (a stage starts) only when the previous stage ended by
  its exit condition and no stop fired (plan v3 §7); stage 3 also needs
  every node strict before its first write.
- **Per-stage exit conditions:** plan v3 §7 with the S values: stage 3,
  L0 acknowledged and no deletion in progress; stage 4, D1's chain over
  (C1a, C1b judged) or C1b's deadline (the run ends); stage 5, C2 and
  C3a judged; stage 6, its full time, not cut short (A2), C3b and C4
  judged; stage 7, the settle, verification, manifests and the scrub of
  every group, C5 judged. Passing a stage's exit is not a pass of R-110.
- **Outcomes of a run:** **Passed**: every criterion Passed, no stop, the
  protections sampled over the run, the baseline probe alive (A1) and
  the churn completed (A2), the evidence complete. **Failed**: a
  criterion evaluated and not met, or any integrity or protection
  violation, whatever stopped the run. **Inconclusive**: a stop by a
  limit, the watchdog, the guard, the sentinel, a reboot, an operator
  failure, a lost monitor; a precondition not formed; missing evidence
  (a probe gap, a churn cut short, a sample gap). **Not run**: a stage
  never started. A run without `result.json` counts as Inconclusive.
- **The campaign** reports each run separately; it never pools runs, and
  a later run does not turn an earlier Failed or Inconclusive into a
  pass.

### 12.1 C2's `shard_bytes_per_object` at 1 KiB

What C2 compares it with. C2's "deleted shard bytes" rule (plan v3
§8.1) needs the sum over the nodes of the decrease of
`arca_node_capacity_bytes{kind="live"}` to reach 90 % of stage 5's
acknowledged deletes × `shard_bytes_per_object`. That gauge is the
store's **payload bytes of its live shards**: `StoreStats.live_bytes`,
"Payload bytes of live shards" (`crates/storage/src/store.rs`), summed
from each record's `payload_len` (`crates/storage/src/index.rs`, where a
put adds and a removal subtracts `loc.payload_len`), without record
headers, 4 KiB alignment or padding. The value must therefore be in the
same unit: **the payload bytes one object adds to the live gauges of
all nodes together**, not its allocated or aligned bytes. An aligned
value (a record rounded to 4 KiB, about 3 × 4 KiB) would ask the live
gauge for a decrease it never shows, so C2 would fail on a unit
mismatch, not on the product. (The review asked for the allocated,
aligned bytes; for the reason above the plan keeps the live payload for
this rule and judges the allocated side by the rules below.)

Rule, fixed now. For one object of `b` bytes in one chunk of a k + m
group, the shard length is `ceil(ceil(b / k) / a) × a`, with `a` the
erasure coder's alignment (`crates/ec/src/layout.rs`,
`StripeLayout::new`; `a` = 64 for both coders, `ALIGNMENT` in
`crates/ec/src/backend/classic.rs` and `leopard.rs`), and every one of
the k + m shards is stored as one record of that payload:

`shard_bytes_per_object = (k + m) × ceil(ceil(b / k) / a) × a`

- Run 3 (check of the rule): b = 262,144, k = 2, m = 1:
  3 × 131,072 = **393,216**, the value `judge.VALUES` carried and run 3's
  C2 passed with.
- S and M: b = 1,024, k = 2, m = 1, a = 64: 3 × 512 = **1,536 bytes**.

The group layout this depends on is pinned with the value. The rule
holds only for objects that are erasure coded in one chunk, which the
R-110 tooling arranges in both places it sets the profile
(`benchmarks/linux/r110/remote.py`, `cluster_services`): `admin
create-groups … --k 2 --m 1 --chunk-bytes <chunk_bytes> --small-threshold
0` and the gateway's `--k 2 --m 1 --chunk-bytes <chunk_bytes>
--small-threshold 0`, with `chunk_bytes` 1 MiB (§4.2). The CLI's default
`--small-threshold` is 64 KiB (`ProfileArgs` in `crates/cli/src/main.rs`):
below it an object is replicated 3 times instead of coded, so a 1 KiB
object would add 3 × 1,024 = **3,072 bytes** to the live gauges, twice
the pinned value. The configuration and the approval therefore pin
`--small-threshold 0`, k = 2, m = 1 and `--chunk-bytes` 1 MiB with the
1,536 (T2); M1's check (below) would catch a layout that differs.

When it is fixed. This value (1,536) is recorded in §15 before M, from
the code above, and pinned in the approval and the configuration (T2).
M1 checks it: over M's fill, the increase of the live gauges summed over
the nodes, divided by the acknowledged 1 KiB objects (the probe's and
any other object's payload subtracted from the ledger), must equal 1,536
within 1 % (P). If it does not, S is not run: the value is not re-derived from
M's data, the difference goes back to the maintainer.

The allocated side, not loosened. The physical return is judged by C2's
other rules, unchanged: per node `available` up by at least half the
node's freed bound, reclaimable ≤ max(2 segments, 10 % of allocated) and
`du` within 5 % of segments plus side files. At 1 KiB a record's
allocation (about 8 KiB with its delete reserve, E → M1) is several times
its payload, so the "half the freed bound" rule is easy to meet in
payload terms. The result therefore also **records** each node's
`available` gain against the deleted records × M1's allocation per
record (not judged, reported with C2); turning it into a criterion would
be a plan change before M.

## 13. Tool changes needed before M (each its own reviewed PR, tested)

| # | Change |
| --- | --- |
| A1 | the baseline probe's exception propagates and stops the run; a lost probe is never Passed (in progress; PR number in §15) |
| A2 | a churn cut short by the live limit is not "completed" (in progress; PR number in §15) |
| T1 | the campaign identifier and run IDs of §7 (M counted with S in one ledger; M judged as Complete/Incomplete) |
| T2 | the group layout pinned (k = 2, m = 1, `--chunk-bytes` 1 MiB, `--small-threshold 0`, §12.1); per-stage settings and limits from the approved configuration (today `driver.SETTINGS`, `STAGE_MAX_S`, `budget.DEFAULTS` and `judge.VALUES["shard_bytes_per_object"]` hold the 0.2.0 values and refuse anything else): the S values of §4–§5 and the 1 KiB object's shard bytes, never looser than this plan's |
| T3 | sampler targets for per-process RSS/CPU and the private FoundationDB's directories |
| T4 | the free-space floor max(10 GiB, 20 %) on every written file system (watchdog, guard, sentinel, preflight) |
| T5 | a percentage floor for `/` on the hosts with a system FoundationDB (7 % stop, 10 % preflight) |
| T6 | the approval names `tools_sha256`; the driver compares it with the tools it copies |
| T7 | the load's 1 KiB objects and the churn rate of §4.2 |
| T8 | stage 6's completion floor of §4.2 (90 % of the planned PUTs and DELETEs, each, overall and per 600 s window from the churn step's start on the load's clock), on top of A2; C3b's 99 % rule judged on the PUTs sent whether or not the floor is met (a failed rule is Failed, a met rule with the floor missed Inconclusive) |

Every change keeps the 0.2.0 tests and adds its own; none loosens a
check; the mutation list grows with each.

### 13.1 Testing the tool changes on the hosts (bounded)

The tool PRs are tested locally without hosts first (as the 0.2.0
tooling). Where a change needs a host (the sampler's `/proc` reads, the
floors, the archive check), it is tested under these bounds, which are
not a campaign run and never a source of plan values:

- **Smoke scale only:** per test attempt at most 2,000 HTTP attempts,
  500 live objects, 128 MiB written, 30 min, the 20/s bucket with burst
  5 and concurrency 4; at most 3 load-starting attempts per tool PR
  (failed ones count), one load on the hosts at a time.
- **Never the campaign load:** at most 500 objects of 1 KiB in any
  test; no fill toward the admission boundary; no D1, drain, churn or
  scrub at campaign scale.
- **Own areas only:** a private cluster in the tester's own area, never
  the campaign's run IDs, configuration, approval or evidence root.
- **No plan values from it:** nothing measured in a tool test sets or
  changes any value of this plan; only M does (§6.3).
- **Counted rules unchanged:** anything beyond these bounds, or any
  test that uses a campaign run ID or evidence root, is a counted run of
  this campaign (§7) and is recorded as a breach in §15.

## 14. What the maintainer approves

**Increases over the 0.2.0 campaign.** These are **load and time limits
under a new approval**, so that the record-bound step fits; they are not
criteria, and no judgement value changes (§12):

| Limit | 0.2.0 campaign | This campaign (S) |
| --- | --- | --- |
| HTTP attempts per run | 70,000 | 500,000 |
| Live set | 8,000 objects | 2 × L0, at most 138,000 |
| Run time | 7.5 h | 15 h |
| Stage maxima | 30, 30, 60, 60, 60, 100, 60 min | 30, 30, 150, 200, 150, 100, 240 min |
| Churn | 1 PUT + 1 DELETE per s | 5 PUT + 5 DELETE per s (planned) |

Lower or tighter than 0.2.0: bytes written (5 GiB → 1 GiB), object size
(256 KiB → 1 KiB), the free-space floors (3 GiB → max(10 GiB, 20 %), and
7 % on `/` with a system FoundationDB). Unchanged: rate 20/s, burst 5,
concurrency 4, retries, the memory, load and other stop rules.

One approval of this plan, then the per-run approvals as before:

1. **Stages:** M (§6) and S (§4, §5, §12); L is not approved.
2. **Runs:** at most 4 counted runs (M1, S1–S3), counted as §7.
3. **Binary and tooling:** candidate H (§3), the same binary for every
   run, and the tooling commit after §13, with their sha256 (§15 records
   them before M).
4. **Placement:** every test process and the load on HOST_B; HOST_A and
   HOST_C read only; the system FoundationDB `status minimal` only.
5. **Load:** M: ≤ 2 × 10⁴ objects, ≤ 70,000 attempts, ≤ 256 MiB, ≤ 4 h.
   S: rate 20/s burst 5, concurrency 4, ≤ 500,000 attempts, ≤ 1 GiB
   written, live set ≤ 2 × L0 and ≤ 138,000, run ≤ 15 h, stage maxima of §5.2; the S
   values computed from M by the formulas of §4.2, §5.2 and §9, and
   recorded in §15 before S1 (only within those formulas; anything else
   comes back for approval).
6. **Capacity:** the caps and floors of §9, and the ceilings and the
   re-approval band of `R_b` of §5.3.
7. **C2's `shard_bytes_per_object` = 1,536 bytes** for the 1 KiB object
   (§12.1), with its rule, M1's check, and the group layout it needs
   (k = 2, m = 1, `--chunk-bytes` 1 MiB, `--small-threshold 0`).
8. **The gate after M** (§6.4): S is not run if the FoundationDB size,
   memory, time, stage 7 (settle, verification at M4's rate, manifests
   and scrub within 240 min), C1b (1,200 s for D1's records) or churn
   condition fails, or `R_b` is outside its band; each comes back for
   approval.
9. **Host-side testing of the tool changes** (§13.1): smoke scale only,
   never the campaign load, never a source of plan values.
10. **Stop conditions:** those of §10 (unchanged from 0.2.0) with the
   tightened floors of §9.
11. **Judgement:** §12, values as run 3 except C2's shard bytes (item 7);
    stage 6's completion floor (§4.2).
12. **Windows:** each run's window (≤ 24 h, containing the run, its
   drain and the collection of its evidence), approved per run with its
   configuration sha256, as before.

Each per-run approval (a preflight's or a run's) carries:

- `config_sha256`, `scope`, `window_start`, `window_end`, `approved_by`
  (as before);
- `campaign` (`r110-c3`), `campaign_run` (`m1` … `s3`) and
  `campaign_slot` (the slot it takes in the attempt ledger);
- `ledger_anchor` (the attempt ledger's head when approved: sequence
  number and sha256), checked against the coordinator's record of it;
- `tools_sha256` (T6), `plan_commit` (the merge commit on main of the PR
  carrying the last §15 record merged before the approval is written;
  §15 "Candidate H fixed", item 3) and `shard_bytes_per_object` (1,536);
- the binary: for candidate H `candidate: "H"` and `binary` (`kind`
  `unpublished-candidate`, `commit`, `sha256`, `record_sha256`), equal to
  the configuration's; for a published archive `candidate: "final"` and
  `archive_sha256`;
- `pin_changes` when a pinned item changed (its §15 record), and from the
  second run of M or S on the `rerun` record.

The configuration it names fixes `attempt_ledger` and `evidence_root`
(the campaign's one ledger and evidence root), the host roles, the
binary (with `remote.build_record_path` for candidate H) and every value
of §4–§12.

## 15. Records and deviations

### 2026-11-30, before approval: review of PR #85 (all before any run)

Tightening or clarifying; no run had been made.

1. C2's `shard_bytes_per_object` defined (live payload bytes, the unit
   of the live gauge), its rule fixed and its value for 1 KiB, **1,536
   bytes**, recorded here before M, checked by M1 and pinned in the
   approval (§12.1). The allocated side stays judged by C2's
   `available`, reclaimable and `du` rules, and the gain against the
   allocation per record is recorded.
2. The achieved churn rate is an estimate (M4); stage 6 is completed
   only with ≥ 90 % of the planned operations, overall and per 600 s
   window, and A2's evidence (T8) (§4.2).
3. §14 lists the limits that increase over 0.2.0 as load limits under
   a new approval, not criteria.
4. Host-side testing of the tool changes bounded (§13.1).
5. The "stated factor" clause removed: maxima only go down after M;
   absolute ceilings for the `R_b`-derived values; re-approval when
   `R_b` is outside [0.74 × 10⁵, 1.15 × 10⁵] (§5.3).
6. Wording of the churn's pipeline bytes; the scrub gate aligned with
   stage 7's 240 min (85 min, stage 7 not raised); a C1b gate from M5; the
   verification step's ledger memory in M3 (§6.1, §6.4).
7. The FoundationDB budget's linear extrapolation (about 10 GiB) stated
   against the 6 GiB cap; the hosts' free space at the time of writing
   (§9).
8. The approval lists the shard bytes, the M gate and the tool-testing
   rule (§14).

### 2026-11-30, before approval: re-review of PR #85 (wording, all before any run)

1. §12.1 and T2 pin the group layout that makes 1,536 bytes hold
   (`--small-threshold 0`, k = 2, m = 1, `--chunk-bytes` 1 MiB, as the
   R-110 tooling creates the groups and starts the gateway); the CLI
   default of 64 KiB would replicate a 1 KiB object 3 times (3,072
   bytes), which M1's check would catch.
2. The C1b gate states that the 3,000 s are counted from D1's last
   delete and recomputes the time left with D1's own delete time (about
   850 s): about 1,710 s for D1's last records; the 1,200 s gate stays.
3. The stage 7 gate is the sum of the settle, the verification at M4's
   GET rate and the manifests and scrub against 240 min, so a slow
   verification also stops S.

### 2026-12-01, before approval: A1 and A2 merged (inputs, no run)

No run made; no value of this plan moved.

1. **A1** merged as [#88](https://github.com/akam1o/arca-lake/pull/88) (merge `6aaf39c7`) and **A2** as
   [#89](https://github.com/akam1o/arca-lake/pull/89) (merge `194f6482`), both tooling only
   (`benchmarks/linux/r110/`). They are prerequisites of §3's tools
   row; the tools commit pinned for M and S comes after them and after
   T1–T8.
2. **Tool conditions they introduced** (inputs to this plan's estimates;
   recorded in the [0.2.0 plan](0.2.0-r110-plan.md) §8, 2026-11-30):
   - **A slot reserved for the baseline probe** from stage 3's
     `start-probe` to the load's end: the other requests share 3 of the
     4 concurrency slots. The main effect is on stage 4's fill (in run
     3's terms up to 4/3 as long); stages 5 and 7 were rate-limited. M4
     measures the rates and answer times with the probe running (§5.2,
     §6.1).
   - **Token priority for the probe:** a reserved permit waiting for a
     rate token takes the next one before any other request; rate and
     burst unchanged.
   - **A whole-run churn floor:** stage 6 is completed only with at
     least 90 % of the planned iterations (`judge.churn_floor`, exact
     arithmetic) on the planned schedule, cross-checked against the
     configuration's churn plan. The per-600 s-window floor and the
     DELETE count of §4.2 remain T8.
3. A lost or stuck baseline probe now stops a run as a tool failure
   (`load-error`, Inconclusive), and a churn cut by the live-set limit
   stops it as a limit (`live-limit`, Inconclusive); neither is ever
   Passed. Runs 1–3 of 0.2.0 are not re-judged.

### 2026-12-01, before approval: T1, T2, T6, T7 in the tooling (no run)

No run made, no host contacted for the campaign; no value of this plan
moved. The tool changes fix, before use, the formulas, rounding and
ceilings this plan states, and where the plan's own numbers do not agree
they take the tighter reading and say so here.

1. **Run IDs and the attempt ledger (T1, §7).**
   `r110-c3-m1|m2-<UTC time>` and `r110-c3-s1|s2|s3-<UTC time>`
   (`campaign.RUN_ID`; the time must be a real UTC time). One ledger for
   M and S at the path the configuration names (`attempt_ledger`, created
   once and anchored by each approval: see the review record below): one
   JSON line per event, each with its sequence number and the sha256 of the line
   before it, appended under a lock and `fsync`ed.
   - A `contact` line is written **before a preflight's or a run's first
     contact with a host**, after the configuration and the approval were
     accepted: from then on the run's slot is consumed, whatever follows
     (a failed preflight, an abort, an operator failure). An attempt
     refused before that line (a refused configuration or approval)
     consumed nothing. This is stricter than §7's "first contact": the
     line comes just before it.
   - A run's preflight and the run share one slot (the same run ID);
     preflights may repeat until the run, a run never repeats.
   - Slots: at most 4 run IDs, ever. M1 first; M2 only if M1 is not
     Complete, and it takes S3's slot (S3 is then refused); S1 only after
     a Complete M (M2's if made, else M1's); S2 after S1; S3 after S2. A
     second run ID for a run already in the ledger (a new time, a new
     session) is refused: the ledger is the only state and it is read
     again for every command.
   - "Complete" for these rules: the ledger's `verdict` line for the run
     (written by the driver at the run's end) whose `result.json` still
     has the recorded sha256 and outcome. Anything else (no verdict, a
     changed or missing result) is not Complete.
   - The ledger refuses everything when it cannot be read, its chain is
     broken, its last line is torn, or an `r110-c3-*` directory or
     preflight record in the evidence root is not in it. `collect` and
     `teardown` of a third-campaign run need its `contact` line.
   - M2, S2 and S3 need the previous run's rerun record (as 0.2.0 plan
     §3) with its evidence and in the approval; M2's is M1's (a rerun of
     M, so the same rule).
2. **M's verdict (T1, §6.3).** `judge.judge_m`: **Complete** only when
   every measurement M1–M9 was made (below), the run was not stopped,
   nothing was found (a protection counter, a node not strict, a key
   differing, a manifest or scrub finding, an integrity stop) and the
   evidence is complete; **Not run** when no stage with load started;
   otherwise **Incomplete**, the missing values listed. Never Passed, no
   criterion. A finding makes M Incomplete (it goes back to the
   maintainer; S needs a Complete M).
3. **M's stages (§6.2, defined for the tool).** The plan gives M's limits,
   not its steps; within them the tool runs: 1 preflight, 2 smoke (as
   S); 3 the empty point (every target sampled fresh), PUT 9,999 fill
   objects and the baseline object (10,000), the baseline probe started,
   quiet, point 1; 4 PUT 10,000 more, quiet, **point 2 at 2 × 10⁴ live
   objects** (every PUT of a new key comes before any delete); 5 7,000
   deletes of the oldest fill objects; 6 the churn at S's planned 5 PUT +
   5 DELETE per second for one 600 s window (3,000 + 3,000), its PUTs
   writing again 3,000 of the keys stage 5 deleted (no new object), then
   the 10⁴ deletes' chain to quiet (D1's chain time, as stage 5 of S); 7
   verification of every key, the settle, the manifests and the scrub of
   every group, timed. Totals: 20,000 objects (distinct keys), live at
   most 20,000, 10,000 deletes (7,000 + 3,000), about 57,000 attempts
   (20,000 + 3,000 PUTs, 10,000 DELETEs, about 20,000 verification GETs,
   about 2,900 probe GETs over 4 h, 1,020 for the smoke) under 70,000.
   M1's three points are §6.1's: 0, 10⁴ and 2 × 10⁴.
   Measurements: M1 and M2, every node's live, available and allocated
   capacity, live bytes and index entries sampled at each of the three
   points; and §12.1's check (live gauges' increase from point 0 to point
   1 per acknowledged object against 1,536, within 1 %), recorded, not
   part of Complete. M3, every process target, the host's memory over the
   run and the load during its verification (T3's targets). M4, PUTs,
   DELETEs and verification GETs answered, and the churn on its planned
   schedule. M5, from the bulk deletes' end to the quiet point after the
   churn: the reclaimed counter covered and the passes' durations sampled.
   M6, the manifests' and the scrub's times with both complete. M7, the
   private FoundationDB's directories (T3's targets) and M8 the node
   directories sampled over the run. M9, the ledger's bytes per attempt
   and the samples' bytes per round from a complete collection.
4. **Values from the configuration (T2, §4.2, §5, §12.1).** The third
   campaign's configuration states them and the driver accepts only the
   plan's (`campaign.validate`); the 0.2.0 configurations validate as
   before.
   - Every run: four 1 GiB nodes, segment 64 MiB, retention 600 s, skew
     60 s, `chunk_bytes` and the admission's 1 MiB, **object 1,024 bytes,
     k = 2, m = 1, `small_threshold` 0** (the cluster's groups and the
     gateway are started with these values from the configuration), the
     churn rate 5 (T7) and `judgement.shard_bytes_per_object` stated as
     **1,536** = `(k + m) × ceil(ceil(b / k) / 64) × 64`
     (`judge.shard_bytes_per_object`; run 3's 393,216 is the same rule).
   - S: `r_b` (M1's, an integer) in [74,000, 115,000]; `l0` = ⌊3/5 ×
     `r_b`⌋, `d1` = ⌊3/20 × `r_b`⌋, `stage4_max_new` = ⌊3/5 × `r_b`⌋, `l1`
     = ⌊3/10 × `r_b`⌋, exact arithmetic, **rounded down**, each equal to
     its formula and at most its ceiling (69,000, 17,000, 69,000, 34,000);
     the live-set limit at most 2 × `l0` (138,000 at most). **A value
     whose formula is above its ceiling is refused, never clamped.** The
     §5.3 ceilings are rounded down from the fractions at 115,000 (17,250
     and 34,500 give 17,000 and 34,000), so `r_b` above **113,336** is
     refused although inside the band: `l1` would be above 34,000 from
     113,337 and `d1` above 17,000 from 113,340. That is the tighter
     reading; a wider one would be a plan change. Churn 5,400 s.
   - M: 9,999 + 7,000 fill objects, 7,000 deletes, a 600 s churn (above);
     live set at most 20,000.
   - Limits (`budget.CEILINGS`, also enforced by the load and the guard
     on the host): M ≤ 70,000 attempts, 256 MiB, 4 h; S ≤ 500,000
     attempts, 1 GiB, 15 h; both 20/s, burst 5, concurrency 4. The smoke
     stage's shares keep their attempts (1,020) with one object's body
     per attempt (1,020 KiB). Stage maxima at most 30, 30, 150, 200, 150,
     100, 240 min (M and S); the run at most M's 4 h or S's 15 h.
   - The test directories: `fdb_dir_cap_bytes` at most 6 GiB, and
     `max_test_dir_bytes` at most 4 × 1 GiB + that cap + 2 GiB (§9).
   - Not enforced by the tool: §5.1's estimate of the planned attempts
     (an estimate, not a formula of this plan).
5. **Tools' sha256 (T6, §3).** The tools are every `*.py` file directly in
   `benchmarks/linux/r110/` (not `tests/`), sorted by name; the tree's
   sha256 is that of the lines `<sha256 of the file>  <name>\n`
   (`evidence.tools_sha256`, unchanged; `driver.py check` prints it). The
   approval names it (`tools_sha256`); the driver computes it at each
   preflight and run and refuses another. The setup checks each file it
   copies to the host against the same digests before sending it and
   reads the copies' sha256 back on the host; any difference fails the
   setup and the run (Inconclusive, before any load). The ledger records
   each run's archive and tools; a later run on another one needs
   `pin_changes` naming the §15 record (§3).
6. **The approval of the third campaign** also carries `campaign`
   (`r110-c3`), `campaign_run` (`m1` … `s3`), `archive_sha256` (the
   configuration's), `candidate` `final` (the published archive),
   `tools_sha256`, `plan_commit` and `shard_bytes_per_object` (1,536).

Tooling: `campaign.py` (new), `driver.validate`, `driver.main`,
`driver.m_stages`, `Run.m3`–`Run.m6`, `judge.judge_m`,
`judge.shard_bytes_per_object`, `budget.CEILINGS`, the load's and the
guard's `--campaign`, `SshCluster.copy_tools`; tests in `test_c3`;
twenty-seven `tests/mutate.py` entries.

### 2026-12-01, before approval: T3, T4, T5 in the tooling (no run)

No run made; no value of this plan moved.

1. **Per-process samples (T3, §10).** For the third campaign's runs the
   sampler reads, every 15 s, each process of the run named by its service
   record (`services/<name>.json`: the private FoundationDB, the four
   nodes, the controller, the gateway, the load and the sampler itself):
   `rss_bytes` (`VmRSS`), `cpu_seconds` (user and system time) and
   `threads`, only after checking that the pid's start time is the
   record's and that its command line holds the expected words in order
   (the binary and subcommand with its port; the load's and the sampler's
   own arguments). The first command line that matches is kept and every
   later read must show the same one. A record not readable, a process
   gone, another start time or another command line is an `error` with no
   value, never 0. Also `host` (`mem_available_bytes`, `mem_total_bytes`)
   and the private FoundationDB's `fdb-data` (`<fdb>/d`, its data and
   transaction logs) and `fdb-trace` (`<fdb>/l`, its trace files)
   directories (apparent and allocated bytes, as the node directories).
   These are the targets M3 and M7 need (§6.1); the 0.2.0 configurations
   sample as before.
2. **Free space (T4, §9).** `common.free_floor` = max(GiB, ⌈per cent ×
   size⌉). The configuration states `stop_rules.guard.min_free_gib` ≥ 10
   and `min_free_pct` ≥ 20; the guard and the sentinel (`--min-free-pct`,
   refused below 10 GiB or 20 % for the campaign) stop the run below it on
   the load host's data mount, the watchdog does on the same mount and on
   the operator's file systems the run writes (its own directory and the
   evidence root). The preflight requires the load host's data mount to
   hold `max_test_dir_bytes` above that floor, the operator's directory
   the floor, and the evidence root also at least 20 GiB (§9).
3. **The root with a system FoundationDB (T5, §9).** The configuration
   states `root_min_free_pct_system_fdb` ≥ 7 (the watchdog stops below
   it on every host in `system_fdb_hosts`) and
   `preflight_root_min_free_pct_system_fdb` ≥ 10 and not below the stop's
   (the preflight refuses below it). Every host's root keeps its 3 GiB as
   before.
4. **Host test (§13.1).** One smoke attempt on HOST_B in the tester's own
   area, with no cluster, no load and no HTTP request: the proc target on
   a process of its own (sampled; refused on another command line,
   another start time and once killed), the host and directory targets,
   the floors with the real file system, the watchdog's and the
   preflight's size readings, and the tools' copy read back. Nothing from
   it sets a value of this plan.

5. **After the independent review of #102.** The configuration names the
   hosts' roles (`host_roles`: HOST_A, HOST_B, HOST_C); the load host must
   be HOST_B and `system_fdb_hosts` must hold HOST_A and HOST_B, so their
   root floors cannot be dropped by leaving one out. The preflight also
   detects a system FoundationDB on every host, read only (its
   `/etc/foundationdb` files, an `fdbmonitor`, an `fdbserver` of
   `/etc/foundationdb`, also as `--cluster-file=/etc/foundationdb/…`; a
   test's private FoundationDB is not one) and refuses when the detection
   disagrees with `system_fdb_hosts` either way or cannot be made (an
   `/etc/foundationdb` that cannot be read is not taken as absent). The operator's free-space check walks up from the
   absolute path of a directory not made yet (a relative evidence root
   never ended the walk before).

Tooling: `sampler.ProcReader`, `sampler.read_host`,
`SshCluster.measurement_targets`, `common.free_floor`,
`guard.low_on_space` and `--min-free-pct`, the watchdog's
`data_min_free_*`, `root_min_free_pct_system_fdb` and `local_paths`,
`SshCluster._space_c3` and `_local_space`; tests in `test_c3_hosts`;
sixteen `tests/mutate.py` entries.

### 2026-12-01, before approval: T8 in the tooling (no run)

No run made; no value of this plan moved. §4.2's completion floor, fixed
for the tool:

1. **What is counted.** Stage 6's PUT intents and DELETE intents, each
   separately, from the ledger: an operation's first attempt (`intent`,
   kind `op`, attempt 1) of stage 6, once per operation. A retry after a
   refusal is the same operation, not a new intent; the baseline probe's
   GETs and stage `5-tail`'s deletes are not the churn's.
2. **The floors**, from the run's configured churn (5,400 s at 5
   iterations per second, one PUT and one DELETE each), in exact
   arithmetic, rounded up: overall ⌈0.9 × 5,400 × 5⌉ = **24,300** each,
   and in each of the **9** windows ⌈0.9 × 600 × 5⌉ = **2,700** each
   (`judge.churn_window_floors`). The churn must be whole 600 s windows.
3. **Time base: the load's clock.** The intents' `wall_ms` are written by
   the load process on its own wall clock, and the windows start at the
   churn step's start on that same clock (the load's `start_wall_ms` for
   the step). The driver's stage start is the same moment only through a
   clock offset measured over ssh (and some seconds earlier, by the step's
   delivery), so it is not used: one clock for the boundaries and the
   intents leaves no offset error at a boundary. The load also records the
   churn's end on that clock and its length on its monotonic clock; if
   they differ by more than 1 s the wall clock moved during the churn and
   no intent is placed (not established).
4. **Windows** are half-open, [start + 600 i s, start + 600 (i + 1) s),
   i = 0 … 8: an intent exactly on a boundary belongs to the later window
   only; one at or after start + 5,400 s, or before the start, to none and
   not to the overall count, which is the sum of the windows (the same
   interval, never counted twice).
5. **Established** only when both PUT and DELETE meet the overall floor
   and every window's floor; anything missing (the ledger not read, the
   churn's start, end or length not recorded, an intent without a time)
   or a churn plan that is not the configuration's is never established.
   For S the driver then marks stage 6 not completed (the run ends at
   stage 6, as A2's floor), and C3b and C4 recompute it from the ledger on
   a timeline marked `churn_windows_required` and are Inconclusive without
   it. This is apart from C3b's own rule (99 % of the PUTs acknowledged),
   judged only once the churn is established. *(Superseded by "T8 after
   its independent review", item 1: C3b's rule is judged whether or not
   the churn is established.)* M records its churn's one
   window for the gate (§6.4: 5+5/s sustained); it is not part of M4's
   "measured". Timelines without the mark (the 0.2.0 driver's) are
   judged as before.

Tooling: `judge.churn_windows`, `judge.churn_not_established`, the
churn step's `start_wall_ms`, `end_wall_ms` and `monotonic_s`,
`Run._churn`; tests in `test_c3_churn`; eleven `tests/mutate.py`
entries.

### 2026-12-01, before approval: T8 after its independent review (no run)

No run made; no value of this plan moved. Changes to T8 (#103):

1. **A product failure is not masked.** The churn sends a DELETE only
   while the live set is above L1; at the minimum, an iteration whose PUT
   was not acknowledged leaves the live set as it was and sends no
   DELETE. A product that does not acknowledge about 10 % of the PUTs
   therefore leaves every window short of DELETEs. C3b now judges its 99 %
   rule on the PUTs that were sent, whether or not the churn was
   established: a rule that fails is **Failed**; a rule met on a churn
   not established is Inconclusive; never Passed without the floor. C4
   stays Inconclusive without it. Stage 6's schedule
   (`schedule_completed`: A2's end and floor) is recorded apart from its
   completion (which also needs T8).
   **What C3b judges** (unchanged rule, stated): stage 6's PUT
   operations, each by its first attempt's outcome (acknowledged or not;
   a refusal on any attempt also fails it), at least 99 % acknowledged.
   The success of the churn's DELETEs is not judged by C3b; they count
   only for T8's floor (sent, by first attempt).
2. **Attribution.** The load records, per 600 s window, why an iteration
   sent no DELETE (`put-not-acknowledged` or `at-min-live`); the judge
   lists, from the ledger, the PUT operations never acknowledged per
   window (a PUT counts as acknowledged there if any of its attempts
   was, unlike C3b's first-attempt rule: the attribution is evidence of
   why no DELETE was sent, not a judgement) and the windows whose DELETE
   shortfall they account for. This is evidence only: such a churn is
   never established.
3. **S's plan required.** On S's timeline the configured churn must be
   5,400 s at 5 per second (not only equal to the churn step's own).
4. **Wording.** §4.2, §10 and §13 say where the windows start: the churn
   step's start on the load's wall clock, not the driver's stage start.
5. Tests: a ledger written by the load's own churn with about 14 % of the
   PUTs unanswered (C3b Failed, the DELETE shortfall attributed in all
   nine windows) and a 700 s stall with every request acknowledged (C3b
   Inconclusive); the boundary tests assert where the intent went (no
   window, not the last one). Six more `tests/mutate.py` entries (the
   windows' lower and upper bounds among them).

### 2026-12-01, before approval: T1 after its independent review (no run)

No run made; no value of this plan moved (item 3 restores one). Changes
to T1 (#101):

1. **The attempt ledger fails closed.** It lives at one path named by the
   approved configuration (`attempt_ledger`), independent of the evidence
   root, and is created once by `driver.py init-ledger` (refused if the
   file exists); a missing ledger refuses every preflight and run. Its
   first line is the campaign's `init` (with a random nonce). Every
   approval of a preflight or a run names the ledger's head when it was
   written (`ledger_anchor`: sequence number and sha256 of that line);
   the claim refuses unless that line is in the ledger unchanged and only
   the same run's own lines follow it. A ledger deleted, re-created,
   truncated or replaced, or a new evidence root, gives no slot back
   *(as far as it can be detected locally: corrected by the re-review
   record below)*.
2. **One Passed S ends the S runs.** S2 and S3 are refused when the
   previous S run's verdict is Passed, and also when it is not recorded
   (fail closed). A run that left no verdict (the driver ended first) is
   recorded by `driver.py close`: the outcome of its `result.json` if
   there is one, else Inconclusive (S) or Incomplete (M) with no result —
   never Passed or Complete, and not valid any more if a result appears
   later. *(Changed by the re-review record below, item 5: `close`
   refuses a run with a `result.json` the driver did not record.)*
3. **M's third point restored to 2 × 10⁴.** The 17,000 of the first
   version is withdrawn: M's stages now make every PUT of a new key before
   any delete and the churn writes again keys already deleted, which keeps
   §6.2's 2 × 10⁴ objects, 10⁴ deletes and 70,000 attempts (item 3 of the
   T1 record above, rewritten).
4. **Integers only** for the configuration's settings and S's values
   (`2.0`, `1024.0` or a boolean refused).
5. **S needs T8.** An S configuration states `churn_window_s` 600 (T8's
   windows) or is refused, and the judge never passes an S timeline of
   this campaign that does not require them.
6. Tests: a missing ledger, a second `init`, a new evidence root, a
   truncated and a re-created ledger against the anchor, a stale anchor,
   a Passed S and an unrecorded S, `close`, no M after an S, the contact
   line synced (file and directory) under the exclusive lock before the
   claim returns; seventeen more `tests/mutate.py` entries.

### 2026-12-01, before approval: T1 after its re-review (no run)

No run made; no value of this plan moved. The re-review of #101 showed
that a run approved at the ledger's `init` line, claimed, its verdict
recorded, and the ledger cut back to that line, could be claimed again
with the same approval and another evidence root. Changes:

1. **A first contact only at the approved head.** Each approval names the
   slot its run takes (`campaign_slot`) and the ledger's head when it was
   written (`ledger_anchor`). A run's first contact (its first `contact`
   line) needs the ledger's head to be exactly that anchor, with no line
   after it (not even the same run's), and the slot to be the approval's.
   The run's later contacts (its preflight again, its run) need the
   anchor's line unchanged, no other run's line after it, and the head to
   be the run's own last line, the head its own claim wrote; the claim's
   head is also saved with the run's evidence (`ledger-head.json`). That
   file is evidence only: the later-contact rule is enforced from the
   ledger and its sidecars, never from it.
2. **A sidecar per line, written once.** Before each line is appended,
   a file named by its sequence number is created exclusively next to the
   ledger (`<ledger>.heads/`), holding the line's sha256; `init` creates
   the directory and refuses if it or the ledger exists. Every read checks
   that the sidecars name exactly the ledger's lines, each with its
   sha256: a truncated ledger (a sidecar beyond its end), an edited line
   or a lost sidecar refuses everything, and a line number is never
   written twice. The review's probe is refused.
3. **The evidence root is the approved configuration's** (`evidence_root`);
   `--evidence` may only repeat it.
4. **What this protects against, and what it does not.** The ledger, its
   sidecars and the anchors protect against accidental loss, session
   restarts, renamed or new evidence roots, a reused approval and an
   agent's mistakes, and they fail closed. A deliberate rewrite of both the
   ledger and its sidecars by whoever controls the operator's machine is
   **not detectable locally**. The out-of-band record is the
   coordinator's: its state record of the ledger's head (sequence number
   and sha256) after each claim and verdict, which each approval's anchor
   must match, and the public records PR that lists every run of the
   campaign. The earlier text ("a ledger … truncated … gives no slot
   back") holds only within that limit.
5. **A result the driver did not record is not trusted.** The driver
   writes `result.json`'s sha256 into the verdict line at the run's end.
   `close` records Inconclusive (S) or Incomplete (M) only for a run with
   no `result.json`; it refuses one with a `result.json` the driver did not
   record, and a result that appears after such a close makes the run's
   verdict unknown. Either way the next S run is refused until a §15
   repair decides (fail closed).
6. **M's measurements and S (§6.1, §6.4).** In M, the reclaim M5 measures
   runs from the bulk deletes' end (stage 5) through the 600 s churn
   (stage 6) to the quiet point, so it is mixed with the churn's traffic
   and covers its 3,000 deletes too; and M's churn PUTs write again keys
   the bulk deletes removed, where S's churn writes new keys. The
   feasibility report after M states both when it extrapolates M5's
   reclaim rate and M4's churn rate to S.
7. Tests: the review's probe; an edited line, a lost sidecar and a sidecar
   beyond the ledger's end; a re-created ledger grown to the anchor's
   length; a later contact after another run's line; the approval's slot;
   the evidence root from the configuration; the run's saved head;
   `close` with a result the driver did not record. Eight more
   `tests/mutate.py` entries (a sequence number written twice is refused
   by the exclusive create, a second layer behind the sidecar check, not
   listed).

### 2026-12-01, before approval: T1 after its third review (no run)

No run made; no value of this plan moved.

1. **The one repair of the ledger: an orphan sidecar.** A claim or a
   verdict that ends (a crash, a full disk) after creating its line's
   sidecar and before appending the line leaves one sidecar beyond the
   ledger's end; every read and claim then refuses (fail closed). Such a
   claim never reached a host, so it spent no slot. The repair is
   `driver.py repair-orphan-sidecar CONFIG` (local, no host), which
   removes that sidecar only when all of these hold, and otherwise
   refuses and changes nothing:
   - the ledger reads whole (its chain intact, no torn line);
   - every line has its own sidecar with its sha256;
   - exactly one more sidecar exists, numbered the line after the last,
     naming that number and a sha256 that is no line's.

   No line of the ledger is changed. The command prints what it removed
   and the ledger's head; both are recorded in a dated §15 section and in
   the coordinator's record of the head before the next claim. Anything
   else (a torn line, a line differing from its sidecar, several extra
   sidecars, a missing one) has no tool repair: it stops the campaign for
   the maintainer (§15).
2. **`ledger-head.json` is evidence only** (the T1 re-review record above,
   item 1, says so too).
3. Tests: the wedge after a claim cut between its sidecar and its line,
   its repair (the ledger's bytes unchanged, the run then claimed in the
   same slot), and the repair refused for every other state; three more
   `tests/mutate.py` entries.

### 2026-12-02, before approval: Target changed to an unpublished candidate H (no run)

No run made; no host contacted for the campaign; no value of this plan
moved except the target binary, by the user's instruction of 2026-12-01.

1. **The target.** For this campaign, "the published 0.2.1 archive" of §3
   and §14 is replaced by **candidate H**: a reviewed, CI-green commit of
   main, namely the merge commit on main of the PR that records this
   change. It is built as an **unpublished** candidate binary by the
   verification build path, not by `deploy/release/package.sh` (whose
   release checks are not loosened: it refuses while the CHANGELOG has
   `[Unreleased]` content, by design): `driver.py build-candidate CONFIG
   --execute` copies the full commit to HOST_B with `git archive`, builds
   with `cargo build --release --locked -p arca-lake --features fdb`,
   `CARGO_INCREMENTAL=0` and the repository's pinned toolchain
   (`rust-toolchain.toml`), installs the binary at the configuration's
   path, removes the target directory and writes the build record next to
   it. H's `--version` prints 0.2.1; it is **not** the published 0.2.1,
   and the evidence and results name it "candidate H (unpublished)" with
   its commit and "not the published 0.2.1". M and S run the same binary
   and the same tools.
2. **The build record** (JSON, pinned by its sha256): `kind`
   (`unpublished-candidate`), `source_sha`, `binary_sha256`, `version`,
   `command`, `features`, `rustc` (`rustc -vV`), `cargo`,
   `cargo_lock_sha256`, `target`, `built_on` (HOST_B), `built_at`,
   `glibc_max` (the highest `GLIBC_` version the binary needs), `ldd`,
   `published: false` and a `note` saying it is not the published 0.2.1.
3. **Checks.** The configuration names `binary.kind`
   (`unpublished-candidate`), `commit`, `sha256`, `record_sha256` and
   `remote.build_record_path`, and no archive. The approval names the same
   four (`binary`) and `candidate: "H"`. Every preflight (also a run's
   stage 1) reads the record and the binary's sha256 on HOST_B again and
   refuses a missing record, another sha256, another kind, another
   commit or binary, or `published` not false. The attempt ledger records
   each run's binary (kind, commit, sha256, record sha256) and refuses
   another one for a later run unless the approval names a §15 pin change,
   which keeps the attempt budget. A published archive (kind
   `published-archive`, as the 0.2.0 configurations) is still accepted.
4. **Next record.** H's commit, its binary's and its record's sha256 and
   the tools' sha256 are recorded in a following dated section before M.
5. **Window.** A third-campaign run's approved window must also hold the
   collection of its evidence after the drain (S: 15 h + 30 min + 30 min).
6. **E1–E4 evidence** sampled as §10 says (no criterion).
7. **Mutation survivors** of the full run on the T1–T8 tooling (all also
   survive on main before T1–T8):
   - the campaign's own limit check (`campaign.validate`) and the
     approval window's 24 h bound and end check now have tests that kill
     their mutants (`test_c3_binary`);
   - "driver: stage 7 stop unseen" survives: a stop during stage 7's
     verification is also seen by the next `_stopped` check a few lines
     later, before the manifests and the scrub, so removing the first
     check changes nothing observable;
   - "driver: approval scope unchecked" survives because the tests'
     approvals with a malformed scope are also refused for their missing
     campaign fields. Without the check, a scope given as a string would
     be matched as a substring (`"preflight" in "preflight-only"`); the
     check stays, and this test gap is recorded, not closed here;
   - "A2: a short schedule taken as done" survives: the load reports
     `schedule-done` only once its loop has run the planned seconds, so
     the driver's seconds check is a second layer behind that end reason
     (and A2's iteration floor);
   - "driver: looser limits accepted" and "driver: NaN limits accepted"
     (0.2.0's limits) survive behind `budget.allocate`, as recorded.

Host test (§13.1): the record's host-side reader (`candidate.FACTS`) run
once on HOST_B in the tester's own area against a system binary and a
dummy `Cargo.lock` (no build, no cluster, no load): every field read.
Candidate H itself is built only after this change is merged (H is its
merge commit).

Tooling: `candidate.py` (new), `driver.py build-candidate`,
`SshCluster._build_record`, `remote.FENCE_FAMILIES`,
`campaign.binary_pin`; tests in `test_c3_binary`; fourteen
`tests/mutate.py` entries (twelve new, two moved to the tests that kill
them).

### 2026-12-02, before approval: candidate H after its independent review (no run)

No run made; no value of this plan moved. Changes to the candidate H
tooling (#104):

1. **When a build may run.** `driver.py build-candidate` refuses while a
   run of the campaign may be under way: the attempt ledger's last line is
   a run's contact with no verdict or close after it; an R-110 watchdog is
   live on the operator's machine; a campaign directory (`r110-c3-*` under
   the data mount, or the configuration's run or FoundationDB directory)
   exists on HOST_B, or a process there names the campaign, those
   directories or the binary's path. It never replaces a binary in place:
   the binary's path is named by its commit (`arca-lake-<commit>`, checked
   in the configuration too), the build refuses when that path or the
   record's exists, and it installs by a hard link of a new file. A
   deliberate rebuild needs a new path and a §15 pin change.
2. **The build's environment.** The build runs under `env -i` with only
   `HOME`, `PATH` (`~/.cargo/bin`, `/usr/bin`, `/bin`), `CARGO_INCREMENTAL=0`
   and `CARGO_TARGET_DIR` set, so nothing of the host's shell (`RUSTFLAGS`,
   `CARGO_ENCODED_RUSTFLAGS`, `RUSTC_WRAPPER`, `RUSTC`, `RUSTUP_TOOLCHAIN`,
   `CARGO_BUILD_*`, `CARGO_PROFILE_*`, `CARGO_TARGET_*`, `CC`, `CXX`, `AR`,
   `CFLAGS`, `CXXFLAGS` and their target forms) reaches cargo. It refuses
   when a cargo configuration exists in the cargo home or in `.cargo` of
   the build directory, the copied source or any parent (checked before
   and after the source is copied). The record adds `main_at_build`,
   `rustup_active_toolchain`, `toolchain_file_sha256`, `cargo_configs`
   (empty, or the record is refused) and `build_env`. `package.sh` is
   unchanged.
3. **A commit of main.** The build refuses a commit that is neither
   `origin/main` (as the operator's repository has it) nor one of its
   ancestors, and records `origin/main`'s commit then.
4. **The binary at the run.** Each arca-lake service's `/proc/<pid>/exe`
   (by its recorded pid and start time) is hashed at stage 3's start, and
   the binary file again at the run's end; both are in the timeline. A
   difference from the approved sha256, or a hash not read, keeps an S run
   from Passed and an M run from Complete (`judge.binary_unverified`).
5. **What the link rests on.** The commit-to-binary link rests on the
   build record the tool writes on HOST_B and on the approver pinning the
   sha256 values `build-candidate` prints (the binary's and the record's)
   in the configuration and the approval; nothing re-derives the binary
   from the commit later. Anyone who controls HOST_B between the build and
   a preflight could replace both the binary and its record, and the
   preflight would then refuse them only through the pinned sha256 values.
6. Tests: each refusal of the build, the build's environment and install,
   `origin/main`'s ancestry on a repository of the test's own, the record
   refusing a configured build, the binary at the run (judged, and the
   host script against a process of the test's own, on Linux); sixteen
   more `tests/mutate.py` entries (the host script's start-time check
   needs `/proc`: checked on Linux (HOST_B), not run by CI, which runs the
   unit tests only, never `mutate.py`).

### 2026-12-02, before approval: candidate H after its re-review (no run)

No run made; no value of this plan moved.

1. **The build's pre-check never takes itself for the campaign.** It
   looks for processes naming the campaign, its directories or the
   binary's path. Its paths were on its own command line under the ssh
   session's shell, so on the host it always found itself and refused
   (the tests had replaced it with a fake). The paths now go on stdin with
   the script (`candidate.precheck`), and the script's own process and
   all its ancestors are left out. A real test runs it as the build does
   (`sh -c "python3 -I -"`), also with the paths on its command line, and
   finds a process of its own whose command line names the binary's path
   while not finding itself (Linux `/proc`: on HOST_B and in CI).
2. **Cargo's home.** The build (`env -i`) uses `~/.cargo`; the pre-check
   reads `~/.cargo` and refuses when `CARGO_HOME` is set to anything else
   (a configuration there would not be seen).
3. **Every service's binary.** The timeline records which services were
   expected (the four nodes, the controller and the gateway running the
   approved binary; the private FoundationDB's `fdbserver`, hashed as
   evidence). A service missing from the hashes, or the list missing, is
   not shown (never Passed or Complete).
4. **Mutants that need `/proc`.** CI runs the unit tests, not
   `tests/mutate.py`. The mutants whose tests need Linux `/proc` (the exe
   script's start time, the pre-check's own processes, another
   `CARGO_HOME`) are run on HOST_B in the tester's own area (unit tests
   only, recorded in its smoke ledger), not by CI; the entries say so.

### 2026-12-02, before approval: R_b derivation fixed (no run)

No run made; no value of this plan moved. The plan gave `R_b` as "(1 GiB
− 196 MiB) / `c_r`" (§4.2) with both terms "E → M1" but did not fix how
M's measurements become `R_b`. Fixed now, before M, on 2026-12-02 (rounded
down: fixed before M by the campaign's coordinating agent under the user's instruction to fix formulas and rounding before the start: the conservative choice, fewer objects), from the product's admission rule at candidate H, implemented and tested (`campaign.derive_r_b`;
`driver.py derive-s <M evidence directory>` prints every input and the S
values for the feasibility report).

1. **What refuses a write (the product at H, `6fa65b39`).** A client
   shard write is refused when the node would keep less than its floor:
   `available − needed < reserved + delete reserve`, or `available <
   needed` (`crates/storage-node/src/capacity.rs:226-228`). There:

   | Term | At H | Where |
   | --- | --- | --- |
   | `available` | min(file system free, allotment − (segment bytes + side files)): the store's file bytes only, no reserve subtracted | `service.rs:385-387`; the metric `arca_node_capacity_bytes{kind="available"}`, `service.rs:436` |
   | `reserved` | max(2 × segment + 64 MiB, total / 50), at most total / 4: **192 MiB** for 1 GiB and 64 MiB segments (no `--reserve-bytes` is given) | `capacity.rs:64-66`, `service.rs:265` |
   | delete reserve | (records + 1,024) × tombstone; records = live and quarantined index entries | `capacity.rs:37-45`, `service.rs:397` |
   | tombstone | one record alignment: ⌈(60 + 4) / 4,096⌉ × 4,096 = **4,096** bytes | `storage/src/store.rs:68`, `:873`; `format.rs:25` |
   | `needed` | the shard's payload + one tombstone + `RECORD_OVERHEAD` (8 KiB): **512 + 4,096 + 8,192 = 12,800** bytes for a 1 KiB object's shard at 2+1 | `service.rs:870-881`, `capacity.rs:33`, `:223` |
   | the metric's `reserved` | `reserved` + delete reserve | `service.rs:441` |

   So with the **headroom** `h` = `available` − the metric's `reserved`,
   a write is admitted exactly when `h ≥ needed` (the floor is never
   negative; writes in flight are 0 at a quiet point). Run 3's "196 MiB"
   is the 192 MiB reserve and the 4 MiB slack of the delete reserve; the
   formula of the earlier draft (used = total − available) counted only
   the file bytes (about 4 KiB per record) and would have given about
   2.6 × 10⁵. The tests read each of these constants back from the
   product's source (`test_c3_rb.ProductConstants`): a product change
   fails them until this derivation follows it.
2. **Points** (§6.1, M1): the empty cluster (after the smoke), 10⁴ and
   2 × 10⁴ live objects. Each is taken **quiet**: the controller's GC
   backlog 0 and no node with records awaiting reclaim, the empty point
   included (the driver now waits for it there too). The smoke's deleted
   objects are retired, not removed, and stay in a node's index, its
   `live` bytes and its delete reserve until reclaimed (600 s retention);
   waiting for the reclaim before point 0 means none leaves a node between
   the points. The smoke's objects that are not deleted stay: they are a
   node's records at point 0 (`r₀`), held by its reserve, and not the main
   ledger's objects.
   - **The wait at point 0** is the smoke's deletes' chain: the
     controller's GC grace (600 s, the default; not set by the tools) and
     a GC interval (30 s), the nodes' retention (600 s) and a reclaim
     interval (60 s), about **1,290 s (≈ 22 min)** after the smoke's last
     delete; inside stage 3's 9,000 s.
   - **M's time, projected** (before M measures it): preflight and smoke
     about 15 min; stage 3 about 32 min (the 22 min wait, 10,000 PUTs at
     20/s); stage 4 about 9 min; stage 5 about 6 min (7,000 deletes);
     stage 6 about 35 min (the 600 s churn and the deletes' 1,500 s chain);
     stage 7 about 45 min (about 20,000 GETs at 20/s, the 25 min settle,
     the manifests and the scrub at 2 × 10⁴ objects): **about 2.4 h of
     the 4 h cap**, about 1.6 h to spare. The run's own limit still stops
     it at 4 h.
   - Each point also waits until **no compaction is under way** (item 5).
3. **Inputs**, from a **Complete** M run's evidence only: at each point,
   every node's last sample at or before it, at most one sampling interval
   (15 s) old, of `arca_node_capacity_bytes` `total`, `available`,
   `reserved`, `live`, `inflight` and `quarantined`,
   `arca_node_reclaim_pending_records`, `arca_node_device_usage_bytes`
   `segments`, `arca_node_written_bytes_total` `data_records`,
   `tombstone`, `rollover` and `compaction`, and
   `arca_node_compaction_reclaimed_bytes_total` and
   `…_copied_bytes_total`, and the controller's `arca_controller_gc_backlog`
   (the written and copied counters are sampled from this change on).
4. **Checks, each failing = `R_b` unknown:** `total` = the allotment;
   `inflight`, `quarantined`, records awaiting reclaim and the GC backlog
   0; records per node = `live` ÷ 512 (one shard's payload,
   `shard_bytes_per_object` ÷ (k + m)), a whole number; the nodes'
   records' **increase** from point 0 = (k + m) × the ledger's live
   objects' increase, exactly (the smoke's `r₀` not compared with the main
   ledger); `reserved` = 192 MiB + (records + 1,024) × 4,096 exactly (the
   product's rule, checked on the evidence).
5. **Compaction between the points is allowed and added back
   exactly.** It is expected in a healthy M: `live` counts payload only
   (`storage/src/index.rs:466`), so a sealed segment of 512-byte shards in
   4 KiB records looks 87.5 % dead, above the compactor's 0.5
   (`compactor.rs:36`, `:122`). A segment whose records are all live is
   left (no progress, `store.rs:1906-1917`), but the busiest node's first
   segment holds the smoke's reclaimed records and their tombstones and
   seals between the 10⁴ and 2 × 10⁴ points (about 79 MiB of records on
   it then, segments of 64 MiB), so it is compacted, and `available` gains
   what it frees. That gain is **not** the reclaimed counter: the counter
   adds the source's file bytes less the *payload* bytes copied
   (`compactor.rs:157`, `store.rs:2013`), while the output holds the
   copied records padded to 4 KiB and a header
   (`written_bytes_total{kind="compaction"}`, `store.rs:1985-1997`). The
   source's size is reclaimed + copied, so what a compaction frees is
   exactly **Δreclaimed + Δcopied − Δwritten{compaction}**, from point 0
   to each later point; it is subtracted from that point's headroom (the
   headroom as if nothing had been compacted). Checked on the evidence:
   the segments' change from point 0 equals the bytes written (data
   records, tombstones, rollovers, compaction output) less the sources
   freed (Δreclaimed + Δcopied), exactly; no counter goes back (a
   restart); and at each point the sample read and the one before it (at
   most 30 s apart) carry the same compaction counters, so no compaction
   was half done (output published, counters not yet counted) when it was
   read; the driver waits for that at each point. Any of these failing:
   `R_b` unknown. The rollover a compaction forces (one 4 KiB header) is
   not added back: it is a real cost. Neither is the freed space credited
   to the empty point: `R_b` stays at what the node would admit with the
   smoke's dead bytes still on it (in the tests' simulation, about 100
   records below the first refusal after the compaction, never above it).
   **The busiest node**: the most records at the 2 × 10⁴ point (run 3's
   layout makes node0 and node1 tie); on a tie, the node giving the
   smaller `R_b`.
6. **`c_r`** = (h₀ − h₂) ÷ (r₂ − r₀) on that node, h after the add-back,
   an exact fraction (8,192 bytes when every record takes 4 KiB on the
   device and 4 KiB of delete reserve, plus a segment header per
   64 MiB).
7. **Linearity**: |h₁ − (h₀ − `c_r` × (r₁ − r₀))| ≤ 1/20 × `c_r` × (r₁ −
   r₀), ±5 % of the headroom's fall at the 10⁴ point. Off the line is not
   adjusted: the gate after M fails (§6.4).
8. **`R_b`**, the records the busiest node holds when a write is first
   refused: the write made while it holds r₀ + n records is admitted iff
   h₀ − `c_r` × n ≥ `needed`, so the last one admitted is at n =
   ⌊(h₀ − `needed`) ÷ `c_r`⌋ and **`R_b` = r₀ + ⌊(h₀ − needed) ÷ `c_r`⌋
   + 1**, exact arithmetic, **rounded down** (fixed before M by the campaign's coordinating agent under the user's instruction to fix formulas and rounding before the start: the conservative choice, fewer objects); h₀ < `needed` is not
   derived. `available` is the
   smaller of the file system's free space and the allotment less the
   store's files (`service.rs:387`), so the file system could bind
   instead; on HOST_B it cannot: the data mount keeps at least the
   guard's 10 GiB (and 20 %) free, far above any node's 1 GiB, and the
   derivation reads the minimum as the product does either way. Then the
   existing rules:
   the band [74,000, 115,000] and the ceilings, refused and never clamped
   (`campaign.s_values`; §15 T1, T2, T6, T7, item 4).
9. **Worked example** (the tests' simulated node, the product's rule at
   H): 1 GiB, the first segment's 4 KiB header, no side file; h₀ = 1 GiB −
   4,096 − 192 MiB − (r₀ + 1,024) × 4,096; `c_r` = 8,192; `R_b` = r₀ +
   ⌊(1 GiB − 196 MiB − 4,096 − 12,800 − 8,192 r₀) ÷ 8,192⌋ + 1 =
   **105,982** for any r₀ (300 smoke records: records 300, 10,300, 20,300
   at the points), within the band; S at it: as `campaign.s_values(105982)`
   (L0 63,589). The simulated node written to its first refusal holds
   exactly 105,982 records; one byte less headroom at an exact multiple
   gives one record fewer.
10. Tests (`test_c3_rb`, 17), on a simulated node that follows the
    product's admission, rollovers (a 4 KiB header per 64 MiB) and
    compaction (output, forced rollover, counters as `compactor.rs`): the
    value equal to the first refusal (and the earlier formula's 2.6 × 10⁵
    shown wrong); the boundary (h₀ − needed an exact multiple of `c_r`,
    one byte more, one less); with rollovers, within 5 records of the
    first refusal; with a compaction between the points, the headroom
    after the add-back equal to an uncompacted twin's (less the forced
    rollover), the reclaimed counter alone shown not to be the gain, no
    add-back shown to give a larger `R_b` (about 500 more), and `R_b` at
    or below the first refusal; the busiest node (a cheaper node never
    chosen) and the tie; linearity at and beyond 5 % both ways; every
    check of items 4 and 5 (a compaction under way at a point, a segments
    change that does not add up, a counter going back, a single sample);
    a stale sample; the smoke's records before point 0; M not Complete;
    the band and a ceiling; the product's constants and counters read
    from its source; `derive-s`; the binary's commit and `tools_sha256`
    pinned apart. In `test_c3`: point 0 waits for the smoke's reclaim, and
    point 2 for a compaction's counters to settle. 33 `tests/mutate.py`
    entries, all killed.
11. **The tools change** with this record: the binary stays candidate H
    (`6fa65b39…`, not rebuilt); the tools commit becomes the merge commit
    of this change, and the "Candidate H fixed" record (#105) names that
    commit and its `tools_sha256` and per-file digests once it is merged.

### 2026-12-02, before approval: Candidate H fixed (no run)

No run made; no campaign slot claimed; the attempt ledger not created.
This record fixes the binary and the tools every run of the campaign uses
(§3), before M. Nothing measured sets any value here. The binary and the
tools come from two commits of main: the binary from H, the tools from
T, the merge of #106 ("R_b derivation fixed"), which changed only the
tools and the plan, not the product.

1. **Candidate H** is main's commit **`6fa65b39c304d3590b50c98665cd78bb2b4060b5`**, the merge of #104:
   **reviewed** (#104: three independent review rounds, §15 "Target
   changed to an unpublished candidate H", "candidate H after its
   independent review", "candidate H after its re-review") and
   **CI-green** (main's push CI run 46774791855). Built on HOST_B on 2026-12-02 by
   `driver.py build-candidate` from a clean worktree of H, with nothing
   else running on HOST_A, HOST_B or HOST_C (only the system
   FoundationDB on HOST_A and HOST_B, checked before the build). The
   build took 152.8 s (`cargo` reports 2 min 28 s for 291 compilation
   units, a full release build from an empty target directory); the target
   directory was removed after it (the copied source, 0.14 GB, and the
   build log stay in `build-6fa65b39c304/` beside the binary, as evidence).
   - **Binary sha256: `89b4566364a233433e7a586a6f4dc130b930bf829b43d2a12b62e1453b6cf995`**
     (166,802,064 bytes; `--version` prints `arca-lake 0.2.1`: it is **not**
     the published 0.2.1).
   - **Build record sha256: `63d37df4fbd8fcf630105d1508e264e61a3772df79c756e8606f82495bafc46d`**
     (the record file's exact bytes, next to the binary on HOST_B). Both
     sha256 values were read again on HOST_B after the build.
   - The record's fields: `kind` `unpublished-candidate`; `source_sha` H;
     `main_at_build` H (H was `origin/main`); `command` `cargo build
     --release --locked -p arca-lake --features fdb`; `features` `["fdb"]`;
     `build_env` `HOME`, `PATH`, `CARGO_INCREMENTAL` (0),
     `CARGO_TARGET_DIR` only (`env -i`); `cargo_configs` none;
     `rustc` 1.99.1 (`58cf8f9c3` 2026-10-13, LLVM 23.1.1); `cargo` 1.99.1
     (`5f94df478` 2026-08-27); `rustup_active_toolchain`
     `1.99.1-x86_64-unknown-linux-gnu` (from the source's
     `rust-toolchain.toml`, sha256
     `5e7517b95a2b4e810124f84091dd4a6e3f2192523fcac7b6d52abc7fc6aff91d`);
     `cargo_lock_sha256`
     `51089e99471a7b9932ebc4cf38a17fc7a72c062113819beac63a7bd7eed7e2dc`;
     `target` `x86_64-unknown-linux-gnu`; `glibc_max` 2.39; `ldd`
     `libfdb_c.so` (`/lib/libfdb_c.so`), `libgcc_s.so.1`, `libm.so.6`,
     `libc.so.6`, `librt.so.1`, `libdl.so.2`, `liblzma.so.5`, `libz.so.1`,
     `libpthread.so.0`, the loader and the vDSO; `built_on` HOST_B;
     `built_at` 2026-12-02T00:15:27Z; `published` false; `note` "candidate
     H: an unpublished build of a main commit; not the published 0.2.1
     (whatever --version prints)".
   - The configuration names the binary at its own path
     (`arca-lake-<H>`), with this record next to it, `binary.kind`
     `unpublished-candidate`, `binary.commit` H and both sha256 values;
     every approval names the same four (`binary`) and `candidate: "H"`.
2. **The tools** are those of **T = `7c10740322a6cb8b2a866c5b54dba45317d05aab`** (the merge of #106; §3):
   **`tools_sha256` = `672369fdbf863c0e155d122aedd8e31712570823aaa87581ca221b41e564bad2`**, computed as the driver does
   (`evidence.tools_sha256`): the sha256 of the lines
   `<sha256 of the file>  <name>\n` of every `benchmarks/linux/r110/*.py`
   (not `tests/`), sorted by name, from a clean worktree of T. Each of
   the 16 files' digests below was checked against the file's object at T
   (and T's file list against them), and the tree recomputed from them.
   The binary's commit (H) and the tools' (T) are pinned apart: the
   configuration's `binary.commit` names H (an ancestor of main, as the
   build requires); each approval's `tools_sha256` names this value, and
   the driver compares it with the tools it runs whatever `binary.commit`
   names (`test_c3_rb.ToolsAndBinary`). The plan is not part of
   `tools_sha256`; a later record changes the plan's commit, not the
   tools'.

   | File | sha256 at T |
   | --- | --- |
   | `__init__.py` | `cb992947532206865a02a2469ca06ab860d4b63f15bea7adc0b97efdda292564` |
   | `budget.py` | `e5e2468a81eeee47f8a6e3ad77fab7ab88f619be59c83aeccd47d0177bc94b43` |
   | `campaign.py` | `972c5ad47345c26d0bd90e874f3a95fada364560550da1964bd9bd52cb69d5e3` |
   | `candidate.py` | `fc471432c596ce0f730af7ab31c890f09ab98ec582be7187f9f297b9aeb1ee10` |
   | `common.py` | `8ca7af4833b33e5778cf816ebf30b258f11d040dff83a6b64c6e296f6c3d7deb` |
   | `driver.py` | `669fdce363579a08652025265e62d22bd7dc7b475e32704e617317399f89a490` |
   | `evidence.py` | `cbc6f37f0c356f0eb2d827dff92f2ab47ffc86501d935709a5b43c053e3119ac` |
   | `guard.py` | `77adebf60a1d58cbec0d2813e4ea4d45888d7eb5c51813feaaf0f86f3820f7e9` |
   | `judge.py` | `6553e32429f088039937cf24e0927fa856c0b845d3adaf5a15525ac51dc9836d` |
   | `ledger.py` | `506d0bfe19aebc442800736d07db7fe88064e238157d69406655fa90a05f78ef` |
   | `load.py` | `227a690dec32b376173fda60cf510d2b896518c52d65412b7b0e454620976d6b` |
   | `proc.py` | `e99b83c44b14dbe0c93a6457385c2fddbee19b844e965cf22d264a02222981a4` |
   | `remote.py` | `99a0342c5bc6ceed0ab60b57d145a4e8d67ede6c32575ea9daa67fd41967ddf3` |
   | `s3.py` | `6c5dfbfa736c76ff9ee1d6bb03587bcd65fcd4705e6ec91f434172a06e9b8a34` |
   | `sampler.py` | `d91f395355883748bc1b653527570cf7236fe0cd1e4d7fbed85697674574db52` |
   | `watchdog.py` | `f43bb731ae583ac6d6abb2cd309b7b853e1e5791c6501c74cd5ad0f69d008b9f` |
3. **The plan's commit.** Each approval's `plan_commit` is the merge
   commit on main of the PR carrying this record; if a later §15 record is
   merged before an approval, that approval names the merge commit of the
   last one (the plan in force when it is written). A later record never
   moves a value of this one.
4. **The M1 configuration.** It is private (host addresses and local
   paths), never published. Its hash is the sha256 of the exact bytes of
   the configuration file the driver reads (`driver.py check` prints it as
   `config_sha256`); only that hash is published. It is **fixed in M1's
   approval**, not here: the run ID's time is set when the approval is
   written, which changes the file. For reference, the draft with both
   sha256 values above filled in, checked again with the tools at T
   (`driver.py check`: valid; T adds no configuration field, its new
   sampled families are the sampler's, not the configuration's), hashed
   to `6b04603062e4c642c732da366a5a6d3b737ce267def762739c5a8239fc9b5eff`
   (unchanged since the build).
   Its settings are M's (§6.2, §15 T1): 9,999 + 1 + 10,000 objects of
   1 KiB, 7,000 deletes, a 600 s churn at 5/s, at most 70,000 attempts,
   256 MiB, live set 20,000, 4 h; rate 20/s, burst 5, concurrency 4; four
   1 GiB nodes, 2+1, 1 MiB chunks, small threshold 0; floors of T4 and
   T5; FoundationDB `--memory 3GiB`, `--cache-memory 1GiB` (run 3's,
   §4.1, until M3 measures).
5. **S from M, and the gate after M, in full.** M produces numbers; S's
   values follow only the rules below, recorded in a dated §15 section
   before S1 (§6.3: "Values only follow the stated formulas; a value
   outside its formula is a plan change needing the maintainer."). **S is
   run only if every one of these conditions holds**, each from M's own
   evidence, extrapolated linearly to `R_b` where it says so (§6.4);
   **any condition that cannot be evaluated (a value unknown, a
   measurement missing, a sample gap, an input inconsistent) counts as
   failed, never as met**, and a failed condition returns the campaign
   to the maintainer (S not run, no value adjusted):
   1. **M complete** (§6.3): M's outcome is Complete, i.e. **all of M1 to
      M9 obtained** (§6.1's table), the run not stopped, no finding, the
      evidence complete; an Incomplete or Not run M gates nothing.
   2. **`R_b` derived** as §15 "R_b derivation fixed" states
      (`campaign.derive_r_b` at T): from M1's three quiet points, the
      busiest node's headroom, a compaction added back exactly, `c_r` =
      (h₀ − h₂) ÷ (r₂ − r₀), the 10⁴ point within 5 % of the line,
      **`R_b` = r₀ + ⌊(h₀ − 12,800) ÷ `c_r`⌋ + 1**, rounded down (fixed before M by the campaign's coordinating agent under the user's instruction to fix formulas and rounding before the start: the conservative choice, fewer objects);
      every check of that record holds.
   3. **`R_b` in its band** (§5.3): 74,000 ≤ `R_b` ≤ 115,000.
   4. **S's values meet their formulas and absolute ceilings** (§4.2,
      §5.3, the integer rule of §15 T1, T2, T6, T7 item 4): each value
      ⌊fraction × `R_b`⌋ in exact arithmetic, and at most its ceiling,
      refused above it, never clamped (`campaign.s_values`):

      | Value | Fraction of `R_b` | Ceiling |
      | --- | --- | --- |
      | L0 (fill) | 0.6 | 69,000 |
      | D1 (deletes) | 0.15 | 17,000 |
      | Stage 4's new objects (at most) | 0.6 | 69,000 |
      | L1 (live set of the churn) | 0.3 | 34,000 |
      | Live set (at most) | L0 + stage 4's maximum (2 × L0, from the two floors) | 138,000 |

      So an `R_b` above 113,336 is refused although inside the band. The
      churn stays 5 PUT + 5 DELETE per second for 5,400 s.
   5. **C2's unit** (§12.1): M1's live gauges' increase from point 0 to
      point 1, per acknowledged object, within **1 %** of
      `shard_bytes_per_object` = **1,536**; otherwise S is not run.
   6. **Private FoundationDB** (§9, M7): its data, logs and traces at
      `R_b` objects **× 1.5 at most 6 GiB**.
   7. **Test directories** (§9, M7, M8, M9): node data (4 × 1 GiB), the
      private FoundationDB (item 6) and process logs, samples and ledger
      (2 GiB) together at most **12 GiB**, and that much fitting on
      HOST_B's data mount above its floor (item 8).
   8. **Free-space floors** (§9): on **every file system the run
      writes**, free space stays above **max(10 GiB, 20 %)** with the
      test directories at their cap (the preflight requires the cap above
      that floor); evidence root on the operator's machine with ≥ 20 GiB
      free.
   9. **`/` on the system-FoundationDB hosts** (§9, T5): HOST_A and
      HOST_B's `/` above **7 % free** (the stop) and at least **10 %
      free at the preflight**.
   10. **Memory** (§6.4, §9, M3): the processes' memory at `R_b` (M3,
       extrapolated) at most HOST_B's memory less the guard's floor
       (**1 GiB**) and a **1 GiB margin**; HOST_B's preflight requires
       M3's total plus 2 GiB available.
   11. **S within 15 h** (§5.2, §6.4, M4, M5, M6): every stage's work at
       M4's measured rates **with one of the four concurrency slots
       reserved for the baseline GET probe** from stage 3's
       `start-probe` (so the load has 3), each stage within its maximum
       and the run within **15 h**; a maximum may only go down.
   12. **Stage 7 within 240 min** (§6.4, M4, M6): the settle (25 min),
       the verification of all of stage 7's keys at the `R_b`-derived
       counts (live keys and every acknowledged delete) at M4's GET
       rate, the manifests' check and the scrub of every group at `R_b`
       objects (M6, extrapolated) together at most **240 min**.
   13. **D1's reclaim** (§6.4, M5): M5's reclaim rate clears all of D1's
       records (at most 17,000 deletes, 51,000 records) within
       **1,200 s**, the conservative share of the about 1,710 s left for
       D1's last records before C1b's deadline.
   14. **C1b's 3,000 s** (§6.4): counted from **D1's last acknowledged
       delete** (`d1_done_ms`; `judge.c1b`), never from its first; C1b's
       value is never changed (item 13 is its gate).
   15. **The churn** (§4.2, §6.4, M4): 5 + 5 per second **sustained** in
       M4's measurement, with the baseline probe running and the
       background GC, reclaim and compaction passes going on; if not, S
       is not run at a lower churn without re-approval.

   The extrapolation follows the note of §15 "T1 after its re-review"
   (item 6: M5's reclaim runs through M's churn; M's churn writes again
   deleted keys). This closes what the first version of this record left
   open (how `R_b` is derived).
6. **Two notes on "R_b derivation fixed"** (its third review, Low; the
   tools at T unchanged):
   - **An empty active segment's rollover.** A rollover of an active
     segment holding no record unlinks it (`storage/src/store.rs:1095`,
     `:1135-1137`) with no counter: the segments then shrink by its
     header without any written or compaction counter saying so. It needs
     two compactions making progress on a node with no write between them
     (each forces a rollover). If it happens between M's points, the
     check that the segments' change equals the bytes written less the
     sources freed fails, and `R_b` is unknown (the gate fails); it is
     never a wrong `R_b`.
   - **Against the first refusal** (that record's item 5, "never above
     it", read as): `R_b` is about 100 records below the first refusal
     after the compaction of the smoke's dead records, less at most about
     5 for writes in flight at the refusal (concurrency 4: up to three
     other writes holding 12,800 bytes each, 38,400 bytes, about 4.7
     records of 8,192 bytes), which the derivation (no write in flight)
     does not count.
7. **Correction of attribution.** The first text of this record and of
   §15 "R_b derivation fixed" (as merged with #106) called rounding `R_b`
   down "the maintainer's decision". The maintainer did not decide it: it
   was fixed before M by the campaign's coordinating agent under the
   user's instruction to fix formulas and rounding before the start, as
   the conservative choice (fewer objects). Both places now say so; the
   rule itself is unchanged.

### 2026-12-02, before approval: Rehearsal of M's stages at the host-smoke scale (§13.1) (no run)

**Needs the user's approval: it amends §6.3** (the sentence on a
rehearsal under §13.1 added there). Until approved, no rehearsal is run.
No run made; no slot claimed; no value of this plan moved.

1. **What it is.** Host-side testing of the tool changes under §13.1:
   the driver runs M's exact stage sequence (preflight checks, smoke,
   fills, M's three points, deletes, a churn, the reclaim chain,
   verification, manifests, scrub, collection, teardown) with M's code
   (the same sampling, floors, tools pin, binary and process checks), on a
   private cluster of its own, at the host-smoke scale. It exists because
   M1 stopped on a command line no test had parsed (M1's record, drafted
   separately): the tools' path is exercised on the hosts before a second
   M spends a slot.
2. **Its bounds** (§13.1, fixed in the tools, `campaign.REHEARSAL_*`,
   `budget.CEILINGS["r110-rh-m"]`): at most 2,000 HTTP attempts, 128 MiB,
   500 live objects, 30 min, the 20/s bucket with burst 5 and concurrency
   4; fills of 99 + 1 + 100 objects of 1 KiB, 60 deletes, a 60 s churn at
   1 + 1/s; the controller's GC grace 60 s and its GC and reclaim
   intervals 10 s, the nodes' retention 60 s and skew 10 s, the driver's
   chain wait 180 s and stage 7's settle 60 s.
3. **Never a campaign run.** Its run ID is `r110-rh-m-<UTC>` and its
   campaign `r110-rh`: the attempt ledger never takes it (no slot taken
   or skipped; the ledger's commands refuse it). Its configuration has no
   attempt ledger and names the campaign's configuration, from whose
   evidence root, attempt ledger, operator directory and run directories
   its own paths must be disjoint (none equal to, inside or around
   another); its evidence root is its own (`r110-rh-…`); its area and
   ports on HOST_B are the tester's own. A run of the campaign refuses
   every one of its values.
4. **Never a source of plan values, never judged.** Its outcome is
   "Rehearsal (not judged)", never Complete; `derive-s` and
   `campaign.derive_r_b` refuse it; its numbers set nothing.
5. **Recorded before it starts.** At most 3 load-starting attempts per
   tool PR (§13.1), each a row of the host-smoke ledger written before it
   starts; the approval names that row (`smoke_ledger_entry`) and the
   driver checks it in the ledger file the configuration names: it
   exists, names this rehearsal's run ID, is attempt k/3 with k at most
   3, has no result yet, and at most 3 rows name a rehearsal of M's
   stages. That the row was written before the start is the operator's
   rule; the driver reads it before its first contact.
6. **What it does not exercise**, so a rehearsal that ends well says
   nothing of them:
   - M's real waits and maxima: the 22 min quiet wait before point 0, the
     25 min reclaim chain and stage 7's settle, M's stage maxima and its
     4 h limit;
   - segment rollover and compaction between M's points, so not the
     compaction add-back of `R_b`'s derivation;
   - T8's 600 s churn windows at 5 + 5/s;
   - `derive-s` on real data;
   - the attempt ledger, the campaign's approval checks, `init-ledger`,
     `close` and `build-candidate`;
   - M's exact controller and node command lines: the rehearsal's
     controller gets `--gc-grace-secs 60`, `--gc-interval-secs 10` and
     `--reclaim-interval-secs 10`, and its nodes a retention of 60 s and a
     skew of 10 s, so M's own command lines are covered only by #107's
     argument test, never run on a host by it;
   - H at its own path: it runs a copy of H in its own directory, checked
     by sha256 and build record as M checks H, not the file M runs.
   Limits of its own checks (its third review):
   - its ports are guarded only by the preflight's `ports_free` on the
     load host, not compared with the campaign configuration's;
   - the "at most 3" count is over every rehearsal row the host-smoke
     ledger ever holds, stricter than §13.1's per tool PR; the attempt
     number k/3 is written by the operator and read as written.

### 2026-12-03, before M2: Rehearsal attempt 1 and the setup and waits it led to (#110) (no run)

No campaign run; no slot claimed; no value of this plan moved.

1. **Attempt 1** (`r110-rh-m-20261202T132229Z`, host-smoke ledger row 7,
   tools `75d7b744`): the preflight passed (23 checks), stage 2 (smoke)
   passed (its loads ran: M1's stop fixed), stage 3 stopped at its
   600 s maximum: M's point 0 waits for every sampler target fresh and
   read, and the private FoundationDB's trace directory (`fdbserver -L`)
   was never made, so the `fdb-trace` target failed every round. Not
   the product. In M it would have held stage 3 for up to 9,000 s. Its
   evidence was collected complete; its directories were removed by
   `teardown`.
2. **The change (#110, tools only).** `setup` makes every directory the
   run's processes write to or the sampler reads before any starts;
   stage 2 of every run of the third campaign (M, S, a rehearsal) waits
   at most three sampling intervals, before any load, for every sampler
   target whose process exists by then (all but the main load's process
   target, whose record its guard writes in stage 3) and stops with
   `sampler-targets` naming the target otherwise (no load stage started:
   M's outcome Not run); M's points still require every target; every
   wait that runs out names what blocked it (timeline, events, the
   stage's stop).
3. **Not covered by its directory test** (`tests/test_dirs.py`, which
   replays the host commands of the real builders): the watchdog's files
   on the operator's machine (its directory made by `start_watchdog`) and
   the evidence's staging (made by the driver and `evidence.collect`
   before they write); both are local, not on the hosts.

### 2026-12-03, before M2: Rehearsal attempt 2 and its offline audit (#111) (no run)

No campaign run; no slot claimed; no value of this plan moved.

1. **Attempt 2** (`r110-rh-m-20261202T161703Z`, host-smoke ledger row 8,
   tools `fa9faf13`) ran M's stages through at the host-smoke scale (no
   stop, no wait run out; 1,307 HTTP attempts, about 456 objects live at
   most). Its offline audit (`tests/audit_evidence.py`, test-only) found
   two tool bugs, fixed in #111: M2's key named the index gauge without its
   label (the product exports `arca_node_index_entries{kind=...}` only; M2
   reads `{kind="live"}`, the records each node holds), and a point could
   be read on a sample from before its writes ended (each point now waits
   for every node and the controller read in a sample started after its
   wait began).
2. **The audit's numbers set nothing.** It extracts M's measurements and
   a would-be `derive_r_b` from a rehearsal's evidence as if it were an
   M, to show the code paths on real output; every line it prints is
   marked "AUDIT ONLY - NOT A VERDICT, NOT AN M". Nothing it prints is a
   measurement of the campaign or a source of a value of this plan (§6.3,
   §13.1).
3. **A retried PUT can leave records the ledger does not count.** A PUT
   answered 503 and retried may leave, from its first attempt, shards on
   the nodes that no object references; until the controller's GC
   removes them they are records the nodes hold beyond 3 × the ledger's
   live objects. `derive_r_b` requires the nodes' records' increase to be
   exactly (k + m) × the ledger's increase, so such a leftover at a point
   leaves `R_b` underived and the gate after M fails: the correct failure
   mode (never an adjusted count). Each point's wait for a quiet cluster
   (no GC backlog) makes it unlikely, not impossible.
4. **The real-samples fixture is H's output.**
   `tests/fixtures/real-samples-rh2.json` is an excerpt of what candidate
   H exported in that rehearsal; `tests/test_real_names.py` checks the
   tools' metric names against it. A product change after H that renames
   or relabels a metric needs a new fixture from a run of that binary;
   until then the test speaks for H only.

### 2026-12-03, before M2: M1 Not run, the user's decisions and the tools pin for M2 (no run)

No run made by this record; no value of this plan moved. M2's approval
cites this record (`pin_changes[].record`).

1. **M1, `r110-c3-m1-20261202T015842Z`: Not run.** Configuration sha256
   `16eca1497edbf5ab95b55ca1ed62976ce9dfcae1b652235bf84ac3c69eaa554b`,
   approval sha256
   `2bbdb51f74fbcbed97b927656c7e13d2daf0f2a33e57752ca8043e19d86f34f0`,
   binary candidate H, tools T `7c107403` (`tools_sha256`
   `672369fdbf863c0e155d122aedd8e31712570823aaa87581ca221b41e564bad2`),
   plan P `7f1b9332`.
   - **What happened.** The preflight passed (23 checks). Stage 1 passed;
     stage 2 (smoke) started the cluster, and each of its three sub-run
     loads exited at once: `error: unrecognized arguments: --min-free-pct
     20.0`. The stage ended not ok after 917 s; the driver stopped the run
     (`stage-exit`); every service it started was stopped and confirmed.
     No load passed its argument parser: no data-plane request was sent.
     No integrity violation, unexpected delete or protection breach; the
     system FoundationDB answered `status minimal` before and after.
   - **Cause: a tool bug.** T4 (#102) added the guard's and the
     sentinel's per-cent floor (`--min-free-pct`) and passed it to the
     load too, whose parser has no such option; the tests compared
     substrings of the command lines and never parsed them.
   - **Evidence**: collected complete (71 files); `result.json` sha256
     `61d8b97508d5cbee357c1225f7c98432917fb3197f7f980c8040655972132b8c`.
     The run's directory on HOST_B is kept.
   - **Attempt ledger** (seq: sha256 of the line):
     1 `init`: `088c52a5894b611835bae8fc441d1c44debd82afffa75b003533c71682dce7ac`;
     2 `contact` preflight, slot 1:
     `54e1a5f9b213b5980a83a434e205ce202300b2bca551c6ec8856d3b460a2fbf5`;
     3 `contact` run, slot 1:
     `d305c72dfa1cb988d9e9a787ddc51fc63a5102188a3b3e535525db3c7f34f773`;
     4 `verdict` Not run:
     `2a9f24a6b6ae127cb6ee851c9c8e2bb3df35c0ae2b3815dfbf633cfacc223635`
     (the head). **Slot 1 is consumed**; M1's run ID is never run again.
2. **The user's decisions of 2026-12-02** (relayed by the coordinator):
   - **the tools pin may change** from T, including later reviewed,
     CI-green, tools-only fixes found by rehearsals before M2 (the binary
     stays H);
   - **M2 is allowed after a Not run M1** (the earlier rule allowed a
     second M only after an Incomplete one): it takes slot 2 and S3's
     slot (§7), so S has at most S1 and S2;
   - **the §6.3 amendment and the host-smoke rehearsals of M's stages**
     (§15 "Rehearsal of M's stages at the host-smoke scale (§13.1)") are
     approved.
3. **Tools changes since T** (each reviewed, CI green, squash-merged):
   - #107 (`a63b205f`): the load gets no guard option (M1's cause); every
     command line the run starts is parsed by its program's own parser in
     CI (the tools' by their `main`, the binary's by its command-line
     parser).
   - #109 (`75d7b744`): the rehearsal mode (its own ID prefix, never the
     attempt ledger, never judged as M) and its §15 record.
   - #110 (`fa9faf13`): `setup` makes every directory the processes need
     (the FoundationDB trace directory was missing: rehearsal 1); stage 2
     checks the sampler's targets before any load; every wait that runs
     out names what blocked it.
   - #111 (`ceb948e3`): M2 reads `arca_node_index_entries{kind="live"}`
     (the unlabelled name is never exported: rehearsal 2); each M point
     reads a sample started after its writes (found by rehearsal 2's
     audit); the real-output name checks.
   - #112 (`b0c02f32`): `Cargo.lock` (`pin-project-lite` 0.2.17 to
     0.2.19, yanked upstream) and `CHANGELOG.md`; not part of the tools
     (`tools_sha256` covers `benchmarks/linux/r110/*.py` only), the binary
     H unchanged.
4. **Rehearsals** (host-smoke ledger rows 7 to 9; never campaign runs;
   §15 "Rehearsal of M's stages at the host-smoke scale (§13.1)"):
   - row 7 (`r110-rh-m-20261202T132229Z`, tools `75d7b744`): M1's bug
     fixed (smoke loads ran); stopped in stage 3: the FoundationDB trace
     directory was never made, so M's point 0 never came (#110).
   - row 8 (`r110-rh-m-20261202T161703Z`, tools `fa9faf13`): M's stages
     ran through; its audit found M2's key never sampled and a point read
     on a sample from before its writes (#111).
   - row 9 (`r110-rh-m-20261202T192950Z`, tools `ceb948e3`): M's stages
     ran through with no stop and no wait run out; its audit: M1 to M9
     all obtained, every metric name the tools read found in the real
     samples, the product's admission rule exact on every node sample,
     and a would-be `R_b` derived at the recorded points. **Figures from
     a rehearsal or its audit are not measurements and set nothing**
     (§6.3, §13.1).
5. **The pin for M2.**
   - **Binary: candidate H, unchanged:** commit
     `6fa65b39c304d3590b50c98665cd78bb2b4060b5`, sha256
     `89b4566364a233433e7a586a6f4dc130b930bf829b43d2a12b62e1453b6cf995`,
     build record sha256
     `63d37df4fbd8fcf630105d1508e264e61a3772df79c756e8606f82495bafc46d`,
     at its own path on HOST_B.
   - **Tools: commit `ceb948e313950e92ff0be5b79991aaa3e819ca00`**,
     `tools_sha256` =
     **`ad5fe9c61c1e0dadac84bef8794fa8893f22459b948b7778332206000b298389`**,
     computed from a clean worktree of it as the driver does; each file's
     digest below checked against its git object, the tree recomputed:

   | File | sha256 at `ceb948e3` |
   | --- | --- |
   | `__init__.py` | `cb992947532206865a02a2469ca06ab860d4b63f15bea7adc0b97efdda292564` |
   | `budget.py` | `8f13c6e4b957d6f256887302be71a10affe5957c3d2cd630c53e9edb337685ef` |
   | `campaign.py` | `985141b5102cc3f7ff0de692df61c0a7f7e3e43bcff2cb87c85bb40a5c517f2b` |
   | `candidate.py` | `fc471432c596ce0f730af7ab31c890f09ab98ec582be7187f9f297b9aeb1ee10` |
   | `common.py` | `735d1458b230913cefaf35a299326ff51664899cfc2c498899e4407d25cea1e9` |
   | `driver.py` | `0e0ea0d94f97f3ab3fefab6e8a8ce8c7acdf221851d926ac1c6c0d45e3bb5749` |
   | `evidence.py` | `cbc6f37f0c356f0eb2d827dff92f2ab47ffc86501d935709a5b43c053e3119ac` |
   | `guard.py` | `8fdb6e3a4ca6d5011d59813e3350979ef67e611591834ec56780470cad4c6c6e` |
   | `judge.py` | `3948f40bcd857a22ef544b89ec2768342108b5abf9ddb792360c296590e0ba74` |
   | `ledger.py` | `506d0bfe19aebc442800736d07db7fe88064e238157d69406655fa90a05f78ef` |
   | `load.py` | `227a690dec32b376173fda60cf510d2b896518c52d65412b7b0e454620976d6b` |
   | `proc.py` | `e99b83c44b14dbe0c93a6457385c2fddbee19b844e965cf22d264a02222981a4` |
   | `remote.py` | `d62af31ddba7600a9be393b18e96d210bde4ca38bf4abbc8ca46625b0e5ba365` |
   | `s3.py` | `6c5dfbfa736c76ff9ee1d6bb03587bcd65fcd4705e6ec91f434172a06e9b8a34` |
   | `sampler.py` | `d91f395355883748bc1b653527570cf7236fe0cd1e4d7fbed85697674574db52` |
   | `watchdog.py` | `f43bb731ae583ac6d6abb2cd309b7b853e1e5791c6501c74cd5ad0f69d008b9f` |
6. **Rerun record for M2** (the approval's `rerun` and M1's evidence
   directory's `rerun-record.json`, the same):
   - `previous_run_id`: `r110-c3-m1-20261202T015842Z`;
   - `cause`: "The smoke stage's loads refused a guard option
     (`--min-free-pct`) the tools passed them; no load ran, no data-plane
     request was sent; a tool bug, not the product.";
   - `change`: "Tools only, binary H unchanged: tools ceb948e3
     (#107, #109, #110, #111): every command line parsed in CI; every
     directory made before its process; the sampler's targets checked
     before any load; waits name their blocker; M2's labelled key; points
     read after their writes. Rehearsed on HOST_B (smoke ledger rows 7 to
     9).";
   - `hypothesis`: "M2 reaches stage 7 with no tool stop and no wait that
     ran out for a tooling reason; any Incomplete names a missing
     measurement."
7. **`pin_changes` for M2's approval:** `[{"item": "tools", "from":
   "672369fdbf863c0e155d122aedd8e31712570823aaa87581ca221b41e564bad2",
   "record": "2026-12-03, before M2: M1 Not run, the user's decisions and the tools pin for M2 (no run)"}]`
   (the record's heading as written above).
8. **Budget after M2:** slots 1 (M1) and 2 (M2) used; S1 and S2 remain;
   S3's slot is gone (§7, item 2). **If M2 is not Complete, no further M
   is possible and S is not run**: the campaign goes back to the
   maintainer (§6.3, §7). Host-smoke ledger rows 7 to 9 are three
   rehearsals, the most the tool accepts (`campaign.check_smoke_ledger`):
   no further rehearsal without amending that limit.

### 2026-12-03, after M2: S1 values and the gate after M2 (verdict BLOCKED_BY_FEASIBILITY)

For the maintainer. It records M2's outcome, the values the plan's
formulas give for S from it, and the gate after M (§6.4; §15 "Candidate
H fixed" item 5 as amended), evaluated from M2's evidence only. Any
condition unknown or not evaluable counts as failed; where the plan
leaves a choice, the conservative one is taken and named.

1. **M2** `r110-c3-m2-20261202T201102Z` (slot 2; binary H; tools
   `ceb948e3`; plan `34d46e9e`): **Complete** (M1 to M9 measured, no
   stop, no finding, evidence complete). Run time 1 h 50 min (6,581 s; stages 1–7:
   8 s, 156 s, 30.3 min, 10.0 min, 5.9 min, 35.0 min, 25.6 min).
   Attempt ledger: 5 `contact` preflight
   `58370e371cbe1435cd88848e062ca5fa14a3bff8f130f90667e7f10ffcb9a3ee`;
   6 `contact` run
   `0423ca88e8ebd676905c2c033489b2bd7ff21c57436ab3724b81a33d22c17ac5`;
   7 `verdict` Complete (`result.json` sha256
   `354074d640ed5ca54b4d3a452282f109fb7d4d4c22e6c4e3ce8f06d8a600bdb8`)
   `765e810778947d303734cdf0589b10d0d9fef70991a64e41a9ddf23d88d42eda`.
2. **`R_b`** (`driver.py derive-s`, §15 "R_b derivation fixed"): busiest
   node node0 (tie with node1); records 255 / 10,255 / 20,255 at M's
   points; headroom 865,298,280 / 783,378,280 / 701,450,088 bytes after
   a compaction between points 1 and 2 freed 819,200 bytes (added back;
   the segments' change added up exactly); `c_r` = 5120256/625 =
   8,192.41 bytes per record; the 10⁴ point 4,096 bytes off the line
   (tolerance 4,096,204.8); **`R_b` = 105,876**, inside [74,000,
   115,000].
3. **S's values** (§4.2, §5.3, the integer rule): L0 **63,525**; D1
   **15,881**; stage 4's new objects at most **63,525**; L1 **31,762**;
   live set at most **127,050** (2 × L0); churn 5 PUT + 5 DELETE per
   second for 5,400 s in nine 600 s windows; all below their ceilings.
   `fdb_memory`: the plan gives no formula (§4.1: chosen at the
   preflight from M3, run 3's `3GiB` / `1GiB`); M3's FoundationDB peak
   RSS 127.7 MB at 2 × 10⁴ objects, about 0.8 GB at S linearly, 1.2 GB
   with its whole 1 GiB cache: **kept at `3GiB`, cache `1GiB`**.
   Planned attempts about 446,000 of 500,000 (M2: no retry); PUT bytes
   about 163 MB of 1 GiB. §9's formulas for S's caps: the private
   FoundationDB's cap = M7 at `R_b` × 1.5 = **3,711,503,209 bytes**
   (3.46 GiB: data scaled by S's distinct keys from zero, traces by
   time to 15 h); the test directories' cap = 4 × 1 GiB + that cap +
   2 GiB = **10,153,954,153 bytes** (9.46 GiB). Log caps from M9 (§9:
   no log capped): the gateway's log, 13.1 MB in M2, scales about 8.3
   times (by S's attempts) to about 109 MB, above the default 64 MiB:
   collection with `--log-cap 256M`, `--log-total-cap 512M`.
4. **The gate after M** (M2's evidence; inputs and extrapolations in
   the private feasibility report, hashed in the approval if S runs):

   | # | Condition | Result | Limit | |
   | --- | --- | --- | --- | --- |
   | 1 | M Complete, M1–M9 obtained | Complete | Complete | PASS |
   | 2 | `R_b` derived | 105,876, every check held | derived | PASS |
   | 3 | `R_b` in its band | 105,876 | 74,000–115,000 | PASS |
   | 4 | S's values at formula and ceilings | as item 3 | ceilings | PASS |
   | 5 | C2's unit | 1,536.0 | 1,536 ± 1 % | PASS |
   | 6 | private FoundationDB ×1.5 | 3.46 GiB (data by S's distinct keys from zero, traces by time to 15 h) | 6 GiB | PASS |
   | 7 | test directories | 7.86 GiB (nodes at their 4 × 1 GiB allotments) | 12 GiB | PASS |
   | 8 | free floors, every file system written | HOST_B's data mount 28.9 GiB free, 22 GiB needed; the operator's evidence root above its floor | max(10 GiB, 20 %) | PASS |
   | 9 | `/` on HOST_A, HOST_B | 91.8 %, 81.4 % free | 7 % / 10 % | PASS |
   | 10 | memory at `R_b` | 4.18 GB (each process linear from zero by its own driver; FoundationDB with its whole cache; the guards, the sentinel and sshd not sampled, not counted; FoundationDB's `--memory` is a kill limit, not a bound on its use) | HOST_B's available memory − 2 GiB = 5.34 GB | PASS |
   | 11 | S within 15 h at M4's rates, probe slot kept, each stage within its maximum | stage 5 depends on the reclaim's capacity (item 5): reading A 158 min (over its 150 min), reading B 105 min; total 12.1 h / 11.2 h (M4: about 19.8 requests/s in every step, rate-bound) | 15 h | **NOT EVALUABLE** |
   | 12 | stage 7 | 158 min (settle in full; 154,050 keys at 19.8/s; manifests and scrub at `R_b`) | 240 min | PASS |
   | 13 | D1 reclaimed at M5's rate | **reclaim capacity not measured in M**: M5's average 32.3/s equals the eligibility rate (about 31.4/s); the reclaim never had a backlog; at least 96.2/s shown over 60 s. Reading A 1,477 s, reading B 838 s | 1,200 s | **NOT EVALUABLE** |
   | 14 | C1b from D1's last acknowledged delete | the rule holds in the code; D1's last record reclaimed after D1's last ack: reading A 1,962 s, reading B 1,322 s | 3,000 s | PASS (both) |
   | 15 | churn 5+5/s sustained | 5.00 + 5.00/s for 600 s, probe and passes running | sustained | PASS |

5. **Conditions 11 and 13: the reclaim's capacity.** M5 reclaimed
   30,000 records (10,000 deletes) over 930 s, an average of 32.3
   records/s, which equals the rate at which they became eligible (about
   31.4/s: the deletes were acknowledged over 955 s, 7,000 at 20/s then
   3,000 at 5/s); its fastest 60 s, 96.2/s. The reclaim kept pace with
   eligibility throughout: with a record eligible at its delete's
   acknowledgement plus the smallest chain observed (1,210.4 s, over the
   16 rises of the reclaimed count; the reclaim pass runs every 60 s,
   samples every 15 s), each rise came at most 36.1 s after the last
   record it covered became eligible. Older records covered by the same
   rise may have waited up to one reclaim interval (60 s) longer, which
   puts reading B's condition 13 at about 900 s at most; no verdict
   changes. So M measured no reclaim capacity,
   only that it kept pace at about 60 records/s of eligibility. The same
   reading of "M5's reclaim rate" governs conditions 11 (stage 5's
   chain), 13 and 14 (C1b):

   | Reading | 11: stage 5 | 13: D1's reclaim | 14 / C1b: after D1's last ack |
   | --- | --- | --- | --- |
   | A: M5's average (32.3/s) | 9,451 s (max 9,000) | 1,477 s (max 1,200) | 1,962 s (max 3,000) |
   | B: keeps pace with eligibility (at most 36 s behind) | 6,287 s | 838 s | 1,322 s |

   M did not exercise the reclaim concurrent with stage 4's fill (D1's),
   with S's 5,400 s churn (its own deletes), or over S's stage-5 volume
   (238,221 records made eligible over about 4,000 s). Conditions 11 and
   13 are therefore **not evaluable**, and unknowns never pass: **verdict
   BLOCKED_BY_FEASIBILITY**. S1 is not run until the maintainer decides
   (§6.4); no value here moves without that decision.
6. Notes for the extrapolation (§15 "T1 after its re-review", item 6):
   M's churn PUTs wrote again deleted keys, where S's write new keys;
   M5's reclaim burst began 917 s after the bulk deletes' end, after M's
   600 s churn, so the churn did not run under a reclaim burst, and its
   own deletes' reclaim (about 1,290 s later) fell outside it. In S, the
   churn's own deletes are reclaimed during its 5,400 s.


### 2026-12-03, after M2: CAP1, the reclaim capacity measurement (tools; no run)

For the maintainer. The gate after M2 is BLOCKED_BY_FEASIBILITY because
M measured no reclaim capacity (§15 "S1 values and the gate after M2",
items 4 and 5). The user's decision (2026-12-03): slot 3 of the attempt
ledger is **CAP1**, a counted run never judged for R-110; slot 4 is S1,
run only if CAP1 is valid and all 15 conditions of the gate are known and
met. No new rehearsal; no host measurement outside the slots. No run is
made by this record, and no value of this plan moves.

1. **What H does** (6fa65b39, read only; `crates/controller/src/process.rs`,
   `gc.rs`, `crates/storage-node/src/reclaim.rs`, `service.rs`).
   - A DELETE commits metadata only. GC collects a generation `gc_grace`
     (600 s) after its retirement: a pass every 30 s after the last one
     ends, in batches of 1,000 (32 at once) until a batch is short or
     30 s have passed. GC's shard delete retires the record on the node,
     at the node's time.
   - The record is due 600 s later (the retention). The skew (60 s) only
     refuses an observation ahead of the node's clock; it never delays a
     record. So a record is reclaimable at least 1,200 s after its
     delete's request, typically about 1,290 s plus the passes' times.
   - A reclaim pass runs 60 s after the last one ended, on every node at
     once (`reclaim_parallel_nodes` 4). It has no cap and no time
     budget: it drains every due record. It adds its count to
     `arca_controller_reclaimed_total` at its end, so one rise is one
     pass, and `arca_controller_pass_last_seconds{task="reclaim"}` is
     that pass's time, the slowest node's.
   - GC and reclaim delete only on nodes holding the current delete
     fence. A node refuses a reclaim on an incarnation, fence, epoch,
     identity, store epoch or retention mismatch (counted as refused).
2. **No backlog is compressed.** The only legitimate way to compress
   one, an operator hold of the delete fence, would stop GC,
   reconciliation, reclaim and eviction cluster-wide. It would write
   the hold to the metadata and change the admission's GC-backlog input
   during the fill, and it would create pass sizes S never has. It is
   excluded (the user, 2026-12-03). A controller restart resets the
   counters and the leadership, and ReadOnly refuses client deletes.
   Instead, CAP1 forms **finite cohorts at S's own shapes** and observes
   their complete drain. No setting, schedule or clock is changed.
3. **CAP1 runs S's stages and values verbatim** (S1's: L0 63,525; D1
   15,881; stage 4 at most 63,525; L1 31,762; the churn at 5 + 5/s for
   5,400 s in nine 600 s windows). It uses one 20/s bucket (burst 5,
   concurrency 4, the probe's slot kept), binary H, S's limits, stage
   maxima and stop rules, and the end-of-run integrity check of stage 7.
   Its phases:
   - **P1**, stage 4: D1's 47,643 records, reclaimed while the fill runs
     at 10/s toward the refusal.
   - **P2**, stage 5: 238,221 records.
   - **P3**, stage 6: the churn's 81,000 records, plus the probe keys
     deleted just before it (stage `5-tail`), reaching reclaim from about
     1,290 s on.

   A C3a or C1b shortfall ends CAP1 as it would end S, and is reported.
4. **The rules, fixed before the run** (`benchmarks/linux/r110/cap.py`,
   pinned by the tools' sha256 in CAP1's approval):
   - **R1, the cohort.** n is the phase's DELETE operations not shown
     refused; an unknown outcome counts as a delete. N is the reclaimed
     count's rise, cross-checked against 3n.
   - **R2, the window's start:** the first DELETE's request plus
     1,200 s, the earliest possible reclaim.
   - **R3, the end:** the first controller sample with the count risen
     by 3n **and** every node's pending records back to its base.
   - **R4, the drain rate:** r = N / (end − start).
   - **R5, validity.** A phase is **not evaluable** when its window has:
     - a controller or **per-node** sample gap above 30 s;
     - a counter going back on the controller or a node (a restart or
       reset), or a process's CPU time going back;
     - a process (the private FoundationDB, the controller, the gateway,
       each node) whose CPU time is not sampled over the whole window
       (none sampled would hide its restart);
     - a leadership change (not leader; token, acquisitions or losses
       changing);
     - a fence not open, a fence generation change, or a stale node;
     - a pass skipped for the cluster's state, or a required value not
       sampled;
     - a base that is not quiet;
     - a DELETE of another stage early enough to be reclaimed by the end;
     - orphans removed, shard writes refused for capacity, or PUTs the
       commit queue refused (their aborted generations retire too;
       `judge.d1_reclaimed_bound`'s parts);
     - a write refusal (a gateway's admission state 3 or more, or stage
       4's recorded refusal start) at or before the end.

     In particular, P1 is not evaluable if the fill's refusal began
     before D1's drain ended. **A single commit-queue SlowDown or node
     capacity refusal in P1's window** makes P1, and so conditions 13
     and 14, not evaluable: the slot is spent and S1 is not run.
   - **R6, passes.** Each pass is a backlog-continuous interval: its
     records over its time, plus a per-node lower bound from each node's
     pending drop. These are explanatory only, never extrapolated past
     the largest pass seen.
   - **The compaction's tail** (each node's compaction backlog back to its
     base, its counters still) is reported per phase, **apart from** the
     drain window.
   - **R7, the allowance.** Every projected end adds one reclaim interval
     and one sampling interval (60 + 15 s). There is one run, so the
     minima and maxima are used as stated, never a mean. No further
     margin and no factor afterwards.
   - **R8, the gate's reclaim conditions**, from CAP1's evidence only:
     - **13 passes if and only if** T13 = (P1's window) + 75 s ≤
       1,200 s; T13 already includes the 60 s and the 15 s.
     - **14 / C1b:** (P1's end − D1's last acknowledgement) + 75 s ≤
       3,000 s.
     - **11:**
       - every stage's time as CAP1 ran it, plus 75 s for each of stages
         4 and 5, within its maximum;
       - stage 5 ≤ 9,000 s and the run ≤ 15 h;
       - reading A at P2's rate ≤ 9,000 s: P2's first reclaim after its
         first delete, + 3n / r, + 780 s for C2's settle and C3a's
         window. Reading A only makes the check stricter: both the
         measured stage times and reading A must pass.
     - **The churn:** P3 drained, the churn established, and no node's
       pending records at its passes grown by more than one GC bunch
       (1,800 records) from the first ten passes to the last ten (after
       the chain's floor and a cycle).
   - **R9, no extrapolation.** A phase not evaluable leaves its
     conditions not evaluable; unknowns never pass.
5. **The outcome.** CAP1 is `Complete` only when all of these hold:
   - S's stages ran to their end unstopped and nothing was found;
   - the binary is shown and the baseline probe was kept;
   - the churn was established, and every phase is evaluable (a valid
     measurement).

   Otherwise it is `Incomplete` (`Not run` before any load). It is never
   `Passed`. `result.json` carries `kind: cap`, `judged: false`, the
   analysis and the gate's reclaim conditions. The judge refuses a CAP
   timeline, and `derive-s` refuses CAP's evidence. CAP1's data is never
   S's.
6. **The ledger** (§7 as amended).
   - Run ID `r110-c3-cap1-<UTC time>`, kind `cap`, S's limits and run
     time (15 h).
   - CAP1 runs only after a Complete M and before any S. It takes **S2's
     slot** (M2 took S3's), so it takes slot 3.
   - No M after CAP1. **S1 only if CAP1 is valid and all 15 conditions
     are known and met:** the claim refuses S1 unless CAP1's ledger
     verdict is `Complete` with its `result.json` digest intact, and
     unless S1's approval names CAP1's `result.json` sha256 (the
     ledger's) and the gate's record (path and sha256; item 11). The
     claim reads the record again: verdict `MET`, every row `PASS`,
     naming S1's run ID and configuration sha256, and the ledger's M and
     CAP1 with their recorded result digests. An `Incomplete` or `Not run`
     CAP1, or one closed without a result, leaves no S1.
   - After CAP1 only S1 remains: **no S2, no S3, no S rerun.** A CAP1
     that leaves no result is closed as `Incomplete`.
   - CAP1's approval is its own: `kind: "cap"`, `judged: false`.
     Neither field is allowed in an M's or an S's approval.
7. **Sampled in CAP1 and S1** (one tools pin): the controller's
   `arca_controller_leader`, `_leader_token`, `_leader_acquired_total`,
   `_leader_lost_total`, `_task_errors_total`, `_guard_refusals_total`,
   `_passes_skipped_by_state_total`, `_gc_passes_total` and
   `_nodes_not_deferring`.
8. **The risk of S's program's first execution, mitigated offline.** S's
   program has never run on H, and CAP1 is its first execution;
   rehearsals are not allowed. A **local test** (never a host
   measurement; `tests/test_cap.py`, `StagePaths`) drives the real
   driver through **every S stage path** and CAP's against a simulated
   cluster:
   - the chain's model on a virtual clock;
   - the fill to its refusal and the hold;
   - D1's chain;
   - stage 5's probes, deletes, settle and C3a loop, and its volume
     (stage 4's keys plus the baseline share);
   - the churn's T8 windows at 5,400 s and 5 + 5/s;
   - stage 7's verification, manifests and scrub;
   - the collection, S's judgement and CAP's analysis.

   The command lines, directories and stage-2 targets of an S and a CAP
   configuration are parsed and checked (`test_argv`, `test_dirs`).
   **Not exercised offline:**
   - the new families' real output (`arca_controller_leader` and the
     others of item 7: names checked against the product's source only);
   - the analyser on real evidence (only the labelled offline replay of
     M2, whose windows are not evaluable);
   - the reconcile counter's part (`reconcile_deleted` from the
     controller's log) on real data;
   - the real load against a real admission refusal;
   - a natural recovery of the refusal (covered by the fakes' unit tests
     only);
   - the churn's 5,400 s at the real bucket;
   - `live_count` against a real cluster;
   - the sampler, guard and sentinel over 15 h;
   - a collection at S's size (about 0.45 GB, `--log-cap 256M`);
   - the product's own pass times at S's volume.
9. **Budget** (S's limits):
   - 446,170 planned attempts (of 500,000); about 163 MB of PUTs (of
     1 GiB); live at most 127,050;
   - about 11 to 12 h (of 15 h);
   - the private FoundationDB's cap 3,711,503,209 B and the test
     directories' 10,153,954,153 B;
   - evidence about 0.45 GB;
   - within the 24 h window, with the drain and the collection.
10. **Mutation entries** for the new checks come after the mutation
    harness's open change merges. The two entries on the S2/S3 rule
    ("another S after a Passed one", "an S without a recorded verdict
    passed over") name lines this change removed (S2 and S3 are never
    claimed now), and are retired then.
11. **The gate after M and CAP1** (`benchmarks/linux/r110/gate.py`, fixed
    now; review of #115). One record of all 15 conditions with their
    inputs, formulas, values, limits and `PASS`, `FAIL` or `NOT
    EVALUABLE`, from M's evidence, CAP1's evidence and S1's
    configuration:
    - `R_b`, S's values and condition 5 (C2's unit) stay M's (1 to 5).
    - Every resource and time condition takes the **larger** of CAP1's
      measurement at S's scale and M's extrapolation, against the
      plan's limits, unchanged:
      - 6, the private FoundationDB (data, and traces to 15 h) × 1.5,
        within 6 GiB and S1's cap;
      - 7, the test directories' rows and the projected use;
      - 8, the free floors (HOST_B's data mount, the operator's
        evidence root; both preflights' smaller free space);
      - 9, the roots of HOST_A and HOST_B;
      - 10, memory at `R_b` against HOST_B's available memory less
        2 GiB; the processes no target samples (the guards, the
        sentinel, sshd: tens of MB) count as a fixed **256 MiB**
        allowance added to the value;
      - 11, each stage's time and S's total;
      - 12, stage 7;
      - 15, the churn, M4's and CAP1's 5,400 s with the reclaim
        keeping pace under it;
      - B1 to B3, the attempts, the PUT bytes and the evidence.
    - 11, 13 and 14 / C1b take the reclaim from CAP1 with the one
      cohort-drain model (item 4). CAP1 Complete with every phase
      evaluable is a row too.
    - Anything unknown is not met. The verdict is `MET` only when every
      row passes. The record is written once
      (`python3 -I -m r110.gate <M evidence> <CAP1 evidence> <S1
      configuration> <record>`), and S1's approval names its sha256. The
      record is stored **outside both evidence directories** (the
      command refuses a path inside either).
    - Rows 8 and B3 (and the logs in 7's extrapolation) take the sizes
      of the logs, samples and ledger from each run's collection
      manifest (`private/manifest.json`), fixed at its collection, never
      from walking the directory. A file added there later never changes
      a row. An incomplete manifest leaves them unknown. The operator
      keeps each run's evidence about twice (its saved copies and the
      driver's samples and ledger), so row 8 counts twice the
      collection.
    - At S1's claim the gate is **computed again** from the ledger's M and
      CAP1 evidence directories and S1's configuration. Its rows and
      verdict must equal the record's exactly. An edited record approved
      under its new sha256 never passes, and the rows B1 to B3 and
      CAP1's row are enforced as computed. Evidence changed after the
      record also fails the claim.
    - This use of CAP1's data is for the gate only. S's results never
      take it.

### 2026-12-03: mutation harness fixed, the five survivors killed (no run)

Tooling tests only (`r110/tests/`): the tools' sha256 (`r110/*.py`) and
H are unchanged. Local unit tests on the operator's machine; no host.

1. **Harness.** `tests/mutate.py` edited the tools in place and ran the
   tests with bytecode caches on: a mutant written in the same second as
   an earlier one of the same size could run from the earlier mutant's
   bytecode (a false survivor; seen once for "0.2.0: groups without
   classes not recorded"), and an interrupted run left the tree mutated.
   Each mutant now runs in a fresh temporary copy without caches; the
   test process records the sha256 of every source it compiles, and a
   mutant counts only when the mutated text was compiled (or, imported
   only by the tests' own processes, when their bytecode is the
   mutant's code). Outcomes are classified (killed, survived, broken
   mutant, timeout, not run here, error); a timeout or a test process
   killed by a signal is a kill only for an entry declared with its
   reason. `test_mutate` reproduces the old mix-up and the tree left
   mutated by a killed run, and checks each outcome on a small package.
2. **Two former false kills.** "load: probe failures ignored" and
   "finish: unconfirmed services pass" did not compile (their import
   failure was counted as a kill). Their text now removes what they
   name; both are killed by tests.
3. **The five survivors of §15 "Target changed", item 7**, each killed
   by a test of its own layer (before: survived with the same mutant,
   by its sha256; after: killed):
   - "driver: looser limits accepted", "driver: NaN limits accepted":
     a second layer (`budget.allocate`, called by `validate`, refuses the
     same limits). `Configuration.test_the_limit_check_refuses_on_its_own`
     calls the 0.2.0 check alone.
   - "driver: approval scope unchecked": the old tests' malformed scopes
     were also refused for their missing campaign fields.
     `Approval.test_the_scope_check_refuses_on_its_own` changes only the
     scope of an approval that reaches the cluster (the same approval,
     unchanged, is accepted last, on the same state).
   - "driver: stage 7 stop unseen": the stop is still seen by the next
     check before the manifests and the scrub, but stage 7's timeline
     then records a settle that never ran (`settle_after_ms`): not
     equivalent. `test_a_stop_during_stage_7_is_recorded` now requires
     no settle in the timeline of a stage stopped in its verification.
   - "A2: a short schedule taken as done": a second layer (the load says
     `schedule-done` only after its planned seconds).
     `test_a_short_schedule_is_not_done` checks `churn_end` alone.
4. **After CAP1 (merged from main).** Two entries' text appeared twice
   (S1's and CAP1's checks share it) and two named S's reruns, which
   CAP1 removed: the first two now include their refusal, the other two
   became one entry for the refusal of any S2 or S3 (all killed). "T1r:
   a closed run's later result ignored" then survived: `check_slot`
   compares a verdict only with Complete, so a closed outcome read in
   place of "not known" changes no slot decision; `verdict`'s own
   contract is now asserted in `test_a_closed_run_whose_result_appears_
   is_not_known` (killed).
5. **Full run** on the merged tools (501 entries, macOS, 6 at a time,
   62 min): 496 killed, 4 not run here, 1 survived (the entry of item 4,
   killed by its test afterwards; `test_c3`'s entries run again on the
   final head). The four not run here: three need Linux `/proc`;
   "finish: watching ended with stops unconfirmed" is killed by
   `test_integration.FinalStops`, whose two tests fail on macOS without
   a mutant (its real sentinel does not start there). Those four are to
   be run on Linux.
6. **After the independent review of the harness.** A kill by tests is
   confirmed by running its killing tests again on an unmutated tree
   (a test failing there too is flaky, never a kill); an `OSError` of a
   machine limit (EMFILE, ENOSPC, ...) is an error even when raised
   through the mutated code; the run exits 1 for any outcome but killed
   and for tests left out by the controls unless accepted by an option;
   the processes a test starts in a session of their own are found by a
   marker in their environment and killed, and no test process starts
   once the run stops. The four Linux-only entries now run in CI (job
   "R-110 mutation checks (Linux-only entries)", after a control that
   `test_integration.FinalStops` passes there).

### 2026-12-04, before CAP1: the tools pin for CAP1, its configuration and its approval (no run)

No run is made by this record, and no value of this plan moves. CAP1's
approval cites this record (`pin_changes[].record`).

1. **The user's instruction of 2026-12-03.**
   - Slot 3 of the attempt ledger is CAP1, the reclaim capacity
     measurement: counted, never judged for R-110, its data never S's.
   - Slot 4 is S1, run only if CAP1 is valid and all 15 conditions of the
     gate after M are known and met, from M2's and CAP1's evidence.
   - No new rehearsal; no host measurement outside the slots; no product
     change (H is fixed).
   - The tool changes this needed are §15 "CAP1" (its rules, items 1 to
     11) and the mutation entries that hold them:
     - #115 (`6449d427`): kind `cap`, its analysis, the 15-condition gate,
       S1's claim against a gate computed again;
     - #116 (`af1d0bc8`): the mutation harness (fresh copies, the mutated
       code shown to run; §15 "mutation harness fixed");
     - #117 (`fe99e2e8`): the mutation entries for CAP1's analysis, the
       gate and S1's claim, all killed. The Linux-only entries are killed
       in CI's mutation job.
     - #114 was closed unmerged (the same change, re-signed as #115).
2. **The tools pin changes from `ceb948e3` to `fe99e2e8`** (binary H
   unchanged: commit `6fa65b39c304d3590b50c98665cd78bb2b4060b5`, sha256
   `89b4566364a233433e7a586a6f4dc130b930bf829b43d2a12b62e1453b6cf995`,
   build record `63d37df4fbd8fcf630105d1508e264e61a3772df79c756e8606f82495bafc46d`).
   - `tools_sha256` changes from
     `ad5fe9c61c1e0dadac84bef8794fa8893f22459b948b7778332206000b298389`
     to `0d7c9ddda1dbe3e167c127131d1d7e22ffac01942c176050408896eca0606e1b`.
     It was computed in a clean worktree of `fe99e2e8`, and every file's
     sha256 equals its git object's.
   - Changed: `campaign.py` (`ae1dff6e…`), `driver.py` (`e7f483cf…`),
     `judge.py` (`541a356b…`) and `remote.py` (`72ae16d0…`), and the new
     files `cap.py` (`0106db9c…`) and `gate.py` (`ea7a24ac…`).
   - Unchanged since `ceb948e3`, the same sha256 as in M2's manifest: the
     host's tools (`budget.py`, `common.py`, `guard.py`, `ledger.py`,
     `load.py`, `proc.py`, `s3.py`, `sampler.py`, `watchdog.py`), and
     `candidate.py`, `evidence.py` and `__init__.py`.
   - On the host, CAP1 changes only `remote.py`'s sampler configuration,
     by the nine controller families of §15 "CAP1" item 7.
   - No tools change after `fe99e2e8` is needed for CAP1.
3. **CAP1's configuration** (private, the operator's
   `cap1-config.json`):
   - kind `cap` (from the run ID's label `cap1`; the configuration has no
     kind field), run ID `r110-c3-cap1-<UTC>` (a placeholder until the
     approval is written, which sets its time and changes the
     configuration's sha256);
   - S1's values from M2's `R_b` (105,876): L0 63,525; D1 15,881; stage 4
     at most 63,525; L1 31,762; churn 5 + 5/s for 5,400 s in 600 s
     windows;
   - S's limits stated in full: 20/s, burst 5, concurrency 4, 500,000
     attempts, 1 GiB of bodies, live at most 127,050, 54,000 s;
   - §9's caps: the private FoundationDB 3,711,503,209 B and the test
     directories 10,153,954,153 B; `fdb_memory` `3GiB`, cache `1GiB`, as
     M's;
   - the hosts, roles, ports and paths as M2's, the run's directories
     under its own run ID, binary H at its own path;
   - `driver.py check` (tools `fe99e2e8`): valid, also as for a run, with
     the placeholder run ID;
   - collection with `--log-cap 256M`, `--log-total-cap 512M`.
4. **The attempt ledger, read only.** Seven lines, head seq 7
   `765e810778947d303734cdf0589b10d0d9fef70991a64e41a9ddf23d88d42eda`
   (M2's verdict, Complete). `campaign.check_slot` gives CAP1 slot 3 and
   refuses S1 ("only after a Complete CAP1"). CAP1's approval names:
   - `ledger_anchor` `{"seq": 7, "sha256": "765e8107…"}` and
     `campaign_slot` 3;
   - `campaign_run` `cap1`, `kind` `"cap"` and `judged` `false`;
   - candidate H and its binary fields; `tools_sha256` `0d7c9ddd…`; the
     plan's commit; `shard_bytes_per_object` 1536.
5. **`pin_changes` for CAP1's approval.** The claim compares the tools
   of every earlier run in the ledger: M1 ran on `672369fd…` and M2 on
   `ad5fe9c6…`, so two entries are needed (checked read-only with
   `campaign._pins`: one alone is refused):
   `[{"item": "tools", "from": "ad5fe9c61c1e0dadac84bef8794fa8893f22459b948b7778332206000b298389", "record": "2026-12-04, before CAP1: the tools pin for CAP1, its configuration and its approval (no run)"},
   {"item": "tools", "from": "672369fdbf863c0e155d122aedd8e31712570823aaa87581ca221b41e564bad2", "record": "2026-12-04, before CAP1: the tools pin for CAP1, its configuration and its approval (no run)"}]`.
   There is no `rerun` field (CAP1 is no kind's rerun).
6. **Scope and window.**
   - Scope: `preflight`, `run`, `collect`, `teardown`.
   - The window holds the run at its limit (15 h), the drain (30 min) and
     the collection (30 min): 16 h. The approval's 24 h window is written
     when the hosts answer.
   - The preflight first, under the same approval and slot; then the run;
     the collection and teardown as M2's.
7. **CAP1's rules and budget** are §15 "CAP1":
   - its pre-fixed analysis (items 4 and 5) and the gate (item 11);
   - 446,170 planned attempts; about 11 to 12 h; S's caps.

   The gate is computed after CAP1 with `python3 -I -m r110.gate`, its
   record stored outside both evidence directories. Its verdict `MET`
   also needs rows B1 to B3 (attempts, PUT bytes, evidence) and CAP1's
   row (Complete, every phase evaluable) to pass: it is stricter than the
   15 conditions alone.
8. **No host contact for CAP1 yet.** The hosts did not answer on
   2026-12-03 and 2026-12-04. Three reachability attempts were each
   logged before they were made (an ssh `hostname` with a connection
   timeout), and all three timed out. No CAP1 preflight or run was
   attempted, and the attempt ledger has no CAP1 line.
9. **What was tested, and where.** `test_cap` (S's and CAP's stage paths
   through the driver against a simulated cluster), `test_gate` and the
   mutation entries are local tests of the tools, never host
   measurements. What they could not exercise is listed in §15 "CAP1"
   item 8.

### 2026-12-04, before CAP1: Operator moved to HOST_C (no run)

No run, no claim and no preflight is made by this record, and no value
of this plan moves. The tools stay pinned at `fe99e2e8` (`tools_sha256`
`0d7c9ddda1dbe3e167c127131d1d7e22ffac01942c176050408896eca0606e1b`),
and binary H is unchanged.

1. **The user's decisions (2026-12-04).**
   - The operator side moves from the operator's laptop to HOST_C: the
     driver, the operator watchdog, the evidence root, `local_dir` and
     the attempt ledger.
   - The laptop fell below its free-space floor (by 10.9 GiB on
     2026-12-04), and the 16 h run must not depend on a laptop session.
   - HOST_C is the operator only. It runs no test process and no load;
     HOST_B still carries every test process.
   - No tools change, no product change, no rehearsal.
2. **The ledger's recorded paths.** The ledger's contact lines record
   each run's evidence directory as an absolute path on the laptop (a
   home-directory path). The pinned tools read a run's `result.json`
   from that recorded path (`campaign.verdict`, `check_gate`), and the
   chained lines cannot be edited.
   - The user decided to create the same path on HOST_C. Under
     `/Users` (absent before), the laptop's path to the campaign's
     directory was made with `sudo mkdir -p` and owned by `ubuntu`;
     nothing else under `/Users`. `ls -ld` before (absent) and after is
     in the operator's host-contact log.
   - The attempt ledger, its `.heads` and the evidence root live there
     at the identical paths. `local_dir` is under HOST_C's operator area
     (`~/r110-dev/r110-c3-operator/operator/<run ID>`, with `.owner`).
   - This is removed after the campaign.
3. **The ledger and evidence moved, with hashes.**
   - Copied to HOST_C: 213 files (`attempts.jsonl`, `attempts.jsonl.heads/00000001` to `00000007`, M1's and M2's evidence directories with their `.preflight.json`, and M1's `rerun-record.json`).
   - A sha256 manifest was computed on the laptop before the copy
     (manifest sha256
     `90bba9420cda7cf4120fa4d45e81cab6cd4133707b9b67266486967841d503b7`)
     and verified on HOST_C after it.
   - The laptop's tar also wrote 213 AppleDouble files (`._<name>`). The
     pinned tools refused the ledger because of them (a sidecar naming
     lines the ledger does not hold). Exactly those 213 files were
     removed by explicit list, and the manifest was verified again.
4. **Ledger continuity (the pinned tools on HOST_C).**
   - `campaign.read` (chain, sidecars, evidence root): 7 lines, head seq
     7 `765e810778947d303734cdf0589b10d0d9fef70991a64e41a9ddf23d88d42eda`.
   - M1's verdict is Not run and M2's is Complete, read from the
     recorded paths.
   - `check_slot` gives CAP1 slot 3 and refuses S1 ("only after a
     Complete CAP1").
   - `tools_sha256` computed on HOST_C by `evidence.tools_sha256` over a
     `git archive` of `fe99e2e8`: `0d7c9ddd…`, every file's digest equal.
5. **The ledger of record is HOST_C's from 2026-12-04.**
   - The laptop's copy is a superseded snapshot at seq 7. It was
     renamed so the tools refuse it as missing:
     `attempts.jsonl.superseded-seq7` and
     `attempts.jsonl.heads.superseded-seq7`, read-only. The pinned
     tools on the laptop now refuse with "no attempt ledger".
   - A note beside it points to HOST_C and says never to rename it back
     or run `init-ledger` there. The laptop's evidence copies stay as
     they are.
   - When the evidence is copied back after the campaign, it is copied
     without macOS metadata (`COPYFILE_DISABLE=1`, no AppleDouble files)
     and verified against a manifest again.
6. **The operator's key** (the user's decision of 2026-12-04; no agent
   forwarding, so the run does not depend on the laptop).
   - On HOST_C, a dedicated ED25519 key without a passphrase, mode 600,
     fingerprint `SHA256:U2ykGbHlm6EiB8RfoOfv0CevOOF+6N+FGuVuAlI1kmY`,
     comment "arca-lake r110-c3 operator on HOST_C, 2026-12-04, remove
     after campaign". The private key never left HOST_C.
   - Its public key was appended to `~/.ssh/authorized_keys` of
     `ubuntu` on HOST_A, HOST_B and HOST_C. HOST_C is included because
     the driver contacts HOST_C itself (host3).
   - On each host the file was backed up first
     (`authorized_keys.bak-r110-c3-20261204`). It went from 2 lines to
     3, the first 2 unchanged by sha256 (`5d04a99f…`, the same on all
     three), the third the operator's key.
7. **Host keys, unchanged and strict.**
   - HOST_C's operator area holds a known_hosts file of the laptop's
     verified entries for the three hosts, verbatim (9 lines, sha256
     `d99f6bdd20ae1cd899d86aca83e1f2d2ff8a50cadcce3fb3c2971528935d5030`).
     No new host key was accepted.
   - The pinned tools' ssh calls take no key or known_hosts option. So
     HOST_C's `~/.ssh/config` (absent before) holds one block for
     exactly the three hosts' addresses: `IdentityFile` the operator's
     key, `IdentitiesOnly yes`, `UserKnownHostsFile` that file,
     `StrictHostKeyChecking yes`.
   - Checked from HOST_C with no agent, by the tools' own ssh form
     (`BatchMode=yes`, `ConnectTimeout=10`): HOST_A, HOST_B and HOST_C
     each answered `hostname` and its boot ID with the operator's key
     and the host key matched. The boot IDs, all booted 2026-12-04
     12:36Z, are `80795b55`, `52ca9481` and `2d24a790`.
8. **What the operator move changes.**
   - The operator no longer depends on the laptop. The driver runs in
     tmux on HOST_C; the laptop only starts and reads it.
   - If the driver ends unexpectedly, HOST_B's sentinel and guards stop
     the test on the lost heartbeat (120 s), as before.
   - HOST_C is itself a watched host. The driver, the operator watchdog
     and the evidence collection use its memory, root and load, so their
     use can trigger an R-110 stop. Their expected footprint:
     - the evidence about 0.5 GB on HOST_C's `/`;
     - the driver's memory: there are no operator samples from M2, so it
       is estimated from loading M2's `samples.json` and `ledger.json`
       in Python (76 MB and 143 MB) scaled to CAP1's rounds and
       attempts: about 0.5 GB of samples and 1.2 GB of ledger, so about
       2 to 2.5 GB at the run's end, against HOST_C's 7.5 GB and its
       1 GiB floor;
     - its load is small, except for the collection at the end.
   - The operator watchdog now shares the virtualisation host with
     HOST_B. All three hosts are one hypervisor's VMs (they
     rebooted together on 2026-11-23 and 2026-12-04), so a host-level failure takes
     the test and its operator together. The guards' and the sentinel's
     own stops are unaffected.
9. **CAP1's configuration (changed fields only).**
   - `run_id` `r110-c3-cap1-20261204T130923Z`, with the remote
     directories under it.
   - `local_dir` on HOST_C (item 2).
   - `attempt_ledger` and `evidence_root` unchanged: the identical
     paths, now on HOST_C.
   - Everything else is as in §15 "before CAP1". `driver.py check` on
     HOST_C: valid for a run, `config_sha256`
     `3c0959160f9445d2e836a4e5be3f0f172ac37b805efb5d9f252dffdc2010e3d1`.
   - HOST_C's `/` has 92.2 GB free, above its floor (25.5 GB:
     max(10 GiB, 20 %)) and above 20 GiB for the evidence root.
10. **Removal after the campaign:**
    - the operator's key line from the three `authorized_keys` (checked
      against the backups' hashes);
    - HOST_C's `~/.ssh/config` block, its known_hosts file and the key
      pair;
    - the `/Users` tree on HOST_C, after its evidence is copied back and
      verified;
    - the operator area.

### 2026-12-05, after CAP1: Incomplete (P2 not evaluable), the gate not met, S1 not run

CAP1 ran once in slot 3. Its outcome is `Incomplete`; the gate after M2
and CAP1 is `NOT MET`; S1 is not started and slot 4 stays unused. The
campaign goes back to the maintainer (§6.3, §7). No value of this plan
moves.

1. **The run.** `r110-c3-cap1-20261204T130923Z`, binary H, tools
   `fe99e2e8` (`tools_sha256` `0d7c9ddd…`, checked before every driver
   command), configuration `3c0959160f9445d2e836a4e5be3f0f172ac37b805efb5d9f252dffdc2010e3d1`,
   approval `f76b8fb2ef78595892eb61a9b71261a22ad51d52d4a4c07a82a40454a8c25215`,
   operator on HOST_C (§15 "Operator moved to HOST_C").
   - Preflight 2026-12-04 13:38Z: every check passed (ledger seq 8,
     `75b9bd1d…`). The hosts had been cold-booted together at 12:36Z.
   - Run 13:41:15Z to 21:35:22Z (ledger seq 9, `08d7c804…`); no stop, no
     finding; the collection complete (119 files, 0 errors) and its saved
     copies verified.
   - **Verdict line seq 10**
     `2a36a4e423f88278cbe9d305869a8229da4760b16f541048efd0a1fe353f1f4c`:
     `Incomplete`, `result.json` sha256
     `d929f728b089a51391e6fa8d786248a729216b04f1fe2a79385075aa5b64f6c3`.
   - The only missing item: "P2: not evaluable: gateway0: writes refused
     (admission state 3 or more) before the drain ended".
2. **Stage times** (each within its maximum): 1, 5.6 s; 2, 154 s; 3,
   3,312 s; 4, 6,268 s; 5, 5,889 s; 6, 5,405 s; 7, 7,410 s. The run took
   about 7.9 h.
3. **The phases** (the pinned analyser, `cap.py`):

   | Phase | Deletes | Records (3n) | Window | Drain rate | Evaluable |
   | --- | --- | --- | --- | --- | --- |
   | P1 (D1 under stage 4's fill) | 15,881 | 47,643 | 875.8 s | 54.4/s | yes |
   | P2 (stage 5) | 69,897 | 209,691 | (3,605.3 s) | (58.2/s) | **NOT EVALUABLE** |
   | P3 (the churn) | 27,447 | 82,341 | 5,482.8 s | 15.0/s | yes |

   P2's window and rate are shown in brackets: they come from a phase
   the pinned rules make not evaluable, and they are **not usable for
   the gate**. None of the measured values is usable for the gate except
   as the gate record below takes them.
4. **The flaw in the pinned analyser.** R5's refusal rule ("writes
   refused, admission state 3 or more, before the drain ended") is
   applied to every phase. Stage 4 ends at the designed write refusal,
   and that refusal carries into stage 5: gateway0's admission state was
   3 from 6,231 s into stage 4 (37 s before stage 5) until 1,388 s into
   stage 5, when stage 5's own deletes had been reclaimed. P2's window
   starts at its first delete, so under S's stage order P2 could never
   be evaluable. The rule was meant for P1 (a refusal of the fill
   before D1's drain ended); applying it to P2 is a flaw of the pinned
   analyser, not a product finding. **No re-analysis after the run
   (a changed rule, a different window) is used as gate evidence.**
5. **The gate after M2 and CAP1**, computed on HOST_C with the pinned
   `gate.py` for the record. Its S1 configuration is documentation only
   (run ID `r110-c3-s1-20261204T230131Z`, sha256
   `0850d887d8a744b5d02b70e419e73fa175121b3084946782a2648127e353c0d8`):
   never approved, preflighted or claimed. **`s1-config-doc.json` is
   never to be claimed: any future S1 needs a fresh configuration, a
   fresh approval and a fresh gate record.** The record is stored outside
   both evidence directories, sha256
   `1edf0232658764583e2c6321c7d5c7880500a6a329ae29ecd486360b92cac158`.
   **Verdict `NOT MET`.**

   | Row | Result | Value | Limit |
   | --- | --- | --- | --- |
   | 1 M Complete | PASS | Complete | |
   | 2 R_b derived | PASS | 105,876 | |
   | 3 R_b band | PASS | 105,876 | 74,000 to 115,000 |
   | 4 S's values | PASS | L0 63,525, D1 15,881, S4 63,525, L1 31,762 | the formula's |
   | 5 C2's unit | PASS | 1,536 | 1,536 |
   | 6 FoundationDB × 1.5 | PASS | ⌈1.5 × M's 2,471,164,212 B⌉ = 3,706,746,319 B (CAP1's 462,580,752 B, the smaller) | 3,711,503,209 B |
   | 7 test directories | PASS | rows 10,149,197,263 B; use 7,445,529,654 B | 12 GiB; 10,153,954,153 B |
   | 8 free floors | **FAIL** | HOST_B 31,027,310,592 B; evidence left 89,918,765,075 B | 20,891,372,393 B; 198,922,031,104 B |
   | 9 roots | PASS | 91.8 %, 81.4 % | 10 % |
   | 10 memory | PASS | 4,451,222,068 B (M's + 256 MiB; CAP1's 1,491,730,432 B) | 5,337,255,936 B |
   | 11 stage times, S total | **NOT EVALUABLE** | P2 not evaluable | |
   | 12 stage 7 | **NOT EVALUABLE** | needs 11's extrapolation | 14,400 s |
   | 13 D1 within 1,200 s | PASS | T13 950.8 s | 1,200 s |
   | 14 C1b | PASS | 1,349.0 s | 3,000 s |
   | 15 the churn | PASS | trend holds (68 passes), completed; M4's | |
   | B1 attempts | PASS | 446,170 (CAP1's 408,791) | 500,000 |
   | B2 PUT bytes | PASS | 162,847,744 B | 1 GiB |
   | B3 evidence | PASS | 679,398,146 B (CAP1's) | 2 GiB |
   | CAP1 | **FAIL** | Incomplete | Complete, every phase evaluable |

   **Row 8 is a second flaw of the pinned gate.** It takes the smaller
   free space and the larger floor across M2's and CAP1's preflights.
   M2's operator was the laptop (floor 198,922,031,104 B: 20 % of its
   disk); CAP1's is HOST_C (92.2 GB free). After the operator moved, the
   row compares one machine's free space with the other's floor. The
   result stands as computed; it is not re-evaluated.
6. **What follows.**
   - S1 is not started: the claim refuses it (no Complete CAP1), and the
     gate is not met. Slot 4 stays unused.
   - The campaign goes back to the maintainer. Any further run needs the
     maintainer's decision and its own record. **The maintainer's
     options** (listed as options; none is chosen here):
     1. Accept the outcome: CAP1 `Incomplete`, the gate not met, S1 not
        run; the campaign ends without a judged S.
     2. Keep this record of the two flaws (items 4 and 5) as information
        only. It is already added, and CAP1's outcome is unchanged by it.
     3. A new plan and a new approval (a new campaign, or slots
        explicitly added), with the refusal rule corrected (P1 only) and
        row 8 fixed (each machine's free space against its own floor),
        both reviewed before any new run. CAP1's data never counts for
        that gate.
     4. A maintainer exception to the rules, recorded plainly as a
        change made after the run. It is not an analysis option.
   - Kept pending the user's decision: CAP1's run directory on HOST_B
     (collection verified), and the operator setup on HOST_C (the
     operator key in three `authorized_keys`, HOST_C's `~/.ssh/config`
     block, the `/Users` tree).
   - Backup: CAP1's evidence, the gate record, the documentation-only
     S1 configuration and HOST_C's ledger (10 lines, with its sidecars)
     were copied to the laptop without macOS metadata, a 143-file
     sha256 manifest verified on both sides, and the ledger read back
     with the pinned tools. HOST_C's ledger stays the ledger of record.

### 2026-12-07, after CAP1: corrected rules, CAP2 (slot 4) and S1 (slot 5)

No run, no claim and no preflight is made by this record. Binary H is
unchanged. The tools change (fix A, fix B and the slot revision), so they
are pinned again; the pin is set in a later "before CAP2" record. The
rules below apply **from CAP2 on**. Nothing earlier is rewritten.

1. **The user's instruction of 2026-12-07.**
   - Two flaws of the pinned tools are to be fixed: fix A (CAP's refusal
     rule) and fix B (row 8 of the gate). The instruction also covers the
     tests, analyser, gate, claim, approval and ledger checks they need,
     and this record.
   - Slot 4, reserved for S1 by §15 "CAP1", is **CAP2**.
   - One slot is added: **slot 5, S1**. S1 runs only if CAP2 is Complete
     and the whole gate after M and CAP2 is `MET`.
   - The campaign stays the same: at most **5 slots**, no new campaign and
     no reset.
   - Not allowed: CAP3, S2, S3, any further M, or the same run under
     another name. Slot 5 is never used to retry CAP2. A consumed slot is
     never returned.
2. **CAP1 stays as it is.** `r110-c3-cap1-20261204T130923Z` keeps its
   verdict, `Incomplete` (ledger seq 10, `2a36a4e4…`). Its gate record
   keeps `NOT MET` (`1edf0232…`). Its result, configuration, approval,
   evidence and ledger lines are not changed.
   - Its two flaws are recorded in §15 "after CAP1: Incomplete", items 4
     and 5. P2's refusal rule applied to every phase; row 8 compared one
     machine's free space with another machine's floor.
   - CAP1's data is used for nothing that follows: not as CAP2's
     substitute, not as S1's basis, and not for any gate. A re-analysis of
     its evidence with the fixed analyser is kept privately, labelled
     "diagnostic / non-admissible", and changes no verdict.
3. **Fix A: R5a, the refusal rule by the phase's place in S's order**
   (`cap.py`). It applies only to a new CAP run, CAP2. It is never applied
   to CAP1's evidence and never changes CAP1's verdict.
   - **P1** (D1's drain *before* the fill's refusal) keeps the rule. Any
     admission state of 3 or more in its window, or its stage's recorded
     refusal start at or before the drain's end, makes P1 not evaluable.
   - **P2 and P3** may begin under a refusal carried in from an earlier
     stage's recorded refusal: one in force at every sample from its
     recorded start to the phase's base. That alone does not make the
     phase not evaluable.
     - Stage 4 ends at the designed refusal, and the refusal lasts until
       stage 5's own records are reclaimed. Under S's order, P2 always
       begins under it.
     - At H, the gateway refuses such a write before any shard exists, so
       it leaves no record to reclaim.
   - A phase is still not evaluable if:
     - a refusal begins inside its window;
     - the state returns to 3 after it fell below 3;
     - there is a refusal at the base without such a recorded start;
     - the phase's own stage records a refusal start at or before the
       drain's end;
     - the admission state is not sampled over the window;
     - the carried state rises at any sample from its recorded start
       through the refused part of the window. A worse state is entered
       at once, so a rise is another refusal replacing the carried one.
       A fall from 4 to 3 is allowed, because the controller leaves a
       refusal one state at a time (`backpressure.rs`, `step_inner`).
   - **Limitation.** A refusal that begins while the carried one is still
     3 or more, at the same value, cannot be told apart in the samples. A
     gateway's stale admission record is also escalated to 3
     (`crates/gateway/src/cluster/admission.rs`). A gateway's refusal
     leaves no shard. Refusals that leave records to reclaim are caught by
     the counters of shards the nodes refused and PUTs the commit queue
     refused, which every phase keeps.
   - **Every phase keeps** all the other checks:
     - the contamination checks (orphans removed, shard writes the nodes
       refused for capacity, PUTs the commit queue refused), now counted
       from the phase's base rather than its first delete;
     - other stages' DELETEs, a base that is not quiet;
     - gaps, counter resets, process restarts, leadership and fence
       changes, skipped passes, required samples;
     - the drain's end (3n records and every node back to its base);
     - P3's churn rules and per-window floors.
   - The rule is a property of the phase, never of a run ID or a value.
4. **Fix B: row 8 of the gate after M and CAP2** (`gate.py`). Every free
   space is compared only with the floor of the file system it was read
   on, at the time it was read. Three things are kept apart:
   - **Each past run's fitness.**
     - M2 is judged on its own operator (the laptop) and HOST_B at M2's
       preflight. CAP2 is judged on HOST_C and HOST_B at CAP2's preflight.
     - Each operator file system's free space, less the run's own
       evidence (twice its collection), must be at least its own floor.
     - HOST_B's data mount must hold the run's own test-directory cap
       above its floor.
   - **S1's headroom**, only on the file systems S1 writes: HOST_C, the
     operator, whose root holds the evidence, and HOST_B's data mount.
     - It is read from CAP2's preflight, the latest reading there.
     - It subtracts what CAP2 added after that preflight: its evidence on
       HOST_C, and its run directories on HOST_B, counted as kept because
       their removal is not in the evidence.
     - It subtracts what S1 will add: its evidence (twice B3), and its
       test-directory cap above the floor on HOST_B.
     - The floor is never below the recorded one or the guard's:
       max(10 GiB, 20 %), and 20 GiB for the evidence root. Each check
       records the floor applied and where it came from (recorded, S1's
       guard, evidence root). HOST_C's root on a device of its own has no
       recorded floor; S1's guard floor is applied and named, never 0.
     - S1 must write where CAP2 read: the same hosts and roles, operator
       paths and data mount. Nothing is ever reserved on the retired
       laptop.
   - **S1's own preflight** reads the live space again. That check is
     separate from the gate's data.
   - **Identity.**
     - From CAP2 on, every preflight value records its machine
       (`/etc/machine-id`), its file system (device and mount), the path,
       the size and the time.
     - A file system is a machine plus a device. The same path on two
       machines is two file systems. Two paths on one device are one file
       system: its free space is counted once, and what is added to it is
       summed. One device read with two sizes is a contradiction.
     - M2's preflight lacks these fields. Its operator values take labels
       (machine, file system "not recorded", purpose, source) from an
       explicit capacity identity mapping. The mapping is private, tied
       to M2's preflight by sha256, and built from §15 "Operator moved to
       HOST_C" and M2's configuration, never from current data. The gate
       record names its path and sha256. The claim reads it once, checks
       the sha256, and recomputes the gate from those same bytes (a file
       swapped after the check is never used).
     - **Row 9** (the roots of HOST_A and HOST_B). That they are the same
       two machines in M2's preflight and CAP2's is asserted by this plan
       (§15 "Operator moved to HOST_C": only the operator moved). M2's
       records do not prove it, because they carry no machine ID. The row
       records each host's machine IDs and this basis. Where both
       preflights record a machine ID, the two must agree; two different
       IDs are a contradiction, and row 9 is then `NOT EVALUABLE`.
     - A value without an identity, a contradiction, or a value that is
       not a whole number of bytes is not known, and row 8 is then `NOT
       EVALUABLE`.
5. **The slot revision** (`campaign.py`).
   - CAP2's and S1's configurations and approvals name the revision
     exactly in `campaign_revision`: this record's title, five runs at
     most, slots `{"cap2": 4, "s1": 5}`.
   - CAP2 (`r110-c3-cap2-<UTC>`, kind `cap`, `judged: false`) takes slot
     4 only after a Complete M and a CAP1 recorded as not Complete.
   - S1 takes slot 5 only after a Complete CAP2, with its `result.json`
     as recorded. Its approval names CAP2's result and the record of the
     gate after M and CAP2. At the claim, the gate is computed again from
     the ledger's M and CAP2 evidence, S1's configuration and the mapping.
     CAP1's evidence is never an input, and an edited record never passes.
   - Refused:
     - an approval of the earlier (four-slot) rule for slot 5, or for CAP2
       or S1;
     - slot 5 for anything but S1;
     - CAP1's result passed as CAP2's;
     - the documentation-only S1 configuration (§15 "after CAP1:
       Incomplete" item 5: its run ID and sha256);
     - stale anchors, superseded ledgers and duplicate claims, as before.
   - `pin_changes` comes from the ledger's history
     (`campaign.required_pin_changes`). For CAP2 that is three tools
     entries: M1 `672369fd…`, M2 `ad5fe9c6…` and CAP1 `0d7c9ddd…`.
6. **CAP2 and S1: limits, start and stop.** Both are as §15 "CAP1" and
   "before CAP1", with S1's values from M2's `R_b` 105,876 (L0 63,525,
   D1 15,881, stage 4 at most 63,525, L1 31,762). The limits are
   unchanged:
   - live run at most 15 h; drain and collection 30 min each; approval
     window at most 24 h;
   - at most 500,000 attempts and 1 GiB of PUT bodies;
   - 20/s, burst 5, concurrency 4, with the probe's slot kept;
   - the private FoundationDB's cap 3,711,503,209 B; the test
     directories' cap 10,153,954,153 B;
   - the churn 5,400 s, with its overall and per-window floors;
   - condition 13: window + 75 s ≤ 1,200 s; stage 5 ≤ 9,000 s; C1b ≤
     3,000 s.

   Start conditions:
   - HOST_C's ledger of record is read again and verified at seq 10
     `2a36a4e4…` before any claim;
   - the tools pinned at this change's merge commit;
   - a fresh configuration and approval for each run;
   - a formal preflight.

   S1 also needs a fresh `MET` gate record from M2 and CAP2. **If CAP2 is
   not Complete, or the gate is not met, S1 is not run, CAP2 is not
   retried, and the campaign ends without a judged S.**
7. **HOST_C stays the operator** (§15 "Operator moved to HOST_C"), and
   it is the capacity basis for S1's evidence. HOST_B carries every test
   process.
8. **Tested locally only** (never a host measurement):
   - `test_cap`: the carried refusal, and the whole S program on the
     simulated cluster with the refusal ending as H ends it;
   - `test_gate.Floors`: each machine against its own floor, one host
     with two file systems, one path on two machines, several paths on
     one file system, unknowns, floors never lowered, HOST_B's headroom;
   - `test_c3_revision`: every refusal of the revision;
   - `test_c3_hosts`: the identity fields;
   - the mutation entries for each of these.

### 2026-12-08, before CAP2: the tools pin for CAP2 and S1, CAP2's configuration and its approval (no run)

No run, no claim and no preflight is made by this record, and no value of
this plan moves. CAP2's approval cites this record (`pin_changes[].record`).

1. **Basis.** The user's instruction of 2026-12-07 and §15 "2026-12-07,
   after CAP1: corrected rules, CAP2 (slot 4) and S1 (slot 5)". Binary H
   is unchanged: commit `6fa65b39c304d3590b50c98665cd78bb2b4060b5`,
   sha256 `89b4566364a233433e7a586a6f4dc130b930bf829b43d2a12b62e1453b6cf995`,
   build record `63d37df4fbd8fcf630105d1508e264e61a3772df79c756e8606f82495bafc46d`.
2. **The tools pin for CAP2 and S1** is `db5ab0e67cfd21f5effb5e375139dc2c72a53ac3`,
   `tools_sha256` `ab53896df7d02a4883901f9f95d30cd0ebb927101890da582ecf616462723914`,
   computed in a clean worktree of that commit; every file's sha256 equals
   its git object's:

   | file | sha256 |
   | --- | --- |
   | `__init__.py` | `cb992947532206865a02a2469ca06ab860d4b63f15bea7adc0b97efdda292564` |
   | `budget.py` | `8f13c6e4b957d6f256887302be71a10affe5957c3d2cd630c53e9edb337685ef` |
   | `campaign.py` | `57b7d04168a08a09c700dd4887b847021b61b2c513f72f7234bf1be7df69925d` |
   | `candidate.py` | `fc471432c596ce0f730af7ab31c890f09ab98ec582be7187f9f297b9aeb1ee10` |
   | `cap.py` | `3e7acee8949e6169f8a0ebe27c631ff075eeb468bc452c01319fb35b91465cd1` |
   | `common.py` | `735d1458b230913cefaf35a299326ff51664899cfc2c498899e4407d25cea1e9` |
   | `driver.py` | `fbe39a1d2d09a75fa427d1ad54e73fd2bcfc3906574140322abd2c4820bd87ad` |
   | `evidence.py` | `cbc6f37f0c356f0eb2d827dff92f2ab47ffc86501d935709a5b43c053e3119ac` |
   | `gate.py` | `d606d90d2ab4c10b45164f26b74661485f75ff7a601f6da2818c90bc7794ad88` |
   | `guard.py` | `8fdb6e3a4ca6d5011d59813e3350979ef67e611591834ec56780470cad4c6c6e` |
   | `judge.py` | `541a356bd6dff5fbfab12b6f039544012603d09206aa4580e9c4b0201d0c1f4d` |
   | `ledger.py` | `506d0bfe19aebc442800736d07db7fe88064e238157d69406655fa90a05f78ef` |
   | `load.py` | `227a690dec32b376173fda60cf510d2b896518c52d65412b7b0e454620976d6b` |
   | `proc.py` | `e99b83c44b14dbe0c93a6457385c2fddbee19b844e965cf22d264a02222981a4` |
   | `remote.py` | `a0f64233721fc4f0ebc800e07ac0c91541f5303bd2ab5373fad0e81036322ed0` |
   | `s3.py` | `6c5dfbfa736c76ff9ee1d6bb03587bcd65fcd4705e6ec91f434172a06e9b8a34` |
   | `sampler.py` | `d91f395355883748bc1b653527570cf7236fe0cd1e4d7fbed85697674574db52` |
   | `watchdog.py` | `f43bb731ae583ac6d6abb2cd309b7b853e1e5791c6501c74cd5ad0f69d008b9f` |

   Merged since CAP1's pin (`fe99e2e8`):
   - #121: fix A;
   - #122: fix B, the slot revision and the record "after CAP1: corrected
     rules";
   - #123: serde_json 1.0.157 (`Cargo.lock` and `CHANGELOG` only, not
     the tools). H is not affected: `raw_value` is not enabled in H's
     dependency graph;
   - #124: mutation entries (tests only).
3. **`pin_changes` for CAP2's approval**, derived by the tools from the
   ledger's history (`campaign.required_pin_changes`), three entries:
   `[{"item": "tools", "from": "672369fdbf863c0e155d122aedd8e31712570823aaa87581ca221b41e564bad2", "record": "2026-12-08, before CAP2: the tools pin for CAP2 and S1, CAP2's configuration and its approval (no run)"},
   {"item": "tools", "from": "ad5fe9c61c1e0dadac84bef8794fa8893f22459b948b7778332206000b298389", "record": "2026-12-08, before CAP2: the tools pin for CAP2 and S1, CAP2's configuration and its approval (no run)"},
   {"item": "tools", "from": "0d7c9ddda1dbe3e167c127131d1d7e22ffac01942c176050408896eca0606e1b", "record": "2026-12-08, before CAP2: the tools pin for CAP2 and S1, CAP2's configuration and its approval (no run)"}]`
   (M1, M2 and CAP1 respectively).
4. **CAP2.**
   - Kind `cap`, `judged: false`, slot 4, `campaign_revision` naming
     the record "2026-12-07, after CAP1: corrected rules, CAP2 (slot 4)
     and S1 (slot 5)" (five runs at most, slots `{"cap2": 4, "s1": 5}`).
   - S1's values and the limits are unchanged: §15 "before CAP1" item 3
     and "after CAP1: corrected rules" item 6. Roles as CAP1's: HOST_C the
     operator, HOST_B every test process.
   - Approval scope: `preflight`, `run`, `collect`, `teardown`. The
     window is at most 24 h and covers the run's 15 h, the 30 min drain and
     the 30 min collection.
   - The run ID, the configuration's sha256 and the window are fixed in
     the approval, not here.
5. **The attempt ledger.**
   - Expected head: seq 10 `2a36a4e4…` on HOST_C, read again and verified
     there before the claim.
   - The claim reads CAP1's verdict from the evidence path the ledger
     records. That path exists only on the operator (HOST_C), so a check
     run off the operator refuses CAP2. This was seen in an offline
     precheck on a copy of the ledger.
   - The same precheck, with CAP1's result read from a verified backup,
     gave CAP2 slot 4 and refused S1. That is an offline check, not a
     claim.
6. **No host contact for CAP2.** The hosts were unreachable on 2026-12-07
   and 2026-12-08; nothing has contacted them for CAP2. CAP1's verdict,
   its `NOT MET` gate record and its evidence are unchanged. If CAP2 is
   not Complete or the gate is not `MET`, S1 is not run and nothing is
   retried.

### 2026-12-10, after CAP2: interrupted by a host outage (Incomplete; S1 not run)

1. **The run.** CAP2, run ID `r110-c3-cap2-20261208T160651Z`, slot 4,
   under §15 "2026-12-07, after CAP1: corrected rules, CAP2 (slot 4) and
   S1 (slot 5)" and "2026-12-08, before CAP2: the tools pin for CAP2 and
   S1, CAP2's configuration and its approval (no run)". Pins:
   - H `6fa65b39c304d3590b50c98665cd78bb2b4060b5` (binary
     `89b4566364a233433e7a586a6f4dc130b930bf829b43d2a12b62e1453b6cf995`,
     build record `63d37df4fbd8fcf630105d1508e264e61a3772df79c756e8606f82495bafc46d`);
   - tools `db5ab0e67cfd21f5effb5e375139dc2c72a53ac3` (`tools_sha256`
     `ab53896df7d02a4883901f9f95d30cd0ebb927101890da582ecf616462723914`);
   - plan `61015f604c98997cd95b2a3ff9221e035abb2958`;
   - configuration sha256 `53f0025fdfd73c56bf56b29713de3b9122d786ecef5140006d2275ded6486d44`;
   - approval sha256 `71dc9a724b8f7cf23bba4ef9fcdddf29810cc99211ca4b56acc2fdb06f610c21`,
     window 2026-12-08T16:08:03Z–2026-12-09T15:08:03Z.
2. **Preflight and start.** The hosts had been rebooted by a host restart
   before the run; the boot baseline was recorded at the preflight. The
   formal preflight passed all 23 checks, including the corrected
   per-machine free-space rules (HOST_B's data mount 29.93 GB free against
   20.89 GB needed; HOST_C 91.4 GB against its own 25.5 GB floor). Ledger
   seq 11 `5bafbc1bb9b88e139b966edc4e0f98aa79e9b4b5a392dca35c263bdcbc582129`
   (preflight contact), seq 12
   `aa58eccb858c96795353740282ea73322ffdf3d3c5cd8d471f49697d0783232d`
   (run contact). The run started at 2026-12-08T16:10:34Z.
3. **The outage.** The whole virtualisation host went down during stage 3
   (the L0 fill), about 29 minutes into stage 3 (stage 3 began at
   16:13:14Z). The last records on HOST_B (load
   ledger, segments, gateway log, FoundationDB) are at 16:42:14Z, the last
   heartbeat at 16:42:03Z. There is no guard or sentinel stop record and no
   alarm: this is consistent with the host going down, not with a run
   failure. All three VMs came back rebooted (2026-12-09 01:04Z) after the
   maintainer restarted the host and updated its BIOS. No measurement of
   P1–P3 was made.
4. **Closing.** Recorded with the driver's `close` (no `result.json`):
   ledger seq 13 `4b08b50175c7a82c75060824f2ca9eeb9c7b4dbbfaa0eb8fc1caddefb55c1dcf`,
   verdict Incomplete, closed, written 2026-12-09T23:45:13Z. The ledger reads whole (13 lines). The
   run's directory on HOST_B is kept uncollected: the approval window had
   ended, and nothing is collected outside it. The operator's files are
   backed up on HOST_C.
5. **No retry, S1 not run.** Per the user's instruction of 2026-12-07,
   CAP2 is not retried, slot 5 is not used for a retry, and S1 is not run
   (the claim refuses S1 without a Complete CAP2). Slots 1–4 are spent and
   slot 5 can only be S1 after a Complete CAP2, so the campaign cannot run
   anything further under the approvals in force. CAP1's verdict and its
   gate record are unchanged.
6. **Lessons.** The three VMs share one virtualisation host, which failed
   three times during the campaign (unreachable from 2026-12-03 until the
   VMs came back rebooted on 2026-12-04; unreachable on 2026-12-07/08
   until a host restart; and during CAP2 on 2026-12-08). A host outage cannot be stopped by the on-host guard or
   sentinel. The maintainer's options (none chosen here):
   - (a) end the campaign as it stands;
   - (b) a new explicit approval of an additional CAP slot (slot 5 stays
     S1), after the host is judged stable;
   - (c) a new campaign plan.

   The maintainer has since chosen (c): a new campaign, r110-c4, recorded
   separately.

### 2026-12-10, a new campaign r110-c4: CAP up to twice and S1, M2's values inherited

No run, no claim and no preflight is made by this record, and no host was
contacted for it. Binary H is unchanged. The tools change (the campaign
`r110-c4` beside `r110-c3`), so they are pinned again; the tools pin, the
plan commit, the new ledger's anchor, the configurations and the approvals
are set in a later "before c4 CAP1" record. The rules below apply to
`r110-c4` only. Nothing earlier is rewritten.

1. **The user's decisions of 2026-12-10.**
   - `r110-c3` ends as it stands. No further run, claim or verdict of
     `r110-c3` is made.
   - A new campaign, `r110-c4`, is approved: CAP up to twice and S1, with
     M2's values inherited (no new M).
   - It starts **without a stability wait** (item 7).
2. **`r110-c3` as it ends.** Its ledger of record (on HOST_C) is final at
   seq 13 `4b08b50175c7a82c75060824f2ca9eeb9c7b4dbbfaa0eb8fc1caddefb55c1dcf`:
   - M1 `Not run` (seq 4);
   - M2 `Complete` (seq 7; run `r110-c3-m2-20261202T201102Z`, `result.json`
     sha256 `354074d640ed5ca54b4d3a452282f109fb7d4d4c22e6c4e3ce8f06d8a600bdb8`);
   - CAP1 `Incomplete` (seq 10, `2a36a4e4…`; the analyser's flaw, fixed
     since by #121 and #122, item 4 of §15 "after CAP1: Incomplete");
   - CAP2 `Incomplete`, closed with no result (seq 13): the shared
     virtualisation host went down during its stage 3 (§15 "2026-12-10,
     after CAP2: interrupted by a host outage (Incomplete; S1 not run)");
   - slot 5 unused, and never used. S was never run in `r110-c3`.

   Its ledger, evidence, approvals, configurations and gate records are
   read-only inputs from now on. They are never written, and none of them
   claims a slot of `r110-c4`.
3. **M2 inherited, pinned and verified at every claim** (`campaign.py`
   `INHERITED_M`, `check_inherited_m`). M2 is never re-judged and no new M
   is run.
   - The pin: run ID `r110-c3-m2-20261202T201102Z`; its `result.json`
     sha256 `354074d6…` (as above); the digest
     `5472357f8e349e6741879ada062ba5273a90465cfba9c15a57293d4cb45e9186`
     of the files the gate reads (`config.json`, `timeline.json`,
     `samples.json`, `ledger.json`, `result.json`,
     `private/manifest.json`, and the preflight record beside the
     directory: the sha256 of the canonical JSON of `{file: sha256}`,
     `campaign.inherited_digest`); `R_b` 105,876; and, as provenance,
     `r110-c3`'s final head, seq 13 `4b08b501…`.
   - S's values follow from that `R_b` by §4.2 unchanged: L0 63,525,
     D1 15,881, stage 4 at most 63,525, L1 31,762, live set at most
     127,050. Every M2 extrapolation the gate uses is M2's, as for
     `r110-c3`.
   - Every `r110-c4` configuration names the pin as `inherited_m`: the
     pinned values exactly, plus two absolute paths, M2's evidence
     directory and `r110-c3`'s ledger. Its `settings.r_b` must be
     105,876.
   - At every claim of `r110-c4` (each preflight and each run), the tools
     check all of the following, and refuse if any fails:
     - `r110-c3`'s ledger reads whole (chain and sidecar) and ends exactly
       at the pinned head;
     - its M2 run contact names the configuration's evidence directory;
     - M2's last verdict is `Complete` with the pinned digest, and its
       `result.json` still has it;
     - the files the gate reads hash to the pinned digest.
   - The gate computes the digest again from the bytes it reads and
     refuses an M that is not the pinned one. Its record names the digest
     and `r110-c3`'s head; S1's claim checks both. M is never taken from
     a line of `r110-c4`'s ledger.
   - The digest was computed offline on the laptop's frozen copy of M2's
     evidence. That copy is the one verified on HOST_C on 2026-12-04
     (§15 "Operator moved to HOST_C"). The claim verifies HOST_C's copy
     itself. Offline, the same frozen copy derives `R_b` 105,876 again
     (`campaign.derive_r_b`): a consistency check, not a measurement.
4. **Slots.** At most **three**. Each is consumed at its first host
   contact, a preflight's included, and is never returned.
   - **CAP1**, slot 1.
   - **CAP2**, slot 2, only if CAP1's recorded verdict is not `Complete`:
     `Incomplete`, `Not run`, or closed with no result. A CAP1 with no
     verdict recorded, or a `result.json` that no longer has its recorded
     sha256, does not allow CAP2.
   - **S1**, slot 2 after a Complete CAP1, or slot 3 after a Complete
     CAP2. Only after a `Complete` CAP of `r110-c4` (its `result.json` as
     recorded) and with the whole gate `MET`. The gate is M2 inherited
     plus that CAP, as `gate.py` computes it now (every row, fix A, fix
     B), and is computed again at the claim from M2's evidence, the CAP's
     evidence, S1's configuration and the capacity identity mapping. S1's
     approval names the CAP's result and the gate record, as in `r110-c3`.
   - Never: a CAP after a Complete CAP, CAP3, S2, any M, or the same run
     under a new run ID or time.
   - Run IDs: `r110-c4-cap1-<UTC time>`, `r110-c4-cap2-<UTC time>`,
     `r110-c4-s1-<UTC time>`. CAP1 and CAP2 are kind `cap`, `judged:
     false`, as in `r110-c3`.
5. **Separate from `r110-c3`.**
   - A **new attempt ledger** at a new path, created once by
     `driver.py init-ledger`. Its `init` line names `r110-c4`. The ledger,
     the evidence root and the operator directory of `r110-c4` must lie
     outside `r110-c3`'s ledger directory and evidence root.
   - Configurations name `campaign: "r110-c4"`; approvals name
     `campaign: "r110-c4"` and this record in `campaign_record`.
   - Refused, each tested:
     - `r110-c3`'s approvals, configurations or ledger for an `r110-c4`
       slot, and the reverse;
     - a ledger line of the other campaign;
     - `r110-c3`'s `campaign_revision` anywhere in `r110-c4`;
     - `inherited_m` in an `r110-c3` configuration;
     - an approval slot above 3.
6. **Unchanged.**
   - H: commit `6fa65b39c304d3590b50c98665cd78bb2b4060b5`, binary
     `89b4566364a233433e7a586a6f4dc130b930bf829b43d2a12b62e1453b6cf995`,
     build record `63d37df4fbd8fcf630105d1508e264e61a3772df79c756e8606f82495bafc46d`.
   - The stage program and its limits, as §15 "after CAP1: corrected
     rules" item 6:
     - live run at most 15 h; drain and collection 30 min each; approval
       window at most 24 h;
     - at most 500,000 attempts and 1 GiB of PUT bodies;
     - 20/s, burst 5, concurrency 4, with the probe's slot kept;
     - the private FoundationDB's cap 3,711,503,209 B; the test
       directories' cap 10,153,954,153 B;
     - the churn 5,400 s, with its overall and per-window floors;
     - condition 13: window + 75 s ≤ 1,200 s; stage 5 ≤ 9,000 s; C1b ≤
       3,000 s.
   - `cap.py` and `gate.py` rules: fix A, fix B, and every row of the gate.
     `r110-c4` runs within `r110-c3`'s S limits (`r110-c3-s`) and is
     judged with the same amendments.
   - Roles: HOST_C the operator, HOST_B every test process.
7. **Accepted risk: no stability wait.** The user chose to start without
   waiting for the shared virtualisation host to prove stable. During
   `r110-c3`, that one host, under all three VMs, failed three times. A
   failure during a run ends it `Incomplete` (closed). Its slot is spent,
   and only the rules of item 4 decide what may follow: a CAP1 cut short
   allows CAP2, but a CAP2 or S1 cut short ends the campaign without a
   judged S.
8. **Tools changes** (`campaign.py`, `gate.py`, `driver.py`, `judge.py`,
   `candidate.py`). The campaign is a parameter of the same code paths,
   not a copy:
   - run IDs and their campaign (`campaign_of`);
   - each ledger read for its own campaign;
   - `r110-c4`'s slot rules (`_slot_c4`);
   - the approval's campaign and record;
   - `inherited_m` (configuration) and `check_inherited_m` (claim);
   - the gate's pinned M and its digest of the bytes read (`gate.Run`);
   - the claim's recomputation of the gate takes the exact CAP the ledger
     gives (its evidence naming another run is refused), and its M and
     CAP (run IDs, result digests, and M2's file digest) must be the
     ledger's and the pin's;
   - `init-ledger` and the timeline naming the run's campaign.

   `r110-c3`'s rules and records are unchanged.
9. **Tested locally only** (never a host measurement):
   - `test_c4`: every slot rule; the refusals across campaigns; the pin
     missing, mismatched or tampered (each file the gate reads, `r110-c3`'s
     ledger not final, missing or edited, another evidence directory, M2
     not Complete); S1 refused without a Complete CAP of `r110-c4` or
     with the gate `NOT MET`; CAP2 refused after a Complete CAP1; the gate
     on the pinned M only;
   - one mutation entry per new guard (`test_c4`), each killed.
10. **Next.** A "before c4 CAP1" record pins the tools and the plan
    commit, the M2 digest as verified on HOST_C, the new ledger's path
    and init anchor, CAP1's configuration and its approval. Nothing is
    claimed before it.

### 2026-12-11, before c4 CAP1: the tools pin, the c4 ledger, CAP1's configuration and its approval (no run)

No run, no claim and no preflight is made by this record, and no value of
this plan moves. Only HOST_C was contacted, to install the tools, verify
the inherited M2, write CAP1's configuration and create `r110-c4`'s
ledger. HOST_A and HOST_B were not contacted. CAP1's approval cites this
record.

1. **Basis.** The user's decisions of 2026-12-10 and §15 "2026-12-10, a
   new campaign r110-c4: CAP up to twice and S1, M2's values inherited".
   Binary H is unchanged: commit
   `6fa65b39c304d3590b50c98665cd78bb2b4060b5`, sha256
   `89b4566364a233433e7a586a6f4dc130b930bf829b43d2a12b62e1453b6cf995`,
   build record `63d37df4fbd8fcf630105d1508e264e61a3772df79c756e8606f82495bafc46d`.
   The hosts have been up since 2026-12-09 01:04Z (the boot that ended
   `r110-c3`'s CAP2), and no R-110 process was running when this record
   was prepared.
2. **The tools pin for `r110-c4`** is `5a082d45ecac17c78c365896bdae87625db71d89`
   (#128). Its `tools_sha256` is
   `d742973ee479eacd8a6ff5a36c845368f103bcd49090fa0c38aa473f071acb17`,
   computed in a clean worktree of that commit. Every file's sha256
   equals its git object's:

   | file | sha256 |
   | --- | --- |
   | `__init__.py` | `cb992947532206865a02a2469ca06ab860d4b63f15bea7adc0b97efdda292564` |
   | `budget.py` | `8f13c6e4b957d6f256887302be71a10affe5957c3d2cd630c53e9edb337685ef` |
   | `campaign.py` | `d585fdbd97ed53ef4586f55575a2c728a2897b9d99fe8cfe308662c6e671aedd` |
   | `candidate.py` | `203c81b6519574d6b08c3e48e82c5b0702654cf955980da173551bfa6183075a` |
   | `cap.py` | `3e7acee8949e6169f8a0ebe27c631ff075eeb468bc452c01319fb35b91465cd1` |
   | `common.py` | `735d1458b230913cefaf35a299326ff51664899cfc2c498899e4407d25cea1e9` |
   | `driver.py` | `847a0611d888e7d608cc24cfd09b835cb6b4aa647e36dae4dbbb5f38c8a089cd` |
   | `evidence.py` | `cbc6f37f0c356f0eb2d827dff92f2ab47ffc86501d935709a5b43c053e3119ac` |
   | `gate.py` | `bb84ea171d488a5a454689ab0ddd5bef706df0c3da02f6fd2151c02b82ae321b` |
   | `guard.py` | `8fdb6e3a4ca6d5011d59813e3350979ef67e611591834ec56780470cad4c6c6e` |
   | `judge.py` | `ed559ab2e0429eca4fc8876e2b62ad1d146e8152284c31d0872c39b3f768bb74` |
   | `ledger.py` | `506d0bfe19aebc442800736d07db7fe88064e238157d69406655fa90a05f78ef` |
   | `load.py` | `227a690dec32b376173fda60cf510d2b896518c52d65412b7b0e454620976d6b` |
   | `proc.py` | `e99b83c44b14dbe0c93a6457385c2fddbee19b844e965cf22d264a02222981a4` |
   | `remote.py` | `a0f64233721fc4f0ebc800e07ac0c91541f5303bd2ab5373fad0e81036322ed0` |
   | `s3.py` | `6c5dfbfa736c76ff9ee1d6bb03587bcd65fcd4705e6ec91f434172a06e9b8a34` |
   | `sampler.py` | `d91f395355883748bc1b653527570cf7236fe0cd1e4d7fbed85697674574db52` |
   | `watchdog.py` | `f43bb731ae583ac6d6abb2cd309b7b853e1e5791c6501c74cd5ad0f69d008b9f` |

   Merged since `r110-c3`'s CAP2 pin (`db5ab0e6`): #125 (the record
   "before CAP2", docs only); #126 (the record "after CAP2", docs only); #127 (`Cargo.lock` and `CHANGELOG` only, not the
   tools, not H); #128 (`r110-c4`).
3. **The tools on the operator (HOST_C).**
   - A new operator area for `r110-c4`, apart from `r110-c3`'s, holds the
     tools, a wrapper, the ledger, the evidence root and the run's local
     directory.
   - The tools were installed from a `git archive` of the pin, with no
     metadata files and no bytecode. Their `tools_sha256` there is the
     pin, and their per-file map is the same as on the clean worktree.
   - A new wrapper checks that sha256 with the driver's own function
     before every command. `r110-c3`'s wrappers and tools are unchanged.
4. **M2 inherited, verified on HOST_C.** The pinned tools'
   `check_inherited_m`, run read-only on CAP1's configuration, passed:
   - `r110-c3`'s ledger of record reads whole: 13 lines, head seq 13
     `4b08b50175c7a82c75060824f2ca9eeb9c7b4dbbfaa0eb8fc1caddefb55c1dcf`.
   - M2 (`r110-c3-m2-20261202T201102Z`) is `Complete`, with `result.json`
     sha256 `354074d640ed5ca54b4d3a452282f109fb7d4d4c22e6c4e3ce8f06d8a600bdb8`.
   - The digest of the files the gate reads, on HOST_C's copy, is
     `5472357f8e349e6741879ada062ba5273a90465cfba9c15a57293d4cb45e9186`,
     the pin.
   - `R_b` from that copy is 105,876 (L0 63,525, D1 15,881, stage 4 at
     most 63,525, L1 31,762, live set at most 127,050).

   Nothing of `r110-c3` was written.
5. **`r110-c4`'s attempt ledger.**
   - Created once on HOST_C by `driver.py init-ledger`, at
     2026-12-11T00:05:06Z, in its own directory in `r110-c4`'s operator
     area. Its one line is the `init` of campaign `r110-c4`.
   - Anchor: seq 1
     `1dabdb2b8de51b5790f738f54d90bd7bb8c4816d1451b751e430320c85f3b9c1`.
   - Read with the pinned tools on HOST_C: CAP1 takes slot 1; CAP2 and S1
     are refused; read as `r110-c3`'s ledger, it is refused.
   - `pin_changes`, derived by the tools (`campaign.required_pin_changes`):
     none, since there is no earlier run in this ledger.
6. **CAP1's configuration.**
   - Run ID `r110-c4-cap1-20261211T000437Z`, sha256
     `9d072c72913bfabf798aa1da8aa8462c53b7d0ef40247aa30bbcf1dc81230e0c`.
     `driver.py check` on HOST_C, with the pinned tools, gives the same
     sha256.
   - It is `r110-c3`'s CAP2 configuration with these changes: campaign
     `r110-c4`; the run ID; `r110-c4`'s own ledger, evidence root and
     local directory on HOST_C; the run's directories on HOST_B's data
     mount under its run ID; no `campaign_revision`; and `inherited_m`
     naming the pin with M2's evidence directory and `r110-c3`'s ledger
     on HOST_C.
   - Everything else is unchanged:
     - S's values from `R_b` 105,876;
     - the limits (§15 "2026-12-10, a new campaign r110-c4" item 6);
     - the private FoundationDB's cap 3,711,503,209 B and the test
       directories' cap 10,153,954,153 B;
     - the FoundationDB memory 3 GiB with a 1 GiB cache;
     - the ports; binary H, read from its directory on HOST_B and never
       written;
     - roles: HOST_C the operator, HOST_B every test process.
7. **CAP1's approval** names:
   - campaign `r110-c4`, `campaign_record` "2026-12-10, a new campaign
     r110-c4: CAP up to twice and S1, M2's values inherited", run `cap1`,
     slot 1, kind `cap`, `judged: false`;
   - the configuration's sha256 (item 6) and the ledger anchor (item 5);
   - `tools_sha256` `d742973e…` and the plan commit, which is this
     record's merge commit;
   - `shard_bytes_per_object` 1536, candidate `H` and H's binary fields;
   - `pin_changes` `[]`;
   - scope `preflight`, `run`, `collect`, `teardown`;
   - a window of at most 24 h that covers the run's 15 h, the 30 min
     drain and the 30 min collection.

   A draft with these fields, with a placeholder plan commit, passes the
   pinned tools' `check_approval` offline. The window is fixed in the
   approval, not here.
8. **Start conditions.**
   - The plan commit is this record's merge.
   - Before the claim, HOST_C's `r110-c4` ledger is read again and its
     head is still the anchor; the claim checks the inherited M2 again.
   - A formal preflight.
   - No stability wait (the accepted risk, §15 "2026-12-10, a new
     campaign r110-c4" item 7).

### 2026-12-12, after c4 CAP1: protocol revision not established, r110-c4 closed (R-110 unresolved)

No run, no claim and no preflight is made by this record, and no host is
contacted for it. Binary H, the tools pin (`5a082d45`), and `r110-c4`'s
ledger, configuration, approval and evidence are unchanged. CAP2 (slot 2)
and S1 (slot 3) are **not run, and their slots are not used**. The
campaign is closed.

1. **c4 CAP1, as recorded.** `r110-c4-cap1-20261211T000437Z` (slot 1)
   keeps its verdict `Incomplete`: c4 ledger seq 4 `b32c7d5d…`,
   `result.json` `18e4cac7…`. All 7 stages ended within their maxima,
   with no stop and no finding, and the boot IDs of all three hosts were
   unchanged. P1 and P2 were not evaluable, so rows 11, 13 and 14 were
   not evaluable. The churn's row passed. There is no gate record. Its
   evidence is retained.
2. **What CAP1 showed.**
   - **Facts, from its evidence:**
     - P1: reconciliation removed 16, 5 and 1 orphan shards at three
       reconcile passes inside P1's window (`reconcile_deleted` 0 → 22).
       The reclaimed count was 47,643 = 3 × 15,881.
     - P2's base: the controller's GC backlog was 1 (its oldest entry
       25 s old), and every node had 0 records pending.
     - P2's admission: the refusal carried in from stage 4 fell to 2
       about 1,395 s into stage 5, rose to 3 again for about 60 s, then
       fell to 2, 1 and 0.
     - Each was a real condition flagged by the rules fixed before the
       run. None was a defect of the analyser. The "base not quiet"
       message showed only the nodes' pending records (a wording defect).
   - **Inferences, not established:**
     - the backlog entry was probably a write aborted near stage 4's end
       (74 PUTs and 146 retries were refused in its last 34 s);
     - the orphans were probably shards of aborted writes of stages 3
       and 4;
     - the re-rise was probably the controller's capacity decision.
   - A re-analysis of CAP1 is kept privately, labelled "diagnostic /
     non-admissible".
3. **Evidence preserved (2026-12-11).**
   - HOST_B: CAP1's run directory still exists at the exact path its
     configuration names, with `run/` and `fdb/` (1.1 GB, 468 files). No
     process of the run is running. It was not touched. Its existence is
     not taken as proof that the evidence is complete.
   - HOST_C: the c4 ledger with its `.heads`, the configuration, the
     approval, the wrapper, the logs, the pinned tools, CAP1's evidence
     with its preflight record, the operator directory, the diagnostic
     directory, and the M2 pin's anchors were copied to a new read-only
     backup directory in the c4 operator area. That is 14,106 + 15 files,
     each manifest checked at the destination.
   - The ledger head was seq 4 `b32c7d5d…` before and after the copy, and
     the active ledger was not switched.
   - The backup is on the same host and the same virtualisation host as
     the originals: not an independent failure domain. The operator's
     machine holds only a small verified subset (ledger, configuration,
     approval, result, timeline, the CAP1 ledger file), because its disk
     is 89 % used.
4. **The revision attempted (the user's instruction of 2026-12-11).** A
   bounded protocol revision for CAP2 and S1 was written on a branch that
   is not merged:
   - **A:** P1's conservative cohort bound `reclaimed − U(t) ≥ 3n`, where
     `U` bounds reconciliation's removals, the load's own non-acknowledged
     or overwriting PUTs and other DELETEs, and the smoke stage;
   - **B:** a finite quiet wait before stage 5's first delete, its cap
     derived from H's chain (1,950 s);
   - **C:** P2's recovery re-rises, each classified against the
     controller's state and the admission record's age;
   - **D:** the fuller message.

   The branch carries tests and mutation entries. An independent review in
   a separate context checked it against H's source. The review's first
   round found three High findings: a reclaim pass across the base, a task
   error counted after a pass's running mark clears, and pending-lease
   generations the quiet wait cannot see. These were fixed or replaced. The
   second round left one High finding (P2's bound, item 5) and two
   Mediums. A third round, on this record, corrected its first statement
   of the mechanism.
5. **Why the revision is not established.**
   - **What P2 needs.** P2's count must hold only the cohort's records.
     So every write that may have stored shards and been retired (or left
     pending) must be bounded, as P1's `U` does from the ledger.
   - **What H 6fa65b39 shows.** The load records `refused` only for a 503
     whose body is `SlowDown` (`s3.py`, `load.py`). A 503
     `ServiceUnavailable` is recorded as `unknown` (none in CAP1). H's
     SlowDown sources fall into two groups:
     - **shard-free:** admission (`backend.rs` `put_object`: before
       `begin_put`), `reserve_chunk` (before a chunk's shards: H's own
       comment says the write "fails before its shards exist"), and
       placement's `capacity_exhausted` (a 1 KiB object is one chunk);
     - **possibly shard-bearing, each with a counter H exports:**
       - a node's capacity refusal after other shards were stored
         (`arca_gateway_node_capacity_refusals_total`);
       - the commit queue's refusal (its two counters);
       - `MetaError::TooManyRetries`, which `meta_err` (`backend.rs`)
         turns into SlowDown "metadata transaction conflicts; retry". It
         can be raised after placement (append, lease renewal or commit),
         and is followed by a best-effort `abort_put`.
         `arca_gateway_meta_txn_exhausted_total` (`kv.rs`
         `transact_inner`, process-wide) is an upper bound of it. It is
         exported by H but **not sampled by the tools**, and CAP1 has no
         values for it.
   - **A ledger-only bound kills P2.** A bound that cannot tell these
     apart must count every SlowDown-refused PUT (3 records each) that
     could be reclaimed in the window. In CAP1, stage 5's own probe PUTs
     were refused 145 times, up to about 1,500 s into stage 5, inside P2's
     window. Stage 4 ended with 74 refused PUTs and 146 refused retries in
     its last 34 s. P2's count reached exactly 3n, so such a bound is
     never met.
   - **What a counter-based P2 bound would need, and what is missing.**
     A bound from the counters above plus the ledger's `unknown` and
     no-outcome PUTs, overwrites and other DELETEs is plausible, but it
     was not built, tested or reviewed. Four things are missing:
     - the tools would have to sample `meta_txn_exhausted`. CAP1 gives no
       evidence of its value under S's load, and it also counts the
       gateway's other metadata transactions;
     - P2 needs a proof that the generations retired before its base
       (stage 4's 15,881 D1 deletes, and any aborted write) were all
       reclaimed before it. That proof must not rest on the backlog
       gauge, whose freshness H does not export (it keeps its last value
       when its read fails), nor on `gc_collected_total`, which
       undercounts deferred finishes and batches with an error;
     - P2 keeps the reconciliation rule, so orphans of writes aborted
       near stage 4's end, removed during P2's window, would leave P2 not
       evaluable. This is a viability risk for the last CAP slot;
     - the second round's two Mediums are still open on the unmerged
       branch: H renders `arca_controller_reclaimed_total` before
       `pass_running_since` (a race at the base sample), and the
       reconcile bound's sample is chosen by its end time.

     Three review rounds of the revision each found a new gap. The third,
     on this record, also found the counter above, so the routes are not
     exhausted.
   - **The user's pre-approved closure applies.** This condition of the
     instruction holds: a measurement procedure within the limits could
     not be completed and independently verified offline within the
     bounded revision. Running CAP2, the last CAP slot, on an unverified
     procedure is what the instruction excludes. So CAP2 is not run, and
     slot 2 is not used. This record does **not** claim that a valid P2
     bound is impossible from H's exports.
   - **The earlier rules' unstated gaps.** They had these unstated gaps
     for every phase:
     - shard-bearing refusals before the base (counted only over the
       window);
     - metadata conflicts after placement (exported by H, not sampled by
       the tools);
     - a reclaim pass across the base.

     No CAP or S verdict relied on them: neither r110-c3 nor r110-c4 had a
     Complete CAP or an S run. M1's and M2's measures were not re-checked
     for these gaps here; M2's are inherited as pinned.
6. **Slots.** Slot 1 (CAP1) is consumed, with outcome Incomplete. Slots 2
   (CAP2) and 3 (S1) are unused. They are not returned, not reallocated,
   and not used by another run. The c4 ledger ends at seq 4.
7. **What was and was not shown.**
   - Shown:
     - S's seven stages at S1's values ran to their end on HOST_B under H,
       with no stop, no integrity finding and no host outage;
     - the churn's reclaim kept pace (68 passes, the trend holding);
     - P1's and P2's reclaimed totals each equalled 3n. This is a fact
       about the totals only: P1's window also held 22 reconciliation
       removals, so it does not show the records were the cohort's.
   - Not shown:
     - a valid capacity measurement for P1 and P2, so gate rows 11, 13
       and 14;
     - the gate after M2 and a CAP;
     - any S run.
   - **R-110 remains unresolved.** No R-110 status changes.
8. **For a next design** (proposals only; no campaign is started).
   - **The tools.** Sample `arca_gateway_meta_txn_exhausted_total` with
     the capacity and commit-queue counters, then build and review the
     counter-based P2 bound of item 5, with its proof for the generations
     retired before the base.
   - **H's observability.** Export what H lacks today:
     - failed aborts;
     - pending generations, or the oldest pending lease;
     - GC deferrals;
     - the time of the backlog gauge's last successful read.

     With these, the bound's proof would not need the gauge.
   - **S's order.** Measure stage 5's drain without a write refusal just
     before it, for example with a recovery stage and its own clean base
     between stage 4's refusal and stage 5's deletes. That is a new plan
     with its own M and approval.
   - Each is a new campaign under a new plan and the maintainer's
     approval, not part of r110-c4.

### 2026-12-12, after r110-c4: cohort accounting developed; a fifth campaign proposed (no run)

No run, claim, preflight, rehearsal or host contact. r110-c3 and r110-c4
stay closed; c4's ledger (seq 4), CAP1's verdict `Incomplete` and its
evidence, and c4's unused slots 2 and 3 are unchanged. H (`6fa65b39`), its
binary and its build record are unchanged. R-110 stays open.

1. **The work, under the user's instruction of 2026-12-12** (a
   development unit, not a campaign):
   - the paths that put records in the reclaimed count, with what observes
     each, and the bound of a cohort's records
     ([r110-cohort-accounting.md](r110-cohort-accounting.md));
   - the one observation H lacked for it: the controller's GC snapshot,
     the retired queue and the pending index counted in one read with its
     times (#131; observation only);
   - the tools' bound for CAP's P1 and P2, checked against an independent
     model of generations and shard records, with mutation entries
     (#132), under `campaign.ACCT_REVISION`, which every configuration
     refuses until a campaign adopts it.
2. **The unmerged c4 revision branch** (A to D, after c4 CAP1) is kept as
   it is and not merged: A to C are replaced by the bound; B's quiet wait
   is not adopted; D's fuller "base not quiet" message is in #132. Its two
   open review findings (the base sample's render order, the reconcile
   sample chosen by its end time) are handled in `accounting.py` (the
   count read after every reclaim pass across the base, samples chosen by
   their read's start).
3. **r110-c3's M2** stays `Complete`; which of its values may serve a new
   campaign is assessed value by value in
   [r110-c5-plan.md](r110-c5-plan.md) §3: none is a gate input there.
4. **A fifth campaign** is proposed in r110-c5-plan.md for the
   maintainer's approval: a new candidate H′ (main with #131), a new M,
   CAP and S1, the limits unchanged. Nothing of it is started.

### 2026-12-12, the user's decisions on the fifth campaign (no run)

No run, claim, preflight or rehearsal. r110-c3 and r110-c4 stay closed.

1. **Decisions** (the user, 2026-12-12, on the roadmap that follows the
   cohort accounting):
   - go as far as c5's preparation, c5's measurement (M, CAP, S) and S's
     judgement, then L's design and a representative-workload
     performance plan; L itself is not run;
   - **five slots**: M1, M2 (only after an M1 not Complete), CAP1, CAP2
     (only after a CAP1 not Complete), S1 (after a Complete CAP with the
     gate met); CAP2 may lead to S1;
   - **P2's evaluability risk mitigated before any run**: done in #134
     (the GC snapshot's shardless count, observation only);
   - P2's refusal rules not applied under the cohort accounting revision
     (r110-cohort-accounting.md §6); S's criteria unchanged;
   - deletions approved and done: the earlier tests' `p41-*` on HOST_A
     and HOST_C; on HOST_B the run directories of r110-c3's M1 and CAP1
     and r110-c4's CAP1 (their evidence collected on HOST_C, c4's also
     backed up), the soak attempts 4–7 and the old `qs-*` and `pkg-out*`
     builds. r110-c3 CAP2's run directory is kept (its evidence on HOST_C
     has no result or manifest).
2. [r110-c5-plan.md](r110-c5-plan.md) is revised to these decisions
   (#135); the user's approval of the revised text is recorded below. Its tools change is `campaign.CAMPAIGN5` (`tests/test_c5.py`).
3. Still before any host contact: H′ built from main at or after #134 and
   pinned with its build record, the tools pinned, the ledger, each run's
   configuration and approval, and a formal preflight per run.

### 2026-12-12, r110-c5's plan approved (no run)

The user approved [r110-c5-plan.md](r110-c5-plan.md) as merged in #135
(main `ab5e63fe`, CI passed on all 8 jobs on main), and with it H′'s build
place: built on HOST_B under `~/r110-dev`, apart from H's binary and build
record. As approved: five runs at most (M1, M2 only after an M1 not
Complete, CAP1, CAP2 only after a CAP1 not Complete, S1 after a Complete
CAP with the gate met; CAP2 may lead to S1); H′ built from main at or
after #134; about 65 h of host time at most; HOST_B's data mount 30.5 GB
free against about 20.9 GB per CAP or S run; P2's refusal rules not
applied under the cohort accounting, S's criteria unchanged; the
accounting on CAP runs only, each CAP at the `R_b` derived from the
campaign's own M. No run, claim, preflight or rehearsal, and no host
contact for the campaign yet. Next: H′ built and pinned, the tools pinned,
the ledger, each run's configuration and approval, and a formal preflight
per run, then M1 → (M2) → CAP1 → (CAP2) → S1 one after another.

### 2026-12-13, r110-c5: candidate H′ built and pinned, tools pinned (no run)

No run, claim, preflight or rehearsal; no ledger yet. r110-c3 and r110-c4
stay closed; H, its binary and its record are untouched.

1. **The first build attempt was refused before any write** (2026-12-12):
   `build-candidate`'s precheck took HOST_B's kept `r110-c3-bin` (H) and
   r110-c3 CAP2's kept run directory for a live campaign. #137 (reviewed,
   CI passed) makes the precheck look for the configured campaign's run
   directories; any campaign's live process still refuses.
2. **Candidate H′** is main's commit
   **`c229ae75538981057081e78e769f52d531ce4445`** (the merge of #137; it
   holds #131, #134 and #135; main's push CI passed on all 8 jobs). Built
   on HOST_B on 2026-12-12 at 15:49:36Z by `driver.py build-candidate`
   from a clean main checkout on the maintainer's machine, with no test
   process on the host; the target directory removed after it (the copied
   source and build log, 186 MiB, stay in `build-c229ae755389/` beside the
   binary, as evidence).
   - **Binary sha256: `99aa090484826851f89c24c2475802ae37026929b096e17ad427a915444927a5`**
     (166,779,112 bytes; `--version` prints `arca-lake 0.2.1`: **not** the
     published 0.2.1).
   - **Build record sha256: `0ad171ef41fca47d3349d0618ef80609a43a60cf36e311c67e3c59ac509f3858`**.
   - Paths on HOST_B: `~/r110-dev/r110-c5-bin/arca-lake-<commit>` and
     `<binary>.build-record.json`, apart from H's `r110-c3-bin`.
   - Record: `kind` `unpublished-candidate`; `source_sha` and
     `main_at_build` H′; `rustc` 1.99.1 (pinned toolchain); `cargo` 1.99.1;
     `Cargo.lock` sha256 `ae24182f…3f62`; target `x86_64-unknown-linux-gnu`;
     `glibc_max` 2.39; `published` false; `cargo_configs` none; `build_env`
     HOME, PATH, CARGO_INCREMENTAL, CARGO_TARGET_DIR.
   - Both sha256 values were read again on HOST_B after the build; H's
     binary (`89b45663…f995`) and record (`63d37df4…c46d`) read unchanged.
3. **Tools** pinned at the same commit: `tools_sha256`
   `574994033fb8ace7e126590b6c2d9e5c0f4bf9166d453a7118e59b23f4a3cb0e`.
4. Next: r110-c5's operator area on HOST_C (tools from a `git archive` of
   the pin, checked against `tools_sha256`), its ledger, M1's
   configuration and approval, and M1's formal preflight.

### 2026-12-13, r110-c5: M1 and CAP1 Complete; S's stage 4 cannot judge C1 at 1 KiB; r110-c5 closed (R-110 unresolved)

No S run. r110-c5's CAP2 and S1 (and M2) are **not run, and their slots
are not used**; the campaign is closed by the user's decision of
2026-12-13 ("not to go at a snail's pace; close it for now"). H′, the
tools pin (`c229ae75`, `57499403…`), the ledger, configurations,
approvals and evidence are unchanged.

1. **M1** `r110-c5-m1-20261212T160653Z` (slot 1), **Complete** (ledger
   seq 4, `result.json` `b5684981…bb40`), run from 16:07 to about 17:58
   UTC on 2026-12-12 (the run log's times): M1 to M9 measured, no stop,
   no finding; each of the three points on the leader's GC snapshot read
   after its wait began, nothing retired or pending; evidence manifest
   complete (111 files). `R_b` 105,876 (`derive-s` and its `s_values`:
   L0 63,525, D1 15,881, stage 4 at most 63,525, L1 31,762), the value
   r110-c3's M2 gave.
2. **CAP1** `r110-c5-cap1-20261212T175932Z` (slot 2, cohort accounting),
   **Complete** (ledger seq 7, `result.json` `620c367f…a069b`), 8.0 h, no
   stop, no finding; its `R_b` checked against M1's evidence at the
   claim. CAP rows (`result.json` `gate`): 11 PASS (28,658 s), **13 PASS**
   (D1's records reclaimed by 964 s after D1, limit 1,200 s), **14 PASS**
   (D1's chain over by 1,362 s, limit 3,000 s), churn PASS. The cohort
   accounting made P1 and P2 evaluable, where r110-c4's CAP1 could not
   (§15 "after c4 CAP1").
3. **The finding: S's stage 4 cannot judge C1a or C1b at 1 KiB.** Stage 4
   runs D1, then the fill to the refusal, and only then waits for D1's
   chain (`driver.s4`: that wait's limit is C1b's deadline, already past
   by then, so it checks once). In CAP1's timeline, timed from D1's last
   delete: D1's chain over by 1,362 s (row 14); C1b's deadline 3,000 s;
   the refusal from 5,455 s, ended at 5,480 s (`refusal_ended_by` "D1's
   chain over"); the quiet point recorded at 5,482 s;
   `reclaimed_before_refusal` 47,643 (3 × D1's 15,881). S1 on this order
   would get **C1b Failed** (the quiet point after the deadline, although
   the reclaim met it; Inconclusive if its counters were not sampled) and
   **C1a at best Inconclusive** (a 25 s refusal, under
   `c1a_min_refusal_s` 600 s; Failed if reclaim refusals or errors rose
   in it). **S could not be Passed**, and a C1b failure would be a tools
   artifact, not the product's. The plan's own table (§5, stage 4: fill
   "at most 107 min", C1b deadline "50 min after D1") shows the overlap;
   c3's CAP1 showed the same timing (its refusal 6,231 s from stage 4's
   start, D1's start: also past the deadline). The gate does not detect
   it (rows 13 and 14 time the reclaim, not where the judge reads it).
   Found by the independent review of the L design (#139), confirmed in
   the code and in CAP1's timeline.
4. **What a next campaign needs first** (not decided here): a plan
   change of stage 4's order so that C1a and C1b see D1's reclaim under
   the refusal (for example the fill to the refusal first, then D1 under
   the refusal), its tools change reviewed, and a CAP of the new order
   before any S. The cohort accounting and the GC snapshot (#131, #134)
   carry over.
5. **Hosts** (read after CAP1, 2026-12-13): boot IDs unchanged (HOST_A
   `75c30dbc`, HOST_B `297ed286`, HOST_C `983ff1f2`); no test process on
   HOST_B and no driver session on HOST_C. M1's (509 MiB) and CAP1's
   (1.1 GiB) run directories stay on HOST_B's data mount (28.9 GB free;
   their evidence collected on HOST_C); removing them needs the
   maintainer's approval.

### 2026-12-20, a sixth campaign r110-c6: M, CAP up to twice and S1, stage 4 refusal-first, D1 = 3/40 R_b

No run, claim, preflight or rehearsal, and no host contact for the
campaign yet. r110-c3, r110-c4 and r110-c5 stay closed.

1. **Before it:** the refusal-first design and its offline tools
   ([r110-refusal-first-p1.md](r110-refusal-first-p1.md); P1R, row 13a,
   `driver.Run.s4_refusal_first`, S's C1a and C1b on the cohort
   accounting) were reviewed independently twice and merged in #235
   (main `8c3d92e6`, CI passed); decision D14a (D1 = 3/40 R_b, for the new
   campaign only) is recorded there.
2. **The user's decisions of 2026-12-20:** D15a, the candidate is v0.4.0:
   the published release archive itself
   (`arca-lake-0.4.0-x86_64-unknown-linux-gnu.tar.gz`, sha256
   `8677a633…bd312`; source `ec27c6e5`; binary sha256 `81f9a528…a948`),
   through the tools' `published-archive` kind; #235 merged; and
   **[r110-c6-plan.md](r110-c6-plan.md) approved** (the text of #236). As
   approved: five runs at most (M1, M2 only after an M1 not Complete,
   CAP1, CAP2 only after a CAP1 not Complete or Complete with only row
   13a missed, S1 after a Complete CAP with the gate met, row 13a
   included); stage 4 refusal-first in CAP and S; the cohort accounting
   in CAP and S; every test process on HOST_B, the operator and evidence
   on HOST_C; about 65 h of host time at most.
3. The 0.4.0 review's two minor items (the multipart sweep stopping on
   one undecodable upload record; no recovery for a damaged cache usage
   counter) stay as they are: both are deliberate fail-closed behaviour
   with tests; the user chose not to change them now.
4. **Next, before any host contact for a run:** #236 merged with CI
   passing; the tools pinned at that commit; the archive placed on HOST_B
   under `~/r110-dev/r110-c6-bin` and checked against its sha256; the
   campaign's ledger on HOST_C; M1's configuration and approval written
   and checked offline. The maintainer confirms again before M1's
   preflight.

### 2026-12-20, before r110-c6 M1: the archive, the tools pin, the ledger, M1's configuration and approval (no run)

No run, claim, preflight or rehearsal; the ledger holds its `init` line
only. r110-c3, r110-c4 and r110-c5 stay closed.

1. **#236 merged** (main `194e8a15`, CI passed on all 6 jobs that run;
   the two upgrade jobs skipped as usual).
2. **The candidate (D15a)** on HOST_B under `~/r110-dev/r110-c6-bin`, apart
   from H's and H′'s: the release archive
   `arca-lake-0.4.0-x86_64-unknown-linux-gnu.tar.gz` (downloaded from the
   v0.4.0 release, checked against its `.sha256`; sha256
   `8677a633102f3b453baf6c781217460626df2740fb10001adf0268ad1bdbd312`, read
   again on HOST_B) and the binary extracted from it as
   `arca-lake-0.4.0-ec27c6e578304913933375c957ae3b49b20dd2f2` (sha256
   `81f9a528e95672063998918b5ee2982d19129e076b677f172de06c6ac395a948`, as
   `BUILD-INFO.txt` names; `--version` prints `arca-lake 0.4.0`; every
   library resolved), both read-only. The preflight extracts the archive
   again and checks both (`remote._archive`).
3. **Tools** pinned at `194e8a15`: `tools_sha256`
   `677f891adcabbde5358b0a0895d1cf3f3ac8faddbe957bc4204391d5d25d35e1`, from
   a `git archive` of the commit in HOST_C's
   `~/r110-dev/r110-c6-operator/tools-194e8a15`, read there again by the
   operator's wrapper `run-driver-194e8a15.sh`.
4. **The ledger** `~/r110-dev/r110-c6-operator/ledger/attempts.jsonl` on
   HOST_C (`init`, campaign r110-c6; anchor seq 1, sha256
   `5433c0c5…fadd3`).
5. **M1's configuration** `r110-c6-m1-20261219T173428Z` (sha256
   `05ae260c07015b0865508992145b1aee49f5d352459e8fdcd04fd47fca888111`):
   r110-c5 M1's settings, limits and caps, the archive's binary,
   `retained_record` empty on every host (no `p41-*` left on any host,
   read 2026-12-20; boot IDs unchanged since r110-c5). The driver's
   `check` passed (no contact).
6. **M1's approval** (slot 1; window 2026-12-19T17:34:58Z to
   2026-12-20T16:34:58Z; `candidate` "final" with the archive's sha256;
   plan commit `194e8a15`) passed the driver's approval checks for the
   preflight and the run, offline on HOST_C (no claim). It names the
   user's plan approval; the user confirms again before the preflight.
7. **Next:** with the user's confirmation, M1's formal preflight, then
   M1 (about 2 h; every test process on HOST_B).

### 2026-12-20, r110-c6: M1 Complete (R_b 105,876); CAP1's configuration and approval (no CAP run yet)

r110-c3, r110-c4 and r110-c5 stay closed.

1. **M1's preflight** (2026-12-19T17:36:27Z; the user confirmed it and M1
   on 2026-12-20): every check passed, the archive and the binary
   included; slot 1 claimed.
2. **M1** `r110-c6-m1-20261219T173428Z`, run in tmux on HOST_C from
   17:36:39Z to 19:27:48Z (1 h 51 min): **Complete**, no finding, nothing
   missing (`result.json` sha256 `b4fdef2f…41cf`, the ledger's verdict
   line seq 4). Evidence (185 MB) in
   `~/r110-dev/r110-c6-operator/evidence/` on HOST_C; no test process left
   on HOST_B; its run directory stays on HOST_B's data mount (97 GB
   free).
3. **R_b 105,876** (`driver.py derive-s` on M1's evidence; node0, C_r
   8,192.41 bytes, linearity within its tolerance): the same as r110-c5's
   M1, so this campaign's values are those of r110-c6-plan.md §3: L0
   63,525, **D1 7,940**, stage 4's maximum 63,525, L1 31,762, live set
   127,050.
4. **CAP1's configuration** `r110-c6-cap1-20261219T192827Z` (sha256
   `e18d17c0…644d`): r110-c5 CAP1's stages, caps and limits at these
   values, `stage4_order` refusal-first, `cohort_accounting`, the
   archive's binary; the driver's `check` passed. **Its approval** (slot
   2; window 2026-12-19T19:28:45Z to 2026-12-20T18:28:45Z, against the
   run's 57,600 s) passed the approval checks, the scale check (R_b from
   M1's evidence) and the slot rule, offline on HOST_C (no claim).
5. **Next:** with the user's confirmation, CAP1's preflight and CAP1
   (about 8.5 h); then the gate after M1 and CAP1, row 13a included.

### 2026-12-20, r110-c6 CAP1: Incomplete (P2 not evaluable by 31 records); row 13a passed; S1 not allowed

r110-c3, r110-c4 and r110-c5 stay closed.

1. **CAP1's preflight** (the user confirmed CAP1 on 2026-12-20): every
   check passed; slot 2 claimed. **CAP1**
   `r110-c6-cap1-20261219T192827Z` ran in tmux on HOST_C from
   2026-12-20T01:34:06Z to 09:05:46Z (7 h 32 min), every stage to its end,
   no stop and no finding: **Incomplete**, P2 not evaluable (`result.json`
   sha256 `e8c24832…`, the ledger's verdict line). No test process left on
   HOST_B; its run directory stays there; evidence on HOST_C.
2. **Stage 4 in the refusal-first order worked as designed.** P1R
   evaluable (D1's 23,820 records shown reclaimed). **Row 13a PASS**: D1's
   progress inside the refusal's bracket of 1,470 s had a lower bound of
   2,901 records against C1a's 2,382 (margin 1.22; the bracket's passes
   2,901, 3,636, 3,618). Row 13 PASS (558 s, limit 1,200 s), row 14 PASS
   (1,355 s, limit 3,000 s), the churn PASS (67 passes).
3. **P2 (row 11) not evaluable by 31 records.** Stage 5's cohort is
   186,015 records (3 × 62,005 deletes). The cohort bound rose to 185,984
   about 4,400 s after the base and stayed there to the evidence's end
   (3.6 h); every later reading's bound was that value. The last reading's
   parts: `reconcile_removed` 31, failures 0, the base's snapshot with no
   retired or pending generation. The 31 are reconciliation's removals
   logged during stage 5 (15 at about 1,700 s into it, 16 more about
   630 s later): orphans that stage 4's refused writes most likely left
   (`min_orphan_age` 900 s). At the run's end every node's
   `reclaim_pending_records` was 0 and the controller had counted
   292,776 reclaimed records. The shortfall equals the bound's `RC` term
   exactly: whether that is double counting in the bound (the bound
   allows it, r110-cohort-accounting.md §4: it only lowers the bound) or
   31 of the cohort's records truly not counted is not yet established.
4. **Consequences under r110-c6-plan.md §4:** CAP1 is not Complete, so
   the gate is not computed and S1 is not allowed. CAP2 is allowed once,
   only after the cause is found offline, any tools change reviewed, and
   both recorded here first; its approval names CAP1.
5. **First offline reading** (2026-12-20, CAP1's evidence only): at the
   run's end the GC snapshot shows 0 retired and 0 pending generations,
   the GC backlog is 0 and every node's pending records are 0: every
   retired generation, the cohort's included, was collected and every
   retired record reclaimed. In the bound's last reading the records
   reclaimed since the base less 3 × the later load events (27,547) are
   268,656 − 82,641 = 186,015, the cohort's size exactly; the `RC` term
   alone takes the 31 off. So the shortfall is in the bound, not in the
   product's reclaim; which of its terms double-counts (the orphans'
   records in `reclaimed_total` and `RC` both, or `E` above its true
   value) is the analysis still to do.
6. **Second offline reading** (2026-12-20): the counters close exactly.
   The main ledger's deletes of existing keys (stage 4: 7,940; stage 5:
   62,005; its tail: 547; stage 6: 27,000; no overwrite) give 3 × 97,492
   = 292,476 records, the smoke loads' 300 more: 292,776, which is
   `arca_controller_reclaimed_total` at the end exactly (no reclaim error,
   refusal or task error over the run). `arca_controller_shards_deleted_total`
   is 292,807 = that + 31: reconciliation's 31 deletes are counted as
   deleted shards but never reached `reclaimed_total`. No PUT had an
   unknown outcome (stage 4: 1,117 + 148 refused); `E` is exact. So the
   bound's `RC` term subtracted 31 records that were never in `R`: the
   whole shortfall. A retired record is counted when reclaimed
   (`gc::reclaim_node`), and the node retires a deleted record when
   deletes are deferred (`DeleteShard`, retention 600 s); these 31 were
   therefore most likely shards with no live record on their node (the
   delete's "no live record" path removes nothing to reclaim). Not yet
   shown from the node's code and evidence.
7. **Fix options (not decided):**
   - (a) **`RC` from evidence, not the log alone:** subtract only the
     reconciliation removals that can reach `R`, bounded by
     `shards_deleted_total` − GC's own deletes, or by the nodes' retired
     records; needs the cohort accounting text revised, reviewed, and the
     product behaviour shown (which deletes retire a record);
   - (b) **a closure witness for P2:** at a reading where
     `R − R(c2)` equals 3 × (the cohort's deletes + `E`) and the queue,
     the pending index and every node's pending records are empty, the
     cohort is wholly counted; a new rule, reviewed;
   - either is a tools change under r110-c6-plan.md §4 before CAP2,
     reviewed and recorded here first. CAP1 itself stays Incomplete.
8. **Material for the choice** (2026-12-20, offline, CAP1's evidence and
   the earlier runs'):
   - **Recurrence:** r110-c5's M1 and CAP1 and r110-c6's M1 had no
     reconciliation delete (`shards_deleted_total` = `reclaimed_total`);
     r110-c6's CAP1 had 31, logged 15 and 16 at 04:36:45Z and 04:47:20Z
     (88 reconcile passes, no other delete). Its stage 4 refused 1,117 PUTs
     (+148 retries) in the hold, where r110-c5's refusal lasted 25 s. The
     orphans most likely come with the refusal-first hold, so CAP2 and S1
     are expected to see them again; the bound had no other slack (exact
     to the record), so without a change P2 is expected to fail again.
   - **What-if (not a verdict):** CAP1's analysis recomputed with the `RC`
     term at 0 (its other checks kept): P1, P2 and P3 evaluable (P2 at
     4,440 s after its base, 186,015 shown, drain 57.9 records/s) and every
     CAP row passing (11, 13, 13a, 14, churn).
   - **Why the 31 never reached `reclaimed_total`:** not established.
     Reconciliation deletes through the same conditional `DeleteShard` as
     GC, and a node with retention 600 s retires a live record and the
     controller counts it when reclaimed; no reconcile pass deleted them
     again, and every node's pending records were 0 at the end. The
     delete's "no live record" path (nothing retired) fits the counters
     but is not shown.
9. **Next:** the maintainer's choice between the options (which generations
   the orphans belong to, whether any term of the bound already counts
   them, whether reconciliation's removals reach `reclaimed_total`), then
   the maintainer's decision on CAP2.

### 2026-12-20, r110-c6: P2's fix chosen, `RC` bounded by the run's closure (no run)

1. **The maintainer's choice** (2026-12-20): option (b′) of item 8 above,
   `RC` bounded by the run's end, not by product behaviour: no product
   change, the candidate stays the v0.4.0 archive (D15a), M1 stands.
2. **The change** (PR #238; `docs/verification/r110-cohort-accounting.md`
   §4.1):
   - every run: `RC = max(0, rc_end − l0)` (a removal logged before a late
     base's log sample is never credited back; only ever subtracts more;
     no earlier run's analysis changes);
   - the run's closure (`campaign.CLOSURE_REVISION`, field
     `cohort_closure`, record "2026-12-20, cohort accounting: RC bounded
     by the run's closure", r110-c6's CAP2 and S1 only, in their configuration
     and approval alike, refused elsewhere): a quiet end `T` after the
     last ledger-proven retirement (empty queue, no pending generation,
     every node's pending records 0, no restart, reclaim error or
     refusal, quarantine, damaged history, non-deferring node, repair or
     migration, leadership or fence change); for `t ≤ T`,
     `RC(t) ≤ R(T) − 3G`, `G` the ledgers' proven deletes. No closure:
     `RC` as before.
3. **Checks:** an independent review (no blocking issue; its should-fix
   items addressed: deferring nodes read from the nodes' metrics, the
   quarantine log, a test for each condition); 24 mutation entries, all
   killed; the local suite passing but for the two macOS-only
   `FinalStops` failures. On real evidence (diagnostic, not a verdict):
   r110-c6 CAP1's closure caps `RC` at 0 (`G` 97,592, `R(T)` 292,776),
   P2 evaluable at 4,440 s, every CAP row passing; CAP1 stays Incomplete.
   r110-c5 CAP1's analysis is the same with and without the revision.
4. **Next:** PR #238 merged and the tools pinned again; CAP2's
   configuration and approval (naming CAP1 and this record), checked
   offline; the maintainer's go before CAP2's preflight (slot 3).

### 2026-12-20, before r110-c6 CAP2: the tools pin, CAP2's configuration, approval and rerun record (no run)

1. **Tools pin:** main `e93b9386` (#238), exported to HOST_C
   `~/r110-dev/r110-c6-operator/tools-e93b9386/` with its wrapper
   `run-driver-e93b9386.sh`; `tools_sha256`
   `907930575c66626f7070a5a0f33327d7d9be0ae8cef9a33b885632e736057c43`
   (the same computed on HOST_C and locally; unchanged by #237, docs
   only). Changed from `677f891a…5e1` (M1, CAP1): the approval's
   `pin_changes` names this section's predecessor
   ("2026-12-20, r110-c6: P2's fix chosen, `RC` bounded by the run's
   closure").
2. **CAP2's configuration** `r110-c6-cap2-20261220T144931Z` (slot 3):
   CAP1's with the run ID, its local and run directories, and
   `cohort_closure` (`campaign.CLOSURE_REVISION`); every value, limit,
   port and the v0.4.0 archive as CAP1's. `config_sha256`
   `07d3554cba4dad77e7b4e7d50c1133d510511007e007fd79f26c0ef8dca0f037`.
3. **Approval** (sha256 `a6d7e2f1…9055`): slot 3, ledger anchor seq 7
   (CAP1's verdict, `342511d1…7eec`), the new tools pin, `plan_commit`
   `301d3be6`, `cohort_accounting` and `cohort_closure`, window
   2026-12-20T14:49Z + 23 h. Not a per-run approval of the maintainer:
   the maintainer confirms before CAP2's preflight.
4. **Rerun record** (the approval's `rerun` and CAP1's evidence
   directory's `rerun-record.json`, sha256 `603bdfce…0c94`, the same):
   - `previous_run_id`: `r110-c6-cap1-20261219T192827Z`;
   - `cause`: CAP1 Incomplete: P2 not evaluable, its bound 31 records
     short (185,984 of 186,015): the `RC` term subtracted 31
     reconciliation removals that never reached
     `arca_controller_reclaimed_total`;
   - `change`: tools only (#238): `RC` never credited back; for
     `t ≤` the run's closure, `RC ≤ R(T) − 3G`; no product change, the
     same v0.4.0 archive;
   - `hypothesis`: with `RC` bounded by the closure, P2 is evaluable
     whether or not the refusal-first hold leaves reconciliation
     orphans (CAP1's evidence re-read under the revision, diagnostic:
     P2 at 4,440 s, every CAP row passing).
5. **Offline checks** on HOST_C with the pinned tools: `validate`, the
   driver's `check`, `check_approval` (preflight and run), and the
   ledger checks `claim` makes (slot 3, anchor, pins, `check_c6_cap2`,
   the rerun record) read without writing; the ledger still 7 lines.

### 2026-12-20, r110-c6 CAP2: Incomplete (the gateway's log capped at collection); every phase evaluable, every CAP row passing

1. **Run** `r110-c6-cap2-20261220T144931Z` (slot 3; preflight 14:51Z, 25
   checks passing, boot IDs unchanged; run 14:51Z to 22:22Z, 27,009 s):
   every stage to its end, no stop, no finding. Ledger seq 10: verdict
   Incomplete, `result_sha256` `4c59e8fe…9c6`.
2. **Why Incomplete:** the only entry of `missing`: `host_evidence:
   incomplete: run/logs/gateway0.log: capped at 67108864 bytes (its last
   bytes saved)`. The gateway's log was 91,148,869 bytes; the run was
   launched without the collection limits this plan sets for S's scale
   (`--log-cap 256M --log-total-cap 512M`, §15 "the gate after M", from
   M9: about 109 MB expected), so the default 64 MiB applied. An operator
   error, not the product's or the tools'. **CAP1 had the same entry**
   (gateway log 91,260,020 bytes, also launched without the limits);
   the CAP1 records above named only P2: corrected here. r110-c5's CAP1
   was collected with `--log-cap 256M` (98 MB, not capped).
3. **The run's substance** (CAP2's result as recorded): P1 (P1R), P2
   and P3 evaluable; P2's bound reached 185,949 under the closure (cap
   0: `G` 97,570, `R(T)` 292,710); rows 11 (27,009 s of 54,000 s), 13
   (503 s ≤ 1,200 s), 13a (lower bound 4,809 vs 2,382, margin 2.02,
   bracket 1,380 s), 14 (1,295 s ≤ 3,000 s) and the churn all PASS.
4. **Collection again** (2026-12-20 22:24Z, `collect` under CAP2's
   approval, scope `collect`, with `--log-cap 256M --log-total-cap 512M`):
   complete (attempt 2, 119 files, no error); `gateway0.log` saved
   whole, its sha256 `95965eea…630` the one attempt 1 recorded for the
   host's file. `result.json` and the ledger unchanged (10 lines); the
   analysis recomputed from the complete evidence is the same (every
   phase evaluable, every CAP row passing). The run directory stays on
   HOST_B.
5. **Consequence under r110-c6-plan.md §4:** CAP2 is the last CAP and is
   not Complete; S1 needs a Complete CAP. Without a decision of the
   maintainer, r110-c6 ends here (R-110 unresolved).

### 2026-12-21, r110-c6: the maintainer's decision, a CAP re-judged once its capped logs are collected whole (no run)

1. **The maintainer's choice** (2026-12-21), among closing r110-c6, a
   CAP3, and a re-judgment: the re-judgment
   (`campaign.REJUDGE_RECORD`, r110-c6-plan.md §4.1, PR #240). No judging
   rule changes; no slot is returned or added; any missing part other
   than capped logs is never re-judged (CAP1 stays Incomplete).
2. **The change** (PR #240): `driver.py rejudge` for r110-c6's CAP runs,
   once, only when the run's one verdict is Incomplete for capped logs
   alone (the timeline's whole list), the collection is since complete
   with each log saved whole (its recorded host sha256, its earlier
   capped copy its tail), and the same judge on the saved evidence gives
   the recorded result Complete; the result written beside the original,
   a new verdict line naming it; S1's claim and the gate read it. The
   driver now refuses CAP2's and S1's `run`, `collect` and `teardown`
   without `--log-cap` ≥ 256M and `--log-total-cap` ≥ 512M.
3. **Checks:** an independent review (no blocking issue; its should-fix
   items addressed); 25 mutation entries, all killed; the local suite
   passing but for the two macOS-only `FinalStops` failures; on CAP2's
   evidence, read only, the re-judgment gives Complete and CAP1's is
   refused.
4. **Next:** PR #240 merged, the tools pinned again (recorded here), the
   re-judgment of CAP2 run on HOST_C (one ledger line), the gate after M1
   and CAP2 computed, S1's configuration and approval prepared and
   checked offline, then the maintainer's go before S1's preflight.

### 2026-12-21, r110-c6: CAP2 re-judged Complete; the gate's row 8 fixed (no run)

1. **Tools pin** `4ab90954` (#240), HOST_C `tools-4ab90954/`, wrapper
   `run-driver-4ab90954.sh`, `tools_sha256`
   `c5adc5f81206478a73239dc50ea4f55bc0c50adcbb5202ec2eedad3cbd757cff`
   (the same computed locally).
2. **CAP2 re-judged** (2026-12-21 00:33Z, `driver.py rejudge`): ledger
   seq 11, verdict Complete, `rejudged-result.json` sha256
   `77ab416d…8104`, from `result.json` `4c59e8fe…9c6` (kept unchanged);
   the gateway's log 91,148,869 bytes, sha256 `95965eea…630`, capped at
   67,108,864 before.
3. **The gate after M1 and CAP2** (tools `4ab90954`, S1's configuration
   `r110-c6-s1-20261221T003456Z`, a capacity identity mapping with no run:
   r110-c6's preflights record their own identity): **NOT MET**, row 8
   alone not evaluable (`s1_headroom`: "S1 writes elsewhere than CAP2
   read"); rows 1–7 and 9–15, B1–B3 and the CAP row PASS. Cause: a latent
   tools bug, the gate requiring S1's `local_dir` to be CAP2's while the
   driver creates each run's own exclusively; no earlier campaign reached
   S1's gate.
4. **The maintainer's choice** (2026-12-21): S1's `local_dir` taken as a
   sibling of CAP2's under the same parent, on the file system CAP2's
   preflight read (PR #241); the capacity formula and floors unchanged.
   Independent review: no blocking issue, its should-fix items addressed;
   the new mutation entries all killed. On the real evidence (diagnostic,
   a scratch copy): the gate MET, row 8's S1 headroom 168.6 GB left on
   HOST_C against a 42.1 GB floor, HOST_B's data mount passing.
5. **Next:** PR #241 merged, the tools pinned again, the gate's record
   computed with them, S1's approval prepared and checked offline, then
   the maintainer's go before S1's preflight.

### 2026-12-21, before r110-c6 S1: the tools pin, the gate's record MET, S1's configuration and approval (no run)

1. **Tools pin:** main `a460b060` (#241), HOST_C `tools-a460b060/` with
   its wrapper `run-driver-a460b060.sh`; `tools_sha256`
   `7db8ed3cfe3a6c962a9ae7043e49bee9f9bd22e90bd641a131a505c5edb4aa50`
   (the same locally; unchanged by #239, docs only).
2. **The gate after M1 and CAP2** (record
   `gate/gate-m1-cap2-a460b060.json`, sha256 `3dcf4454…ebaf`): **MET**,
   rows 1–15, B1–B3 and CAP all PASS; M1's result `b4fdef2f…41cf`,
   CAP2's re-judged result `77ab416d…8104`; capacity identity mapping
   with no run (sha256 `2333f991…b2bc`).
3. **S1's configuration** `r110-c6-s1-20261221T003456Z` (slot 4):
   CAP2's with the run ID, its local and run directories; S's values from
   M1's R_b 105,876 at r110-c6's fractions; refusal-first,
   `cohort_accounting`, `cohort_closure`; the v0.4.0 archive.
   `config_sha256` `b06229e4…78e9`. To be launched with
   `--log-cap 256M --log-total-cap 512M` (the driver refuses otherwise).
4. **Approval** (sha256 `917924dd…94b5`): slot 4, ledger anchor seq 11
   (CAP2's re-judged verdict, `d1fe0c14…c581`), the tools pin,
   `plan_commit` `b493cff7`, `pin_changes` from `677f891a…` (M1, CAP1)
   and `90793057…` (CAP2), `cap_result_sha256`, the gate's record and its
   sha256, window 2026-12-21T01:20Z + 23 h. Not a per-run approval of the
   maintainer: the maintainer confirms before S1's preflight.
5. **Offline checks** with the pinned tools: `validate`, the driver's
   `check`, `check_approval` (preflight; run with its 57,600 s), and the
   claim's ledger checks read without writing (slot 4, anchor, pins,
   `check_gate` recomputed from the ledger's evidence: the same rows and
   verdict); the ledger still 11 lines. HOST_B: 95 GB free on the data
   mount, about 7 GB of memory available, no arca-lake process.

### 2026-12-21, r110-c6 S1: Failed (C3b: the gateway throttled for one sample in stage 6)

1. **Run** `r110-c6-s1-20261221T003456Z` (slot 4; preflight 01:3xZ, 25
   checks passing, boot IDs unchanged; run 01:32Z to 08:59Z; collected
   with `--log-cap 256M --log-total-cap 512M`: complete, 119 files): every
   stage to its end, no stop. Ledger seq 14: verdict **Failed**,
   `result_sha256` `438cc499…797e`.
2. **Criteria:** C1a Passed (D1's records reclaimed at least 3,231 of
   2,382 needed in the refusal's 1,425 s bracket, natural recovery); C1b
   Passed (23,820 of 23,820); C2 Passed; C3a Passed (60 probes); C4
   Passed; C5 Passed (130,260 keys, no scrub finding). **C3b Failed**:
   "gateway0 above warning in stage 6". All 27,000 stage-6 PUTs were
   acknowledged, none refused; the gateway's admission state, sampled 360
   times in stage 6, was 0 (355), 1 (4) and **2, throttled (1)**, at
   3,637 s into stage 6 (06:38:46Z).
3. **What the evidence shows of that sample:**
   - every node had 873–949 MiB of 1,024 MiB available; the controller's
     backpressure was 0; the gateway's throttled and rejected counters
     did not move;
   - the controller's passes stalled: its health pass took 27.9 s and GC
     18.5 s (otherwise 0.03–0.4 s and 0.15 s), GC's 30 s cadence broke
     (06:37:47Z to 06:38:36Z), the next reclaim pass took 41 s; its CPU
     time barely moved during the stall;
   - the gateway's request latencies rose from about 6 ms to up to 8.4 s
     from 06:38:00Z to 06:38:50Z, its throughput falling from about 100 to
     4 requests per 10 s: the whole data path waited;
   - v0.4.0's gateway (`cluster/admission.rs`) treats an admission record
     unchanged beyond its TTL (`RECORD_TTL_MS` 30 s) as at least
     throttled: the stale record, not capacity, made state 2;
   - the stall's cause is not established: FoundationDB's traces of that
     time were rotated out before collection (the kept files begin about
     08:07Z), the kernel logs of the three hosts show nothing, the nodes'
     logs show ordinary compaction. The three VMs share one
     virtualisation host.
   - CAP1's and CAP2's stage 6 never went above 1.
4. **Verdict as recorded:** under the plan's C3b rule the run is Failed;
   no rule is changed by this record. Slots used: 4 of 5 (M1, CAP1, CAP2,
   S1); r110-c6-plan.md §4 has no second S. The run directory stays on
   HOST_B. The maintainer decides what follows.

### 2026-12-21, r110-c6 closed (R-110 Failed on C3b; the stall under investigation, no run)

1. **The maintainer's decision** (2026-12-21): r110-c6 is closed with
   S1's verdict as recorded (Failed, C3b); slot 5 is not used. R-110 is
   not met.
2. **Next:** an offline investigation of S1's 40 s stall (its
   recurrence across M1, CAP1, CAP2 and S1's evidence; where the data
   path waited; whether a 30 s admission record TTL turning one metadata
   stall into `throttled` is the intended fail-closed behaviour), before
   any new campaign is planned. The run directories on HOST_B stay until
   the maintainer decides on their removal.

### 2026-12-21, S1's stall: the shared storage under all three VMs (no run)

The offline investigation of the stall behind S1's C3b failure (from the
evidence collected on HOST_C and each host's sysstat history; nothing
was written on the hosts).

1. **All three VMs' disks slowed at once.** The 10-minute sysstat averages
   of each host's root disk (`sda`) await, normally 0.3–0.5 ms, were
   7.7 / 11.3 / 9.7 ms (HOST_A / B / C) for 06:30–06:40Z and
   8.6 / 6.0 / 7.1 ms for 06:40–06:50Z on 2026-12-21; HOST_A and HOST_C
   carried almost no load. In the three days 12-19 to 12-21 no other
   window had all three above 2.7 ms. HOST_B's data disk (`sdb`) await
   went from 0.56 to 2.59 ms and its iowait from 2 % to 10–12 %.
2. **What waited on the disk stalled; nothing was CPU-bound.** Every
   process's CPU use fell during the stall (FDB 0.7 → 0.2 s per 15 s,
   gateway 0.4 → 0). The four storage nodes' metrics answered in
   3.4–4.7 s (normally a few ms), compactions took 1–2 s (normally
   0.15 s), the controller's 30 s passes took 48–59 s; `/proc` reads and
   the controller's and gateway's metrics stayed fast; about 6.5 GB of
   memory stayed free.
3. **Episodes in S1** (requests over 1 s, from the load ledger): about
   5 s at 06:07:44Z; 41 s from 06:38:15Z (up to 8.4 s; the throttled
   sample at 06:38:46Z); about 104 s of degradation from 06:39:52Z (up
   to 12 s; the record still refreshed within its TTL, no throttled
   sample). M1 had none, CAP1 2 just over 1 s, CAP2 16 up to 1.9 s.
4. **The product behaved as documented.** ADR-0020 (Publication, Gateway
   enforcement): a record unchanged for its TTL (30 s) counts as at least
   `throttled`, the intended fail-closed while no leader evaluates
   capacity. Capacity was ample throughout.
5. **Conclusion:** environmental (the virtualisation host's shared
   storage), not a product defect. A next campaign would need host I/O
   sampling at a short interval on all hosts and a longer FDB trace
   retention to record such a stall; how a stall seen on all three hosts
   at once counts in C3b is a judging-rule question for the maintainer.

### 2026-12-21, r110-c7 planned: D16a, D17a, D18a (no run)

The maintainer's decisions on [r110-c7-plan.md](r110-c7-plan.md) (draft):
D16a (`hostio`, 1 s samples of `/proc/diskstats` and `/proc/stat`, on all
three hosts, HOST_A's only process of the run), D17a (C3b unchanged; the
stall observations are evidence only), D18a (a fresh M1 → CAP1 → S1 on the
v0.4.0 archive). The plan's approval and the campaign's tools change
come next; no host contact before both.

### 2026-12-21, r110-c7 approved (no run)

The maintainer approved [r110-c7-plan.md](r110-c7-plan.md) as merged in
#244. Next: the campaign's tools change (§5 item 2 of that plan), reviewed
independently and merged; no host contact before it and the tools pin.

### 2026-12-22, r110-c7's tools change (no run)

The tools change of [r110-c7-plan.md](r110-c7-plan.md) §5 item 2, reviewed
independently once (no blocking finding; its findings addressed below).
No host contact.

1. **The campaign:** `r110-c7`'s name, run IDs, ledger, approvals and
   slots, under r110-c6's rules (`campaign.C6_RULES`: refusal-first, D1 =
   3/40 R_b, the cohort accounting on CAP and S, CAP2 after a row-13a miss,
   S1's gate on the last Complete CAP); the closure on every CAP and S run.
   r110-c3 to r110-c6 unchanged (the re-judgment stays r110-c6's only).
2. **The test's FoundationDB traces for the whole run:** `fdbserver
   --maxlogssize 2GiB`, on its command line and in the sampler's identity of
   the process; the preflight requires the option (`fdb_maxlogssize`).
   Every run of r110-c7, M included (its traces no longer rotate), needs
   `--log-cap` ≥ 256M and `--log-total-cap` ≥ 3G (the traces count as logs);
   the collection's deadline defaults to 5,400 s (about 200 trace files).
3. **`hostio` (D16a), as implemented:** the operator holds one ssh session
   per host for the run; the script (sent on its standard input from the
   pinned tools, never copied to a host) reads `/proc/diskstats` and
   `/proc/stat` each second and prints one line, which the operator writes
   to the run's evidence (`hostio/<host>.jsonl`). **Nothing is written on
   the hosts** (the plan's "under `~/r110-dev/`" and "collection on the
   hosts" are superseded). The sessions start inside the run's `try` and
   stop in `finish` before the evidence is collected, again if `finish` is
   cut short, and at the driver's exit; the script ends by itself when its
   output breaks, its parent goes, or after its time.
4. **Observations (D17a):** `result.json`'s `observations`, read by no
   criterion: each host's slow-disk intervals (await above 10 × its run
   median, or I/O in flight with none completed, for 5 s or more), and the
   stage-6 samples C3b reads (each gateway's admission state and the
   controller's backpressure state, by `judge.series`) above `warning`,
   with each host's nearest interval. A failure of `hostio` or of the
   observations is recorded in the timeline or the result, never an
   evidence failure; the verdict and every other field are unchanged
   (tested).
5. **Known limits added:** a session ends after 45 s of an unresponsive
   link (`ServerAliveInterval` 15 s, 3 probes) and is not restarted, so an
   outage of the link is a gap in the observation; a driver killed by
   SIGKILL leaves the sessions until their time ends. The hosts' clocks are
   their own (the preflight records each offset).
6. **Before M1:** the gate's rows 6 and 7 rise with traces no longer
   capped at 100 MiB (from r110-c4's figures about 4.3 GB against 6 GiB and
   10.7 GB against 12 GiB); they are estimated again from r110-c6 M1's
   evidence with this campaign's trace rate, and S1's `fdb_dir_cap_bytes`
   set above row 6, before M1's configuration is approved.

### 2026-12-22, r110-c7: before M1 (record only)

1. **Tools pinned:** main `1399d4b1` (#245, CI passing), `tools_sha256`
   `d9c0a508780674520ba3056a73487165840482b7bc59f44a46091694a9e3f3c6`,
   checked on HOST_C by the operator's wrapper before every command.
2. **Gate rows 6 and 7 estimated again** (read only, r110-c6's evidence):
   the test's FoundationDB wrote about 55 MB of traces an hour in M1, CAP2
   and S1 alike (about 830 MB to 15 h, under the 2 GiB limit). M's
   extrapolation already took its traces to 15 h uncapped (M1 stayed below
   100 MiB), so row 6 is about 3.8 GB (r110-c6: 3.71 GB; limit 6 GiB) and
   row 7's rows about 10.2 GB (limit 12 GiB); CAP's uncapped figure (about
   1.05 GB) stays below M's.
3. **M1** `r110-c7-m1-20261221T161344Z`: r110-c6 M1's settings, limits and
   caps; the v0.4.0 archive and binary on HOST_B as r110-c6 left them (read
   only, sha256 checked). Ledger initialised (seq 1, `74f17f91…`); the
   preflight on 2026-12-21 16:14Z passed its 24 checks, `fdb_maxlogssize`
   among them (slot 1, seq 2). The maintainer approved the run; launched
   16:14Z with `--log-cap 256M --log-total-cap 3G`, `hostio` on all three
   hosts.

### 2026-12-22, r110-c7: M1 Complete, CAP1 launched (record only)

1. **M1** `r110-c7-m1-20261221T161344Z`: **Complete** (ledger seq 4), no
   missing evidence, no evidence failure, no stop; the host's evidence
   whole at the first collection (111 files). R_b = 105,876, as r110-c6
   M1's, so S's values are r110-c6's (L0 63,525, D1 7,940, L1 31,762,
   max_live 127,050).
2. **`hostio` in M1:** about 6,600 one-second samples per host, no
   unparsed line, no gap over 3 s, empty standard error, every session
   stopped by the driver before the collection; no slow-disk interval on
   any host and no stage-6 sample above `warning` (evidence only, D17a).
3. **CAP1** `r110-c7-cap1-20261222T002204Z`: r110-c6 CAP1's configuration
   with r110-c7's names and paths and the closure (`cohort_closure`, as
   r110-c6 CAP2's; r110-c7 requires it on every CAP and S run). Preflight
   on 2026-12-22 00:22Z passed its 24 checks (slot 2); the maintainer
   approved the run; launched 00:25Z with `--log-cap 256M
   --log-total-cap 3G`, `hostio` on all three hosts.
4. M1's run directory on HOST_B is kept for now, as r110-c6's; it is
   removed only after asking.

### 2026-12-22, r110-c7: CAP1 Complete, the gate MET, S1 launched (record only)

1. **CAP1** `r110-c7-cap1-20261222T002204Z`: **Complete** after 7.45 h,
   no missing evidence, no evidence failure, no stop; the host's evidence
   whole at the first collection (140 files); no stage-6 sample above
   `warning`.
2. **`hostio` in CAP1** (evidence only, D17a): about 26,800 samples per
   host, no gap over 3 s. HOST_A and HOST_B slowed at the same time at
   06:37:06–06:37:12Z and 06:41:21–06:41:30Z (await up to 100–130 ms
   against a median of about 1.4 ms; HOST_B's data disk too at 06:41Z),
   HOST_C did not; HOST_B alone once at 03:17Z (5 s, 53 ms). The times
   match r110-c6 S1's stall (06:39–06:42Z), which points to a daily task
   on the shared storage around 06:37Z. S1 was started so that it ends
   well before that time.
3. **The gate after M1 and CAP1:** `MET`, every row passing (record
   `gate-m1-cap1-1399d4b1.json`, sha256 `40054f4e…`); row 6 3,708,979,432
   against S1's FoundationDB directory cap of 3,711,503,209 (as r110-c6's),
   row 7 10.15 GB against 12 GiB.
4. **S1** `r110-c7-s1-20261222T145700Z`: CAP1's configuration with its run
   ID and paths. Preflight at 14:57Z passed its 24 checks (slot 3); the
   maintainer approved the run; launched 15:08Z with `--log-cap 256M
   --log-total-cap 3G`, `hostio` on all three hosts.

### 2026-12-22, r110-c7: S1 Passed (record only)

1. **S1** `r110-c7-s1-20261222T145700Z`: **Passed** (ledger verdict,
   `result.json` sha256 `e9fd10c3…`), 15:08–22:36Z (7.46 h). Every
   criterion passed: C1a (refusal 1,365 s, ended by natural recovery), C1b,
   C2, C3a (60 probes), C3b (27,000 of 27,000 PUTs acknowledged, no stage-6
   sample above `warning`), C4, C5 (no scrub error); nothing forbidden, no
   stop, no evidence failure; the host's evidence whole at the first
   collection (140 files).
2. **`hostio` in S1** (evidence only, D17a): about 26,860 samples per
   host, no gap over 3 s. HOST_A and HOST_B slowed together several times
   in stages 3 and 4 (15:30, 15:59, 16:10 for 22 s, 16:30, 17:58 for 27 s;
   await up to about 140 ms against medians of 1.0–1.4 ms, HOST_B's data
   disk too), HOST_C only marginally (5 s, at most 5 ms). None fell in
   stage 6 (19:15–20:45Z).
3. With M1 and CAP1 Complete and the gate `MET`, this is R-110's pass for
   the v0.4.0 archive under r110-c7-plan.md. The run directories on HOST_B
   are kept until the maintainer decides on their removal.

### 2026-12-23, r110-c7: what S1's pass verifies; run directories removed (record only)

1. **Correction to "r110-c7: S1 Passed", item 3.** That item called S1's
   result "R-110's pass for the v0.4.0 archive". By §2, a Passed S
   verifies the **record-bound small-object step** (about 10⁵ objects,
   sized by the busiest node), **not R-110**: R-110 can be reconsidered
   only after L (10⁶ objects, designed in
   [r110-l-design.md](r110-l-design.md), not approved, not run), and the
   limits of §12 stay. What r110-c7 verifies, on the published v0.4.0
   archive: C1a to C5 at the record-bound step with r110-c6's rules
   (refusal-first stage 4, D1 = 3/40 R_b, the cohort accounting and the
   closure). **R-110 stays open (Medium).**
2. **The shared storage, for later campaigns:** HOST_A and HOST_B
   slowed together for about 6–27 s at a time, up to about 140 ms await,
   HOST_C barely: in CAP1 at 06:37Z and 06:41Z on 2026-12-22 (the time of
   r110-c6 S1's stall), in S1 at 15:30–17:58Z (stages 3 and 4). S1's
   stage 6 fell outside every such interval. Its
   pass does not show that C3b holds through one.
3. **Run directories removed** at the maintainer's decision of
   2026-12-23: on HOST_B, `/mnt/arca-fdb/r110-c6-{m1,cap1,cap2,s1}-*` and
   `/mnt/arca-fdb/r110-c7-{m1,cap1,s1}-*` (no process of them running;
   data mount 99 GB free afterwards). The evidence, ledgers, configurations
   and approvals of r110-c6 and r110-c7 are kept on HOST_C under
   `~/r110-dev/r110-c6-operator/` and `~/r110-dev/r110-c7-operator/`.

### 2026-12-23, r110-c7 closed (the record-bound step Passed; R-110 open; no run)

The maintainer's decision of 2026-12-23: **r110-c7 is closed** with S1
Passed (§15 "2026-12-22, r110-c7: S1 Passed" and "2026-12-23, r110-c7:
what S1's pass verifies"). Slots 4 and 5 (M2, CAP2) are not used, and no
further run is made under r110-c7-plan.md; its ledger is kept on HOST_C
as the record. The record-bound small-object step is verified on the
v0.4.0 archive; R-110 stays open (Medium) until the 10⁶-object step L,
which needs its own plan and approval ([r110-l-design.md](r110-l-design.md)).

### 2026-12-25, L: the maintainer's decisions and a draft plan (no run)

The maintainer's decisions of 2026-12-25 on
[r110-l-design.md](r110-l-design.md) §0.7, each its recommendation where
the design made one: **D1 O1** (every test process on HOST_B, the operator
on HOST_C), D2 (10⁶ objects at the refusal), D3 (100/s in one 24 h
window), D4 (an L CAP kept), D5 (S's churn), D8 (the reconcile cycle
recorded only), D9 (the snapshot cap kept), D10 (at most four counted
runs, about 58 h), D11 (S's absolute limits in bytes); and, chosen from
the design's options, **D13 for L: refusal-first with D1 = 3/80 R_b** and
**D19: a fixed start** after the daily stall near 06:37Z with C3b
unchanged. From them, the draft [r110-l-plan.md](r110-l-plan.md), for
approval, with one decision open (D20, the candidate; proposed: the v0.4.0
archive) and its P values for approval (D19's hours among them). No
tooling is changed and no host is contacted before that plan is approved
(its §9).

### 2026-12-25, L approved (no run)

The maintainer approved [r110-l-plan.md](r110-l-plan.md) on 2026-12-25 as
merged in #253 (main `74865df7`): **D20, the published v0.4.0 archive**
(sha256 `8677a633…d312`); D19's hours (LCAP1 and L1 start between 06:45Z
and 08:30Z); and every P value as written, among them row 10's formula
(less conservative than S's, fixed before LM), the check before LCAP1,
the test-directory cap of 46 GiB on HOST_B, the evidence cap of 16 GiB,
no LCAP2, LM's scale and the step rates. Next, before any host contact
(its §9): the dated record of r110-c7's measurements, then the tooling
changes L-T1, L-T4, L-T5, L-T6, L-T8, L-T9, L-T10 and L-T13, each its own
reviewed PR. Every preflight and run waits for the maintainer's go.

### 2026-12-25, L: r110-c7's measurements, dated (record only, no run)

[r110-l-plan.md](r110-l-plan.md) §9 item 2 (the design's precondition 3).
Read on 2026-12-25 from r110-c7's evidence on HOST_C and HOST_B's sysstat
files; no run, no process started. E's of the plan are not moved by it;
where a figure differs from the plan's E it is named here.

1. **M1** (`r110-c7-m1-20261221T161344Z`): `c_r` 5,120,256/625 =
   8,192.4096 B, R_b 105,876, off the line by 4,096 B against a tolerance
   of 4,096,205 B; shard bytes 1,536 measured; manifests 0.25 s and the
   scrub 28.7 s at about 2 × 10⁴ objects.
2. **Memory** (peak RSS, MB, M1 → S1): node0 and node1 60 → 108, node2 and
   node3 40–44 → 92, FoundationDB 128 → 167, controller 89 → 98, gateway
   50 → 51, load 131 → 684, sampler 32 (r110-l-design.md §0.4 uses these).
3. **Stages** (CAP1, s): 3: 3,315; 4: 5,847; 5: 5,558; 6: 5,405; 7: 6,680;
   the run 26,967 (7.49 h).
4. **The reclaim** (CAP1, under the cohort accounting): P1R, 7,940 deletes,
   lower bound 23,820 records, within-pass rate median 1,244 records/s,
   drain 52 records/s, row 13 at 533 s (limit 1,200), row 14 at 1,329 s
   (limit 3,000); row 13a's bracket 1,410 s with passes of 3,099 and 3,621
   records against 2,382 needed, **margin 1.30**. P2, 61,986 deletes,
   lower bound 185,958, lower-bound capacity 220 records/s (pass median
   293/s), drain 58/s. P3, 27,545 deletes, 185 records/s, drain 15/s.
   **Against the plan's E:** r110-l-plan.md §3 takes one pass at L as
   1.8–2.35 times C1a's 10 % from r110-c6's passes (4,178–5,409 records at
   S). r110-c7's passes were smaller: scaled to 100/s (3,099 and 3,621
   records are about 52 and 60 s of deletes) they give about 15,500–18,100
   records against 11,500, **1.35–1.57**. Row 13a stays as approved; LCAP1
   measures it.
5. **Passes** (S1, largest last value, s): GC 11.9, reclaim 20.1, reconcile
   23.5.
6. **FoundationDB**: the data file 218 MB allocated in every run
   (preallocated: its size at 10⁶ is still LM's M7); traces 97 MB in M1's
   1.84 h, 394 MB in CAP1's and S1's 7.45 h, about 53–56 MB/h.
7. **Directories** (S1 peak): node0 and node1 423 MB, node2 and node3
   260 MB; the load's directory 177 MB.
8. **Evidence**: CAP1 1.00 GB and S1 1.00 GB for about 856,000 ledger
   lines each (about 1,170 B per line, 2,240 B per planned attempt); at L's
   3.46 × 10⁶ attempts about 7.7 GB before the traces, inside the plan's
   16 GiB with them.
9. **The load average around the stalls** (r110-l-plan.md §6): HOST_B's
   sysstat (10-minute samples) during S1: load1 at most 2.44, `blocked` 5
   at 16:10:00 (inside the 16:09:50–16:10:12 stall), against the watchdog's
   16 (4.0 × 4 CPUs). `hostio` shows at most 6 I/Os in flight on HOST_B in
   any of S1's five stalls (58 at other times). The rule is kept as
   approved; nothing is loosened. At L's rate it is LM's to record.

### 2026-12-25, L-T1: the campaign `r110-l` in the tools (no run)

[r110-l-plan.md](r110-l-plan.md) §7, L-T1. No host contact; no rule
changed.

1. **The campaign:** `r110-l`, its plan record "2026-12-25, L approved",
   run IDs `r110-l-lm1-…`, `lm2`, `lcap1` and `l1` (no `lcap2`: an LCAP2
   run ID is not a run ID), its own ledger, approvals naming the run as
   written (`campaign_run: "lm1"`, …). Internally each run takes the label
   of its kind of run (`lm1` → `m1`, `lcap1` → `cap1`, `l1` → `s1`), so
   that r110-c5's slot rules apply: LM2 only after an LM1 not Complete,
   LCAP1 only after a Complete LM, L1 only after a Complete LCAP1. Four
   slots at most (`campaign_slot` 1 to 4). It is not under `C6_RULES`, so
   r110-c6's CAP2 rule never applies (§4). The ledger's `label` field and
   the slot rules' messages name the kind's label (`m1`, `cap1`, …); the run
   ID names the run.
2. **The campaign-keyed rules:** refusal-first (`STAGE4_ORDER`), D1 = 3/80
   of R_b (`S_FRACTIONS_BY_CAMPAIGN`; every other fraction as r110-c7's),
   the cohort accounting and the closure on LCAP1 and L1, r110-c7's
   observation (`OBSERVED`: `hostio`, the trace limit) and so its
   collection minimums on every run, LM included; judged as amended. The
   build's precheck takes an `r110-l-…` process or directory for a live
   campaign's, as it does `r110-c<n>-…`.
3. **Refused until the later tools are merged:** no configuration of
   `r110-l` validates until L-T6 sets L's values (today's ceilings and R_b
   band are S's); LCAP1's and L1's claims refuse and `gate.py` computes no
   gate for `r110-l` until L-T8. **Against the plan's table:** L-T1 names
   "the pre-LCAP1 check of §5 in LCAP1's claim". The check is computed
   again from LM's evidence at the claim with L-T8's formulas, so it is
   added with L-T8; until then LCAP1's claim refuses, which is never
   looser. r110-c3 to r110-c7 unchanged. Reviewed independently once (no
   blocking finding; the should-fix findings addressed: the precheck above,
   a test that no driver command of an `r110-l` configuration reaches a
   host, a stricter test of LM2's refusal).

### 2026-12-25, L-T4: the load at L's rate and without its scan of the live list (no run)

[r110-l-plan.md](r110-l-plan.md) §7, L-T4 (O1: one load process, one
gateway endpoint). No host contact; no rule changed.

1. **The live list:** `load.py` kept its live keys in a list, and a PUT
   step looked each key up in it (about 1.8 × 10¹¹ comparisons over stage
   3's 600,000 keys at L). They are now kept in an ordered mapping, oldest
   first: membership, adding, removing and the churn's oldest unprotected
   key without a scan, each change under the load's lock. The order and
   the churn's choice are as before (the oldest key that is not
   protected); a key acknowledged again while live keeps its place instead
   of appearing twice.
2. **L's rate, burst and concurrency:** the load is bounded by the
   budget's limits (`budget.CEILINGS`) and each step's `rate`, both L-T6's
   for `r110-l` (today the driver's 20/s and 10/s step rates); the hold,
   the probes and the churn run on their own fixed schedules, one request
   at a time. A local test holds about 100 starts a second on the budget's
   limits alone (as the verification's reads run), the burst of 25 used and
   never passed in any second, with 32 requests in flight against a client
   answering in 0.2 s and the ledger's `fsync` not timed. This is the
   tool's own pacing, not a host's: every ledger record is still written
   and `fsync`ed under one lock (the intent before its request, the outcome
   after its answer; unchanged), about 200 serialized `fsync`s a second at
   100/s, 5 ms or less each on average. Whether HOST_B sustains that, and
   the load's CPU for its bodies (about 1.5 ms per 256 KiB PUT), is LM's
   M4.
3. Reviewed independently once: no blocking finding; the rate test now
   exercises the burst on the budget alone, this item corrected, and a
   step is tested never to go over the live keys once per key.

### 2026-12-25, L-T5 (the load's side): the verification never reads the ledger whole (no run)

[r110-l-plan.md](r110-l-plan.md) §7, L-T5, its first part: the load (P:
at most 0.3 GB). The operator's side (the driver's stage-4 reads, the
cohort accounting, the judge, the gate and `derive-s`; P: at most 1 GiB)
is the next change. No host contact; no rule changed.

1. **Measured on r110-c7 S1's ledger** (HOST_C, read only): 855,778
   records (362,771 intents, as many outcomes, 130,236 checks) parsed whole
   took 966 MB, about 1.1 KB per record; L's 3.46 × 10⁶ attempts would take
   about 9 GB.
2. **The verification in parts:** `ledger.complete_end` checks every line
   (its CRC and its JSON, as `ledger.read` does) up to the ledger's last
   complete line, line by line, within the size read under the ledger's
   lock when the verification starts (so the probe's line being written is
   no torn tail). `ledger.expected_parts` then reads those lines once and
   writes each part's writes (PUT, DELETE) and their outcomes to a file of
   its own in the load's run directory, then gives `ledger.expected` of
   each part from its file alone (one function computes both), removing
   each file once read and the directory at the end. The load uses parts of
   about 20,000 keys (a key's part by its CRC-32), verifies each part's
   keys in turn, and adds up the results (`parts` in the step's result).
   The lines are those before the verification began, as the whole read
   was; the checks and the result fields are unchanged; a verification
   stopped or past its deadline sends nothing more and only counts the
   parts left (`complete` false, as before). Timed on r110-c7 S1's ledger
   (175 MB, HOST_C, read only): the check 2.8 s, the split 3.4 s, all 7
   parts (about 18,600 keys each) 4.1 s, peak RSS 45 MB; about 70 s at L's
   ten times the size, inside stage 7's maximum (L-T6's). The parts' files
   hold one short line per write and outcome while they exist.
3. **The load's own memory:** each key's version and whether it may exist
   are one entry (`version << 1 | may exist`) instead of a dict's and a
   set's; a key's lock exists only while an operation holds or waits for it
   (one at a time per key, as before); a step's keys are no longer copied
   into `status.json` (their number is), and a delete step neither copies
   its keys nor makes sets of them. The entries are kept for every key ever
   written, not only the live ones (at L about 1.3–1.5 × 10⁶). On a local
   count at 1.32 × 10⁶ keys: the key names 75 MB, their entries 31 MB, the
   live order 90 MB (the set and the locks removed: 67 and 105 MB); with a
   part of the verification about 0.22 GB before the interpreter, and the
   largest delete step's list (stage 5, about 690,000 keys, about 45 MB
   while it runs) on top. That is at P's 0.3 GB with little margin: LM's
   M3 measures it, at stage 5 and stage 7.
4. **Tests:** the parts together equal the whole ledger's expected state
   on a random ledger (every outcome, late outcomes, retries, other
   requests, misleading error texts), each key in its own part and each
   part's file gone once read; lines after the end, a size inside a line,
   a torn tail, a corrupt line and a line that is not JSON; the Python
   heap's peak about the same (1.6 and 3.7 MB, all parts kept) on a ledger
   ten times longer where the whole parse grew from 18 to 183 MB (what stays
   is a part's keys and the writes still without an outcome); the
   verification in 8 parts against a fake S3, and stopped in its first
   part (every key counted, nothing more sent, the ledger read twice: the
   check and the split); the per-key entry and locks; a step's keys out of
   the status.
5. Reviewed independently once: no blocking finding; the should-fix
   findings addressed (one pass instead of one per part, stopped parts only
   counted, the JSON checked, the load's memory beyond the verification
   named).

### 2026-12-26, L: the operator's memory limit raised to 2.5 GiB (the maintainer's decision; no run)

[r110-l-plan.md](r110-l-plan.md) §7, L-T5's P "the operator's processes at
most 1 GiB" is replaced, by the maintainer's decision of 2026-12-25/26,
with **at most 2.5 GiB**. Decided before LM and never changed after it;
the pre-LCAP1 check (§5) reads the operator's memory against it. No other
value changes; the load's 0.3 GB is unchanged.

1. **Why:** read on HOST_C (r110-c7 S1's evidence, read only), the
   sampler's records (`samples.json`) took 268 MB parsed whole over 7.45 h,
   about 0.72 GB at L's 20 h, and the ledger, even packed (the operator's
   side of L-T5), about 0.5 GB at L's 3.46 × 10⁶ attempts: together about
   1.3 GB, above 1 GiB.
2. **The value:** about 1.3 GB, plus the driver's and the watchdog's own
   memory and a margin, about 1.2 GB: 2.5 GiB. HOST_C has about 7.3 GB
   available against its 1 GiB floor; the only other test process there is
   `hostio`'s sessions.
3. **What follows for L-T5:** the operator's side packs the ledger (never
   a list of a dict per record) and reads the samples as today; tests show
   the ledger's part does not grow per record beyond its packed form, and
   LM checks the operator's peak against 2.5 GiB.

### 2026-12-26, L-T5 (the operator's side): the ledger never kept as a list of a dict per record (no run)

[r110-l-plan.md](r110-l-plan.md) §7, L-T5, the operator's side, under the
operator's limit of 2.5 GiB (the entry above). No judging rule, value or
verdict changes: every helper gives what it gave, on the same records.

1. **The operator's copy of a ledger** (`ledger.Records`): the records'
   JSON in zlib-compressed chunks of 4,096, and per record its type and
   `(op_id, attempt)` in typed arrays; read as a sequence of dicts, decoded
   when read. `lookup(type)` is the dict `{(op_id, attempt): record}` (the
   later record of a pair wins, as before) from sorted arrays; a pair that
   is not two small non-negative ints, a key that may equal one (`1.0`,
   `True`), or a record that is not an object falls back to the plain
   dict or list, raising as before.
2. **The host's ledger read incrementally** (`SshCluster.ledger_records`):
   only the bytes written since the last read, at most 16 MiB an ssh call,
   checked as `ledger.read` checks them; once the host shows the bytes
   already read unchanged (the sha256 of as many of its first bytes the
   same as theirs; a shorter file's is not), else from its first byte
   again, as the whole file was read before. A read that fails raises and the next starts again.
3. **`ledger.json`**: written a record at a time, the same bytes as
   `json.dump`'s; read back (`ledger.read_json_array`) whole into a list
   as before when at most 16 MiB (at most about 0.1 GB parsed; the tests'
   ledgers, kept at their former speed), else a piece at a time into
   `Records`; its sha256 from the same bytes (`gate.Run`, `cap.report`,
   `campaign.check_rejudge`; `accounting.read_smoke` reads the smoke
   ledgers as `Records`).
4. **The helpers** (`ledger.acknowledged`, `judge._attempts`,
   `churn_windows`, `cap._deletes`/`cohort_ops`,
   `accounting.retiring_events`/`Bound`/`proven_retired`/`cohort_retired`,
   `driver.hold_ledger_complete`, the CAP rehearsal's ledger before the
   hold, `m9`, the gate's counts) join through the lookup and keep only the
   fields they use (`Bound`'s events as arrays of their times). Where the
   old code read a field of every record (an outcome's result, an intent's
   time and pair, a DELETE's key and time), a record without it still
   raises `KeyError`.
5. **Tests** (`tests/test_ledger_records.py`): the helpers before L-T5,
   kept as oracles, against the new on random ledgers (every stage, kind
   and result, retries, late and missing outcomes), with pairs recorded
   twice and irregular records, as lists and as `Records`; malformed
   records raising as before; `ledger.json` byte for byte and read back in
   pieces of 1 byte to 1 MiB with its digest; the incremental read (new
   lines only, a torn line read again, pieces, corruption, a shrunk or
   rewritten ledger read again whole); a rehearsal test for the ledger
   before the hold changed (`test_cap`). Mutation entries for each.
6. **Measured on HOST_C** (r110-c7 S1's evidence, read only; tools copied
   to `~/r110-dev/l-t5-check`): S1's 855,778 records as `Records` from
   `ledger.jsonl` in 4.1 s, peak RSS 48 MB (21 MB compressed), against
   943–966 MB parsed whole; `ledger.json` written back byte for byte;
   `gate.Run` of S1's evidence (with `samples.json`) peak RSS 329 MB, and
   with `acknowledged`, `c3a`, `churn_windows`, `_deletes` and
   `proven_retired` run on it 369 MB, each in at most 4.3 s; `Bound`'s
   97,460 events from S1's ledger alone, peak RSS 81 MB (53 MB before).
7. **Reviewed independently once:** one blocking finding (a shrunk or
   rewritten host ledger not seen by the incremental read) fixed as in 2;
   the should-fix findings addressed (keys equal to an int one, malformed
   records raising as before, `Bound`'s events in arrays, oracles for
   `churn_windows` and `hold_ledger_complete`, pairs recorded twice and
   irregular records in the tests), and two mutation entries that could
   not change a result (memory only) removed.

### 2026-12-26, L-T6: r110-l's values in the tools (no run)

[r110-l-plan.md](r110-l-plan.md) §7, L-T6, with LM's values the plan left
open decided by the maintainer on 2026-12-26: r110-c3's M ten times (fill1
99,999, fill2 100,000, bulk deletes 70,000, churn 600 s; at most 2 × 10⁵
objects, 10⁵ deletes and a live set of 2 × 10⁵), its logical bytes at most
1 GiB (planned about 0.21 GB), L's stage maxima under its 6 h, every one of
its steps at 100/s. No value of another campaign moves; no judging rule
changes (C4's and C2's values at 8 GiB are L-T13's).

1. **Keyed by campaign** (`campaign.SCALES`, `scale`): r110-l's settings
   (the allotment 8 GiB), the re-approval band [850,000, 1,100,000], the
   fractions' ceilings at R_b 1.1 × 10⁶ (L0 660,000, D1 41,250, stage 4
   660,000, L1 330,000, live set 1,320,000), LM's work and maxima, the stage
   maxima (r110-l-design.md §5.3: 30, 30, 180, 330, 300, 100 and 390 min),
   the run maxima (LM 6 h, LCAP1 and L1 20 h), the test directories'
   extra (8 GiB: 46 GiB with the four allotments and the 6 GiB
   FoundationDB cap) and the steps' rates; every other campaign keeps
   r110-next-plan.md's (`SCALE_S`).
2. **The budget's limits** (`budget.CEILINGS`): `r110-l-m` (100/s, burst
   25, concurrency 32, 6 × 10⁵ attempts, 1 GiB, live set 2 × 10⁵, 6 h) and
   `r110-l-s` for LCAP1 and L1 (100/s, burst 25, concurrency 32, 3.9 × 10⁶
   attempts, 2 GiB, live set 1.32 × 10⁶, 20 h).
3. **The steps' rates**, until now literals of the driver: r110-l's stage 3
   fill, stage 4's D1 and stage 5's deletes at 100/s, the fill to the
   refusal at 50/s, LM's steps at 100/s; every other campaign's as before
   (20/s and 10/s).
4. **The private FoundationDB**: r110-l's configurations pin
   `fdb_memory` 3GiB and `fdb_cache_memory` 1GiB (§6). Its trace limit:
   LM's r110-c7's 2GiB; LCAP1's and L1's the configuration's
   `fdb_max_logs`, from 2GiB to 6 GiB and never above the configuration's
   FoundationDB directory cap, never on LM;
   whether it holds the whole run's traces at LM's M7 with the data in the
   cap is the gate's before LCAP1 (§5, row 6; L-T8).
5. **D19's hours**: the driver refuses `run` of an r110-l run outside
   06:45Z to 08:30Z (both ends included), or whose maximum, drain and
   collection (with the command line's collection deadline) would end after
   06:30Z the next day, before the approval, the slot and any host
   contact; the preflight is not limited.
6. **The attempt model** (r110-l-design.md §5.2, `planned_attempts`): S's
   and CAP's 3 L0 + 3 × stage 4's maximum − L1, plus the smoke (1,020), the
   hold (3,600), the probes (360), the churn's PUTs, DELETEs and verified
   deletes (3 × 27,000) and the baseline probe over the run's maximum (one
   GET per 5 s); M's fills, deletes and every key verified with the same
   fixed parts but the hold and the probes. At the planning R_b 1,023,400:
   3,477,600 (the plan's 3.46 × 10⁶); at the band's top 3,730,380, within
   3.9 × 10⁶ with about 4.5 % for retries; LM 484,340, within 6 × 10⁵. An
   r110-l configuration whose limit is below its planned attempts is
   refused.
7. **Still refused**: every r110-l configuration, after all of the checks
   above, with `L_PENDING` (now naming L-T13 and L-T8), and LCAP1's and
   L1's claims and the gate as before (L-T8).
8. **Tests** (`tests/test_l.py`): L's values at the planning R_b and the
   band's ends; each value refused when it is not L's (the allotment, LM's
   work, the fractions, the limits, the stage maxima, the test directories,
   the FoundationDB's memory, cache and traces, the planned attempts); the
   steps' rates of L and of r110-c7; D19's window and the driver's refusal;
   the FoundationDB's command line. Mutation entries for each.
9. **The guard and the sentinel** keep the data floor max(10 GiB, 20 %)
   for `r110-l-m` and `r110-l-s` as for r110-c3's (`guard.FREE_FLOORS`).
10. **Left to later changes**: the gate's S constants and CAP's row 11
   limits (`cap.LIMITS`: 15 h, stage 5's 9,000 s) are L-T8's (LCAP1's row 11
   is computed there, never with them); C4's and C2's values at 8 GiB
   L-T13's; the collection's deadline and minimums and the evidence cap
   L-T9's. The driver's "allotments plus 3 GiB" check is the 0.2.0
   campaign's only and never applies to r110-l.
11. **Reviewed independently once:** two blocking findings fixed (the
   guard's floor for r110-l's limits; the rates of the deletes the driver
   sends untested), the should-fix ones addressed (L's ceilings pinned by a
   test, D19 with the run's end, the trace limit within the directory's
   cap, row 11 recorded as L-T8's), one duplicated mutation entry removed.

### 2026-12-26, L-T8a: the check before LCAP1 in the tools (no run)

[r110-l-plan.md](r110-l-plan.md) §5 "Before LCAP1" and §7, L-T8, first
part. L-T8 is split in two reviewed changes: L-T8a (this one: the check
before LCAP1, the operator's memory it reads, LCAP1's claim) and L-T8b
(the gate after LCAP1 and L1's claim). No judging rule of any run changes;
no other campaign's value or record changes.

1. **The maintainer's decisions** (2026-12-26, before LM, never changed
   after it), where the plan gives a row without its formula:
   - **M4, the rate held**: each of LM's fills (stages 3, 4) and bulk
     deletes (stage 5) cut into 600 s windows from its first request, each
     window at least 95/s of new attempts (retries not counted); a last
     window by its own length, left out under 60 s.
   - **Row 10's axes and targets**: a node by its own records to R_b; the
     FoundationDB, the controller and the gateway by live objects to L's
     live set (2 × L0); the load by attempts to L's planned attempts.
   - **The operator's memory**: LM's peak scaled by the larger of L's
     planned attempts over LM's and 20 h over LM's span, within 2.5 GiB.
   - **The trace limit**: LM's trace rate to 20 h within LCAP1's
     `fdb_max_logs` (none rotated away), and the data at L with that whole
     limit within LCAP1's FoundationDB directory cap; LM's rate not known
     when its traces reached 90 % of LM's 2GiB.
   - **Stage 5's reclaim before LCAP1**: LM's M5 chain, 3 records per bulk
     delete over the time from the bulk deletes' end to the quiet point, as
     a rate; stage 5 the larger of L's deletes' records at that rate and
     the deletes at LM's delete rate plus 1,500 s, plus the tail.
2. **The rows** (`gate.evaluate_pre`, `python3 -I -m r110.gate
   before-lcap1 <LM evidence> <LCAP1 configuration> <record>`), from LM's
   evidence and LCAP1's configuration, L's values at LM's R_b; anything
   unknown is not met, and the verdict is `MET` only with every row passed:
   1 LM Complete; 2 R_b derived; 3 R_b in L's band; 4 LCAP1's values those
   of L's fractions at LM's R_b; 5 C2's unit; M4; 6 ceil(1.5 × (LM's data
   × L's distinct keys / 200,000 + LM's traces to 20 h)) within 6 GiB and
   LCAP1's cap; T the trace limit; 7 the plan's rows (the allotments, row
   6, 8 GiB) within 46 GiB and the projected use within LCAP1's cap; B3 the
   ledger, samples and logs (S's form to L's attempts and 20 h) within
   8 GiB; E the evidence (B3, the traces at their whole limit, `hostio`'s
   files to 20 h and the drain) within 16 GiB; 10 HOST_B's memory (each
   process on the line through LM's points 1 and 2, its slope never below
   that of points 0 to 1 nor below zero, never below its own peak; the
   FoundationDB with its 1 GiB cache; the sampler; 256 MiB) within the
   available memory less 2 GiB; 11 L's stages at LM's rates (the fill to
   the refusal at the smaller of LM's fill rate and 50/s) within L's and
   the configuration's stage maxima, the total with 3,000 s of transitions
   within 20 h, and with the drain (1,800 s) and the collection (5,400 s)
   within D19's 22 h; 12 stage 7 within its maximum; OP the operator.
   Where the plan leaves a choice the rows take the stricter one: the slope
   floored at zero, a process never below its own peak, the window of
   row 11 checked though 20 h implies it at today's collection deadline.
3. **The operator's memory**: an r110-l run's `result.json` names it
   (`operator_memory`), read after the judge: the driver's peak RSS plus
   its largest waited-for child's (the watchdog among them); not known
   unless the watchdog was stopped and waited for.
4. **LCAP1's claim**: its approval names the record (`pre_lcap1_record`,
   absolute, and `pre_lcap1_record_sha256`); no other approval may. The
   claim reads it again, its sha256 the approval's, every row `PASS` and
   `MET`, naming this run, its configuration's sha256, the ledger's
   Complete LM (M2's when it ran) and its recorded result sha256; and the
   whole record exactly the one computed again now from that LM's evidence
   directory and this configuration.
5. **Still refused**: every r110-l configuration (`L_PENDING`, now naming
   L-T13 and L-T8b), L1's claim and the gate after LCAP1 (L-T8b). The
   gate's S constants and CAP's row 11 limits stay L-T8b's.
6. **Tests** (`tests/test_l_gate.py`): every row against its limit and
   unknown inputs, from an LM evidence directory written by the test; the
   windows; the line; the driver's record of the operator's memory on an
   r110-l run and not on another; the approval's fields; the claim on a
   record computed again, and refused on each difference, an edited LM
   evidence and an LM not Complete. Mutation entries for each; the
   entries of S's gate given the context that keeps them unique.
7. **Inputs not known**: every value the rows read from LM's evidence is
   a finite number not below zero or it is not known (a process's samples,
   the FoundationDB's directories, M9's figures, the available memory);
   LM's span must be positive; E takes one `hostio` file per host of LM's
   configuration, a missing one not known. Row 7's rows are against the
   plan's 46 GiB as a value; row 11's total also within the configuration's
   `limits.run_seconds` where it is lower.
8. **Left to L-T8b**: the claim runs in the driver's process, so LCAP1's
   and L1's operator peaks include the claim's own recomputation (LCAP1's
   of LM's evidence, L1's of LCAP1's), which LM's peak, the basis of row
   OP, does not; L-T8b records the recomputation's memory or bounds it.
9. **Reviewed independently once:** no blocking finding; the should-fix
   findings addressed (`hostio`'s files per host, values not finite or
   negative not known, the recomputation's memory recorded as L-T8b's),
   and the NITs (row 7's value, the configuration's run time, two
   surviving reviewer mutants killed by new cases).

### 2026-12-26, L-T8b: the gate after LCAP1 and L1's claim in the tools (no run)

[r110-l-plan.md](r110-l-plan.md) §5 "After LCAP1" and §7, L-T8, second
part (the first: L-T8a above). No judging rule of any run changes; no
other campaign's value, gate row or record changes.

1. **The maintainer's decisions** (2026-12-26, before LM, never changed
   after it), where the plan gives a row without its formula:
   - **The operator's memory**: row OP the larger of LM's peak scaled (as
     before LCAP1) and LCAP1's measured, within 2.5 GiB; and LCAP1's and
     L1's claims, just after computing their check or gate again in the
     driver's process, read the driver's own peak RSS and refuse above
     2.5 GiB, before any host contact (L-T8a item 8).
   - **E**: LCAP1's collection (every file of its manifest, the traces
     included) and its `hostio` files (one per host) scaled to 20 h by
     LCAP1's span, or LM's estimate (as before LCAP1), the larger within
     16 GiB; row 8 takes twice E as L1's evidence on the operator (S's
     took twice B3: stricter).
   - **Row 11's stage 5**: the largest of LM's M5 chain (as before LCAP1),
     LCAP1's P2 (reading A: its first reclaim + 3 × L's stage-5 deletes /
     its drain rate) and L's deletes at LM's delete rate + 1,500 s, plus
     the tail; each stage the larger of LM's and LCAP1's (+ 75 s for
     stages 4 and 5); the total, each stage maximum, D19's 22 h and
     `cap.gate`'s row 11 all met.
2. **The rows** (`gate.evaluate_l`; the command line as S's gate, with LM,
   LCAP1 and L1): 1, 2, 3, 5 and M4 as before LCAP1; 4 L1's values and
   LCAP1's R_b LM's; CAP LCAP1 Complete, never judged, every phase
   evaluable, stage 4 refusal-first; 6 and T with the larger of LM's and
   LCAP1's data and traces to 20 h (LCAP1's traces not known at 90 % of its
   own limit); 7 with LCAP1's peak directories (S's form), within 46 GiB
   and L1's cap; B3 and E; 8 as S's (fix B), L1's headroom from LCAP1's
   preflight; 9 the roots of HOST_A and HOST_B; 10 the larger of LM's line
   and LCAP1's summed peaks, against the smallest available memory of both
   runs' first samples and preflights, less 2 GiB; 11 and 12; 13, 13a and
   14 from LCAP1's P1R by `cap.gate`; 15 the churn (LM's M4 and LCAP1's);
   B1 and B2 against L's limits; OP. Anything unknown is not met; `MET`
   only with all 24 rows passed. S's gate (`evaluate_cfg`) refuses r110-l.
3. **`cap.gate` at L's limits** (`cap.limits`): an r110-l CAP's row 11 at
   its stage 5's 18,000 s and its run's 20 h; rows 13 and 14 as S's
   (1,200 s, 3,000 s); every other campaign's `LIMITS` unchanged.
4. **L1's claim** (`campaign.check_gate_l`): the ledger's Complete LM
   (M2's when it ran) and Complete LCAP1, LCAP1's recorded result the
   approval's `cap_result_sha256`; the approval's record read once, its
   sha256 the approval's, every row `PASS` and `MET`, naming this run, its
   configuration's sha256, LM, LCAP1 and their result sha256; the capacity
   identity mapping read and hashed; the whole record exactly the one
   computed again from both runs' evidence, the configuration and the
   mapping's bytes; then the claim's own memory. S's `check_gate` is never
   applied to r110-l.
5. **Still refused**: every r110-l configuration, with `L_PENDING` now
   naming L-T13 only; no host is contacted until L-T9, L-T10 and L-T13 are
   merged and the tools pinned.
6. **What the tests showed of the hosts**: L1's headroom on HOST_B's data
   mount counts LCAP1's run directories as kept unless shown removed (S's
   rule): with 106 GB free and L1's 46 GiB above the 22.76 GB floor, the
   kept directories may take at most about 34 GB (above that row 8 is
   not met); LCAP1's are removed before L1's gate only at the
   maintainer's decision.
7. **Tests** (`tests/test_l_gate.py`): every row against its limit and its
   unknowns from LM's and LCAP1's evidence written by the test (LCAP1's
   phases `cap.analyse`'s shape, the model itself tested in `test_cap`);
   `cap.gate` at L's limits and S's; L1's claim on a record computed
   again, refused on each difference, an edited LCAP1 evidence, a CAP not
   Complete and the claim's own memory; LCAP1's claim on its memory.
   Mutation entries for each; S's entries given the context that keeps
   them unique where L's code repeats their lines.
8. **Reviewed independently once:** no blocking finding; the should-fix
   findings addressed (a sample of LCAP1's that is not a finite number not
   below zero makes its peak not known, never skipped; a test for each
   part the reviewer's mutants showed untested: B2, the CAP row's order,
   each of row 11's parts alone, row 7's 46 GiB, row 9's roles, row 10's
   preflight, row 15's unknown, the claim's mapping bytes, path and CAP),
   and the NITs (a stage ending before its start not known, an unused
   value removed); its review of those changes found no blocking finding,
   and its one further point is addressed (row 7's peak of LCAP1's
   directories not known when any of their readings is bad, never a round
   skipped). S's `headroom` reads LCAP1's last directory sizes as S's does
   (a negative one is not refused there); unchanged here, as S's code.

### 2026-12-26, L-T9: r110-l's collection limits, deadline and row C in the tools (no run)

[r110-l-plan.md](r110-l-plan.md) §5 and §7, L-T9. No judging rule of any
run changes; no other campaign's value, gate row or record changes.

1. **The maintainer's decisions** (2026-12-26, before LM, never changed
   after it), where the plan leaves the values open:
   - **The collection's limits**: LCAP1's and L1's `run`, `collect` and
     `teardown` need `--log-cap` of at least 2 GiB (a gateway log of about
     1 GB never capped) and `--log-total-cap` of at least 10 GiB (the logs
     beside traces of up to 6 GiB); LM keeps r110-c7's 256 MiB and 3 GiB
     (its logs about 0.1 GB, its traces at 2 GiB).
   - **Row C**, before LCAP1 (from LM) and after it (the larger of LM's and
     LCAP1's to 20 h): (a) the largest log at L (LM's scaled as B3's logs,
     by the larger of L's attempts over LM's and 20 h over LM's span; the
     largest trace file as it is) within 2 GiB; (b) the logs at L, the
     trace limit and one trace file within 10 GiB; (c) the collection's
     time at L, at the measured run's own rate (its seconds over the bytes
     it saved) for L's bytes (every file but the traces scaled, the traces
     at the limit), within 5,400 s. Anything unknown is not met. LM's
     traces are never scaled: at L they are bounded by LCAP1's (L1's)
     `fdb_max_logs` (row T), so (b) and (c) take that whole limit in their
     place; and (c) times the run's first collection only (a later attempt
     saves again only what changed: too fast a rate).
   - **The deadline and the evidence root**: an r110-l `--collect-deadline`
     above 5,400 s is refused (a shorter one allowed); the evidence root's
     free space at the preflight 32 GiB for r110-l (twice the 16 GiB
     evidence cap), 20 GiB for every other campaign.
2. **The collection's time** (`driver.collection_time`): r110-l's LM and
   CAP record their own collection in M9 (`timeline.json`'s
   `m9.collection`: its attempt, whether it was complete, its start, end
   and seconds, and the bytes it saved, carried files not counted); the
   manifest keeps only the last attempt's start (teardown collects again),
   so the driver's own collection is timed when it ends. Only the
   campaigns in `campaign.TIMED_COLLECTION` (r110-l) record it: every
   other campaign's M9 is unchanged.
3. **The rows**: C added to the check before LCAP1 (`PRE_ORDER`, after E)
   and to the gate after LCAP1 (`L_ORDER`, after E), with L1's trace limit
   after LCAP1 (never LCAP1's own); the sizes from the manifest as
   collected (`gate.log_sizes`, read from the same bytes as B3's; a log by
   the manifest's class, a trace by `fdb/l/`), not known when the manifest
   is not complete or lacks a size. Row 8's evidence-root floor for L1 is
   32 GiB, as L1's preflight will ask (S's rows: 20 GiB, unchanged).
4. **Still refused**: every r110-l configuration (`L_PENDING`, L-T13); no
   host is contacted until L-T10 and L-T13 are merged and the tools pinned.
5. **Tests** (`tests/test_l.py`, `tests/test_l_gate.py`,
   `tests/test_c3_hosts.py`, `tests/test_cap.py`): the driver's limits and
   deadline for each L run and command, another campaign's deadline its
   own; `collection_time`; the preflight's 32 GiB for r110-l and 20 GiB
   otherwise; row C's figures, each part against its limit, what counts as
   a log and a trace, and its unknowns, before and after LCAP1; row 8's
   floor; a CAP's simulated run recording its collection only when its
   campaign is timed. Mutation entries for each (S's T4 entry follows its
   line).
6. **Reviewed independently once:** no blocking finding; the should-fix
   finding addressed (row C's time taken from the run's first collection
   only, its attempt an integer 1: a later one skips the files already
   saved and would make the rate too fast), and the NITs (a collection of
   no time not taken; a size that is not a count of bytes makes row C's
   sizes not known; `COLLECT_MAX_L` pinned equal to the collection row 11
   takes in D19's window; S's T4 entry renamed for its floor). This entry
   records the decisions, as the reviewer asked; the trace treatment of
   (b) and (c) above is the one implemented.

### 2026-12-26, L-T10: the GC snapshot and the backlog gauge at L's sizes (no run)

[r110-l-plan.md](r110-l-plan.md) §7, L-T10 ([r110-l-design.md](r110-l-design.md)
§5.5, "Two product limits"). No tool's code changes; tests only. No
judging rule, value, gate row or record of any campaign changes.

1. **H's limits** (`crates/controller/src/process.rs`,
   `crates/metadata/src/ops/gc.rs`; the same in v0.4.0, D20's candidate):
   the GC snapshot counts each range (retired, pending) up to 10,000, the
   counts clamped there and `truncated` set above it, the shardless
   generations among the first 256 of the queue only (a lower bound); the
   backlog gauge counts up to 200,000 retired entries, exact below it, a
   lower bound at it, with no exported sign that it was reached. At L a
   steady delete rate before a base holds about 60,000 entries in their
   600 s grace (D1 and stage 5 at 100/s), so snapshots there are truncated.
2. **What the tools already do** (read again for L-T10):
   - **Bases on an untruncated snapshot**: the cohort accounting takes only
     the leader's snapshots not truncated (`accounting.Bound`); a base takes
     any earlier one finished before it, the events and failures since it
     subtracted, so an older snapshot only lowers the bound, never raises
     it; with none, no bound (not evaluable). The M points'
     `driver._snapshot_quiet` (r110-l among `OWN_M`) needs a snapshot read
     after the wait with nothing retired or pending and not truncated. The
     shardless count, a lower bound, subtracts less.
   - **The gauge as a lower bound**: every read of
     `arca_controller_gc_backlog` is a test against 0 (the driver's quiet
     point, `campaign.derive_r_b`'s M points, a CAP base, the judge's C1a,
     C1b and C2), which the cap leaves exact; a value at the cap is never
     read as a quantity (C2 only reports it).
   - So L-T10 needs no change of the tools at O1's placement and S's stage
     shape (the bases follow quiet points); whether H's 10,000 cap is
     raised stays D9 (kept).
3. **Tests**: the accounting model (`tests/acct_model.py`) counts its
   snapshot as H does when asked (each range clamped to a cap, truncated
   above it, the shardless generations among the first of the queue
   only; off by default, every earlier test unchanged);
   `test_accounting.SnapshotCap` at a cap of 100 (the model's scale):
   streams of deletes truncating the snapshots before the base, up to it
   and through the whole run, and shardless failures beyond the check:
   never above the truth, no truncated snapshot ever taken (with one
   taken, the bound rises above the truth: 813 records counted where none
   was reclaimed); `test_l.GcLimits` pins H's caps and clamping from its
   source and every read of the gauge to its test against 0 (a product
   change of either, or another read, fails it and needs this reviewed
   again); each site's own test with the gauge at exactly 200,000 (the
   driver's stage-3 wait, a CAP base, C2's baseline, an M point). Mutation
   entries: the gauge at its cap read as quiet at each of the four sites,
   each killed by its site's test; every existing cohort-accounting entry
   run again with the new tests (all killed).
4. **Reviewed independently once:** the finding confirmed (no tool
   change needed; no place where a truncated snapshot or the gauge as a
   quantity could matter at L's sizes; the model's snapshot as H's
   `queue_counts`); the reviewer notes the gauge can reach its cap at L
   (GC at 44–80 generations/s against 100 deletes/s, a stage-5 backlog of
   about 150,000–420,000), which tests against 0 read exactly. Its
   should-fix finding addressed (three of the four mutation entries were
   killed only by the source pin: each now by a behaviour test at
   200,000), and the NITs (the model's shardless check exercised; the
   fallback to a snapshot before the stream pinned tighter; the pin's
   limits and the values printed at the cap stated in its docstring; C2's
   entry changes the cap's value only).

### 2026-12-26, L-T13: r110-l's judgement values at 8 GiB; r110-l configured (no run)

[r110-l-plan.md](r110-l-plan.md) D11 and §7, L-T13
([r110-l-design.md](r110-l-design.md) §5.4). No judging rule, value, gate
row or record of any other campaign changes.

1. **D11 in the judge** (`judge.LIMITS_BASIS`, `judge.L_JUDGEMENT`,
   `judge.limits_basis`): C4's and C2's fractions are taken of S's 1 GiB.
   r110-l's judgement states the 8 GiB allotment and that basis
   (`allotment_bytes` 8 GiB, `limits_basis_bytes` 1 GiB); S's states
   neither (1 GiB, no basis); the judge (`judge`, `judge_m`, `c4`, `c2`)
   refuses any other combination. At L: C4 10.7 MB/h and 107 MB per node
   (not 85.9 MB/h and 859 MB); C2's reclaimable within max(2 segments,
   10 % of the node's allocated bytes up to 1 GiB), that is 2 segments
   (134 MB), S's limit (S's allocated bytes are within 1 GiB). S's C2 is
   unchanged: 10 % of the allocated bytes as sampled.
2. **The configuration** (`campaign.validate`): every r110-l run states
   both values (refused otherwise); another campaign's stating either is
   refused as before. `L_PENDING` is removed: r110-l's configurations
   validate.
3. **D20 in the tools** (`campaign.L_BINARY`, beyond L-T13's text): every
   r110-l run's binary is D20's, the published v0.4.0 archive (sha256
   `8677a633…d312`), its binary (`81f9a528…a948`) and commit `ec27c6e5…`
   (§15 2026-12-20). r110-c6 and r110-c7 pinned it by their approvals
   only; without `L_PENDING` an r110-l configuration of any binary would
   have validated, and `build-candidate` (no approval) builds an
   unpublished candidate on the load host.
4. **Still no host contact without an approval**: `check` is offline;
   `preflight`, `run`, `collect` and `teardown` stop at the approval;
   `init-ledger`, `close` and `repair-orphan-sidecar` are local;
   `rejudge` is r110-c6's CAP only; `build-candidate` refuses D20's
   archive. No host is contacted until the tools are pinned at a merged
   commit and r110-l-plan.md §8's preconditions hold.
5. **Tests** (`tests/test_l.py`): every run validates with the values;
   each value missing or changed, and either value in another campaign,
   refused; D20's binary only; C4 and C2 at S's bytes with 8 GiB-scale
   nodes (each case also at S's values, unchanged); every other
   combination refused by each entry point; no command reaching a host
   unapproved, each refusal's reason checked. The tests that expected
   `L_PENDING` now expect each configuration to validate. The D19 check
   asked with the whole run's duration, now tested directly: since L-T9
   capped the deadline at 5,400 s no command line can show it, and its
   mutation entry had survived. Mutation entries for each; every
   `test_l` and `test_l_gate` entry run again (all killed but that one,
   now killed).
6. **Reviewed independently once:** no blocking finding (D11 exact; nothing
   else in the tools scales with the allotment to loosen a judgement; no
   path to a host opened; the D20 pin consistent with the published
   archive's other checks). The should-fix finding (this entry) and the
   NITs addressed (C2's code and comment; `judge_m` refusing too; the two
   8 GiB values pinned equal; each command's refusal reason checked). The
   reviewer notes that `min(allocated, 1 GiB)` never decides at L (the
   limit is 2 segments either way); kept as the plan's formula, with no
   mutation entry for it.

### 2026-12-27, r110-l: before LM1 (record only)

[r110-l-plan.md](r110-l-plan.md) §8, preconditions 3 to 5. No run, no
preflight; only the operator's own areas under `~/r110-dev/` touched.

1. **Tools pinned:** main `636b2e80` (#265, CI passing), `tools_sha256`
   `7ed01e63bbe3a80e99a96d485963fc05324330475e9bd61d3d354e614c2db290`,
   from a `git archive` of the commit in HOST_C's
   `~/r110-dev/r110-l-operator/tools-636b2e80`, checked there by the
   operator's wrapper `run-driver-636b2e80.sh` (r110-c7's, with the
   campaign, commit and pin changed) before every command.
2. **D20's binary on HOST_B:** `~/r110-dev/r110-l-bin/`, a copy of
   r110-c6's v0.4.0 archive (sha256 `8677a633…d312`, checked) and the
   binary extracted from it (sha256 `81f9a528…a948`, checked; the same
   bytes as r110-c6's copy; `BUILD-INFO.txt` names source `ec27c6e5…`),
   both read only.
3. **LM1** `r110-l-lm1-20261226T160109Z`: r110-c7 M1's configuration with
   L's values (LM's work 99,999 + 100,000 objects and 70,000 deletes; L's
   M limits, 100/s, burst 25, concurrency 32, 600,000 attempts, 6 h; the
   8 GiB allotment and the judgement at S's limits, D11; 46 GiB test
   directories; D20's binary); configuration sha256 `d6a13a4a…59fa`,
   `check` passed on HOST_C. Ledger
   `~/r110-dev/r110-l-operator/ledger/attempts.jsonl` initialised (seq 1,
   `ac27bcf4…f355`). The approval (slot 1, scope preflight to teardown,
   window 2026-12-27 06:00Z to 2026-12-28 06:00Z, sha256 `99f42fc3…2593`)
   written by the coordinator under the plan's approval and checked by the
   driver's own function inside and outside its window; not a per-run
   approval: the user confirms again before LM1's preflight and run. D19's
   hours, as the tools apply them to every r110-l run, put LM1's start
   between 06:45Z and 08:30Z.

### 2026-12-27, r110-l: LM1 Incomplete (record only)

1. **LM1** `r110-l-lm1-20261226T160109Z`: preflight 06:10Z, 24 checks
   passed (slot 1, seq 2); launched 06:46Z with `--log-cap 256M
   --log-total-cap 3G`. **Incomplete** (verdict in the ledger, result
   sha256 `e2f5c09d…0369`): the load stopped itself in stage 6 by the
   baseline probe's rule (§6.2) at 08:37:40Z, after 563 s of the churn's
   600 s. Stages 3 to 5 complete: 100,000 + 100,000 PUTs and 70,000
   DELETEs, every one acknowledged, none refused. M1 (shard bytes 1,536,
   within 1 %), M2, M7, M8 and M9 measured; M3 to M6 not (the stop). No
   finding; the evidence complete at the first collection (344 MB, none
   capped); operator memory 462 MB.
2. **The probe's stop: a stall of the shared storage** (R14; evidence
   only, D17a). The probe's GET at 08:37:32.96Z timed out after 5 s
   (`unknown`); churn PUTs took 5.9 s and 3.7 s; everything else in the
   minute before answered in 0.01 to 0.3 s. `hostio`: from 08:37:28Z
   HOST_A's root disk (no test load) and HOST_B's root and data disks
   slowed together (await 2 ms → 70 to 430 ms; HOST_B's data disk from
   about 700 to 30 to 100 writes/s) to 08:38:49Z; HOST_C barely. Two
   earlier slow intervals in the run (06:49:03–06:49:23Z,
   07:23:42–07:23:55Z) stopped nothing. D19's start avoids the stall near
   06:37Z only, as the plan states.
3. **The rate (R3), an observation:** the fills ran at about 53 PUTs/s
   (stage 3: 1,901 s; stage 4: 1,885 s), not the step's 100/s; the
   deletes at about 80/s. The load waited 0.4 s in all on the rate in
   stage 3 and nothing on concurrency or refusals; HOST_B's CPUs were
   51 to 70 % idle, its data disk 59 % (stage 3) and 94 % (stage 4)
   busy. The limit is not established (M4 not measured).
4. LM1's run directory on HOST_B is kept; it is removed only after asking.
   Next per r110-l-plan.md §4: LM2 only after an LM1 not Complete, its
   approval naming LM1; LCAP1 only after an LM Complete. Nothing is run
   before the user decides.

### 2026-12-28, L-T14: the load's ledger by group commit (no run)

The user's decision of 2026-12-28 after LM1 (above): fix the ledger
before LM2. LM1's fills ran at about 53/s against the step's 100/s: the
load's ledger wrote, flushed and fsynced each record under one lock, so
the 32 workers' fsyncs ran one at a time (two per operation). Each
operation waited a median 0.19 s for its intent (p99 0.3 s; the request
0.034 s; at stage 6's 5/s, 0.002 s). A simulation with LM1's fsync
(9.4 ms, the request 34 ms, 32 workers) gives 44 ops/s before, 402 after.

1. **The change** (`ledger.Ledger.write`): each line written and flushed
   in order under the lock, as before (the file ends at a line's end when
   the lock is free, as the verification's size read needs); the fsync
   shared: one writer at a time syncs, outside the lock, every line
   flushed before it began, and the others wait for a sync that covers
   theirs. A write still returns only once its line is fsynced; a failed
   sync or write fails every waiting and later write, and a write whose
   line was made durable while the ledger failed fails too (never a
   success after a failure); `close` waits for a sync in progress. A
   killed process still leaves at most its last line torn; a crash of the
   host or VM may lose the lines flushed but not yet synced (up to one per
   writer), read as a clean prefix (module docstring).
2. **No other change:** no judging rule, value, gate row or record of any
   campaign; the records and their order as before. The tools' tree
   changes for every campaign; r110-l's pin moves from `636b2e80` with a
   `pin_changes` entry naming this record (the product and D20's binary
   unchanged).
3. **Tests** (`tests/test_load.py` `GroupCommit`): every write durable
   before it returns, with 32 writers sharing syncs; one sync covering all
   31 lines flushed during the first; one writer syncing each line; a
   failed sync failing its writers and every later write; no success after
   a failure during a sync; `close` waiting for the sync. Mutation entries
   "L-T14: …" (8); every `ledger.py` entry (36) killed; the full suite
   passes but the two known macOS-only `FinalStops` tests.
4. **Reviewed independently once:** no blocking finding (the
   condition/lock handling, the fsync outside the lock, the
   verification's size read and the record order sound; nothing else in
   the load serializes each operation below 100/s at 32 workers). The
   should-fix findings addressed (no success after a failure; `close`'s
   wait tested; the crash behaviour stated) and two NITs (the line built
   outside the lock; a redundant wake-up removed).

### 2026-12-28, r110-l: before LM2 (record only)

No run, no preflight; only the operator's own area on HOST_C touched.

1. **Tools pinned again:** main `a6940c7b` (#268, L-T14, CI passing),
   `tools_sha256`
   `3caf90afbe3b93b49d9381ffa848d7f37b4e64b01c49d719ebfbe083d1109b0d`,
   from a `git archive` of the commit in HOST_C's
   `~/r110-dev/r110-l-operator/tools-a6940c7b`, checked by the wrapper
   `run-driver-a6940c7b.sh` (LM1's, with the commit and pin changed). The
   old pin `7ed01e63…` stays for LM1's record.
2. **LM2** `r110-l-lm2-20261227T170603Z`: LM1's configuration with its
   run ID and paths only (sha256 `86bb2ef0…6690`); `check` passed on
   HOST_C. The approval (slot 2, anchor seq 4 `2f83fca3…d84f`, LM1's
   verdict; window 2026-12-29 06:00Z to 2026-12-30 06:00Z; sha256
   `4ed8a014…3457`) names LM1 in its `rerun` (cause: the probe's stop
   during the shared storage's stall, the fills at about 53/s; change:
   L-T14 only; hypothesis: the fills at 100/s, M4 measured, a stall can
   still stop the run) and the tools' change in `pin_changes` (from
   `7ed01e63…`, this section's L-T14 record). LM1's evidence holds the
   same rerun record (`rerun-record.json`, sha256 `e434eed9…a985`), as
   r110-c6 CAP1's did for CAP2. The approval checked offline by the
   driver's function (inside and outside its window) and against the
   ledger by the claim's own checks without writing it (anchor, slot 2,
   the rerun record, the pin change; refused without `pin_changes`).
   Written by the coordinator under the plan's approval, not a per-run
   approval: the user confirms again before LM2's preflight and run.

### 2026-12-28, r110-l: the check before LCAP1 read on LM1's evidence; the operator's row (diagnostic, record only)

Offline, read only on HOST_C (LM1's evidence, tools `a6940c7b`); no run,
no decision. LM1 is Incomplete, so this is no check: it reads LM1 as if
Complete, its span to the drain's end (2.37 h; no stage 7), against a
trial LCAP1 configuration (L's values at LM1's R_b, `fdb_max_logs` 4 GiB,
the FoundationDB directory cap 6 GiB).

1. **The rows:** R_b 1,023,352 (in L's band); rows 6, T, 7, B3, E, C and 10
   (about 4.7 GB against about 5.3 GB) pass; M4, 11 and 12 not evaluable
   (LM1's rate, no stage 7); **OP fails: 5.82 GB against 2.5 GiB**, LM1's
   462 MB times 12.6 (L's 3.48 × 10⁶ planned attempts over LM1's
   276,057).
2. **The recorded figure counts the driver twice:** `operator_memory` adds
   `RUSAGE_CHILDREN`'s peak (215 MB) to the driver's own (247 MB). On
   Linux a child's peak includes the parent's pages at its fork, so every
   `ssh` the driver starts counts the driver's size then (on HOST_C: a
   300 MB process starting `true` gives a 311 MB children's peak). The
   driver's own peak alone, scaled the same, is 3.11 GB: still above.
3. **What grows, measured at L's sizes** (LM1's records repeated in memory,
   nothing written): imports 14–29 MB; the samples as the driver keeps them
   for 20 h (110,050) about 760 MB; the ledger as `ledger.Records` for L's
   attempts (6.95 × 10⁶ lines) about 285 MB; one pass over it (count,
   acknowledged) to a peak of 1.29 GB. At LM1's sizes the same parts are
   about 160 MB of the driver's 247 MB; the judge at L and the rest were
   not measured. This is near the 1.3 GB the 2.5 GiB limit was set on
   (2026-12-26 entry); the row's form scales the whole peak, its fixed part
   included, by the attempts.
4. **Open, for the maintainer:** the row and its 2.5 GiB were fixed before
   LM and are not changed after it by the plan; as written, a Complete LM2
   would end the campaign at this row. Nothing is changed by this record;
   LM2's preparation (above) stands.
