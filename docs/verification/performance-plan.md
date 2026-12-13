# Representative-workload performance plan (not run)

Status: **plan for approval; not run, no host contacted for it**
(written 2026-12-13 against main `29d96663`). It proposes one bounded
measurement campaign of the current code under a set of workloads that
together cover the paths the product distinguishes, with baselines taken
from the existing reports and a fixed rule for reporting regressions. It
implies no host time, binary or load until the maintainer approves it
(§10). It is separate from R-110 and judges nothing of it (§9).

Labels as in [phase-4.0](phase-4.0-scalability.md) §1: every figure
below is **measured** (with its report), **E** (an estimate with its
basis) or **unmeasured**. **P** marks a proposed value.

## 1. What "representative" means here

The product has no declared target workload and no performance targets:
[RFC-001](../rfcs/RFC-001-architecture-overview.md) §3 lists performance
targets as a non-goal, and its R10 says nothing about workload is
hard-coded. The repository holds no trace of a user's workload. So this
plan does **not** claim to represent any deployment. "Representative"
means, here, **covering every path the code treats differently, at the
sizes, mixes and concurrencies the earlier reports exercised**, so that a
change on any path shows:

| Dimension | Classes and why | Source |
| --- | --- | --- |
| Object size | **below 64 KiB**: replicated three times (`--small-threshold` default 64 KiB); **64 KiB–4 MiB**: one erasure-coded 2+1 chunk; **above 4 MiB**: several chunks (`--chunk-bytes` default 4 MiB); **multipart** uploads | `ProfileArgs`, `crates/cli/src/main.rs`; RFC-009 §6.19, §6.20 |
| Sizes measured before | 1 KiB, 4 KiB, 64 KiB, 1 MiB, 16 MiB; multipart 20 MiB in four 5 MiB parts and 24 MiB | phase-4.0 §5–§7, §9b; [performance-regression](performance-regression.md) |
| Operations | GET, HEAD, PUT (fresh keys and overwrite), DELETE, ListObjectsV2 pages, multipart | phase-4.0 §2 (`arcabench` workloads) |
| Mixes | E10's: 16–256 KiB objects, 60 % reads (a fifth of them HEAD), 5 % deletes, 1 % listings, zipf keys, 64 connections; E13's: 50 % GET and 50 % PUT over hot keys | phase-4.0 §9b, §11 |
| Hot keys | 64 writers on one key, and on 16 keys, through four gateways (the commit queue, ADR-0041) | [0.2.0 hot-key results](0.2.0-hot-key-results.md) §1 |
| Concurrency | 1, 8 and 32 connections per gateway: below the GET p99 knee, which lies between 32 (24 ms) and 128 (66 ms) | phase-4.0 §6 |
| Access records | on by default; recording off where tiering is disabled (ADR-0035 option A) | [ADR-0034's report](phase-4.1-adr34.md) §6; [ADR-0035's report](phase-4.1-adr35.md) §6 |
| Background work | scrub at its default budget next to client I/O | performance-regression.md, Phase 3.2 |
| Gateways | one, and two on separate hosts | ADR-0035's report §6.2; [phase-4 roadmap](../roadmap/phase-4.md) item 7 |

## 2. Workloads, metrics and baselines

Metrics for every sample, as phase-4.0 §2 records them: operations/s
(and MiB/s), p50 / p95 / p99 / max latency, errors by HTTP class,
retries and rejected operations, CPU per role (CPU s per 1,000 requests
or per GiB), RSS per role, FoundationDB transactions, commits and reads
per request, disk utilisation, and the generator's own CPU (validity
rule 2).

The baselines below are the latest figures of the repository for each
workload. They come from **other binaries and other states of the
environment**, including before the virtualisation host's BIOS update of
2026-12-09 ([r110-next-plan.md](r110-next-plan.md) §15 "after CAP2"
item 3), so they are **reference values, never pass/fail thresholds**
(§6).

| # | Workload | Baseline (median, range) | Binary / source |
| --- | --- | --- | --- |
| W1 | GET 4 KiB, 10⁵ objects, uniform, c32, 1 gateway | 3,440 ops/s; p50 8.4, p95 15.4, p99 18.1 ms (access records on); `off` 3,990; with tiering disabled 3,958 (3,946–3,969), p99 11.6 ms | ADR-0034 §6.1 (quiet); ADR-0035 §6.2 |
| W2 | GET 64 KiB, 10⁴ objects, c32 | 2,739 ops/s; p99 19.4 ms | ADR-0034 §6.1 |
| W3 | HEAD 4 KiB, c32 | 6,692 ops/s; p99 6.8 ms | ADR-0034 §6.1 |
| W4 | PUT 4 KiB, fresh keys, 1 gateway, 64 connections (also c1, c8, c32, no baseline) | 1,017 (739–1,031) ops/s at c64 | phase-4.0 §5 (E4b) |
| W5 | GET and PUT 64 KiB at c1 / c8 / c32 | GET 256 / 1,241 / 2,115 ops/s (p99 6.9 / 10.8 / 24.3 ms); PUT 83 / 343 / 541 ops/s (p99 17.0 / 114 / 183 ms) | phase-4.0 §6 (E6) |
| W6 | GET and PUT 1 MiB, 64 connections (also c8, c32, no baseline); key space 2,000 objects, as E4b | GET 701 (699–708) MiB/s; PUT 142 (123–233) MiB/s, admission-limited: not a capacity figure | phase-4.0 §5 |
| W7 | Regression check (`regress.sh lab-2host`: 96 × 16 MiB, c4, durable and unprotected cache, three repetitions) | PUT 340 MiB/s; warm GET 695 MiB/s, p50 / p95 / p99 78 / 94 / 100 ms; CPU 4.64 / 2.19 s/GiB; RSS 110 MiB; hit ratio 0.93; multipart PUT 201, multipart GET 688 MiB/s | `benchmarks/baselines/lab-2host.json`; RFC-009 §6.19; performance-regression.md |
| W8 | ListObjectsV2, pages of 1,000 keys, at 10⁵ objects | 5–7 ms per page (6.3 at 10⁵) | phase-4.0 §7 |
| W9 | DELETE of fresh 1 KiB keys, c32 | 2,550 (2,446–2,674) ops/s at 10⁵ | phase-4.0 §7 (E7c) |
| W10 | Multipart 20 MiB (four 5 MiB parts), 8 at a time | 10.5 (10.3–11.1) uploads/s, 210 MiB/s | phase-4.0 §9b (E13) |
| W11a | Mix E10 (without its faults), 20,000 objects, 240 s | **no throughput baseline**: E10's summary (`benchmarks/linux/results/phase40/e10-x-mixed.json`) was measured with a node and the controller killed, so it is not a throughput reference; the first run sets it | phase-4.0 §11 |
| W11b | Mix E13: 50 % GET, 50 % PUT, hot keys, 4 KiB, 64 connections | 758 GETs/s + 758 PUTs/s | phase-4.0 §9b |
| W12 | Hot key through four gateways (`contend`, 64 writers): one key `unv`, `ver`, and 16 keys `unv16` | `unv` 111.7 acknowledged PUT/s, SlowDown 0.5 %; `ver` 99.5, 2.6 %; `unv16` 517.0, p99 534 ms (queue on) | hot-key results §6 (one binary, main `d7df1106`) |
| W13 | GET 4 KiB, two gateways on two hosts, c32 each, tiering disabled | 4,209 (4,150–4,248) ops/s; p99 24.3 ms | ADR-0035 §6.2 |
| W14 | GET and PUT while the scrub runs at its default budget, against scrub off | Phase 3.2: warm GET 671 → 675 MiB/s, p99 114 → 111 ms (8 MiB pages) | performance-regression.md, Phase 3.2 |

Data sets are populated once per cluster and verified before the first
sample (phase-4.0 §2 integrity model); write samples write fresh keys and
delete them afterwards (validity rule 8).

**Profiles, pinned per workload to its baseline's source.** The earlier
campaigns ran different storage profiles, and a ratio to a baseline means
something only on the same one. Small objects are replicated when
`size < threshold` (`crates/common/src/ec_profile.rs`), so with the
64 KiB default a 4 KiB or 1 KiB object is replicated three times and a
64 KiB object is coded.

| Profile | `--small-threshold` | `--reclaim-retention-secs` | Admission horizon | Controller during samples | Source | Workloads |
| --- | --- | --- | --- | --- | --- | --- |
| **A** (E4b, E4c, E6) | 0: 2+1 coded for every size (`bench-cluster.sh` default `SMALL=0`) | 0 | E4b the default 3,600 s; E4c and E6 60 s | running | phase-4.0 §3, §5, §6 | W4 (E4b's horizon), W5, W6 (60 s) |
| **B** (E7, E7c; the retained cluster of ADR-0033 §3 and ADR-0034 §6) | 64 KiB (1 KiB and 4 KiB replicated, 64 KiB coded) | 600 s | 300 s | W1–W3: stopped (ADR-0034 §6.2); W8, W9: running (E7) | phase-4.0 §7; ADR-0033 §3; ADR-0034 §4, §6 | W1, W2, W3, W8, W9 |
| `two-host.sh`'s | as `regress.sh` sets it (2+1, 4 MiB chunks, 16 MiB objects) | as set there | as set there | running | performance-regression.md | W7 |
| `hot-key-ab.py`'s | 64 KiB (`--small-threshold 65536`, 4 MiB chunks) | as set there | as set there | running | hot-key results §1 | W12 |
| not stated in the source | — | — | — | W13: background passes every 7,200 s (ADR-0035 §6.1) | E9's layout (E10, E13) and ADR-0035 §6's cluster do not state the threshold or the retention | W10, W11a, W11b, W13; W14 (16 MiB objects: the threshold does not apply) |

For the last row the plan uses profile B's values (the CLI's default
threshold, run 3's retention) and reports the ratio to those baselines
with "profile not stated in the source". A workload is never run on
another profile than its row.

## 3. Hosts and roles

Constraints, as for R-110 ([L design](r110-l-design.md) §3): three VMs
of 4 CPUs and about 7.5 GB, no swap, on **one virtualisation host**; the
system FoundationDB on HOST_A and HOST_B read with `status minimal` only;
each data mount 33.5 GB with about 30.6 / 30.0 / 31.8 GB free on
2026-12-13 (re-read at each preflight); the free-space stop max(10 GiB,
20 %) on every written file system and 7 % on `/` where a system
FoundationDB runs (r110-next-plan.md §9); memory ≥ 1 GiB and root
≥ 3 GiB on every host.

**No session while an R-110 run holds the hosts.** The hosts carry one
load at a time (r110-next-plan.md §8). r110-c5 is closed
(r110-next-plan.md §15 "2026-12-13, r110-c5: M1 and CAP1 Complete; S's
stage 4 cannot judge C1 at 1 KiB; r110-c5 closed (R-110 unresolved)");
the runs, run directories, binaries, ledgers and evidence of every R-110
campaign are never read, written or used by this plan.

Layouts (P), each the one an earlier baseline was measured on, so that
the reference values stay comparable in shape:

| Layout | HOST_A | HOST_B | HOST_C | Used by |
| --- | --- | --- | --- | --- |
| **P1** (phase-4.0 E4b/E6) | private FoundationDB (own port and directories on the data mount), controller, generator | four storage nodes, one gateway | operator, watchdog; the second generator for rule 2 | W1–W6, W8–W11, W14 |
| **P2** (`two-host.sh`, label `lab-2host`) | as `regress.sh` sets it | as `regress.sh` sets it | operator | W7 |
| **P3** (hot-key results §1) | private FoundationDB, controller | four storage nodes, four gateways | `contend` | W12 |
| **P4** (ADR-0035 §6.1) | private FoundationDB, generator | four storage nodes, gateway 0 | gateway 1 | W13 |

Tools: `benchmarks/linux/bench-cluster.sh` (P1, P4: `GW_HOSTS`, `HOST_C`
for a gateway-only host, `quiesce`, `GW_BIN` / `CTL_BIN` for the two
arms), `regress.sh` with `compare.py` (P2),
`benchmarks/linux/hot-key-ab.py` (P3), `arcabench` and
`summarize_bench.py`; `watchdog.sh` on the operator. No new tool is
needed except a driver for the order of §7 (a list of the commands with
launch markers for every command that must not run twice, the fix
phase-4.0 §16 records for a retried ssh).

Capacity (E): node allotments 4 × 3 GiB on HOST_B (12.9 GB of its
19.26 GB above the floor). With the default 1 GiB segment the reserve is
a quarter of a 3 GiB allotment (`Reserve::default_for`,
`crates/storage-node/src/capacity.rs`; retest plan §5 for the default),
so about 9.7 GB is usable over the four nodes. Data sets are sized to
about half of it so that no sample meets admission (phase-4.0 §3 and §6
lost the PUT samples at c512 and c1024 to a full test cluster). One
profile's cluster exists at a time, and its data sets are populated and
removed per stage:

- **Profile B**: 10⁵ × 4 KiB, **replicated**: about 36 KiB of node
  capacity each (three records of a 4 KiB body with its header, each
  taking two 4 KiB blocks, plus three 4 KiB delete reserves; E from the
  rule phase-4.0 §7 measured as 24 KiB for 1 KiB objects), about 3.6 GB;
  10⁴ × 64 KiB, coded, about 1.2 GB with alignment and reserves (E),
  removed before W9; W9's fresh 1 KiB keys at most 2 × 10⁴ per sample
  (about 0.5 GB at 24 KiB each). Peak about 4.8 GB. With a 600 s
  retention, deleted keys hold their space for at least the grace and the
  retention (about 1,300 s, r110-next-plan.md §15 "CAP1" item 1), so
  quiescence before a sample waits that long after a delete pass.
- **Profile A**: 4 KiB **coded**, about 24 KiB each (three 2 KiB shards,
  each in one 4 KiB block, plus three delete reserves; E); W4's fresh keys
  deleted after each sample, retention 0. W6 on a key space of 2,000 ×
  1 MiB (about 3 GB of shards, E4b's count). E4b's 1 MiB PUT was
  admission-limited (phase-4.0 §3, §5); if W6's PUT is refused again its
  samples are reported as admission-limited, not as a throughput change.

The private FoundationDB at ≤ 2 × 10⁵ objects is well below 1 GB (0.98 GB
on disk at 10⁶ metadata-only, phase-4.0 §9).

## 4. Arms

- **Reference**: the published 0.2.1 archive, sha256
  `b5acf8eebb5358d4f0d0b404c572c735a77d92f31361c608fbdae322540a2429`
  ([0.2.1 readiness](../release/0.2.1-readiness.md)), verified on each
  host before use.
- **Candidate**: one main commit named in the approval, built in the
  plan's own work area with the pinned toolchain, release, `--locked`,
  `--features fdb`, with its sha256 recorded (as the hot-key campaign
  did, hot-key results §1). Not a release.

Both arms run the same `arcabench` (from the candidate's tree) on the
same cluster and data where the layout allows (`GW_BIN`, `CTL_BIN`), or
on fresh clusters in rotated order otherwise.

## 5. Validity

Phase-4.0 §1's rules, unchanged: no integrity violation (one stops the
campaign until explained); the generator not the limit (below 85 % of its
threads, and once per workload type two generator processes within
10 %); 10 s warm-up, a window of at least 30 s (60 s at c512 and above;
240 s for W11); errors below 1 % unless the sample is meant to show
them; no process restarted; FoundationDB available throughout; rotated
order, at least three valid samples per condition, medians with the
range; quiescence before every sample (rule 8). An invalid sample is
recorded with its reason and run again, within the session's budget.

## 6. Reporting rules

1. **A/B in one session is the only comparison that judges.** For each
   workload and concurrency: the candidate's median against the
   reference's, both from at least three valid rotated samples.
   - **Regression**: the ranges do not overlap **and** the candidate is
     worse by more than `compare.py`'s tolerance (throughput −15 %,
     latency +25 %, CPU and RSS +20 %, transaction rate ±30 %).
   - **Improvement**: the same, in the other direction.
   - Otherwise **within the spread**.
2. **W7** is also checked with `compare.py` against
   `lab-2host.json`, as performance-regression.md describes; a PUT-only
   flag is suspect until repeated (R-48: PUT tracks the shared virtual
   storage, which varied ±30 % between repetitions in Phase 3.3).
3. **Historical baselines** (§2) are reported as the ratio of the
   candidate's median to them, with both sources named, and never judged.
4. **A regression** is reported with what saturated first (phase-4.0 §1's
   list), the per-role CPU, and the FoundationDB counts per request; it
   is not a release blocker unless the maintainer makes it one (D3).
5. No figure is moved after it was seen; deviations go to a dated
   section of the results report.

## 7. Stages, duration and budget

E per sample: about 3 min (warm-up, window, quiescence and summary;
the earlier reports do not time a sample, so this is an estimate). E per
hot-key run: about 6 min (28 runs in 2 h 51 min, hot-key results §1).

| Stage | Content | Samples | E host time |
| --- | --- | --- | --- |
| Q0 | Approval; binaries built and verified; preflight of the three hosts (free space, memory, other work streams, system FoundationDB `status minimal`) | — | 0.5 h |
| Q1 | Environment floors, as phase-4.0 §1: sequential disk write and read, a 4 KiB `dsync` write, `iperf3` between hosts | — | 0.5 h |
| Q2 | W7, both arms, three repetitions each | 6 | 1–1.5 h |
| Q3 | W1 (c1, c8, c32), W2, W3, W4 (c1, c8, c32, c64), W5 (GET and PUT at c1, c8, c32), W6 (GET and PUT at c8, c32, c64), W8, W9, W10: 24 conditions × 2 arms × 3 rounds; c64 for W4 and W6 because their baselines were measured there | 144 | 7.5–9 h, in two sessions, on profile A then profile B |
| Q4 | W11a and W11b (2 × 2 × 3, 240 s windows) and W12 (3 cells × 2 arms × 3 runs) | 12 + 18 | 3 h |
| Q5 | W13 (one and two gateways, candidate only, 3 rounds each, two workloads) | 12 | 0.6 h |
| Q6 | W14 (scrub off / default, GET and PUT, candidate only, 3 rounds) | 12 | 0.6 h |
| **Total** | | | **about 14–16 h** |

P: **at most 18 h of host time, in at most four sessions of at most 6 h
each**, each with its own window and the hosts idle of any other work.
Q2 first: if the reference arm's W7 is outside `lab-2host.json`'s
tolerances, the environment has moved since the baseline and every
historical ratio of §6 item 3 is read with that note.

Evidence (E): per-run summaries and sanitized aggregates in
`benchmarks/linux/results/<campaign>/`, as phase-4.0 and the hot-key
campaign; raw sampler output and process logs kept by the operator (the
hot-key campaign's logs were 281 MB). Below 1 GB in all.

## 8. Out of scope

- Object counts above 2 × 10⁵ through S3 (10⁶ is R-110's L and Phase 4.2,
  [roadmap](../roadmap/phase-4.md#phase-42--scale-out-and-capacity-efficiency));
  capacity pressure and admission refusal (R-110).
- Physical disks, power loss, network impairment between hosts, WAN
  ([known limitations](../guide/known-limitations.md) "Not verified").
- Open-loop latency: `arcabench` is closed-loop (no coordinated-omission
  correction, phase-4.0 §2).
- FoundationDB with more than one process, TLS (measured in Phase 3.4),
  dedicated hosts per role (Phase 4.2).
- Cache tiers beyond W7's unprotected one; tiering moves; repair and
  rebalancing throughput; the 24 h soak; multi-tenant isolation.
- Any production-scale claim: these are three VMs on one virtualisation
  host.

## 9. Relation to R-110

Separate. This plan:

- verifies and judges nothing of R-110, and none of its figures is a
  value of an R-110 plan (r110-next-plan.md §6.3, §13.1: only a campaign's
  own M sets its values);
- never runs while an R-110 run or its window holds the hosts, and never
  touches an R-110 cluster, run ID, ledger, configuration or evidence;
- may inform the [L design](r110-l-design.md)'s estimates (for example
  the rate the hosts sustain for 1 KiB requests), only as **E** values
  that L's own pre-measurement replaces.

## 10. What the maintainer approves

1. The workloads of §2 and the layouts of §3.
2. The arms of §4: the published 0.2.1 archive and one named main commit.
3. The validity rules of §5 and the reporting rules of §6.
4. The budget of §7: at most 18 h of host time in at most four sessions,
   each with its own window outside any R-110 window.
5. Decisions:
   - **D1** whether W12 (four gateways on HOST_B, `contend` on HOST_C)
     and W13 (a gateway on HOST_C) are in scope, since they place test
     processes on the operator host (recommended: yes, as the hot-key and
     ADR-0035 campaigns did);
   - **D2** whether W11a's first run sets a recorded baseline
     (recommended: yes, added to `benchmarks/baselines/` under a new
     label);
   - **D3** whether a regression under §6 blocks a release (recommended:
     reported, not blocking, as performance-regression.md has handled
     environment-driven flags).
