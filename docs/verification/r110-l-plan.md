# R-110 L (10⁶ objects): plan for approval (draft, not run)

Status: **draft for the maintainer's approval; not approved, not run, no
host contacted for it** (written 2026-12-25 against main `3689d55a`). It
turns [r110-l-design.md](r110-l-design.md) (as revised in its §0) into a
plan, with the maintainer's decisions of 2026-12-25 (§2). Nothing here
moves a value of r110-next-plan.md or of an earlier campaign. After
approval this file changes only by dated records in r110-next-plan.md §15,
never by moving a value after a result was seen.

Conventions as in r110-next-plan.md: **E** an estimate with its source and
the measurement that replaces it, **P** a proposed value that binds once
this plan is approved.

## 1. What L verifies, and what it does not

As r110-l-design.md §1: if L1 Passes, C1a to C5 (plan version 3 with the
0.2.0 amendments and r110-c6's rules) hold at **about 10⁶ objects at the
refusal**, with about 10⁶ records and their delete reserve (about 4 GB) on
each of node0 and node1, the reclaim and the reconcile cycle at that scale
under client load, and C5 over every key. It does not verify a real full
file system, physical devices, an independent host failure (the three VMs
share one virtualisation host), more than one FoundationDB process,
10⁷ objects, the default 24 h retention, or a 24 h soak.

A Passed L1 lets R-110 be **reconsidered** with these limits stated; it
does not by itself close R-110 (r110-next-plan.md §2, §12). R-110 stays
open (Medium) until then.

## 2. Decisions

Decided by the maintainer on 2026-12-25 (the design's recommendations):

| # | Decision | Decided |
| --- | --- | --- |
| D1 | placement and layout | **O1**: S's layout and placement, every test process on HOST_B, the operator on HOST_C, nothing on HOST_A; **O2** only by a plan change after LM (r110-l-design.md §0.7) |
| D2 | what "10⁶" means | 10⁶ objects at the refusal, about 10⁶ records on node0 and node1 |
| D3 | rate and window | 100 requests/s in one window of at most 24 h, conditional on LM's M4 |
| D4 | an L CAP before L1 | kept (LCAP1) |
| D5 | churn | S's, 5 PUT + 5 DELETE per second |
| D6 | the operator's place | HOST_C |
| D7 | failure domain | `node`, as S |
| D8 | the reconcile cycle | recorded, not judged |
| D9 | the GC snapshot cap | kept (10,000); revisited only after LM |
| D10 | budget | at most **four counted runs**, about 58 h of host time |
| D11 | C4's and C2's limits at 8 GiB | **S's absolute limits in bytes** (C4: 10.7 MB/h and 107 MB per node; C2's reclaimable bound at S's scale): nothing loosened |
| D12 | D1's counting | superseded by the refusal-first order (r110-l-design.md §0.5) |
| D13 (L) | stage 4 and D1 | r110-c6's refusal-first order with **D1 = 3/80 R_b** (one reclaim pass covers about 20 % of D1, S's share) |
| D19 | the shared storage (R14) | **a fixed start**: LCAP1 and L1 start between 06:45Z and 10:00Z, so that the run, its drain and its collection end before the next daily stall near 06:37Z; C3b unchanged, the other stalls recorded by `hostio` (evidence only, as r110-c7's D17a); a run that fails on a stall fails |

Open, for the approval of this plan:

- **D20, the candidate**: P **the published v0.4.0 archive**, the binary
  r110-c7 S1 Passed on (sha256
  `8677a633102f3b453baf6c781217460626df2740fb10001adf0268ad1bdbd312`), so
  that L changes only the scale and the rate. Another binary needs its own
  M at S's scale first (a new candidate restarts from M, r110-c7-plan.md
  D17c).

## 3. Values

At the planning R_b (E; LM's derivation replaces it): an 8 GiB allotment
per node, R_b ≈ (8,589,934,592 − 205,520,896) / 8,192.4096 ≈ **1,023,400**
(r110-l-design.md §4.1; the formula gave S's R_b within 0.1 %).

| Value | Formula | L (E) |
| --- | --- | --- |
| L0 | 3/5 R_b | 614,000 |
| D1 | **3/80 R_b** | 38,400 deletes (115,100 records) |
| C1a's 10 % | 0.1 × 3 × D1 | 11,500 records |
| stage 4 maximum | 3/5 R_b | 614,000 |
| L1 | 3/10 R_b | 307,000 |
| live set | 2 × L0 | 1,228,000 |
| stage 5's baseline deletes | L0 − L1 − D1 | 268,700, plus the fill's keys |
| ceilings | the fractions at R_b 1.1 × 10⁶ | L0 660,000, D1 41,250, L1 330,000, live set 1,320,000 |
| re-approval band for LM's R_b | | [0.85 × 10⁶, 1.1 × 10⁶] |

Load limits (P, r110-l-design.md §5.2): 100 requests/s, burst 25,
concurrency 32 (one for the baseline probe); retries as S; planned attempts
about 3.4 × 10⁶ (E, recomputed by L-T6's attempt model), HTTP attempts at
most 3.9 × 10⁶; logical bytes at most 2 GiB; one load process on HOST_B
with the one gateway as its endpoint. The step rates (S: D1 and stage 5 at
20/s, the fill at 10/s) scale with the bucket (P: D1 and stage 5 at
100/s, the fill at 50/s).

What these values need of the reclaim (r110-l-design.md §0.5, at 3/80):
the LCAP's row 13 about 100 records/s (115,100 records within 1,125 s of
the first eligibility), row 14 about 54–56/s, C1a's margin about 1.9–2.4
passes; the measured range under pressure is 107–213/s.

## 4. Runs, order and purpose

At most **four counted runs**, each counted from its first host contact, no
slot returned or reallocated, no rerun under another name (as r110-c5 §4).
Campaign `r110-l`, run IDs `r110-l-<lm1|lm2|lcap1|l1>-<UTC time>`, its own
ledger, evidence root and approvals on HOST_C.

| Run | When | Scale | Purpose | Maximum |
| --- | --- | --- | --- | --- |
| **LM1** | first | at most 2 × 10⁵ objects, points at about 0, 10⁵ and 2 × 10⁵ on a quiet GC snapshot, at 100/s | R_b at 8 GiB; M1–M9 at L's placement and rate: memory per process (M3) at two points, the rate held at 100/s near the passes (M4), pass times (M5), the scrub (M6), the FoundationDB's size and trace rate (M7), the directories (M8), evidence per attempt (M9) | 6 h |
| LM2 | only after an LM1 not Complete | as LM1 | as LM1; its approval names LM1 | 6 h |
| **LCAP1** | only after a Complete LM | L's stages and values | the reclaim's capacity at L's cohorts (P1R, P2, P3) under the cohort accounting, never judged; row 13a | 20 h |
| **L1** | only after a Complete LM and a Complete LCAP with the gate after them `MET`, computed again at its claim | L | judged | 20 h |

- There is no LCAP2 (D10): an LCAP1 not Complete, or with any gate row not
  met, ends the campaign, and its record says what was learned.
- LM's runs also start within D19's hours, so that none crosses 06:37Z.

## 5. The gate after LM and LCAP1

S's gate (r110-next-plan.md §6.4, as amended in §15 through r110-c7) with
L's values, every row computed from LM's and LCAP1's evidence; anything
unknown is not met; no row is changed after LM:

- **row 6**: the private FoundationDB (data at R_b × 1.5 and its traces to
  the run's end) within 6 GiB and L1's FoundationDB directory cap;
- **row 7**: the test directories on HOST_B (four nodes at 8 GiB, row 6,
  the load's files) within HOST_B's space above its floor and L1's cap;
- **row 10**: HOST_B's memory at R_b within its available memory less
  2 GiB. **P, a new formula decided here, before LM**: each process's peak
  extrapolated along the line through LM's two later points (10⁵ and
  2 × 10⁵), not from zero, FoundationDB with its whole cache, the maximum
  with LCAP1's measured peaks, plus 256 MiB for the processes not
  sampled. On r110-c7's two points this gives about 4.0–5.1 GB against
  about 5.44 GB (r110-l-design.md §0.4); the gate decides;
- **rows 11 and 12**: the run within 20 h and stage 7 within its maximum
  at LM's and LCAP1's rates; the whole window (run, drain, collection)
  within D19's hours;
- **rows 13, 13a, 14** from LCAP1's P1R, the churn sustained, B1–B3 and
  the evidence's size within its cap.

## 6. Placement, limits and stop rules (O1)

- **HOST_B**: four nodes (8 GiB allotments), the private FoundationDB
  (`--memory` 3 GiB, its trace limit from LM's M7, P at most 6 GiB with
  the data within row 6), the controller, the gateway, the load, the
  sampler, the guard and the sentinel; data on `/mnt/arca-fdb`. Its
  system FoundationDB is read with `status minimal` only, and `/` keeps
  the 7 % stop and 10 % preflight rules.
- **HOST_C**: the driver, the watchdog and the evidence (root file system).
  **HOST_A**: `hostio` only (r110-c7's D16a).
- Stop rules as S's (r110-next-plan.md §9, §10), with L's values: the
  generator's limits of §3; free-space floors max(10 GiB, 20 %) on every
  written file system (22.76 GB on the 113.8 GB data mounts); memory at
  least 1 GiB on every host; the FoundationDB directory cap 6 GiB; the
  test-directory cap on HOST_B 42 GiB (the rows of r110-l-design.md §4.4
  for O1, 45.09 GB); the run maximum 20 h and the stage maxima of
  r110-l-design.md §5.3, which after LM may only go down; the evidence cap
  10 GiB; any host's reboot ends the run.
- **The watchdog's load rule** (`max_load_per_cpu` 4.0) is kept; whether a
  stall of the shared storage raises the load average past it is read from
  r110-c7's evidence before LM, and LM records it at L's rate. A change of
  the rule is a plan change before LCAP1.

## 7. The tooling changes

Each its own reviewed PR with tests and mutation entries, none loosening a
check, merged and pinned before LM (r110-l-design.md §0.6, §9):

| # | Change |
| --- | --- |
| L-T1 | campaign `r110-l`: name, run IDs, ledger, the four slots of §4, and its place in every campaign-keyed rule (`C6_RULES`, `OBSERVED`, `STAGE4_ORDER`, `S_FRACTIONS_BY_CAMPAIGN` with D1 = 3/80, the closure, the collection minimums) |
| L-T4 | the load at L's rate, burst and concurrency, and without its quadratic scan of the live list (`load.py`) |
| L-T5 | the ledger never read whole: the load's verification, the driver's stage-4 reads (`remote.ledger_records`, `hold_ledger_complete`), the cohort accounting and the judge (streaming or indexed, bounded memory on HOST_B and HOST_C) |
| L-T6 | L's values from the approved configuration (fractions, ceilings, step rates, stage maxima, run maximum, caps, the FoundationDB's trace limit), refusing others; the attempt model at L |
| L-T8 | the gate after LM and LCAP1 with §5's rows, row 10's formula above |
| L-T9 | collection at L's sizes: log caps, total and deadline from LM's M9, within the 10 GiB evidence cap |
| L-T10 | the GC snapshot and backlog at L's sizes: bases on an untruncated snapshot; the backlog's 200,000 cap read as a lower bound |
| L-T13 | the judgement values at 8 GiB: `allotment_bytes` at 8 GiB with C4's and C2's limits pinned at S's bytes (D11); the judge refuses any other combination |

The offline stage-path tests are extended to L's values, including a
timeline shaped like r110-c7's S1 scaled to L. Host tests at smoke scale
only, in the tools' own areas.

## 8. Time, hosts and cost

| Run | Live run (E) | With preflight, collection, teardown |
| --- | --- | --- |
| LM1 | about 4–5 h | about 6 h |
| LCAP1 | about 15.5–17.5 h | about 18–19.5 h |
| L1 | about 15.5–17.5 h | about 18–19.5 h |
| **LM1 → LCAP1 → L1** | | **about 42–45 h**, in three windows, plus review between runs |
| at most four runs | | about 50 h (D10's 58 h is the bound) |

The stages as r110-l-design.md §5.3 with r110-c6's order (§0.7 there):
stage 4 about 3.2 h (the fill to the refusal at 50/s, D1 in about 385 s,
the quiet point within 3,000 s of D1's end). Evidence about 6–8 GB per
L-scale run, kept about twice on HOST_C (166 GB free on its root). No
cloud resource; host time only.

## 9. Before any host contact

1. This plan approved by the maintainer, with D20; the approval recorded
   in r110-next-plan.md §15.
2. Tooling L-T1, L-T4, L-T5, L-T6, L-T8, L-T9, L-T10 and L-T13 merged with
   CI passing, each reviewed independently; the tools pinned
   (`tools_sha256`) at a merged commit.
3. r110-c7's evidence read for the load average around its stalls (§6).
4. The candidate pinned by its sha256 and checked on HOST_B.
5. The campaign's ledger initialised on HOST_C; each run's configuration
   and approval written and checked offline; a preflight per run, each
   with the maintainer's go.

## 10. Risks and known limits

As r110-l-design.md §10 and §0, in particular:

- **HOST_B's memory** (R2): the margin on r110-c7's two points is
  0.3–1.4 GB; row 10 decides at LM. If it is short, O2 needs a plan change
  with all of the design's cross-host tooling (the cohort bound's revision
  and the multi-gateway refusal-first above all), or L does not run on
  these hosts.
- **The rate** (R3): 100/s with every process on four CPUs is unmeasured;
  LM's M4 decides it.
- **The reclaim** (R4): row 13 needs about 100 records/s at 3/80, inside
  the measured range; LCAP1 measures it, and C1b is never changed.
- **The shared storage** (R14): D19's start avoids the daily stall only;
  r110-c7 S1 saw five others in 7.5 h at 20/s. A stall in stage 6 can fail
  L1 with nothing wrong in the product; a stall that stops the run through
  the watchdog ends it Incomplete or Inconclusive.
- **One virtualisation host** (R1): no outage since about 2026-12-09; one
  outage in a 20 h run ends it, its slot used.
