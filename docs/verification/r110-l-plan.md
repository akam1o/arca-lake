# R-110 L (10⁶ objects): plan (approved, not run)

Status: **approved by the maintainer on 2026-12-25** with D20 (the v0.4.0
archive), D19's hours and every P value as written (this text as merged
in #253; r110-next-plan.md §15 "2026-12-25, L approved"). Not run; no
host contacted for it. Written 2026-12-25 against main `3689d55a`. It
turns [r110-l-design.md](r110-l-design.md) (as revised in its §0) into a
plan, with the maintainer's decisions of 2026-12-25 (§2). Nothing here
moves a value of r110-next-plan.md or of an earlier campaign. After
approval this file changes only by dated records in r110-next-plan.md §15,
never by moving a value after a result was seen.

Conventions as in r110-next-plan.md: **E** an estimate with its source and
the measurement that replaces it, **P** a proposed value that binds once
this plan is approved. Decision D1 (placement) and stage 4's D1 (the
identified deletes) share a name; the text says "stage 4's D1" where they
could be confused.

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

Decided by the maintainer on 2026-12-25 (r110-l-design.md §0.7):

| # | Decision | Decided |
| --- | --- | --- |
| D1 | placement and layout | **O1**: S's layout and placement, every test process on HOST_B, the operator on HOST_C, nothing of the test on HOST_A; **O2** only by a plan change after LM (r110-l-design.md §0.7) |
| D2 | what "10⁶" means | 10⁶ objects at the refusal, about 10⁶ records on node0 and node1 |
| D3 | rate and window | 100 requests/s in one window of at most 24 h, conditional on LM's M4 |
| D4 | an L CAP before L1 | kept (LCAP1) |
| D5 | churn | S's, 5 PUT + 5 DELETE per second |
| D8 | the reconcile cycle | recorded, not judged |
| D9 | the GC snapshot cap | kept (10,000). Raising it is a product change, so a new binary, which restarts from M (D20); four runs cannot hold that, so it would need a new plan |
| D10 | budget | at most **four counted runs**, about 58 h of host time |
| D11 | C4's and C2's limits at 8 GiB | **S's absolute limits in bytes** (C4: 10.7 MB/h and 107 MB per node; C2's reclaimable bound at S's scale): nothing loosened |
| D13 (L) | stage 4 and its D1 | r110-c6's refusal-first order with **stage 4's D1 = 3/80 R_b** (one reclaim pass covers about 20 % of D1, S's share), chosen from the design's options |
| D19 | the shared storage (R14) | **a fixed start** just after the daily stall near 06:37Z, chosen from the design's options; C3b unchanged, the other stalls recorded by `hostio` (evidence only, as r110-c7's D17a); a run that fails on a stall fails |

The plan's reading of D3 (P): LM's M4 is a row of the pre-LCAP1 check
(§5), the rate held at 100/s within the bucket's limits; if it is not met,
the campaign stops there and goes back to the maintainer with the
design's three ways (a smaller L, a longer window under a new rule, or no
L on these hosts; r110-l-design.md §6).

Carried from the design, not asked: D6 (the operator on HOST_C), D7
(failure domain `node`, as S), D12 (superseded by the refusal-first
order, r110-l-design.md §0.5).

Open, for the approval of this plan:

- **D20, the candidate**: P **the published v0.4.0 archive**, the binary
  r110-c7 S1 Passed on (sha256
  `8677a633102f3b453baf6c781217460626df2740fb10001adf0268ad1bdbd312`), so
  that L changes only the scale and the rate. Another binary needs its own
  M at S's scale first (a new candidate restarts from M, r110-c7-plan.md
  D17c).
- **D19's hours**, P: LCAP1 and L1 start **between 06:45Z and 08:30Z**.
  The latest start is 06:30Z less the run maximum (20 h), the drain
  (0.5 h) and the collection's deadline (P 1.5 h, L-T9), so that even a
  run at its maximum ends before the next stall; the driver refuses a
  start after it (L-T6). The daily time rests on two observations
  (r110-c6 S1, 06:39–06:42Z on 2026-12-21; r110-c7 CAP1, 06:37Z and
  06:41Z on 2026-12-22). LM's runs start in the same hours.
- Every value marked P below, in particular row 10's formula (§5), the
  pre-LCAP1 check (§5), the test-directory cap (§6) and "no LCAP2" (§4).

## 3. Values

At the planning R_b (E; LM's derivation replaces it): an 8 GiB allotment
per node, R_b ≈ (8,589,934,592 − 205,520,896) / 8,192.4096 ≈ **1,023,400**
(r110-l-design.md §4.1; the formula gave S's R_b within 0.1 %).

| Value | Formula | L (E) |
| --- | --- | --- |
| L0 | 3/5 R_b | 614,000 |
| stage 4's D1 | **3/80 R_b** | 38,400 deletes (115,100 records) |
| C1a's 10 % | 0.1 × 3 × D1 | 11,500 records |
| stage 4 maximum | 3/5 R_b | 614,000 |
| the fill's keys | to the refusal, near 96 % of R_b | about 370,000–420,000 (E, as r110-c6 §3) |
| L1 | 3/10 R_b | 307,000 |
| live set | 2 × L0 | 1,228,000 |
| stage 5's deletes | L0 − L1 − D1, plus the fill's keys | 268,700 + the fill's: about 640,000–690,000 (1.9–2.1 × 10⁶ records) |
| ceilings | the fractions at R_b 1.1 × 10⁶ | L0 660,000, D1 41,250, stage 4 660,000, L1 330,000, live set 1,320,000 |
| re-approval band for LM's R_b | | [0.85 × 10⁶, 1.1 × 10⁶] |

Load limits (P, r110-l-design.md §5.2): 100 requests/s, burst 25,
concurrency 32 (one for the baseline probe); retries as S; planned attempts
about 3.46 × 10⁶ (E: 3.3 × R_b plus the fixed parts, recomputed by L-T6's
attempt model), HTTP attempts at most 3.9 × 10⁶; logical bytes at most
2 GiB; one load process on HOST_B with the one gateway as its endpoint.
Step rates (P; S: stage 4's D1 and stage 5 at 20/s, the fill at 10/s):
stage 4's D1 and stage 5 at 100/s, the fill at 50/s.

What these values need of the reclaim (E, r110-l-design.md §0.5, at
3/80): LCAP1's row 13 about 102 records/s (115,100 records within 1,125 s
of the first eligibility), row 14 about 55–57/s; one reclaim pass (about
20,900–27,000 records at 100/s) is 1.8–2.35 times C1a's 10 %. The measured
range under pressure is 107–213/s.

## 4. Runs, order and purpose

At most **four counted runs**, each counted from its first host contact, no
slot returned or reallocated, no rerun under another name (as r110-c5 §4).
Campaign `r110-l`, run IDs `r110-l-<lm1|lm2|lcap1|l1>-<UTC time>`, its own
ledger, evidence root and approvals on HOST_C.

| Run | When | Scale | Purpose | Maximum |
| --- | --- | --- | --- | --- |
| **LM1** | first | P: at most 2 × 10⁵ objects, live set at most 2 × 10⁵, at most 6 × 10⁵ attempts, at 100/s; points at about 0, 10⁵ and 2 × 10⁵ objects on a quiet GC snapshot | R_b at 8 GiB; M1–M9 at L's placement and rate: memory per process (M3) at the points, the rate held at 100/s near the passes (M4), pass times (M5), the scrub (M6), the FoundationDB's size and trace rate (M7), the directories (M8), evidence per attempt (M9), the operator's memory, the load average | P 6 h |
| LM2 | only after an LM1 not Complete | as LM1 | as LM1; its approval names LM1 | P 6 h |
| **LCAP1** | only after a Complete LM and the pre-LCAP1 check `MET` (§5) | L's stages and values | the reclaim's capacity at L's cohorts (P1R, P2, P3) under the cohort accounting, never judged; row 13a | 20 h |
| **L1** | only after a Complete LM and a Complete LCAP1 with the gate after them `MET`, computed again at its claim | L | judged | 20 h |

- **No LCAP2** (P, from D10's four slots). This is stricter than r110-c6
  §4, which allowed one CAP2 after a CAP1 that missed only row 13a (a row
  that depends on reclaim-pass timing): here an LCAP1 not Complete, or
  with any gate row not met, row 13a included, ends the campaign, and its
  record says what was learned. L-T1 therefore does not give `r110-l`
  r110-c6's CAP2 slot rule.
- LM runs with r110-c7's observation as it is (`hostio`, the FoundationDB
  at `--maxlogssize 2GiB`).

## 5. The gate

**Before LCAP1** (P, new): the rows LM alone can compute, each `MET` from
LM's evidence, with the formulas below and LM's terms only: M4 (100/s
held, D3), row 6, row 7 with B3, row
10, rows 11 and 12 at LM's rates, the operator's memory (§7, L-T5), the
trace limit (below) and the evidence's size within its cap (§6). Anything unknown is not met. It keeps a 20 h
L-scale run from starting on a host LM already shows short.

**After LCAP1** (before L1): S's gate (r110-next-plan.md §6.4, as amended
in §15 through r110-c7) with L's values, every row computed from LM's and
LCAP1's evidence; anything unknown is not met; no row is changed after
LM:

- **row 6**: ceil(1.5 × (the private FoundationDB's data at R_b + its
  traces to 20 h)), as S's form, within 6 GiB and L1's FoundationDB
  directory cap. P, decided now: if M7's trace rate does not fit the
  traces of the whole run with the data within that cap, the row is not
  met (no shorter trace limit is chosen after LM);
- **row 7 and B3**: the test directories on HOST_B (four nodes at 8 GiB,
  row 6, the load's files and the evidence) within HOST_B's space above
  its floor and L1's cap (§6);
- **row 10**: HOST_B's memory at R_b within its available memory less
  2 GiB. **P, a gate-row change less conservative than S's row 10, fixed
  before LM and never changed after.** S's row 10 takes each process
  linear from zero by its driver; at L, with a fixed baseline per process,
  that form overstates (about 6.6 GB on r110-c7 S1's peaks, and about
  5.4 GB for an LM at 2 × 10⁵ on the design's estimate, against about
  5.44 GB; r110-l-design.md §0.4). L's form: each process's
  peak along the line through LM's points at 10⁵ and 2 × 10⁵ objects,
  along its own axis (the nodes, the FoundationDB, the controller and the
  gateway by objects; the load by attempts), with a slope never below that
  of LM's segment from 0 to 10⁵; the FoundationDB with its whole cache,
  `--cache-memory 1GiB` pinned in the configuration (fdbserver's default
  is 2 GiB); plus 256 MiB for the processes not sampled; and the maximum
  with LCAP1's measured peaks at full scale, the backstop. On r110-c7's
  points this gives about 4.0–5.1 GB, with the load at 0.3 GB after L-T5;
- **rows 11 and 12**: the run within 20 h and stage 7 within its maximum
  at LM's and LCAP1's rates; the run's whole window (run, drain,
  collection) within D19's hours;
- **rows 13, 13a, 14** from LCAP1's P1R; the churn sustained; B1 and B2;
  the evidence's size within its cap.

## 6. Placement, limits and stop rules (O1)

- **HOST_B**: four nodes (8 GiB allotments), the private FoundationDB
  (`--memory 3GiB`, `--cache-memory 1GiB`, its trace limit per §5's row
  6), the controller, the gateway, the load, the sampler, the guard and
  the sentinel; data on `/mnt/arca-fdb`. Its system FoundationDB is read
  with `status minimal` only, and `/` keeps the 7 % stop and 10 % preflight
  rules.
- **HOST_C**: the driver, the watchdog and the evidence (root file system).
  **HOST_A**: `hostio` only (r110-c7's D16a).
- Stop rules as S's (r110-next-plan.md §9, §10), with L's values:
  - the generator's limits of §3;
  - free-space floors max(10 GiB, 20 %) on every written file system
    (22.76 GB on the 113.8 GB data mounts); memory at least 1 GiB on every
    host;
  - the FoundationDB directory cap 6 GiB;
  - **the test-directory cap on HOST_B, P 46 GiB** (49.4 GB): the four
    allotments (32 GiB), the FoundationDB's cap (6 GiB) and an extra of
    8 GiB for the load's files and the evidence (§8's 6–8 GB per run, B3),
    against 83.47 GB above the floor. Today the tools take 2 GiB of extra
    (`campaign.TEST_DIR_EXTRA`) and the driver's own check the allotments
    plus 3 GiB; both move with L-T6;
  - the run maximum 20 h and the stage maxima of r110-l-design.md §5.3,
    which after LM may only go down; **the evidence cap, P 16 GiB**: about
    8 GB of logs, ledger and samples (r110-l-design.md §8), the
    FoundationDB's traces up to their limit (about 5.5 GB at most, §0.4
    there) and `hostio`'s files (about 0.1 GB), checked before LCAP1 (§5);
    HOST_C keeps about twice that on its 166 GB root; any host's reboot
    ends the run.
- **The watchdog's load rule** (`max_load_per_cpu` 4.0) is kept. Whether a
  stall of the shared storage raises the load average past it is read
  from r110-c7's evidence before LM; any loosening is decided on that
  evidence before LM, never on LM's. After LM the rule may only be
  tightened.

## 7. The tooling changes

Each its own reviewed PR with tests and mutation entries, none loosening a
check, merged and pinned before LM (r110-l-design.md §0.6, §9):

| # | Change |
| --- | --- |
| L-T1 | campaign `r110-l`: name, run IDs, ledger, the four slots of §4 (no CAP2 rule), its place in every campaign-keyed rule (`STAGE4_ORDER`, `OBSERVED`, `S_FRACTIONS_BY_CAMPAIGN` with stage 4's D1 = 3/80, the cohort accounting, the closure, the collection minimums) and the pre-LCAP1 check of §5 in LCAP1's claim |
| L-T4 | the load at L's rate, burst and concurrency, and without its quadratic scan of the live list (`load.py`) |
| L-T5 | the ledger never read whole: the load's verification, the driver's stage-4 reads (`remote.ledger_records`, `hold_ledger_complete`), the cohort accounting, the judge and `derive-s`; P: the load at most 0.3 GB and the operator's processes at most 1 GiB, with tests that show the memory does not grow with the ledger's length, and LM checks it |
| L-T6 | L's values from the approved configuration, refusing others: the fractions, ceilings and `budget.CEILINGS` for `r110-l` (100/s, burst 25, concurrency 32, 3.9 × 10⁶ attempts, 2 GiB, live set 1.32 × 10⁶, 20 h), the step rates, the stage maxima, the 8 GiB allotment (today only 1 GiB or 768 MiB are accepted), `TEST_DIR_EXTRA` and the driver's directory check (§6), the FoundationDB's `--cache-memory` and trace limit (`FDB_MAX_LOGS`), D19's latest start; the attempt model at L |
| L-T8 | the gate before LCAP1 and after it with §5's rows: row 10's formula, row 6's form, row 7's 12 GiB and B3's limit at L, and the gate's S constants (`M_MAX_OBJECTS`, `M_MAX_LIVE`, `S_HOURS`) at L's |
| L-T9 | collection at L's sizes: log caps and total from LM's M9 (`MIN_LOG_TOTAL7` at L's), the deadline (`COLLECT_S7`) at most 1.5 h (P: if M9 needs more, the pre-LCAP1 check is not met), with `hostio`'s files (about 22 h on three hosts) and the FoundationDB's traces, within the evidence cap (§6) |
| L-T10 | the GC snapshot and backlog at L's sizes: bases on an untruncated snapshot; the backlog's 200,000 cap read as a lower bound |
| L-T13 | the judgement values at 8 GiB: `allotment_bytes` at 8 GiB with C4's and C2's limits pinned at S's bytes (D11); the judge refuses any other combination |

The offline stage-path tests are extended to L's values, including a
timeline shaped like r110-c7's S1 scaled to L. Host tests at smoke scale
only, in the tools' own areas. The sampler and the guard need no change.

## 8. Time, hosts and cost

Stages at L (E, r110-l-design.md §5.3 with r110-c6's order): stage 3 about
1.9 h; stage 4 about 3.0–3.3 h (the fill to the refusal at 50/s, stage
4's D1 in about 385 s, the quiet point within 3,000 s of its end); stage
5 about 2.5–3.5 h (640,000–690,000 deletes at 100/s, the last records'
chain, then about 22 min); stage 6 1.5 h; stage 7 about 3.8–4.8 h (the
settle, about 1.03 × 10⁶ keys verified at 100/s, the scrub); transitions,
preflight and smoke about 1 h: **about 14–16.5 h** a run.

| Run | Live run (E) | With preflight, collection, teardown |
| --- | --- | --- |
| LM1 | about 4–5 h | about 6 h |
| LCAP1 | about 14–16.5 h | about 16.5–18.5 h |
| L1 | about 14–16.5 h | about 16.5–18.5 h |
| **LM1 → LCAP1 → L1** | | **about 39–43 h**, in three windows, plus review between runs |
| at most four runs | | about 45–49 h (D10's 58 h is the bound) |

Evidence about 6–8 GB per L-scale run plus the FoundationDB's traces (up
to about 5.5 GB), within the 16 GiB cap, kept about twice on HOST_C (166 GB
free on its root). No cloud resource; host time only.

## 9. Before any host contact

1. This plan approved by the maintainer, with D20, D19's hours and the P
   values; the approval recorded in r110-next-plan.md §15.
2. **The dated record of r110-c7's measurements** (r110-l-design.md §0.1,
   precondition 3): M1's `c_r` and R_b, memory per process, rates, pass
   times and the reclaim (CAP1's P1R, P2, P3), the scrub, the
   FoundationDB, the directories and the evidence per attempt, with the
   load average around its stalls (§6). Reading the operator's evidence on
   HOST_C for it starts no run and contacts no test host.
3. Tooling L-T1, L-T4, L-T5, L-T6, L-T8, L-T9, L-T10 and L-T13 merged with
   CI passing, each reviewed independently; the tools pinned
   (`tools_sha256`) at a merged commit.
4. The candidate pinned by its sha256 and checked on HOST_B.
5. The campaign's ledger initialised on HOST_C; each run's configuration
   and approval written and checked offline; a preflight per run, each
   with the maintainer's go.

## 10. Risks and known limits

As r110-l-design.md §10 and §0, in particular:

- **HOST_B's memory** (R2): the margin on r110-c7's two points is
  0.3–1.4 GB; the pre-LCAP1 check decides on LM's points, LCAP1's peaks
  after it. If it is short, O2 needs a plan change with all of the
  design's cross-host tooling (the cohort bound's revision and the
  multi-gateway refusal-first above all), or L does not run on these
  hosts.
- **The rate** (R3): 100/s with every process on four CPUs is unmeasured;
  LM's M4 decides it (D3).
- **The reclaim** (R4): row 13 needs about 102 records/s at 3/80, inside
  the measured range; LCAP1 measures it, and C1b is never changed. With
  no LCAP2, a row-13a miss that depends on pass timing ends the campaign.
- **The shared storage** (R14): D19's start avoids the daily stall only;
  r110-c7 S1 saw five others in 7.5 h at 20/s. A stall in stage 6 can fail
  L1 with nothing wrong in the product; a stall that stops the run through
  the watchdog ends it Incomplete or Inconclusive.
- **The FoundationDB's traces** (row 6): if their rate at 100/s does not
  fit the cap with the data, the gate is not met and the campaign stops
  before LCAP1 or L1.
- **One virtualisation host** (R1): no outage since about 2026-12-09; one
  outage in a 20 h run ends it, its slot used.
