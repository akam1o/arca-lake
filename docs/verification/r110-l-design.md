# R-110 L (10⁶ objects): design for approval (not run)

Status: **design only; not approved, not run, no host contacted for it**
(written 2026-12-13 against main `29d96663`). It develops the outline of
[r110-next-plan.md](r110-next-plan.md) §11 into the decisions a plan for
L needs, with the arithmetic behind each, so that the maintainer can
choose. It is not a plan: L needs its own plan, its own tooling changes
(§9) and its own approval after its preconditions (§2) hold. Nothing here
moves a value of r110-next-plan.md, r110-c5-plan.md or a running campaign.

Status 2026-12-25: **revised after r110-c7, still not approved, not run**;
§0 records what changed since 2026-12-13 and supersedes the sections it
names where they differ. The rest of the text is kept as written.

Conventions, as in r110-next-plan.md: **E** is an estimate derived from a
named source and not measured for L; each names what replaces it. **P** is
a proposed value: it binds only once a plan for L is approved. A value
that is neither is quoted from the named source. "Unmeasured" means no
document in the repository measured it; the measurement that would is
named.

## 0. What changed since 2026-12-13 (after r110-c6 and r110-c7)

Sources: r110-next-plan.md §15 from "2026-12-20, a sixth campaign
r110-c6" to "2026-12-23, r110-c7 closed"; [r110-c6-plan.md](r110-c6-plan.md);
[r110-refusal-first-p1.md](r110-refusal-first-p1.md);
[r110-c7-plan.md](r110-c7-plan.md); r110-c7's evidence on HOST_C (read
2026-12-25, no run); the hosts' figures read on 2026-12-25 (`df`,
`free -m`, uptime, the data mounts' listings; no process started).

### 0.1 Preconditions (§2)

| # | 2026-12-13 | 2026-12-25 |
| --- | --- | --- |
| 1 | S's stage-4 order cannot judge C1 at 1 KiB | **holds for S**: stage 4 refusal-first (the fill to the refusal, D1 under it, the hold, the quiet point within C1b's deadline), D1 = 3/40 R_b, P1R and row 13a for the CAP, C1a and C1b read from the cohort accounting (r110-c6-plan.md §1). **Not yet for L**: L needs its own answer to D13 at its rate (§0.5; r110-c6-plan.md §9, refusal-first-p1 §3) |
| 2 | no S Passed | **holds**: r110-c7 S1 Passed C1a–C5 on that order, on the published v0.4.0 archive (2026-12-22) |
| 3 | M, CAP and S measurements reviewed | **partly**: §0.4 and §0.5 read r110-c7's figures; the full dated record is a step of L's plan |
| 4 | §9's tooling | open (§0.6) |
| 5 | the hosts | re-read: §0.2. On 2026-12-25 no `r110-c5-*`, `r110-c6-*` or `r110-c7-*` run directory is on any data mount (the c6 and c7 ones removed at the maintainer's decision, r110-next-plan.md §15 "2026-12-23, r110-c7: what S1's pass verifies" item 3) |
| 6 | the maintainer's decisions | open (§0.7) |

### 0.2 The hosts on 2026-12-25

The data mounts are now **113.8 GB** each (not 33.5 GB), so their
free-space floor is 20 %, 22.76 GB (max(10 GiB, 20 %)). The roots are
210.7 GB each. Memory is `free -m`'s available column (MiB).

| Host | Data mount free | Above the floor | Root free | Memory available |
| --- | --- | --- | --- | --- |
| HOST_A | 92.34 GB | 69.58 GB | 188.3 GB (89 %) | 7,236 MiB (7.59 GB) |
| HOST_B | 106.23 GB | 83.47 GB | 192.1 GB (91 %) | 7,239 MiB (7.59 GB) |
| HOST_C | 80.98 GB | 58.22 GB | 166.4 GB (79 %) | 7,311 MiB (7.67 GB) |

- **Outages**: all three VMs up 15 days 16 h on 2026-12-25 (no reboot
  since about 2026-12-09, the BIOS update); R1's rate of §3 is from the
  record before it.
- **The shared storage (new risk R14).** HOST_A's and HOST_B's disks slow
  together for seconds at a time; HOST_C's barely. r110-c6 S1 failed C3b
  on such a stall in stage 6 (06:39–06:42Z). r110-c7's `hostio` (evidence
  only) saw HOST_A and HOST_B slow together for about 6–27 s, up to about
  140 ms await against medians of 1.0–1.4 ms: twice in CAP1 (06:37Z,
  06:41Z, the time of r110-c6's stall, which points to a daily task) and
  five times in S1's 7.5 h (in stages 3 and 4, at 20 requests/s). What it
  means for L:
  - C3b is unchanged (r110-c7's D17a): a stall in stage 6 can fail L with
    nothing wrong in the product, and L writes at about five times S's
    rate;
  - **scheduling avoids the daily event only**: the run with its drain
    and collection (about 17.6–19.4 h) fits between two 06:37Z events if
    it starts just after one (a fixed start the plan has to accept), but
    the other stalls, as r110-c7 S1's at 15:30–17:58Z, are not tied to a
    time;
  - **the watchdog's load rule**: `max_load_per_cpu` 4.0
    (`benchmarks/linux/r110/watchdog.py`) reads the load average, which
    counts threads waiting on I/O; with every process and 32 load workers
    on one host, a stall of tens of seconds may stop the run (unchecked:
    the load average around r110-c7 S1's stalls is read before LM);
  - outcome-unknown attempts during a stall lower the P1R bound (§0.5).

### 0.3 Disk: every option now fits

§4.4's needs against §0.2's space above the floor (GB):

| Option | HOST_A | HOST_B | HOST_C | Fits (disk) |
| --- | --- | --- | --- | --- |
| **O1** (S's placement: everything on HOST_B) | — | 45.09 / 83.47 (margin 38.38) | operator only | **yes** (was no) |
| O1d | — | 36.51 / 83.47 | — | yes |
| O2 | 16.11 / 69.58 | 12.88 / 83.47 | 18.25 / 58.22 | yes |
| O2′ | 16.11 / 69.58 | 9.66 / 83.47 | 21.47 / 58.22 | yes |
| O2″ | 9.66 / 69.58 | 19.33 / 83.47 | 18.25 / 58.22 | yes |
| O3 | 16.11 / 69.58 | 12.88 / 83.47 | 9.66 / 58.22 | yes |
| O4 | — | 17.18 / 83.47 | 20.40 / 58.22 | yes |

Disk no longer chooses the placement; memory, CPU and the tooling do. The
FoundationDB's 6 GiB in these rows is §4.3's P and holds its traces too
(gate row 6); see §0.4 on the traces.

### 0.4 Memory and CPU from r110-c7 (E, replaces §4.5's per-process guesses)

Peak RSS (MB, 10⁶ B) sampled in r110-c7 M1 (live set at most 2 × 10⁴,
about 7 × 10⁴ attempts) and S1 (live set at most 127,050, about 446,000
attempts), and a line through the two points, taken to L's live-set
ceiling of 1.32 × 10⁶ (conservative: about 1.02 × 10⁶ objects at the
refusal) and 3.40 × 10⁶ planned attempts. Two points: an estimate for LM's
M3 to replace.

| Process | M1 | S1 | Growth | L (E) |
| --- | --- | --- | --- | --- |
| node0, node1 | 60 | 108 | 0.45 KB per object | about 0.64 GB each |
| node2, node3 | 40–44 | 92 | as node0 (they grew as much with half the records: the growth follows objects) | about 0.64 GB each |
| private FoundationDB | 128 | 167 | 0.36 KB per object | about 0.60 GB; with the 1 GiB cache that gate row 10 adds, about 1.7 GB |
| controller | 89 | 98 | — | about 0.2 GB |
| gateway | 50 | 51 | — | about 0.05 GB |
| **load** | 131 | **684** | 1.47 KB per attempt | **about 5.0 GB** today (5.7 GB at the 3.9 × 10⁶ HTTP attempts): `Load.verify` reads the whole ledger |
| sampler | 32 | 32 | — | 0.03 GB |

- **L-T5 is required for every option.** HOST_B's limit is its available
  memory less 2 GiB: 7,239 − 2,048 = 5,191 MiB, **5.44 GB**. With a
  streaming verification (P: the load at most 0.3 GB), **O1** on HOST_B
  sums to about 2.56 (nodes) + 0.60 to 1.7 (FoundationDB without or with
  the cache) + 0.2 + 0.05 + 0.3 + 0.03 + 0.27 (the processes not sampled,
  gate row 10) = **4.0 to 5.1 GB against 5.44 GB**: a margin of 0.3–1.4 GB
  on the two-point line.
- **The gate's own formula is stricter**: row 10 (`gate.py`) takes each
  process linear from zero and FoundationDB with its 1 GiB cache; on
  r110-c7 S1's peaks that gives about 6.6 GB at L, and from an LM at
  2 × 10⁵ objects about 5.4 GB, at the limit, both with the load held at
  0.3 GB. Today's row 10 also scales the load linearly by attempts, which
  even with a streaming verification adds about 0.9–1.7 GB more, so the
  gate is above the limit unless L-T8 changes the load's term too. Which form L's gate
  uses is L-T8's (a plan decision, never loosened after LM). **HOST_B's
  memory is O1's main open risk.**
- **The operator's memory on HOST_C**: the driver reads the whole ledger
  in stage 4 (`remote.ledger_records`, `hold_ledger_complete`), and the
  cohort accounting and the judge read every ledger whole. At the load's
  1.47 KB per parsed attempt, the driver's stage-4 read (about 1 × 10⁶
  attempts) takes about 1.5 GB, and the judge's and the accounting's at
  3.9 × 10⁶ attempts about 5.7 GB, against HOST_C's 7,311 MiB available
  less its floors and the driver's and the watchdog's own memory: the
  operator's side of L-T5 is as necessary as the load's (§0.6).
- The private FoundationDB's data file showed 218 MB allocated in every
  r110-c7 run (preallocated), so its size at 10⁶ is still unmeasured
  (§4.3): LM's M7 decides it.
- **Its traces will not fit r110-c7's 2 GiB**: about 55 MB/h at S
  (r110-next-plan.md §15 "2026-12-22, r110-c7: before M1" item 2); if
  they scale with the rate, up to about 275 MB/h, about 5.5 GB over 20 h,
  so with `--maxlogssize 2GiB` the oldest rotate away, as in r110-c6. Their
  limit and their share of gate row 6 (6 GiB with the data at × 1.5) are
  decided with LM's trace rate (L-T6, L-T9).
- **CPU**: r110-c7's sampler recorded each process's CPU, so L's plan
  extrapolates it per process (with the system FoundationDB on HOST_B,
  the reconcile pass at 10⁶, about 216 CPU s per pass, ADR-0033 §3, and the
  single Python load process at 100/s) as an E for M4 to replace.

### 0.5 D1 and C1 at L under r110-c6's rules

At D1 = 3/40 R_b (r110-c6 D14a), L's D1 is **about 75,000 deletes**
(225,000 records; 82,500 at the ceiling), 750 s at 100/s.

- **D12 and L-T12 are superseded for the refusal-first order**: under it
  the judge reads C1a and C1b from P1R's bound (`judge.c1a_refusal_first`,
  `c1b_refusal_first`; `accounting.Bound`), counted from a base before
  D1's first possible retirement, not from `d1_done_ms`; a reclaim before
  D1's last delete is recorded, not lost (refusal-first-p1 §4.3, §6). So
  §5.5's "How the judge counts D1 today" and "What of H1 still applies"
  hold only for the old order.
- **C1a has almost no margin at 3/40**: one reclaim pass covers the
  deletes of about the pass's own span, which the bucket's delete rate
  sets (refusal-first-p1 §3). S's second passes held 4,178–5,409 records
  at 20/s, about 70–90 s of deletes; at 100/s that is about 21,000–27,000
  records against the 22,500 (10 % of D1's records) C1a needs: a margin of
  0.93–1.2, against S's 1.75–2.3, and the bound's subtractions (3 records
  per outcome-unknown attempt after the base) lower it further. The
  refusal's length is not chosen (the reclaim itself ends it): the
  bracket has to contain that second pass. **D13 is open again for L**
  (§0.7). One option: D1 = 3/80 R_b (about 37,500 deletes, 112,500
  records), so one pass covers about 20 % of D1, S's share.
- **The CAP's gate rows at L**: row 13 (`cap.py`: every one of D1's
  records reclaimed within 1,200 s of the first eligibility less the 75 s
  allowance, so within 1,125 s) needs about **200 records/s** at 3/40
  (225,000 records), the top of the 107–213/s measured under pressure
  (§5.5), and about 100/s at 3/80. Row 14 (C1b's 3,000 s from D1's last
  acknowledgement, less the 75 s allowance) needs about 91–94/s on
  average at 3/40 (eligible from about 540 s after it), below the
  measured range; about 54–56/s at 3/80 (D1 375 s, eligible from about
  915 s after it). Row 13 gates L1.

### 0.6 The tooling, by option (§9)

| Change | O1 | O2 / O3 |
| --- | --- | --- |
| **L-T1** campaign: L's name, run IDs, ledger, slots, and its place in every campaign-keyed rule (`C6_RULES`, `OBSERVED`, `STAGE4_ORDER`, `S_FRACTIONS_BY_CAMPAIGN`, the closure, the collection minimums) | needed | needed |
| **L-T4** load: rate, burst, concurrency; and the load's per-key scan of its live list (`load.py`, `if k not in self.live_order`: quadratic, about 1.8 × 10¹¹ comparisons over stage 3's 600,000 keys) | needed (one gateway endpoint) | needed (several endpoints) |
| **L-T5** the ledger never read whole: the load's verification, the driver's stage-4 reads (`remote.ledger_records`, `hold_ledger_complete`), the cohort accounting and the judge (§0.4) | **needed** | **needed** |
| **L-T6** values: L's fractions, ceilings, stage maxima, run maximum, caps; the step rates, today literals in `driver.stages` (D1 and stage 5 at 20/s, the fill at 10/s); the FoundationDB's `--maxlogssize` (§0.4) | needed | needed |
| L-T8 gate (row 10's formula, §0.4), L-T10 snapshot, L-T13 judgement values at 8 GiB (D11) | needed | needed |
| **L-T9** collection: the log caps, the total and the deadline from LM's M9 (r110-c7's 256M, 3G and 5,400 s are S's sizes; §8's 0.8–1.0 GB gateway log and 5.7–7.5 GB collection exceed them) | needed | needed, with per-host manifests |
| L-T2 placement, L-T3 guards per host, L-T11 every gateway | not needed | needed |
| L-T7 clocks across hosts, **with a revision of the cohort accounting's bound** (proved for one host; S's C1a and C1b read it since r110-c6) | not needed | needed |
| **Refusal-first and P1R for several gateways** (`s4_refusal_first` refuses any gateway set but `gateway0`; P1R and `Bound` read `gateway0` only; refusal-first-p1 §4 assumes one), with its own review | not needed | needed |
| L-T12 D1's counting | superseded (§0.5) | superseded |
| L-T14 stage 4's order | the code exists (r110-c6); L's D13 is open (§0.5) | as O1 |

O1 needs 8 of the 13 open items of this table and none of the cross-host
work; O2 needs all of them, O3 all but the multi-gateway refusal-first
item if it runs one gateway.

### 0.7 Time, recommendation and decisions (supersede §6 and §12 where they differ)

**Time**: §5.3 and §6 were written for the old order. Under refusal-first
stage 4 is the fill to the refusal (about 380,000–420,000 PUTs: the refusal comes near 96 % of R_b,
about 2.3 h at 50/s), D1 (750 s at 3/40, 375 s at 3/80), then the hold
and the quiet point within 3,000 s of D1's end: about 3.3 h instead of
4.0 h. Stage 5's deletes include the fill's keys; it is recomputed in L's
plan. The run's E stays within §6's 15.6–17.4 h at 100/s, and the
campaign's 58 h at most (D10), to be recomputed with LM's rates.

**Recommendation: O1, conditional on LM.** S's layout and placement (every
test process on HOST_B, the operator on HOST_C), four 8 GiB nodes, 100/s,
burst 25, concurrency 32, r110-c6's rules (refusal-first, the cohort
accounting and the closure) with L's own D1 (D13), r110-c7's observation
(`hostio`, a trace limit sized for L), the campaign LM1 → (LM2) → LCAP1 →
L1.

Why: with the larger mounts it fits on disk with 38 GB to spare; it keeps
S's whole shape, so L changes only the scale and the rate; it needs 8 of
the 13 open tooling items and none of the cross-host work (the cohort
bound's revision and the multi-gateway refusal-first above all). Its open
points: **HOST_B's memory** (0.3–1.4 GB of margin on the two-point line
after L-T5, and the gate's own formula above the limit, §0.4), its CPU at
100/s (M4), the FoundationDB at 10⁶ (M7), C1a's margin (§0.5) and R14.
**O2** is the fallback if LM shows HOST_B's memory or CPU short, with all
of §0.6's items; on §0.4's figures HOST_A's share in O2 (FoundationDB
0.6–1.7 GB, node0 0.64, the controller 0.2, a gateway 0.05, about 0.3 for
the sampler and the processes not sampled) is about 1.8–2.9 GB against
about 5.44 GB, which closes §4.5's "not shown" for HOST_A on the
two-point line, pending LM (`free` already counts the system
FoundationDB). If neither fits, L does not run on these hosts.

Decisions before a plan for L is written (§11, as revised): **D1** (O1 or
O2), **D2** (what "10⁶" means; with O1, 10⁶ objects at the refusal and
about 10⁶ records on node0 and node1), **D3** (100/s in one 24 h window),
**D4** (LCAP kept), **D5** (S's churn), **D8** (the reconcile cycle recorded
only), **D9** (the snapshot cap kept), **D10** (at most four counted runs,
about 58 h of host time), **D11** (S's absolute limits in bytes), **D13
for L** (D1 = 3/40 as S, or 3/80 R_b for S's per-pass share, or another
reviewed order), and, new, following r110-c7's D16–D18, **D19: R14** (a fixed start just after 06:37Z or not; C3b
unchanged with the stalls recorded by `hostio`, as r110-c7; or a reviewed
rule change before LM). D6 and D7 keep their recommendation; D12 is
superseded (§0.5).

## 1. What L verifies, and what it does not

R-110 stages (r110-next-plan.md §2): M pre-measures, S verifies the
record-bound step at about 10⁵ objects, L is R-110's object scale. A
Passed S verifies the record-bound step only, not R-110; R-110 can only be
reconsidered after L (§2 there).

**L verifies**, if a run Passes, the criteria of plan version 3 with the
0.2.0 amendments (C1a, C1b, C2, C3a, C3b, C4, C5; r110-next-plan.md §12)
at the object scale the retest plan names and S does not reach. The
judgement values are S's **only once D11 is decided**: several limits are
fractions of the allotment or of the allocated bytes, so at 8 GiB they
are about eight times looser in bytes than in S unless the plan keeps
S's absolute limits (§5.4, D11, L-T13). What L would verify:

- **the delete reserve at 10⁶ records**: the admission boundary reached
  with about 10⁶ live records on the busiest node, where the delete
  reserve `(records + 1024) × 4 KiB` (`delete_reserve`,
  `crates/storage-node/src/capacity.rs`) is about 4 GB of that node's
  reserve ([retest plan](phase-4.1-r110-retest-plan.md) §3: "a delete
  reserve proportional to the record count");
- **the reclaim pass rate at 10⁶**: D1's reclaim within C1b's 3,000 s and
  stage 5's space returned (C2) with cohorts ten times S's (§5.5); the
  sustained rate is what [ADR-0033's report](phase-4.1-adr33.md) §5 and
  §6 leave open ("Reclaim rate measured; retained bytes level ≥ 1 h at
  10⁶ at that rate: **Not met**"), and its §4c reclaim-at-capacity run is
  incomplete;
- **the reconcile cycle at 10⁶ objects under load**: recorded
  (`arca_controller_pass_last_seconds{task="reconcile"}`), not judged
  unless the maintainer adds a criterion (open decision D8). ADR-0033 §3
  measured 146 s per pass at 10⁶ on an idle cluster; under client load it
  is unmeasured;
- integrity (C5) of every key and the scrub of every group at 10⁶ objects.

**L does not verify** (each also outside S; r110-next-plan.md §1,
[0.2.0 results](0.2.0-r110-results.md) §5,
[after-0.2.0](../release/after-0.2.0.md#test-plan-outline-for-a-new-plan-not-approved)):

- a real full file system or `ENOSPC` (the allotments bound the nodes);
- physical devices; an independent physical host failure (the three VMs
  share one virtualisation host, §3);
- more than one FoundationDB process;
- 10⁷ objects or allotments above those of §4;
- the default 24 h retention (L keeps run 3's 600 s, as S);
- runs longer than one approval window (§6), a 24 h soak;
- the retained level "at the reclaim pass's capacity" for an hour
  (ADR-0033 §6), unless the churn is set at a measured capacity (D5);
- rebalancing, tiering, repair at scale, network faults.

A Passed L would let R-110 be **reconsidered**, with these limits stated;
it would not by itself close R-110 (r110-next-plan.md §2, §12).

## 2. Preconditions

None holds today. L's plan is not approved, and no L run is made, before
all of these:

1. **S's stage-4 order changed** by a reviewed plan change (D13, L-T14).
   S's present order (D1, then the fill to the refusal, then the quiet
   point) cannot judge C1a or C1b at 1 KiB objects: established at S's
   scale by r110-c5's CAP1 (§5.5; r110-next-plan.md §15 "2026-12-13, r110-c5: M1 and CAP1 Complete; S's stage 4 cannot judge C1 at 1 KiB; r110-c5 closed (R-110 unresolved)" (PR #140)). L inherits the order, so it is
   blocked by the same finding.
2. **An S run Passed** in a campaign, **on the changed order**. This is
   blocked until precondition 1 holds: r110-c3 and r110-c4 closed with no
   S run (r110-next-plan.md §15, 2026-12-12), and r110-c5 closed after M1
   and CAP1, both Complete, with CAP2 and S1 not run (the user's decision,
   §15 record above). An S Passed needs a new campaign with the new order.
3. **M's, CAP's and S's measurements reviewed** in a dated record: `c_r`
   and `R_b` (M1), memory per process (M3), rates and latencies at the
   bucket (M4), pass times and the reclaim (M5; the CAP phases P1–P3), the
   scrub (M6), the private FoundationDB's size (M7), node directories (M8)
   and evidence per attempt (M9). Every E of this design is replaced by an
   L pre-measurement (§7), never by S's numbers alone.
4. **The tooling changes of §9** implemented, reviewed and merged, with
   their tests and mutation entries, as T1–T8 were (r110-next-plan.md §13).
5. **The hosts**: free space and memory re-read at a preflight (the
   figures of §3 are 2026-12-13's); c5's run directories collected and
   removed only with the user's approval; no other work stream on the
   hosts during an L run (r110-next-plan.md §8).
6. **The maintainer's decisions** of §11, and the plan's approval.

## 3. Environment constraints

| Constraint | Value | Source |
| --- | --- | --- |
| Hosts | HOST_A, HOST_B, HOST_C: 4 CPUs, about 7.5 GB RAM each, no swap | the maintainer; [phase-4.0](phase-4.0-scalability.md) §1 (4 vCPUs, 7.7 GB) |
| Failure domains | one virtualisation host for all three: not independent | r110-next-plan.md §4.1; §15 "after CAP2" item 6 |
| System FoundationDB | on HOST_A and HOST_B: `status minimal` only, never touched | r110-next-plan.md §4.1, §8 |
| Data mount `/mnt/arca-fdb` | 33.5 GB on each host; free 2026-12-13: HOST_A about 30.6 GB, HOST_B about 30.0 GB with r110-c5's M1 run directory kept, 28.9 GB after CAP1's was kept too (r110-next-plan.md §15 "r110-c5: M1 and CAP1 Complete…" item 5), HOST_C about 31.8 GB | the maintainer |
| Root file systems | about 89–109 GB free | the maintainer |
| Free-space stop | every written file system: below max(10 GiB, 20 %) = 10 GiB (10.74 GB; 20 % of 33.5 GB is 6.7 GB); `/` with a system FoundationDB: 7 % stop, 10 % preflight | r110-next-plan.md §9 (T4, T5) |
| Watchdog floors | free memory ≥ 1 GiB and free root ≥ 3 GiB on every host | the maintainer; r110-next-plan.md §9; retest plan §4.2 (`MIN_DISK_GB`) |
| Placement so far | every test process on HOST_B, HOST_C the operator | r110-c5-plan.md §8 |
| Rate so far | one bucket of 20 requests/s, burst 5, concurrency 4 | r110-next-plan.md §5.1 |

Space above the 10 GiB floor: HOST_A 19.86 GB, HOST_B 19.26 GB,
HOST_C 21.06 GB, the budgets of §4.4. With r110-c5's CAP1 run directory
also kept, HOST_B's is 18.16 GB: O2's and O3's HOST_B margin falls by
1.1 GB (no fit verdict in §4.4 changes); removing the c5 run directories
(the maintainer's approval) restores it.

Host outages recorded: the virtualisation host rebooted or stopped all
three VMs on 2026-11-22, 23, 24 and 28 (r110-next-plan.md §4.1), and
three times between 2026-12-03 and 2026-12-08, once during r110-c3's CAP2
(§15 "after CAP2" items 3 and 6), before a BIOS update on 2026-12-09.
Since then r110-c4's CAP1 ran its seven stages with the boot IDs unchanged
(§15 "after c4 CAP1" item 1). Seven events in the 17 days to 2026-12-09
are about 0.4 a day; at that rate a 20 h run would meet one with a
probability of about 30 % (arithmetic on the record, not a prediction;
the later record is shorter and has none).

## 4. Hosts, placement and capacity

### 4.1 Sizing basis

| Quantity | Value | Source |
| --- | --- | --- |
| Node capacity per 1 KiB record, `c_r` | 8,192.4096 B (5,120,256 / 625): a 4 KiB-aligned record and its 4 KiB delete reserve | r110-c3 M2, r110-next-plan.md §15 "S1 values" item 2; r110-c5's M1 (Complete, `R_b` 105,876) gives the same `R_b`: r110-next-plan.md §15 "2026-12-13, r110-c5: M1 and CAP1 Complete; S's stage 4 cannot judge C1 at 1 KiB; r110-c5 closed (R-110 unresolved)" (PR #140) |
| Fixed reserve, 64 MiB segments | 201,326,592 B (192 MiB): `max(2 × 64 MiB + 64 MiB, A / 50)`, at most `A / 4`; 192 MiB for any allotment `A` from 768 MiB to 9.375 GiB | `Reserve::default_for`, `crates/storage-node/src/capacity.rs` |
| Delete reserve | `(records + 1024) × 4,096` B (the slack 1,024 records is 4 MiB) | `delete_reserve`, `DELETE_SLACK_RECORDS`, same file |
| Records at the refusal | `R_b ≈ (A − 192 MiB − 4 MiB) / c_r` (E; the plan's exact rule is M's derivation, r110-next-plan.md §15 "R_b derivation fixed") | r110-next-plan.md §4.2 |
| Shard payload per object | 1,536 B (1 KiB object, k = 2, m = 1, one chunk, `--small-threshold 0`) | r110-next-plan.md §12.1 |

Check against S: at A = 1 GiB the formula gives (1,073,741,824 −
205,520,896) / 8,192.4096 = 105,980, against M's 105,876 (0.1 % apart).

Allotment for L (E, then from L's own M):

- `R_b` = 10⁶ needs A = 10⁶ × 8,192.4096 + 205,520,896 = 8,397,930,496 B
  (7.82 GiB). **P: 8 GiB**, which gives `R_b` ≈ 1,023,000.
- `R_b` = 5 × 10⁵ needs 4.01 GiB. **P: 4 GiB**, `R_b` ≈ 499,000.

### 4.2 Group layouts

- **Overlapping (run 3's, S's)**: four nodes, two 2+1 groups sharing
  node0 and node1 (r110-next-plan.md §1, §4.1). Each object has a record
  on node0 and node1, so the busiest node holds one record per object:
  **10⁶ objects need `R_b` = 10⁶, an 8 GiB allotment on every node**
  (node2 and node3 fill to about half; their allotment is still the cap,
  as S counts nodes at their allotments, §15 "S1 values" gate row 7).
- **Disjoint**: six nodes, two 2+1 groups with no node in common. Each
  node holds the records of its group's objects only, so **10⁶ objects
  need `R_b` = 5 × 10⁵ per node, a 4 GiB allotment on six nodes**, if
  placement splits objects evenly between the groups (E; admission judges
  a group by its fullest member, retest plan §4.2). r110-next-plan.md §4.1
  calls this "a different system" from S; L on it changes the layout and
  the scale at once, and S's results are not comparable node for node.

Both layouts hold about 3 × 10⁶ shard records in the cluster at the
refusal, the scale ADR-0033 §3 measured reconciliation at. Only the
overlapping one puts 10⁶ records, and the 4 GB delete reserve, on one
node.

### 4.3 Metadata at 10⁶ objects

The private FoundationDB's size at 10⁶ objects under R-110's load is
**unmeasured**. What the repository has:

| Figure | Value | Source |
| --- | --- | --- |
| metadata only (`metaops` populate), 10⁶ objects | 0.61 GB of key-value data, 0.98 GB on disk | phase-4.0 §9 |
| metadata only, 10⁷ objects | 3.3 GB of key-value data, 4.2 GB on disk | phase-4.0 §9 |
| the 10⁶-object S3 cluster after its churn runs | about 800 MB of data and log files, 270 MB of key-value data | [ADR-0034's report](phase-4.1-adr34.md) §3 |
| S's cap from M2 at `R_b` × 1.5 | 3,711,503,209 B (3.46 GiB): data scaled by S's distinct keys, traces by time to 15 h | r110-next-plan.md §15 "S1 values" item 3 |

The split of S's figure into data and traces is in M2's private
feasibility report, not in the repository. That cap is M7's value at
1.5 × `R_b` (about 158,800 objects' worth). If it were all data, scaling
it linearly to 10⁶ objects would give about 23 GB, and L's cap at the
same × 1.5 about 35 GB; neither fits a host. The phase-4.0 figure
suggests a few GB. The range covers fitting and not fitting, so
**the FoundationDB size is the decisive unknown of the placement**, and
L's pre-measurement (§7, M7 at 2 × 10⁵ objects) decides it. The
budget below takes **P: 6 GiB**, S's absolute ceiling (r110-next-plan.md
§9), on the host that runs it; an M7 extrapolation × 1.5 above it stops
L at its gate, as in S.

Memory of FoundationDB: M3 in r110-c3's M2 recorded a peak **RSS**
(resident memory, not disk) of 127.7 MB at 2 × 10⁴ objects (§15 "S1
values" item 3: "M3's FoundationDB peak RSS 127.7 MB at 2 × 10⁴
objects"); linear to 10⁶ that is 6.4 GB, above the `--memory 3GiB` S
runs with, which is a kill limit, not a bound on use (gate row 10).
Linear scaling is an upper-side assumption: M2's own extrapolation to S
gave 0.8 GB, 1.2 GB with the whole 1 GiB cache (item 3). Phase 4.0 served 10⁶ objects
(and 10⁷ metadata-only) from one FoundationDB process on a 7.7 GB host,
without a recorded RSS. Unmeasured; L's M3 measures it.

### 4.4 Options and capacity per data mount

Rows per host: node allotments (the cap); the private FoundationDB (P
6 GiB); the load's ledger, logs and samples where the load runs (P 4 GiB:
the ledger alone is about 475 B per attempt from run 3, so about 1.6 GB
at 3.4 × 10⁶ attempts, §8); 1 GiB of logs and samples on any other
host with test processes (P). All in GB (1 GiB = 1.0737 GB), against the
space above the 10 GiB floor (§3).

| Option | Layout and placement | HOST_A need / above floor | HOST_B need / above floor | HOST_C need / above floor | Fits (disk) |
| --- | --- | --- | --- | --- | --- |
| **O1** | overlapping, 4 × 8 GiB, everything on HOST_B (S's placement) | — | 34.36 + 6.44 + 4.29 = **45.09** / 19.26 | — | **no** (more than the whole 33.5 GB mount) |
| O1d | disjoint, 6 × 4 GiB, everything on HOST_B | — | 25.77 + 6.44 + 4.29 = **36.51** / 19.26 | — | **no** |
| **O2** | overlapping, 4 × 8 GiB over three hosts: HOST_A node0, FoundationDB, controller, gateway 1; HOST_B node1, gateway 2, the load; HOST_C node2, node3 and the operator | 8.59 + 6.44 + 1.07 = **16.11** / 19.86 (margin 3.76) | 8.59 + 4.29 = **12.88** / 19.26 (6.38) | 17.18 + 1.07 = **18.25** / 21.06 (2.81) | **yes** |
| O2′ | as O2 with the load on HOST_C | 16.11 / 19.86 | 8.59 + 1.07 = 9.66 / 19.26 | 17.18 + 4.29 = **21.47** / 21.06 | **no** (by 0.41) |
| O2″ | as O2 with FoundationDB and the load on HOST_B | 8.59 + 1.07 = 9.66 / 19.86 | 8.59 + 6.44 + 4.29 = **19.33** / 19.26 | 18.25 / 21.06 | **no** (by 0.07) |
| **O3** | disjoint, 6 × 4 GiB, two nodes per host (one of each group); FoundationDB and controller on HOST_A; the load on HOST_B | 8.59 + 6.44 + 1.07 = **16.11** / 19.86 (3.76) | 8.59 + 4.29 = **12.88** / 19.26 (6.38) | 8.59 + 1.07 = **9.66** / 21.06 (11.40) | **yes** |
| O4 | disjoint, 6 × 4 GiB on HOST_B and HOST_C only (HOST_A untouched) | — | 12.89 + 4.29 = 17.18 / 19.26 (2.08) | 12.89 + 6.44 + 1.07 = **20.40** / 21.06 (0.66) | **no** in practice: 0.66 GB is inside the file system's own overhead (retest plan §4.2 budgets 0.2 GiB per four nodes) and any growth of M7 |

Notes:

- In O2 each group's three members are on three different hosts (group
  A: node0, node1, node2; group B: node0, node1, node3), so every object
  has shards on HOST_A, HOST_B and HOST_C. The profile keeps
  `--failure-domain node` as run 3 (r110-next-plan.md §4.1); a host
  failure domain would also be satisfied, but it is a change (D7).
- In O2 and O3 the private FoundationDB is on HOST_A, which also runs a
  system FoundationDB; HOST_B, which runs one too, held the private one in
  every R-110 run so far (r110-next-plan.md §4.1). They share the host's
  CPU, memory and device, not data. Retest plan §4.1 did not propose
  FoundationDB on host 1 because host 1 stopped during ADR-0033's §4c run
  (cause Unknown, ADR-0034's report §1).
- Every option with three hosts puts test processes on HOST_C, the
  operator: the driver and the watchdog would share a host with storage
  nodes (risk R6, D6).
- O2 fits with 2.81 GB on HOST_C and 3.76 GB on HOST_A. A FoundationDB
  above about 9.5 GiB (10.2 GB), or a load directory above about 9.9 GiB
  (10.7 GB) on HOST_B, breaks it; the gate (§7) checks both before any L-scale run.
- "Fits (disk)" is the data mounts only. Memory is §4.5, and on HOST_A it
  is not shown to fit.

### 4.5 Memory and CPU (E → L's M3)

Per host the test may use its available memory less the 1 GiB floor and
a 1 GiB margin (r110-next-plan.md §6.4; r110-c3's gate row 10 gave
5.34 GB on HOST_B). Unmeasured at 10⁶; what bounds the estimate:

- storage node: 128–153 B of heap per index entry, live, dead or pending
  (R-108, phase-4.0 §17): about 0.15 GB at 10⁶ entries, up to about
  0.45 GB with stage 5's 2.25 × 10⁶ retired records pending on top (E);
- FoundationDB: §4.3, unmeasured, up to its `--memory` kill limit;
- the load: its verification reads the whole ledger into memory
  (`Load.verify`, `ledger_mod.read`, `benchmarks/linux/r110/load.py`);
  at about 1.6 GB of ledger its in-memory size is unknown (r110-next-plan.md
  §6.1 M3: "its in-memory size is not known"), a risk on the load host
  (tooling change L-T5);
- r110-c3's M2: 4.18 GB for every S process on one host at `R_b` =
  105,876 (gate row 10); no per-process split is in the repository.

Per host in O2 (O3 alike, with two 4 GiB nodes per host instead), against
about 7.5 GB less the 1 GiB floor and a 1 GiB margin, about 5.35 GB:

| Host | Processes | What is known | Fits (memory) |
| --- | --- | --- | --- |
| HOST_A | private FoundationDB, node0 (10⁶ records), controller, gateway 1, **and the system FoundationDB** | FoundationDB: 1.2 GB (M2's own extrapolation with its whole cache) to 6.4 GB (linear from 127.7 MB RSS), killed at `--memory` (3 GiB in S); node0 about 0.15–0.45 GB (E above); a gateway 57–69 MiB RSS (ADR-0034's report §6.1); the controller and the system FoundationDB's RSS at this scale not recorded | **not shown**: fits only if FoundationDB stays near or below its 3 GiB limit; the linear figure alone exceeds 5.35 GB |
| HOST_B | node1 (10⁶ records), gateway 2, the load | node1 as node0; the load's verification memory unknown (L-T5) | unknown |
| HOST_C | node2, node3 (about 5 × 10⁵ records each), the operator's driver and watchdog | nodes about 0.1–0.25 GB each (E) | likely, unmeasured |

L's M3 at 2 × 10⁵ objects on L's placement measures every row; the gate
(§7) takes each host's memory at `R_b` against its own limit.

CPU: at 100 requests/s the gateway's cost is small (about 0.5–0.8 CPU s
per 1,000 GETs, ADR-0034's report §6.1); the background passes at 10⁶
(216 controller CPU s from its start to the end of one reconcile pass,
ADR-0033 §3) and the private
FoundationDB on HOST_A are the larger users. The watchdog's load-per-CPU
rule applies on every host (r110-next-plan.md §9).

## 5. The load

### 5.1 Values derived from `R_b`

S's fractions (r110-next-plan.md §4.2) at `R_b` = 10⁶ (E; from L's M
`R_b`, ceilings in §5.4). For O3, read `R_b` in this section and in §5.4
(fractions, ceilings and the re-approval band) as **the objects at the
refusal**, about twice the per-node `R_b`, because the attempts and the
time scale with objects; the per-node `R_b` is then reported, not
banded.

| Setting | Fraction of `R_b` | S1 (r110-c3 M2: 105,876) | L at 10⁶ |
| --- | --- | --- | --- |
| L0 (fill) | 0.6 | 63,525 | 600,000 |
| D1 (identified deletes) | 0.15 | 15,881 | 150,000 (450,000 records) |
| Stage 4 new objects, at most | 0.6 | 63,525 | 600,000 (about 550,000 to the refusal) |
| Stage 5 deletes, at most | 0.75 | about 79,400 | 750,000 (2.25 × 10⁶ records) |
| L1 (stage 6 live set) | 0.3 | 31,762 | 300,000 |
| Live set, at most | 2 × L0 | 127,050 | 1,200,000 |

### 5.2 Attempts, rate and concurrency

Planned attempts, decomposed as S's (r110-next-plan.md §5.1): `3.3 ×
R_b` (fill, D1, stage 4, stage 5, verification of live keys and every
acknowledged delete) plus fixed parts (smoke 1,020; hold 3,600; probes
360; churn `2 × c × 5,400` for `c` PUT + `c` DELETE per second; the
baseline probe, one GET per 5 s; the churn's deletes verified `c ×
5,400`). The same decomposition gives 445,371 for S1, against the
446,170 recorded (§15 "CAP1" item 9): within 0.2 %.

| Limit | S (r110-next-plan.md §5.1) | L (P unless marked) |
| --- | --- | --- |
| Rate | 20/s, burst 5 | **100/s, burst 25** (S's quarter second of burst); E → L's M4 |
| Concurrency | 4 (one kept for the baseline probe) | **32** (one kept for the probe). By Little's law 100/s needs 15 slots at 0.15 s per request (S's three load slots at 19.8/s bound the mean below that, §15 "S1 values" row 11) and 32 at run 3's 0.63 s near the refusal (§5.2 there; at half rate, §5.3); E → M4 |
| Retries after a 503 | ≤ 2, within 10 s | unchanged |
| Planned attempts | about 446,000 | **3.40 × 10⁶** with S's churn (5 + 5/s); 4.13 × 10⁶ with 50 + 50/s (D5) |
| HTTP attempts per run | 500,000 | **3.9 × 10⁶** (5 + 5/s; about 4.4 % for retries at `R_b` = 1.1 × 10⁶, as S's ceiling left 5 %) |
| Logical bytes written | 1 GiB | **2 GiB** (planned about 1.2 GB at 1 KiB) |
| Live set | 2 × L0, ≤ 138,000 | 2 × L0, ≤ 1,320,000 (§5.4) |
| Load processes | one, on HOST_B | **one**, on HOST_B, with every gateway as an endpoint (`load.py run --endpoint URL [--endpoint URL ...]`); several processes only if M4 shows one cannot hold 100/s (L-T4) |

Why 100/s: §6 shows that at 50/s the run's work alone exceeds 24 h, and
at 100/s it fits one window with a few hours to spare. The product's
measured capacity is far above this on these hosts (1 KiB PUT about
860–1,000/s and GET about 2,400/s at 10⁶ objects, phase-4.0 §7, another
layout and binary), but nothing has measured 100/s of R-110's load next
to its background passes and near the refusal: M4.

### 5.3 Stages, adapted from S

S's seven stages, order and exit conditions are kept (r110-next-plan.md
§5.2, §12); only the counts, the rate and the maxima change (E at
100/s with 5 + 5/s churn; P maxima):

| Stage | Work at L | E duration | Maximum (P) |
| --- | --- | --- | --- |
| 1 Preflight | every host (§9 L-T2) | minutes | 30 min |
| 2 Smoke | as S | minutes | 30 min |
| 3 Fill and baseline | 600,000 PUTs at 100/s, then the settle | 1.9 h | 180 min |
| 4 Pressure | **S's order, which cannot judge C1 at small objects (§5.5, D13): a changed order is a precondition (§2).** As S runs it today: D1's 150,000 deletes at 100/s (25 min, longer than the reclaim lag: §5.5, L-T12); the fill to the refusal at half rate, 50/s (about 550,000 PUTs, 3.1 h); the hold; D1's chain and C1b's deadline inside it | 4.0 h | 330 min |
| 5 Drain and recovery | 750,000 deletes at 100/s (2.1 h); the last records' chain (about 1,290 s and one reclaim interval); then about 22 min after the reclaim ends (a compaction pass, C2's 600 s hold, C3a's 600 s window); longer if the reclaim is below the eligibility rate (§5.5) | 2.8–3.7 h | 300 min |
| 6 Steady churn | 5,400 s, as S | 1.5 h | 100 min |
| 7 Integrity | settle 25 min; verification of about 1.23 × 10⁶ keys (300,000 live, 150,000 + 750,000 + 27,000 deleted) at 100/s (3.4 h); manifests and the scrub of every group (0.5–1.5 h, below) | 4.3–5.3 h | 390 min |
| Transitions, evidence | as S | about 50 min | 60 min |
| **Run** | | **15.6–17.4 h** | **20 h** |

The scrub's time at 10⁶ is E: r110-c3's gate row 12 leaves about 3 min
for the manifests and the scrub at `R_b` objects (158 min in all, of
which 25 min settle and about 130 min verification), so about 30 min at
10⁶ if linear; phase-4.0 §7 measured about 600 shards/s per replicated
group, which for 1.5 × 10⁶ shards per group is about 42 min per group.
L's M6 measures it at 2 × 10⁵.

### 5.4 Stop rules, re-derived

Unchanged from S (r110-next-plan.md §9, §10): the generator's limits;
the on-host guard (heartbeat 120 s) — now **on every host with a test
process**; the operator's watchdog every 10 s with `host-reboot` on all
three hosts; the sentinel; protection counters; free-space floors
max(10 GiB, 20 %) on every written file system; `/` 7 % stop where a
system FoundationDB runs; memory ≥ 1 GiB on every host; evidence
collected before any teardown.

Re-derived for L (P):

- **Rate, burst, concurrency, attempts, bytes, live set**: §5.2.
- **Ceilings** (S's §5.3 rule: the fractions at the largest `R_b` the
  attempts cap allows): `R_b` ≤ 1.1 × 10⁶, so L0 ≤ 660,000, D1 ≤
  165,000, stage 4 ≤ 660,000, L1 ≤ 330,000, live set ≤ 1,320,000.
  **Re-approval band** for L's M `R_b` at the approved allotment:
  [0.85 × 10⁶, 1.1 × 10⁶] (in O3, objects at the refusal, §5.1).
- **Judgement values that scale with the allotment** (H2 of the review;
  D11, L-T13). `judge.VALUES["allotment_bytes"]` is 1 GiB
  (`benchmarks/linux/r110/judge.py`), and C4's limits are fractions of
  it (`c4_slope_fraction_per_hour` 0.01, `c4_range_fraction` 0.10, in
  `judge.c4`). C2's reclaimable limit is max(2 segments,
  `c2_reclaimable_max_fraction` 0.10 × the node's allocated bytes)
  (`judge.c2`). At 8 GiB:

  | Limit | S (1 GiB) | L at 8 GiB, if the fraction is kept |
  | --- | --- | --- |
  | C4 slope of retained and allocated bytes, per node | 10.7 MB/h | 85.9 MB/h |
  | C4 range over its window, per node | 107 MB | 859 MB |
  | C2 reclaimable after the hold, per node | max(134 MB, 10 % of allocated: tens of MB in S) | max(134 MB, 10 % of allocated: up to several hundred MB) |

  Keeping the fractions is about eight times looser in bytes. A plan for
  L either keeps S's absolute limits (10.7 MB/h, 107 MB, and C2's
  bound in bytes at S's scale), or states the fraction as an explicit
  plan change with its reason, decided before LM. Until then "no
  judgement value loosened" is not claimed for L.
- **Test-directory caps per host**: the rows of §4.4 for the chosen
  option, each host's watchdog `test-dirs` rule on its own sum.
- **Run maximum 20 h**, stage maxima of §5.3; after L's M they may only
  go down (S's rule, r110-next-plan.md §5.2).
- **Approval window ≤ 24 h**, containing the run, its 30 min drain and the
  collection of a larger evidence set (§8): 20 + 0.5 + 1.5 = 22 h, 2.0 h
  after the run.
- **Evidence cap**: 10 GiB per run on the operator (S: 2 GiB), §8.
- **A host outage** (any of the three) ends the run: Incomplete or
  Inconclusive, its slot used, no retry under another name (r110-c5-plan.md
  §7). With processes on three hosts a reboot of any one is a stop.
- **Cross-host clocks**: each host's offset to the operator recorded at
  the preflight and in every sampler round; a run whose offsets exceed
  the margin the judge and the bound assume (L-T7) is not evaluable.

### 5.5 Conditions that depend on the reclaim

**S's stage-4 order cannot judge C1a or C1b at small objects
(established at S's scale).** S's stage 4 runs D1, then the fill to the
refusal, then waits for the quiet point (`Driver.s4`,
`benchmarks/linux/r110/driver.py`). r110-c5's CAP1 ran it at S's values
(`R_b` 105,876; r110-next-plan.md §15 "2026-12-13, r110-c5: M1 and CAP1 Complete; S's stage 4 cannot judge C1 at 1 KiB; r110-c5 closed (R-110 unresolved)" (PR #140)). Timed from D1's last delete:

| Event | Time |
| --- | --- |
| all 47,643 of D1's records reclaimed (gate row 13: 964 s after D1; row 14: 1,362 s) | before the refusal |
| C1b's deadline | 3,000 s |
| the refusal began | 5,455 s |
| the refusal ended | 5,480 s (25 s) |
| the quiet point recorded | 5,482 s |

On this timeline the judge gives **C1b Failed** (Inconclusive if its
counters were not sampled), a tools artifact: the driver records the
quiet point only after the fill, and `judge.c1b` fails a quiet point
after the deadline ("D1's chain over at …, after the deadline"), though
D1 was reclaimed long before it. It gives **C1a at best Inconclusive**
(Failed if reclaim refusals or errors rose): the refusal lasted 25 s
against `c1a_min_refusal_s` 600 s, and D1's reclaim was over before it began, so nothing of D1 could
be reclaimed during it. The user closed r110-c5 on this finding (CAP2 and
S1 not run). CAP1's other gate rows (11, 13, 14 and the churn) passed.

**L inherits it, worse**: at L the fill to the refusal takes about 3 h
after D1 (§5.3) against about 1.5 h at S. So **a changed stage-4 order is
a precondition of L** (§2, D13, L-T14), as a reviewed plan change made
for S first. One candidate: the fill to the refusal first, then D1 under
the refusal (deletes are never refused, `crates/storage-node/src/capacity.rs`
module doc), then the hold and the quiet point within C1b's deadline. What
such an order must also settle, before it is adopted:

- **the refusal must last through D1's reclaim**: C1a needs 10 % of D1's
  records reclaimed during the refusal, and D1's reclaim returns space,
  which can end the refusal early, as it did in the retest of 2026-11-21
  ("the space they returned ended the refusal about 3 min before D1
  matured", [risk register](../architecture/risks.md) R-110,
  [results](phase-4.1-r110-retest-results.md));
- **CAP's P1** is defined as D1 reclaimed with no refusal ("P1 keeps its
  refusal-free rule", r110-c5-plan.md §5; cohort accounting §6), so a CAP
  of the new order needs its P1 redefined and its bound reviewed again;
- the quiet point and C1b's deadline counted from D1's last delete, not
  from the fill.

**How the judge counts D1 today, and why it matters at 100/s** (H1 of
the first review). This holds under either order. `judge.c1b` takes D1's reclaimed records only from
`d1_done_ms`, D1's last acknowledged delete
(`d1_reclaimed_bound(samples, t_d, t_q + 2 * iv, …)` in
`benchmarks/linux/r110/judge.py`), and needs `3 × d1` of them; a
shortfall with the GC backlog and every node's pending records at 0 is
**Failed** ("records reclaimed by the quiet point, … needed"). `judge.c1a`
likewise counts only from the refusal's start, and the driver records
"D1's reclaims before the refusal do not count for C1"
(`driver.py`, stage 4). A record is reclaimable at least 1,200 s after its
delete, typically about 1,290 s (r110-next-plan.md §15 "CAP1" item 1). In
S, D1 took about 850 s (§6.4 there), so nothing of D1 could be reclaimed
before its end. **At 100/s, D1 takes 1,500 s**: the deletes of its first
300 s (up to 30,000 deletes, 90,000 records) can be reclaimed before
`d1_done_ms`, are then never counted, and C1b would fail with nothing
lost. Two ways, one of them required before LM (D12):

- **D1 faster than the reclaim lag**: D1's 150,000 deletes in under
  1,200 s needs at least 125/s with no margin, or about 134/s with S's
  allowance of one reclaim and one sample interval (75 s,
  r110-next-plan.md §15 "CAP1" R7). That is a per-step rate above the
  run's 100/s bucket (L-T6), and at D1 ≤ 165,000 (the ceiling) about
  147/s.
- **Count from D1's first delete** (L-T12): the reclaimed count taken
  from D1's first delete, and every subtraction from a quiet point
  before any write that could leave records: reconciliation's removals,
  node capacity refusals, the commit queue's refusals, and **PUTs that
  failed after placement with `TooManyRetries`**, bounded by
  `arca_gateway_meta_txn_exhausted_total` (process-wide, so an upper
  bound: r110-next-plan.md §15 "after c4 CAP1" item 5), 3 records each.
  The quiet point must rest on the **GC snapshot**, not only on the
  backlog gauge: H does not export the gauge's freshness, and it keeps
  its last value when its read fails (§15 "after c4 CAP1" item 5). Today
  stage 3 ends on `_quiet` (the gauge and the nodes' pending records);
  `_snapshot_quiet` (the leader's snapshot read after the wait began,
  nothing retired or pending, not truncated) is applied only at
  r110-c5's M points (`driver.py`). L-T12 adds it at the quiet point it
  counts from.

  Why nothing else can be counted. A reclaim removes a record a node
  holds as pending; a record becomes pending only when GC retires its
  generation. At the snapshot-quiet point no generation is retired or
  pending in the metadata and no node holds a pending record, so every
  record reclaimed later belongs to a generation retired later. In the
  span the only deletes are D1's (the baseline probe only reads); any
  other retirement is of a write that failed or was aborted, each kind
  with a counter subtracted above at 3 records per event, or an orphan
  reconciliation removed (subtracted one for one). Repair, migration and
  cache writes are not configured, and a rise of their counters leaves
  the phase not evaluable, as under the cohort accounting
  (r110-c5-plan.md §5; cohort accounting §2). So the
  bound counts **no more** of D1's records than were reclaimed, and,
  since its window contains today's `[d1_done_ms, quiet + 2 intervals]`,
  it counts **no fewer** than today's; with no write between the quiet
  point and D1's end (S's present order) its subtractions are today's.
  Under a changed order (D13) the fill and the hold write before and
  during D1, so the subtractions start at stage 3's snapshot-quiet point
  and cover every failed write of the fill: the bound is lower, never
  higher. This argument must be reviewed, with tests and mutation
  entries, as **not loosening** C1b.

**What of H1 still applies under the changed order.** D1 under the
refusal still lasts 1,500 s at 100/s, more than the 1,200 s lag, so the
first records can still be reclaimed before D1's last delete: D12 and
L-T12 still apply. What changes is the reasoning above (the fill's failed
writes now precede and accompany D1, so the subtraction window starts at
stage 3) and C1a, whose window is the refusal: with D1 inside the
refusal, D1's reclaim can fall inside it, provided the refusal lasts.

Recommended: L-T12, which keeps one bucket rate and S's meaning.

**C1b's deadline at L.** C1b's 3,000 s, counted from D1's last
acknowledged delete (r110-next-plan.md §6.4), is not loosened. With
L-T12, at 100/s, records become reclaimable from about 1,290 s after D1's
first delete, and the deadline is 4,500 s after it: 3,210 s for 450,000
records. (Without L-T12, only the reclaim after 1,500 s counts, the
shortfall above.)

| Reading | Records/s needed | Source of the rule |
| --- | --- | --- |
| continuous drain inside the window (with L-T12) | ≥ 140 | the arithmetic above |
| S's conservative gate form (all of D1 within 1,200 s) | ≥ 375 | r110-next-plan.md §6.4 |

Measured reclaim rates: 0.55 ms per record in a burst of 90,000 records on
an idle 10⁶ cluster, about 1,800/s (ADR-0033 §4, §5); 149/s held for an
hour, set by the workload (§4b); 107–213/s under churn and pressure
(§4c); at least 96.2/s over 60 s in r110-c3's M2 (§15 "S1 values" item 5).
**140/s lies inside the measured 107–213/s; the gate form's 375/s is
above all of it.** Either is a real risk, and a result if it fails, never
a reason to change C1b.

Stage 5: 2.25 × 10⁶ records become eligible at 300/s (100 deletes/s ×
3). After the reclaim ends, about 22 more minutes follow (a compaction
pass, C2's 600 s hold, C3a's 600 s window). If the reclaim keeps pace,
stage 5 is about 2.8 h; at 213/s about 3.7 h; at 149/s about 4.9 h,
inside the 300 min maximum only just.

GC must collect about 100 generations/s at 100 deletes/s, **above the
44–80 generations/s measured under churn and pressure** (ADR-0033 §4c,
where the workload set the rate, so not a measured limit); about
1,800–2,600/s in process on FoundationDB for 256 KiB to 1 MiB
generations (RFC-009 §6.20). Unmeasured at L's shape (R4).

Two product limits bound the observation at L's queue sizes:

- the GC snapshot counts at most 10,000 entries of each range
  (`GC_SNAPSHOT_CAP`, `crates/controller/src/process.rs`), and a truncated
  snapshot leaves a cohort phase not evaluable
  ([cohort accounting](r110-cohort-accounting.md) §4, §7). The cap
  matters only when a CAP base follows a cohort whose generations are
  still in their 600 s grace. The bases of S's shape follow quiet points
  (stage 3's end; D1's chain over, `_quiet`), where the queue is empty.
  It binds under a steady delete rate before a base: during D1 or stage 5
  at 100 deletes/s the queue holds about 60,000 entries, and under D5's
  50 + 50/s churn about 30,000 (50/s × 600 s), so a base there would be
  truncated;
- the backlog gauge counts at most 200,000 retired entries
  (`GC_BACKLOG_CAP`, same file); above it the gauge is a lower bound.

## 6. Time and budget

E durations at four bucket rates, with S's churn (5 + 5/s), stage 5
between "keeps pace" and 213 records/s (each with about 22 min after the
reclaim ends, §5.5), the scrub at 0.5–1.5 h, and 2.0 h of drain and
collection after the run (§5.4):

| Rate | Stage 3 | Stage 4 | Stage 5 | Stage 7 | **Run** | Run + drain + collection |
| --- | --- | --- | --- | --- | --- | --- |
| 20/s (S's) | 8.6 h | 17.9 h | 11.2 h | 18.0–19.0 h | **58–59 h** | about 60–61 h |
| 50/s | 3.6 h | 7.4 h | 4.9 h | 7.7–8.7 h | **26–27 h** | about 28–29 h |
| 100/s (P) | 1.9 h | 4.0 h | 2.8–3.7 h | 4.3–5.3 h | **15.6–17.4 h** | 17.6–19.4 h |
| 150/s | 1.4 h | 2.8 h | 2.1–3.7 h | 3.2–4.2 h | 12.0–14.6 h | 14.0–16.6 h |

- **At S's 20/s, L does not fit**: about 60 h, two and a half 24 h
  windows, and a run cannot span windows (r110-next-plan.md §5.2: the
  window contains the run). This is what §11 there meant by "more than
  one 24 h approval window at today's rates".
- **At 100/s it fits one 24 h window**, with about 4.6–6.4 h of the 24 h
  to spare after the run, its drain and its collection, **only if** the product sustains 100 requests/s of
  1 KiB objects through the passes and the refusal (M4), the reclaim
  keeps stage 5 near 3 h (§5.5) and the scrub stays near its E. None of
  the three is measured.
- If L's M shows that 100/s cannot be held, there are three ways, each a
  maintainer's decision (D3): a smaller L (fewer objects: then it is not
  10⁶ and does not verify the object scale); a run longer than 24 h under
  a new window rule (exposed to the outage rate of §3); or no L on these
  hosts. **An honest reading today is that L is feasible on this hardware
  only at about five times S's rate, which is unmeasured.**

Host-time budget for an L campaign (§7): at most 2 × 7 h for M and 2 ×
22 h for the CAP and L1 runs: **about 58 h** at most, in at least four
separate windows. Disk and memory as §4.4 and §4.5.

## 7. Runs and the campaign

Proposed shape (P), after r110-c5-plan.md §4, under its own campaign
name, ledger, evidence root and approvals:

| Run | Scale | Purpose | Maximum |
| --- | --- | --- | --- |
| **LM1** | ≤ 2 × 10⁵ objects (20 % of `R_b`, as M's 2 × 10⁴ was of S's), on L's layout, hosts, rate and concurrency, ≤ 6 × 10⁵ attempts | M1–M9 at L's placement (per host), `R_b` at the approved allotment, M4 at 100/s, M7 for the FoundationDB extrapolation, M6's scrub, the cross-host clock offsets, the snapshot's truncation | 6 h |
| LM2 | as LM1 | only after an LM1 not Complete | 6 h |
| **LCAP1** | L's stages and values | the reclaim's capacity at L's cohorts (P1 D1, P2 stage 5, P3 churn) under the cohort accounting, never judged; the gate rows 11, 13, 14 cannot be extrapolated from M (r110-c3's M2 measured no reclaim capacity, §15 "S1 values" item 5) | 20 h |
| **L1** | L | judged; only after a Complete LM and LCAP with the gate after them `MET` | 20 h |

Whether L needs its own CAP is an open decision (D4); the recommendation
keeps it, for the reason in the table.

A gate after LM, as S's (r110-next-plan.md §6.4) with L's values: the
FoundationDB size at `R_b` × 1.5 within its cap and its host's space;
each host's test directories within its space above the floor; each
host's memory at `R_b` within its available memory less 2 GiB; the run
within 20 h at M4's rates; stage 7 within its maximum; the C1b reading of
§5.5; the churn sustained. Anything unknown is not met.

## 8. Evidence size

| Item | Basis | L (E) |
| --- | --- | --- |
| Ledger | about 475 B per attempt (run 3, after-0.2.0) | 1.6 GB at 3.40 × 10⁶ attempts; 2.0 GB at 4.13 × 10⁶ |
| Gateway logs | 13.1 MB in M2, scaled by attempts to about 109 MB for S (§15 "S1 values" item 3): about 245 B per attempt | about 0.8–1.0 GB |
| Samples | about 20 KB per round on one host (run 3); more families since (r110-c5-plan.md §6) and three hosts | about 0.1–0.4 GB over 22 h (5,280 rounds) |
| Whole collection | r110-c3's CAP1 recorded 679,398,146 B (row B3) over its 408,791 attempts (§15 "after CAP1", row B1): about 1,662 B per attempt; r110-c5-plan.md §6 expects about 0.9 GB per CAP or S run, about 2,200 B per attempt at CAP1's count | **about 5.7–7.5 GB per L-scale run** at 3.40 × 10⁶ attempts (6.9–9.1 GB at 4.13 × 10⁶, D5), scaled by attempts |
| On the operator | the operator keeps each collection about twice (r110-next-plan.md §15 "CAP1" item 11) | 11–15 GB per run (up to about 18 GB with 50 + 50/s) on HOST_C's evidence file system (root, 89–109 GB free; r110-c3's CAP2 preflight used a 25.5 GB floor there) |

The maintainer's machine holds only a verified subset (its disk was 89 %
used, r110-next-plan.md §15 "after c4 CAP1" item 3). On the hosts, the
load host's data mount carries the ledger and logs during the run
(§4.4's 4 GiB row).

## 9. Tooling changes needed (not implemented here)

Each its own reviewed PR with tests and mutation entries, none loosening
a check (r110-next-plan.md §13). L-T11, L-T12 and L-T13 come from the
independent review of this design (H1–H3):

| # | Change |
| --- | --- |
| L-T1 | **Campaign and run IDs**: a new campaign name and run-ID pattern (for example campaign `r110-l`, run IDs `r110-l-<lm1\|lm2\|lcap1\|l1>-<UTC time>`), its own ledger and slot rules (§7), recognised by `campaign_of` and `label` (`benchmarks/linux/r110/campaign.py`, as `CAMPAIGN5`) |
| L-T2 | **Multi-host placement**: per-host roles in the configuration (today one `load_host` and every service on it, `example-c3-m1.json`); `remote.cluster_services` starting each node, gateway, controller and FoundationDB on its host with the private FoundationDB's address shared; per-host run directories with markers; per-host teardown; per-host preflight (retained directories, free space against each host's cap and floor, memory, other work streams) |
| L-T3 | **Guards and sampling on every test host**: the guard and sentinel on each, the heartbeat checked per host, the sampler's per-process RSS/CPU and `dir` targets per host, the watchdog's `test-dirs` per host |
| L-T4 | **Load**: L's rate, burst and concurrency from the approved configuration; several gateway endpoints in one process (supported) as the default; if several load processes are needed, a split of the one budget (rate, attempts, bytes, live set) between them, merged ledgers ordered by wall clock, and T8's churn windows on the merged clock |
| L-T5 | **Verification at 10⁶**: `Load.verify` without reading the whole ledger into memory (an on-disk index or a streaming pass); the judge and `derive-s` likewise on the operator |
| L-T6 | **Values**: L's fractions, ceilings, band, stage maxima, run maximum, caps and evidence cap from the approved configuration (today `driver.SETTINGS`, `STAGE_MAX_S`, `budget.DEFAULTS` hold S's and refuse others, r110-next-plan.md §13 T2); a per-step rate if D12 takes the faster D1. **Not** the judgement values: `judge.VALUES["allotment_bytes"]` (1 GiB) is not raised to 8 GiB by this item, because C4's and C2's limits scale with it (§5.4); that is L-T13 under D11 |
| L-T7 | **Clocks across hosts**: offsets recorded at the preflight and per sampler round; the judge's time comparisons and the cohort bound with a cross-host margin. The bound today assumes one host and one clock and refuses otherwise (cohort accounting §4: "A run whose processes are not on one host is not evaluable under this revision"): a revision of it, with its proof and model tests, is needed before an LCAP on O2 or O3 |
| L-T8 | **The gate after LM and LCAP** with per-host rows (space, memory) and L's limits, computed again at L1's claim, as `gate.py` does for S |
| L-T9 | **Collection** from three hosts within the window: per-host manifests, the 10 GiB evidence cap, `--log-cap` from LM's M9 so that no log is capped |
| L-T10 | **Snapshot and backlog at L's sizes**: the analysis waits for a base whose GC snapshot is not truncated (§5.5) and treats the 200,000 backlog cap as a lower bound; whether the product's 10,000 snapshot cap needs raising for L is a product question (D9) |
| L-T11 | **Every gateway and every node in the judge and the accounting**: today the judge reads `gateway0` only for the commit queue's and the nodes' capacity refusals (`judge._queue_refusals`, `judge.d1_reclaimed_bound`, and C2's attribution in `judge.c2`), and `c3a`, `c3b`, `c4`, `judge` and `judge_m` default to `gateways=("gateway0",)`; `accounting.py` reads `gateway0` and its process only; `cap.py` samples `gateway0` as a process (`PROCESSES`) and `analyse` and `judge_cap` default to `gateway0` and to four nodes (`judge_cap`'s default `node0`–`node3`); `remote.gateways()` returns `["gateway0"]`. With O2's two gateways, the refusals at gateway 1 would not be subtracted: a silent loosening. Every subtraction, admission check and process check is summed or checked over every configured gateway, and the node set comes from the configuration (six in O3), with tests that fail when a gateway or a node is left out |
| L-T12 | **C1b's counting at a D1 longer than the reclaim lag** (§5.5, D12; C1a's window, the refusal, is not changed by it): D1's reclaimed records from D1's first delete, recorded in the timeline; every subtraction, `meta_txn_exhausted` included (×3), from a quiet point resting on `_snapshot_quiet` at stage 3's end; a rise of the repair, migration or cache-write counters in the window leaves C1a and C1b not evaluable (in the judge, as the cohort accounting already does); with its "not loosening" argument reviewed, tests and mutation entries; or, if D12 chooses the faster D1, a per-step rate and a check that D1 ended before its first record could be reclaimed |
| L-T13 | **Judgement values at L's allotment** (§5.4, D11): either S's absolute limits pinned in bytes (C4's 10.7 MB/h and 107 MB, C2's reclaimable bound at S's scale) while `allotment_bytes` follows the allotment, or the fractions kept as a recorded plan change; the judge refuses any other combination |
| L-T14 | **Stage 4's order** (§5.5, D13), first for S: the driver's `s4` reordered (for example the fill to the refusal, then D1 under it, then the hold and the quiet point within C1b's deadline); `judge.c1a` and `judge.c1b` on the new timeline; CAP's P1 redefined for a D1 under refusal and the cohort bound reviewed again; the offline stage-path tests (r110-next-plan.md §15 "CAP1" item 8) on the new order, including a timeline shaped like r110-c5 CAP1's |

Testing on the hosts, as r110-next-plan.md §13.1: smoke scale only, own
areas, never a source of plan values.

## 10. Risks

| # | Risk | Effect | Mitigation in this design |
| --- | --- | --- | --- |
| R1 | **One virtualisation host** for all three VMs; seven outages in the 17 days to 2026-12-09 (§3) | a 20 h run on three hosts ends Incomplete or Inconclusive on any outage; no result is host-independent | one run per slot, no retry under another name; the outage rate since the BIOS update read before L's approval; the backup of evidence is not an independent failure domain (r110-c5-plan.md §8) |
| R2 | The private FoundationDB at 10⁶ larger than 6 GiB, or its memory above `--memory`; **HOST_A's memory** in O2 and O3 (the private FoundationDB, 1.2–6.4 GB by the two extrapolations, node0, the controller, a gateway and the system FoundationDB against about 5.35 GB, §4.5) | O2 and O3 do not fit on disk (§4.4) or in memory, or FoundationDB is killed | LM's M7 and M3 per host at 2 × 10⁵, the gate before any L-scale run; moving the controller or the gateway off HOST_A |
| R3 | 100 requests/s not sustained | L does not fit one window (§6) | LM's M4; the decision D3 |
| R4 | The reclaim below 140–375 records/s at D1, or below 300/s for stage 5; **GC below the about 100 generations/s L needs** (44–80/s measured under load, ADR-0033 §4c); the judge counting D1 from its end at 100/s | C1b Failed (falsely, without L-T12), or stage 5 over its maximum | L-T12; LCAP measures the reclaim and GC first; C1b is never changed (§5.5) |
| R5 | The load's memory during verification | the load host below its memory floor in stage 7 | L-T5 |
| R6 | The operator (driver, watchdog) on HOST_C with two storage nodes in every three-host option | a test-induced memory or disk stop on HOST_C also stops the monitor | per-host floors; an operator elsewhere is D6 |
| R7 | The private FoundationDB on HOST_A with its system FoundationDB; HOST_A stopped during ADR-0033's §4c run (cause Unknown) | a stop of HOST_A stops the metadata | `status minimal` only; the 7 % root floor; the watchdog's `system-fdb` rule as in the 0.2.0 campaign |
| R8 | Cross-host clocks | the cohort bound and the judge's times not valid | L-T7 |
| R9 | The GC snapshot's 10,000-entry cap | a CAP phase not evaluable | L-T10, D9 |
| R10 | First execution of L's program at its scale | a tooling fault in a 20 h run | the offline stage-path tests as CAP's (r110-next-plan.md §15 "CAP1" item 8), extended to three hosts; LM first |
| R11 | The judge and the accounting reading one gateway and four nodes | refusals at gateway 1 not subtracted (a silent loosening); O3's nodes 4 and 5 unread | L-T11 |
| R12 | Judgement limits that are fractions of the allotment | C4 and C2 about eight times looser in bytes at 8 GiB | D11, L-T13 |
| R13 | S's stage-4 order cannot judge C1a or C1b at small objects (established by r110-c5's CAP1, §5.5) | C1b Failed as a tools artifact, C1a Inconclusive, at S and at L | precondition 1 (§2), D13, L-T14 |

## 11. Open decisions for the maintainer

| # | Decision | Options | Recommended |
| --- | --- | --- | --- |
| D1 | Placement and layout | O2 (overlapping, S's layout, 10⁶ records on node0 and node1) or O3 (disjoint, 5 × 10⁵ per node, more margin) | O2 |
| D2 | What "10⁶" means | 10⁶ objects at the refusal (both options) or 10⁶ records on one node (O2 only) | both, with O2 |
| D3 | Rate and window | 100/s in a 24 h window; or a smaller L; or a run longer than 24 h; or no L on these hosts | 100/s, conditional on LM's M4 |
| D4 | An L CAP before L1 | keep (as r110-c5) or go to L1 after LM | keep |
| D5 | Churn | S's 5 + 5/s (about 0.7 % of `R_b` in the pipeline) or scaled to S's share, 50 + 50/s (about 6.6 %, 150 records/s, 4.13 × 10⁶ attempts) or at LCAP's measured capacity (ADR-0033 §6's hour) | 5 + 5/s, unless the maintainer wants ADR-0033 §6's criterion, then LCAP's capacity |
| D6 | The operator's place | HOST_C with nodes, or the maintainer's machine (disk 89 % used) | HOST_C, with R6 accepted |
| D7 | Failure domain | `node` (run 3, S) or `host` (O2's groups span three hosts) | `node` |
| D8 | The reconcile cycle | recorded only, or a criterion (for example the cycle inside the 900 s minimum orphan age and the 1,500 s settle, ADR-0033 §6) | recorded only; a criterion is a plan change made before LM |
| D9 | The product's GC snapshot cap (10,000) | keep (and wait for small bases) or raise it for L (a product change with its own review) | keep; revisit after LM |
| D10 | Budget | at most 4 counted runs, about 58 h of host time | as stated |
| D11 | C4's and C2's limits at 8 GiB | keep S's absolute limits in bytes (10.7 MB/h, 107 MB; C2's bound at S's scale), or keep the fractions of the allotment as an explicit plan change with its reason; decided before LM | S's absolute limits, so that nothing is loosened |
| D12 | D1 longer than the reclaim lag at 100/s | D1 at a per-step rate of at least about 134/s (147/s at the ceiling), or the judge counting from D1's first delete (L-T12) | L-T12 |
| D13 | Stage 4's order (a precondition, §2) | for example the fill to the refusal, then D1 under it; or another order that keeps D1's reclaim inside a refusal and the quiet point within C1b's deadline; a plan change for S first, reviewed, then L | decide with S's next campaign; L waits for it |

## 12. Recommended option

**O2**: run 3's overlapping layout with four 8 GiB nodes over the three
hosts (node0, the private FoundationDB, the controller and one gateway on
HOST_A; node1, a second gateway and the one load process on HOST_B; node2
and node3 with the operator on HOST_C), a 100/s bucket with burst 25 and
concurrency 32, S's stages and fractions at `R_b` ≈ 10⁶, S's churn,
run maximum 20 h in a 24 h window, the campaign LM1 → (LM2) → LCAP1 →
L1.

Why: it is the only fitting option that keeps the layout S verifies, so L
changes the scale, the placement and the rate but not the system's
shape; and it is the only one that puts 10⁶ records and their delete
reserve on one node, which is what the retest plan §3 names. Its margins
(2.81 GB on HOST_C, 3.76 GB on HOST_A) are smaller than O3's; if LM shows
the FoundationDB or the load's files larger than §4.4 assumes, **O3** is
the fallback, and if neither fits, L does not run on these hosts.

What has to be true, none measured yet: 100 requests/s held (M4), the
FoundationDB within 6 GiB at 10⁶ (M7), **each host's memory within its
limit, HOST_A's above all** (the private FoundationDB with node0, the
controller, a gateway and the system FoundationDB, §4.5; M3 per host),
the reclaim above about 140 records/s at D1 and near 300/s in stage 5,
**GC at about 100 generations/s**, above the 44–80/s measured under load
(LCAP), the load's memory through verification (L-T5), and no outage of
the virtualisation host for about 20 h. Before any of it: **the stage-4
order changed and an S Passed on it** (§2, D13, L-T14); before LM,
L-T11 (every gateway), L-T12 (D1's counting) and D11 (the judgement
limits).

## 13. Sources

r110-next-plan.md §1, §2, §4–§6, §9, §11–§13, §15 (records of
2026-12-03 to 2026-12-13); r110-c5-plan.md §3–§8;
r110-cohort-accounting.md §4, §6, §7;
[after-0.2.0](../release/after-0.2.0.md#r-110-next-step);
phase-4.1-r110-retest-plan.md §3, §4; phase-4.1-adr33.md §3–§6;
phase-4.1-adr34.md §1, §3, §6; phase-4.0-scalability.md §1, §7, §9, §17;
RFC-009 §6.20; `crates/storage-node/src/capacity.rs`;
`crates/controller/src/process.rs` (`GC_SNAPSHOT_CAP`, `GC_BACKLOG_CAP`);
`benchmarks/linux/r110/load.py`, `judge.py` (`VALUES`, `d1_reclaimed_bound`,
`c1a`, `c1b`, `c2`, `c4`), `driver.py` (stage 4, `_quiet`), `accounting.py`,
`cap.py`, `remote.py`, `campaign.py`, `example-c3-m1.json`.
