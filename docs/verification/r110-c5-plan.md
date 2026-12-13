# R-110, a fifth campaign: plan (approved; closed 2026-12-13 after M1 and CAP1)

Status: **closed on 2026-12-13** after M1 and CAP1, both Complete; CAP2
and S1 not run (r110-next-plan.md §15 "r110-c5: M1 and CAP1 Complete;
S's stage 4 cannot judge C1 at 1 KiB"). Before that: **revised to the user's decisions of 2026-12-12** (five slots,
CAP2 then S1 allowed; P2's evaluability risk mitigated first, §5; P2's
refusal rules not applied under the revision), recorded in
r110-next-plan.md §15; **approved by the user on 2026-12-12** (this text
as merged in #135, recorded in §15). No run ID, attempt ledger,
configuration, per-run approval, claim, preflight or rehearsal exists for
it yet, and no host has been
contacted for it; §9 lists what must happen before any host contact.
R-110 stays open.

It follows [r110-next-plan.md](r110-next-plan.md) (the third and fourth
campaigns, both closed, §15 there) and uses the cohort accounting of
[r110-cohort-accounting.md](r110-cohort-accounting.md). Everything not
stated here is as in r110-next-plan.md (§4 hosts and placement, §5 limits,
§8 preflight, §9 caps and floors, §10 evidence, §12 judgement), unchanged.

## 1. Why a new campaign

r110-c4 closed with R-110 unresolved: its CAP1 could not show which
records its reclaimed count held (r110-next-plan.md §15 "2026-12-12").
Since then:

- the controller exports a GC snapshot (the retired queue and the pending
  index in one read, with its times; PR #131), observation only;
- the tools measure P1 and P2 by a lower bound of the cohort's records,
  never above the truth, checked against an independent model of
  generations and shard records (`accounting.py`, the cohort accounting
  revision `campaign.ACCT_REVISION`).

Neither changes S: its stages, order, formulas, limits, stop rules and
acceptance criteria are those of r110-next-plan.md, unchanged. S's values
(its scale) are derived again by the same formulas from the new M's
`R_b`.

## 2. The product candidate

- **H′**: the unpublished candidate built from `main` at or after PR #134
  (a build before #134 exports no shardless count, and the bound then
  gives none; source SHA to be pinned in a §15 record of this plan, with its build
  record, as H was). It differs from H (`6fa65b39`) by the GC snapshot,
  the dependency updates since H (serde, serde_json, ecdsa,
  pin-project-lite) and a test-only module in the CLI (the tools' command
  lines parsed by the real parser). The storage node, the gateway's write
  path, reclaim and admission are H's code; GC's decisions are H's, with
  one more read transaction at the end of each completed GC pass (the
  snapshot: the retired queue and pending index counted, and the first
  256 retired generations checked for a chunk record, a cache placement
  and a multipart root header; CI FoundationDB sample p50 49 ms per 30 s
  pass).
- H's binary and build record stay as they are; H′ is a new build, never
  written over H's.
- H′ is not a release: no tag, no Release, no asset.

## 3. What can be reused from r110-c3's M2

M2 (`r110-c3-m2-20261202T201102Z`) stays `Complete` under its own rules;
its result, digest and ledger are unchanged. What follows is only whether
a value may serve this plan.

| Value (source) | Depends on what the closure found? | Observed then? | Use here |
| --- | --- | --- | --- |
| `R_b` 105,876 (item M1, `derive_r_b`) | its points were taken "quiet" by the backlog gauge, which may be stale. The derivation requires the nodes' summed records' *increase* from point 0 to equal (k+m) × the ledger's live objects' increase: a generation left over at every point is absorbed (it shifts both points alike), one collected between points breaks the equality and the derivation refuses (Underived); either way `R_b` is not biased by it | yes (records, ledger) | **planning value only**; H′ is a new binary, so the new M measures it again (§4), its points also requiring a fresh GC snapshot with nothing queued or pending (§9) |
| `shard_bytes_per_object` 1,536 (formula; item M1 within 1 %) | no | yes | **reusable** as the formula; checked again by the new M |
| S's values (L0, D1, stage 4 max, L1, live) | follow `R_b` | — | **re-derived** by the same formulas from the new M's `R_b` |
| item M4 rates (PUT, DELETE, GET at 20/s) | no (load-side) | yes | **planning value only** (budget, §6); the new M measures them |
| item M5 reclaim and GC times | yes: reclaimed count without a cohort bound; no snapshot | no snapshot, no `meta_txn_exhausted` | **diagnostic only**; never a gate input (the gate's reclaim rows come from CAP) |
| items M3 memory, M7 FoundationDB, M8 directories | the controller changes slightly (one read per GC pass) | yes | **planning value only**; re-measured |
| item M6 scrub and manifests' times | no | yes | **planning value only**; re-measured |
| item M9 evidence per attempt and per round | the revision samples about ten more values per round | yes | **planning value only**; re-measured |

No value is taken as 0 where M2 did not collect it. Every gate input of
this campaign comes from its own M and CAP.

## 4. Runs, order and purpose

At most **five counted runs**, each counted from its first host contact
(r110-next-plan.md §7's rule), no slot returned or reallocated, no rerun
under another name. A slot is the run's place in the ledger (the runs not
run take none):

| Run | When (`campaign._slot_c5`) |
| --- | --- |
| **M1** on H′ | first: items M1–M9 of r110-next-plan.md §6, plus the families the cohort accounting reads, its points on a quiet GC snapshot; outcome Complete / Incomplete / Not run |
| **M2** | only after an M1 recorded as not Complete, before any CAP or S; its approval names M1 (rerun record) |
| **CAP1** | only after a Complete M (M2's when it ran): S's stages at S's values from that M's `R_b`, kind `cap`, never judged, under `ACCT_REVISION` |
| **CAP2** | only after a CAP1 recorded as not Complete, before S1; its approval names CAP1 (rerun record: cause, change, hypothesis), and the plan's §15 records before it the cause found offline and any tools change, reviewed as this one was |
| **S1** | only after a Complete M and a Complete CAP (CAP1 or CAP2) with the gate after M and that CAP `MET` (§5), computed again at its claim |

- **CAP1 Complete but the gate not `MET`**: the campaign ends; no CAP2.
- **M not Complete after M2, or CAP2 not Complete**: the campaign ends.

Run IDs `r110-c5-<m1|m2|cap1|cap2|s1>-<UTC time>`; the campaign's own
ledger, evidence root and approvals. Nothing of r110-c3 or r110-c4 is a
run of it.

## 5. When a cohort is complete, and when CAP leads to S

- **Cohort complete (P1, P2):** the first controller sample at which the
  bound `LB(t)` of r110-cohort-accounting.md §4 is at least `3n`, every
  term known, and R5's sampling, restart, leadership and fence checks
  hold over the window. P1 keeps its refusal-free rule. P3 keeps its
  rules (the churn's trend).
- **P2's refusal rules are not applied** under the revision (a refusal
  adds no record the bound misses); P2's admission course is recorded.
  This changes what CAP's P2 accepts and is part of what the maintainer
  approves here (§9).
- **P2's evaluability risk, mitigated (#134):** P2 needs a snapshot
  before its first delete. Generations a `reserve_chunk` refusal left in
  its queue (no chunk record) are now counted by the snapshot and taken
  out of the bound (`S`); a model case shaped like S's P2 is evaluable
  with it and never without. What remains: a generation in that queue
  with a chunk record and fewer than three records (a write failed after
  a partial placement) still keeps P2 short: not evaluable, never passed,
  the CAP Incomplete and its slot used.
- **Not evaluable** whenever a term is unknown (a counter not sampled,
  the snapshot missing or truncated, a restart, a leadership change, a
  repair or migration write, the reconcile log not read whole). Unknown
  never passes.
- **CAP Complete:** every stage run to its end unstopped, no finding,
  every phase evaluable.
- **CAP → S:** CAP Complete and the gate after M and CAP `MET`: all 15
  conditions, B1–B3, and the gate's own CAP row (CAP Complete, every
  phase evaluable), computed again at S1's claim from the ledger's M and
  CAP evidence. S's acceptance criteria (C1a–C5, C3a's 600 s window,
  probes, deadlines) are unchanged.
- A CAP is never S's evidence; S's verdict comes only from S's run.

## 6. Budget (unchanged limits)

Per run, as r110-next-plan.md §5 and §9: live run ≤ 15 h (M ≤ 4 h), drain
and collection ≤ 30 min each, approval window ≤ 24 h, ≤ 500,000 attempts,
≤ 1 GiB of PUT bodies, 20 req/s, burst 5, concurrency 4, the probe's
reserved slot, churn 5,400 s with its window floors, the private
FoundationDB's and test directories' caps, the file systems' floors.
Campaign total at most five runs, about 65 h of host time at most (two
M of ≤ 4 h, three CAP or S of ≤ 15 h, each with ≤ 1 h of drain and
collection). Disk: HOST_B's data mount has 30.5 GB free after the user's
approved clean-up of 2026-12-12 against about 20.9 GB a CAP or S run
needs; each run's directory (about 1.1 GB) is kept until its evidence is
collected and verified on HOST_C.
Evidence on the operator about 0.9 GB per CAP or S run, within B3's
2 GiB row: r110-c3's CAP1 recorded 679,398,146 B (row B3), and the
revision samples about ten more values per sampler round.

## 7. Missing data, faults and unfinished runs

- A value not sampled, a gap, a reset or a restart: the affected phase or
  row is not evaluable (never 0, never passed).
- A host outage, a stop rule, a guard or watchdog stop, or an operator
  failure: the run is Incomplete (CAP, M) or Inconclusive (S), its slot
  consumed, its evidence kept, no retry under another name.
- A stage over its maximum: the run stops there.

## 8. Operator, monitoring, stop paths, evidence

As in r110-c4: operator HOST_C, every test process on HOST_B, the driver
in a terminal multiplexer on HOST_C, the watchdog, guard, sentinel and
heartbeat on, read-only monitoring from the maintainer's machine with
time-limited connections, each contact logged before it. Evidence is
collected before teardown and backed up in the operator area with a
verified manifest. **That backup is on the same host and the same
virtualisation host as the originals: not an independent failure
domain.** An independent store needs its own approval; none is assumed.

## 9. Before any host contact

1. The plan adopted (the user's decisions of 2026-12-12, recorded in
   r110-next-plan.md §15), including P2's refusal rules not being applied
   under the revision (§5); then the user's approval of this revised
   text, recorded in §15 before any host contact. Done (2026-12-12).
2. H′'s source SHA and build pinned, its build record written apart from
   H's; the tools pinned (`tools_sha256`) at a merged commit with CI
   passing.
3. The campaign's ledger initialised, in its own directory apart from
   r110-c3's and r110-c4's ledgers and evidence (the tools check the
   ledger's campaign, not its path: the operator keeps them apart); each
   run's configuration and approval, each with its own window, written
   and checked offline; each CAP run's configuration and approval naming
   `ACCT_REVISION`, M's and S1's never.
4. **The campaign's tools change** (`campaign.CAMPAIGN5` and its rules,
   `tests/test_c5.py`, mutation entries `c5:`), reviewed and merged like
   the others:
   - `r110-c5`'s campaign name and run-ID pattern (m1, m2, cap1, cap2,
     s1), recognised by `label` and `campaign_of`, and sampled as the
     third campaign's runs are (`third`: the leadership, task-error and
     process targets the bound reads);
   - its own ledger, the five runs and their rules of §4, no slot
     returned;
   - every run of the campaign (M, CAP, S) sampling the families the
     bound reads (the GC snapshot, reconcile errors, `meta_txn_exhausted`,
     the settle-timeout counter), tied to the campaign, not to
     `cohort_accounting`;
   - its configurations and approvals naming the campaign and this
     plan's record; `cohort_accounting` (the P1/P2 bound) accepted for its
     CAP runs only and refused everywhere else (S's verdict never reads
     it);
   - a CAP's claim (preflight included) refused unless its `r_b` is the
     one derived from the campaign's own M's recorded evidence (S's values
     follow from it; that evidence must be on the operator before CAP1's
     preflight),
     and the gate's row 4 failing a CAP at another `r_b`;
   - the gate and S1's claim computed again from the campaign's own M
     and CAP (not r110-c4's inherited M2 pin);
   - M's points requiring the leader's GC snapshot, read after the point's
     wait began, with nothing retired or pending and not truncated, in
     addition to the existing quiet checks; each point records that
     snapshot in the timeline (a snapshot that never gets quiet ends the
     stage at its maximum: M Incomplete).
   - Optionally, an uncounted rehearsal of M's stages under the revision
     on H′ (refused today), if the maintainer wants the new families
     sampled on a host before M1.
5. A formal preflight per run (r110-next-plan.md §8).
