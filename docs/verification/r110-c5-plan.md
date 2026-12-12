# R-110, a fifth campaign: plan for approval (not started)

Status: **draft for the maintainer's approval** (2026-12-12). No campaign,
run ID, attempt ledger, configuration, approval, claim, preflight or
rehearsal exists for it, and no host has been contacted for it. Adopting
this plan starts nothing; §9 lists what must happen before any host
contact. R-110 stays open.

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

Neither changes S: its stages, order, scale, limits, stop rules and
acceptance criteria are those of r110-next-plan.md, unchanged.

## 2. The product candidate

- **H′**: the unpublished candidate built from `main` at or after PR #131
  (source SHA to be pinned in a §15 record of this plan, with its build
  record, as H was). It differs from H (`6fa65b39`) by the GC snapshot,
  the dependency updates since H (serde, serde_json, ecdsa,
  pin-project-lite) and a test-only module in the CLI (the tools' command
  lines parsed by the real parser); the storage node, gateway write
  path, GC, reclaim and admission code are H's.
- H's binary and build record stay as they are; H′ is a new build, never
  written over H's.
- H′ is not a release: no tag, no Release, no asset.

## 3. What can be reused from r110-c3's M2

M2 (`r110-c3-m2-20261202T201102Z`) stays `Complete` under its own rules;
its result, digest and ledger are unchanged. What follows is only whether
a value may serve this plan.

| Value (source) | Depends on what the closure found? | Observed then? | Use here |
| --- | --- | --- | --- |
| `R_b` 105,876 (M1, `derive_r_b`) | its points were taken "quiet" by the backlog gauge, which may be stale; but the derivation also requires each node's records to equal exactly (k+m) × the ledger's live objects, which a leftover generation would break | yes (records, ledger) | **planning value only**: the derivation's exactness check guards it on H; H′ is a new binary, so a new M measures it again (§4) |
| `shard_bytes_per_object` 1,536 (formula; M1 within 1 %) | no | yes | **reusable** as the formula; checked again by the new M |
| S's values (L0, D1, stage 4 max, L1, live) | follow `R_b` | — | **re-derived** from the new M's `R_b` |
| M4 rates (PUT, DELETE, GET at 20/s) | no (load-side) | yes | **planning value only** (budget, §6); the new M measures them |
| M5 reclaim and GC times | yes: reclaimed count without a cohort bound; no snapshot | no snapshot, no `meta_txn_exhausted` | **diagnostic only**; never a gate input (the gate's reclaim rows come from CAP) |
| M3 memory, M7 FoundationDB, M8 directories | the controller changes slightly (one read per GC pass) | yes | **planning value only**; re-measured |
| M6 scrub and manifests' times | no | yes | **planning value only**; re-measured |
| M9 evidence per attempt and per round | the revision samples about ten more values per round | yes | **planning value only**; re-measured |

No value is taken as 0 where M2 did not collect it. Every gate input of
this campaign comes from its own M and CAP.

## 4. Runs, order and purpose

At most **four counted runs**, each counted from its first host contact
(r110-next-plan.md §7's rule), no slot returned, no rerun under another
name:

1. **M1** on H′: M1–M9 as r110-next-plan.md §6, plus the families the
   cohort accounting reads. Outcome Complete / Incomplete / Not run.
2. **M2** only if M1 is not Complete (it takes S's second slot below: see
   4).
3. **CAP1**: S's stages at S's values from M's `R_b`, kind `cap`, never
   judged, under `ACCT_REVISION`.
4. **S1** only if CAP1 is Complete and the gate after M and CAP1 is
   `MET` (§5). If M2 was used, there is no CAP2: a CAP1 not Complete
   ends the campaign.
   Without M2, a CAP1 not Complete allows **CAP2** in slot 4 instead of
   S1 only if the plan's §15 records, before it, a cause found offline
   and a tools change reviewed as this one was; S1 then has no slot and
   the campaign ends after CAP2 with its result recorded.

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
- **Known risk to P2's evaluability:** P2 needs a snapshot before its
  first delete whose retired queue holds only generations of three
  records. A shard-free generation queued then (a `reserve_chunk`
  refusal while throttled) keeps P2 short of `3n`: not evaluable, never
  passed. CAP1 of r110-c4 had one GC backlog entry at P2's base. If this
  happens, the CAP is Incomplete and its slot used.
- **Not evaluable** whenever a term is unknown (a counter not sampled,
  the snapshot missing or truncated, a restart, a leadership change, a
  repair or migration write, the reconcile log not read whole). Unknown
  never passes.
- **CAP Complete:** every stage run to its end unstopped, no finding,
  every phase evaluable.
- **CAP → S:** CAP Complete and the gate after M and CAP `MET` (all 15
  conditions, B1–B3), computed again at S1's claim from the ledger's M and
  CAP evidence. S's acceptance criteria (C1a–C5, C3a's 600 s window,
  probes, deadlines) are unchanged.
- A CAP is never S's evidence; S's verdict comes only from S's run.

## 6. Budget (unchanged limits)

Per run, as r110-next-plan.md §5 and §9: live run ≤ 15 h (M ≤ 4 h), drain
and collection ≤ 30 min each, approval window ≤ 24 h, ≤ 500,000 attempts,
≤ 1 GiB of PUT bodies, 20 req/s, burst 5, concurrency 4, the probe's
reserved slot, churn 5,400 s with its window floors, the private
FoundationDB's and test directories' caps, the file systems' floors.
Campaign total at most four runs, about 50 h of host time at most.
Evidence about 0.9 GB per CAP or S run on the operator (CAP1 of r110-c4:
0.75 GB, plus about 10 values per sampler round more).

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

1. The maintainer approves this plan (a §15 record of it), including
   P2's refusal rules not being applied under the revision (§5).
2. H′'s source SHA and build pinned, its build record written apart from
   H's; the tools pinned (`tools_sha256`) at a merged commit with CI
   passing.
3. The campaign's ledger initialised; each run's configuration naming
   `ACCT_REVISION` and its approval, each with its own window, written
   and checked offline.
4. `campaign.py` today refuses `cohort_accounting` in every
   configuration (rehearsals included): accepting it for `r110-c5` is the
   tools change that follows the approval, reviewed and merged like the
   others. `r110-c5`'s run IDs must be sampled as the third campaign's
   are (the leadership, task-error and process targets the bound reads;
   `campaign.third`), checked when the configuration is validated.
5. A formal preflight per run (r110-next-plan.md §8).
