# R-110, a sixth campaign: plan (approved)

Status: **approved by the user on 2026-12-20** (this text as merged in
#236; r110-next-plan.md §15 "2026-12-20, a sixth campaign r110-c6"). Run
2026-12-20 to 2026-12-21. Written 2026-12-20 on the
refusal-first work of [r110-refusal-first-p1.md](r110-refusal-first-p1.md)
(merged in #235, main `8c3d92e6`). R-110 stays open. **Closed
2026-12-21:** M1 Complete, CAP1 Incomplete, CAP2 Complete, S1 Failed on C3b during a stall of
the shared storage under all three VMs (r110-next-plan.md §15 "r110-c6
closed"); followed by [r110-c7](r110-c7-plan.md).

It follows [r110-c5-plan.md](r110-c5-plan.md) (closed 2026-12-13 after M1
and CAP1) and changes only what §1 names. Everything not stated here is as
in r110-c5-plan.md and, through it, [r110-next-plan.md](r110-next-plan.md)
(§4 hosts and placement, §5 limits, §8 preflight, §9 caps and floors, §10
evidence, §12 judgement), unchanged. The closed campaigns, their run IDs,
ledgers, configurations, approvals, evidence and judgements stay as they
are; nothing here re-judges them.

## 1. Why a new campaign, and what changes

r110-c5 closed because S's stage 4 could not judge C1a or C1b at 1 KiB:
D1 ran before the fill, so D1's reclaim was over long before the refusal,
and the quiet point was checked only after C1b's deadline
(r110-next-plan.md §15 "r110-c5: M1 and CAP1 Complete"). Three changes,
all reviewed in [r110-refusal-first-p1.md](r110-refusal-first-p1.md):

1. **Stage 4 in the refusal-first order** (CAP and S): the fill until
   admission refuses, D1 under the refusal, the hold until the refusal
   ends, the quiet point from 1,500 s to 3,000 s after D1's last
   acknowledgement (`driver.Run.s4_refusal_first`, dispatched by the
   configuration's `stage4_order: refusal-first`).
2. **D1 = 3/40 of R_b** instead of 3/20 (decision D14a, 2026-12-19), so
   one full reclaim pass inside the refusal covers C1a's 10 %. L0, stage
   4's maximum, L1, the live set and every ceiling keep their formulas.
3. **P1R and row 13a** replace P1 for the CAP (the gate's row 13a: D1's
   progress inside the refusal), and **S's C1a and C1b read the cohort
   accounting** (P1R's progress and drain witnesses). So S runs under the
   cohort accounting revision too (r110-c5 accepted it for its CAP runs
   only).

S's other stages, criteria (C1a–C5, C3a's 600 s window, probes,
deadlines), stop rules, limits and the run's budget are unchanged.

## 2. The product candidate (decision D15)

R-110 is the release notes' open item for 0.4.0 ("space recovery under
sustained admission refusal (R-110) remain unverified"). Since H′
(`c229ae75`, r110-c5's candidate) main changed 86 files under `crates/`
(107 commits): the write path, staging, metadata ops including GC, the
gateway's admission. The families the cohort accounting reads are still
exported at 0.4.0 (`arca_controller_gc_snapshot_*`,
`arca_gateway_meta_txn_exhausted_total`,
`arca_gateway_refused_write_settle_timeouts_total`).

**Decided 2026-12-20: D15a** (the maintainer's answer to D15).

- **D15a (decided): v0.4.0.** The binary under test is the published
  release archive itself, `arca-lake-0.4.0-x86_64-unknown-linux-gnu.tar.gz`
  (sha256 `8677a633102f3b453baf6c781217460626df2740fb10001adf0268ad1bdbd312`,
  tag `v0.4.0`, `ec27c6e5`), built by `deploy/release/package.sh` with
  `--features fdb`, the build the tools run. Checked on the operator's
  machine on 2026-12-20: the archive matches the release's `.sha256`; its
  `BUILD-INFO.txt` names source commit
  `ec27c6e578304913933375c957ae3b49b20dd2f2` (tree clean) and binary sha256
  `81f9a528e95672063998918b5ee2982d19129e076b677f172de06c6ac395a948`, which
  the extracted `arca-lake` has; it needs GLIBC_2.39 (HOST_B: 2.43). The
  configuration's `binary` is that commit and sha256 with the archive's
  `archive_sha256`; the preflight extracts the archive on HOST_B and checks
  both (`remote._archive`). The tools already take it:
  binary kind `published-archive`, the approval's `candidate: "final"` and
  `archive_sha256`, as r110-c3's runs did; no candidate build on HOST_B and
  no new build record kind. A Passed S then speaks for the binary users
  download. The new M measures R_b again (H′'s 105,876 is a planning value
  only, as in r110-c5 §3).
- D15b (not chosen): H′ again, inheriting r110-c5's M1 (as r110-c4
  inherited r110-c3's M2). It would have saved one M (about 2 h) but
  verified code two releases old, and the inheritance rules
  (`inherited_m`) were written for r110-c4 only.

## 3. Values at the planning R_b

At R_b 105,876 (r110-c5 M1; the new M's R_b replaces it):

| value | formula | r110-c5 | this campaign |
| --- | --- | --- | --- |
| L0 | 3/5 R_b | 63,525 | 63,525 |
| D1 | 3/20 R_b (c5), **3/40 R_b** (c6) | 15,881 | **7,940** |
| stage 4 maximum | 3/5 R_b | 63,525 | 63,525 |
| L1 | 3/10 R_b | 31,762 | 31,762 |
| live set | 2 × L0 | 127,050 | 127,050 |
| stage 5's baseline deletes | L0 − L1 − D1 | 15,882 | 23,823 |
| C1a's 10 % (records) | 0.1 × 3 × D1 | 4,764 | 2,382 |

The fill is expected to add about 38,200 keys (**E**, r110-refusal-first-p1
§7) instead of r110-c5's 54,098, so stage 5 deletes about 62,000 keys
(r110-c5's P2: 69,908). The gate's attempt model is unchanged (446,170 of
500,000 at this R_b; D1 cancels in it).

## 4. Runs, order and purpose

At most **five counted runs**, each counted from its first host contact, no
slot returned or reallocated, no rerun under another name, as r110-c5 §4:

| Run | When |
| --- | --- |
| **M1** on the candidate | first: items M1–M9 of r110-next-plan.md §6, its points on a quiet GC snapshot; Complete / Incomplete / Not run |
| **M2** | only after an M1 recorded as not Complete, before any CAP or S; its approval names M1 |
| **CAP1** | only after a Complete M: S's stages at this campaign's values from that M's R_b, stage 4 refusal-first, kind `cap`, never judged, under `ACCT_REVISION` |
| **CAP2** | only after a CAP1 not Complete, or Complete with only row 13a missed (below), before S1; its approval names CAP1 with the cause found offline and any tools change, reviewed, recorded in r110-next-plan.md §15 first |
| **S1** | only after a Complete M and a Complete CAP with the gate after M and that CAP `MET` (all rows, 13a included), computed again at its claim; stage 4 refusal-first, under `ACCT_REVISION` |

- CAP1 Complete with its CAP rows 11, 13, 14 and the churn passed and row
  13a failed or not evaluable (computed again from CAP1's evidence at
  CAP2's claim, `check_c6_cap2`): CAP2 is allowed once (row 13a depends on
  reclaim-pass timing, r110-refusal-first-p1 §2); a second row-13a miss
  ends the campaign. The gate's other rows need S1's configuration and
  are judged only at S1's claim; any of them not `MET` ends the campaign,
  as in r110-c5.
- Run IDs `r110-c6-<m1|m2|cap1|cap2|s1>-<UTC time>`; the campaign's own
  ledger, evidence root and approvals.

### 4.1 A CAP re-judged once its capped logs are collected whole (2026-12-21)

The maintainer's decision after CAP2 (r110-next-plan.md §15, "r110-c6
CAP2"): CAP1 and CAP2 were launched without the collection limits this
campaign sets at S's scale (`--log-cap 256M --log-total-cap 512M`), so the
gateway's log was capped at 64 MiB and each run's verdict was Incomplete
for its evidence alone. The judging rules do not change; what is added:

- **`driver.py rejudge <config>`** (local, `campaign.rejudge`), for
  r110-c6's CAP runs only, once each: its single verdict line Incomplete
  with the `result.json` it recorded; in that result no finding, no stop,
  and nothing missing but the evidence, whose one failure is the
  collection's, every entry of which (the timeline's whole list, not the
  result's first five) a log capped at collection; the run's collection
  since completed (`collect` with the limits): every capped log saved
  whole (the saved copy hashed again, its sha256 the one the collection
  recorded for the host's file), and each earlier capped copy its last
  bytes; and the same judge (`cap.judge_cap`) on the saved evidence
  giving that result Complete, every other field equal.
- The re-judged result is written beside the original
  (`rejudged-result.json`, naming the original's sha256, the manifest's
  and the logs), never over it; a new verdict line names it
  (`rejudge`). The ledger's verdict, S1's claim and the gate read it
  (`gate.Run` takes it only as a re-judgment of that `result.json`). An
  attempt that ended between the file and its line is finished only with
  the same bytes. The manifest's sha256 in the record is informational (a
  later `teardown` collection rewrites the manifest).
- No slot is returned or added; the re-judgment is not a run. Any other
  missing part (a phase not evaluable, a finding, a stop) is never
  re-judged: CAP1 stays Incomplete (P2).
- **Collection limits enforced:** the driver refuses `run`, `collect` and
  `teardown` of CAP2 and S1 without `--log-cap` ≥ 256M and
  `--log-total-cap` ≥ 512M.

## 5. When a CAP leads to S

- **P1R evaluable:** r110-refusal-first-p1.md §4 (refusal before D1, the
  bracket of at least 600 s, the bound over the whole ledger, the progress
  and drain witnesses). P2 and P3 as in r110-c5 §5.
- **CAP Complete:** every stage to its end unstopped, no finding, every
  phase evaluable (P1R, P2, P3).
- **CAP → S:** CAP Complete and the gate `MET`: r110-c5's rows, row 13 on
  P1R's drain witness, row 14, and **row 13a PASS**.
- S's verdict comes only from S's run; a CAP is never S's evidence.

## 6. Time, hosts and cost

Estimates from r110-c5's runs (M1 1 h 51 min, CAP1 8.0 h) and the new stage
4 (fill about 3,820 s, D1 about 400 s, the quiet point by at most 3,000 s
after D1: about 7,300 s against CAP1's 6,286 s):

| run | live run | with preflight, collection, teardown |
| --- | --- | --- |
| M1 | about 2 h | about 2.5 h |
| CAP1 | about 8.5 h | about 9.5 h |
| S1 | about 8.5 h | about 9.5 h |
| **M1 → CAP1 → S1** | about 19 h | **about 22 h**, plus review between runs |
| at most five runs | — | about 65 h (limits as r110-c5 §6) |

- **Limits fit the new order** (checked offline on 2026-12-20 with r110-c5
  CAP1's configuration adapted to this campaign, which validates and runs
  stage 4 as `s4_refusal_first`): stage 4 at most about 6,600 s (the fill
  capped at 63,525 PUTs at 20/s, 3,176 s; D1's 7,940 deletes, 397 s; the
  quiet point by 3,000 s after D1's last acknowledgement, the hold inside
  it) against stage 4's maximum of 12,000 s; the run's 54,000 s and the
  500,000 attempts (`att_m` 446,170) unchanged.
- **Hosts:** as r110-c5 (operator and evidence on HOST_C, every test process
  on HOST_B, nothing on HOST_A). HOST_B's data mount had 98 GB free on
  2026-12-20 (read only), against about 21 GB per CAP or S run. The three
  VMs share one virtualisation host: one outage stops a run (Incomplete,
  slot used).
- **Cost:** no cloud resource; host time only. No candidate build (D15a:
  the published archive).

## 7. Missing data, faults, operator and evidence

As r110-c5 §7 and §8, unchanged. In addition (r110-refusal-first-p1 §6):
in stage 4 neither a natural recovery nor a gap in the admission samples
stops the run; the hold ends, the bracket is invalid if there was a gap,
and the driver still waits for D1's quiet point.

## 8. Before any host contact

1. This plan approved by the maintainer (D15 decided: D15a); the approval
   recorded in r110-next-plan.md §15 before any host contact: done
   2026-12-20.
2. PR #235 (refusal-first design and tools) merged: done, main `8c3d92e6`.
3. **The campaign's tools change**, reviewed and merged like r110-c5's
   (#236; tests in `tests/test_c6.py`; reviewed independently once, its
   findings addressed). S1's gate takes the
   campaign's last Complete CAP (CAP2 after a CAP1 whose row 13a did not
   pass); `check_c6_cap2` computes CAP1's rows again from its evidence at
   CAP2's claim:
   - `r110-c6`'s name, run-ID pattern, ledger and the slot rules of §4
     (CAP2 also after a row-13a miss), sampled as r110-c5's runs are;
   - S's fractions keyed by campaign (`S_FRACTIONS_BY_CAMPAIGN` through
     `s_fractions(camp)`, read by `s_values`, the gate's row 4 and the S/CAP
     configuration checks), D1 = 3/40 for `r110-c6` only;
   - `stage4_order: refusal-first` required for its CAP and S runs and
     refused elsewhere; `cohort_accounting` required for its CAP and S
     runs;
   - the gate's CAP row requiring row 13a PASS; S1's claim computing it
     again;
   - the configuration and approval naming this plan's §15 record.
4. The v0.4.0 archive pinned by its sha256 (D15a) and checked on HOST_B
   against the release's `.sha256`; the tools pinned (`tools_sha256`) at a merged commit with CI
   passing.
5. The campaign's ledger initialised in its own directory; each run's
   configuration and approval written and checked offline; a formal
   preflight per run.

## 9. Known limits

- That the stage-5 analogue's timing carries over to D1 is an estimate
  (r110-refusal-first-p1 §2); row 13a measures it.
- D14a reduces, does not remove, the chance that the second reclaim pass
  is read after the refusal's bracket ends.
- A Passed S verifies the record-bound step at about 10⁵ objects, not
  R-110; at L's scale this order cannot reach C1a's 10 % (one pass is about
  5 % of L's D1), so L needs its own answer (D13).
