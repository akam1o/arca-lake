"""The third R-110 campaign (docs/verification/r110-next-plan.md): its run
IDs, its values, its approvals and its attempt ledger (T1, T2, T6, T7).

Run IDs (§7): ``r110-c3-m<n>-<UTC time>`` for the pre-measurement M (n 1
or 2), ``r110-c3-s<n>-<UTC time>`` for the small-object stage S (n 1 to
3) and ``r110-c3-cap1-<UTC time>`` for CAP1, the reclaim capacity
measurement (§15 "CAP1"; kind ``cap``: S's stages at S1's values, never
judged for R-110, its data never S's), and ``r110-c3-cap2-<UTC time>`` for
CAP2, its one re-measurement under the corrected rules (§15 "after CAP1:
corrected rules"). The label (``m1``, ``m2``, ``cap1``, ``cap2``, ``s1``,
``s2``, ``s3``) names the run; the time only tells attempts apart.

The attempt ledger (§7): one file at the path the approved configuration
names (``attempt_ledger``), the same for every run of the campaign and
independent of any evidence root. It is created once, by ``init`` (which
refuses if it exists), never by a run: a missing ledger refuses
everything. One JSON line per event (``init``, ``contact``, ``verdict``),
each naming its sequence number and the sha256 of the line before it,
appended under a lock and ``fsync``ed. Every approval of a preflight or a
run names the ledger's head when it was approved (``ledger_anchor``:
sequence number and sha256 of that line); ``claim`` refuses unless that
line is in the ledger unchanged and every line after it is the same run's
(its own preflights): a ledger deleted, re-created or truncated does not
match an approval written before it. A ``contact`` line is written before
a preflight's or a run's first contact with a host: from then on the
run's slot is consumed, whatever follows (a failed preflight, an abort, an
operator failure). A run's preflight and the run itself share one slot
(the same run ID). At most ``MAX_RUNS`` run IDs, ever: a new session, a
new time in the run ID or a new evidence root adds none. A ledger that
cannot be read, whose chain is broken, or that misses a run found in the
evidence root refuses everything. Order: M1 first; M2 only when M1 is not
Complete, and it takes S3's slot; CAP1 only after a Complete M and before
any S, and it takes S2's slot; under the revision (``REVISION``) CAP2
only after a CAP1 that is not Complete, in slot 4, and S1 only after a
Complete CAP2 (its result.json as recorded) and with the gate after M and
CAP2 met (``check_gate``: S1's approval names CAP2's result and the gate's
record), in slot 5; never S2 or S3 (CAP1 took S2's slot, and S has no
rerun: §15 "CAP1").

A run's outcome for these rules is the ledger's ``verdict`` line whose
saved ``result.json`` still has its recorded sha256 and outcome, or a
``close`` line for a run that left no result (never Passed or Complete).
M's outcome (§6.3) is ``Complete`` or ``Incomplete`` (or ``Not run``),
never ``Passed``; so is CAP1's (``cap.judge_cap``: never judged for
R-110).

The fourth campaign, ``r110-c4`` (§15 "2026-12-10, a new campaign r110-c4:
CAP up to twice and S1, M2's values inherited"): run IDs
``r110-c4-<cap1|cap2|s1>-<UTC time>``, the same stages, values and limits,
its own attempt ledger (its ``init`` line names ``r110-c4``) and its own
approvals (naming the campaign and that record). No M: every run names
r110-c3's M2 as ``inherited_m``, pinned here (``INHERITED_M``) and verified
at every claim against r110-c3's final ledger and M2's evidence, read only
(``check_inherited_m``). At most three slots: CAP1 first; CAP2 only after a
CAP1 recorded as not Complete; S1 only after a Complete CAP of the campaign
with the gate after M2 and that CAP met. A campaign's ledger, configuration
or approval never claims another campaign's slot.
"""

import contextlib
import datetime
import fcntl
import fractions
import hashlib
import json
import math
import os
import re

from . import budget, candidate, common, judge, ledger as ledger_mod

CAMPAIGN = "r110-c3"
RUN_ID = re.compile(r"r110-c3-(m[12]|s[123]|cap[12])-([0-9]{8}T[0-9]{6}Z)")
MAX_RUNS = 4
# The one revision of §7's slots (§15 "2026-12-07, after CAP1: corrected
# rules, CAP2 (slot 4) and S1 (slot 5)"; the user's instruction of
# 2026-12-07): after an Incomplete CAP1, slot 4 is CAP2 (S1's, reallocated)
# and one slot is added, slot 5, for S1 only, after a Complete CAP2 and with
# the gate after M and CAP2 met. Five slots at most, in the same campaign;
# no CAP3, no S2 or S3, no other M; slot 5 never for a CAP2 retry; a
# consumed slot never returns. CAP2's and S1's approvals and configurations
# name it (``campaign_revision``), exactly; an approval of the earlier rule
# (four slots) never takes slot 5.
REVISION_RECORD = "2026-12-07, after CAP1: corrected rules, CAP2 (slot 4) and S1 (slot 5)"
REVISION = {"record": REVISION_RECORD, "max_runs": 5, "slots": {"cap2": 4, "s1": 5}}
# Never claimed: the documentation-only S1 configuration of §15 "after CAP1:
# Incomplete" item 5 (its run ID and sha256).
RETIRED = {"r110-c3-s1-20261204T230131Z", "0850d887d8a744b5d02b70e419e73fa175121b3084946782a2648127e353c0d8"}
GENESIS = "0" * 64
COMPLETE, INCOMPLETE, NOT_RUN = "Complete", "Incomplete", "Not run"
# Each run after the first names the run it follows (its rerun record).
PREVIOUS = {"m2": "m1", "s2": "s1", "s3": "s2"}
RERUN_FIELDS = ("previous_run_id", "cause", "change", "hypothesis")
PIN_ITEMS = ("archive", "tools", "binary")

# The fourth campaign (§15 "2026-12-10, a new campaign r110-c4: CAP up to
# twice and S1, M2's values inherited"; the user's decisions of 2026-12-10).
CAMPAIGN4 = "r110-c4"
C4_RECORD = "2026-12-10, a new campaign r110-c4: CAP up to twice and S1, M2's values inherited"
RUN_ID4 = re.compile(r"r110-c4-(cap[12]|s1)-([0-9]{8}T[0-9]{6}Z)")
C4_MAX_RUNS = 3
# The cohort accounting revision (docs/verification/r110-cohort-accounting.md
# §6; cap.py, accounting.py): named by a configuration of a future campaign
# under its own plan and approval. r110-c3 and r110-c4 are closed: none of
# their runs takes it, so implementing it makes neither runnable again.
ACCT_RECORD = "2026-12-12, cohort accounting: P1 and P2 by a lower bound of the cohort's records"
ACCT_REVISION = {"record": ACCT_RECORD, "phases": ["P1", "P2"], "needs": "the controller's GC snapshot"}
# The run's closure (docs/verification/r110-cohort-accounting.md §4.1): the
# bound's RC term at most what the end of the run leaves for it. r110-c6's
# CAP2 and S1 only (r110-next-plan.md §15, after r110-c6's CAP1).
CLOSURE_RECORD = "2026-12-20, cohort accounting: RC bounded by the run's closure"
CLOSURE_REVISION = {"record": CLOSURE_RECORD, "term": "RC", "needs": "a quiet end of the run"}
# A CAP re-judged after its capped logs were collected whole (r110-next-plan.md
# §15, after r110-c6's CAP2): r110-c6's CAP runs only, the same judge, the
# result in its own file and its own verdict line.
REJUDGE_RECORD = "2026-12-21, r110-c6: a CAP re-judged once its capped logs are collected whole"
REJUDGED_FILE = "rejudged-result.json"
CAPPED = re.compile(r"(.+): capped at (\d+) bytes \(its last bytes saved\)")
# The collection limits r110-c6's CAP2 and S1 run under (§15 "the gate after
# M": the gateway's log at S's scale, about 109 MB).
MIN_LOG_CAP, MIN_LOG_TOTAL = 256 << 20, 512 << 20
# The fifth campaign (docs/verification/r110-c5-plan.md; the user's decisions
# of 2026-12-12): its own M on the candidate H′, CAP up to twice under the
# cohort accounting revision, S1; five slots at most, none returned.
CAMPAIGN5 = "r110-c5"
C5_RECORD = "2026-12-12, a fifth campaign r110-c5: M, CAP up to twice and S1 on H′, cohort accounting"
RUN_ID5 = re.compile(r"r110-c5-(m[12]|cap[12]|s1)-([0-9]{8}T[0-9]{6}Z)")
C5_MAX_RUNS = 5
# Each run that follows another of its kind names it (its rerun record).
PREVIOUS5 = {"m2": "m1", "cap2": "cap1"}
# The sixth campaign (docs/verification/r110-c6-plan.md): r110-c5's runs and
# rules, with stage 4 refusal-first in its CAP and S runs
# (docs/verification/r110-refusal-first-p1.md), D1 = 3/40 of R_b (D14a), the
# cohort accounting for its CAP and S runs, and CAP2 also after a Complete
# CAP1 whose row 13a did not pass.
CAMPAIGN6 = "r110-c6"
C6_RECORD = "2026-12-20, a sixth campaign r110-c6: M, CAP up to twice and S1, stage 4 refusal-first, D1 = 3/40 R_b"
RUN_ID6 = re.compile(r"r110-c6-(m[12]|cap[12]|s1)-([0-9]{8}T[0-9]{6}Z)")
# The seventh campaign (docs/verification/r110-c7-plan.md, D16a, D17a,
# D18a): r110-c6's runs and rules, the closure on every CAP and S run (none
# ran before it), and the observation of a stall (``hostio``, the test's
# FoundationDB traces for the whole run), which no criterion reads.
CAMPAIGN7 = "r110-c7"
C7_RECORD = "2026-12-21, r110-c7 approved"
RUN_ID7 = re.compile(r"r110-c7-(m[12]|cap[12]|s1)-([0-9]{8}T[0-9]{6}Z)")
# R-110's 10^6-object step L (docs/verification/r110-l-plan.md, approved
# 2026-12-25; L-T1): its own M (LM1, LM2 after an LM1 not Complete), one CAP
# (LCAP1) and L1, four slots at most and no LCAP2 (§4); r110-c6's
# refusal-first order and accounting with stage 4's D1 = 3/80 of R_b, the
# closure on every CAP and S run, r110-c7's observation. Its run labels name
# the kind of run as the earlier campaigns' do (``L_LABELS``), so that their
# slot rules apply. Its values are L-T6's (``SCALE_L``); LCAP1's claim takes
# the check before it (``check_pre_lcap1``), L1's the gate after LCAP1
# (``check_gate_l``); its judgement values state the 8 GiB allotment at S's
# absolute limits (L-T13, ``judge.L_JUDGEMENT``).
CAMPAIGN_L = "r110-l"
L_RECORD = "2026-12-25, L approved"
RUN_ID_L = re.compile(r"r110-l-(lm[12]|lcap1|l1)-([0-9]{8}T[0-9]{6}Z)")
L_LABELS = {"lm1": "m1", "lm2": "m2", "lcap1": "cap1", "l1": "s1"}
L_MAX_RUNS = 4
# D20 (r110-l-plan.md §2): the published v0.4.0 archive r110-c7's S1 Passed
# on, and the binary in it (r110-next-plan.md §15, 2026-12-20).
L_BINARY = {"kind": "published-archive", "commit": "ec27c6e578304913933375c957ae3b49b20dd2f2",
            "sha256": "81f9a528e95672063998918b5ee2982d19129e076b677f172de06c6ac395a948",
            "archive_sha256": "8677a633102f3b453baf6c781217460626df2740fb10001adf0268ad1bdbd312"}
RUN_IDS = {CAMPAIGN: RUN_ID, CAMPAIGN4: RUN_ID4, CAMPAIGN5: RUN_ID5, CAMPAIGN6: RUN_ID6, CAMPAIGN7: RUN_ID7,
           CAMPAIGN_L: RUN_ID_L}
# The campaigns with their own M, up to two CAPs and S1 (r110-c5's slots;
# r110-l's at most four, no CAP2).
OWN_M = (CAMPAIGN5, CAMPAIGN6, CAMPAIGN7, CAMPAIGN_L)
# The campaigns under r110-c6's rules (refusal-first, D1 = 3/40, the cohort
# accounting on CAP and S, CAP2 after a row-13a miss, S1 on the last CAP).
C6_RULES = (CAMPAIGN6, CAMPAIGN7)
# The campaigns whose runs observe stalls (r110-c7-plan.md §1).
OBSERVED = (CAMPAIGN7, CAMPAIGN_L)
# Stage 4's refusal-first order (cap.REFUSAL_FIRST, not imported here: cap
# imports this module; test_c6 checks they are equal): required by these
# campaigns' CAP and S runs, refused everywhere else.
STAGE4_ORDER = {CAMPAIGN6: "refusal-first", CAMPAIGN7: "refusal-first", CAMPAIGN_L: "refusal-first"}
# The test's FoundationDB traces kept for the whole run (r110-c7-plan.md
# §1): its ``--maxlogssize``, and the collection's total limit that leaves
# room for them beside the logs.
FDB_MAX_LOGS = "2GiB"
MIN_LOG_TOTAL7 = 3 << 30
# The collection's deadline when none is given (s): about 200 trace files of
# 10 MiB, four calls each, beside the logs.
COLLECT_S7 = 5400
# r110-l's collection (L-T9; the user's decisions of 2026-12-26,
# r110-next-plan.md §15): LCAP1's and L1's limits, a log of about 1 GB
# never capped and the logs beside traces of up to 6 GiB (LM keeps
# r110-c7's); every run's deadline at most D19's 1.5 h; the evidence root
# at the preflight twice the evidence cap.
MIN_LOG_CAP_L, MIN_LOG_TOTAL_L = 2 << 30, 10 << 30
COLLECT_MAX_L = 5400
EVIDENCE_MIN_FREE_GIB_L = 32
# The campaigns whose M and CAP runs record their collection's time and
# bytes in M9 (``driver.collection_time``; row C, ``gate._pre``).
TIMED_COLLECTION = (CAMPAIGN_L,)


def campaign_record(camp):
    """The plan record a campaign's approvals name (None: r110-c3's name
    none)."""
    return {CAMPAIGN4: C4_RECORD, CAMPAIGN5: C5_RECORD, CAMPAIGN6: C6_RECORD, CAMPAIGN7: C7_RECORD,
            CAMPAIGN_L: L_RECORD}.get(camp)


def observed_run(run_id):
    """Whether the run observes stalls (``OBSERVED``): every run of r110-c7
    and r110-l."""
    return campaign_of(run_id) in OBSERVED


def collection_minimum(run_id):
    """``(log cap, total cap)`` the run's ``run``, ``collect`` and
    ``teardown`` need at least, or None: r110-c6's CAP2 and S1 the limits of
    S's scale; every run of r110-c7 (its M too: its traces no longer rotate)
    those with a total that holds the test's FoundationDB traces; r110-l's
    LCAP1 and L1 L's (L-T9)."""
    if campaign_of(run_id) == CAMPAIGN_L and kind(run_id) in S_KINDS:
        return (MIN_LOG_CAP_L, MIN_LOG_TOTAL_L)
    if observed_run(run_id):
        return (MIN_LOG_CAP, MIN_LOG_TOTAL7)
    if not closure_run(run_id):
        return None
    return (MIN_LOG_CAP, MIN_LOG_TOTAL)


def previous(run_id):
    """``{label: the label of the run it follows}`` of the run's campaign."""
    return PREVIOUS5 if campaign_of(run_id) in OWN_M else PREVIOUS
# r110-c3's M2, inherited by r110-c4 and never re-judged: its run ID, its
# result.json's sha256 (r110-c3's ledger, seq 7), the digest of the files
# the gate reads (``inherited_digest``), its R_b (S's values follow by
# ``s_values``) and r110-c3's final ledger head (seq 13, CAP2's close) as
# provenance. The paths are the configuration's (``inherited_m``).
INHERITED_M = {"run_id": "r110-c3-m2-20261202T201102Z",
               "result_sha256": "354074d640ed5ca54b4d3a452282f109fb7d4d4c22e6c4e3ce8f06d8a600bdb8",
               "manifest_sha256": "5472357f8e349e6741879ada062ba5273a90465cfba9c15a57293d4cb45e9186",
               "r_b": 105_876,
               "c3_ledger_head": {"seq": 13,
                                  "sha256": "4b08b50175c7a82c75060824f2ca9eeb9c7b4dbbfaa0eb8fc1caddefb55c1dcf"}}
INHERITED_PATHS = ("evidence_dir", "c3_ledger")
# The files of M's evidence the gate reads (``gate.Run``), and its preflight
# record beside the evidence directory.
INHERITED_FILES = ("config.json", "timeline.json", "samples.json", "ledger.json", "result.json",
                   "private/manifest.json")
PREFLIGHT_FILE = "{run_id}.preflight.json"


def _parse(run_id, named=False):
    """``(campaign, label)`` of a run ID of r110-c3 to r110-c7 or r110-l,
    else ``(None, None)``; r110-l's label as its kind of run (``L_LABELS``)
    unless ``named``."""
    for camp, rx in RUN_IDS.items():
        m = rx.fullmatch(run_id) if isinstance(run_id, str) else None
        if not m:
            continue
        try:
            datetime.datetime.strptime(m.group(2), "%Y%m%dT%H%M%SZ")
        except ValueError:
            return None, None
        lb = m.group(1)
        return camp, (lb if named or camp != CAMPAIGN_L else L_LABELS[lb])
    return None, None


def label(run_id):
    """``m1`` … ``s3`` or ``cap1`` for a run ID of r110-c3 (``cap1``,
    ``cap2`` or ``s1`` of r110-c4), else None."""
    return _parse(run_id)[1]


def run_name(run_id):
    """The label as the run ID writes it (r110-l: ``lm1``, ``lm2``,
    ``lcap1``, ``l1``; as ``label`` for the other campaigns), else None."""
    return _parse(run_id, named=True)[1]


def campaign_of(run_id):
    """The campaign (``r110-c3`` to ``r110-c7``, ``r110-l``) of a run ID of
    it, else None."""
    return _parse(run_id)[0]


def inherited_digest(digests):
    """The digest of M's files as the gate reads them: the sha256 of the
    canonical JSON of ``{file: sha256}`` over ``INHERITED_FILES`` and the
    preflight record (``PREFLIGHT_FILE``)."""
    return hashlib.sha256(json.dumps(digests, sort_keys=True).encode()).hexdigest()


def inherited_files(d, run_id):
    """``{file: path}`` of the files ``inherited_digest`` covers."""
    out = {n: os.path.join(d, n) for n in INHERITED_FILES}
    out[PREFLIGHT_FILE.format(run_id=run_id)] = os.path.join(os.path.dirname(d), f"{run_id}.preflight.json")
    return out


# A rehearsal of M's stages at the host-smoke scale (r110-next-plan.md
# §13.1, §15 "Rehearsal of M's stages"): never a run of the campaign. Its
# ID never matches ``RUN_ID``, so ``label`` is None for it and the attempt
# ledger (``read``, ``runs``, ``check_slot``, ``claim``, ``known``) never
# takes it; it runs M's stages, sampling, floors and pins (``third``).
REHEARSAL = "r110-rh"
REHEARSAL_ID = re.compile(r"r110-rh-(m)-([0-9]{8}T[0-9]{6}Z)")


def rehearsal(run_id):
    """Whether ``run_id`` is a rehearsal's (``r110-rh-m-<UTC>``)."""
    m = REHEARSAL_ID.fullmatch(run_id) if isinstance(run_id, str) else None
    if not m:
        return False
    try:
        datetime.datetime.strptime(m.group(2), "%Y%m%dT%H%M%SZ")
    except ValueError:
        return False
    return True


def third(run_id):
    """The run's label (``m1`` … ``s3``), ``rh-m`` for a rehearsal, else
    None: whether the third campaign's stages and rules apply. The attempt
    ledger's rules use ``label`` only."""
    return label(run_id) or ("rh-m" if rehearsal(run_id) else None)


# CAP1's kind: S's stages and values, its own run ID, approval, ledger
# rules and outcome; never judged for R-110 (§15 "CAP1").
CAP = "cap"
# The kinds that run S's stages at S's values.
S_KINDS = ("s", CAP)


def kind(run_id):
    """``m``, ``s`` or ``cap`` (None: not this campaign's); a rehearsal is
    M's."""
    lb = label(run_id)
    if lb:
        return CAP if lb.startswith(CAP) else lb[0]
    return "m" if rehearsal(run_id) else None


def accounted_run(run_id):
    """Whether the run is under the cohort accounting revision: r110-c5's
    CAP runs, r110-c6's, r110-c7's and r110-l's CAP and S runs."""
    camp, k = campaign_of(run_id), kind(run_id)
    return (camp == CAMPAIGN5 and k == CAP) or (camp in C6_RULES + (CAMPAIGN_L,) and k in S_KINDS)


def closure_run(run_id):
    """Whether the run takes the closure revision (``CLOSURE_REVISION``):
    r110-c6's CAP2 and S1 (it came after CAP1), r110-c7's and r110-l's CAP
    and S runs."""
    camp = campaign_of(run_id)
    if camp in (CAMPAIGN7, CAMPAIGN_L):
        return kind(run_id) in S_KINDS
    return camp == CAMPAIGN6 and label(run_id) in ("cap2", "s1")


def stage4_order(run_id):
    """Stage 4's order the run requires (``STAGE4_ORDER``; its CAP and S
    runs), or None (the order of r110-next-plan.md)."""
    return STAGE4_ORDER.get(campaign_of(run_id)) if kind(run_id) in S_KINDS else None


def ceilings_name(run_id):
    """The name of this run's limits in ``budget.CEILINGS``."""
    if campaign_of(run_id) == CAMPAIGN_L:
        # r110-l's own (r110-l-plan.md §3, L-T6): LM's, and L's for LCAP1
        # and L1.
        return f"{CAMPAIGN_L}-{'m' if kind(run_id) == 'm' else 's'}"
    if kind(run_id) == CAP:
        # CAP1 runs within S's limits (§15 "CAP1"), on the host as S does.
        return f"{CAMPAIGN}-s"
    return f"{REHEARSAL}-m" if rehearsal(run_id) else f"{CAMPAIGN}-{kind(run_id)}"


# -- values (§4.2, §5, §6.2, §12.1; T2, T7) ----------------------------------

GIB, MIB = 1 << 30, 1 << 20

# Every run of the campaign (M and S): run 3's layout and settings, the
# 1 KiB object in one chunk of a 2+1 group, coded (never replicated).
SETTINGS = {
    "nodes": 4,
    "allotment_bytes": 1 << 30,
    "segment_max_bytes": 64 << 20,
    "reclaim_retention_secs": 600,
    "reclaim_skew_secs": 60,
    "chunk_bytes": 1 << 20,
    "admission_max_chunk_bytes": 1 << 20,
    "object_size": 1024,
    "k": 2,
    "m": 1,
    "small_threshold": 0,
    "churn_rate": 5,
}
# The erasure coder's alignment (crates/ec/src/layout.rs, ALIGNMENT of both
# coders): §12.1.
EC_ALIGNMENT = 64

# S's values from M1's R_b (§4.2, §5.3): each the stated fraction of R_b,
# rounded down (exact arithmetic), and never above its ceiling. A value
# that the formula puts above its ceiling is refused, never clamped: R_b
# is then outside what the plan approved.
R_B_BAND = (74_000, 115_000)
S_FRACTIONS = {"l0": fractions.Fraction(3, 5), "d1": fractions.Fraction(3, 20),
               "stage4_max_new": fractions.Fraction(3, 5), "l1": fractions.Fraction(3, 10)}
# r110-c6 (D14a, docs/verification/r110-refusal-first-p1.md §3): D1 halved;
# every other fraction and every ceiling as above.
S_FRACTIONS_BY_CAMPAIGN = {c: dict(S_FRACTIONS, d1=fractions.Fraction(3, 40)) for c in C6_RULES}
# r110-l (r110-l-plan.md D13): stage 4's D1 = 3/80 of R_b, so that one reclaim
# pass at 100/s covers about S's share of it.
S_FRACTIONS_BY_CAMPAIGN[CAMPAIGN_L] = dict(S_FRACTIONS, d1=fractions.Fraction(3, 80))
S_CEILINGS = {"l0": 69_000, "d1": 17_000, "stage4_max_new": 69_000, "l1": 34_000}
S_LIVE_CEILING = 138_000
S_CHURN_SECONDS = 5400
CHURN_WINDOW_S = 600

# M's work (§6.2): 2 x 10^4 objects (distinct keys: the baseline probe's
# object and the two fills, M1's points at 10^4 and 2 x 10^4 live), then
# 10^4 deletes (the bulk deletes and the churn's); the churn's PUTs write
# again keys the bulk deletes removed (no new object). Live set at most
# 2 x 10^4.
M_SETTINGS = {"m_fill1": 9_999, "m_fill2": 10_000, "m_delete": 7_000, "churn_seconds": 600}
M_MAX_OBJECTS, M_MAX_DELETES, M_MAX_LIVE = 20_000, 10_000, 20_000

STAGE_MAX_S = {"1": 1800, "2": 1800, "3": 9000, "4": 12000, "5": 9000, "6": 6000, "7": 14400}
RUN_MAX_S = {"m": 4 * 3600, "s": 15 * 3600, CAP: 15 * 3600}

# A rehearsal's values (§15 "Rehearsal of M's stages"), fixed: the host-smoke
# envelope (budget.CEILINGS["r110-rh-m"]: 2,000 attempts, 128 MiB, 500 live,
# 30 min) with M's stages at about 1 % of M's counts, and the background
# chains shortened so that they fit (the controller's GC grace and
# intervals, the nodes' retention, the driver's waits). Only a rehearsal
# may carry them; a run of the campaign refuses every one.
REHEARSAL_SETTINGS = dict(SETTINGS, reclaim_retention_secs=60, reclaim_skew_secs=10, churn_rate=1)
REHEARSAL_M = {"m_fill1": 99, "m_fill2": 100, "m_delete": 60, "churn_seconds": 60}
REHEARSAL_TIMES = {"gc_grace_secs": 60, "gc_interval_secs": 10, "reclaim_interval_secs": 10, "chain_s": 180,
                   "settle7_s": 60, "scrub_reserve_s": 120}
REHEARSAL_STAGE_MAX_S = {"1": 300, "2": 900, "3": 600, "4": 300, "5": 300, "6": 600, "7": 600}
REHEARSAL_RUN_S = 1800
# The test directories (§9): the four allotments, the private
# FoundationDB's cap (at most 6 GiB) and 2 GiB of logs, samples and ledger.
FDB_DIR_CAP_MAX = 6 * GIB
TEST_DIR_EXTRA = 2 * GIB
# The steps' rates (requests/s): stage 3's fill, stage 4's D1, the fill to
# the refusal, stage 5's deletes and M's fills and deletes.
STEP_RATES = {"fill": 20, "d1": 20, "refused": 10, "drain": 20, "m": 20}

# The values every campaign but r110-l runs with (r110-next-plan.md, as
# above).
SCALE_S = {"settings": {}, "r_b_band": R_B_BAND, "s_ceilings": S_CEILINGS, "live_ceiling": S_LIVE_CEILING,
           "m_settings": M_SETTINGS, "m_max": (M_MAX_OBJECTS, M_MAX_DELETES, M_MAX_LIVE),
           "stage_max_s": STAGE_MAX_S, "run_max_s": RUN_MAX_S, "test_dir_extra": TEST_DIR_EXTRA,
           "rates": STEP_RATES, "fdb": None}
# r110-l's (r110-l-plan.md §3, §6, §7 L-T6; r110-l-design.md §5.2, §5.3): an
# 8 GiB allotment per node; S's fractions of R_b (stage 4's D1 3/80) with
# their ceilings at R_b 1.1 x 10^6 and the re-approval band [0.85, 1.1] x
# 10^6; L's stage maxima and 20 h; 8 GiB of the load's files and the
# evidence beside the allotments and the FoundationDB's cap (46 GiB in all);
# the steps at 100/s, the fill to the refusal at 50/s; the private
# FoundationDB at --memory 3GiB and --cache-memory 1GiB. LM (the maintainer's
# decision of 2026-12-26, r110-next-plan.md §15): r110-c3's M ten times,
# 2 x 10^5 objects, 10^5 deletes and live set 2 x 10^5, 6 h, every step at
# 100/s, its traces at r110-c7's 2GiB.
SCALE_L = {"settings": {"allotment_bytes": 8 * GIB}, "r_b_band": (850_000, 1_100_000),
           "s_ceilings": {"l0": 660_000, "d1": 41_250, "stage4_max_new": 660_000, "l1": 330_000},
           "live_ceiling": 1_320_000,
           "m_settings": {"m_fill1": 99_999, "m_fill2": 100_000, "m_delete": 70_000, "churn_seconds": 600},
           "m_max": (200_000, 100_000, 200_000),
           "stage_max_s": {"1": 1800, "2": 1800, "3": 10800, "4": 19800, "5": 18000, "6": 6000, "7": 23400},
           "run_max_s": {"m": 6 * 3600, "s": 20 * 3600, CAP: 20 * 3600}, "test_dir_extra": 8 * GIB,
           "rates": {"fill": 100, "d1": 100, "refused": 50, "drain": 100, "m": 100},
           "fdb": {"fdb_memory": "3GiB", "fdb_cache_memory": "1GiB"}}
SCALES = {CAMPAIGN_L: SCALE_L}
# The private FoundationDB's trace limit of r110-l's LCAP1 and L1: the
# configuration's (``fdb_max_logs``), from 2GiB up to the directory's cap;
# whether it holds the traces of the whole run at LM's M7 with the data in
# the cap is the gate's before LCAP1 (r110-l-plan.md §5, row 6; L-T8).
FDB_MAX_LOGS_RANGE = (2 * GIB, FDB_DIR_CAP_MAX)
# D19 (r110-l-plan.md §2): r110-l's runs start between 06:45Z and 08:30Z,
# just after the shared storage's daily stall near 06:37Z, and the run at
# its maximum, its drain and its collection end by 06:30Z the next day,
# before the next stall.
START_WINDOW = {CAMPAIGN_L: ((6, 45), (8, 30), (6, 30))}
# The planned attempts' fixed parts (r110-l-design.md §5.2): the smoke, the
# hold, the probes, the baseline probe's GET every 5 s over the run's
# maximum.
SMOKE_ATTEMPTS, HOLD_ATTEMPTS, PROBE_ATTEMPTS, BASELINE_INTERVAL_S = 1_020, 3_600, 360, 5
# Free space (§9; T4, T5): every file system the run writes keeps max(10
# GiB, 20 % of its size) (the run stops below it; the preflight also asks
# the test-directory cap above it on the load host's data mount); the root
# of a host with a system FoundationDB keeps 7 % (10 % at the preflight);
# the evidence root at least 20 GiB at the preflight (r110-l's 32 GiB,
# ``evidence_min_free``).
FREE_FLOOR_GIB, FREE_FLOOR_PCT = 10, 20
ROOT_STOP_PCT, ROOT_PREFLIGHT_PCT = 7, 10
EVIDENCE_MIN_FREE_GIB = 20


def evidence_min_free(run_id):
    """The evidence root's free bytes the run's preflight asks: r110-l's
    ``EVIDENCE_MIN_FREE_GIB_L``, every other ``EVIDENCE_MIN_FREE_GIB``."""
    gib = EVIDENCE_MIN_FREE_GIB_L if campaign_of(run_id) == CAMPAIGN_L else EVIDENCE_MIN_FREE_GIB
    return gib << 30


def shard_bytes_per_object(cfg_settings):
    """§12.1: the live payload one object adds over all nodes,
    ``(k + m) * ceil(ceil(b / k) / a) * a`` (integers only)."""
    s = cfg_settings
    return judge.shard_bytes_per_object(s["object_size"], s["k"], s["m"], EC_ALIGNMENT)


def scale(camp):
    """The campaign's values (``SCALES``; ``SCALE_S`` for every other)."""
    return SCALES.get(camp, SCALE_S)


def run_settings(camp):
    """The settings every run of ``camp`` holds exactly."""
    return dict(SETTINGS, **scale(camp)["settings"])


def plan_stage_max_s(run_id):
    """The plan's stage maxima of the run's campaign (a rehearsal's own)."""
    return REHEARSAL_STAGE_MAX_S if rehearsal(run_id) else scale(campaign_of(run_id))["stage_max_s"]


def step_rate(cfg, name):
    """The rate of a step of the run's stages (``STEP_RATES`` by campaign)."""
    return scale(campaign_of(cfg["run_id"]))["rates"][name]


def fdb_max_logs(cfg):
    """The private FoundationDB's ``--maxlogssize`` of an observed run:
    r110-l's LCAP1 and L1 the configuration's, every other ``FDB_MAX_LOGS``."""
    rid = cfg["run_id"]
    if campaign_of(rid) == CAMPAIGN_L and kind(rid) in S_KINDS:
        return cfg["fdb_max_logs"]
    return FDB_MAX_LOGS


def start_problem(run_id, now, duration_s=0):
    """Why the run may not start at ``now`` (UTC) and take up to
    ``duration_s`` (its maximum, the drain, the collection), or None:
    r110-l's runs only in D19's hours (``START_WINDOW``), ending by its
    end the next day."""
    w = START_WINDOW.get(campaign_of(run_id))
    if w is None:
        return None
    now = now.astimezone(datetime.timezone.utc)
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)
    first, last = (day + datetime.timedelta(hours=h, minutes=m) for h, m in w[:2])
    if not first <= now <= last:
        return (f"{run_id} starts only between {w[0][0]:02d}:{w[0][1]:02d}Z and {w[1][0]:02d}:{w[1][1]:02d}Z "
                f"(D19), not at {now.isoformat()}")
    end = day + datetime.timedelta(days=1, hours=w[2][0], minutes=w[2][1])
    if now + datetime.timedelta(seconds=duration_s) > end:
        return (f"{run_id} started at {now.isoformat()} may end after {end.isoformat()} ({duration_s} s with the "
                "drain and the collection; D19)")
    return None


def planned_attempts(cfg):
    """The run's planned attempts (r110-l-design.md §5.2): S's and CAP's
    3 L0 + 3 stage-4 maximum - L1 (the fill, D1, stage 4, stage 5's deletes
    and the verification of the live keys and every acknowledged delete),
    M's fills, deletes and the verification of every key; plus the smoke,
    the hold and the probes (S and CAP), the churn's PUTs and DELETEs and
    its deletes verified, and the baseline probe over the run's maximum."""
    s, k = cfg["settings"], kind(cfg["run_id"])
    churn = s["churn_seconds"] * s["churn_rate"]
    base = SMOKE_ATTEMPTS + 3 * churn + run_max_s(cfg) // BASELINE_INTERVAL_S
    if k in S_KINDS:
        return 3 * s["l0"] + 3 * s["stage4_max_new"] - s["l1"] + HOLD_ATTEMPTS + PROBE_ATTEMPTS + base
    keys = s["m_fill1"] + 1 + s["m_fill2"]
    return keys + s["m_delete"] + keys + base


def s_fractions(camp=None):
    """S's fractions of R_b for the campaign ``camp`` (``S_FRACTIONS`` but
    for the campaigns ``S_FRACTIONS_BY_CAMPAIGN`` names)."""
    return S_FRACTIONS_BY_CAMPAIGN.get(camp, S_FRACTIONS)


def s_values(r_b, camp=None):
    """The S values from ``r_b`` (§4.2), by ``camp``'s fractions
    (``s_fractions``): ``{name: value}``; raises
    ``ValueError`` when R_b is outside the band, not an integer, or puts a
    value above its ceiling."""
    if isinstance(r_b, bool) or not isinstance(r_b, int):
        raise ValueError(f"r_b={r_b!r}: an integer count of records")
    sc = scale(camp)
    lo, hi = sc["r_b_band"]
    if not lo <= r_b <= hi:
        raise ValueError(f"r_b={r_b} outside [{lo}, {hi}]: back to the maintainer (§5.3)")
    out = {}
    for k, f in s_fractions(camp).items():
        v = f * r_b
        out[k] = v.numerator // v.denominator
        if out[k] > sc["s_ceilings"][k]:
            raise ValueError(f"{k}={out[k]} from r_b={r_b} is above its ceiling {sc['s_ceilings'][k]} (§5.3): "
                             "refused, never clamped")
    out["max_live"] = 2 * out["l0"]
    if out["max_live"] > sc["live_ceiling"]:
        raise ValueError(f"live set {out['max_live']} above {sc['live_ceiling']}")
    return out


# R_b from M (r110-next-plan.md §4.2, §6.1, §15 "R_b derivation fixed").
# The product's admission of a client shard write at H (6fa65b39), which
# R_b follows; tests/test_c3_rb.py reads each constant back from the
# product's source so that a change there fails the tests:
# - needed = payload + tombstone + RECORD_OVERHEAD (service.rs:870-881,
#   capacity.rs:223; RECORD_OVERHEAD = 8 KiB, capacity.rs:33);
# - refused when available - needed < reserved + delete reserve, or
#   available < needed (capacity.rs:226-228), available being
#   min(fs free, allotment - (segments + side files)) (service.rs:385-387);
# - reserved = max(2 x segment + 64 MiB, total / 50), at most total / 4
#   (capacity.rs:64-66; no --reserve-bytes is given);
# - delete reserve = (records + DELETE_SLACK_RECORDS) x tombstone
#   (capacity.rs:37-45, service.rs:397), the tombstone one record
#   alignment (store.rs:68, :873: round_up(60 + 4, 4096) = 4 KiB);
# - the metric's reserved = reserved + delete reserve (service.rs:441),
#   its available the same min as admission's (service.rs:436);
# - a compaction frees its source segment's file bytes and writes its
#   output (records copied, padded, and a header: written_bytes_total
#   {kind="compaction"}, store.rs:1985-1997); its reclaimed counter is the
#   source's file bytes less the *payload* bytes copied (compactor.rs:157),
#   so the source's size is reclaimed + copied, and what available gains is
#   reclaimed + copied - the compaction's written bytes.
RECORD_OVERHEAD = 8 << 10
DELETE_SLACK_RECORDS = 1024
TOMBSTONE_BYTES = 4096
# The 10^4 point may be off the line through the empty and the 2 x 10^4
# points (of the headroom) by at most this share of the line's fall there.
R_B_LINEARITY = fractions.Fraction(1, 20)
M_POINT_LABELS = ("0", "1", "2")
COMPACTION_KEYS = ('arca_node_written_bytes_total{kind="compaction"}', "arca_node_compaction_reclaimed_bytes_total",
                   "arca_node_compaction_copied_bytes_total")
WRITTEN_KEYS = tuple(f'arca_node_written_bytes_total{{kind="{k}"}}'
                     for k in ("data_records", "tombstone", "rollover", "compaction"))
SEGMENTS_KEY = 'arca_node_device_usage_bytes{kind="segments"}'


class Underived(ValueError):
    """R_b cannot be derived from M's evidence: the gate after M fails."""


def node_reserve(allotment, segment_max):
    """The product's default client reserve (capacity.rs:64-66)."""
    return min(max(2 * segment_max + (64 << 20), allotment // 50), allotment // 4)


def admitted(headroom, payload):
    """Whether the product admits one client write of a ``payload``-byte
    shard (no write in flight) at ``headroom`` = available - the metric's
    reserved: ``available - needed >= floor`` and ``available >= needed``,
    i.e. ``headroom >= needed`` (the floor is never negative)."""
    return headroom >= payload + TOMBSTONE_BYTES + RECORD_OVERHEAD


def compaction_settled(samples, node, t, interval_ms):
    """Whether ``node``'s last sample at or before ``t`` (at most one
    interval old) and the one before it (at most two intervals before it)
    carry the same compaction counters: no compaction ran between them, so
    none was half done (its output published, its counters not yet
    counted) when the later one was read."""
    rows = sorted([(x["ended_wall_ms"], x["values"]) for x in samples
                   if x.get("target") == node and x.get("status") in ("ok", "partial")
                   and x["ended_wall_ms"] <= t and all(k in x["values"] for k in COMPACTION_KEYS)], key=lambda r: r[0])
    if len(rows) < 2 or t - rows[-1][0] > interval_ms or rows[-1][0] - rows[-2][0] > 2 * interval_ms:
        return False
    return all(rows[-1][1][k]["value"] == rows[-2][1][k]["value"] for k in COMPACTION_KEYS)


def derive_r_b(cfg, tl, samples, result, nodes=("node0", "node1", "node2", "node3")):
    """``R_b`` from a Complete M run's evidence (§15 "R_b derivation
    fixed"), in exact arithmetic, with every input it used:

    - at each of M's points 0, 10^4 and 2 x 10^4 (each taken quiet: no GC
      backlog, nothing retired awaiting reclaim), every node's
      ``arca_node_capacity_bytes`` total, available, reserved, live,
      inflight and quarantined, its reclaim-pending records and the
      controller's GC backlog (the last sample at or before the point, at
      most one interval old);
    - records = live bytes / one shard's payload (whole); the nodes'
      records' increase from point 0 = (k + m) x the ledger's live objects'
      increase; reserved = the product's reserve + the delete reserve of
      those records, exactly;
    - headroom ``h`` = available - reserved;
    - a compaction between the points added back: each later point's h
      less what the compactions since point 0 freed (reclaimed + copied -
      their written bytes), checked against the segments' change (the
      bytes written less the sources freed, exactly), each point's sample
      not in the middle of a compaction (``compaction_settled``);
    - the busiest node: the most records at the 2 x 10^4 point (a tie: the
      one giving the smaller R_b);
    - ``c_r`` = (h at 0 - h at 2 x 10^4) / (records at 2 x 10^4 - at 0);
    - linearity: at the 10^4 point h is off the line by at most
      ``R_B_LINEARITY`` of the line's fall there;
    - the last write admitted is the one made at r0 + n records with
      h(r0 + n) = h0 - c_r x n >= needed; so ``R_b``, the records the node
      holds when a write is first refused, is r0 + floor((h0 - needed) /
      c_r) + 1 (``admitted`` holds for the floor, not for one more).

    Raises ``Underived`` (a missing, partial or inconsistent input, a
    non-linear one) or ``ValueError`` from ``s_values`` (R_b outside its
    band, a value above its ceiling)."""
    F = fractions.Fraction
    if label(cfg.get("run_id")) is None or tl.get("rehearsal") or tl.get("kind") == "rehearsal" \
            or tl.get("campaign") == REHEARSAL:
        raise Underived(f"{cfg.get('run_id')}: not a run of the {CAMPAIGN} campaign (a rehearsal is never measured "
                        "for S)")
    if not isinstance(result, dict) or result.get("outcome") != COMPLETE or result.get("kind") != "m":
        raise Underived(f"M's outcome {(result or {}).get('outcome')!r}: R_b only from a Complete M")
    s = cfg["settings"]
    allot, width = s["allotment_bytes"], s["k"] + s["m"]
    payload = F(cfg["judgement"]["shard_bytes_per_object"], width)
    if payload.denominator != 1:
        raise Underived("a shard's payload is not a whole number of bytes")
    payload = int(payload)
    needed = payload + TOMBSTONE_BYTES + RECORD_OVERHEAD
    fixed = node_reserve(allot, s["segment_max_bytes"])
    iv = judge.VALUES["interval_s"] * 1000
    pts = {p.get("label"): p for p in tl.get("m_points") or []}
    if tuple(sorted(pts)) != M_POINT_LABELS:
        raise Underived(f"M's points {sorted(pts)}, not {M_POINT_LABELS}")

    def value(target, key, point):
        v = judge.at_or_before(judge.series(samples, target, key), pts[point]["ms"], iv)
        if v is None:
            raise Underived(f"{target} {key} not sampled at point {point}")
        if v != int(v):
            raise Underived(f"{target} {key} {v} not a whole number")
        return int(v)

    def cap(node, kind, point):
        return value(node, f'arca_node_capacity_bytes{{kind="{kind}"}}', point)

    per = {}
    for p in M_POINT_LABELS:
        if type(pts[p].get("live")) is not int:
            raise Underived(f"point {p}: the ledger's live objects not recorded")
        if value("controller", "arca_controller_gc_backlog", p) != 0:
            raise Underived(f"point {p}: the controller's GC backlog not empty")
        for n in nodes:
            for kind in ("inflight", "quarantined"):
                if cap(n, kind, p) != 0:
                    raise Underived(f"{n} {kind} bytes not 0 at point {p}")
            if value(n, "arca_node_reclaim_pending_records", p) != 0:
                raise Underived(f"{n}: records awaiting reclaim at point {p}")
            rec = F(cap(n, "live", p), payload)
            if rec.denominator != 1:
                raise Underived(f"{n}'s live bytes at point {p} are not whole records")
            rec = int(rec)
            total, avail, reserved = cap(n, "total", p), cap(n, "available", p), cap(n, "reserved", p)
            if total != allot:
                raise Underived(f"{n}'s total capacity {total} is not the allotment {allot}")
            want = fixed + (rec + DELETE_SLACK_RECORDS) * TOMBSTONE_BYTES
            if reserved != want:
                raise Underived(f"{n}'s reserved {reserved} at point {p} is not the product's {want} for {rec} "
                                "records")
            if not compaction_settled(samples, n, pts[p]["ms"], iv):
                raise Underived(f"{n}: a compaction under way (or not sampled twice) at point {p}")
            per.setdefault(n, {})[p] = {"records": rec, "available": avail, "reserved": reserved,
                                        "headroom": avail - reserved, "segments": value(n, SEGMENTS_KEY, p),
                                        "written": [value(n, k, p) for k in WRITTEN_KEYS],
                                        "compacted": [value(n, k, p) for k in COMPACTION_KEYS]}
        grew = sum(per[n][p]["records"] - per[n]["0"]["records"] for n in nodes)
        objects = pts[p]["live"] - pts["0"]["live"]
        if grew != width * objects:
            raise Underived(f"point {p}: the nodes' records grew by {grew}, {width * objects} from the ledger's "
                            "live objects")
    top = max(per[n]["2"]["records"] for n in nodes)
    cands = []
    for n in nodes:
        if per[n]["2"]["records"] != top:
            continue
        r0, r1, r2 = (per[n][p]["records"] for p in M_POINT_LABELS)
        freed = {}
        for p in M_POINT_LABELS:
            a, b = per[n]["0"], per[n][p]
            dw = [y - x for x, y in zip(a["written"], b["written"])]
            dc = [y - x for x, y in zip(a["compacted"], b["compacted"])]
            if min(dw + dc) < 0:
                raise Underived(f"{n}: a counter went back between points 0 and {p} (a restart)")
            # The sources' file bytes (reclaimed + copied) less the output.
            freed[p] = dc[1] + dc[2] - dc[0]
            if b["segments"] - a["segments"] != sum(dw) - (dc[1] + dc[2]):
                raise Underived(f"{n}: its segments changed by {b['segments'] - a['segments']} between points 0 "
                                f"and {p}, not the {sum(dw) - (dc[1] + dc[2])} written less compacted")
            b["compaction_freed"] = freed[p]
        h0, h1, h2 = (per[n][p]["headroom"] - freed[p] for p in M_POINT_LABELS)
        if r2 <= r0 or h2 >= h0 or r1 <= r0:
            raise Underived(f"{n}: no growth between the points")
        c_r = F(h0 - h2, r2 - r0)
        fall = c_r * (r1 - r0)
        off = abs(F(h0 - h1) - fall)
        tol = R_B_LINEARITY * fall
        lin = {"at_10e4_headroom": h1, "on_line": float(h0 - fall), "off_bytes": float(off),
               "tolerance_bytes": float(tol)}
        if off > tol:
            raise Underived(f"{n}: the 10^4 point is off the line by {float(off):.0f} bytes, more than "
                            f"{R_B_LINEARITY} of its fall")
        if h0 < needed:
            raise Underived(f"{n}: no write admitted at the empty point")
        q = F(h0 - needed) / c_r
        cands.append({"node": n, "r_b": r0 + q.numerator // q.denominator + 1,
                      "c_r": f"{c_r.numerator}/{c_r.denominator}", "c_r_bytes": float(c_r), "headroom_0": h0,
                      "needed": needed, "records_0": r0, "reserve_fixed": fixed, "allotment": allot,
                      "linearity": lin, "records": [r0, r1, r2], "headroom": [h0, h1, h2],
                      "compaction_freed": [freed[p] for p in M_POINT_LABELS]})
    pick = min(cands, key=lambda c: c["r_b"])
    out = dict(pick, busiest=[c["node"] for c in cands], nodes={n: per[n] for n in nodes})
    out["s_values"] = s_values(pick["r_b"], campaign_of(cfg.get("run_id")))
    return out


def churn_floors(seconds, rate):
    """T8's floors: ``(overall, per window, windows)`` per operation (90 %,
    rounded up, exact arithmetic); None when the churn is not whole
    windows of positive rate."""
    return judge.churn_window_floors(seconds, rate, CHURN_WINDOW_S)


def _num(v):
    """An integer (never a float, even 2.0, nor a bool): every setting of
    the plan is a count of bytes, objects, seconds or shards."""
    return type(v) is int


def _real(v):
    """A finite number (a floor in GiB or per cent may be fractional)."""
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def rehearsal_root_problem(root):
    """Why ``root`` cannot be a rehearsal's evidence root, or None: its last
    part ``r110-rh…`` and no part ``r110-c3…``; on this machine, no
    directory above it holding an attempt ledger (``attempts.jsonl`` or its
    ``.heads``; a sibling ``r110-c3…`` is not one) and nothing of the
    campaign's below it (an ``r110-c3…``
    entry, an attempt ledger) within three levels."""
    if not isinstance(root, str) or not os.path.isabs(root):
        return "an absolute path"
    parts = [p for p in root.split("/") if p]
    if not parts or not parts[-1].startswith(REHEARSAL):
        return f"its own directory, named {REHEARSAL}-…"
    if any(p.startswith(CAMPAIGN) for p in parts):
        return f"never inside the campaign's ({CAMPAIGN}-…)"

    def ledger(name):
        return name == "attempts.jsonl" or name.endswith(".jsonl.heads")

    def ledgerish(name):
        return name.startswith(CAMPAIGN) or ledger(name)
    d = os.path.dirname(root)
    while True:
        try:
            if any(ledger(n) for n in os.listdir(d)):
                return f"{d} holds the campaign's attempt ledger or evidence"
        except OSError:
            pass
        if d == os.path.dirname(d):
            break
        d = os.path.dirname(d)
    for top, dirs, files in os.walk(root):
        if top[len(root):].count(os.sep) >= 3:
            dirs[:] = []
        if any(ledgerish(n) for n in dirs + files if not n.startswith(REHEARSAL)):
            return f"{top} holds the campaign's attempt ledger or evidence"
    return None


def _within(a, b):
    """Whether path ``a`` is ``b`` or below it."""
    a, b = os.path.normpath(a), os.path.normpath(b)
    return a == b or a.startswith(b.rstrip("/") + "/")


def rehearsal_paths_problem(cfg):
    """Why a rehearsal's paths are not disjoint from the campaign
    configuration it names (``campaign_config``), or None. Its evidence
    root, operator directory and smoke ledger against the campaign's
    evidence root, attempt ledger (and its ``.heads``) and operator
    directory, and its run's directories on the load host against the
    campaign run's and its binary's directory: none equal to, inside or
    around another."""
    p = cfg.get("campaign_config")
    if not (isinstance(p, str) and os.path.isabs(p)):
        return "campaign_config: the campaign configuration's absolute path (the rehearsal stays apart from it)"
    try:
        with open(p) as f:
            camp = json.load(f)
    except (OSError, ValueError) as e:
        return f"campaign_config: unreadable ({e})"
    if not isinstance(camp, dict) or label(camp.get("run_id")) is None:
        return "campaign_config: a configuration of a run of the campaign"
    sl = cfg.get("smoke_ledger")
    if not (isinstance(sl, str) and os.path.isabs(sl)):
        return "smoke_ledger: the host-smoke ledger's absolute path"
    mine = {"evidence_root": cfg.get("evidence_root"), "local_dir": cfg.get("local_dir"), "smoke_ledger": sl}
    al = camp.get("attempt_ledger") or ""
    theirs = {"evidence_root": camp.get("evidence_root"), "attempt_ledger": al,
              "attempt_ledger's directory": os.path.dirname(al) if al else None,
              "local_dir": camp.get("local_dir")}
    for a, pa in mine.items():
        for b, pb in theirs.items():
            if isinstance(pa, str) and isinstance(pb, str) and pb and (_within(pa, pb) or _within(pb, pa)):
                return f"{a} {pa} and the campaign's {b} {pb} overlap"
    r, cr = cfg["remote"], camp.get("remote") or {}
    mine = {k: r.get(k) for k in ("run_dir", "fdb_data")}
    mine["binary's directory"] = os.path.dirname(r.get("binary_path", ""))
    theirs = {k: cr.get(k) for k in ("run_dir", "fdb_data")}
    theirs["binary's directory"] = os.path.dirname(cr.get("binary_path", "")) if cr.get("binary_path") else None
    for a, pa in mine.items():
        for b, pb in theirs.items():
            if isinstance(pa, str) and isinstance(pb, str) and pa and pb and (_within(pa, pb) or _within(pb, pa)):
                return f"remote {a} {pa} and the campaign's {b} {pb} overlap"
    return None


def inherited_m_problem(cfg):
    """Why an r110-c4 configuration does not name the pinned M
    (``INHERITED_M``) as ``inherited_m``, or None: every pinned value
    exactly, M's evidence directory and r110-c3's ledger as absolute paths,
    S's R_b the pinned one, and the campaign's own ledger, evidence root and
    operator directory apart from r110-c3's (read only, never written)."""
    im = cfg.get("inherited_m")
    if not isinstance(im, dict) or set(im) != set(INHERITED_M) - {"r_b"} | set(INHERITED_PATHS):
        return (f"inherited_m: {sorted(set(INHERITED_M) - {'r_b'} | set(INHERITED_PATHS))} (r110-c3's M2, never a "
                "new M)")
    for k, v in INHERITED_M.items():
        if k != "r_b" and im[k] != v:
            return f"inherited_m.{k}: {v!r}, pinned by the tools"
    for k in INHERITED_PATHS:
        p = im[k]
        if not (isinstance(p, str) and os.path.isabs(p) and os.path.normpath(p) == p):
            return f"inherited_m.{k}: an absolute, normalised path"
    if os.path.basename(im["evidence_dir"]) != INHERITED_M["run_id"]:
        return f"inherited_m.evidence_dir: M's evidence directory, named {INHERITED_M['run_id']}"
    if (cfg.get("settings") or {}).get("r_b") != INHERITED_M["r_b"]:
        return f"settings.r_b: {INHERITED_M['r_b']}, M2's, inherited"
    theirs = (os.path.dirname(im["c3_ledger"]), os.path.dirname(im["evidence_dir"]))
    al = cfg.get("attempt_ledger")
    for name, p in (("attempt_ledger", os.path.dirname(al) if isinstance(al, str) else None),
                    ("evidence_root", cfg.get("evidence_root")), ("local_dir", cfg.get("local_dir"))):
        if isinstance(p, str) and p and any(_within(p, t) or _within(t, p) for t in theirs):
            return f"{name}: apart from {CAMPAIGN}'s ledger and evidence (read only)"
    return None


SMOKE_ROW = re.compile(r"\|\s*(\d+)\s*\|")


def check_smoke_ledger(path, entry, run_id):
    """The host-smoke ledger's entry for this rehearsal (§13.1: at most 3
    load-starting attempts, each recorded before it starts): the row
    ``entry`` exists, names this run ID as a rehearsal, is attempt k/3 with
    k at most 3, has no result yet (it is read before the first contact),
    and at most 3 rows name a rehearsal of M's stages. Raises ``Refused``."""
    try:
        with open(path) as f:
            lines = f.read().splitlines()
    except OSError as e:
        raise Refused(f"smoke_ledger: unreadable ({e})") from None
    rows = {}
    for line in lines:
        m = SMOKE_ROW.match(line)
        if m:
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            rows[int(m.group(1))] = cells
    row = rows.get(entry)
    if row is None or len(row) < 8:
        raise Refused(f"smoke_ledger_entry {entry}: no such row in the host-smoke ledger (recorded before start)")
    scenario, attempt, result = row[2], row[3], row[-1]
    if run_id not in scenario or "rehearsal of M's stages" not in scenario:
        raise Refused(f"smoke_ledger_entry {entry}: its scenario does not name this rehearsal ({run_id})")
    if not re.fullmatch(r"[123]/3", attempt):
        raise Refused(f"smoke_ledger_entry {entry}: attempt {attempt!r}, at most 3/3 (§13.1)")
    if result and not result.lower().startswith("pending"):
        raise Refused(f"smoke_ledger_entry {entry}: it has a result already (an entry is recorded before start)")
    if sum("rehearsal of M's stages" in r[2] for r in rows.values() if len(r) > 2) > 3:
        raise Refused("the host-smoke ledger names more than 3 rehearsals of M's stages (§13.1)")


def times(cfg):
    """A rehearsal's waits and the controller's background intervals
    (``REHEARSAL_TIMES``); None for a run of the campaign (the plan's)."""
    return dict(REHEARSAL_TIMES) if rehearsal(cfg["run_id"]) else None


def validate(cfg, error):
    """The campaign's values in ``cfg`` (settings, limits, stage maxima,
    stop rules, judgement), never looser than the plan and only by its
    formulas; ``error(text)`` raises. Fills the limits left out with the
    plan's. A rehearsal's are its own fixed values (``REHEARSAL_*``)."""
    rid = cfg["run_id"]
    k = kind(rid)
    rh = rehearsal(rid)
    sc = scale(campaign_of(rid))
    # The cohort accounting revision: r110-c5's CAP runs and r110-c6's and
    # r110-c7's CAP and S runs only, and always (r110-c3 and r110-c4 are
    # closed; r110-c5's S verdict never reads it, r110-c6's does: its C1a
    # and C1b).
    acct = accounted_run(rid)
    if acct and cfg.get("cohort_accounting") != ACCT_REVISION:
        error(f"cohort_accounting: {ACCT_REVISION} ({CAMPAIGN5}'s CAP runs and {CAMPAIGN6}'s, {CAMPAIGN7}'s and "
              f"{CAMPAIGN_L}'s CAP and S runs, exactly)")
    if not acct and "cohort_accounting" in cfg:
        error(f"cohort_accounting: {CAMPAIGN5}'s CAP runs only ({CAMPAIGN6}'s, {CAMPAIGN7}'s and {CAMPAIGN_L}'s: "
              "their CAP and S runs)")
    closed = closure_run(rid)
    if closed and cfg.get("cohort_closure") != CLOSURE_REVISION:
        error(f"cohort_closure: {CLOSURE_REVISION} ({CAMPAIGN6}'s CAP2 and S1, {CAMPAIGN7}'s and {CAMPAIGN_L}'s "
              "CAP and S runs, exactly)")
    if not closed and "cohort_closure" in cfg:
        error(f"cohort_closure: {CAMPAIGN6}'s CAP2 and S1 and {CAMPAIGN7}'s and {CAMPAIGN_L}'s CAP and S runs only")
    # Stage 4's refusal-first order (docs/verification/r110-refusal-first-p1.md):
    # r110-c6's and r110-c7's CAP and S runs, exactly; refused everywhere else.
    order = stage4_order(rid)
    if order is not None and cfg.get("stage4_order") != order:
        error(f"stage4_order: {order!r} ({campaign_of(rid)}'s CAP and S runs)")
    if order is None and "stage4_order" in cfg:
        error(f"stage4_order: {CAMPAIGN6}'s, {CAMPAIGN7}'s and {CAMPAIGN_L}'s CAP and S runs only")
    if rh:
        # Never the campaign's: no attempt ledger to write, its own
        # campaign name, its run's directories outside the campaign's.
        if cfg.get("campaign") != REHEARSAL:
            error(f"campaign: {REHEARSAL!r} for a rehearsal's run ID")
        if "attempt_ledger" in cfg:
            error("attempt_ledger: a rehearsal has none (it is never a run of the campaign)")
        if cfg.get("rehearsal_times") != REHEARSAL_TIMES:
            error(f"rehearsal_times: {REHEARSAL_TIMES}")
        for name in ("run_dir", "fdb_data", "binary_path"):
            if "/r110-c3-" in cfg["remote"].get(name, "") or "/r110-c3-" in cfg.get("local_dir", ""):
                error(f"remote.{name}: a rehearsal's own area, never the campaign's (r110-c3-*)")
        why = rehearsal_root_problem(cfg.get("evidence_root")) or rehearsal_paths_problem(cfg)
        if why:
            error(why if why.startswith(("campaign_config", "smoke_ledger")) else f"evidence_root: {why}")
    else:
        camp = campaign_of(rid)
        if cfg.get("campaign") != camp:
            error(f"campaign: {camp!r} for a run ID of that campaign")
        for name in ("rehearsal_times", "campaign_config", "smoke_ledger"):
            if name in cfg:
                error(f"{name}: a rehearsal's only, never a run of the campaign")
        for name in ("evidence_root", "attempt_ledger"):
            if any(part.startswith(REHEARSAL) for part in str(cfg.get(name, "")).split("/")):
                error(f"{name}: a rehearsal's ({REHEARSAL}-*), never the campaign's")
        if camp == CAMPAIGN4:
            if "campaign_revision" in cfg:
                error(f"campaign_revision: {CAMPAIGN}'s only, never {CAMPAIGN4}'s")
            why = inherited_m_problem(cfg)
            if why:
                error(why)
        if camp in OWN_M and "campaign_revision" in cfg:
            error(f"campaign_revision: {CAMPAIGN}'s only, never {camp}'s")
        # Each check of r110-c3's own, whatever the configuration holds.
        if camp != CAMPAIGN4 and "inherited_m" in cfg:
            error(f"inherited_m: {CAMPAIGN4}'s only")
        # The revision (§15 "after CAP1: corrected rules"): CAP2's always,
        # S1's at its claim; exactly as the tools state it, never another run's
        # (r110-c4's refuses it above).
        if camp == CAMPAIGN and (label(rid) == "cap2" or "campaign_revision" in cfg):
            if cfg.get("campaign_revision") != REVISION or label(rid) not in REVISION["slots"]:
                error(f"campaign_revision: {REVISION} (CAP2's and S1's only)")
    # The binary under test (§3): a published archive, or the unpublished
    # candidate H with its build record (§15).
    if cfg["binary"].get("kind") not in candidate.KINDS:
        error(f"binary.kind: one of {candidate.KINDS}")
    s = cfg["settings"]
    for name, v in (REHEARSAL_SETTINGS if rh else run_settings(campaign_of(rid))).items():
        got = s.get(name)
        if not _num(got) or got != v:
            error(f"setting {name}={got!r}: the plan's is {v}")
    if s["object_size"] > s["chunk_bytes"]:
        error("object_size above chunk_bytes: not one chunk (§12.1)")
    if k in S_KINDS:
        try:
            want = s_values(s.get("r_b"), campaign_of(rid))
        except ValueError as e:
            error(str(e))
        for name in s_fractions(campaign_of(rid)):
            if not _num(s.get(name)) or s.get(name) != want[name]:
                error(f"setting {name}={s.get(name)!r}: the formula gives {want[name]} from r_b={s['r_b']}")
        if s.get("churn_seconds") != S_CHURN_SECONDS:
            error(f"churn_seconds: {S_CHURN_SECONDS}")
        # T8 (§4.2): S's churn is judged by its 600 s windows; an S
        # configuration without them is refused (S is never Passed without).
        if s.get("churn_window_s") != CHURN_WINDOW_S or not _num(s.get("churn_window_s")):
            error(f"churn_window_s: {CHURN_WINDOW_S} (T8)")
        live_max = want["max_live"]
    else:
        for name, v in (REHEARSAL_M if rh else sc["m_settings"]).items():
            if not _num(s.get(name)) or s.get(name) != v:
                error(f"setting {name}={s.get(name)!r}: M's is {v}")
        churn = s["churn_seconds"] * s["churn_rate"]
        objects, deletes, live = sc["m_max"]
        if s["m_fill1"] + 1 + s["m_fill2"] > objects or churn > s["m_delete"] or s["m_delete"] + churn > deletes:
            error(f"M's work outside the plan: {objects} objects, {deletes} deletes")
        live_max = budget.CEILINGS[ceilings_name(rid)]["max_live"] if rh else live
    extra = set(s) - set(SETTINGS) - (set(M_SETTINGS) if k == "m" else set(S_FRACTIONS) | {"r_b", "churn_seconds", "churn_window_s"})
    if extra:
        error(f"settings not in the plan: {sorted(extra)}")
    # A rehearsal's churn is one window of its own length.
    if (judge.churn_window_floors(s["churn_seconds"], s["churn_rate"], s["churn_seconds"]) if rh
            else churn_floors(s["churn_seconds"], s["churn_rate"])) is None:
        error("the churn: whole 600 s windows at a positive rate")
    ceil = budget.CEILINGS[ceilings_name(rid)]
    lim = cfg["limits"]
    for name, v in lim.items():
        if name not in ceil or not budget.valid_limit(v) or v > ceil[name]:
            error(f"limit {name}={v} above the plan's {ceil.get(name)}")
    # A live set left out is the plan's (S: 2 x L0), never the ceiling's.
    lim.setdefault("max_live", live_max)
    for name, v in ceil.items():
        lim.setdefault(name, v)
    if lim["max_live"] > live_max:
        error(f"limit max_live={lim['max_live']} above {live_max} (2 x L0, §5.1)" if k in S_KINDS
              else f"limit max_live={lim['max_live']} above M's {live_max}")
    mx = cfg["stage_max_s"]
    for st, v in plan_stage_max_s(rid).items():
        if not budget.valid_limit(mx.get(st, v)) or mx.get(st, v) > v:
            error(f"stage {st} maximum above the plan's {v} s")
    if set(mx) - set(STAGE_MAX_S):
        error("stage_max_s: stages 1 to 7 only")
    want_j = dict(judge.VALUES, shard_bytes_per_object=shard_bytes_per_object(s))
    j = cfg["judgement"]
    if j.get("shard_bytes_per_object") != want_j["shard_bytes_per_object"]:
        error(f"judgement.shard_bytes_per_object: {want_j['shard_bytes_per_object']} (§12.1), stated")
    if campaign_of(rid) == CAMPAIGN_L:
        # D11 (r110-l-plan.md §7, L-T13): the 8 GiB allotment judged at S's
        # absolute limits, both stated.
        want_j.update(judge.L_JUDGEMENT)
        for name, v in judge.L_JUDGEMENT.items():
            if j.get(name) != v:
                error(f"judgement.{name}: {v} (r110-l-plan.md D11), stated")
    for name, v in j.items():
        if want_j.get(name) != v:
            error(f"judgement value {name}={v}: the plan's is {want_j.get(name)}")
    roles = cfg.get("host_roles")
    if not (isinstance(roles, dict) and set(roles) == {"HOST_A", "HOST_B", "HOST_C"}
            and set(roles.values()) == set(cfg["hosts"]) and len(cfg["hosts"]) == 3):
        error("host_roles: HOST_A, HOST_B, HOST_C -> the configuration's three hosts (§4.1)")
    if cfg["load_host"] != roles["HOST_B"]:
        error("load_host: HOST_B (§4.1)")
    # The hosts with a system FoundationDB on / (§4.1, §9): their root's
    # floor depends on being listed (the preflight also detects them).
    if not {roles["HOST_A"], roles["HOST_B"]} <= set(cfg.get("system_fdb_hosts") or []):
        error("system_fdb_hosts: HOST_A and HOST_B at least (§4.1, §9, T5)")
    er = cfg.get("evidence_root")
    if not (isinstance(er, str) and os.path.isabs(er) and os.path.normpath(er) == er and er.count("/") >= 2
            and re.fullmatch(r"[A-Za-z0-9/._-]+", er)):
        error("evidence_root: the campaign's evidence root, an absolute path (§7)")
    lp = cfg.get("attempt_ledger")
    if not rh and not (isinstance(lp, str) and os.path.isabs(lp) and os.path.normpath(lp) == lp and lp.count("/") >= 2
            and re.fullmatch(r"[A-Za-z0-9/._-]+", lp)):
        error("attempt_ledger: the campaign's one attempt ledger, an absolute path (§7)")
    sr = cfg["stop_rules"]
    g = sr.get("guard", {})
    if not (_real(g.get("min_free_gib")) and g["min_free_gib"] >= FREE_FLOOR_GIB
            and _real(g.get("min_free_pct")) and FREE_FLOOR_PCT <= g["min_free_pct"] <= 100):
        error(f"stop_rules.guard: min_free_gib >= {FREE_FLOOR_GIB} and min_free_pct >= {FREE_FLOOR_PCT} (§9, T4)")
    for name, low in (("root_min_free_pct_system_fdb", ROOT_STOP_PCT),
                      ("preflight_root_min_free_pct_system_fdb", ROOT_PREFLIGHT_PCT)):
        if not (_real(sr.get(name)) and low <= sr[name] <= 100):
            error(f"stop_rules.{name}: at least {low} (§9, T5)")
    if sr["preflight_root_min_free_pct_system_fdb"] < sr["root_min_free_pct_system_fdb"]:
        error("the preflight's root floor below the stop's")
    fcap = sr.get("fdb_dir_cap_bytes")
    if not (isinstance(fcap, int) and not isinstance(fcap, bool) and 0 < fcap <= FDB_DIR_CAP_MAX):
        error(f"stop_rules.fdb_dir_cap_bytes: the private FoundationDB's cap, at most {FDB_DIR_CAP_MAX}")
    extra = sc["test_dir_extra"]
    cap = s["nodes"] * s["allotment_bytes"] + fcap + extra
    if not (isinstance(sr.get("max_test_dir_bytes"), int) and 0 < sr["max_test_dir_bytes"] <= cap):
        error(f"stop_rules.max_test_dir_bytes: at most the allotments, the FoundationDB cap and {extra >> 30} GiB "
              f"({cap})")
    if campaign_of(rid) == CAMPAIGN_L:
        _validate_l(cfg, k, error)


def _validate_l(cfg, k, error):
    """r110-l's own (r110-l-plan.md §6, §7 L-T6): D20's binary
    (``L_BINARY``), the private FoundationDB's memory and cache pinned, its
    trace limit (LM's r110-c7's, LCAP1's and L1's the configuration's,
    within ``FDB_MAX_LOGS_RANGE``), and the planned attempts within the
    approved limit."""
    from . import remote
    for name, v in L_BINARY.items():
        if cfg["binary"].get(name) != v:
            error(f"binary.{name}: {v} (D20, r110-l-plan.md §2)")
    for name, v in SCALE_L["fdb"].items():
        if cfg.get(name) != v:
            error(f"{name}: {v} (r110-l-plan.md §6)")
    if k in S_KINDS:
        try:
            n = remote.parse_memory(cfg.get("fdb_max_logs"))
        except ValueError:
            n = None
        lo, hi = FDB_MAX_LOGS_RANGE
        if n is None or not lo <= n <= hi:
            error(f"fdb_max_logs: the private FoundationDB's trace limit, {lo >> 30}GiB to {hi >> 30}GiB "
                  "(r110-l-plan.md §5, row 6)")
        if n > cfg["stop_rules"]["fdb_dir_cap_bytes"]:
            error(f"fdb_max_logs: {cfg['fdb_max_logs']} above the FoundationDB directory's cap "
                  f"({cfg['stop_rules']['fdb_dir_cap_bytes']})")
    elif "fdb_max_logs" in cfg:
        error(f"fdb_max_logs: LCAP1's and L1's only (LM's is {FDB_MAX_LOGS})")
    want = planned_attempts(cfg)
    if want > cfg["limits"]["max_attempts"]:
        error(f"the planned attempts {want} above the limit max_attempts={cfg['limits']['max_attempts']} "
              "(r110-l-design.md §5.2)")


def judgement_values(cfg):
    """The values this run is judged with (``judge.VALUES`` and the
    configuration's, which ``validate`` allows only as the plan's)."""
    return dict(judge.VALUES, **cfg["judgement"])


def run_max_s(cfg):
    if rehearsal(cfg["run_id"]):
        return REHEARSAL_RUN_S
    return scale(campaign_of(cfg["run_id"]))["run_max_s"][kind(cfg["run_id"])]


def smoke_shares(cfg):
    """The smoke stage's sub-runs (``budget.SMOKE``'s attempts), each with
    at most one object's body per attempt."""
    size = cfg["settings"]["object_size"]
    return {n: {"max_attempts": v["max_attempts"], "max_body_bytes": v["max_attempts"] * size}
            for n, v in budget.SMOKE.items()}


def allocation(cfg):
    """``budget.allocate`` of a run's approved limits: its campaign's
    ceilings and smoke shares (the 0.2.0 ones for any other run)."""
    if third(cfg["run_id"]):
        return budget.allocate(cfg["limits"], budget.CEILINGS[ceilings_name(cfg["run_id"])], smoke_shares(cfg))
    return budget.allocate(cfg["limits"])


# -- approvals (§14; T1, T6) ----------------------------------------------------


class Refused(Exception):
    pass


def revision(a, cfg):
    """Whether the approval ``a`` and the configuration ``cfg`` both name the
    revision exactly, for a run it has a slot for (CAP2, S1)."""
    return a.get("campaign_revision") == REVISION and cfg.get("campaign_revision") == REVISION \
        and label(cfg.get("run_id")) in REVISION["slots"]


def check_approval(a, cfg, tools_tree):
    """The campaign's part of an approval: this campaign and run, the
    configuration's archive, the final candidate, the tools' tree as
    computed now (T6), the plan's commit, C2's shard bytes, and a rerun
    record from the second run of a kind on. The ledger's rules are
    ``claim``'s."""
    lb, camp = run_name(cfg["run_id"]), campaign_of(cfg["run_id"])
    if lb is None:
        raise Refused(f"{cfg['run_id']} is not a run of the {CAMPAIGN}, {CAMPAIGN4}, {CAMPAIGN5}, {CAMPAIGN6}, "
                      f"{CAMPAIGN7} or {CAMPAIGN_L} campaign")
    if a.get("campaign") != camp or a.get("campaign_run") != lb:
        raise Refused(f"the approval is not for run {lb} of the {camp} campaign")
    # From here on r110-l's run by its kind of run (``L_LABELS``).
    lb = label(cfg["run_id"])
    c4, c5 = camp == CAMPAIGN4, camp in OWN_M
    # r110-c4's to r110-c7's approvals name their plan record; r110-c3's never
    # do.
    rec = campaign_record(camp)
    if rec is not None and a.get("campaign_record") != rec:
        raise Refused(f"campaign_record: {rec!r} ({camp}'s approvals)")
    if rec is None and "campaign_record" in a:
        raise Refused(f"campaign_record: {CAMPAIGN4}'s to {CAMPAIGN7}'s and {CAMPAIGN_L}'s approvals only")
    # r110-c5's CAP approvals and r110-c6's and r110-c7's CAP and S approvals
    # name the cohort accounting revision, as their configuration does; no
    # other approval names it.
    if accounted_run(cfg["run_id"]) != ("cohort_accounting" in a) \
            or ("cohort_accounting" in a and a["cohort_accounting"] != cfg.get("cohort_accounting")):
        raise Refused(f"cohort_accounting: {ACCT_REVISION}, in {CAMPAIGN5}'s CAP and {CAMPAIGN6}'s and "
                      f"{CAMPAIGN7}'s CAP and S approvals and configurations alike, never elsewhere")
    # r110-c6's CAP2 and S1 approvals and r110-c7's CAP and S approvals name
    # the closure revision, as their configuration does; no other approval
    # names it.
    if closure_run(cfg["run_id"]) != ("cohort_closure" in a) \
            or ("cohort_closure" in a and a["cohort_closure"] != cfg.get("cohort_closure")):
        raise Refused(f"cohort_closure: {CLOSURE_REVISION}, in {CAMPAIGN6}'s CAP2 and S1 and {CAMPAIGN7}'s CAP "
                      "and S approvals and configurations alike, never elsewhere")
    if "rehearsal" in a:
        raise Refused("rehearsal: a rehearsal's approval never approves a run of the campaign")
    # CAP1's approval (§15 "CAP1") is its own: never an M's or an S's, and
    # an M's or an S's is never CAP1's.
    if kind(cfg["run_id"]) == CAP:
        if a.get("kind") != CAP or a.get("judged") is not False:
            raise Refused(f'kind: "{CAP}" and judged: false (CAP1 is never judged for R-110)')
    elif "kind" in a or "judged" in a:
        raise Refused("kind, judged: CAP1's approval fields, never an M's or an S's")
    # S1's approval names CAP2's result and the gate's record (§15 "after
    # CAP1: corrected rules"; checked against the ledger and the record by
    # ``check_gate``).
    if lb == "s1":
        if not (re.fullmatch(r"[0-9a-f]{64}", str(a.get("cap_result_sha256", "")))
                and re.fullmatch(r"[0-9a-f]{64}", str(a.get("gate_record_sha256", "")))
                and isinstance(a.get("gate_record"), str) and os.path.isabs(a["gate_record"])):
            raise Refused("cap_result_sha256, gate_record (absolute path), gate_record_sha256: S1's approval names "
                          "CAP2's result and the gate's record")
    elif any(x in a for x in GATE_FIELDS):
        raise Refused(f"{', '.join(GATE_FIELDS)}: S1's approval fields only")
    if camp == CAMPAIGN_L and lb == "cap1":
        if not (re.fullmatch(r"[0-9a-f]{64}", str(a.get("pre_lcap1_record_sha256", "")))
                and isinstance(a.get("pre_lcap1_record"), str) and os.path.isabs(a["pre_lcap1_record"])):
            raise Refused("pre_lcap1_record (absolute path), pre_lcap1_record_sha256: LCAP1's approval names the "
                          "record of the check before it (r110-l-plan.md §5)")
    elif any(x in a for x in PRE_FIELDS):
        raise Refused(f"{', '.join(PRE_FIELDS)}: r110-l's LCAP1's approval fields only")
    b = cfg["binary"]
    if b.get("kind") == candidate.KIND:
        # Candidate H (§3, §15): the approval names the same binary and its
        # build record; there is no archive.
        want = {k: b.get(k) for k in ("kind", "commit", "sha256", "record_sha256")}
        if a.get("binary") != want:
            raise Refused(f"binary: the approval names {a.get('binary')!r}, the configuration {want!r}")
        if a.get("candidate") != "H" or "archive_sha256" in a:
            raise Refused("candidate: \"H\" (the unpublished candidate, §3), and no archive_sha256")
    else:
        if a.get("archive_sha256") != b["archive_sha256"]:
            raise Refused("archive_sha256: the approval names another archive")
        if a.get("candidate") != "final":
            raise Refused("candidate: \"final\" (the published archive, §3)")
    revised = revision(a, cfg)
    if c4 or c5:
        if "campaign_revision" in a:
            raise Refused(f"campaign_revision: {CAMPAIGN}'s only, never {camp}'s")
    elif lb == "cap2" or "campaign_revision" in a:
        if not revised:
            raise Refused(f"campaign_revision: {REVISION}, in the approval and the configuration alike (CAP2 and S1 "
                          "only; §15 \"after CAP1: corrected rules\")")
    top = C4_MAX_RUNS if c4 else C5_MAX_RUNS if c5 else REVISION["max_runs"] if revised else MAX_RUNS
    if camp == CAMPAIGN_L:
        top = L_MAX_RUNS
    if type(a.get("campaign_slot")) is not int or not 1 <= a["campaign_slot"] <= top:
        raise Refused(f"campaign_slot: the slot (1 to {top}) the run takes in the attempt ledger (§7)")
    if revised and a["campaign_slot"] != REVISION["slots"][lb]:
        raise Refused(f"campaign_slot: under the revision {lb} takes slot {REVISION['slots'][lb]}")
    la = a.get("ledger_anchor")
    if not (isinstance(la, dict) and type(la.get("seq")) is int and la["seq"] >= 1
            and re.fullmatch(r"[0-9a-f]{64}", str(la.get("sha256", "")))):
        raise Refused("ledger_anchor: {seq, sha256} of the attempt ledger's head when approved (§7)")
    if not isinstance(tools_tree, str) or a.get("tools_sha256") != tools_tree:
        raise Refused(f"tools_sha256: the approval names {a.get('tools_sha256')!r}, the tools here are "
                      f"{tools_tree!r} (T6)")
    if not re.fullmatch(r"[0-9a-f]{40}", str(a.get("plan_commit", ""))):
        raise Refused("plan_commit: the plan's commit (§3)")
    if a.get("shard_bytes_per_object") != cfg["judgement"].get("shard_bytes_per_object"):
        raise Refused("shard_bytes_per_object: as the configuration's (§12.1, §14 item 7)")
    prev = previous(cfg["run_id"])
    if lb in prev:
        r = a.get("rerun")
        if not isinstance(r, dict) or not all(isinstance(r.get(x), str) and r[x].strip() for x in RERUN_FIELDS):
            raise Refused(f"rerun: {', '.join(RERUN_FIELDS)} of the previous run, recorded before this one")
        if label(r["previous_run_id"]) != prev[lb] or campaign_of(r["previous_run_id"]) != camp:
            raise Refused(f"rerun.previous_run_id: run {prev[lb]}'s ID of the {camp} campaign")
    pc = a.get("pin_changes", [])
    if not isinstance(pc, list) or not all(
            isinstance(x, dict) and x.get("item") in PIN_ITEMS and isinstance(x.get("record"), str)
            and x["record"].strip() and re.fullmatch(r"[0-9a-f]{64}", str(x.get("from", ""))) for x in pc):
        raise Refused("pin_changes: [{item: archive|tools|binary, from: sha256, record: the plan's §15 record}]")


REHEARSAL_REFUSED = ("campaign", "campaign_run", "campaign_slot", "ledger_anchor", "rerun", "pin_changes")


def check_rehearsal_approval(a, cfg, tools_tree):
    """A rehearsal's approval (§15 "Rehearsal of M's stages"): ``rehearsal:
    true``, the host-smoke ledger's entry recorded before it starts, the
    tools as computed now and the configuration's binary; none of a
    campaign run's fields (no slot, no anchor: it never touches the attempt
    ledger)."""
    if not rehearsal(cfg["run_id"]):
        raise Refused(f"{cfg['run_id']} is not a rehearsal's run ID")
    if a.get("rehearsal") is not True:
        raise Refused("rehearsal: true (a rehearsal's approval)")
    bad = [k for k in REHEARSAL_REFUSED if k in a]
    if bad:
        raise Refused(f"{', '.join(bad)}: a campaign run's, never a rehearsal's")
    if type(a.get("smoke_ledger_entry")) is not int or a["smoke_ledger_entry"] < 1:
        raise Refused("smoke_ledger_entry: the host-smoke ledger's entry, recorded before the rehearsal")
    check_smoke_ledger(cfg["smoke_ledger"], a["smoke_ledger_entry"], cfg["run_id"])
    if a.get("tools_sha256") != tools_tree or not isinstance(tools_tree, str):
        raise Refused(f"tools_sha256: the approval names {a.get('tools_sha256')!r}, the tools here are "
                      f"{tools_tree!r} (T6)")
    b = cfg["binary"]
    want = {k: b.get(k) for k in ("kind", "commit", "sha256", "record_sha256")}
    if a.get("binary") != want:
        raise Refused(f"binary: the approval names {a.get('binary')!r}, the configuration {want!r}")


# -- the attempt ledger ----------------------------------------------------------


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path, evidence_root=None, heads=True, campaign=CAMPAIGN):
    """``(entries, shas)`` of ``campaign``'s ledger at ``path``
    (``shas[i]``: line i + 1's sha256); raises ``Refused`` when it is
    missing, cannot be read, its chain is broken or its last line torn, it
    is another campaign's (its ``init`` line, a run ID of its lines), or
    (``evidence_root``) a run's entry of that evidence root is not in
    it."""
    try:
        with open(path, "rb") as f:
            data = f.read()
    except FileNotFoundError:
        raise Refused(f"no attempt ledger at {path}: it is created once (`driver.py init-ledger`), never by a "
                      "run") from None
    except OSError as e:
        raise Refused(f"the attempt ledger cannot be read: {e}") from None
    if not data.endswith(b"\n"):
        raise Refused("the attempt ledger is empty or its last line is torn: nothing is taken from it")
    entries, shas, prev = [], [], GENESIS
    for n, raw in enumerate(data.splitlines(keepends=True), 1):
        try:
            e = json.loads(raw)
        except ValueError:
            raise Refused(f"the attempt ledger's line {n} does not parse") from None
        if not isinstance(e, dict) or e.get("seq") != n or e.get("prev") != prev:
            raise Refused(f"the attempt ledger's line {n} breaks its chain")
        if n == 1:
            if e.get("event") != "init" or e.get("campaign") != campaign:
                raise Refused(f"the attempt ledger's first line is not the {campaign} campaign's init")
        elif e.get("event") not in ("contact", "verdict") or campaign_of(e.get("run_id")) != campaign:
            raise Refused(f"the attempt ledger's line {n} is not an event of this campaign")
        entries.append(e)
        prev = _sha(raw)
        shas.append(prev)
    if heads:
        _check_heads(path, shas)
    if evidence_root is not None:
        known_ids = {e["run_id"] for e in entries if e["event"] == "contact"}
        try:
            names = os.listdir(evidence_root)
        except FileNotFoundError:
            names = []
        for name in names:
            rid = name[:-len(".preflight.json")] if name.endswith(".preflight.json") else name
            if label(rid) is not None and rid not in known_ids:
                raise Refused(f"{name} is in the evidence root but not in the attempt ledger: refused")
    return entries, shas


def heads_dir(path):
    """The ledger's sidecar: one file per line, created exclusively before
    the line is appended, naming its sha256."""
    return path + ".heads"


def _check_heads(path, shas):
    """Every line has its sidecar with its sha256, and no sidecar names a
    line the ledger does not have (a truncation, a lost line)."""
    d = heads_dir(path)
    try:
        names = sorted(os.listdir(d))
    except OSError as e:
        raise Refused(f"the attempt ledger's sidecar {d} cannot be read: {e}") from None
    want = [f"{n:08d}" for n in range(1, len(shas) + 1)]
    if names != want:
        extra = sorted(set(names) - set(want))
        raise Refused(f"the attempt ledger's sidecar names lines {extra[:3] or 'missing'} the ledger does not hold "
                      f"as written: truncated, re-created or edited")
    for n, sha in enumerate(shas, 1):
        try:
            rec = common.read_json(os.path.join(d, f"{n:08d}"))
        except (OSError, ValueError) as e:
            raise Refused(f"the attempt ledger's sidecar of line {n} cannot be read: {e}") from None
        if not isinstance(rec, dict) or rec.get("sha256") != sha:
            raise Refused(f"the attempt ledger's line {n} differs from its sidecar: edited")


def _sidecar(path, seq, line, rec):
    """The line's sidecar, created exclusively (a sequence number is
    written once, ever) and synced, before the line itself."""
    p = os.path.join(heads_dir(path), f"{seq:08d}")
    try:
        fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    except FileExistsError:
        raise Refused(f"line {seq} of the attempt ledger was written before: a truncated ledger is never "
                      "written again") from None
    try:
        os.write(fd, json.dumps({"seq": seq, "sha256": _sha(line), "event": rec.get("event"),
                                 "run_id": rec.get("run_id")}, sort_keys=True).encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    common.fsync_dir(heads_dir(path))


def anchor(shas):
    """The ledger's head, as an approval names it."""
    return {"seq": len(shas), "sha256": shas[-1]}


def init(path, now_iso, campaign=CAMPAIGN):
    """Create ``campaign``'s ledger (its ``init`` line), only if no file is
    there; returns its anchor. Refuses an existing one: a ledger is never
    re-created."""
    d = os.path.dirname(path)
    if not os.path.isdir(d):
        raise Refused(f"{d}: not a directory")
    if os.path.lexists(heads_dir(path)):
        raise Refused(f"{heads_dir(path)} exists: the attempt ledger is created once")
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    except FileExistsError:
        raise Refused(f"{path} exists: the attempt ledger is created once") from None
    rec = {"event": "init", "campaign": campaign, "at": now_iso, "nonce": os.urandom(16).hex(), "seq": 1,
           "prev": GENESIS}
    line = (json.dumps(rec, sort_keys=True) + "\n").encode()
    try:
        try:
            os.mkdir(heads_dir(path))
        except FileExistsError:
            raise Refused(f"{heads_dir(path)} exists: the attempt ledger is created once") from None
        _sidecar(path, 1, line, rec)
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)
    common.fsync_dir(d)
    return {"seq": 1, "sha256": _sha(line)}


@contextlib.contextmanager
def locked(path):
    """The ledger's lock (one writer at a time; a second waits)."""
    fd = os.open(path + ".lock", os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _append(path, entries, shas, rec):
    """Append ``rec``, durable (the file and its directory synced) before
    this returns: the caller contacts a host only after."""
    line = (json.dumps(dict(rec, seq=len(entries) + 1, prev=shas[-1]), sort_keys=True) + "\n").encode()
    _sidecar(path, len(entries) + 1, line, rec)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND)
    try:
        if os.write(fd, line) != len(line):
            raise OSError("short write")
        os.fsync(fd)
    finally:
        os.close(fd)
    common.fsync_dir(os.path.dirname(path))


def check_anchor(entries, shas, a, run_id, slot, approved_slot):
    """The approval's anchor against the ledger. A run's first contact:
    the ledger's head is exactly the anchor (no line after it) and the
    slot it takes is the approval's. A later contact of the same run (its
    preflight again, then its run): the anchor's line is there unchanged,
    only this run's lines follow it, and the head is this run's own last
    line (the head its own claim wrote)."""
    if not (isinstance(a, dict) and type(a.get("seq")) is int and 1 <= a["seq"]
            and re.fullmatch(r"[0-9a-f]{64}", str(a.get("sha256", "")))):
        raise Refused("ledger_anchor: {seq, sha256} of the attempt ledger's head when approved")
    if a["seq"] > len(shas) or shas[a["seq"] - 1] != a["sha256"]:
        raise Refused(f"the attempt ledger does not hold the approval's anchor (line {a['seq']}): truncated, "
                      "re-created or another ledger")
    if run_id not in runs(entries):
        if a["seq"] != len(shas):
            raise Refused(f"the attempt ledger's head is line {len(shas)}, not the approval's anchor (line "
                          f"{a['seq']}): a run's first contact needs a new approval naming the head")
        if approved_slot != slot:
            raise Refused(f"campaign_slot: the run takes slot {slot}, the approval names {approved_slot!r}")
        return
    later = [e for e in entries[a["seq"]:] if e.get("run_id") != run_id]
    if later:
        raise Refused(f"the attempt ledger has {len(later)} line(s) of other runs after the approval's anchor: "
                      "a new approval names the head")
    if entries[-1].get("run_id") != run_id:
        raise Refused("the attempt ledger's head is not this run's own last line")


def runs(entries):
    """run ID -> {"label", "slot", "commands", "evidence_dir", ...} in the
    order of their first contact."""
    out = {}
    for e in entries:
        if e["event"] != "contact":
            continue
        r = out.setdefault(e["run_id"], {"label": label(e["run_id"]), "slot": len(out) + 1, "commands": [],
                                         "archive_sha256": e.get("archive_sha256"),
                                         "binary_sha256": e.get("binary_pin"),
                                         "tools_sha256": e.get("tools_sha256"), "evidence_dir": None})
        r["commands"].append(e.get("command"))
        if e.get("command") == "run":
            r["evidence_dir"] = e.get("evidence_dir")
    return out


def verdict(entries, run_id):
    """A run's recorded outcome, or None when it is not known: the
    ledger's last ``verdict`` line for it, if its run's ``result.json``
    still has the recorded sha256 and outcome; a line without a result
    (``close``) only while there is still none and only for an outcome
    that is not Passed or Complete."""
    vs = [e for e in entries if e["event"] == "verdict" and e["run_id"] == run_id]
    d = runs(entries).get(run_id, {}).get("evidence_dir")
    if not vs or not d:
        return None
    v = vs[-1]
    # A re-judged CAP's line names its own result (``rejudge``).
    name = REJUDGED_FILE if "rejudge" in v and campaign_of(run_id) == CAMPAIGN6 else "result.json"
    p = os.path.join(d, name)
    if v.get("result_sha256") is None:
        return v.get("outcome") if not os.path.exists(p) and v.get("outcome") not in (
            judge.PASSED, COMPLETE) else None
    try:
        with open(p, "rb") as f:
            raw = f.read()
        res = json.loads(raw)
    except (OSError, ValueError):
        return None
    if _sha(raw) != v.get("result_sha256") or not isinstance(res, dict) or res.get("outcome") != v.get("outcome"):
        return None
    return v["outcome"]


GATE_FIELDS = ("cap_result_sha256", "gate_record", "gate_record_sha256")
# r110-l's LCAP1: its approval names the record of the check before it
# (r110-l-plan.md §5; ``check_pre_lcap1``).
PRE_FIELDS = ("pre_lcap1_record", "pre_lcap1_record_sha256")


def check_gate(entries, approval, run_id, cfg):
    """S1's gate (§15 "CAP1", §15 "after CAP1: corrected rules"): the
    approval's record of the gate after M and CAP2 (``gate.py``) read again,
    its sha256 the approval's, its verdict ``MET`` with every row passed,
    naming this run, its configuration, the ledger's M and CAP2 and their
    recorded result digests and the capacity identity mapping (path and
    sha256, read again); CAP2's result digest the approval's; and its rows
    and verdict exactly those of the gate computed again now from the
    ledger's M and CAP2 evidence directories, S1's configuration and that
    mapping (an edited record approved under its new sha256 never passes).
    CAP1's evidence is never an input. For r110-c4: M is the pinned M2
    (``INHERITED_M``; the record names its digest and r110-c3's final
    head), the CAP the campaign's Complete CAP1 or CAP2. Raises
    ``Refused``."""
    rs = runs(entries)
    by = {r["label"]: rid for rid, r in rs.items()}
    last = {}
    for e in entries:
        if e["event"] == "verdict":
            last[e["run_id"]] = e
    c4, own = campaign_of(run_id) == CAMPAIGN4, campaign_of(run_id) in OWN_M
    if own:
        # r110-c5 to r110-c7: its own M (M2's when it ran) and its Complete
        # CAP (r110-c6, r110-c7: the last, CAP2 after a CAP1 whose row 13a did
        # not pass).
        m = c5_m(entries, by)
        m_sha, m_dir = last.get(m, {}).get("result_sha256"), rs.get(m, {}).get("evidence_dir")
        if m is None or verdict(entries, m) != COMPLETE:
            raise Refused("the gate takes a Complete M of the campaign")
        done = [by[x] for x in ("cap1", "cap2") if x in by and verdict(entries, by[x]) == COMPLETE]
        cap = (done[-1] if campaign_of(run_id) in C6_RULES else done[0]) if done else None
    elif c4:
        # r110-c4: M is the pinned M2 (``check_inherited_m``), never a line
        # of this ledger; the CAP is the campaign's Complete one.
        m, m_sha, m_dir = INHERITED_M["run_id"], INHERITED_M["result_sha256"], cfg["inherited_m"]["evidence_dir"]
        cap = next((by[x] for x in ("cap1", "cap2") if x in by and verdict(entries, by[x]) == COMPLETE), None)
    else:
        m = by.get("m2") or by.get("m1")
        m_sha, m_dir = last.get(m, {}).get("result_sha256"), rs.get(m, {}).get("evidence_dir")
        cap = by.get("cap2")
    if cap is None or last.get(cap, {}).get("result_sha256") != approval.get("cap_result_sha256"):
        raise Refused(f"cap_result_sha256: not {'the Complete CAP' if c4 or own else 'CAP2'}'s result as the attempt ledger "
                      "recorded it")
    try:
        with open(approval["gate_record"], "rb") as f:
            raw = f.read()
        rec = json.loads(raw)
    except (OSError, ValueError, KeyError) as e:
        raise Refused(f"the gate's record not read: {e}") from None
    if _sha(raw) != approval.get("gate_record_sha256"):
        raise Refused("gate_record_sha256: the record differs from the approved one")
    rows = rec.get("rows") if isinstance(rec, dict) else None
    want = {str(i) for i in range(1, 16)}
    if not isinstance(rows, list) or not want <= {r.get("n") for r in rows if isinstance(r, dict)} \
            or any(r.get("result") != "PASS" for r in rows) or rec.get("verdict") != "MET":
        raise Refused("the gate after M and CAP2 is not met (every one of the 15 conditions, and the budget's rows, "
                      "PASS)")
    for k, v in (("s1_run_id", run_id), ("s1_config_sha256", approval.get("config_sha256")), ("cap_run_id", cap),
                 ("cap_result_sha256", approval.get("cap_result_sha256")), ("m_run_id", m),
                 ("m_result_sha256", m_sha)) + ((("m_manifest_sha256", INHERITED_M["manifest_sha256"]),
                                                 ("c3_ledger_head", INHERITED_M["c3_ledger_head"])) if c4 else ()):
        if v is None or rec.get(k) != v:
            raise Refused(f"the gate's record: {k} is not this run's, its configuration's or the ledger's")
    ident = rec.get("capacity_identity")
    if not isinstance(ident, dict) or not isinstance(ident.get("path"), str) or not os.path.isabs(ident["path"]) \
            or not re.fullmatch(r"[0-9a-f]{64}", str(ident.get("sha256", ""))):
        raise Refused("the gate's record names no capacity identity mapping (its path and sha256)")
    try:
        with open(ident["path"], "rb") as f:
            ident_raw = f.read()
    except OSError as e:
        raise Refused(f"the capacity identity mapping not read: {e}") from None
    if _sha(ident_raw) != ident["sha256"]:
        raise Refused("the capacity identity mapping differs from the one the gate's record names")
    from . import gate
    try:
        # The bytes just hashed, never the path read again (a file swapped
        # after the check is not used).
        again = gate.evaluate_cfg(m_dir, rs[cap]["evidence_dir"], cfg, approval["config_sha256"], ident["path"], ident_raw,
                                  cap_run_id=cap)
    except Exception as e:  # noqa: BLE001 - anything not recomputed is not met
        raise Refused(f"the gate not computed again from the ledger's evidence: {type(e).__name__}: {e}"[:300]) \
            from None
    norm = lambda x: json.loads(json.dumps(x, sort_keys=True, default=str))  # noqa: E731
    if norm(again["rows"]) != norm(rows) or again["verdict"] != rec.get("verdict"):
        raise Refused("the gate's record differs from the gate computed again from the ledger's evidence")
    want = {"cap_run_id": cap, "cap_result_sha256": approval.get("cap_result_sha256"), "m_run_id": m,
            "m_result_sha256": m_sha}
    if c4:
        want["m_manifest_sha256"] = INHERITED_M["manifest_sha256"]
    for k, v in want.items():
        if again.get(k) != v:
            raise Refused(f"the gate computed again: its {k} is not the ledger's or the pin's")


def check_pre_lcap1(entries, approval, run_id, cfg):
    """r110-l's LCAP1 (r110-l-plan.md §5): the approval's record of the
    check before LCAP1 (``gate.evaluate_pre``) read again, its sha256 the
    approval's, its verdict ``MET`` with every row passed, naming this run,
    its configuration and the ledger's Complete LM (M2's when it ran) with
    its recorded result digest; and its rows and verdict exactly those
    computed again now from that LM's evidence directory and this
    configuration. Raises ``Refused``."""
    from . import gate
    rs = runs(entries)
    by = {r["label"]: rid for rid, r in rs.items()}
    m = c5_m(entries, by)
    m_sha = next((e["result_sha256"] for e in reversed(entries) if e["event"] == "verdict" and e["run_id"] == m), None)
    if m is None or verdict(entries, m) != COMPLETE or m_sha is None:
        raise Refused("the check before LCAP1 takes a Complete LM of the campaign")
    try:
        with open(approval["pre_lcap1_record"], "rb") as f:
            raw = f.read()
        rec = json.loads(raw)
    except (OSError, ValueError, KeyError) as e:
        raise Refused(f"the check before LCAP1: its record not read: {e}") from None
    if _sha(raw) != approval.get("pre_lcap1_record_sha256"):
        raise Refused("pre_lcap1_record_sha256: the record differs from the approved one")
    rows = rec.get("rows") if isinstance(rec, dict) else None
    if not isinstance(rows, list) or [r.get("n") if isinstance(r, dict) else None for r in rows] != list(gate.PRE_ORDER) \
            or any(r.get("result") != "PASS" for r in rows) or rec.get("verdict") != "MET" \
            or rec.get("gate") != gate.PRE_LCAP1:
        raise Refused(f"the check before LCAP1 is not met (every one of its rows {', '.join(gate.PRE_ORDER)} PASS)")
    for k, v in (("lcap1_run_id", run_id), ("lcap1_config_sha256", approval.get("config_sha256")), ("m_run_id", m),
                 ("m_result_sha256", m_sha)):
        if v is None or rec.get(k) != v:
            raise Refused(f"the check before LCAP1: its record's {k} is not this run's, its configuration's or the "
                          "ledger's")
    try:
        again = gate.evaluate_pre(rs[m]["evidence_dir"], cfg, approval["config_sha256"])
    except Exception as e:  # noqa: BLE001 - anything not recomputed is not met
        raise Refused(f"the check before LCAP1 not computed again from LM's evidence: {type(e).__name__}: {e}"[:300]) \
            from None
    norm = lambda x: json.loads(json.dumps(x, sort_keys=True, default=str))  # noqa: E731
    if norm(again) != norm(rec):
        raise Refused("the check before LCAP1's record differs from the check computed again from LM's evidence")
    check_own_memory("the check before LCAP1")


def check_own_memory(what):
    """The operator's limit (2.5 GiB, r110-l-plan.md §5) on this process's
    peak so far, read just after the claim computed ``what`` again: above
    it the claim is refused before any host contact. Raises ``Refused``."""
    from . import gate
    peak = gate.own_peak_rss()
    if peak > gate.OPERATOR_MAX:
        raise Refused(f"the operator's memory: {peak} bytes after computing {what} again, above "
                      f"{gate.OPERATOR_MAX} (r110-l-plan.md §5)")


def check_gate_l(entries, approval, run_id, cfg):
    """r110-l's L1 (r110-l-plan.md §5): the approval's record of the gate
    after LCAP1 (``gate.evaluate_l``) read again, its sha256 the
    approval's, its verdict ``MET`` with every row passed, naming this run,
    its configuration, the ledger's Complete LM (M2's when it ran) and
    Complete LCAP1 with their recorded result digests (LCAP1's the
    approval's ``cap_result_sha256``) and the capacity identity mapping
    (path and sha256, read again); and the whole record exactly the one
    computed again now from those runs' evidence directories, this
    configuration and the mapping's bytes as read; then the claim's own
    memory (``check_own_memory``). Raises ``Refused``."""
    from . import gate
    rs = runs(entries)
    by = {r["label"]: rid for rid, r in rs.items()}
    sha = {e["run_id"]: e["result_sha256"] for e in entries if e["event"] == "verdict"}
    m, k = c5_m(entries, by), by.get("cap1")
    for name, rid in (("LM", m), ("LCAP1", k)):
        if rid is None or verdict(entries, rid) != COMPLETE or sha.get(rid) is None:
            raise Refused(f"the gate after LCAP1 takes a Complete {name} of the campaign")
    if sha[k] != approval.get("cap_result_sha256"):
        raise Refused("cap_result_sha256: not LCAP1's result as the attempt ledger recorded it")
    try:
        with open(approval["gate_record"], "rb") as f:
            raw = f.read()
        rec = json.loads(raw)
    except (OSError, ValueError, KeyError) as e:
        raise Refused(f"the gate after LCAP1: its record not read: {e}") from None
    if _sha(raw) != approval.get("gate_record_sha256"):
        raise Refused("gate_record_sha256: the gate after LCAP1's record differs from the approved one")
    rows = rec.get("rows") if isinstance(rec, dict) else None
    if not isinstance(rows, list) or [r.get("n") if isinstance(r, dict) else None for r in rows] != list(gate.L_ORDER) \
            or any(r.get("result") != "PASS" for r in rows) or rec.get("verdict") != "MET" \
            or rec.get("gate") != gate.L_GATE:
        raise Refused(f"the gate after LCAP1 is not met (every one of its rows {', '.join(gate.L_ORDER)} PASS)")
    for key, v in (("s1_run_id", run_id), ("s1_config_sha256", approval.get("config_sha256")), ("m_run_id", m),
                   ("m_result_sha256", sha[m]), ("cap_run_id", k), ("cap_result_sha256", sha[k])):
        if v is None or rec.get(key) != v:
            raise Refused(f"the gate after LCAP1: its record's {key} is not this run's, its configuration's or the "
                          "ledger's")
    ident = rec.get("capacity_identity")
    if not isinstance(ident, dict) or not isinstance(ident.get("path"), str) or not os.path.isabs(ident["path"]):
        raise Refused("the gate after LCAP1's record names no capacity identity mapping (its path and sha256)")
    try:
        with open(ident["path"], "rb") as f:
            ident_raw = f.read()
    except OSError as e:
        raise Refused(f"the capacity identity mapping not read: {e}") from None
    if _sha(ident_raw) != ident.get("sha256"):
        raise Refused("the capacity identity mapping differs from the one the gate after LCAP1's record names")
    try:
        again = gate.evaluate_l(rs[m]["evidence_dir"], rs[k]["evidence_dir"], cfg, approval["config_sha256"],
                                ident["path"], ident_raw, cap_run_id=k)
    except Exception as e:  # noqa: BLE001 - anything not recomputed is not met
        raise Refused(f"the gate after LCAP1 not computed again from the ledger's evidence: {type(e).__name__}: "
                      f"{e}"[:300]) from None
    norm = lambda x: json.loads(json.dumps(x, sort_keys=True, default=str))  # noqa: E731
    if norm(again) != norm(rec):
        raise Refused("the gate after LCAP1's record differs from the gate computed again from the evidence")
    check_own_memory("the gate after LCAP1")


def check_slot(entries, run_id, command, revised=False):
    """The slot ``run_id`` takes (an int), or ``Refused`` (§7; ``revised``:
    its approval and configuration name ``REVISION``)."""
    lb = label(run_id)
    rs = runs(entries)
    if run_id in rs:
        if "run" in rs[run_id]["commands"]:
            raise Refused(f"{run_id} was run already: a run is never repeated")
        return rs[run_id]["slot"]
    if campaign_of(run_id) == CAMPAIGN4:
        return _slot_c4(entries, rs, lb)
    if campaign_of(run_id) in OWN_M:
        return _slot_c5(entries, rs, lb, campaign_of(run_id))
    if run_id in RETIRED:
        raise Refused(f"{run_id}: documentation only, never claimed (§15 \"after CAP1: Incomplete\")")
    by = {r["label"]: rid for rid, r in rs.items()}
    if lb in by:
        raise Refused(f"run {lb} took its slot as {by[lb]}: a new run ID adds none")
    top = REVISION["max_runs"] if revised else MAX_RUNS
    if len(rs) >= top:
        raise Refused(f"the campaign's {top} runs are used")
    if not revised and (lb in ("cap2", "s1") or "cap2" in by):
        raise Refused(f"{lb}: only under the revision (§15 \"{REVISION_RECORD}\"), named by its approval and "
                      "configuration")
    if lb == "m2":
        if "m1" not in by:
            raise Refused("m2 follows m1")
        if any(x in by for x in ("s1", "s2", "s3")):
            raise Refused("no M after an S run")
        if "cap1" in by:
            raise Refused("no M after CAP1")
        if verdict(entries, by["m1"]) == COMPLETE:
            raise Refused("m1 is Complete: no second M")
    elif lb == "cap1":
        m = by.get("m2") or by.get("m1")
        if m is None or verdict(entries, m) != COMPLETE:
            raise Refused("CAP1 needs a Complete M run (§15 \"CAP1\")")
        # A second layer: S1 needs CAP1, so an S before CAP1 is only in a
        # ledger written under the rule before CAP1 (§7 as it was).
        if any(x in by for x in ("s1", "s2", "s3")):
            raise Refused("no CAP1 after an S run")
    elif lb == "cap2":
        m = by.get("m2") or by.get("m1")
        if m is None or verdict(entries, m) != COMPLETE:
            raise Refused("CAP2 needs a Complete M run")
        if "cap1" not in by or verdict(entries, by["cap1"]) not in (INCOMPLETE, NOT_RUN):
            raise Refused("CAP2 only after a CAP1 recorded as not Complete (§15 \"after CAP1: corrected rules\")")
        if any(x in by for x in ("s1", "s2", "s3")):
            raise Refused("no CAP2 after an S run")
    elif lb == "s1":
        m = by.get("m2") or by.get("m1")
        if m is None or verdict(entries, m) != COMPLETE:
            raise Refused("S1 needs a Complete M run (§6.3, §7)")
        if "cap2" not in by or verdict(entries, by["cap2"]) != COMPLETE:
            raise Refused("S1 only after a Complete CAP2, its result.json as recorded (§15 \"after CAP1: corrected "
                          "rules\"; and only with the gate after M and CAP2 met, check_gate); never on CAP1's")
    elif lb in ("s2", "s3"):
        raise Refused(f"no {lb}: CAP1 took S2's slot, and S has no rerun (§15 \"CAP1\")")
    elif lb == "m1" and rs:
        raise Refused("m1 is the campaign's first run")
    if revised and REVISION["slots"].get(lb) != len(rs) + 1:
        # The revision's two slots, each for its one run only.
        raise Refused(f"under the revision {lb} takes slot {REVISION['slots'].get(lb)}, not slot {len(rs) + 1}")
    return len(rs) + 1


def check_inherited_m(cfg):
    """The pinned M of an r110-c4 run (``INHERITED_M``), verified at every
    claim, never re-judged: r110-c3's ledger reads whole and ends exactly at
    the pinned head (it is final); its M2 run contact names the
    configuration's evidence directory; M2's verdict is Complete with the
    pinned result digest, its ``result.json`` still that; and the files the
    gate reads hash to the pinned digest. Raises ``Refused``."""
    why = inherited_m_problem(cfg)
    if why:
        raise Refused(why)
    im, pin = cfg["inherited_m"], INHERITED_M
    entries, shas = read(im["c3_ledger"], campaign=CAMPAIGN)
    if anchor(shas) != pin["c3_ledger_head"]:
        raise Refused(f"{CAMPAIGN}'s ledger does not end at the pinned head {pin['c3_ledger_head']}: not its final "
                      "ledger")
    r = runs(entries).get(pin["run_id"]) or {}
    if r.get("evidence_dir") != im["evidence_dir"]:
        raise Refused(f"inherited_m.evidence_dir: not the evidence directory {CAMPAIGN}'s ledger records for "
                      f"{pin['run_id']}")
    vs = [e for e in entries if e["event"] == "verdict" and e["run_id"] == pin["run_id"]]
    if not vs or vs[-1].get("result_sha256") != pin["result_sha256"] \
            or verdict(entries, pin["run_id"]) != COMPLETE:
        raise Refused(f"{pin['run_id']}: not Complete with the pinned result.json in {CAMPAIGN}'s ledger and evidence")
    digests = {}
    for name, p in inherited_files(im["evidence_dir"], pin["run_id"]).items():
        try:
            with open(p, "rb") as f:
                digests[name] = _sha(f.read())
        except OSError as e:
            raise Refused(f"M's evidence not read ({name}): {e}") from None
    if inherited_digest(digests) != pin["manifest_sha256"]:
        raise Refused("M's evidence differs from the pinned digest of the files the gate reads")


def _slot_c4(entries, rs, lb):
    """r110-c4's slot for a new run ``lb`` (§15 "2026-12-10, a new campaign
    r110-c4"): CAP2 only after a CAP1 recorded as not Complete; S1 only
    after a Complete CAP (its gate is ``check_gate``'s); so CAP1 is the
    first. Three at most, a consumed slot never returned."""
    by = {r["label"]: rid for rid, r in rs.items()}
    if lb in by:
        raise Refused(f"{CAMPAIGN4}'s run {lb} took its slot as {by[lb]}: a new run ID adds none")
    if len(rs) >= C4_MAX_RUNS:
        raise Refused(f"the {CAMPAIGN4} campaign's {C4_MAX_RUNS} runs are used")
    if lb == "cap2":
        v = verdict(entries, by["cap1"]) if "cap1" in by else None
        if v is None or v == COMPLETE:
            raise Refused("CAP2 only after a CAP1 recorded as not Complete (no CAP after a Complete CAP)")
    elif lb == "s1":
        if not any(verdict(entries, by[x]) == COMPLETE for x in ("cap1", "cap2") if x in by):
            raise Refused("S1 only after a Complete CAP of the campaign, its result.json as recorded (and only with "
                          "the gate after M2 and that CAP met, check_gate)")
    elif lb != "cap1":
        raise Refused(f"{lb}: not a run of the {CAMPAIGN4} campaign")
    return len(rs) + 1


def c5_m(entries, by):
    """r110-c5's M: M2 if it ran, else M1 (its run ID), or None."""
    return by.get("m2") or by.get("m1")


def _slot_c5(entries, rs, lb, camp=CAMPAIGN5):
    """r110-c5's (and r110-c6's and r110-c7's) slot for a new run ``lb``
    (r110-c5-plan.md §4): M1 first; M2 only after an M1 recorded as not
    Complete, before any CAP; CAP1 only after a Complete M (M2's when it
    ran); CAP2 only after a CAP1 recorded as not Complete (r110-c6, r110-c7:
    or Complete, the claim then
    requiring its row 13a not passed, ``check_c6_cap2``); S1 only after a
    Complete CAP (its gate is ``check_gate``'s). Five at most (r110-l: four;
    its run IDs name no CAP2), a consumed slot never returned."""
    by = {r["label"]: rid for rid, r in rs.items()}
    if lb in by:
        raise Refused(f"{camp}'s run {lb} took its slot as {by[lb]}: a new run ID adds none")
    top = L_MAX_RUNS if camp == CAMPAIGN_L else C5_MAX_RUNS
    if len(rs) >= top:
        raise Refused(f"the {camp} campaign's {top} runs are used")
    m = c5_m(entries, by)
    m_done = m is not None and verdict(entries, m) == COMPLETE
    if lb == "m1":
        if rs:
            raise Refused("m1 is the campaign's first run")
    elif lb == "m2":
        if (verdict(entries, by["m1"]) if "m1" in by else None) in (None, COMPLETE):
            raise Refused("m2 only after an M1 recorded as not Complete")
        if any(x in by for x in ("cap1", "cap2", "s1")):
            raise Refused("no M after a CAP or S run")
    elif lb == "cap1":
        if not m_done:
            raise Refused("CAP1 needs a Complete M (M2's when it ran)")
        if "s1" in by:
            raise Refused("no CAP after an S run")
    elif lb == "cap2":
        v1 = verdict(entries, by["cap1"]) if "cap1" in by else None
        if v1 is None or (v1 == COMPLETE and camp not in C6_RULES):
            raise Refused("CAP2 only after a CAP1 recorded as not Complete (no CAP after a Complete CAP)")
        if "s1" in by:
            raise Refused("no CAP after an S run")
    elif lb == "s1":
        if not m_done:
            raise Refused("S1 needs a Complete M")
        if not [x for x in ("cap1", "cap2") if x in by and verdict(entries, by[x]) == COMPLETE]:
            raise Refused("S1 only after a Complete CAP of the campaign, its result.json as recorded (and only with "
                          "the gate after M and that CAP met, check_gate)")
    else:
        raise Refused(f"{lb}: not a run of the {camp} campaign")
    return len(rs) + 1


def m_r_b(m_dir, result_sha256):
    """``R_b`` derived (``derive_r_b``) from an M's evidence directory, its
    ``result.json`` the one the ledger recorded. Raises ``Refused``."""
    from . import gate
    try:
        m = gate.Run(m_dir)
    except (OSError, ValueError, KeyError) as e:
        raise Refused(f"M's evidence not read: {e}") from None
    if m.result_sha256 != result_sha256:
        raise Refused("M's result.json is not the one the attempt ledger recorded")
    try:
        return derive_r_b(m.cfg, m.tl, m.samples, m.result)["r_b"]
    except (Underived, ValueError) as e:
        raise Refused(f"R_b not derived from M: {e}") from None


def check_c5_scale(entries, cfg):
    """An r110-c5 CAP's configuration at S's values from the campaign's own
    M (r110-c5-plan.md §4): its ``r_b`` the one derived from M's evidence
    (M2's when it ran); S's fractions follow from it (``validate``).
    Raises ``Refused``."""
    rs = runs(entries)
    by = {r["label"]: rid for rid, r in rs.items()}
    m = c5_m(entries, by)
    sha = next((e["result_sha256"] for e in reversed(entries) if e["event"] == "verdict" and e["run_id"] == m), None)
    if m is None or verdict(entries, m) != COMPLETE or sha is None:
        raise Refused("a CAP needs a Complete M of the campaign")
    r_b = m_r_b(rs[m]["evidence_dir"], sha)
    if cfg["settings"].get("r_b") != r_b:
        raise Refused(f"settings.r_b: {r_b}, derived from {m}'s evidence (S's values from it), not "
                      f"{cfg['settings'].get('r_b')}")


def check_c6_cap2(entries):
    """r110-c6's (and r110-c7's) CAP2 (r110-c6-plan.md §4): after a CAP1 recorded as not
    Complete, or after a Complete CAP1 whose CAP rows 11, 13, 14 and the
    churn passed and whose row 13a did not, computed again from CAP1's
    evidence (its ``result.json`` the one the ledger recorded). Raises
    ``Refused``."""
    from . import accounting, cap, gate
    rs = runs(entries)
    by = {r["label"]: rid for rid, r in rs.items()}
    c1 = by.get("cap1")
    if c1 is None or verdict(entries, c1) != COMPLETE:
        return
    sha = next((e["result_sha256"] for e in reversed(entries) if e["event"] == "verdict" and e["run_id"] == c1), None)
    try:
        k = gate.Run(rs[c1]["evidence_dir"])
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise Refused(f"CAP1's evidence not read: {e}") from None
    if k.result_sha256 != sha:
        raise Refused("CAP1's result.json is not the one the attempt ledger recorded")
    if k.run_id != c1 or not cap.accounted(k.cfg) or k.cfg.get("stage4_order") != cap.REFUSAL_FIRST \
            or not cap.refusal_first(k.tl):
        raise Refused(f"CAP1's evidence is not {c1}'s, a refusal-first CAP under {ACCT_RECORD!r}")
    try:
        nodes = tuple(f"node{i}" for i in range(k.cfg["settings"]["nodes"]))
        g = cap.gate(cap.analyse(k.samples, k.records, k.tl, k.cfg, nodes,
                                 smoke=accounting.read_smoke(k.dir) if cap.accounted(k.cfg) else None), k.tl, k.cfg)
    except Exception as e:  # noqa: BLE001 - any row not computed refuses CAP2
        raise Refused(f"CAP1's rows not computed: {type(e).__name__}: {e}") from None
    rows = {n: (g.get(n) or {}).get("result") for n in ("11", "13", "14", "churn", "13a")}
    if any(rows[n] != "PASS" for n in ("11", "13", "14", "churn")) or rows["13a"] not in ("FAIL", "NOT EVALUABLE"):
        raise Refused(f"CAP2 after a Complete CAP1 only when its rows 11, 13, 14 and the churn passed and row 13a did "
                      f"not ({rows})")


def binary_pin(binary):
    """One digest of the binary under test: its kind, commit, sha256 and
    its build record's or archive's sha256 (M and S must name the same)."""
    ident = [binary.get("kind", candidate.PUBLISHED_KIND), binary.get("commit"), binary.get("sha256"),
             binary.get("record_sha256") or binary.get("archive_sha256")]
    return hashlib.sha256(json.dumps(ident).encode()).hexdigest()


def required_pin_changes(rs, cfg_archive, tools_tree, cfg_binary):
    """The ``pin_changes`` an approval needs, derived from the ledger's
    history (§3: a pinned item changed is a §15 record): one ``{item, from,
    runs}`` for each archive, tools or binary digest an earlier run in the
    ledger ran on that differs from this run's."""
    out = {}
    for rid, r in rs.items():
        for item, now in (("archive", cfg_archive), ("tools", tools_tree), ("binary", cfg_binary)):
            was = r.get(f"{item}_sha256")
            if was != now:
                out.setdefault((item, was), []).append(rid)
    return [{"item": i, "from": f, "runs": v} for (i, f), v in out.items()]


def _pins(rs, approval, cfg_archive, tools_tree, cfg_binary):
    """Every earlier run on the same archive, binary and tools, unless the
    approval records the change (§3: a pinned item changed is a §15 record;
    it keeps the attempt budget)."""
    changes = {(x["item"], x["from"]) for x in approval.get("pin_changes", [])}
    for x in required_pin_changes(rs, cfg_archive, tools_tree, cfg_binary):
        if (x["item"], x["from"]) not in changes:
            raise Refused(f"{x['runs'][0]} ran on another {x['item']} ({x['from']}): a changed pin needs its §15 "
                          "record in the approval's pin_changes")


def claim(cfg, command, approval, tools_tree, approval_sha256, now_iso, evidence_root):
    """Under the ledger's lock: check the approval's anchor, the slot
    rules and the previous run's rerun record, then write the ``contact``
    line, durable, before the caller's first contact with a host. Returns
    the entry. Raises ``Refused``."""
    path, rid = cfg["attempt_ledger"], cfg["run_id"]
    if label(rid) is None:
        # A rehearsal (or any other ID) never takes a slot.
        raise Refused(f"{rid} is not a run of the {CAMPAIGN} campaign: no slot")
    evidence_root = os.path.abspath(evidence_root)
    with locked(path):
        entries, shas = read(path, evidence_root, campaign=campaign_of(rid))
        if approval.get("config_sha256") in RETIRED:
            raise Refused("the documentation-only S1 configuration is never claimed (§15 \"after CAP1: Incomplete\")")
        slot = check_slot(entries, rid, command, revision(approval, cfg))
        check_anchor(entries, shas, approval.get("ledger_anchor"), rid, slot, approval.get("campaign_slot"))
        rs = runs(entries)
        _pins({k: v for k, v in rs.items() if k != rid}, approval, cfg["binary"].get("archive_sha256"), tools_tree,
              binary_pin(cfg["binary"]))
        lb = label(rid)
        if campaign_of(rid) == CAMPAIGN4:
            check_inherited_m(cfg)
        if campaign_of(rid) == CAMPAIGN_L and lb == "s1":
            # The gate after LCAP1 (r110-l-plan.md §5), never S's.
            check_gate_l(entries, approval, rid, cfg)
        if campaign_of(rid) == CAMPAIGN_L and lb == "cap1":
            check_pre_lcap1(entries, approval, rid, cfg)
        if campaign_of(rid) in OWN_M and kind(rid) == CAP:
            check_c5_scale(entries, cfg)
        if campaign_of(rid) in C6_RULES and lb == "cap2":
            check_c6_cap2(entries)
        if lb == "s1" and campaign_of(rid) != CAMPAIGN_L:
            check_gate(entries, approval, rid, cfg)
        prev = previous(rid)
        if lb in prev:
            r = approval["rerun"]
            by = {x["label"]: k for k, x in rs.items()}
            if by.get(prev[lb]) != r["previous_run_id"]:
                raise Refused(f"rerun.previous_run_id: {by.get(prev[lb])} is run {prev[lb]}")
            d = rs[r["previous_run_id"]]["evidence_dir"] or os.path.join(evidence_root, r["previous_run_id"])
            try:
                rec = common.read_json(os.path.join(d, "rerun-record.json"))
            except (OSError, ValueError) as e:
                raise Refused(f"the rerun record of {r['previous_run_id']} not in its evidence: {e}") from None
            if not isinstance(rec, dict) or any(rec.get(x) != r[x] for x in RERUN_FIELDS):
                raise Refused("the rerun record in the previous run's evidence differs from the approval's")
        e = {"event": "contact", "run_id": rid, "label": lb, "slot": slot, "command": command, "at": now_iso,
             "archive_sha256": cfg["binary"].get("archive_sha256"), "tools_sha256": tools_tree,
             "binary_pin": binary_pin(cfg["binary"]), "binary_label": candidate.label(cfg["binary"]),
             "approval_sha256": approval_sha256, "evidence_dir": os.path.join(evidence_root, rid)}
        _append(path, entries, shas, e)
        return dict(e, ledger_head={"seq": len(entries) + 1, "sha256": read(path, campaign=campaign_of(rid))[1][-1]})


def record_verdict(cfg, outcome, result_path):
    """The run's outcome and its ``result.json``'s sha256, appended."""
    path, run_id = cfg["attempt_ledger"], cfg["run_id"]
    if label(run_id) is None:
        raise Refused(f"{run_id} is not a run of the {CAMPAIGN} campaign: no verdict line")
    with open(result_path, "rb") as f:
        sha = _sha(f.read())
    with locked(path):
        entries, shas = read(path, campaign=campaign_of(run_id))
        if "run" not in runs(entries).get(run_id, {}).get("commands", []):
            raise Refused(f"{run_id} has no run contact in the attempt ledger")
        _append(path, entries, shas, {"event": "verdict", "run_id": run_id, "outcome": outcome,
                                      "result_sha256": sha})


def close(cfg):
    """A run whose verdict was not recorded (the driver ended first):
    Inconclusive (S) or Incomplete (M, CAP1) with no result (§12: a run without
    result.json). Refused when a verdict is already recorded, and when a
    ``result.json`` is there: the driver records its digest at the run's
    end, and one it did not record is not trusted (a §15 repair)."""
    path, run_id = cfg["attempt_ledger"], cfg["run_id"]
    with locked(path):
        entries, shas = read(path, campaign=campaign_of(run_id))
        r = runs(entries).get(run_id)
        if not r or "run" not in r["commands"]:
            raise Refused(f"{run_id} has no run contact in the attempt ledger")
        if any(e["event"] == "verdict" and e["run_id"] == run_id for e in entries):
            raise Refused(f"{run_id}'s verdict is recorded already")
        p = os.path.join(r["evidence_dir"], "result.json")
        if os.path.lexists(p):
            raise Refused(f"{p} exists without the driver's recorded digest: not trusted; a §15 repair decides")
        outcome, sha = (INCOMPLETE if kind(run_id) in ("m", CAP) else judge.INCONCLUSIVE), None
        rec = {"event": "verdict", "run_id": run_id, "outcome": outcome, "result_sha256": sha, "closed": True}
        _append(path, entries, shas, rec)
        return rec


def check_rejudge(entries, run_id, d):
    """r110-c6's CAP re-judged (``REJUDGE_RECORD``): its one verdict line
    Incomplete with its ``result.json``; nothing in that result missing but
    the evidence, whose only failure is the collection's, every entry of
    which (the timeline's whole list, not the result's first five) a log
    capped; the run's collection now complete, each of those logs saved
    whole (the saved copy hashed again, its sha256 the one the collection
    recorded for the host's file) and its capped copy its last bytes; and the same judge (``cap.judge_cap``) on the saved evidence
    giving that result, but for the evidence, Complete. Returns ``(the
    re-judged result, its rejudge record)``; raises ``Refused``."""
    from . import accounting, cap
    if campaign_of(run_id) != CAMPAIGN6 or kind(run_id) != CAP:
        raise Refused(f"rejudge: {CAMPAIGN6}'s CAP runs only")
    r = runs(entries).get(run_id)
    if not r or "run" not in r["commands"] or r["evidence_dir"] != d:
        raise Refused(f"{run_id} has no run contact with its evidence at {d}")
    vs = [e for e in entries if e["event"] == "verdict" and e["run_id"] == run_id]
    if len(vs) != 1 or vs[0].get("outcome") != INCOMPLETE or not vs[0].get("result_sha256") or "closed" in vs[0]:
        raise Refused(f"{run_id}: one verdict line, Incomplete with its result.json, and never re-judged")
    try:
        with open(os.path.join(d, "result.json"), "rb") as f:
            raw = f.read()
        res = json.loads(raw)
        saved = common.read_json(os.path.join(d, "config.json"))
        tl = common.read_json(os.path.join(d, "timeline.json"))
        samples = common.read_json(os.path.join(d, "samples.json"))
        records = ledger_mod.read_json_array(os.path.join(d, "ledger.json"))
        with open(os.path.join(d, "private", "manifest.json"), "rb") as f:
            man_raw = f.read()
        man = json.loads(man_raw)
    except (OSError, ValueError) as e:
        raise Refused(f"{run_id}'s evidence not read: {e}") from None
    if _sha(raw) != vs[0]["result_sha256"] or res.get("outcome") != INCOMPLETE:
        raise Refused(f"{run_id}'s result.json is not the one the attempt ledger recorded")
    cfg = saved.get("config") or {}
    if cfg.get("run_id") != run_id:
        raise Refused(f"{run_id}'s config.json is another run's")
    # The collection's whole list, as the driver wrote it at the run's end;
    # the result's failure is built from its first five (driver.Run).
    he = tl.get("host_evidence") if isinstance(tl.get("host_evidence"), dict) else {}
    inc = he.get("incomplete")
    items = [CAPPED.fullmatch(x) if isinstance(x, str) else None for x in inc] if isinstance(inc, list) else []
    if not items or not all(items) or set(he) != {"complete", "attempt", "files", "incomplete"} \
            or he.get("complete") is not False:
        raise Refused("rejudge: an evidence failure other than a capped log (the collection's list: "
                      f"{inc!r})"[:300])
    capped = {m.group(1): int(m.group(2)) for m in items}
    fails = [f"host_evidence: incomplete: {inc[:5]}"]
    if res.get("evidence_failures") != fails:
        raise Refused(f"rejudge: an evidence failure other than a capped log: {res.get('evidence_failures')!r}"[:300])
    if res.get("findings") != [] or res.get("stop") is not None \
            or res.get("missing") != ["evidence: " + "; ".join(fails)[:300]]:
        raise Refused("rejudge: only when the evidence's capped logs are all that is missing (no finding, no stop)")
    if man.get("complete") is not True or man.get("incomplete") or man.get("errors") or man.get("run_id") != run_id:
        raise Refused(f"{run_id}'s collection is not complete")
    files = {x.get("path"): x for x in man.get("files", [])}
    logs = []
    for p, n in sorted(capped.items()):
        x = files.get(p) or {}
        if x.get("capped") is not False or x.get("saved_from") != 0 or x.get("verified") is not True \
                or x.get("saved_sha256") != x.get("sha256") or x.get("saved_bytes") != x.get("size") \
                or not x.get("size", 0) > n:
            raise Refused(f"rejudge: {p} not saved whole by the collection")
        try:
            whole = open(os.path.join(d, "private", "host", *p.split("/")), "rb").read()
            sup = os.path.join(d, "private", "superseded")
            copies = [os.path.join(sup, a, *p.split("/")) for a in sorted(os.listdir(sup))]
            copies = [open(c, "rb").read() for c in copies if os.path.isfile(c)]
        except OSError as e:
            raise Refused(f"rejudge: {p}'s saved copies not read: {e}") from None
        if _sha(whole) != x["sha256"] or len(whole) != x["size"]:
            raise Refused(f"rejudge: {p}'s saved copy is not the host's file")
        if not copies or any(len(c) != n or not whole.endswith(c) for c in copies):
            raise Refused(f"rejudge: {p}'s capped copy is not the last bytes of the file saved whole")
        logs.append({"path": p, "sha256": x["sha256"], "size": x["size"], "capped_at": n})
    nodes = tuple(f"node{i}" for i in range(cfg["settings"]["nodes"]))
    try:
        again = cap.judge_cap(samples, records, tl, res["stop"], cfg, nodes, ("gateway0",),
                              accounting.read_smoke(d) if cap.accounted(cfg) else None)
    except Exception as e:  # noqa: BLE001 - not judged again: not re-judged
        raise Refused(f"rejudge: not judged again: {type(e).__name__}: {e}"[:300]) from None
    if tl.get("binary"):
        again["binary"] = tl["binary"]
    norm = lambda x: json.loads(json.dumps(x, sort_keys=True, default=str))  # noqa: E731
    rest = lambda x: {k: v for k, v in x.items() if k not in ("outcome", "missing", "evidence_failures")}  # noqa: E731
    if again.get("outcome") != COMPLETE or again.get("missing") != [] or norm(rest(again)) != norm(rest(res)):
        raise Refused("rejudge: the judge on the saved evidence does not give the recorded result Complete "
                      f"(outcome {again.get('outcome')}, missing {again.get('missing')})"[:300])
    rec = {"record": REJUDGE_RECORD, "from_result_sha256": vs[0]["result_sha256"],
           "manifest_sha256": _sha(man_raw), "logs": logs}
    return dict(again, rejudged=rec), rec


def rejudge(cfg):
    """``check_rejudge`` under the ledger's lock: the re-judged result
    written (``REJUDGED_FILE``, created once, beside the original) and its
    verdict line appended, naming it. Returns the line."""
    path, run_id = cfg["attempt_ledger"], cfg["run_id"]
    with locked(path):
        entries, shas = read(path, campaign=campaign_of(run_id))
        d = (runs(entries).get(run_id) or {}).get("evidence_dir")
        new, rec = check_rejudge(entries, run_id, d)
        data = json.dumps(new, indent=1, sort_keys=True).encode()
        p = os.path.join(d, REJUDGED_FILE)
        try:
            fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        except FileExistsError:
            # Written by an attempt that ended before its line: the same
            # bytes (the judge is deterministic) are taken, never others.
            with open(p, "rb") as f:
                if f.read() != data:
                    raise Refused(f"{p} exists and is not this re-judgment: refused") from None
            fd = None
        if fd is not None:
            try:
                os.write(fd, data)
                os.fsync(fd)
            finally:
                os.close(fd)
        common.fsync_dir(d)
        line = {"event": "verdict", "run_id": run_id, "outcome": COMPLETE, "result_sha256": _sha(data),
                "rejudge": rec}
        _append(path, entries, shas, line)
        return line


def known(cfg, run_id):
    """Whether ``run_id`` made contact (collect and teardown are only for
    those)."""
    entries, _ = read(cfg["attempt_ledger"], campaign=campaign_of(run_id))
    return run_id in runs(entries)


def repair_orphan_sidecar(cfg):
    """The one repair of the ledger (§15): a claim or verdict that ended
    between creating a line's sidecar and appending the line leaves one
    sidecar beyond the ledger's end, and every read refuses. Its sidecar
    is removed only when the ledger itself reads whole (its chain, no torn
    line), every line has its own sidecar with its sha256, and exactly one
    more sidecar exists, numbered the line after the last, whose sha256 is
    no line's. No line is changed. Such a claim never reached a host: no
    slot was spent. Returns what was removed and the head (for the §15
    record and the coordinator's)."""
    path = cfg["attempt_ledger"]
    with locked(path):
        entries, shas = read(path, heads=False, campaign=campaign_of(cfg["run_id"]))
        d = heads_dir(path)
        names = sorted(os.listdir(d))
        want = [f"{n:08d}" for n in range(1, len(shas) + 1)]
        orphan = f"{len(shas) + 1:08d}"
        if names != want + [orphan]:
            raise Refused(f"not one orphan sidecar numbered {orphan} beside a sidecar per line: no repair "
                          f"(found {len(names)} sidecars for {len(shas)} lines)")
        for n, sha in enumerate(shas, 1):
            rec = common.read_json(os.path.join(d, f"{n:08d}"))
            if not isinstance(rec, dict) or rec.get("sha256") != sha:
                raise Refused(f"line {n} differs from its sidecar: no repair")
        rec = common.read_json(os.path.join(d, orphan))
        if not isinstance(rec, dict) or rec.get("seq") != len(shas) + 1 or rec.get("sha256") in shas:
            raise Refused(f"sidecar {orphan} names a line the ledger holds, or another number: no repair")
        os.remove(os.path.join(d, orphan))
        common.fsync_dir(d)
        _check_heads(path, shas)
        return {"removed": orphan, "orphan": rec, "ledger_head": anchor(shas)}
