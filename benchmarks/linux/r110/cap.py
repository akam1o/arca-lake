"""CAP1, the reclaim capacity measurement of the third campaign
(docs/verification/r110-next-plan.md §15 "CAP1"): its outcome and the
analysis of its evidence by rules fixed before the run.

CAP1 runs S's stages at S1's values (kind ``cap``) and is never judged
for R-110: its outcome is ``Complete``, ``Incomplete`` or ``Not run``,
never ``Passed``, and its data never becomes S's. What it measures are
three cohorts of deletes, each drained completely by the reclaim under S's
own interference:

- P1, stage 4: D1's deletes, reclaimed while stage 4's fill runs at 10/s
  toward the refusal (conditions 13 and 14 / C1b of the gate);
- P2, stage 5: stage 5's deletes (condition 11, stage 5);
- P3, stage 6: the churn's own deletes during the 5,400 s churn (and the
  probe keys stage 5 deletes just before it, stage ``5-tail``).

The rules (fixed before the run; this file is pinned by the tools' sha256
the approval names):

R1. The cohort: ``n`` = the phase's DELETE operations (kind ``op``) not
    shown refused (an outcome unknown counts as a delete); ``N`` = the
    reclaimed records' rise from the base to the end, cross-checked
    against ``3n`` (one record per shard of a 2+1 object).
R2. ``t_s`` = the first DELETE's request (the load's intent time); the
    window starts at ``t_e = t_s + 1,200 s``, the earliest a record of it
    can be reclaimed at H (GC grace 600 s, then the nodes' retention):
    conservative, the earliest possible eligibility.
R3. The end ``t_end`` = the first controller sample (at or after ``t_s``)
    with ``reclaimed - base >= 3n`` and every node's pending records at
    or below its base: the true end is no later (conservative). Not
    drained by the evidence's end: not evaluable.
R4. The drain rate ``r = N / (t_end - t_e)`` (a lower bound).
R5. Validity of the window [the base sample, ``t_end``]: not evaluable on
    a controller or node sample gap above two intervals (30 s), a counter
    going back (a restart or reset) on the controller or a node, a
    process's CPU time going back or not sampled over the window (the
    private FoundationDB, the controller, the gateway, every node: one never
    sampled would hide its restart), a leadership change (``leader`` not 1,
    its token or acquisitions or losses changing), a delete fence not
    open, its generation changing or a node stale, a pass skipped for the
    cluster's state, a required value not sampled; and on anything else
    in the reclaimed counter: a base not quiet (a GC backlog or a record
    pending on a node), a DELETE of another stage requested early enough
    to be reclaimed by the end, orphans reconciliation removed, shard writes
    a node refused for capacity, PUTs the commit queue refused (their
    aborted generations are retired too, ``judge.d1_reclaimed_bound``; each
    counted from the base); and on R5a's write refusals.
R5a. Write refusals (a gateway's admission state 3 or more; a stage's
    recorded refusal start), by the phase's place in S's order (§15
    "2026-12-07, after CAP1: corrected rules, CAP2 (slot 4) and S1 (slot
    5)"; from CAP2 on). A gateway's admission state not sampled over the
    window is not evaluable (a refusal would not be seen).
    - ``REFUSAL_FREE`` (P1: D1's drain *before* the fill's refusal): any
      admission state 3 or more in the window, or its stage's refusal
      start at or before ``t_end``, is not evaluable.
    - Every other phase: a refusal already in force at the phase's base,
      carried in from an earlier stage's recorded designed refusal (its
      ``refusal_start_ms`` at or before the base and the state 3 or more
      at every sample from that start to the base), is not by itself a
      reason: the gateway refuses such writes before any shard exists
      (no record to reclaim), and the shards the nodes or the commit queue
      refused stay R5's own checks. Not evaluable: a refusal at the base
      without such a recorded start, any return to 3 or more after the
      state fell below it, a refusal beginning inside the window, or the
      phase's own stage's refusal start at or before ``t_end``.
    - The carried state never rises from its recorded start to the end of
      the refusal in the window: a rise is another, worse refusal replacing
      it (a worse state is entered at once). It may fall one step, 4 to 3:
      the controller leaves a refusal one state at a time
      (``crates/controller/src/backpressure.rs``, ``step_inner``).
    - Limitation: a refusal beginning while the carried one is still 3 or
      more at the same value (a gateway's stale record is escalated to 3
      too, ``crates/gateway/src/cluster/admission.rs``) cannot be told apart
      in these samples. A gateway's refusal leaves no shard; the effects
      that leave records to reclaim are caught by R5's counters of shards
      the nodes refused and PUTs the commit queue refused.
R6. Each reclaim pass (one rise of ``arca_controller_reclaimed_total``,
    which a pass adds at its end) is a backlog-continuous interval: its
    records ``N_i`` over its time ``d_i``
    (``arca_controller_pass_last_seconds{task="reclaim"}``, the slowest
    node's: every node is worked on at once). Per node, a lower bound of
    what it reclaimed: its pending records' drop across the pass's
    samples. ``c_lb`` = the least ``N_i / d_i`` over passes of at least
    ``PASS_N_MIN`` records; explanatory only, never extrapolated past
    the largest pass seen.
R7. Every projected end adds one reclaim interval (60 s, the scheduler's
    phase) and one sampling interval (15 s); one run: the minima and
    maxima as stated, never a mean, no further margin, no factor applied
    afterwards.
R8. The gate's reclaim conditions, from these only (``gate``):
    13 passes if and only if ``T13 = (t_end - t_e) + 75 s`` of P1 <= 1,200 s
    (T13 already includes R7's 60 s and 15 s);
    14 / C1b: ``(t_end - D1's last acknowledgement) + 75 s`` of P1 <= 3,000 s;
    11: every stage's time as CAP1 ran it, plus 75 s for each of stages 4
    and 5 (their waits are the reclaim's), each within its maximum,
    stage 5 <= 9,000 s, the run within 15 h; and reading A at P2's rate
    (P2's first reclaim after its first delete, then ``3n / r``, then the
    780 s of C2's settle and C3a's window) <= 9,000 s;
    the churn: P3 drained, the churn completed, and every node's pending
    records at its passes over the churn after the chain's floor and a
    cycle not grown: the largest of the last ``TREND_PASSES`` passes less
    the least of the first ``TREND_PASSES`` at most one GC pass's bunch
    (``GC_BUNCH_RECORDS``).
R9. No extrapolation: a phase not evaluable leaves its conditions not
    evaluable (never taken from another phase); unknowns never pass.

The compaction's tail (the time until each node's compaction backlog is
back to its base and its compaction counters are still) is reported per
phase, apart from the drain window.

The cohort accounting revision (``campaign.ACCT_REVISION``; named by a
configuration, refused by every campaign so far:
docs/verification/r110-cohort-accounting.md §6). For P1 and P2 only, in
place of R3's end and R5's "nothing else in the reclaimed counter" (a
base not quiet, other stages' deletes, orphans reconciliation removed,
shard writes refused for capacity, PUTs the commit queue refused): the end
is the first controller sample where ``accounting.Bound``'s lower bound of
the cohort's records reaches ``3n``; every other part of the count is a
term of it, accounted, not assumed absent. R2's window, R4's rate (``3n``
over it), R5's sampling, restart, leadership and fence checks (from the
base's node reads), P1's refusal rule (R5a, the scenario) and R6 to R9 are
kept; P2's admission course is recorded (a refusal adds no record the bound
does not count). P3 keeps the rules above. A run without the revision
keeps them all; a replay of one under it is diagnostic only.

A stage 4 run in the refusal-first order (its timeline's ``order``,
docs/verification/r110-refusal-first-p1.md) has P1R in place of P1: the
fill's refusal before D1, the refusal's bracket, a progress witness inside
it (the gate's row 13a) and the drain witness above without R5a's
refusal-free rule. Every other timeline keeps P1.
"""

import bisect
import json
import math
import os
import statistics
import sys

from . import accounting, campaign as c3, common, judge, ledger as ledger_mod

COMPLETE, INCOMPLETE, NOT_RUN = c3.COMPLETE, c3.INCOMPLETE, judge.NOT_RUN

# H's chain (6fa65b39; crates/cli/src/main.rs: --gc-grace-secs and
# --reclaim-interval-secs defaults, kept by every run of the campaign).
GC_GRACE_S = 600
RECLAIM_INTERVAL_S = 60
RECORDS_PER_OBJECT = judge.VALUES["c1_records_per_object"]
PASS_N_MIN = 500
# A GC pass's bunch at the bucket's rate: 20 deletes/s x 30 s x 3 records.
GC_BUNCH_RECORDS = 1800
TREND_PASSES = 10
# C2's settle (180 s) and C3a's window (600 s) after stage 5's reclaim.
STAGE5_TAIL_S = 780
LIMITS = {"13": 1200, "14": 3000, "stage5": 9000, "run": 15 * 3600}
# r110-l's (r110-l-plan.md §5, L-T8b): its stage 5's and run's maxima.
L_LIMITS = dict(LIMITS, stage5=c3.SCALE_L["stage_max_s"]["5"], run=c3.SCALE_L["run_max_s"][c3.CAP])


def limits(run_id):
    """The CAP rows' limits of the run's campaign (``LIMITS``; r110-l's
    ``L_LIMITS``)."""
    return L_LIMITS if c3.campaign_of(run_id) == c3.CAMPAIGN_L else LIMITS
# Each phase's stages: P3's cohort also has the probe keys stage 5 deletes
# after C3a (stage "5-tail"), just before the churn.
PHASES = {"P1": ("4",), "P2": ("5",), "P3": ("5-tail", "6")}
# R5a: the phases measured before their stage's designed refusal (no
# refusal at all in their window); every other phase may begin under a
# refusal carried in from an earlier stage's recorded one.
REFUSAL_FREE = ("P1",)
# The phases the cohort accounting revision measures by its bound.
ACCT_PHASES = ("P1", "P2")
# Stage 4's refusal-first order (docs/verification/r110-refusal-first-p1.md):
# its timeline's mark. P1 of such a timeline is P1R (``phase_refusal_first``).
REFUSAL_FIRST = "refusal-first"
ADMISSION = "arca_gateway_admission_state"

CONTROLLER = "controller"
RECLAIMED = "arca_controller_reclaimed_total"
PASS_RECLAIM = 'arca_controller_pass_last_seconds{task="reclaim"}'
PASS_GC = 'arca_controller_pass_last_seconds{task="gc"}'
PENDING = "arca_node_reclaim_pending_records"
# Counters that never go back unless their process restarted.
CONTROLLER_COUNTERS = (RECLAIMED, "arca_controller_reclaimed_bytes_total", "arca_controller_reclaim_refused_total",
                       "arca_controller_reclaim_errors_total", "arca_controller_gc_collected_total",
                       "arca_controller_shards_deleted_total", "arca_controller_leader_acquired_total",
                       "arca_controller_leader_lost_total", "arca_controller_task_errors_total",
                       "arca_controller_gc_passes_total", "arca_controller_passes_skipped_by_state_total",
                       "arca_controller_delete_fence_refusals_total")
NODE_COUNTERS = ("arca_node_compactions_total", "arca_node_compaction_reclaimed_bytes_total",
                 "arca_node_compaction_copied_bytes_total", "arca_node_delete_fence_refusals_total")
NODE_COUNTER_FAMILIES = ("arca_node_written_bytes_total",)
# Values that must hold over a window: (key, the rule).
CONSTANT = ("arca_controller_leader_token", "arca_controller_leader_acquired_total",
            "arca_controller_leader_lost_total", "arca_controller_delete_fence_generation",
            "arca_controller_passes_skipped_by_state_total")
REQUIRED_CONTROLLER = (RECLAIMED, PASS_RECLAIM, "arca_controller_gc_backlog", "arca_controller_leader",
                       "arca_controller_delete_fence_open", "arca_controller_delete_fence_nodes_stale") + CONSTANT
REQUIRED_NODE = (PENDING, "arca_node_delete_fence_open", "arca_node_delete_fence_generation")
# The processes whose restart a window must show it did not have (their
# ``proc-<name>`` CPU time, sampled in the third campaign).
PROCESSES = ("fdb", "controller", "gateway0")


class Index:
    """The samples by target, in time order: ``[(wall_ms, values)]`` of the
    read ones (``ok`` or ``partial``)."""

    def __init__(self, samples):
        self.by = {}
        for x in samples or []:
            if x.get("status") in ("ok", "partial") and isinstance(x.get("values"), dict):
                self.by.setdefault(x.get("target"), []).append((x["ended_wall_ms"], x["values"]))
        for v in self.by.values():
            v.sort(key=lambda p: p[0])
        self.times = {k: [t for t, _ in v] for k, v in self.by.items()}

    def rows(self, target, t0=None, t1=None):
        rows, ts = self.by.get(target, []), self.times.get(target, [])
        a = 0 if t0 is None else bisect.bisect_left(ts, t0)
        b = len(ts) if t1 is None else bisect.bisect_right(ts, t1)
        return rows[a:b]

    def series(self, target, key, t0=None, t1=None):
        return [(t, v[key]["value"]) for t, v in self.rows(target, t0, t1) if key in v]

    def before(self, target, key, t, within_ms):
        """The last value at or before ``t``, at most ``within_ms`` older."""
        rows, ts = self.by.get(target, []), self.times.get(target, [])
        i = bisect.bisect_right(ts, t) - 1
        while i >= 0 and ts[i] >= t - within_ms:
            if key in rows[i][1]:
                return rows[i][1][key]["value"]
            i -= 1
        return None


def _phase_deletes(records, stages):
    """The phase's DELETE intents (kind ``op``) by op_id: ``{op_id:
    [(op_id, attempt, key, wall_ms)]}`` in the ledger's order (only those
    fields kept, L-T5)."""
    intents = {}
    for r in ledger_mod.of_type(records or [], "intent"):
        if r.get("stage") in stages and r.get("op") == "DELETE" and r.get("kind") == "op":
            intents.setdefault(r["op_id"], []).append((r["op_id"], r["attempt"], r.get("key", _NONE),
                                                       r.get("wall_ms", _NONE)))
    return intents


_NONE = object()


def _need(v, name):
    """``v``, or the ``KeyError`` that reading a missing field raised before
    L-T5."""
    if v is _NONE:
        raise KeyError(name)
    return v


def _deletes(records, stages):
    """The phase's DELETE operations (kind ``op``) not shown refused: ``(n,
    first request ms, last end ms, last acknowledgement ms)``."""
    intents = _phase_deletes(records, stages)
    outcomes = ledger_mod.lookup(records or [], "outcome")
    keys, t_s, t_last, t_ack = set(), None, None, None
    for op, its in intents.items():
        res = [outcomes.get((op_id, attempt)) for op_id, attempt, _k, _t in its]
        if all(o is not None and o["result"] in ("refused", "not-sent") for o in res):
            continue
        keys.add(_need(its[0][2], "key"))
        first = min(_need(t, "wall_ms") for *_x, t in its)
        t_s = first if t_s is None else min(t_s, first)
        end = max([o["wall_ms"] for o in res if o is not None] + [t for *_x, t in its])
        t_last = end if t_last is None else max(t_last, end)
        for o in res:
            if o is not None and o["result"] == "ack":
                t_ack = o["wall_ms"] if t_ack is None else max(t_ack, o["wall_ms"])
    return len(keys), t_s, t_last, t_ack


def window_problems(ix, nodes, t0, t1, iv, gap):
    """Why [t0, t1] cannot be evaluated (R5's sampling, restarts,
    leadership and fence), as a list (empty: valid)."""
    out = []
    span = gap * iv

    def covered(target):
        ts = [t for t, _ in ix.rows(target, t0, t1)]
        return judge.covered([(t, 0) for t in ts], t0, t1, iv, gap)

    for target in [CONTROLLER] + list(nodes):
        if not covered(target):
            out.append(f"{target}: a sample gap above {span // 1000} s")
    for key in REQUIRED_CONTROLLER:
        if not ix.series(CONTROLLER, key, t0, t1):
            out.append(f"{CONTROLLER} {key}: not sampled")
    for n in nodes:
        for key in REQUIRED_NODE:
            if not ix.series(n, key, t0, t1):
                out.append(f"{n} {key}: not sampled")
    for key in CONTROLLER_COUNTERS:
        if not judge._monotone(ix.series(CONTROLLER, key, t0, t1)):
            out.append(f"{CONTROLLER} {key} went back (a restart or a reset)")
    for n in nodes:
        keys = set(NODE_COUNTERS)
        for _, v in ix.rows(n, t0, t1):
            keys |= {k for k in v if any(k.startswith(f + "{") for f in NODE_COUNTER_FAMILIES)}
        for key in sorted(keys):
            if not judge._monotone(ix.series(n, key, t0, t1)):
                out.append(f"{n} {key} went back (a restart)")
    for p in list(PROCESSES) + list(nodes):
        # A process never sampled would hide its restart: its samples are
        # required, over the whole window.
        pts = ix.series(f"proc-{p}", "cpu_seconds", t0, t1)
        if not judge.covered(pts, t0, t1, iv, gap):
            out.append(f"proc-{p}: its CPU time not sampled over the window (a restart would not be seen)")
        elif not judge._monotone(pts):
            out.append(f"proc-{p}: its CPU time went back (the process restarted)")
    for key in CONSTANT:
        vals = {v for _, v in ix.series(CONTROLLER, key, t0, t1)}
        if len(vals) > 1:
            out.append(f"{CONTROLLER} {key} changed ({sorted(vals)})")
    for key, want, what in (("arca_controller_leader", 1, "not the leader"),
                            ("arca_controller_delete_fence_open", 1, "the delete fence not open"),
                            ("arca_controller_delete_fence_nodes_stale", 0, "a node's fence stale")):
        if any(v != want for _, v in ix.series(CONTROLLER, key, t0, t1)):
            out.append(f"{CONTROLLER} {key}: {what}")
    for n in nodes:
        if any(v != 1 for _, v in ix.series(n, "arca_node_delete_fence_open", t0, t1)):
            out.append(f"{n} arca_node_delete_fence_open: the delete fence not open")
        gens = {v for _, v in ix.series(n, "arca_node_delete_fence_generation", t0, t1)}
        if len(gens) > 1:
            out.append(f"{n} arca_node_delete_fence_generation changed ({sorted(gens)})")
    return out


def refusal_problems(ix, tl, gateways, name, stages, base_ms, t_end, iv, gap):
    """R5a: why the write refusals in [base_ms, t_end] leave the phase not
    evaluable, as a list (empty: none does)."""
    out = []
    for st in stages:
        rs = (tl.get(st) or {}).get("refusal_start_ms")
        if rs is not None and rs <= t_end:
            out.append(f"stage {st}'s refusal began at {rs}, before the drain ended at {t_end}")
    for g in gateways:
        pts = ix.series(g, ADMISSION, base_ms, t_end)
        if not judge.covered(pts, base_ms, t_end, iv, gap):
            out.append(f"{g}: its admission state not sampled over the window (a refusal would not be seen)")
            continue
        refused = [x >= 3 for _, x in pts]
        if not any(refused):
            continue
        if name in REFUSAL_FREE:
            out.append(f"{g}: writes refused (admission state 3 or more) before the drain ended")
            continue
        k = refused.index(False) if False in refused else len(refused)
        if any(refused[k:]):
            out.append(f"{g}: writes refused (admission state 3 or more) beginning inside the window, not a "
                       "refusal carried in")
        if k == 0:
            continue
        base_t = pts[0][0]
        src = sorted(x["refusal_start_ms"] for st, x in tl.items() if st not in stages and isinstance(x, dict)
                     and isinstance(x.get("refusal_start_ms"), (int, float)) and x["refusal_start_ms"] <= base_t)
        held = ix.series(g, ADMISSION, src[-1], base_t) if src else []
        if not src or not judge.covered(held, src[-1], base_t, iv, gap) or any(x < 3 for _, x in held):
            out.append(f"{g}: writes refused at the window's start, not carried in from an earlier stage's "
                       "recorded refusal")
            continue
        vals = [x for _, x in held] + [x for _, x in pts[:k]]
        if any(b > a for a, b in zip(vals, vals[1:])):
            out.append(f"{g}: the carried refusal's state rose ({vals[0]} to {max(vals)}): another refusal "
                       "replaced it")
    return out


def _passes(ix, nodes, t0, t1):
    """R6: each rise of the reclaimed count in (t0, t1] with its pass's time
    and each node's lower bound."""
    rows = ix.series(CONTROLLER, RECLAIMED)
    durs = dict(ix.series(CONTROLLER, PASS_RECLAIM))
    times = [t for t, _ in rows]
    out = []
    for i in range(1, len(rows)):
        (ta, a), (tb, b) = rows[i - 1], rows[i]
        if not (t0 < tb <= t1) or b <= a:
            continue
        d = durs.get(tb)
        if d is not None and d == durs.get(ta) and i + 1 < len(rows):
            # The pass's time not yet shown with its count: the next sample's.
            d = durs.get(times[i + 1], d)
        drops = {}
        for n in nodes:
            pa = ix.before(n, PENDING, ta, 2 * (tb - ta) or 1)
            pb = ix.before(n, PENDING, tb, 2 * (tb - ta) or 1)
            drops[n] = None if pa is None or pb is None else max(0, pa - pb)
        out.append({"ms": tb, "records": b - a, "seconds": d,
                    "records_per_s": (b - a) / d if d else None, "node_drop_at_least": drops})
    return out


def _capacity(passes, nodes):
    big = [p for p in passes if p["records"] >= PASS_N_MIN and p["records_per_s"]]
    small = [p["seconds"] for p in passes if p["records"] < PASS_N_MIN and p["seconds"] is not None]
    rates = [p["records_per_s"] for p in big]
    per_node = {}
    for n in nodes:
        r = [p["node_drop_at_least"][n] / p["seconds"] for p in big
             if p["node_drop_at_least"].get(n) and p["seconds"]]
        per_node[n] = {"min_records_per_s": min(r) if r else None, "max_records_per_s": max(r) if r else None}
    return {"passes": len(passes), "passes_of_at_least": PASS_N_MIN,
            "c_lb_records_per_s": min(rates) if rates else None,
            "median_records_per_s": statistics.median(rates) if rates else None,
            "max_records_per_s": max(rates) if rates else None,
            "largest_pass_records": max((p["records"] for p in passes), default=None),
            "fixed_seconds_max": max(small) if small else None,
            "longest_pass_s": max((p["seconds"] for p in passes if p["seconds"] is not None), default=None),
            "per_node_lower_bound": per_node}


def _tail(ix, nodes, base_ms, t_end, t_stop, iv):
    """The compaction's tail after ``t_end`` (reported apart): per node, the
    seconds until its compaction backlog is at most its base and its
    compaction counters equal in two samples at most two intervals apart
    (``campaign.compaction_settled``'s rule); None if not by ``t_stop``."""
    out = {}
    key = "arca_node_compaction_backlog_bytes"
    for n in nodes:
        base = ix.before(n, key, base_ms, 2 * iv)
        rows = [(t, x) for t, x in ix.rows(n, None, t_stop) if key in x and all(k in x for k in c3.COMPACTION_KEYS)]
        done = None
        for i in range(1, len(rows)):
            (ta, a), (tb, b) = rows[i - 1], rows[i]
            if tb < t_end or base is None or b[key]["value"] > base or tb - ta > 2 * iv:
                continue
            if all(a[k]["value"] == b[k]["value"] for k in c3.COMPACTION_KEYS):
                done = (tb - t_end) / 1000
                break
        out[n] = done
    vals = list(out.values())
    return {"per_node_s": out, "max_s": None if not vals or None in vals else max(vals)}


def accounted(cfg):
    """Whether the run is under the cohort accounting revision."""
    return (cfg or {}).get("cohort_accounting") == c3.ACCT_REVISION


def refusal_first(tl):
    """Whether stage 4 ran in the refusal-first order (its timeline's mark)."""
    return ((tl or {}).get("4") or {}).get("order") == REFUSAL_FIRST


def cohort_ops(records, stages):
    """The op_ids of the phase's cohort (``_deletes``'s operations)."""
    intents = _phase_deletes(records, stages)
    outcomes = ledger_mod.lookup(records or [], "outcome")
    return {op for op, its in intents.items()
            if not all((o := outcomes.get((op_id, attempt))) is not None
                       and o["result"] in ("refused", "not-sent") for op_id, attempt, _k, _t in its)}


def cohort_bound(samples, records, cfg, nodes, stages, smoke, t_s, v):
    """The cohort accounting's bound of the phase's deletes."""
    return accounting.Bound(samples, [records] + (list(smoke) if smoke is not None else [None]),
                            cohort_ops(records, stages), t_s, cfg, nodes, v["interval_s"] * 1000,
                            v["max_gap_factor"])


def phase_accounted(ix, samples, records, tl, cfg, nodes, gateways, name, stages, v, smoke, out, n, t_s, t_last,
                    b=None):
    """P1 or P2 under the cohort accounting revision (the module's text)."""
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    floor_s = GC_GRACE_S + cfg["settings"]["reclaim_retention_secs"]
    need = RECORDS_PER_OBJECT * n
    if b is None:
        b = cohort_bound(samples, records, cfg, nodes, stages, smoke, t_s, v)
    if b.problems:
        out["problems"] += [f"the cohort's bound: {x}" for x in b.problems]
        return out
    # The window's checks from the earliest base's node reads (every base
    # the bound may take is at or after it).
    base_ms = b.bases[0]["s_min"]
    out.update(base_ms=base_ms, base_reclaimed=b.bases[0]["r_c2"], accounting=dict(b.parts))
    t_end, why_last, got_parts = None, None, None
    for t, x in ix.series(CONTROLLER, RECLAIMED, t_s):
        lb, parts, why = b.at(t, x)
        if why:
            why_last = why
            continue
        if lb >= need:
            t_end, got_parts = t, parts
            out["cohort_lower_bound"] = lb
            break
    if t_end is None:
        out["problems"].append(f"the cohort's {need} records not shown reclaimed by the evidence's end"
                               + (f" (last unknown: {why_last})" if why_last else ""))
        return out
    t_e = t_s + floor_s * 1000
    out["accounting"].update(got_parts)
    out.update(end_ms=t_end, records=need, records_total_rise=got_parts["reclaimed_since_c2"],
               window_start_ms=t_e, chain_floor_s=floor_s)
    probs = window_problems(ix, nodes, base_ms, t_end, iv, gap)
    if name in REFUSAL_FREE:
        probs += refusal_problems(ix, tl, gateways, name, stages, base_ms, t_end, iv, gap)
    else:
        course = {}
        for g in gateways:
            pts = ix.series(g, ADMISSION, base_ms, t_end)
            course[g] = [p for i, p in enumerate(pts) if i == 0 or p[1] != pts[i - 1][1]]
        out["admission_course"] = course
    if t_end <= t_e:
        probs.append("drained before the chain's floor: the bound does not hold")
    for k in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total"):
        pts = ix.series(CONTROLLER, k, base_ms, t_end)
        out[k] = (pts[-1][1] - pts[0][1]) if pts else None
    passes = _passes(ix, nodes, t_s, t_end)
    out["pass_list"] = passes
    out["capacity"] = _capacity(passes, nodes)
    out["first_reclaim_after_first_delete_s"] = (passes[0]["ms"] - t_s) / 1000 if passes else None
    out["end_after_last_delete_s"] = (t_end - t_last) / 1000
    w = (t_end - t_e) / 1000
    out["window_s"] = w
    # R4: the cohort's 3n over the window, never the count's whole rise.
    out["drain_rate_records_per_s"] = need / w if w > 0 else None
    last = max((t for target in [CONTROLLER] + list(nodes) for t, _ in ix.rows(target)), default=t_end)
    out["compaction_tail"] = _tail(ix, nodes, base_ms, t_end, last, iv)
    out["problems"] = probs
    out["evaluable"] = not probs
    return out


def _refused(x):
    return type(x) in (int, float) and x >= 3


def refusal_onset(samples, t0, t1):
    """The refusal in force at ``t1``: ``(onset, earlier)``, the end of
    gateway0's first rejecting read (admission state 3 or more) after its
    last read in [t0, t1] that did not reject, and the number of earlier
    refusals in [t0, t1] that ended; onset None when the last read in
    [t0, t1] does not reject."""
    pts = judge.series(samples, "gateway0", ADMISSION, t0, t1)
    if not pts or not _refused(pts[-1][1]):
        return None, None
    k = max((i for i, (_, x) in enumerate(pts) if not _refused(x)), default=-1)
    earlier = sum(1 for i in range(1, k + 1) if _refused(pts[i - 1][1]) and not _refused(pts[i][1]))
    return pts[k + 1][0], earlier


def refusal_first_progress(samples, ix, b, nodes, window, need, base_ms, v):
    """P1R's progress witness (r110-refusal-first-p1.md §4.5): the earliest
    controller read wholly inside the refusal bracket whose bound reaches
    ``c1a_min_fraction`` of ``need``, with GC collecting inside the bracket,
    the bracket clean (``rehearsal_window_clean``: per-metric coverage,
    restarts, leadership, fences, reclaim refusals and errors unchanged
    across it from outside) and R5's window checks from the base to the
    read. ``evaluable`` False: unknown, never "no progress"."""
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    lo, hi = window
    want = v["c1a_min_fraction"] * need
    out = {"needed": want, "found": False, "problems": []}
    last_why = "no controller read inside the refusal"
    for began, t, vals in b.ctl.rows:
        if began < lo or t > hi or RECLAIMED not in vals:
            continue
        lb, parts, last_why = b.at(t, vals[RECLAIMED]["value"])
        if last_why is not None:
            continue
        out["last_inside_ms"], out["last_inside_lower_bound"] = t, lb
        if lb >= want:
            out.update(found=True, ms=t, lower_bound=lb, accounting=parts)
            break
    if not out["found"]:
        # No progress is a finding only when the bound is known at a read
        # ending within one interval of the bracket's end.
        if last_why is not None:
            out["problems"].append(f"the bound not known at the last controller read inside the refusal: {last_why}")
        elif hi - out["last_inside_ms"] > iv:
            out["problems"].append(f"the last controller read with a known bound ended "
                                   f"{(hi - out['last_inside_ms']) / 1000:.0f} s before the refusal's bracket ended")
    if not rehearsal_window_clean(samples, nodes, lo, hi, iv, gap):
        out["problems"].append("the refusal's bracket not clean (coverage, a restart, leadership, a fence, or "
                               "reclaim refusals or errors across it)")
    gc = "arca_controller_gc_collected_total"
    pts = [(t, vals[gc]["value"]) for began, t, vals in b.ctl.rows if lo <= began and t <= hi and gc in vals]
    if not judge.covered(pts, lo, hi, iv, gap) or pts[-1][1] <= pts[0][1]:
        out["problems"].append("no GC collection shown inside the refusal")
    if out["found"]:
        out["problems"] += [f"to the progress read: {x}" for x in window_problems(ix, nodes, base_ms, out["ms"], iv,
                                                                                   gap)]
    out["evaluable"] = not out["problems"]
    return out


def phase_refusal_first(ix, samples, records, tl, cfg, nodes, gateways, v, smoke, out, n, t_s, t_last, t_ack):
    """P1R, P1 of a refusal-first stage 4 (r110-refusal-first-p1.md §4):
    the refusal's first rejecting read before D1's first request, its
    bracket (``refusal_first_window``), the progress witness
    (``refusal_first_progress``) and the drain witness (``phase_accounted``
    without R5a's refusal-free rule). A later refusal is recorded
    (``later_refusal``), never joined to the bracket."""
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    out["order"] = REFUSAL_FIRST
    s4 = tl.get("4") or {}
    if not accounted(cfg):
        out["problems"].append("P1R needs the cohort accounting revision")
        return out
    if tuple(gateways) != ("gateway0",):
        out["problems"].append(f"P1R: one gateway only, not {list(gateways)}")
        return out
    start, fill = s4.get("refusal_start_ms"), s4.get("fill_start_ms")
    seen, earlier = (None, None) if fill is None else refusal_onset(samples, fill, t_s - 1)
    out["fill_refusals_ended"] = earlier
    if seen is None:
        out["problems"].append("the refusal's first rejecting read did not end before D1's first request")
        return out
    if start != seen:
        out["problems"].append(f"stage 4's recorded refusal start {start} is not the onset of the refusal in force "
                               f"at D1's first request ({seen})")
        return out
    stop = s4.get("refusal_end_ms") or s4.get("end_ms")
    window = None if stop is None else refusal_first_window(samples, start, stop, t_s, v)
    if window is None:
        out["problems"].append(f"no continuous refusal of at least {v['c1a_min_refusal_s']} s bracketing D1's first "
                               "request")
        return out
    out.update(refusal_bracket_ms=list(window), refusal_bracket_s=(window[1] - window[0]) / 1000)
    out["early_reclaim_possible"] = t_ack is not None and t_ack - t_s >= \
        (GC_GRACE_S + accounting.earliest_reclaim_s(cfg)) * 1000 - accounting.DELTA_MS
    b = cohort_bound(samples, records, cfg, nodes, ("4",), smoke, t_s, v)
    out = phase_accounted(ix, samples, records, tl, cfg, nodes, gateways, "P1R", ("4",), v, smoke, out, n, t_s,
                          t_last, b=b)
    if b.problems:
        return out
    out["bracket_passes"] = [p["records"] for p in _passes(ix, nodes, window[0], window[1])]
    out["progress"] = refusal_first_progress(samples, ix, b, nodes, window, RECORDS_PER_OBJECT * n, out["base_ms"], v)
    # A later refusal adds no record to reclaim (the gateway refuses before
    # any shard exists): recorded for the drain, never joined to the bracket.
    until = max(s4.get("end_ms") or 0, out.get("end_ms") or 0)
    pts = ix.series("gateway0", ADMISSION, window[1], until)
    out["admission_course"] = {"gateway0": [p for i, p in enumerate(pts) if i == 0 or p[1] != pts[i - 1][1]]}
    k = next((i for i, (_, x) in enumerate(pts) if not _refused(x)), len(pts))
    # None: not known (no end recorded, or the state not sampled to it).
    out["later_refusal"] = any(_refused(x) for _, x in pts[k:]) if until > window[1] and \
        judge.covered(pts, window[1], until, iv, gap) else None
    out["evaluable"] = not out["problems"]
    return out


def phase(ix, samples, records, tl, cfg, nodes, gateways, name, stages, v, smoke=None):
    """One cohort's drain by R1 to R6 (``evaluable`` and its ``problems``)."""
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    floor_s = GC_GRACE_S + cfg["settings"]["reclaim_retention_secs"]
    out = {"phase": name, "stages": list(stages), "evaluable": False, "problems": []}
    n, t_s, t_last, t_ack = _deletes(records, stages)
    out.update(deletes=n, first_request_ms=t_s, last_end_ms=t_last, last_ack_ms=t_ack)
    if not n:
        out["problems"].append(f"no DELETE of stage {', '.join(stages)}")
        return out
    need = RECORDS_PER_OBJECT * n
    out["records_expected"] = need
    if name == "P1" and refusal_first(tl):
        return phase_refusal_first(ix, samples, records, tl, cfg, nodes, gateways, v, smoke, out, n, t_s, t_last,
                                   t_ack)
    if accounted(cfg) and name in ACCT_PHASES:
        return phase_accounted(ix, samples, records, tl, cfg, nodes, gateways, name, stages, v, smoke, out, n,
                               t_s, t_last)
    base = None
    for t, x in reversed(ix.series(CONTROLLER, RECLAIMED, None, t_s)):
        if t_s - t <= gap * iv:
            base = (t, x)
        break
    if base is None:
        out["problems"].append("the reclaimed count not sampled before the first delete")
        return out
    base_ms, base_r = base
    base_pending = {nn: ix.before(nn, PENDING, t_s, gap * iv) for nn in nodes}
    if any(p is None for p in base_pending.values()):
        out["problems"].append("a node's pending records not sampled before the first delete")
        return out
    out.update(base_ms=base_ms, base_reclaimed=base_r, base_pending=base_pending)
    t_end = None
    for t, x in ix.series(CONTROLLER, RECLAIMED, t_s):
        if x - base_r < need:
            continue
        now = [ix.before(nn, PENDING, t, iv) for nn in nodes]
        if all(p is not None and p <= base_pending[nn] for nn, p in zip(nodes, now)):
            t_end = t
            break
    if t_end is None:
        out["problems"].append(f"not drained by the evidence's end ({need} records and every node back to its "
                               "base)")
        return out
    got = ix.before(CONTROLLER, RECLAIMED, t_end, 0) - base_r
    t_e = t_s + floor_s * 1000
    out.update(end_ms=t_end, records=got, records_differ_from_expected=got - need,
               window_start_ms=t_e, chain_floor_s=floor_s)
    probs = window_problems(ix, nodes, base_ms, t_end, iv, gap)
    # Nothing else in the reclaimed count: nothing in flight at the base,
    # and no other delete early enough to be reclaimed by the end.
    backlog = ix.before(CONTROLLER, "arca_controller_gc_backlog", t_s, gap * iv)
    if backlog != 0 or any(p != 0 for p in base_pending.values()):
        # What was not quiet, with its sample times (the rule unchanged).
        age = ix.before(CONTROLLER, "arca_controller_gc_backlog_oldest_age_seconds", t_s, gap * iv)
        at = {nn: next((t for t, _ in reversed(ix.series(nn, PENDING, t_s - gap * iv, t_s))), None) for nn in nodes}
        probs.append(f"the base not quiet (GC backlog {backlog}, its oldest {age} s, at the base sample {base_ms}; "
                     f"records pending per node {base_pending} at {at})")
    other = sum(1 for r in ledger_mod.of_type(records or [], "intent") if r.get("op") == "DELETE"
                and r.get("stage") not in stages and base_ms <= r["wall_ms"] <= t_end - floor_s * 1000)
    if other:
        probs.append(f"{other} DELETE requests of other stages could be reclaimed by the end")
    bound, parts = judge.d1_reclaimed_bound(samples, t_s, t_end, v, sub_from=base_ms, queue=True)
    out["counter_parts"] = parts
    for k in ("reconcile_deleted", "node_capacity_refusals", "commit_queue_refusals"):
        x = parts.get(k)
        # Each its own rule: a part not sampled is not evaluable, never read
        # as none.
        if x is None:
            probs.append(f"{k} not sampled over the window")
        if x is not None and x > 0:
            probs.append(f"{k} rose by {x} before the drain ended: other records in the reclaimed count")
    probs += refusal_problems(ix, tl, gateways, name, stages, base_ms, t_end, iv, gap)
    if t_end <= t_e:
        probs.append("drained before the chain's floor: other records in the reclaimed count")
    for k in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total"):
        pts = ix.series(CONTROLLER, k, base_ms, t_end)
        out[k] = (pts[-1][1] - pts[0][1]) if pts else None
    passes = _passes(ix, nodes, t_s, t_end)
    out["pass_list"] = passes
    out["capacity"] = _capacity(passes, nodes)
    out["first_reclaim_after_first_delete_s"] = (passes[0]["ms"] - t_s) / 1000 if passes else None
    out["end_after_last_delete_s"] = (t_end - t_last) / 1000
    w = (t_end - t_e) / 1000
    out["window_s"] = w
    out["drain_rate_records_per_s"] = got / w if w > 0 else None
    out["gc_oldest_age_max_s"] = max((x for _, x in ix.series(CONTROLLER, "arca_controller_gc_backlog_oldest_age_"
                                                              "seconds", t_s, t_end)), default=None)
    out["gc_pass_max_s"] = max((x for _, x in ix.series(CONTROLLER, PASS_GC, t_s, t_end)), default=None)
    last = max((t for target in [CONTROLLER] + list(nodes) for t, _ in ix.rows(target)), default=t_end)
    out["compaction_tail"] = _tail(ix, nodes, base_ms, t_end, last, iv)
    out["problems"] = probs
    out["evaluable"] = not probs
    return out


def churn_trend(ix, nodes, p3, tl, v):
    """R8's churn rule: every node's pending records at the passes over the
    churn, after the chain's floor and one cycle, not grown by more than
    one GC bunch."""
    s6 = tl.get("6") or {}
    t0, t1 = s6.get("start_ms"), s6.get("end_ms")
    if t0 is None or t1 is None:
        return {"holds": None, "reason": "stage 6 not recorded"}
    t0 += (p3.get("chain_floor_s", 1200) + 90) * 1000
    passes = [p for p in _passes(ix, nodes, t0, t1)]
    if len(passes) < 2 * TREND_PASSES:
        return {"holds": None, "reason": f"{len(passes)} passes over the churn, {2 * TREND_PASSES} needed"}
    growth = {}
    for n in nodes:
        m = [ix.before(n, PENDING, p["ms"], 2 * v["interval_s"] * 1000) for p in passes]
        if any(x is None for x in m):
            return {"holds": None, "reason": f"{n}: pending records not sampled at every pass"}
        growth[n] = max(m[-TREND_PASSES:]) - min(m[:TREND_PASSES])
    return {"holds": all(g <= GC_BUNCH_RECORDS for g in growth.values()), "growth": growth,
            "limit": GC_BUNCH_RECORDS, "passes": len(passes)}


def analyse(samples, records, tl, cfg, nodes, gateways=("gateway0",), smoke=None):
    """Every phase by the rules, and the churn's trend. ``smoke``: the smoke
    loads' ledgers (the cohort accounting revision's; None: not read)."""
    v = dict(judge.VALUES, **(cfg.get("judgement") or {}))
    ix = Index(samples)
    out = {name: phase(ix, samples, records, tl, cfg, nodes, gateways, name, st, v, smoke)
           for name, st in PHASES.items()}
    out["P3"]["churn_trend"] = churn_trend(ix, nodes, out["P3"], tl, v)
    out["rules"] = {"pass_n_min": PASS_N_MIN, "gc_bunch_records": GC_BUNCH_RECORDS, "trend_passes": TREND_PASSES,
                    "allowance_s": RECLAIM_INTERVAL_S + judge.VALUES["interval_s"], "limits": limits(cfg["run_id"])}
    return out


def _verdict(ok, **ev):
    return dict(ev, result="NOT EVALUABLE" if ok is None else "PASS" if ok else "FAIL")


def gate(analysis, tl, cfg):
    """R8: the gate's reclaim conditions (11, 13, 14 / C1b, the churn's
    reclaim) from CAP1's evidence only; any unknown is not evaluable."""
    add = RECLAIM_INTERVAL_S + judge.VALUES["interval_s"]
    lim = limits(cfg["run_id"])
    p1, p2, p3 = (analysis or {}).get("P1") or {}, (analysis or {}).get("P2") or {}, (analysis or {}).get("P3") or {}
    out = {"allowance_s": add}
    if p1.get("evaluable"):
        t13 = p1["window_s"] + add
        out["13"] = _verdict(t13 <= lim["13"], t13_s=t13, limit_s=lim["13"])
        t14 = (p1["end_ms"] - p1["last_ack_ms"]) / 1000 + add if p1.get("last_ack_ms") is not None else None
        out["14"] = _verdict(None if t14 is None else t14 <= lim["14"], t14_s=t14, limit_s=lim["14"])
    else:
        out["13"] = out["14"] = _verdict(None, reason="P1 not evaluable", problems=p1.get("problems"))
    if refusal_first(tl):
        # 13a: D1's progress inside the refusal (P1R's progress witness).
        pr = p1.get("progress") or {}
        if not p1.get("evaluable") or not pr.get("evaluable"):
            out["13a"] = _verdict(None, reason="P1R or its progress witness not evaluable",
                                  problems=(p1.get("problems") or []) + (pr.get("problems") or []),
                                  progress_found=pr.get("found"), lower_bound=pr.get("lower_bound"))
        else:
            lb = pr.get("lower_bound") if pr["found"] else pr.get("last_inside_lower_bound")
            out["13a"] = _verdict(pr["found"], bracket_s=p1["refusal_bracket_s"], lower_bound=lb,
                                  needed=pr["needed"], margin=lb / pr["needed"] if lb is not None else None,
                                  bracket_passes=p1.get("bracket_passes"))
    stages = {}
    for st in ("1", "2", "3", "4", "5", "6", "7"):
        x = tl.get(st) or {}
        if x.get("start_ms") is None or x.get("end_ms") is None:
            stages = None
            break
        stages[st] = (x["end_ms"] - x["start_ms"]) / 1000 + (add if st in ("4", "5") else 0)
    if not p2.get("evaluable") or stages is None:
        out["11"] = _verdict(None, reason="P2 not evaluable" if not p2.get("evaluable") else "a stage not recorded",
                             problems=p2.get("problems"))
    else:
        mx = {k: min(v, cfg.get("stage_max_s", {}).get(k, v))
              for k, v in c3.plan_stage_max_s(cfg["run_id"]).items()}
        run_s = (tl["7"]["end_ms"] - tl["1"]["start_ms"]) / 1000 + 2 * add
        a = None
        if p2.get("drain_rate_records_per_s") and p2.get("first_reclaim_after_first_delete_s") is not None:
            a = p2["first_reclaim_after_first_delete_s"] + p2["records_expected"] / p2["drain_rate_records_per_s"] \
                + STAGE5_TAIL_S
        over = [k for k, s in stages.items() if s > mx[k]]
        # Stage 5's own maximum is in ``over`` (its maximum is at most
        # the limit's stage 5); reading A against the same limit (S's
        # 9,000 s, r110-l's 18,000 s).
        ok = None if a is None else (not over and run_s <= lim["run"] and a <= lim["stage5"])
        out["11"] = _verdict(ok, stages_s=stages, stage_max_s=mx, over=over, run_s=run_s, run_limit_s=lim["run"],
                             stage5_reading_a_s=a, stage5_limit_s=lim["stage5"])
    s6 = tl.get("6") or {}
    trend = p3.get("churn_trend") or {}
    if not p3.get("evaluable") or trend.get("holds") is None or s6.get("completed") is None:
        out["churn"] = _verdict(None, reason="P3 not evaluable" if not p3.get("evaluable") else
                                trend.get("reason") or "stage 6 not recorded", problems=p3.get("problems"))
    else:
        out["churn"] = _verdict(bool(trend["holds"] and s6["completed"]), trend=trend, completed=s6["completed"])
    return out


def judge_cap(samples, records, tl, stop, cfg, nodes=("node0", "node1", "node2", "node3"), gateways=("gateway0",),
              smoke=None):
    """CAP1's outcome: ``Complete`` only when it ran S's stages to their end
    unstopped, nothing was found, the binary is shown, the churn was
    established and every phase is evaluable (a valid measurement; the
    gate's verdicts are reported, not part of it); ``Not run`` when no
    stage with load started; otherwise ``Incomplete`` with what is
    missing. Never ``Passed``: CAP1 is not judged for R-110."""
    v = dict(judge.VALUES, **(cfg.get("judgement") or {}))
    have = samples is not None and records is not None
    samples, records = samples or [], records or []
    span = judge._run_span(tl)
    findings = []
    watch = [(CONTROLLER, "arca_controller_gc_skipped_referenced_total")] + \
        [(n, k) for n in nodes for k in ("arca_node_reclaim_damaged", "arca_node_writes_unproven_total")]
    findings += [f"{t} {k}" for t, k in watch if any(x > 0 for _, x in judge.series(samples, t, k))]
    if span:
        findings += [f"{n} arca_node_write_ownership_strict not 1" for n in nodes
                     if any(x != 1 for t, x in judge.series(samples, n, "arca_node_write_ownership_strict")
                            if span[0] <= t <= span[1])]
    s7 = tl.get("7") or {}
    vr = s7.get("verify") or {}
    if vr.get("violations"):
        findings.append(f"{len(vr['violations'])} keys differ from every candidate")
    by = s7.get("scrub_by_class")
    if (isinstance(by, list) and sum(by)) or (s7.get("manifest_findings") or 0) > 0:
        findings.append(f"manifest findings {s7.get('manifest_findings')}, scrub findings {by}")
    if stop and common.reason_class(stop.get("reason")) == "integrity":
        findings.append(f"an integrity stop: {stop.get('reason')}")
    missing = []
    if not have:
        missing.append("the samples or the ledger not read")
    if "end_ms" not in s7 or not isinstance(vr, dict) or not vr.get("complete"):
        missing.append("stage 7's verification not complete")
    if s7.get("scrub_findings") is None:
        missing.append("the scrub incomplete")
    if not (tl.get("6") or {}).get("completed"):
        missing.append("the churn not established (stage 6)")
    for why in (judge.binary_unverified(tl), judge.baseline_probe_lost(tl)):
        if why:
            missing.append(why)
    analysis = analyse(samples, records, tl, cfg, nodes, gateways, smoke) if have and span else None
    if analysis:
        for name in PHASES:
            if not analysis[name]["evaluable"]:
                missing.append(f"{name}: not evaluable: {'; '.join(analysis[name]['problems'][:5])}")
    if span is None and not findings:
        outcome = NOT_RUN
    elif stop or missing or findings:
        outcome = INCOMPLETE
    else:
        outcome = COMPLETE
    return {"outcome": outcome, "kind": c3.CAP, "judged": False, "campaign": tl.get("campaign"),
            "capacity": analysis, "gate": gate(analysis, tl, cfg) if analysis else None,
            "missing": missing + ([f"stopped: {stop.get('reason')}"] if stop else []), "findings": findings,
            "stop": stop, "values": v,
            "never_judged": "CAP1 is never judged for R-110, and its data is never S's (§15 \"CAP1\")"}


DIAGNOSTIC = "diagnostic / non-admissible: a replay under rules the run did not run under"


def _rehearsal_timestamp(t):
    return type(t) is int or (type(t) is float and math.isfinite(t))


def _rehearsal_counter_clean(samples, key, start, end, iv, gap):
    # Rows drops missing starts. A dropped rise at the right edge followed
    # by a reset can otherwise leave two apparently identical endpoints.
    reads = []
    for sample in samples:
        if sample.get("target") != CONTROLLER or sample.get("status") not in ("ok", "partial"):
            continue
        metrics = sample.get("values")
        if not isinstance(metrics, dict) or key not in metrics:
            continue
        ended = sample.get("ended_wall_ms")
        if not _rehearsal_timestamp(ended):
            return False
        reads.append((ended, sample.get("started_wall_ms"), metrics[key]))
    reads.sort(key=lambda r: r[0])
    left = max((t for t, _, _ in reads if t <= start), default=None)
    right = next((t for t, began, _ in reads if t >= end and
                  _rehearsal_timestamp(began) and began >= end), None)
    if left is None or right is None or start - left > iv * gap or right - end > iv * gap:
        return False
    points = []
    for ended, began, metric in reads:
        if not left <= ended <= right:
            continue
        if not _rehearsal_timestamp(began) or began > ended:
            return False
        if points and (began < points[-1][0] or ended == points[-1][0]):
            return False
        value = metric.get("value") if isinstance(metric, dict) else None
        if type(value) not in (int, float) or not 0 <= value < 2**64 or int(value) != value:
            return False
        if points and value != points[0][1]:
            return False
        points.append((ended, value))
    return judge.covered(points, left, right, iv, gap)


def _rehearsal_index(samples, nodes, start, end):
    """Validate reads before Index discards starts and metric wrappers."""
    keys = {CONTROLLER: set(REQUIRED_CONTROLLER + CONTROLLER_COUNTERS)}
    keys.update({node: set(REQUIRED_NODE + NODE_COUNTERS) for node in nodes})
    keys.update({f"proc-{p}": {"cpu_seconds"} for p in (*PROCESSES, *nodes)})
    reads = []
    intervals = {}
    for row in samples:
        target = row.get("target")
        if target not in keys or row.get("status") not in ("ok", "partial"):
            continue
        ended = row.get("ended_wall_ms")
        if not _rehearsal_timestamp(ended):
            return None
        if not start <= ended <= end:
            continue
        began, metrics = row.get("started_wall_ms"), row.get("values")
        if not _rehearsal_timestamp(began) or began > ended or not isinstance(metrics, dict):
            return None
        for key, metric in metrics.items():
            if key not in keys[target] and not (
                    target in nodes and any(key.startswith(f + "{") for f in NODE_COUNTER_FAMILIES)):
                continue
            value = metric.get("value") if isinstance(metric, dict) else None
            if not _rehearsal_timestamp(value) or value < 0:
                return None
            if key not in ("cpu_seconds", PASS_RECLAIM) and (value >= 2**64 or int(value) != value):
                return None
        intervals.setdefault(target, []).append((ended, began))
        reads.append(row)
    for spans in intervals.values():
        spans.sort()
        if any(began < prev or ended == prev for (prev, _), (ended, began) in zip(spans, spans[1:])):
            return None
    return Index(reads)


def rehearsal_window_clean(samples, nodes, start, end, iv, gap):
    """Offline only: independently corroborate a progress or drain interval.

    CAP's target-level coverage alone can miss a partial scrape dropping
    a fence metric. For the refusal-first order require per-metric coverage
    too, and bound counter increases using reads outside both edges.
    """
    if not nodes or not all(map(_rehearsal_timestamp, (start, end, iv, gap))) or start >= end or iv <= 0 or gap <= 0:
        return False
    if not all(_rehearsal_counter_clean(samples, key, start, end, iv, gap)
               for key in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total")):
        return False
    ix = _rehearsal_index(samples, nodes, start, end)
    if ix is None or window_problems(ix, nodes, start, end, iv, gap):
        return False
    # A stable but different generation on a node is not corroboration.
    # Generation zero means the node has not adopted any fence.
    generation = ix.series(CONTROLLER, "arca_controller_delete_fence_generation", start, end)[0][1]
    if type(generation) not in (int, float) or not 0 < generation < 2**64 or int(generation) != generation:
        return False
    for target, keys in [(CONTROLLER, REQUIRED_CONTROLLER),
                          *((node, REQUIRED_NODE) for node in nodes)]:
        for key in keys:
            points = ix.series(target, key, start, end)
            if not judge.covered(points, start, end, iv, gap):
                return False
            if key.endswith("_delete_fence_generation") and any(
                    type(value) not in (int, float) or value != generation for _, value in points):
                return False
    return True


def refusal_first_window(samples, start, stop, first_intent, values):
    """Offline rehearsal only: bracket progress by two rejecting scrapes.

    A state can be read anywhere during a scrape. Use the end of the
    first rejecting read and the start of the last, never the timestamp
    at which recovery was detected. Missing coverage gives no window.
    This is neither a CAP gate nor a change to historical verdicts.
    """
    if not all(map(_rehearsal_timestamp, (start, stop, first_intent))) or not start < first_intent <= stop:
        return None
    # Rows normally omits scrapes without a start. Here that could hide
    # recovery between two rejecting reads exactly two intervals apart.
    rows = []
    for sample in samples:
        target = sample.get("target")
        if not isinstance(target, str) or (target.startswith("gateway") and target != "gateway0"):
            return None
        if target != "gateway0" or sample.get("status") not in ("ok", "partial"):
            continue
        ended = sample.get("ended_wall_ms")
        if not _rehearsal_timestamp(ended):
            return None
        if start <= ended <= stop:
            metrics = sample.get("values")
            if not isinstance(metrics, dict):
                return None
            if ADMISSION in metrics:
                rows.append((ended, sample.get("started_wall_ms"), metrics[ADMISSION]))
    points = []
    last = None
    for ended, began, metric in sorted(rows, key=lambda row: row[0]):
        state = metric.get("value") if isinstance(metric, dict) else None
        if (not _rehearsal_timestamp(began) or began > ended
                or type(state) not in (int, float) or state not in (0, 1, 2, 3, 4)):
            return None
        if points and (began < points[-1][0] or ended == points[-1][0]):
            return None
        if state < 3:
            break
        if not points and ended != start:
            return None
        points.append((ended, state))
        last = began
    if last is None or last < first_intent or last - start < values["c1a_min_refusal_s"] * 1000:
        return None
    if not judge.covered(points, start, points[-1][0], values["interval_s"] * 1000, values["max_gap_factor"]):
        return None
    return start, last


def c1_timing(tl, p1, values):
    """Offline stage-4 timing screen, not a CAP gate or an S verdict.

    Rows 13/14 measure the drain, not when the driver observes quiet.
    A compatible timeline alone proves neither attribution nor progress.
    """
    stage = tl.get("4") or {}
    start, end = stage.get("refusal_start_ms"), stage.get("refusal_end_ms")
    done, quiet = stage.get("d1_done_ms"), stage.get("d1_quiet_ms")
    drained = p1.get("end_ms") if p1.get("evaluable") else None
    fields = {"refusal_start_ms": start, "refusal_end_ms": end, "d1_done_ms": done,
              "d1_quiet_ms": quiet, "P1.end_ms": drained}
    missing = [key for key, value in fields.items() if value is None]
    issues = []
    if start is not None and end is not None and end - start < values["c1a_min_refusal_s"] * 1000:
        issues.append("C1a: refusal shorter than the minimum")
    if drained is not None and start is not None and drained < start:
        issues.append("C1a: D1 already drained before refusal")
    if done is not None and quiet is not None:
        if quiet < done + values["d1_chain_s"] * 1000:
            issues.append("C1b: quiet point before chain time")
        if quiet > done + values["c1b_deadline_s"] * 1000:
            issues.append("C1b: quiet point after deadline")
    return {"diagnostic_only": True, "missing": missing, "issues": issues, **fields}


def report(d, replay_accounting=False):
    """The analysis and the gate's reclaim conditions of the run whose
    evidence is in ``d`` (offline: its config.json, timeline.json,
    samples.json and ledger.json; the smoke loads' ledgers under the
    cohort accounting revision). ``replay_accounting``: a run without the
    revision analysed under it, labelled diagnostic and never admissible."""
    cfg = common.read_json(os.path.join(d, "config.json"))["config"]
    tl = common.read_json(os.path.join(d, "timeline.json"))
    samples = common.read_json(os.path.join(d, "samples.json"))
    records = ledger_mod.read_json_array(os.path.join(d, "ledger.json"))
    nodes = tuple(f"node{i}" for i in range(cfg["settings"]["nodes"]))
    replay = replay_accounting and not accounted(cfg)
    if replay:
        cfg = dict(cfg, cohort_accounting=c3.ACCT_REVISION)
    smoke = accounting.read_smoke(d) if accounted(cfg) else None
    a = analyse(samples, records, tl, cfg, nodes, smoke=smoke)
    out = {"run_id": cfg["run_id"], "kind": tl.get("kind"), "analysis": a, "gate": gate(a, tl, cfg)}
    out["c1_timing"] = c1_timing(tl, a["P1"], dict(judge.VALUES, **(cfg.get("judgement") or {})))
    if replay:
        # No gate verdict from a replay: diagnostic only, never admissible.
        out = {"label": DIAGNOSTIC, **out, "gate": None, "analysis": {"label": DIAGNOSTIC, **a}}
    return out


def main(argv=None):
    """``report [--replay-accounting] <evidence directory>``: prints the
    analysis (offline only, no host)."""
    argv = sys.argv[1:] if argv is None else argv
    replay = "--replay-accounting" in argv
    argv = [a for a in argv if a != "--replay-accounting"]
    if len(argv) != 2 or argv[0] != "report":
        print("usage: python3 -I -m r110.cap report [--replay-accounting] <evidence directory>", file=sys.stderr)
        return 2
    print(json.dumps(report(argv[1], replay), indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
