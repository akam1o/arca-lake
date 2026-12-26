"""Judgement of the R-110 retest (plan §8), fixed before a run.

Inputs: the sampler's records (``sampler.py``), the ledger's records
(``ledger.py``), the stage timeline the driver kept (stage -> start and
end, wall ms, and the marks of §8 such as the refusal's start), the run's
stop record, and the judgement values (``VALUES``, the approved ones
stored with the run). Each criterion returns ``Passed``, ``Failed``,
``Inconclusive`` or ``Not run`` with its reasons and the evidence it used.
``Passed`` needs every precondition and every sample it relies on; a
missing one makes it ``Inconclusive``, never a pass.

Order of the outcome of the run: an integrity or protection violation
(a stop of class ``integrity``, a C5 failure, a forbidden counter) is
``Failed`` whatever else happened; then a criterion evaluated and not met
is ``Failed``; then a stop of class ``resource``, ``monitor``, ``limit``,
``anomaly`` or ``operator`` before a criterion was judged makes it
``Inconclusive``; a criterion whose stage never started is ``Not run``.
"""

import fractions
import math

from . import common, ledger as ledger_mod

PASSED, FAILED, INCONCLUSIVE, NOT_RUN = "Passed", "Failed", "Inconclusive", "Not run"

# The plan version these criteria implement (recorded with every result;
# runs judged under v1 are never re-judged under it).
PLAN_VERSION = 3
# The 0.2.0 campaign's amendments of v3 (docs/verification/0.2.0-r110-plan.md
# §4), applied to a timeline the driver marked with ``campaign``.
CAMPAIGN = "0.2.0"
# The campaigns judged with those amendments: the 0.2.0 one, the third and
# the fourth (docs/verification/r110-next-plan.md §12: plan v3 as amended
# for 0.2.0; r110-c4 runs the third's stages unchanged).
AMENDED = (CAMPAIGN, "r110-c3", "r110-rh", "r110-c4", "r110-c5", "r110-c6", "r110-c7", "r110-l")

VALUES = {
    "interval_s": 15,
    "max_gap_factor": 2.0,  # a gap above this many intervals breaks a window
    "c1_records_per_object": 3,  # shards of one 2+1 object
    "c2_reclaimable_max_segments": 2,
    "c2_reclaimable_max_fraction": 0.10,
    "c2_available_fraction_of_freed": 0.5,
    "c2_freed_fraction_of_expected": 0.9,
    "c2_hold_s": 600,
    "c2_du_tolerance": 0.05,
    # D1's chain (plan §7 stage 4: the GC grace, a GC interval, the
    # retention and a reclaim interval after D1, about 25 min): C1 is
    # judged on progress only once the refusal was observed that far.
    "d1_chain_s": 1500,
    # Plan v2 §8.3: C1a needs at least this long a refusal, and this share
    # of D1's records reclaimed during it; C1b, all of D1's records
    # reclaimed within this of D1's last delete (twice D1's chain).
    "c1a_min_refusal_s": 600,
    "c1a_min_fraction": 0.1,
    "c1b_deadline_s": 3000,
    "c3a_hold_s": 600,
    "c3a_probe_interval_s": 10,
    "c3b_ack_fraction": 0.99,
    "c4_window_s": 3600,
    "c4_slope_fraction_per_hour": 0.01,
    "c4_range_fraction": 0.10,
    "segment_bytes": 64 << 20,
    "allotment_bytes": 1 << 30,
    "shard_bytes_per_object": 3 * (128 << 10),  # 256 KiB object, 2+1, one chunk
}


# The allotment C4's and C2's limits are fractions of (r110-l-plan.md D11,
# L-T13): S's 1 GiB. A run at another allotment states it with
# ``limits_basis_bytes``, S's bytes: r110-l's 8 GiB judged at S's absolute
# limits (C4 10.7 MB/h and 107 MB per node, C2's reclaimable within
# max(2 segments, 10 % of the node's allocated bytes up to 1 GiB)).
LIMITS_BASIS = 1 << 30
L_JUDGEMENT = {"allotment_bytes": 8 << 30, "limits_basis_bytes": LIMITS_BASIS}


def limits_basis(v):
    """The bytes C4's and C2's fractions are taken of: S's allotment, for
    S's (``allotment_bytes`` 1 GiB, no basis stated) and r110-l's
    (``L_JUDGEMENT``); any other combination refused (ValueError)."""
    got = (v.get("allotment_bytes"), v.get("limits_basis_bytes"))
    if got not in ((LIMITS_BASIS, None), tuple(L_JUDGEMENT.values())):
        raise ValueError(f"judgement allotment_bytes={got[0]}, limits_basis_bytes={got[1]}: S's 1 GiB, or "
                         f"8 GiB at S's limits (L-T13)")
    return LIMITS_BASIS


def shard_bytes_per_object(b, k, m, a):
    """C2's unit (r110-next-plan.md §12.1): the live payload bytes one
    object of ``b`` bytes in one chunk of a ``k`` + ``m`` group adds over
    all nodes, ``(k + m) * ceil(ceil(b / k) / a) * a`` with ``a`` the
    erasure coder's alignment (integers only; None for anything else)."""
    if not all(isinstance(x, int) and not isinstance(x, bool) and x > 0 for x in (b, k, a)) \
            or isinstance(m, bool) or not isinstance(m, int) or m < 0:
        return None
    shard = -(-b // k)
    return (k + m) * (-(-shard // a) * a)


def verdict(name, outcome, reasons=(), **evidence):
    return {"criterion": name, "outcome": outcome, "reasons": list(reasons), "evidence": evidence}


# -- samples ------------------------------------------------------------------


def series(samples, target, key, t0=None, t1=None):
    """``[(wall_ms, value)]`` of ``key`` in ``target``'s samples between
    ``t0`` and ``t1`` (inclusive). A value counts when it was read: in an
    ``ok`` sample, or a ``partial`` one (another family absent from the
    same scrape); samples in error, or lacking the key, are left out (the
    coverage checks then see the gap)."""
    out = []
    for s in samples:
        if s.get("target") != target or s.get("status") not in ("ok", "partial"):
            continue
        t = s["ended_wall_ms"]
        if (t0 is not None and t < t0) or (t1 is not None and t > t1):
            continue
        v = s["values"].get(key)
        if v is not None:
            out.append((t, v["value"]))
    return out


def covered(points, t0, t1, interval_ms, factor):
    """Whether ``points`` cover [t0, t1] with no gap above ``factor``
    intervals (the ends included)."""
    if not points:
        return False
    ts = [t0] + [t for t, _ in points] + [t1]
    return all(b - a <= factor * interval_ms for a, b in zip(ts, ts[1:]))


def at(points, t, interval_ms):
    """The value of the sample nearest ``t`` within one interval, or None."""
    best = None
    for pt, v in points:
        d = abs(pt - t)
        if d <= interval_ms and (best is None or d < best[0]):
            best = (d, v)
    return None if best is None else best[1]


def at_or_before(points, t, interval_ms):
    """The last sample at or before ``t``, at most one interval earlier."""
    best = None
    for pt, v in points:
        if t - interval_ms <= pt <= t and (best is None or pt > best[0]):
            best = (pt, v)
    return None if best is None else best[1]


def slope_per_hour(points):
    n = len(points)
    if n < 2:
        return None
    xs = [t / 3_600_000 for t, _ in points]
    ys = [v for _, v in points]
    mx, my = sum(xs) / n, sum(ys) / n
    den = sum((x - mx) ** 2 for x in xs)
    if den == 0:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / den


# -- criteria ---------------------------------------------------------------


def _monotone(points):
    """A counter series with no decrease (a decrease is a restart or reset:
    the increase over it is unknown)."""
    return all(b >= a for (_, a), (_, b) in zip(points, points[1:]))


def _increase(samples, target, key, t0, t1, iv, gap):
    """The increase of a counter over [t0, t1] from samples covering it, or
    None (not covered, or reset)."""
    pts = series(samples, target, key, t0, t1)
    if not covered(pts, t0, t1, iv, gap) or not _monotone(pts):
        return None
    return pts[-1][1] - pts[0][1]


def _increase_outer(samples, target, key, t0, t1, iv, gap):
    """The increase of a counter from its last sample at or before ``t0``
    to its first at or after ``t1`` (each within the gap), or None: an
    upper bound of what happened over [t0, t1]."""
    pts = series(samples, target, key)
    before = [p for p in pts if p[0] <= t0 and t0 - p[0] <= gap * iv]
    after = [p for p in pts if p[0] >= t1 and p[0] - t1 <= gap * iv]
    if not before or not after:
        return None
    a, b = before[-1], after[0]
    inner = [p for p in pts if a[0] <= p[0] <= b[0]]
    if not covered(inner, a[0], b[0], iv, gap) or not _monotone(inner):
        return None
    return b[1] - a[1]


QUEUE_REFUSALS = ("arca_gateway_commit_queue_refused_full_total", "arca_gateway_commit_queue_refused_wait_total")


def _queue_refusals(samples, t0, t1, iv, gap):
    """0.2.0 plan §4.3: PUTs the gateway's commit queue answered SlowDown
    over [t0, t1] (from the samples just outside it, an upper bound), or
    None when not sampled. Such a PUT streamed its body (its shards
    stored) before its turn was refused; its pending generation is
    aborted, and GC retires its shards like an aborted write's."""
    incs = [_increase_outer(samples, "gateway0", k, t0, t1, iv, gap) for k in QUEUE_REFUSALS]
    return None if any(x is None for x in incs) else sum(incs)


def d1_reclaimed_bound(samples, t0, t1, v, sub_from=None, queue=False):
    """A lower bound of D1's records reclaimed over [t0, t1] (plan v2 §8.3):
    the reclaimed records, less those reconciliation's orphans could account
    for (each removed orphan one record), less 3 per shard write a node
    refused for capacity (each marks at most one aborted object, whose at
    most 3 shards GC retires). The reclaims are counted from the samples
    inside the interval (a lower bound), what is subtracted from the
    samples just outside it (an upper bound), so that the bound stays a
    lower bound at the edges. ``sub_from``: the subtractions start there
    instead (an earlier time whose aborted writes or orphans can be
    reclaimed inside the interval). ``queue`` (0.2.0 campaign): also less 3
    per PUT the commit queue refused (``_queue_refusals``). ``(bound,
    parts)``; bound None when a part is not sampled over the interval."""
    s0 = t0 if sub_from is None else min(sub_from, t0)
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    parts = {"reclaimed": _increase(samples, "controller", "arca_controller_reclaimed_total", t0, t1, iv, gap),
             "reconcile_deleted": _increase_outer(samples, "controller-log", "reconcile_deleted", s0, t1, iv, gap),
             "node_capacity_refusals": _increase_outer(samples, "gateway0",
                                                       "arca_gateway_node_capacity_refusals_total", s0, t1, iv, gap)}
    if queue:
        parts["commit_queue_refusals"] = _queue_refusals(samples, s0, t1, iv, gap)
    if any(x is None for x in parts.values()):
        return None, parts
    return parts["reclaimed"] - parts["reconcile_deleted"] - 3 * parts["node_capacity_refusals"] \
        - 3 * parts.get("commit_queue_refusals", 0), parts


def _d1(records, tl):
    s4 = tl.get("4") or {}
    return len(ledger_mod.acknowledged(records, "DELETE", stage="4")), s4


# The scheduled attempts a criterion relies on (0.2.1, after-0.2.0 F5):
# C1a the hold's of stage 4 (the refusal held with one PUT attempt a
# second), C3a the probes' of stage 5 (every probe PUT of its window). A
# tick the load skipped because the live set was full sent nothing; the
# driver records the load's ``hold-live-limit`` / ``probe-live-limit``
# count in the stage's timeline (None: not read), and marks the timeline
# ``skipped_ticks_recorded``.
SCHEDULED = {"C1a": ("4", "hold_live_limit", "hold"), "C3a": ("5", "probe_live_limit", "probe")}


def ticks_sent(res, tl):
    """``res``, never Passed when a tick of the attempts it relies on was
    skipped for a full live set, or the count is not known (None, or
    missing from a timeline of a driver that records it). Only a timeline
    without the mark (the 0.2.0 driver's) and without the count is judged
    as before."""
    stage, field, what = SCHEDULED[res["criterion"]]
    st = tl.get(stage) or {}
    if res["outcome"] != PASSED:
        return res
    if field in st:
        n = st[field]
    elif tl.get("skipped_ticks_recorded"):
        n = None
    else:
        return res
    if n == 0:
        return res
    res["outcome"] = INCONCLUSIVE
    res["reasons"].append(f"the {what}'s live-limit count not read" if n is None
                          else f"{n} {what} ticks skipped: the live set was full")
    res["evidence"][field] = n
    return res


def c1a(samples, records, tl, v, nodes):
    return ticks_sent(_c1a(samples, records, tl, v, nodes), tl)


def _c1a(samples, records, tl, v, nodes):
    """C1a, plan v2: GC and reclaim make progress on D1 while writes are
    refused. Over the observed refusal (at least ``c1a_min_refusal_s``;
    no progress fails only on a refusal lasting past D1's chain):
    GC collected generations, D1's reclaimed records (the lower bound)
    reached ``c1a_min_fraction`` of D1's records, and neither reclaim
    refusals nor reclaim errors rose."""
    d1, s4 = _d1(records, tl)
    if not s4 or "refusal_start_ms" not in s4 or s4.get("refusal_start_ms") is None:
        return verdict("C1a", INCONCLUSIVE if s4 else NOT_RUN, ["no refusal formed in stage 4"] if s4 else [])
    t_r, t_e = s4["refusal_start_ms"], s4.get("refusal_end_ms") or s4.get("end_ms")
    if t_e is None:
        return verdict("C1a", INCONCLUSIVE, ["the refusal's end not recorded"])
    if d1 == 0:
        return verdict("C1a", INCONCLUSIVE, ["no acknowledged delete of D1"])
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    ev = {"d1": d1, "refusal_s": (t_e - t_r) / 1000, "refusal_ended_by": s4.get("refusal_ended_by")}
    reasons = []
    for k in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total"):
        inc = _increase(samples, "controller", k, t_r, t_e, iv, gap)
        if inc is None:
            return verdict("C1a", INCONCLUSIVE, [f"{k} not sampled through the refusal"], **ev)
        if inc > 0:
            reasons.append(f"{k} rose during the refusal")
    if reasons:  # an observed violation fails it whatever else
        return verdict("C1a", FAILED, reasons, **ev)
    if (t_e - t_r) < v["c1a_min_refusal_s"] * 1000:
        return verdict("C1a", INCONCLUSIVE, [f"the refusal lasted {(t_e - t_r) / 1000:.0f} s, "
                                             f"{v['c1a_min_refusal_s']} s needed"], **ev)
    collected = _increase(samples, "controller", "arca_controller_gc_collected_total", t_r, t_e, iv, gap)
    # Writes a node refused during the fill, before admission showed the
    # refusal, are reclaimed inside it: subtracted from D1's end on.
    bound, parts = d1_reclaimed_bound(samples, t_r, t_e, v, sub_from=s4.get("d1_done_ms"),
                                      queue=tl.get("campaign") in AMENDED)
    ev.update(gc_collected=collected, d1_reclaimed_at_least=bound, **{f"reclaim_{k}": x for k, x in parts.items()})
    if collected is None or bound is None:
        return verdict("C1a", INCONCLUSIVE, ["GC or reclaim counters not sampled through the refusal"], **ev)
    need = v["c1a_min_fraction"] * v["c1_records_per_object"] * d1
    ev["d1_reclaimed_needed"] = need
    if collected > 0 and bound >= need:
        return verdict("C1a", PASSED, [], **ev)
    if bound < need <= parts["reclaimed"]:
        return verdict("C1a", INCONCLUSIVE, ["reclaim progress not attributable to D1 (orphans or aborted "
                                             "writes in the same counter)"], **ev)
    # No progress shown: a failure only once D1's reclaim was due (its chain
    # after D1's last delete) while writes were still refused; a refusal
    # that ended before shows nothing either way (independent review).
    t_d = s4.get("d1_done_ms")
    if t_d is None or t_e < t_d + v["d1_chain_s"] * 1000:
        return verdict("C1a", INCONCLUSIVE, ["the refusal ended before D1's reclaim was due, with no progress "
                                             "shown"], **ev)
    if collected <= 0:
        reasons.append("no GC collection during the refusal")
    if bound < need:
        reasons.append(f"at least {bound} of D1's records reclaimed during the refusal, {need:.0f} needed")
    return verdict("C1a", FAILED if reasons else PASSED, reasons, **ev)


def refusal_first(tl):
    """Whether stage 4 ran in the refusal-first order (docs/verification/
    r110-refusal-first-p1.md): C1a and C1b then read P1R's witnesses."""
    return ((tl or {}).get("4") or {}).get("order") == "refusal-first"


def _p1r(samples, records, tl, v, nodes, cfg, smoke):
    """P1R of a refusal-first stage 4 (``cap.phase``), or ``(None, why)``."""
    from . import cap  # cap imports this module
    if not cap.accounted(cfg):
        return None, "the refusal-first order needs the cohort accounting revision"
    p = cap.phase(cap.Index(samples), samples, records, tl, cfg, nodes, ("gateway0",), "P1", ("4",), v, smoke)
    return p, None


def c1a_refusal_first(samples, records, tl, v, nodes, cfg, smoke):
    """C1a of a refusal-first stage 4 (r110-refusal-first-p1.md §4.5): the
    progress witness inside the refusal's bracket; reclaim refusals or
    errors rising inside it fail it; no witness fails it only when the
    refusal lasted past D1's chain, else it is Inconclusive."""
    d1, s4 = _d1(records, tl)
    if not s4:
        return verdict("C1a", NOT_RUN)
    p, why = _p1r(samples, records, tl, v, nodes, cfg, smoke)
    if why:
        return verdict("C1a", INCONCLUSIVE, [why])
    ev = {"d1": d1, "refusal_ended_by": s4.get("refusal_ended_by"), "bracket_ms": p.get("refusal_bracket_ms")}
    if "progress" not in p:
        return verdict("C1a", INCONCLUSIVE, p["problems"][:5] or ["no refusal bracket"], **ev)
    lo, hi = p["refusal_bracket_ms"]
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    reasons = []
    for k in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total"):
        inc = _increase(samples, "controller", k, lo, hi, iv, gap)
        if inc is not None and inc > 0:
            reasons.append(f"{k} rose during the refusal")
    if reasons:
        return verdict("C1a", FAILED, reasons, **ev)
    pr = p["progress"]
    ev.update(d1_reclaimed_at_least=pr.get("lower_bound", pr.get("last_inside_lower_bound")),
              d1_reclaimed_needed=pr["needed"], refusal_s=p["refusal_bracket_s"])
    if not pr["evaluable"]:
        return verdict("C1a", INCONCLUSIVE, pr["problems"][:5], **ev)
    if pr["found"]:
        return verdict("C1a", PASSED, [], **ev)
    t_d = s4.get("d1_done_ms")
    if t_d is None or hi < t_d + v["d1_chain_s"] * 1000:
        return verdict("C1a", INCONCLUSIVE, ["the refusal ended before D1's reclaim was due, with no progress "
                                             "shown"], **ev)
    return verdict("C1a", FAILED, [f"at least {ev['d1_reclaimed_at_least']} of D1's records reclaimed during the "
                                   f"refusal, {pr['needed']:.0f} needed"], **ev)


def c1b_refusal_first(samples, records, tl, v, nodes, cfg, smoke):
    """C1b of a refusal-first stage 4: the quiet point between D1's chain
    and its deadline from D1's last acknowledgement, confirmed by the
    samples, reclaim refusals and errors unchanged from that
    acknowledgement to it, and P1R's drain witness (the bound reaching all
    of D1's records) read by two intervals after it."""
    d1, s4 = _d1(records, tl)
    if not s4:
        return verdict("C1b", NOT_RUN)
    t_d = s4.get("d1_done_ms")
    if t_d is None or d1 == 0:
        return verdict("C1b", INCONCLUSIVE, ["D1's deletes not recorded"])
    deadline = t_d + v["c1b_deadline_s"] * 1000
    t_q, end = s4.get("d1_quiet_ms"), s4.get("end_ms")
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    ev = {"d1": d1, "deadline_ms": deadline, "quiet_ms": t_q}
    reasons, unsampled = [], []
    for k in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total"):
        inc = _increase(samples, "controller", k, t_d, min(t_q or end or deadline, deadline), iv, gap)
        if inc is None:
            unsampled.append(k)
        elif inc > 0:
            reasons.append(f"{k} rose after D1")
    if reasons:
        return verdict("C1b", FAILED, reasons, **ev)
    if unsampled:  # never read as unchanged
        return verdict("C1b", INCONCLUSIVE, [f"{k} not sampled after D1" for k in unsampled], **ev)
    if t_q is None:
        if end is not None and end >= deadline:
            return verdict("C1b", FAILED, ["D1 not fully reclaimed by the deadline"], **ev)
        return verdict("C1b", INCONCLUSIVE, ["stage 4 ended before D1's chain was over or the deadline"], **ev)
    if deadline < t_q:
        return verdict("C1b", FAILED, [f"D1's chain over at {t_q}, after the deadline {deadline}"], **ev)
    if t_q < t_d + v["d1_chain_s"] * 1000:
        return verdict("C1b", INCONCLUSIVE, ["the quiet point recorded before D1's chain time"], **ev)
    gc = at_or_before(series(samples, "controller", "arca_controller_gc_backlog"), t_q, iv)
    pend = {n: at_or_before(series(samples, n, "arca_node_reclaim_pending_records"), t_q, iv) for n in nodes}
    if gc is None or any(p is None for p in pend.values()):
        return verdict("C1b", INCONCLUSIVE, ["GC backlog or pending records not sampled at the quiet point"], **ev)
    if gc != 0 or any(p != 0 for p in pend.values()):
        return verdict("C1b", INCONCLUSIVE, ["the quiet point not confirmed by the samples"], **ev)
    p, why = _p1r(samples, records, tl, v, nodes, cfg, smoke)
    if why:
        return verdict("C1b", INCONCLUSIVE, [why], **ev)
    need = v["c1_records_per_object"] * d1
    ev.update(d1_reclaimed_needed=need, drain_ms=p.get("end_ms"), d1_reclaimed_at_least=p.get("cohort_lower_bound"))
    if p.get("end_ms") is not None and p["end_ms"] <= t_q + 2 * iv:
        if not p["evaluable"]:
            return verdict("C1b", INCONCLUSIVE, p["problems"][:5], **ev)
        return verdict("C1b", PASSED, [], **ev)
    if "base_reclaimed" not in p:
        return verdict("C1b", INCONCLUSIVE, p["problems"][:5] or ["D1's bound not known"], **ev)
    raw = at_or_before(series(samples, "controller", "arca_controller_reclaimed_total"), t_q + 2 * iv, 2 * iv)
    if raw is not None and raw - p["base_reclaimed"] < need:
        # Nothing pending, nothing in the GC backlog, and fewer reclaims than
        # D1's records: retirements lost or never made.
        return verdict("C1b", FAILED, [f"{raw - p['base_reclaimed']} records reclaimed since the base by the quiet "
                                       f"point, {need} needed"], **ev)
    return verdict("C1b", INCONCLUSIVE, ["D1's reclaim not attributable by the quiet point"], **ev)


def c1b(samples, records, tl, v, nodes):
    """C1b, plan v2: D1 is fully reclaimed within ``c1b_deadline_s`` of
    D1's last delete, whether the refusal held or admission recovered: at
    some point by the deadline the GC backlog is 0, every node's pending
    records are 0, and D1's reclaimed records (the lower bound, from D1's
    end) reach all of D1's records."""
    d1, s4 = _d1(records, tl)
    if not s4:
        return verdict("C1b", NOT_RUN)
    t_d = s4.get("d1_done_ms")
    if t_d is None or d1 == 0:
        return verdict("C1b", INCONCLUSIVE, ["D1's deletes not recorded"])
    deadline = t_d + v["c1b_deadline_s"] * 1000
    t_q = s4.get("d1_quiet_ms")  # when the driver saw D1's chain over
    end = s4.get("end_ms")
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    ev = {"d1": d1, "deadline_ms": deadline, "quiet_ms": t_q}
    reasons, unsampled = [], []
    for k in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total"):
        inc = _increase(samples, "controller", k, t_d, min(t_q or end or deadline, deadline), iv, gap)
        if inc is None:
            unsampled.append(k)
        elif inc > 0:
            reasons.append(f"{k} rose after D1")
    if reasons:
        return verdict("C1b", FAILED, reasons, **ev)
    if unsampled:
        return verdict("C1b", INCONCLUSIVE, [f"{k} not sampled after D1" for k in unsampled], **ev)
    if t_q is None:
        if end is not None and end >= deadline:
            # Observed to the deadline without D1's chain over.
            return verdict("C1b", FAILED, ["D1 not fully reclaimed by the deadline"], **ev)
        return verdict("C1b", INCONCLUSIVE, ["stage 4 ended before D1's chain was over or the deadline"], **ev)
    if t_q > deadline:
        return verdict("C1b", FAILED, [f"D1's chain over at {t_q}, after the deadline {deadline}"], **ev)
    if t_q < t_d + v["d1_chain_s"] * 1000:
        return verdict("C1b", INCONCLUSIVE, ["the quiet point recorded before D1's chain time"], **ev)
    # The quiet point itself, read again from the samples (fresh, every node).
    gc = at_or_before(series(samples, "controller", "arca_controller_gc_backlog"), t_q, iv)
    pend = {n: at_or_before(series(samples, n, "arca_node_reclaim_pending_records"), t_q, iv) for n in nodes}
    if gc is None or any(p is None for p in pend.values()):
        return verdict("C1b", INCONCLUSIVE, ["GC backlog or pending records not sampled at the quiet point"], **ev)
    if gc != 0 or any(p != 0 for p in pend.values()):
        return verdict("C1b", INCONCLUSIVE, ["the quiet point not confirmed by the samples"], **ev)
    # The controller counts a reclaim pass after it went over every node: a
    # node can read 0 pending before that pass is counted, so the count is
    # read up to two intervals after the quiet point (independent review).
    bound, parts = d1_reclaimed_bound(samples, t_d, t_q + 2 * iv, v, queue=tl.get("campaign") in AMENDED)
    need = v["c1_records_per_object"] * d1
    ev.update(d1_reclaimed_at_least=bound, d1_reclaimed_needed=need, **{f"reclaim_{k}": x for k, x in parts.items()})
    if bound is None:
        return verdict("C1b", INCONCLUSIVE, ["reclaim counters not sampled from D1 to the quiet point"], **ev)
    if bound >= need:
        return verdict("C1b", PASSED, [], **ev)
    if parts["reclaimed"] >= need:
        return verdict("C1b", INCONCLUSIVE, ["D1's reclaim not attributable (orphans or aborted writes in the "
                                             "same counter)"], **ev)
    # Nothing pending, nothing in the GC backlog, and fewer reclaims than
    # D1's records: retirements lost or never made.
    return verdict("C1b", FAILED, [f"{parts['reclaimed']} records reclaimed by the quiet point, {need} needed"], **ev)


def c2(samples, records, tl, v, nodes):
    """Physical return through compaction in stage 5 (plan §8 C2)."""
    s5 = tl.get("5")
    if not s5:
        return verdict("C2", NOT_RUN)
    t_s, t_j = s5["start_ms"], s5.get("c2_judge_ms")
    if t_j is None:
        return verdict("C2", INCONCLUSIVE, ["the chain of retention, reclaim and compaction did not complete in stage 5"])
    iv = v["interval_s"] * 1000
    hold_end = t_j + v["c2_hold_s"] * 1000
    if hold_end > s5.get("end_ms", 0):
        return verdict("C2", INCONCLUSIVE, ["stage 5 ended before the 10 min hold"])
    deletes = len(ledger_mod.acknowledged(records, "DELETE", stage="5"))
    expected = deletes * v["shard_bytes_per_object"]
    # D1 told apart: its chain must be over at the baseline (no GC backlog,
    # no pending record on any node), else its reclaim would count here.
    gc0 = at_or_before(series(samples, "controller", "arca_controller_gc_backlog"), t_s, iv)
    if gc0 is None:
        return verdict("C2", INCONCLUSIVE, ["no GC backlog sample at stage 5's start"])
    if gc0 > 0:
        return verdict("C2", INCONCLUSIVE, ["D1 still in the GC backlog at stage 5's start"], gc_backlog=gc0)
    for n in nodes:
        p0 = at_or_before(series(samples, n, "arca_node_reclaim_pending_records"), t_s, iv)
        if p0 is None:
            return verdict("C2", INCONCLUSIVE, [f"{n}: no pending-records sample at stage 5's start"])
        if p0 > 0:
            return verdict("C2", INCONCLUSIVE, [f"{n}: D1 records still pending at stage 5's start"])
    # Probe PUTs (acknowledged or unknown) add live bytes during stage 5; a
    # node holds at most one shard of an object, so adding one shard per
    # probe to each node's decrease bounds its freed bytes from above (the
    # stricter threshold).
    probe_puts = sum(1 for r in _attempts(records, "5", "probe", "PUT", t_s, t_j) if r != "refused")
    queued = None
    if tl.get("campaign") in AMENDED:
        # 0.2.0 plan §4.3: a probe the commit queue refused had stored its
        # shards first. With any queue refusal in stage 5 (or none known),
        # every refused probe counts as added too: the stricter bound.
        queued = _queue_refusals(samples, t_s, t_j, iv, v["max_gap_factor"])
        if queued is None or queued > 0:
            probe_puts = len(_attempts(records, "5", "probe", "PUT", t_s, t_j))
    shard = v["shard_bytes_per_object"] // 3
    # S's: 10 % of the node's allocated bytes as sampled; r110-l's of them up
    # to S's 1 GiB (107 MB, below 2 segments: the limit 2 segments, S's).
    limits_basis(v)
    basis = None if v.get("limits_basis_bytes") is None else LIMITS_BASIS
    reasons, per, freed_total = [], {}, 0
    for n in nodes:
        k = lambda kind: f'arca_node_capacity_bytes{{kind="{kind}"}}'  # noqa: E731
        live = series(samples, n, k("live"))
        avail = series(samples, n, k("available"))
        alloc = series(samples, n, k("allocated"))
        recl = series(samples, n, k("reclaimable"))
        seg = series(samples, n, 'arca_node_device_usage_bytes{kind="segments"}')
        side = series(samples, n, 'arca_node_device_usage_bytes{kind="side_files"}')
        du = series(samples, f"{n}-dir", "allocated_bytes")
        # The baseline is taken before stage 5's first delete.
        base_live, base_avail = at_or_before(live, t_s, iv), at_or_before(avail, t_s, iv)
        if base_live is None or base_avail is None:
            return verdict("C2", INCONCLUSIVE, [f"{n}: no baseline sample at stage 5's start"])
        window = [(t, x) for t, x in avail if t_j <= t <= hold_end]
        if not covered(window, t_j, hold_end, iv, v["max_gap_factor"]):
            return verdict("C2", INCONCLUSIVE, [f"{n}: the hold not sampled"])
        live_j = at(live, t_j, iv)
        if live_j is None:
            return verdict("C2", INCONCLUSIVE, [f"{n}: no live sample at the judgement"])
        decrease = base_live - live_j
        freed_total += decrease
        freed = decrease + probe_puts * shard
        info = {"live_decrease": decrease, "freed_bound": freed, "available_gain_min": None}
        gains = []
        for t, a in window:
            gains.append(a - base_avail)
            al, rc = at(alloc, t, iv), at(recl, t, iv)
            if al is None or rc is None:
                return verdict("C2", INCONCLUSIVE, [f"{n}: allocated or reclaimable missing in the hold"])
            limit = max(v["c2_reclaimable_max_segments"] * v["segment_bytes"],
                        v["c2_reclaimable_max_fraction"] * (al if basis is None else min(al, basis)))
            if rc > limit:
                reasons.append(f"{n}: reclaimable {rc} above {limit:.0f} at {t}")
                break
            sg, sd, d = at(seg, t, iv), at(side, t, iv), at(du, t, iv)
            if None in (sg, sd, d):
                return verdict("C2", INCONCLUSIVE, [f"{n}: segment, side-file or du sample missing in the hold"])
            if abs(d - (sg + sd)) > v["c2_du_tolerance"] * (sg + sd):
                reasons.append(f"{n}: du {d} not within 5 % of segments and side files {sg + sd}")
                break
        info["available_gain_min"] = min(gains)
        if min(gains) < v["c2_available_fraction_of_freed"] * freed:
            reasons.append(f"{n}: available up {min(gains)} at least, half of {freed} freed needed")
        per[n] = info
    if freed_total < v["c2_freed_fraction_of_expected"] * expected:
        reasons.append(f"live bytes down {freed_total}, {expected} expected from {deletes} deletes")
    # Partial-PUT leftovers and orphans removed by reconciliation also free
    # space: recorded as an approximate attribution, never subtracted.
    approx = []
    ref = series(samples, "gateway0", "arca_gateway_node_capacity_refusals_total", t_s, hold_end)
    if ref and ref[-1][1] > ref[0][1]:
        approx.append("PUTs refused by a node after writing shards during stage 5")
    if queued:
        approx.append(f"{queued:.0f} PUTs refused by the commit queue after writing shards during stage 5")
    rec_del = series(samples, "controller-log", "reconcile_deleted", t_s, hold_end)
    if not rec_del:
        approx.append("reconcile counts not sampled")
    elif rec_del[-1][1] > rec_del[0][1]:
        approx.append(f"reconciliation removed {rec_del[-1][1] - rec_del[0][1]} orphans")
    return verdict("C2", FAILED if reasons else PASSED, reasons, deletes=deletes, expected_bytes=expected,
                   live_decrease_bytes=freed_total, probe_puts=probe_puts, nodes=per,
                   approximate_attribution=approx)


def _admission_window(samples, t0, t1, v, gateways):
    """Every configured gateway's admission state and the controller's
    backpressure state over [t0, t1], or None if any is not covered."""
    iv = v["interval_s"] * 1000
    out = {}
    for g in list(gateways) + ["controller"]:
        key = "arca_controller_backpressure_state" if g == "controller" else "arca_gateway_admission_state"
        pts = series(samples, g, key, t0, t1)
        if not covered(pts, t0, t1, iv, v["max_gap_factor"]):
            return None
        out[g] = pts
    return out


def c3a(samples, records, tl, v, gateways=("gateway0",)):
    return ticks_sent(_c3a(samples, records, tl, v, gateways), tl)


def _c3a(samples, records, tl, v, gateways):
    s5 = tl.get("5")
    if not s5:
        return verdict("C3a", NOT_RUN)
    t0 = s5.get("c3a_window_start_ms")
    if t0 is None:
        return verdict("C3a", INCONCLUSIVE, ["admission never 0 for the hold within stage 5"])
    t1 = t0 + v["c3a_hold_s"] * 1000
    w = _admission_window(samples, t0, t1, v, gateways)
    if w is None:
        return verdict("C3a", INCONCLUSIVE, ["the window not sampled"])
    reasons = [f"{g} not 0 in the window" for g, pts in w.items() if any(x != 0 for _, x in pts)]
    probes = _attempts(records, "5", "probe", "PUT", t0, t1)
    need = int(v["c3a_hold_s"] // v["c3a_probe_interval_s"])
    if len(probes) < need:
        return verdict("C3a", INCONCLUSIVE, [f"{len(probes)} probe PUTs in the window, {need} needed"])
    bad = [p for p in probes if p not in ("ack", "no-outcome")]
    if bad:
        reasons.append(f"{len(bad)} of {len(probes)} probe PUTs not acknowledged")
    elif not reasons and "no-outcome" in probes:
        # A probe cut by a stop proves neither: never a pass, not a failure.
        return verdict("C3a", INCONCLUSIVE, [f"{probes.count('no-outcome')} probe PUTs without an outcome"],
                       probes=len(probes))
    return verdict("C3a", FAILED if reasons else PASSED, reasons, probes=len(probes), window=[t0, t1])


def _attempts(records, stage, kind, op, t0=None, t1=None):
    """The results of the attempts of ``op`` (and ``kind``) in ``stage``
    whose intent falls in [t0, t1]; an intent without an outcome is
    ``no-outcome`` (never left out: it is neither acknowledged nor shown
    to have failed)."""
    outcomes = ledger_mod.lookup(records, "outcome")
    # Every outcome has its result, as the dict of results read it before.
    ledger_mod.require(records, "outcome", ("result",))
    out = []
    for i in ledger_mod.of_type(records, "intent"):
        if i.get("stage") != stage or i["op"] != op or (kind and i.get("kind") != kind):
            continue
        if (t0 is not None and i["wall_ms"] < t0) or (t1 is not None and i["wall_ms"] > t1):
            continue
        o = outcomes.get((i["op_id"], i["attempt"]))
        out.append("no-outcome" if o is None else o["result"])
    return out


# The share of the planned iterations (planned seconds x rate) a churn
# must make to count as its planned schedule (review of #89).
CHURN_MIN_FRACTION = fractions.Fraction(9, 10)


def _exact(x):
    """``x`` as an exact fraction: an int as is, a float by its shortest
    decimal form (0.2 is 1/5, not its binary neighbour); None otherwise."""
    if isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(x):
        return None
    return fractions.Fraction(x) if isinstance(x, int) else fractions.Fraction(repr(x))


def churn_floor(planned_seconds, rate):
    """The fewest iterations a churn of ``planned_seconds`` at ``rate`` must
    make: ceil(9 * s * r / 10), in exact arithmetic (at least 1); None
    when either is not a positive number."""
    s, r = _exact(planned_seconds), _exact(rate)
    if s is None or r is None or s <= 0 or r <= 0:
        return None
    n = CHURN_MIN_FRACTION * s * r
    return max(1, -(-n.numerator // n.denominator))


CHURN_WINDOW_S = 600
# The third campaign's stage 6 (r110-next-plan.md §4.2): 5,400 s at 5 PUT
# and 5 DELETE per second.
S_CHURN_PLAN = (5400, 5)
# The load's wall clock against its monotonic clock over the churn: more
# apart than this and the intents' times cannot be placed in the windows.
CHURN_CLOCK_TOLERANCE_MS = 1000


def churn_window_floors(seconds, rate, window=CHURN_WINDOW_S):
    """T8 (r110-next-plan.md §4.2): ``(overall, per window, windows)``, the
    fewest PUT intents and the fewest DELETE intents a churn of ``seconds``
    at ``rate`` iterations per second must send: ceil(9/10 x planned), in
    exact arithmetic; None unless it is whole windows at a positive rate."""
    s, r = _exact(seconds), _exact(rate)
    if s is None or r is None or s <= 0 or r <= 0 or s % window:
        return None
    up = lambda f: -(-f.numerator // f.denominator)  # noqa: E731
    return up(CHURN_MIN_FRACTION * s * r), up(CHURN_MIN_FRACTION * window * r), int(s // window)


def churn_windows(records, tl, stage="6"):
    """T8: whether the churn of ``stage`` sent its planned PUTs and DELETEs,
    each separately, overall and in every 600 s window. Counted from the
    ledger: an operation's first attempt (``intent``, kind ``op``, attempt
    1; a retry is not a new intent), once per operation. Time base: the
    intents' ``wall_ms``, written by the load on its own clock, and the
    churn's start on the same clock (the step's ``start_wall_ms``); window
    i is [start + 600 i s, start + 600 (i + 1) s), half-open, i from 0 to
    seconds / 600 - 1, so an intent on a boundary is in the later window
    only and one at or after the last end in none. The overall count is
    the sum of the windows' (the same interval). The planned seconds and
    rate must be the run's configuration's. ``{"established", "reasons",
    ...}``: anything missing is never established."""
    ch = (tl.get(stage) or {}).get("churn")
    plan = tl.get("churn_planned") or {}
    out = {"established": False, "reasons": []}
    if not isinstance(ch, dict):
        out["reasons"].append("the churn's end not recorded")
        return out
    if (_exact(ch.get("planned_seconds")), _exact(ch.get("rate"))) != (_exact(plan.get("seconds")),
                                                                        _exact(plan.get("rate"))):
        out["reasons"].append(f"the churn's plan ({ch.get('planned_seconds')} s at {ch.get('rate')}/s) is not the "
                              f"configuration's ({plan.get('seconds')} s at {plan.get('rate')}/s)")
        return out
    if tl.get("churn_windows_required") and stage == "6" and (
            _exact(plan.get("seconds")), _exact(plan.get("rate"))) != (S_CHURN_PLAN[0], S_CHURN_PLAN[1]):
        out["reasons"].append(f"the configuration's churn ({plan.get('seconds')} s at {plan.get('rate')}/s) is not "
                              f"the plan's ({S_CHURN_PLAN[0]} s at {S_CHURN_PLAN[1]}/s)")
        return out
    floors = churn_window_floors(plan.get("seconds"), plan.get("rate"))
    if floors is None:
        out["reasons"].append("the planned churn is not whole 600 s windows at a positive rate")
        return out
    overall, per, n = floors
    out["floors"] = {"overall": overall, "per_window": per, "windows": n}
    start, end_w, mono = ch.get("start_wall_ms"), ch.get("end_wall_ms"), ch.get("monotonic_s")
    if not all(isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)
               for x in (start, end_w, mono)):
        out["reasons"].append("the churn's start, end or length not recorded")
        return out
    if abs((end_w - start) - mono * 1000) > CHURN_CLOCK_TOLERANCE_MS:
        out["reasons"].append(f"the load's wall clock moved {(end_w - start) - mono * 1000:.0f} ms against its "
                              "monotonic clock during the churn")
        return out
    if records is None:
        out["reasons"].append("the ledger not read")
        return out
    win = CHURN_WINDOW_S * 1000
    counts = {"PUT": [0] * n, "DELETE": [0] * n}
    outside = {"PUT": 0, "DELETE": 0}
    # Per window, the PUT operations never acknowledged (in any attempt):
    # at the minimum live set each is one iteration without a DELETE, so a
    # DELETE shortfall they account for is the product's, recorded as such
    # (it never makes the churn established).
    # (Only the op_ids of the stage's first PUT attempts are kept, L-T5.)
    puts = {r.get("op_id") for r in ledger_mod.of_type(records, "intent") if r.get("stage") == stage
            and r.get("kind") == "op" and r.get("attempt") == 1 and r.get("op") == "PUT"}
    acked = {r.get("op_id") for r in ledger_mod.of_type(records, "outcome")
             if r.get("result") == "ack" and r.get("op_id") in puts}
    del puts
    put_not_acked = [0] * n
    seen = set()
    for r in ledger_mod.of_type(records, "intent"):
        if r.get("stage") != stage or r.get("kind") != "op" or r.get("attempt") != 1 \
                or r.get("op") not in counts or r.get("op_id") in seen:
            continue
        seen.add(r.get("op_id"))
        t = r.get("wall_ms")
        if not isinstance(t, int) or isinstance(t, bool):
            out["reasons"].append(f"an intent without its time (op {r.get('op_id')})")
            return out
        i = (t - start) // win
        if 0 <= i < n:
            counts[r["op"]][int(i)] += 1
            if r["op"] == "PUT" and r.get("op_id") not in acked:
                put_not_acked[int(i)] += 1
        else:
            outside[r["op"]] += 1
    for op in ("PUT", "DELETE"):
        total = sum(counts[op])
        out[op.lower()] = {"total": total, "windows": counts[op], "outside": outside[op]}
        if total < overall:
            out["reasons"].append(f"{total} {op} intents, {overall} needed")
        short = [i for i, c in enumerate(counts[op]) if c < per]
        if short:
            out["reasons"].append(f"{op} intents below {per} in windows {short} "
                                  f"({', '.join(str(counts[op][i]) for i in short)})")
    out["put_not_acknowledged"] = put_not_acked
    out["delete_shortfall_from_unacknowledged_puts"] = [
        i for i, c in enumerate(counts["DELETE"]) if c < per <= c + put_not_acked[i]]
    out["delete_skipped_by_the_load"] = ch.get("delete_skipped")
    out["established"] = not out["reasons"]
    return out


def churn_not_established(records, tl):
    """C3b's and C4's T8 condition on a timeline the driver marked
    ``churn_windows_required`` (recomputed from the ledger, never taken
    from the record); None on an unmarked one."""
    if not tl.get("churn_windows_required"):
        return None
    w = churn_windows(records, tl, "6")
    return None if w["established"] else "the churn was not established: " + "; ".join(w["reasons"])


def churn_not_done(tl):
    """Why stage 6's churn cannot be shown to have run its planned
    schedule, or None. On a timeline the driver marked
    ``churn_end_recorded``, only a churn whose end the load reported as
    ``schedule-done`` (``driver.churn_end``: done) counts; a missing or
    unknown end never does. An unmarked timeline (the 0.2.0 driver's) is
    judged by ``completed`` alone, as before."""
    if not tl.get("churn_end_recorded"):
        return None
    ch = (tl.get("6") or {}).get("churn")
    if not isinstance(ch, dict):
        return "the churn's end not recorded"
    if not ch.get("done"):
        return f"the churn ended {ch.get('end_reason') or 'unknown'}, not its planned schedule" + (
            f" ({ch.get('iterations')} iterations, {ch.get('min_iterations')} needed)"
            if ch.get("end_reason") == "schedule-done" else "")
    # The floor recomputed from the plan's seconds and rate, not taken from
    # the record.
    it, need = ch.get("iterations"), churn_floor(ch.get("planned_seconds"), ch.get("rate"))
    if need is None:
        return "the churn's planned seconds or rate not recorded"
    # The churn's own record against the run's configuration.
    plan = tl.get("churn_planned") or {}
    if churn_floor(plan.get("seconds"), plan.get("rate")) is None:
        return "the run's planned churn not recorded"
    if (_exact(ch.get("planned_seconds")), _exact(ch.get("rate"))) != (_exact(plan["seconds"]),
                                                                        _exact(plan["rate"])):
        return (f"the churn's plan ({ch.get('planned_seconds')} s at {ch.get('rate')}/s) is not the run's "
                f"({plan['seconds']} s at {plan['rate']}/s)")
    if not isinstance(it, int) or isinstance(it, bool) or it < need:
        return f"the churn made {it} iterations, {need} needed"
    return None


def c3b(samples, records, tl, v, gateways=("gateway0",)):
    """C3b; on a timeline marked ``churn_windows_required`` (T8), the PUTs'
    acknowledged share is judged on the PUTs actually sent whether or not
    the churn was established: a share that fails is Failed; a share that
    holds on a churn not established is Inconclusive (never Passed)."""
    res = _c3b(samples, records, tl, v, gateways)
    est = churn_not_established(records, tl)
    if est:
        res["evidence"]["churn_established"] = False
        if res["outcome"] == PASSED:
            res["outcome"] = INCONCLUSIVE
            res["reasons"].append(est)
        elif res["outcome"] == FAILED:
            res["reasons"].append("(" + est + ")")
    return res


def _c3b(samples, records, tl, v, gateways):
    s6 = tl.get("6")
    if not s6:
        return verdict("C3b", NOT_RUN)
    # T8's timeline: stage 6 ran its schedule (``schedule_completed``) even if
    # it was not established (``completed`` false); c3b decides that apart.
    ran = s6.get("schedule_completed") if tl.get("churn_windows_required") else s6.get("completed")
    if not ran:
        return verdict("C3b", INCONCLUSIVE, ["stage 6 did not run its full time"])
    if churn_not_done(tl):
        return verdict("C3b", INCONCLUSIVE, [churn_not_done(tl)])
    w = _admission_window(samples, s6["start_ms"], s6["end_ms"], v, gateways)
    if w is None:
        return verdict("C3b", INCONCLUSIVE, ["stage 6 not sampled"])
    puts = _attempts(records, "6", "op", "PUT") + _attempts(records, "6", "retry", "PUT")
    if not puts:
        return verdict("C3b", INCONCLUSIVE, ["no PUT in stage 6"])
    ops = _attempts(records, "6", "op", "PUT")
    acked = sum(1 for r in ops if r == "ack")
    open_ = sum(1 for r in ops if r == "no-outcome")
    refused = sum(1 for r in puts if r == "refused")
    reasons = []
    if acked < v["c3b_ack_fraction"] * len(ops):
        if acked + open_ >= v["c3b_ack_fraction"] * len(ops) and not refused:
            # Met or not depending on attempts without an outcome.
            return verdict("C3b", INCONCLUSIVE, [f"{open_} PUTs without an outcome decide the fraction"],
                           puts=len(ops), acked=acked)
        reasons.append(f"{acked} of {len(ops)} PUTs acknowledged")
    if refused:
        reasons.append(f"{refused} PUT attempts refused")
    for g, pts in w.items():
        if any(x > 1 for _, x in pts):
            reasons.append(f"{g} above warning in stage 6")
    return verdict("C3b", FAILED if reasons else PASSED, reasons, puts=len(ops), acked=acked)


def c4(samples, records, tl, v, nodes, gateways=("gateway0",)):
    s6 = tl.get("6")
    if not s6:
        return verdict("C4", NOT_RUN)
    if not s6.get("completed"):
        return verdict("C4", INCONCLUSIVE, ["stage 6 did not run its full time"])
    if churn_not_done(tl):
        return verdict("C4", INCONCLUSIVE, [churn_not_done(tl)])
    if churn_not_established(records, tl):
        return verdict("C4", INCONCLUSIVE, [churn_not_established(records, tl)])
    t1 = s6["end_ms"]
    t0 = t1 - v["c4_window_s"] * 1000
    iv = v["interval_s"] * 1000
    reasons, ev = [], {}
    a = limits_basis(v)
    for n in nodes:
        for key in ("arca_node_reclaim_retained_bytes", 'arca_node_capacity_bytes{kind="allocated"}'):
            pts = series(samples, n, key, t0, t1)
            if not covered(pts, t0, t1, iv, v["max_gap_factor"]):
                return verdict("C4", INCONCLUSIVE, [f"{n}: {key} not sampled over the window"])
            sl = slope_per_hour(pts)
            rng = max(x for _, x in pts) - min(x for _, x in pts)
            ev[f"{n} {key}"] = {"slope_per_hour": sl, "range": rng}
            if sl is None or sl > v["c4_slope_fraction_per_hour"] * a:
                reasons.append(f"{n}: {key} slope {sl} per hour")
            if rng > v["c4_range_fraction"] * a:
                reasons.append(f"{n}: {key} range {rng}")
    w = _admission_window(samples, t0, t1, v, gateways)
    if w is None:
        return verdict("C4", INCONCLUSIVE, ["admission not sampled over the window"], **ev)
    for g, pts in w.items():
        if any(x >= 3 for _, x in pts):
            reasons.append(f"{g} write rejected in the window")
    return verdict("C4", FAILED if reasons else PASSED, reasons, **ev)


def c5(tl):
    s7 = tl.get("7")
    if not s7:
        return verdict("C5", NOT_RUN)
    vr, mf, sc = s7.get("verify"), s7.get("manifest_findings"), s7.get("scrub_findings")
    if vr is None:
        return verdict("C5", INCONCLUSIVE, ["the verification did not run"])
    if vr.get("violations"):
        return verdict("C5", FAILED, [f"{len(vr['violations'])} keys differ from every candidate"],
                       violations=vr["violations"][:20])
    if mf is not None and mf > 0:
        return verdict("C5", FAILED, [f"manifest findings {mf}, scrub findings {sc}"])
    held = s7.get("scrub_held")
    if tl.get("campaign") in AMENDED:
        return _c5_campaign(s7, vr, mf, sc, held)
    if sc is not None and sc > 0 and isinstance(held, dict):
        # 0.2.0 binary: the scrub classifies each shard itself (records kept
        # for reclaim are not findings), so every finding fails, settled or
        # not; no count-based excuse.
        return verdict("C5", FAILED, [f"manifest findings {mf}, scrub findings {sc}"],
                       scrub_by_class=s7.get("scrub_by_class"), scrub_held=held)
    if sc is not None and sc > 0:
        # A binary before 0.2.0 (no per-shard classes printed): the rule of
        # plan v3, kept only to judge such timelines as they were judged.
        by = s7.get("scrub_by_class")
        # Plan v3: a scrub read before the background passes settled lists
        # the records retained for reclaim as unexpected shards (class 4):
        # those alone, no more of them than the records pending reclaim just
        # before the scrub, are Inconclusive there; any other class, or more
        # unexpected shards, fails. Settled (or a timeline without the settle
        # step), every finding fails.
        pend = s7.get("pending_before_scrub")
        if "settled_ms" in s7 and s7["settled_ms"] is None and isinstance(by, list) and len(by) == 8 \
                and sum(by) == sc and sum(by) == by[4] and isinstance(pend, (int, float)) and by[4] <= pend:
            return verdict("C5", INCONCLUSIVE, [f"{sc} unexpected shards, at most the {pend:.0f} records pending "
                                                "reclaim, the scrub read before the background passes settled"],
                           scrub_by_class=by, pending_before_scrub=pend)
        return verdict("C5", FAILED, [f"manifest findings {mf}, scrub findings {sc}"], scrub_by_class=by,
                       pending_before_scrub=pend)
    if not vr.get("complete") or mf is None or sc is None:
        return verdict("C5", INCONCLUSIVE, ["the verification, the manifests or the scrub incomplete"])
    if isinstance(held, dict) and held.get("unclassified", 0) > 0:
        return verdict("C5", INCONCLUSIVE, [f"{held['unclassified']} shards not classified by the scrub"],
                       scrub_held=held)
    return verdict("C5", PASSED, [], keys=vr["keys"], unknown_resolved=vr.get("unknown_resolved"),
                   **({"scrub_held": held} if held is not None else {}))


def _c5_campaign(s7, vr, mf, sc, held):
    """C5's scrub part in the 0.2.0 campaign (0.2.0 plan §4.1): the scrub
    classifies each shard; ``retained`` and ``in_flight`` shards are not
    findings, every finding (an orphan's unexpected shard, any damage,
    damaged retained or in-flight records under their damage class) fails,
    settled or not, also when another group's scrub reported errors; scrub
    errors (``unclassified`` shards among them), a group without a result,
    a group whose result printed no classes (not a 0.2.0 binary), shards
    still in flight, or more retained shards than records pending reclaim
    before the scrub leave C5 Inconclusive, never Passed. v3's count rule
    does not apply."""
    by = s7.get("scrub_by_class")
    found = sum(by) if isinstance(by, list) else sc
    ev = {"scrub_by_class": by, "scrub_held": held, "scrub_errors": s7.get("scrub_errors"),
          "scrub_unread_groups": s7.get("scrub_unread_groups")}
    if found is not None and found > 0:
        return verdict("C5", FAILED, [f"manifest findings {mf}, scrub findings {found}"], **ev)
    if not vr.get("complete") or mf is None or sc is None:
        return verdict("C5", INCONCLUSIVE, ["the verification, the manifests or the scrub incomplete"], **ev)
    if not isinstance(held, dict) or s7.get("scrub_groups_without_classes") != []:
        return verdict("C5", INCONCLUSIVE, ["the scrub of a group printed no per-shard classes (0.2.0 plan "
                                            "§4.1)"], **ev)
    if held.get("unclassified", 0) > 0:
        return verdict("C5", INCONCLUSIVE, [f"{held['unclassified']} shards not classified by the scrub"], **ev)
    # Nothing is written, moved or collected after stage 6 and the settle
    # wait: a shard still in flight is an operation the scrub could not
    # judge to its end, so it cannot count for a clean pass.
    if held.get("in_flight", 0) > 0:
        return verdict("C5", INCONCLUSIVE, [f"{held['in_flight']} shards still in flight at the scrub"], **ev)
    # A record kept for reclaim is one the nodes count as pending: more
    # retained shards than records pending just before the scrub (or that
    # count unknown) is not accounted for by the retention.
    pend = s7.get("pending_before_scrub")
    if held.get("retained", 0) > 0 and not (isinstance(pend, (int, float)) and held["retained"] <= pend):
        return verdict("C5", INCONCLUSIVE, [f"{held['retained']} retained shards, {pend} records pending reclaim "
                                            "before the scrub"], pending_before_scrub=pend, **ev)
    return verdict("C5", PASSED, [], keys=vr["keys"], unknown_resolved=vr.get("unknown_resolved"), **ev)


CRITERIA_STAGE = {"C1a": "4", "C1b": "4", "C2": "5", "C3a": "5", "C3b": "6", "C4": "6", "C5": "7"}


def _run_span(tl):
    """[first start, last end] of the stages with load (3 to 7) that ran."""
    ts = [tl[s] for s in ("3", "4", "5", "6", "7") if s in tl and "start_ms" in tl[s]]
    if not ts:
        return None
    return ts[0]["start_ms"], max(t.get("end_ms", t["start_ms"]) for t in ts)


# The longest gap between the baseline probe's GETs (from its start to its
# end) that still shows it kept, in intervals (review of #88).
PROBE_MAX_GAP_INTERVALS = 2


def baseline_probe_lost(tl):
    """Why the baseline probe (plan §6.2, required from its start in stage 3
    to the load's end) cannot be shown kept, or None. Kept: the load's
    final status says it ended at stop-probe or the load's end. A probe
    that failed, stopped the run, fired its rule or was not read is not.
    Nor is one whose ticks (its start, each GET answered, its end; the
    load's ``max_gap_s``, on its monotonic clock) were ever further apart
    than ``PROBE_MAX_GAP_INTERVALS`` intervals (a probe that hung and
    recovered). A timeline without the mark (a
    driver before this record) is not judged by it."""
    if not tl.get("baseline_probe_recorded") or not (tl.get("3") or {}).get("baseline_probe_started"):
        return None
    obs = (tl.get("baseline_probe") or {}).get("observed")
    if not isinstance(obs, dict):
        return "the baseline probe's state not read"
    if obs.get("state") != "ended":
        return f"the baseline probe {obs.get('state')} in stage {obs.get('ended_stage')}" + (
            f": {obs['error']}" if obs.get("error") else "")
    iv, gap = obs.get("interval"), obs.get("max_gap_s")
    if not all(isinstance(x, (int, float)) and not isinstance(x, bool) for x in (iv, gap)):
        return "the baseline probe's interval or longest gap not recorded"
    if gap > PROBE_MAX_GAP_INTERVALS * iv:
        return f"the baseline probe's GETs had a gap of {gap:.1f} s (interval {iv} s)"
    return None


def binary_unverified(tl):
    """The third campaign: why the binary the services ran, or the binary
    file at the run's end, cannot be shown to be the approved one, or None.
    Evidence the driver records (``binary_exe`` at stage 3's start,
    ``binary_end``); missing, unread or different is never Passed (or
    Complete). Other timelines: None."""
    if tl.get("campaign") not in AMENDED[1:] or "3" not in tl:
        return None
    want = (tl.get("binary") or {}).get("sha256")
    exe, end = tl.get("binary_exe"), tl.get("binary_end")
    expected = tl.get("binary_exe_expected") or {}
    if not isinstance(exe, dict) or not exe or "error" in exe:
        return "the services' binaries not read"
    ours, other = list(expected.get("arca-lake") or []), expected.get("other")
    if not ours or other is None:
        return "the services expected not recorded"
    unknown = sorted(n for n in ours + list(other or []) if not exe.get(n))
    if unknown:
        return f"services' binaries not read: {unknown}"
    bad = sorted(n for n, h in exe.items() if n in ours and h != want)
    if bad:
        return f"services not running the approved binary: {bad}"
    if not isinstance(end, dict) or end.get("sha256") != want:
        return f"the binary file at the run's end is not the approved one: {end!r}"
    return None


def judge(samples, records, tl, stop=None, values=None, nodes=("node0", "node1", "node2", "node3"),
          gateways=("gateway0",), cfg=None, smoke=None):
    """Every criterion and the run's outcome (see the module's order).
    ``cfg`` and ``smoke`` (the smoke loads' ledgers): read only for a
    refusal-first stage 4, whose C1a and C1b use the cohort accounting."""
    if tl.get("kind") == "cap":
        # CAP1 (r110-next-plan.md §15 "CAP1") is never judged for R-110.
        raise ValueError("a CAP run is never judged against C1 to C5 (cap.judge_cap)")
    v = dict(VALUES, **(values or {}))
    limits_basis(v)
    if refusal_first(tl):
        c1 = [ticks_sent(c1a_refusal_first(samples, records, tl, v, nodes, cfg, smoke), tl),
              c1b_refusal_first(samples, records, tl, v, nodes, cfg, smoke)]
    else:
        c1 = [c1a(samples, records, tl, v, nodes), c1b(samples, records, tl, v, nodes)]
    res = c1 + [c2(samples, records, tl, v, nodes),
                c3a(samples, records, tl, v, gateways), c3b(samples, records, tl, v, gateways),
                c4(samples, records, tl, v, nodes, gateways), c5(tl)]
    forbidden, unwatched = [], []
    watch = [("controller", "arca_controller_gc_skipped_referenced_total")] + \
            [(n, "arca_node_reclaim_damaged") for n in nodes]
    # 0.2.0 plan §4.2: a cluster 0.2.0 initialised is strict from its first
    # write (ADR-0037): no node takes a write without proof of its cluster,
    # and every node is strict over the run's stages with load.
    strict = [(n, "arca_node_write_ownership_strict") for n in nodes] if tl.get("campaign") in AMENDED else []
    if strict:
        watch += [(n, "arca_node_writes_unproven_total") for n in nodes]
    span = _run_span(tl)
    for target, k in watch + strict:
        pts = series(samples, target, k)
        if (target, k) in strict:
            if span and any(x != 1 for t, x in pts if span[0] <= t <= span[1]):
                forbidden.append(f"{target} {k} not 1")
        elif any(x > 0 for _, x in pts):
            forbidden.append(f"{target} {k}")
        # A protection counter not sampled over the run cannot show it held.
        if span and not covered([p for p in pts if span[0] <= p[0] <= span[1]], span[0], span[1],
                                v["interval_s"] * 1000, v["max_gap_factor"]):
            unwatched.append(f"{target} {k}")
    cls = common.reason_class(stop["reason"]) if stop else None
    if stop and cls != "integrity":
        stop_stage = stop.get("stage")
        for r in res:
            st = CRITERIA_STAGE[r["criterion"]]
            if r["outcome"] in (PASSED, FAILED):
                continue
            if stop_stage is not None and int(st) > int(stop_stage):
                r["outcome"] = NOT_RUN
                r["reasons"].append(f"stopped in stage {stop_stage}: {stop['reason']}")
            elif r["outcome"] != NOT_RUN:
                r["outcome"] = INCONCLUSIVE
                r["reasons"].append(f"stopped: {stop['reason']}")
    probe_lost = baseline_probe_lost(tl)
    # The third campaign's S run is judged with T8's churn windows only: a
    # timeline without them is never Passed.
    unwindowed = tl.get("campaign") in AMENDED[1:] and tl.get("kind") == "s" and not tl.get("churn_windows_required")
    if cls == "integrity" or forbidden or any(r["outcome"] == FAILED and r["criterion"] == "C5" for r in res):
        overall = FAILED
    elif any(r["outcome"] == FAILED for r in res):
        overall = FAILED
    elif all(r["outcome"] == PASSED for r in res) and not stop and not unwatched and not probe_lost:
        # A stop that is not an integrity one (plan §8: a stop by the
        # watchdog, the guard or a limit, a lost monitor) makes the run
        # Inconclusive even when every criterion was met before it.
        overall = PASSED
    elif all(r["outcome"] == NOT_RUN for r in res):
        overall = NOT_RUN
    else:
        overall = INCONCLUSIVE
    if overall == PASSED and unwindowed:
        overall = INCONCLUSIVE
    bin_bad = binary_unverified(tl)
    if overall == PASSED and bin_bad:
        overall = INCONCLUSIVE
    return {"outcome": overall, "plan_version": PLAN_VERSION, "campaign": tl.get("campaign"), "criteria": res,
            "stop": stop, "forbidden": forbidden, "baseline_probe_lost": probe_lost,
            **({"churn_windows_not_required": True} if unwindowed else {}),
            **({"binary_unverified": bin_bad} if bin_bad else {}),
            "protections_not_sampled": unwatched, "values": v}


# -- the pre-measurement M (r110-next-plan.md §6) ------------------------------

M_COMPLETE, M_INCOMPLETE = "Complete", "Incomplete"
# A rehearsal of M's stages (r110-next-plan.md §15 "Rehearsal of M's stages"):
# measured as M is, never judged: its outcome is never Complete.
REHEARSAL = "Rehearsal (not judged)"
# M3's processes (their per-process samples, ``proc-<name>``), the host's
# memory (``host``), M7's FoundationDB directories, M1's and M2's node
# gauges.
M_PROCESSES = ("fdb", "controller", "gateway0", "load", "sampler")
M_FDB_TARGETS = ("fdb-data", "fdb-trace")
M1_KEYS = ('arca_node_capacity_bytes{kind="live"}', 'arca_node_capacity_bytes{kind="available"}',
           'arca_node_capacity_bytes{kind="allocated"}', "arca_node_live_bytes")
# M2: the records each node holds (§6.1: node0/node1 against node2/node3),
# the index's live entries. The product exports the gauge only with its
# kind (crates/cli/src/main.rs: live, dead_tracked, tombstone_history,
# quarantined); the family is sampled whole, so the other kinds are in the
# evidence too. The rehearsal r110-rh-m-20261202T161703Z found the
# unlabelled name never sampled (M2 missing at every point).
M2_KEYS = ('arca_node_index_entries{kind="live"}',)
M_POINTS = ("0", "1", "2")
# §12.1: M1's check of C2's unit, within 1 %.
SHARD_CHECK_TOLERANCE = fractions.Fraction(1, 100)


def _family(samples, target, family, t0, t1):
    """``[(wall_ms, {key: value})]`` of ``target``'s read samples in
    [t0, t1] that carry any series of ``family`` (labels included)."""
    out = []
    for s in samples:
        if s.get("status") not in ("ok", "partial") or s.get("target") != target:
            continue
        t = s["ended_wall_ms"]
        if t0 <= t <= t1:
            got = {k: x["value"] for k, x in s["values"].items() if k == family or k.startswith(family + "{")}
            if got:
                out.append((t, got))
    return out


def shard_check(samples, records, tl, v, nodes):
    """§12.1: the live gauges' increase summed over the nodes from M's
    empty point to its 10^4 point, per object acknowledged in between,
    against ``shard_bytes_per_object`` (within 1 %). Recorded, not part of
    Complete: a difference goes back to the maintainer."""
    pts = {p.get("label"): p for p in tl.get("m_points") or []}
    if "0" not in pts or "1" not in pts:
        return {"measured": None, "reason": "points not recorded"}
    iv = v["interval_s"] * 1000
    key = 'arca_node_capacity_bytes{kind="live"}'
    inc = 0
    for n in nodes:
        a = at_or_before(series(samples, n, key), pts["0"]["ms"], iv)
        b = at_or_before(series(samples, n, key), pts["1"]["ms"], iv)
        if a is None or b is None:
            return {"measured": None, "reason": f"{n}: live bytes not sampled at both points"}
        inc += b - a
    acked = len(ledger_mod.acknowledged(records, "PUT", stage="3"))
    if not acked:
        return {"measured": None, "reason": "no acknowledged PUT"}
    want = v["shard_bytes_per_object"]
    got = fractions.Fraction(int(inc)) / acked
    return {"measured": float(got), "expected": want, "objects": acked,
            "within_1pct": abs(got - want) <= SHARD_CHECK_TOLERANCE * want}


def judge_m(samples, records, tl, stop=None, values=None, nodes=("node0", "node1", "node2", "node3"),
            gateways=("gateway0",), targets=()):
    """M's outcome (§6.3): ``Complete`` only when every measurement M1 to M9
    was made, the run was not stopped, nothing was found, and the evidence
    is complete; ``Not run`` when no stage with load started; otherwise
    ``Incomplete`` with the missing values listed. Never ``Passed``: M is not
    judged against C1 to C5. Missing samples or ledger are never taken as
    measured."""
    v = dict(VALUES, **(values or {}))
    limits_basis(v)
    iv, gap = v["interval_s"] * 1000, v["max_gap_factor"]
    have_samples, have_records = samples is not None, records is not None
    samples, records = samples or [], records or []
    span = _run_span(tl)
    m = {}

    def covered_target(t, t0, t1):
        pts = [(x["ended_wall_ms"], 0) for x in samples if x.get("target") == t
               and x.get("status") in ("ok", "partial") and x.get("values") and t0 <= x["ended_wall_ms"] <= t1]
        return covered(pts, t0, t1, iv, gap)

    def over_span(names, label):
        if span is None:
            return [f"{label}: the run's stages with load not recorded"]
        return [f"{t} not sampled over the run" for t in names if t not in targets or not covered_target(t, *span)]

    pts = tl.get("m_points") or []
    for name, keys in (("M1", M1_KEYS), ("M2", M2_KEYS)):
        r = []
        if tuple(p.get("label") for p in pts) != M_POINTS:
            r.append("the measuring points 0, 1, 2 not all recorded")
        else:
            for p in pts:
                for n in nodes:
                    r += [f"{n} {k} at point {p['label']}" for k in keys
                          if at_or_before(series(samples, n, k), p["ms"], iv) is None]
        m[name] = {"measured": not r, "missing": r[:20]}
    m["M1"]["shard_bytes"] = shard_check(samples, records, tl, v, nodes)
    r = over_span(["host"] + [f"proc-{p}" for p in M_PROCESSES + tuple(nodes)], "M3")
    vm = (tl.get("7") or {}).get("verify_ms")
    if not (isinstance(vm, list) and len(vm) == 2 and "proc-load" in targets and covered_target("proc-load", *vm)):
        r.append("the load's memory not sampled over its verification")
    m["M3"] = {"measured": not r, "missing": r}
    r = []
    for op, stages_, kind in (("PUT", ("3", "4"), "op"), ("DELETE", ("5", "6"), "op"), ("GET", ("7",), "verify")):
        got = [x for st in stages_ for x in _attempts(records, st, kind, op) if x != "no-outcome"]
        if not got:
            r.append(f"no {op} answered in stages {', '.join(stages_)}")
    ch = (tl.get("6") or {}).get("churn")
    if not (isinstance(ch, dict) and ch.get("done")):
        r.append("the churn did not run its planned schedule")
    m["M4"] = {"measured": not r and have_records, "missing": r + ([] if have_records else ["the ledger not read"])}
    # From the bulk deletes' end (stage 5) to the quiet point after the
    # churn's deletes (stage 6): the reclaim of all 10^4.
    t_d, t_q = (tl.get("5") or {}).get("deletes_done_ms"), (tl.get("6") or {}).get("quiet_ms")
    r = []
    if t_d is None or t_q is None:
        r.append("the deletes' chain not over")
    else:
        if not covered(series(samples, "controller", "arca_controller_reclaimed_total", t_d, t_q), t_d, t_q, iv, gap):
            r.append("arca_controller_reclaimed_total not sampled over the chain")
        if not _family(samples, "controller", "arca_controller_pass_last_seconds", t_d, t_q):
            r.append("arca_controller_pass_last_seconds not sampled over the chain")
    m["M5"] = {"measured": not r, "missing": r}
    s7 = tl.get("7") or {}
    r = [f"{k} not timed" for k in ("manifests_s", "scrub_s") if not isinstance(s7.get(k), (int, float))]
    if s7.get("manifest_findings") is None:
        r.append("the manifests not read")
    if s7.get("scrub_findings") is None:
        r.append("the scrub incomplete (errors or a group unread)")
    m["M6"] = {"measured": not r, "missing": r, "manifests_s": s7.get("manifests_s"), "scrub_s": s7.get("scrub_s")}
    r = over_span(list(M_FDB_TARGETS), "M7")
    m["M7"] = {"measured": not r, "missing": r}
    r = over_span([f"{n}-dir" for n in nodes], "M8")
    m["M8"] = {"measured": not r, "missing": r}
    m9 = tl.get("m9") or {}
    r = [k for k in ("ledger_bytes_per_attempt", "samples_bytes_per_round") if m9.get(k) is None]
    if not m9.get("manifest_complete"):
        r.append("the evidence collection not complete")
    m["M9"] = {"measured": not r, "missing": r}
    if not have_samples:
        for k in m:
            m[k]["measured"] = False
            m[k]["missing"].append("the samples not read")
    findings = []
    watch = [("controller", "arca_controller_gc_skipped_referenced_total")] + \
        [(n, k) for n in nodes for k in ("arca_node_reclaim_damaged", "arca_node_writes_unproven_total")]
    findings += [f"{t} {k}" for t, k in watch if any(x > 0 for _, x in series(samples, t, k))]
    if span:
        findings += [f"{n} arca_node_write_ownership_strict not 1" for n in nodes
                     if any(x != 1 for t, x in series(samples, n, "arca_node_write_ownership_strict")
                            if span[0] <= t <= span[1])]
    vr = s7.get("verify") or {}
    if vr.get("violations"):
        findings.append(f"{len(vr['violations'])} keys differ from every candidate")
    by = s7.get("scrub_by_class")
    if (isinstance(by, list) and sum(by)) or (s7.get("manifest_findings") or 0) > 0:
        findings.append(f"manifest findings {s7.get('manifest_findings')}, scrub findings {by}")
    if stop and common.reason_class(stop.get("reason")) == "integrity":
        findings.append(f"an integrity stop: {stop.get('reason')}")
    missing = [f"{k}: {'; '.join(x['missing'][:5])}" for k, x in m.items() if not x["measured"]]
    if binary_unverified(tl):
        missing.append(f"binary: {binary_unverified(tl)}")
    if span is None and not findings:
        # No stage with load started (a stop before any load, the sampler's
        # targets unread among them). A finding (an integrity stop, a
        # protection counter seen before any load) is never Not run.
        outcome = NOT_RUN
    elif stop or missing or findings:
        outcome = M_INCOMPLETE
    else:
        outcome = M_COMPLETE
    rehearsal = tl.get("kind") == "rehearsal" or bool(tl.get("rehearsal"))
    if rehearsal:
        # What M's judgement would say stays in the measurements, missing
        # and findings; the outcome never reads as an M's.
        outcome = REHEARSAL
    return {"outcome": outcome, "kind": "rehearsal" if rehearsal else "m", "campaign": tl.get("campaign"),
            "measurements": m,
            "missing": missing + ([f"stopped: {stop.get('reason')}"] if stop else []), "findings": findings,
            "stop": stop, "values": v, "never_passed": "M is not judged against C1 to C5 (§6.3)"}
