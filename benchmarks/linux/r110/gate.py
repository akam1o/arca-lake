"""The gate after M and CAP1 (docs/verification/r110-next-plan.md §6.4;
§15 "CAP1" and its review): all 15 conditions, computed from M's evidence,
CAP1's evidence and S1's configuration, as one record.

Rules fixed before CAP1 runs (this file is pinned by the tools' sha256):

- ``R_b``, S's values and condition 5 (C2's unit) stay M's.
- Every resource and time condition (6 FoundationDB, 7 test directories,
  8 free floors, 9 the roots, 10 memory, 11 stage times and S's total,
  12 stage 7, 15 the churn with the reclaim under it, and the attempts,
  PUT bytes and evidence size) takes the **larger** of CAP1's
  measurement at S's scale and M's extrapolation, against the plan's
  limits, unchanged.
- 11, 13, 14 / C1b take the reclaim from CAP1 with the one cohort-drain
  model (``cap.gate``); 11's stage 5 from M's extrapolation uses CAP1's
  P2 rate (reading A), which only makes the check stricter (both must
  pass).
- Anything unknown is not met. The record's verdict is ``MET`` only when
  every row passes. This use of CAP1's data is for the gate only: S's
  results never take it.

The record names M's and CAP1's ``result.json`` sha256 and S1's
configuration sha256; S1's approval names the record's sha256 and CAP1's
``result.json`` sha256 (``campaign.check_gate``).
"""

import hashlib
import json
import math
import os
import sys

from . import budget, campaign as c3, cap, common, judge

GIB = 1 << 30
PASS, FAIL, UNKNOWN = "PASS", "FAIL", "NOT EVALUABLE"
MET, NOT_MET = "MET", "NOT MET"
S_HOURS = 15
TRANSITIONS_S = 3000  # M's extrapolation: the stages' transitions (§6.4)
# Memory of the processes no target samples (the guards, the sentinel,
# sshd; tens of MB), added to condition 10's value.
UNSAMPLED_ALLOWANCE = 256 << 20


def _sha_file(p):
    with open(p, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def manifest_bytes(d):
    """The sizes the run's collection recorded (``private/manifest.json``,
    the host's files as saved; fixed at the collection, so that a file
    added to the directory later, such as a later report, never changes
    them): ``(logs, run, all)`` bytes, or ``(None,) * 3`` when the manifest
    is missing, not complete, or lacks a size."""
    try:
        man = common.read_json(os.path.join(d, "private", "manifest.json"))
    except (OSError, ValueError):
        return None, None, None
    files = man.get("files") if isinstance(man, dict) else None
    if not man.get("complete") or not isinstance(files, list) or not files \
            or any(not isinstance(f, dict) or not isinstance(f.get("size"), int) for f in files):
        return None, None, None
    size = lambda pre: sum(f["size"] for f in files if f["path"].startswith(pre))  # noqa: E731
    return size("run/logs/"), size("run/"), size("")


class Run:
    """One run's saved evidence (``evidence/<run ID>``)."""

    def __init__(self, d):
        self.dir = d
        saved = common.read_json(os.path.join(d, "config.json"))
        self.cfg = saved["config"]
        self.tl = common.read_json(os.path.join(d, "timeline.json"))
        self.samples = common.read_json(os.path.join(d, "samples.json"))
        self.records = common.read_json(os.path.join(d, "ledger.json"))
        self.result = common.read_json(os.path.join(d, "result.json"))
        self.result_sha256 = _sha_file(os.path.join(d, "result.json"))
        self.run_id = self.cfg["run_id"]
        p = os.path.join(os.path.dirname(d), f"{self.run_id}.preflight.json")
        self.preflight = common.read_json(p) if os.path.exists(p) else None
        # The host's logs and run files (logs, samples, ledger: the test
        # directories' 2 GiB row) as the collection recorded them; on the
        # operator's machine each is kept twice (its saved copy, and the
        # driver's samples and ledger), so twice the collection's total.
        self.logs_bytes, self.run_bytes, total = manifest_bytes(d)
        self.operator_bytes = None if total is None else 2 * total
        self.ix = cap.Index(self.samples)

    def span_h(self):
        t = self.tl
        return (t["7"]["end_ms"] - t["1"]["start_ms"]) / 3.6e6

    def peak(self, target, key):
        return max((v for _, v in self.ix.series(target, key)), default=None)

    def rate(self, stage, op, kind="op"):
        xs = [r["wall_ms"] for r in self.records if r.get("type") == "intent" and str(r.get("stage")) == stage
              and r.get("op") == op and r.get("kind") == kind]
        if len(xs) < 2 or max(xs) == min(xs):
            return None
        return len(xs) / ((max(xs) - min(xs)) / 1000)

    def intents(self, op=None):
        return sum(1 for r in self.records if r.get("type") == "intent" and (op is None or r.get("op") == op))


def row(n, condition, result, value=None, limit=None, formula=None, **inputs):
    return {"n": n, "condition": condition, "result": result, "value": value, "limit": limit, "formula": formula,
            "inputs": inputs}


def _ok(cond):
    return UNKNOWN if cond is None else PASS if cond else FAIL


def _max(*xs):
    """The larger of the known values; None if any is unknown (never the
    smaller by default)."""
    return None if any(x is None for x in xs) else max(xs)


def evaluate(m_dir, cap_dir, s1_cfg_path):
    """The record of the gate (rows, inputs and verdict)."""
    with open(s1_cfg_path, "rb") as f:
        s1_raw = f.read()
    return evaluate_cfg(m_dir, cap_dir, json.loads(s1_raw), hashlib.sha256(s1_raw).hexdigest())


def evaluate_cfg(m_dir, cap_dir, s1, s1_sha256):
    """``evaluate`` of S1's configuration as read (``s1``) with its file's
    sha256: also the claim's recomputation (``campaign.check_gate``)."""
    m, k = Run(m_dir), Run(cap_dir)
    ss, sr = s1["settings"], s1["stop_rules"]
    # S's limits: the campaign's, or the configuration's where tighter.
    lim = {x: min(v, s1["limits"].get(x, v)) for x, v in budget.CEILINGS[c3.ceilings_name(s1["run_id"])].items()}
    rows = []

    # 1-5: M's (R_b, S's values, C2's unit).
    mres = m.result
    meas = mres.get("measurements") or {}
    ok1 = mres.get("outcome") == c3.COMPLETE and mres.get("kind") == "m" and bool(meas) \
        and all(x.get("measured") for x in meas.values())
    rows.append(row("1", "M Complete, M1 to M9 measured", _ok(ok1), value=mres.get("outcome"),
                    m_result_sha256=m.result_sha256))
    try:
        d = c3.derive_r_b(m.cfg, m.tl, m.samples, mres)
        r_b, why = d["r_b"], None
    except c3.Underived as e:
        d, r_b, why = None, None, str(e)
    except ValueError as e:
        d, r_b, why = "outside", None, str(e)
    rows.append(row("2", "R_b derived (campaign.derive_r_b)", _ok(d is not None and why is None or d == "outside"),
                    value=r_b, reason=why))
    rows.append(row("3", "R_b in its band", _ok(None if d is None else r_b is not None
                                               and c3.R_B_BAND[0] <= r_b <= c3.R_B_BAND[1]),
                    value=r_b, limit=list(c3.R_B_BAND)))
    sv = None
    if r_b is not None and rows[-1]["result"] == PASS:
        try:
            sv = c3.s_values(r_b)
        except ValueError:
            # Outside the band or above a ceiling: no S values (row 3 says
            # why; every later row is not evaluable).
            sv = None
    ok4 = None if sv is None else all(ss.get(x) == sv[x] for x in c3.S_FRACTIONS)
    rows.append(row("4", "S's values by their formula, within their ceilings, S1's configuration's",
                    _ok(ok4), value={x: ss.get(x) for x in c3.S_FRACTIONS}, limit=sv))
    sb = (meas.get("M1") or {}).get("shard_bytes") or {}
    rows.append(row("5", "C2's unit within 1 % (M1)", _ok(sb.get("within_1pct")), value=sb.get("measured"),
                    limit=sb.get("expected")))
    if sv is None:
        return _record(m, k, s1_sha256, s1, rows + [row(x, "needs S's values", UNKNOWN) for x in
                                                 ("6", "7", "8", "9", "10", "11", "12", "13", "14", "15",
                                                  "B1", "B2", "B3", "CAP1")])
    L0, D1, S4, L1 = sv["l0"], sv["d1"], sv["stage4_max_new"], sv["l1"]
    churn_n = ss["churn_seconds"] * ss["churn_rate"]
    st5_del = S4 + (L0 - L1 - D1)
    ver = L1 + D1 + st5_del + churn_n
    distinct = L0 + 1 + S4 + churn_n
    att_m = 1020 + L0 + 2 + D1 + S4 + 3600 + st5_del + 360 + 2 * churn_n + S_HOURS * 3600 // 5 + ver
    puts_m = L0 + 1 + S4 + churn_n + 3600 + 360 + 1020
    m_h, k_h = m.span_h(), k.span_h()
    to15 = lambda x, h: None if x is None else x * S_HOURS / h  # noqa: E731

    # CAP1's own validity and its reclaim conditions (one model).
    rep = cap.analyse(k.samples, k.records, k.tl, k.cfg,
                      tuple(f"node{i}" for i in range(k.cfg["settings"]["nodes"])))
    cg = cap.gate(rep, k.tl, k.cfg)
    kres = k.result
    valid = kres.get("outcome") == c3.COMPLETE and kres.get("kind") == c3.CAP and kres.get("judged") is False \
        and all(rep[p]["evaluable"] for p in cap.PHASES)
    rows.append(row("CAP1", "CAP1 Complete (a valid measurement), every phase evaluable", _ok(valid),
                    value=kres.get("outcome"), cap_result_sha256=k.result_sha256,
                    problems={p: rep[p]["problems"] for p in cap.PHASES}))

    # 6: the private FoundationDB at S (data and traces to 15 h), x 1.5.
    md, mt = m.peak("fdb-data", "allocated_bytes"), m.peak("fdb-trace", "allocated_bytes")
    kd, kt = k.peak("fdb-data", "allocated_bytes"), k.peak("fdb-trace", "allocated_bytes")
    m_fdb = None if md is None or mt is None else md * distinct / (c3.M_MAX_OBJECTS) + to15(mt, m_h)
    k_fdb = None if kd is None or kt is None else kd + to15(kt, k_h)
    fdb = _max(m_fdb, k_fdb)
    fdb15 = None if fdb is None else math.ceil(1.5 * fdb)
    rows.append(row("6", "the private FoundationDB x 1.5 within 6 GiB and S1's cap", _ok(
        None if fdb15 is None else fdb15 <= c3.FDB_DIR_CAP_MAX and fdb15 <= sr["fdb_dir_cap_bytes"]),
        value=fdb15, limit=min(c3.FDB_DIR_CAP_MAX, sr["fdb_dir_cap_bytes"]),
        formula="ceil(1.5 x max(M: data x distinct keys / 20,000 + traces to 15 h; CAP1: data + traces to 15 h))",
        m_extrapolation=m_fdb, cap1_measured=k_fdb))

    # 7 and B3: the test directories and the evidence (logs, samples, ledger).
    m9 = m.tl.get("m9") or {}
    m_ev = None if None in (m9.get("ledger_bytes_per_attempt"), m9.get("samples_bytes_per_round"),
                            m.logs_bytes, m9.get("attempts")) else (
        m9["ledger_bytes_per_attempt"] * att_m + m9["samples_bytes_per_round"] * S_HOURS * 3600 / 15
        + m.logs_bytes * max(S_HOURS / m_h, att_m / m9["attempts"]))
    k_ev = to15(k.run_bytes, k_h)
    ev = _max(m_ev, k_ev)
    nodes_k = [f"node{i}-dir" for i in range(k.cfg["settings"]["nodes"])]
    # CAP1's directories at their largest: every sampler round that read
    # them all (a round missing one is left out, never read as 0).
    peak_dirs = None
    for t, _ in k.ix.rows("controller"):
        vals = [k.ix.before(x, "allocated_bytes", t, 30_000) for x in nodes_k + ["fdb-data", "fdb-trace"]]
        if all(v is not None for v in vals):
            peak_dirs = max(peak_dirs or 0, sum(vals))
    use = None if None in (peak_dirs, fdb, ev) else max(
        peak_dirs + ev, ss["nodes"] * ss["allotment_bytes"] + fdb + ev)
    form = None if fdb15 is None else ss["nodes"] * ss["allotment_bytes"] + fdb15 + c3.TEST_DIR_EXTRA
    rows.append(row("7", "the test directories: the plan's rows within 12 GiB, the projected use within S1's cap",
                    _ok(None if None in (form, use) else form <= 12 * GIB and use <= sr["max_test_dir_bytes"]),
                    value={"rows": form, "projected_use": use}, limit={"rows": 12 * GIB,
                                                                       "s1_cap": sr["max_test_dir_bytes"]},
                    formula="rows: nodes x allotment + #6 + 2 GiB; use: max(CAP1's peak directories, the nodes at "
                            "their allotments + #6's base) + the evidence (B3)", cap1_peak_dirs=peak_dirs))
    rows.append(row("B3", "the evidence (ledger, samples, logs) within the 2 GiB row", _ok(
        None if ev is None else ev <= c3.TEST_DIR_EXTRA), value=ev, limit=c3.TEST_DIR_EXTRA,
        formula="max(M: per attempt and per round to S, logs by time or attempts; CAP1's run files as its "
                "collection recorded them, to 15 h)",
        m_extrapolation=m_ev, cap1_measured=k_ev))

    # 8, 9: the floors, from both preflights (the smaller free space).
    roles = s1["host_roles"]
    pre = [p for p in (m.preflight, k.preflight) if p]
    if len(pre) < 2:
        rows.append(row("8", "free floors (both preflights)", UNKNOWN, reason="a preflight record missing"))
        rows.append(row("9", "the roots of HOST_A and HOST_B", UNKNOWN, reason="a preflight record missing"))
    else:
        hb = [p["checks"].get(f"host {roles['HOST_B']}") or {} for p in pre]
        free = None if any(x.get("free_data") is None for x in hb) else min(x["free_data"] for x in hb)
        total = hb[0].get("total_data")
        need = None if total is None else sr["max_test_dir_bytes"] + max(c3.FREE_FLOOR_GIB * GIB,
                                                                          total * c3.FREE_FLOOR_PCT / 100)
        ls = [(p["checks"].get("local_space") or {}).get("evidence") or {} for p in pre]
        lfree = None if any(x.get("free") is None for x in ls) else min(x["free"] for x in ls)
        lfloor = None if any(x.get("floor") is None for x in ls) else max(x["floor"] for x in ls)
        left = None if None in (lfree, lfloor, ev, k.operator_bytes) else lfree - k.operator_bytes - 2 * ev
        ok8 = None if None in (free, need, left) else free >= need and left >= max(
            lfloor, c3.EVIDENCE_MIN_FREE_GIB * GIB)
        rows.append(row("8", "free floors: HOST_B's data mount and the operator's evidence root", _ok(ok8),
                        value={"host_b_free": free, "evidence_left": left},
                        limit={"host_b_need": need, "evidence_floor": None if lfloor is None else max(
                            lfloor, c3.EVIDENCE_MIN_FREE_GIB * GIB)},
                        formula="HOST_B: S1's test-directory cap + max(10 GiB, 20 %); operator: free less CAP1's "
                                "evidence (twice its collection) and S's (twice B3) at least its floor and 20 GiB"))
        pct = {}
        for h in (roles["HOST_A"], roles["HOST_B"]):
            vals = [p["checks"].get(f"host {h}") or {} for p in pre]
            pct[h] = None if any(v.get("free_root") is None or not v.get("total_root") for v in vals) else min(
                100 * v["free_root"] / v["total_root"] for v in vals)
        rows.append(row("9", "the roots of HOST_A and HOST_B at least 10 % free", _ok(
            None if None in pct.values() else all(v >= c3.ROOT_PREFLIGHT_PCT for v in pct.values())), value=pct,
            limit=c3.ROOT_PREFLIGHT_PCT))

    # 10: memory at R_b against HOST_B's available memory less 2 GiB.
    def rss(run, p):
        return run.peak(f"proc-{p}", "rss_bytes")
    # M's nodes as R_b's derivation read them, each scaled by R_b over the
    # busiest node's records at M's 2 x 10^4 point.
    nodes_m = sorted(d["nodes"]) if isinstance(d, dict) else [f"node{i}" for i in range(m.cfg["settings"]["nodes"])]
    busiest = max((d["nodes"][n]["2"]["records"] for n in nodes_m), default=None) if isinstance(d, dict) else None
    parts = {p: rss(m, p) for p in nodes_m + ["load", "controller", "gateway0", "fdb", "sampler"]}
    m_mem = None if None in parts.values() or not busiest else (
        sum(parts[n] for n in nodes_m) * r_b / busiest
        + parts["load"] * att_m / max(1, m.intents())
        + (parts["controller"] + parts["gateway0"]) * sv["max_live"] / c3.M_MAX_LIVE
        + GIB + parts["fdb"] + parts["sampler"])
    kparts = [rss(k, p) for p in [f"node{i}" for i in range(k.cfg["settings"]["nodes"])]
              + ["load", "controller", "gateway0", "fdb", "sampler"]]
    k_mem = None if None in kparts else sum(kparts)
    # The processes not sampled (the guards, the sentinel, sshd: tens of MB)
    # as a fixed allowance on top.
    mem = None if None in (m_mem, k_mem) else max(m_mem, k_mem) + UNSAMPLED_ALLOWANCE
    avail = [run.ix.series("host", "mem_available_bytes")[:1] for run in (m, k)]
    avail = [a[0][1] for a in avail if a] + [((p["checks"].get(f"host {roles['HOST_B']}") or {}).get(
        "mem_available")) for p in pre]
    limit10 = None if len(avail) < 4 or None in avail else min(avail) - 2 * GIB
    rows.append(row("10", "memory at R_b within HOST_B's available memory less 2 GiB", _ok(
        None if None in (mem, limit10) else mem <= limit10), value=mem, limit=limit10,
        formula="max(M: each process linear from zero by its driver, FoundationDB with its 1 GiB cache; CAP1: the "
                "sum of the processes' peaks) + 256 MiB for the processes not sampled (the guards, the sentinel, "
                "sshd)", m_extrapolation=m_mem, cap1_measured=k_mem, unsampled_allowance=UNSAMPLED_ALLOWANCE))

    # 11, 12: the stages' times.
    r3, rd, rg = m.rate("3", "PUT"), m.rate("5", "DELETE"), m.rate("7", "GET", "verify")
    m6 = meas.get("M6") or {}
    scrub = None if None in (m6.get("manifests_s"), m6.get("scrub_s")) else (
        (m6["manifests_s"] + m6["scrub_s"]) * r_b / c3.M_MAX_OBJECTS)
    p2 = rep["P2"]
    t_m = None
    if None not in (r3, rd, rg, scrub) and p2.get("evaluable"):
        st5_reclaim = p2["first_reclaim_after_first_delete_s"] + 3 * st5_del / p2["drain_rate_records_per_s"]
        t_m = {"1": c3.STAGE_MAX_S["1"], "2": (m.tl["2"]["end_ms"] - m.tl["2"]["start_ms"]) / 1000,
               "3": L0 / r3 + 180, "4": D1 / rd + S4 / 10 + 3600,
               "5": max(st5_reclaim, st5_del / rd + 1500) + cap.STAGE5_TAIL_S,
               "6": ss["churn_seconds"] + 120, "7": 1500 + ver / rg + scrub + 60}
    add = cap.RECLAIM_INTERVAL_S + judge.VALUES["interval_s"]
    t_k = None
    if all((k.tl.get(s) or {}).get("end_ms") is not None for s in "1234567"):
        t_k = {s: (k.tl[s]["end_ms"] - k.tl[s]["start_ms"]) / 1000 + (add if s in "45" else 0) for s in "1234567"}
    mx = {s: min(v, (s1.get("stage_max_s") or {}).get(s, v)) for s, v in c3.STAGE_MAX_S.items()}
    stages = None if t_m is None or t_k is None else {s: max(t_m[s], t_k[s]) for s in "1234567"}
    total = None if stages is None else max(sum(t_m.values()) + TRANSITIONS_S, k_h * 3600 + 2 * add)
    reclaim11 = (cg.get("11") or {}).get("result")
    ok11 = None if stages is None or reclaim11 not in (PASS, FAIL) else (
        all(stages[s] <= mx[s] for s in stages) and total <= S_HOURS * 3600 and reclaim11 == PASS)
    rows.append(row("11", "S within 15 h; each stage within its maximum; stage 5 by the cohort-drain model", _ok(ok11),
                    value={"stages_s": stages, "total_s": total}, limit={"stages_s": mx, "total_s": S_HOURS * 3600},
                    formula="each stage max(M at M4's rates with CAP1's P2 rate for stage 5 (reading A), CAP1 as "
                            "run + 75 s for stages 4 and 5); total max(M's sum + 3,000 s, CAP1's run + 150 s); and "
                            "cap.gate's 11",
                    m_extrapolation=t_m, cap1_measured=t_k, cap_gate_11=cg.get("11")))
    rows.append(row("12", "stage 7 within 240 min", _ok(None if stages is None else stages["7"] <= 240 * 60),
                    value=None if stages is None else stages["7"], limit=240 * 60))
    for n, cond in (("13", "D1's records reclaimed within 1,200 s (CAP1 P1)"),
                    ("14", "C1b's 3,000 s from D1's last acknowledgement (CAP1 P1)")):
        rows.append(row(n, cond, (cg.get(n) or {}).get("result", UNKNOWN), value=cg.get(n)))
    # 15: the churn, M's (M4) and CAP1's at S's length with the reclaim under it.
    m_churn = (meas.get("M4") or {}).get("measured") and ((m.tl.get("6") or {}).get("churn") or {}).get("done")
    k_churn = (cg.get("churn") or {}).get("result")
    rows.append(row("15", "the churn 5 + 5/s sustained (M4 and CAP1's 5,400 s, the reclaim keeping pace)",
                    UNKNOWN if k_churn not in (PASS, FAIL) or m_churn is None else
                    PASS if (k_churn == PASS and m_churn) else FAIL, value={"m": m_churn, "cap1": cg.get("churn")}))

    # B1, B2: the attempts and the PUT bytes.
    att = _max(att_m, k.intents())
    rows.append(row("B1", "attempts within S's limit", _ok(att <= lim.get("max_attempts", 0)), value=att,
                    limit=lim.get("max_attempts"), m_extrapolation=att_m, cap1_measured=k.intents()))
    pb = _max(puts_m * ss["object_size"], k.intents("PUT") * ss["object_size"])
    rows.append(row("B2", "PUT bytes within S's limit", _ok(pb <= lim.get("max_body_bytes", 0)), value=pb,
                    limit=lim.get("max_body_bytes"), m_extrapolation=puts_m * ss["object_size"],
                    cap1_measured=k.intents("PUT") * ss["object_size"]))
    return _record(m, k, s1_sha256, s1, rows)


def _record(m, k, s1_sha256, s1, rows):
    order = [str(i) for i in range(1, 16)] + ["B1", "B2", "B3", "CAP1"]
    rows = sorted(rows, key=lambda r: order.index(r["n"]))
    return {"gate": "after M and CAP1 (r110-next-plan.md §6.4, §15 \"CAP1\")", "campaign": c3.CAMPAIGN,
            "m_run_id": m.run_id, "m_result_sha256": m.result_sha256,
            "cap_run_id": k.run_id, "cap_result_sha256": k.result_sha256,
            "s1_run_id": s1["run_id"], "s1_config_sha256": s1_sha256,
            "rows": rows, "verdict": MET if all(r["result"] == PASS for r in rows) and len(rows) == len(order)
            else NOT_MET,
            "note": "CAP1's data is used for this gate only, never for S's results"}


def write(record, path):
    """The record, canonical JSON; returns its sha256 (S1's approval names it)."""
    raw = (json.dumps(record, indent=1, sort_keys=True, default=str) + "\n").encode()
    with open(path, "xb") as f:
        f.write(raw)
    return hashlib.sha256(raw).hexdigest()


def main(argv=None):
    """``<M evidence dir> <CAP1 evidence dir> <S1 configuration> <record path>``
    (offline; the record is never overwritten)."""
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 4:
        print("usage: python3 -I -m r110.gate <M evidence> <CAP1 evidence> <S1 configuration> <record>",
              file=sys.stderr)
        return 2
    out = os.path.realpath(argv[3])
    for d in argv[:2]:
        if os.path.commonpath([out, os.path.realpath(d)]) == os.path.realpath(d):
            print(f"the record is stored outside both evidence directories, not in {d}", file=sys.stderr)
            return 2
    rec = evaluate(*argv[:3])
    sha = write(rec, argv[3])
    print(json.dumps({"verdict": rec["verdict"], "record": argv[3], "sha256": sha,
                      "rows": {r["n"]: r["result"] for r in rec["rows"]}}, indent=1))
    return 0 if rec["verdict"] == MET else 1


if __name__ == "__main__":
    sys.exit(main())
