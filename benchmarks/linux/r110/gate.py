"""The gate after M and CAP2 (docs/verification/r110-next-plan.md §6.4;
§15 "CAP1", and §15 "after CAP1: corrected rules"): all 15 conditions,
computed from M's evidence, CAP2's evidence and S1's configuration, as one
record.

Rules fixed before CAP2 runs (this file is pinned by the tools' sha256):

- ``R_b``, S's values and condition 5 (C2's unit) stay M's.
- Every resource and time condition (6 FoundationDB, 7 test directories,
  10 memory, 11 stage times and S's total, 12 stage 7, 15 the churn with
  the reclaim under it, and the attempts, PUT bytes and evidence size)
  takes the **larger** of CAP2's measurement at S's scale and M's
  extrapolation, against the plan's limits, unchanged. 9 (the roots of
  HOST_A and HOST_B, the same two machines in both runs) takes the smaller
  free share of both preflights.
- 8, the free floors: every free space only against the floor of its own
  machine and file system at the time read (``floors``): each past run's
  fitness on its own machines, and S1's headroom only where S1 writes
  (HOST_C as the operator, HOST_B's data mount), never on a machine S1 does
  not write. A preflight record without the machine and file system of a
  value takes its labels from the capacity identity mapping, which the
  record names by sha256; a value with neither is not known.
- 11, 13, 14 / C1b take the reclaim from CAP2 with the one cohort-drain
  model (``cap.gate``); 11's stage 5 from M's extrapolation uses CAP2's
  P2 rate (reading A), which only makes the check stricter (both must
  pass).
- Anything unknown is not met. The record's verdict is ``MET`` only when
  every row passes. This use of CAP2's data is for the gate only: S's
  results never take it. CAP1's evidence is never an input.

The record names M's and CAP2's ``result.json`` sha256, S1's configuration
sha256 and the capacity identity mapping's; S1's approval names the
record's sha256 and CAP2's ``result.json`` sha256 (``campaign.check_gate``).

r110-c4 (§15 "2026-12-10, a new campaign r110-c4: CAP up to twice and S1,
M2's values inherited"): the same rows and rules, with r110-c3's M2 as M,
only as pinned (``campaign.INHERITED_M``: its run ID, its result and the
digest of its files as read here; anything else is refused), and the
campaign's own Complete CAP1 or CAP2 as the CAP.

r110-l (r110-l-plan.md §5): the check before LCAP1 (``evaluate_pre``, the
command ``before-lcap1``) from LM's evidence alone, and the gate after
LCAP1 (``evaluate_l``; the command as S's, with LM, LCAP1 and L1), their
rules below; ``evaluate_cfg`` refuses r110-l.
"""

import bisect
import hashlib
import json
import math
import os
import re
import sys

from . import accounting, budget, campaign as c3, cap, common, judge, ledger as ledger_mod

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


def manifest_bytes(d, raw=None):
    """The sizes the run's collection recorded (``private/manifest.json``,
    or its bytes ``raw`` as read; the host's files as saved; fixed at the
    collection, so that a file added to the directory later, such as a
    later report, never changes them): ``(logs, run, all)`` bytes, or
    ``(None,) * 3`` when the manifest is missing, not complete, or lacks a
    size."""
    try:
        man = json.loads(raw) if raw is not None else common.read_json(os.path.join(d, "private", "manifest.json"))
    except (OSError, ValueError):
        return None, None, None
    files = man.get("files") if isinstance(man, dict) else None
    if not man.get("complete") or not isinstance(files, list) or not files \
            or any(not isinstance(f, dict) or not isinstance(f.get("size"), int) for f in files):
        return None, None, None
    size = lambda pre: sum(f["size"] for f in files if f["path"].startswith(pre))  # noqa: E731
    return size("run/logs/"), size("run/"), size("")


def log_sizes(raw):
    """Row C's sizes from the collection's manifest (its bytes as read; as
    ``manifest_bytes``, None when it is not complete or lacks a size): the
    largest log and the logs' total but the FoundationDB's traces
    (``fdb/l/``), the largest trace file and the traces' total, and every
    file's total; None too when a size is not a count of bytes."""
    if manifest_bytes(None, raw)[0] is None:
        return None
    files = json.loads(raw)["files"]
    if any(_bytes(f["size"]) is None for f in files):
        return None
    trace = [f["size"] for f in files if f["path"].startswith("fdb/l/")]
    logs = [f["size"] for f in files if f.get("class") == "log" and not f["path"].startswith("fdb/l/")]
    return {"largest": max(logs, default=0), "logs": sum(logs), "trace_largest": max(trace, default=0),
            "traces": sum(trace), "all": sum(f["size"] for f in files)}


class Run:
    """One run's saved evidence (``evidence/<run ID>``)."""

    def __init__(self, d):
        self.dir = d
        # Each file read once, its sha256 taken from the bytes used
        # (``digest``: the inherited M's pin, campaign.INHERITED_M).
        self.digests = {}
        saved = self._load("config.json")
        self.cfg = saved["config"]
        self.tl = self._load("timeline.json")
        self.samples = self._load("samples.json")
        # Read a piece at a time, kept as ``ledger.Records`` (L-T5).
        self.records = self._load_ledger("ledger.json")
        self.result = self._load("result.json")
        self.result_sha256 = self.digests["result.json"]
        # r110-c6's CAP re-judged (campaign.REJUDGED_FILE): its result, which
        # names the original's sha256 (the ledger's last verdict line names it).
        again = self._load(c3.REJUDGED_FILE, missing=True)
        if again is not None:
            if c3.campaign_of(self.cfg["run_id"]) != c3.CAMPAIGN6 or c3.kind(self.cfg["run_id"]) != c3.CAP \
                    or (again.get("rejudged") or {}).get("from_result_sha256") != self.result_sha256:
                raise ValueError(f"{c3.REJUDGED_FILE}: not a re-judgment of this run's result.json")
            self.result, self.result_sha256 = again, self.digests[c3.REJUDGED_FILE]
        self.run_id = self.cfg["run_id"]
        pf = c3.PREFLIGHT_FILE.format(run_id=self.run_id)
        self.preflight = self._load(pf, os.path.join(os.path.dirname(d), pf), missing=True)
        self.preflight_sha256 = self.digests.get(pf)
        # The host's logs and run files (logs, samples, ledger: the test
        # directories' 2 GiB row) as the collection recorded them; on the
        # operator's machine each is kept twice (its saved copy, and the
        # driver's samples and ledger), so twice the collection's total.
        man = self._load("private/manifest.json", missing=True, parse=False)
        self.logs_bytes, self.run_bytes, total = manifest_bytes(d, man) if man is not None else (None, None, None)
        self.operator_bytes = None if total is None else 2 * total
        self.log_sizes = log_sizes(man) if man is not None else None
        self.ix = cap.Index(self.samples)

    def _load(self, name, path=None, missing=False, parse=True):
        """The file's JSON (its bytes: ``parse`` false), its sha256 kept in
        ``digests``; None for a missing one when ``missing``."""
        try:
            with open(path or os.path.join(self.dir, name), "rb") as f:
                raw = f.read()
        except FileNotFoundError:
            if missing:
                return None
            raise
        self.digests[name] = hashlib.sha256(raw).hexdigest()
        return json.loads(raw) if parse else raw

    def _load_ledger(self, name):
        """``ledger.Records`` of a saved ledger.json, its sha256 kept in
        ``digests`` as ``_load``'s, from the same bytes."""
        h = hashlib.sha256()
        recs = ledger_mod.read_json_array(os.path.join(self.dir, name), h)
        self.digests[name] = h.hexdigest()
        return recs

    def digest(self):
        """``campaign.inherited_digest`` of the files as read here."""
        names = list(c3.INHERITED_FILES) + [c3.PREFLIGHT_FILE.format(run_id=self.run_id)]
        if any(n not in self.digests for n in names):
            return None
        return c3.inherited_digest({n: self.digests[n] for n in names})

    def span_h(self):
        t = self.tl
        return (t["7"]["end_ms"] - t["1"]["start_ms"]) / 3.6e6

    def peak(self, target, key):
        return max((v for _, v in self.ix.series(target, key)), default=None)

    def rate(self, stage, op, kind="op"):
        xs = [r["wall_ms"] for r in ledger_mod.of_type(self.records, "intent") if str(r.get("stage")) == stage
              and r.get("op") == op and r.get("kind") == kind]
        if len(xs) < 2 or max(xs) == min(xs):
            return None
        return len(xs) / ((max(xs) - min(xs)) / 1000)

    def intents(self, op=None):
        if op is None:
            return ledger_mod.count(self.records, "intent")
        return sum(1 for r in ledger_mod.of_type(self.records, "intent") if r.get("op") == op)


def row(n, condition, result, value=None, limit=None, formula=None, **inputs):
    return {"n": n, "condition": condition, "result": result, "value": value, "limit": limit, "formula": formula,
            "inputs": inputs}


def _ok(cond):
    return UNKNOWN if cond is None else PASS if cond else FAIL


def _max(*xs):
    """The larger of the known values; None if any is unknown (never the
    smaller by default)."""
    return None if any(x is None for x in xs) else max(xs)


# -- 8: the free floors, each on its own machine and file system ----------------
#
# §15 "after CAP1: corrected rules" (fix B). A free space is only ever
# compared with the floor of the file system it was read on, at the time it
# was read. Three things apart:
# - a past run's fitness (M, CAP2): its own preflight's readings, less what
#   the run itself wrote afterwards (its evidence on the operator, twice its
#   collection), against their own floors; HOST_B's data mount against the
#   run's own test-directory cap above its floor;
# - S1's headroom: only on the machines S1 writes (the operator HOST_C, and
#   HOST_B's data mount), from CAP2's preflight (the latest reading there),
#   less what CAP2 added after it (its evidence; its run directories, kept
#   unless shown removed) and what S1 will add (its evidence, twice B3; its
#   test-directory cap); never on a machine S1 does not write;
# - S1's own preflight reads the live space again (not the gate's).
# A file system is a machine (``machine_id``) and a device: the same path on
# two machines is two file systems, two paths on one device one (its free
# counted once, what is added to it summed). A preflight record without
# these fields takes its labels from the capacity identity mapping (a
# reviewable file the record names by sha256); a value without an identity,
# a contradiction, or a value not a whole number of bytes is not known.

IDENTITY_KIND = "r110-c3 capacity identity"
NOT_RECORDED = "not recorded"


def load_identity(path, raw=None):
    """The capacity identity mapping at ``path`` (or its bytes ``raw``, as
    already read and hashed: never read again): ``(mapping, sha256)``, or
    ``(None, None)`` when it cannot be read or is malformed. Its shape:
    ``{"kind": IDENTITY_KIND, "record": <the §15 record>, "runs": {<run ID>:
    {"preflight_sha256": ..., "readings": {"local_space.<name>": {"host",
    "filesystem", "purpose", "source"}}}}}``: labels only, never a value."""
    try:
        if raw is None:
            with open(path, "rb") as f:
                raw = f.read()
        x = json.loads(raw)
    except (OSError, ValueError, TypeError):
        return None, None
    ok = isinstance(x, dict) and x.get("kind") == IDENTITY_KIND and isinstance(x.get("record"), str) \
        and x["record"].strip() and isinstance(x.get("runs"), dict)
    for r in (x.get("runs") or {}).values() if ok else ():
        ok = ok and isinstance(r, dict) and re.fullmatch(r"[0-9a-f]{64}", str(r.get("preflight_sha256", ""))) \
            and isinstance(r.get("readings"), dict) and all(
                isinstance(e, dict) and set(e) == {"host", "filesystem", "purpose", "source"}
                and all(isinstance(v, str) and v.strip() for v in e.values()) for e in r["readings"].values())
    return (x, hashlib.sha256(raw).hexdigest()) if ok else (None, None)


def _bytes(v):
    """A count of bytes (an int, not a bool, not negative), else None."""
    return v if type(v) is int and v >= 0 else None


def _recorded(x):
    """Whether a reading carries its own identity (a preflight of the tools
    after fix B)."""
    return isinstance(x.get("machine_id"), str) and bool(x["machine_id"]) and _bytes(x.get("device")) is not None \
        and isinstance(x.get("mount"), str)


def operator_readings(run, identity, own_only=False):
    """The run's operator readings (its preflight's ``local_space``):
    ``[{name, run, host, machine_id, filesystem, path, at, purpose, free,
    floor, total, fs}]`` (``fs``: the file system's key), or a reason
    string when one is not known."""
    pre = run.preflight
    if not isinstance(pre, dict):
        return f"{run.run_id}: no preflight record"
    ls = (pre.get("checks") or {}).get("local_space")
    if not isinstance(ls, dict):
        return f"{run.run_id}: the preflight has no operator readings"
    mapped = ((identity or {}).get("runs") or {}).get(run.run_id)
    if mapped is not None and (own_only or mapped.get("preflight_sha256") != run.preflight_sha256):
        return f"{run.run_id}: the identity mapping names another preflight, or a run that records its own"
    out = []
    for name in ("evidence", "local_dir"):
        x = ls.get(name)
        if not isinstance(x, dict) or None in (_bytes(x.get("free")), _bytes(x.get("floor"))):
            return f"{run.run_id}: local_space.{name} free or floor not a whole number of bytes"
        r = {"name": name, "run": run.run_id, "free": x["free"], "floor": x["floor"], "total": _bytes(x.get("total")),
             "path": x.get("path") or run.cfg.get("evidence_root" if name == "evidence" else "local_dir"),
             "at": x.get("at_ms") or pre.get("at"), "purpose": f"{run.run_id}'s {name.replace('_', ' ')}"}
        if _recorded(x):
            if mapped is not None:
                return f"{run.run_id}: the identity mapping labels a reading that records its own"
            r.update(host={"machine_id": x["machine_id"]}, machine_id=x["machine_id"],
                     filesystem={"device": x["device"], "mount": x["mount"]}, fs=("dev", x["machine_id"], x["device"]))
        elif own_only:
            return f"{run.run_id}: local_space.{name} without its machine and file system"
        else:
            e = ((mapped or {}).get("readings") or {}).get(f"local_space.{name}")
            if e is None:
                return f"{run.run_id}: local_space.{name} has no identity (none recorded, none in the mapping)"
            fs = ("unknown", run.run_id, name) if e["filesystem"] == NOT_RECORDED else ("label", e["host"],
                                                                                         e["filesystem"])
            r.update(host={"label": e["host"]}, machine_id=None, filesystem={"label": e["filesystem"]},
                     purpose=e["purpose"], source=e["source"], fs=fs)
        out.append(r)
    return out


def _by_fs(readings):
    """The readings grouped by file system: ``{fs: {free, floor, total,
    readings}}`` (free: the least read, floor: the largest), or a reason
    string when two readings of one file system contradict (another size)."""
    out = {}
    for r in readings:
        g = out.setdefault(r["fs"], {"free": r["free"], "floor": r["floor"], "total": r["total"], "readings": []})
        if g["total"] != r["total"]:
            return f"{r['path']} and another path on one file system with different sizes: contradictory"
        g["free"], g["floor"] = min(g["free"], r["free"]), max(g["floor"], r["floor"])
        g["readings"].append({k: v for k, v in r.items() if k != "fs"})
    return out


def _data_reading(run, host):
    """HOST_B's data mount at the run's preflight, or a reason string."""
    x = ((run.preflight or {}).get("checks") or {}).get(f"host {host}")
    if not isinstance(x, dict):
        return f"{run.run_id}: no reading of {host}"
    free, total = _bytes(x.get("free_data")), _bytes(x.get("total_data"))
    if None in (free, total) or total == 0:
        return f"{run.run_id}: {host}'s data mount free or size not a whole number of bytes"
    return {"run": run.run_id, "host": {"address": host, "role": "HOST_B", "machine_id": x.get("machine_id")},
            "filesystem": {"device": x.get("data_dev"), "path": x.get("data_path") or run.cfg["remote"]["data_mount"]},
            "path": run.cfg["remote"]["data_mount"], "at": x.get("at_ms") or run.preflight.get("at"),
            "purpose": f"{run.run_id}'s test directories", "free": free, "total": total}


def _guard_floor(total, cfg):
    g = cfg["stop_rules"]["guard"]
    return common.free_floor(total, max(g["min_free_gib"], c3.FREE_FLOOR_GIB), max(g["min_free_pct"], c3.FREE_FLOOR_PCT))


def fitness(run):
    """A past run on its own machines (``run.identity`` set by ``floors``)."""
    rs = operator_readings(run, run.identity, own_only=c3.label(run.run_id) not in ("m1", "m2"))
    if isinstance(rs, str):
        return {"result": UNKNOWN, "reason": rs}
    own = run.operator_bytes
    if own is None:
        return {"result": UNKNOWN, "reason": f"{run.run_id}: its collection's size not known"}
    ev_fs = [r["fs"] for r in rs if r["name"] == "evidence"]
    checks, ok = [], True
    groups = _by_fs(rs)
    if isinstance(groups, str):
        return {"result": UNKNOWN, "reason": groups}
    for fs, g in groups.items():
        # The run's own evidence on the evidence root's file system; where a
        # file system is not recorded, on every one it could be.
        added = own if fs in ev_fs or fs[0] == "unknown" else 0
        left = g["free"] - added
        checks.append({"readings": g["readings"], "free": g["free"], "added_after": {"own_evidence": added},
                       "left": left, "floor": g["floor"], "result": _ok(left >= g["floor"])})
        ok = ok and left >= g["floor"]
    hb = _data_reading(run, run.cfg["host_roles"]["HOST_B"])
    if isinstance(hb, str):
        return {"result": UNKNOWN, "reason": hb, "operator": checks}
    need = run.cfg["stop_rules"]["max_test_dir_bytes"] + _guard_floor(hb["total"], run.cfg)
    hb.update(need=need, result=_ok(hb["free"] >= need))
    ok = ok and hb["free"] >= need
    return {"result": _ok(ok), "operator": checks, "host_b_data": hb}


def _local_dir_read(s1_dir, k_dir, rs):
    """Whether S1's ``local_dir`` is on the file system CAP2's preflight
    read for its own: the same path, or a sibling under the same parent
    (each run creates its own at its start, ``exist_ok=False``, so never the
    same path), CAP2's reading of exactly its path and its mount not that
    path. Why that suffices: the preflight measures the nearest existing
    ancestor of ``local_dir`` (``remote`` ``measured``; the directory itself
    is created after it), and ``fs_identity`` walks that path lexically
    (``abspath``) comparing ``st_dev``: the mount is the parent's or an
    ancestor's file system, which a new directory beside CAP2's lands on.
    The mount is lexical like these paths: never ``realpath`` either side
    alone. Only when CAP2's directory existed at its preflight does the
    mount check matter (a mount, or a symlink to another device, there)."""
    if not (isinstance(s1_dir, str) and isinstance(k_dir, str) and os.path.isabs(s1_dir) and os.path.isabs(k_dir)):
        return False
    s1_dir, k_dir = os.path.normpath(s1_dir), os.path.normpath(k_dir)
    if s1_dir == k_dir:
        return True
    r = next((r for r in rs if r["name"] == "local_dir"), None)
    mount = ((r or {}).get("filesystem") or {}).get("mount")
    return os.path.dirname(s1_dir) == os.path.dirname(k_dir) and r is not None \
        and isinstance(r.get("path"), str) and os.path.normpath(r["path"]) == k_dir \
        and isinstance(mount, str) and os.path.normpath(mount) != k_dir


def headroom(k, s1, ev):
    """S1's headroom from CAP2's preflight, on the machines S1 writes: the
    operator (HOST_C) and HOST_B's data mount."""
    rs = operator_readings(k, None, own_only=True)
    if isinstance(rs, str):
        return {"result": UNKNOWN, "reason": rs}
    roles, kc = k.cfg["host_roles"], k.cfg
    hc = ((k.preflight.get("checks") or {}).get(f"host {roles['HOST_C']}") or {})
    if s1.get("host_roles") != roles or any(s1.get(x) != kc.get(x) for x in ("evidence_root", "attempt_ledger",
                                                                            "load_host")) \
            or not _local_dir_read(s1.get("local_dir"), kc.get("local_dir"), rs) \
            or s1["remote"].get("data_mount") != kc["remote"].get("data_mount"):
        return {"result": UNKNOWN, "reason": "S1 writes elsewhere than CAP2 read (hosts, roles, operator paths, data "
                                             "mount; its local dir neither CAP2's nor a sibling on the file system "
                                             "CAP2 read): its headroom not known from CAP2's preflight"}
    if not isinstance(hc.get("machine_id"), str) or any(r["machine_id"] != hc["machine_id"] for r in rs):
        return {"result": UNKNOWN, "reason": "CAP2's operator readings are not shown to be HOST_C's"}
    if None in (ev, k.operator_bytes):
        return {"result": UNKNOWN, "reason": "CAP2's or S1's evidence size not known"}
    groups = _by_fs(rs)
    if isinstance(groups, str):
        return {"result": UNKNOWN, "reason": groups}
    ev_fs = [r["fs"] for r in rs if r["name"] == "evidence"]
    root = ("dev", hc["machine_id"], hc.get("root_dev"))
    if _bytes(hc.get("root_dev")) is not None and root not in groups:
        # HOST_C's root, apart from the operator's paths: nothing S1 adds; no
        # floor recorded for it, so S1's guard floor (applied below).
        if None in (_bytes(hc.get("free_root")), _bytes(hc.get("total_root"))):
            return {"result": UNKNOWN, "reason": "HOST_C's root not known"}
        groups[root] = {"free": hc["free_root"], "floor": None, "total": hc["total_root"], "readings": [
            {"run": k.run_id, "host": {"machine_id": hc["machine_id"]}, "filesystem": {"device": hc["root_dev"],
                                                                                       "mount": "/"},
             "path": "/", "at": hc.get("at_ms"), "purpose": "HOST_C's root"}]}
    elif _bytes(hc.get("root_dev")) is None:
        return {"result": UNKNOWN, "reason": "HOST_C's root device not recorded"}
    checks, ok = [], True
    for fs, g in groups.items():
        if g["total"] is None:
            return {"result": UNKNOWN, "reason": "an operator file system's size not recorded"}
        ev_here = fs in ev_fs
        # Never below the recorded floor; S1's guard and the evidence root's
        # free space as S1's preflight will ask them.
        bases = {"recorded": g["floor"], "s1_guard": _guard_floor(g["total"], s1),
                 "evidence_root": c3.evidence_min_free(s1.get("run_id")) if ev_here else None}
        floor = max(v for v in bases.values() if v is not None)
        added = {"cap2_evidence": k.operator_bytes if ev_here else 0, "s1_evidence": 2 * math.ceil(ev) if ev_here
                 else 0}
        left = g["free"] - sum(added.values())
        checks.append({"readings": g["readings"], "free": g["free"], "added_after": added, "left": left,
                       "floor": floor, "floor_from": sorted(x for x, v in bases.items() if v == floor),
                       "floor_inputs": bases, "result": _ok(left >= floor)})
        ok = ok and left >= floor
    hb = _data_reading(k, roles["HOST_B"])
    if isinstance(hb, str):
        return {"result": UNKNOWN, "reason": hb, "operator": checks}
    if not isinstance(hb["host"]["machine_id"], str) or _bytes(hb["filesystem"]["device"]) is None \
            or hb["filesystem"]["path"] != kc["remote"]["data_mount"]:
        return {"result": UNKNOWN, "reason": "HOST_B's data mount without its machine and device", "operator": checks}
    dirs = [k.ix.series(x, "allocated_bytes") for x in [f"node{i}-dir" for i in range(kc["settings"]["nodes"])]
            + ["fdb-data", "fdb-trace"]]
    kept = None if any(not x for x in dirs) or k.run_bytes is None else sum(x[-1][1] for x in dirs) + k.run_bytes
    if kept is None or not all(math.isfinite(x[-1][1]) for x in dirs):
        return {"result": UNKNOWN, "reason": "CAP2's run directories not known", "operator": checks}
    need = s1["stop_rules"]["max_test_dir_bytes"] + _guard_floor(hb["total"], s1)
    left = hb["free"] - math.ceil(kept)
    hb.update(added_after={"cap2_run_directories_kept": math.ceil(kept)}, left=left, need=need, result=_ok(left >= need))
    return {"result": _ok(ok and left >= need), "operator": checks, "host_b_data": hb}


def floors(m, k, s1, identity, ev):
    """Row 8's three parts and its result (PASS only when each passes)."""
    m.identity = k.identity = identity
    out = {"m_fitness": fitness(m), "cap_fitness": fitness(k), "s1_headroom": headroom(k, s1, ev)}
    res = [out[x]["result"] for x in out]
    out["result"] = UNKNOWN if UNKNOWN in res else PASS if all(x == PASS for x in res) else FAIL
    return out


def evaluate(m_dir, cap_dir, s1_cfg_path, identity_path):
    """The record of the gate (rows, inputs and verdict)."""
    with open(s1_cfg_path, "rb") as f:
        s1_raw = f.read()
    s1 = json.loads(s1_raw)
    if c3.campaign_of(s1.get("run_id")) == c3.CAMPAIGN_L:
        # r110-l's L1: the gate after LCAP1 (r110-l-plan.md §5).
        return evaluate_l(m_dir, cap_dir, s1, hashlib.sha256(s1_raw).hexdigest(), identity_path)
    return evaluate_cfg(m_dir, cap_dir, s1, hashlib.sha256(s1_raw).hexdigest(), identity_path)


def evaluate_cfg(m_dir, cap_dir, s1, s1_sha256, identity_path, identity_raw=None, cap_run_id=None):
    """``evaluate`` of S1's configuration as read (``s1``) with its file's
    sha256: also the claim's recomputation (``campaign.check_gate``, which
    passes the mapping's bytes it hashed as ``identity_raw`` and the CAP it
    chose as ``cap_run_id``: another run's evidence there is refused)."""
    if c3.campaign_of(s1.get("run_id")) == c3.CAMPAIGN_L:
        # r110-l's gate is ``evaluate_l`` (r110-l-plan.md §5), never S's.
        raise ValueError("r110-l's L1 takes the gate after LCAP1 (gate.evaluate_l), never S's")
    m, k = Run(m_dir), Run(cap_dir)
    if cap_run_id is not None and k.run_id != cap_run_id:
        raise ValueError(f"the CAP's evidence is {k.run_id}'s, not {cap_run_id}'s")
    camp = c3.campaign_of(s1.get("run_id"))
    if camp == c3.CAMPAIGN4:
        # r110-c4 (§15 "2026-12-10, a new campaign r110-c4"): M is r110-c3's
        # M2 as pinned, its files as read here; the CAP the campaign's own.
        pin = c3.INHERITED_M
        if (m.run_id, m.result_sha256, m.digest()) != (pin["run_id"], pin["result_sha256"], pin["manifest_sha256"]):
            raise ValueError(f"M is not {pin['run_id']} as pinned (campaign.INHERITED_M): its run ID, result or "
                             "evidence differs")
        caps = ("cap1", "cap2")
    elif camp in c3.OWN_M:
        # r110-c5 (r110-c5-plan.md), r110-c6 (r110-c6-plan.md): its own M, and
        # its CAP1 or CAP2 run under the cohort accounting revision.
        if c3.label(m.run_id) not in ("m1", "m2") or c3.campaign_of(m.run_id) != camp:
            raise ValueError(f"the gate takes {camp}'s own M ({m.run_id})")
        if c3.campaign_of(k.run_id) == camp and not cap.accounted(k.cfg):
            raise ValueError(f"the gate takes a CAP run under {c3.ACCT_RECORD!r} ({k.run_id})")
        caps = ("cap1", "cap2")
    else:
        if c3.label(m.run_id) not in ("m1", "m2"):
            raise ValueError(f"the gate after M and CAP2 takes an M, CAP2 and S1 ({m.run_id})")
        caps = ("cap2",)
    if c3.label(k.run_id) not in caps or c3.campaign_of(k.run_id) != camp or c3.label(s1.get("run_id")) != "s1":
        raise ValueError(f"the gate after M and CAP2 takes an M, CAP2 and S1 (r110-c4: M2, its own CAP1 or CAP2 and "
                         f"S1; r110-c5, r110-c6: its own M, CAP1 or CAP2 and S1) ({m.run_id}, {k.run_id}, {s1.get('run_id')})")
    identity, identity_sha = load_identity(identity_path, identity_raw)
    ident = {"path": os.path.abspath(identity_path), "sha256": identity_sha}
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
            sv = c3.s_values(r_b, camp)
        except ValueError:
            # Outside the band or above a ceiling: no S values (row 3 says
            # why; every later row is not evaluable).
            sv = None
    # S1's configuration at S's values, and the CAP's at this M's R_b (its
    # values follow from it: ``validate``); a CAP at another scale says
    # nothing of S's.
    cap_r_b = (k.cfg.get("settings") or {}).get("r_b")
    ok4 = None if sv is None else all(ss.get(x) == sv[x] for x in c3.s_fractions(camp)) and cap_r_b == r_b
    rows.append(row("4", "S's values by their formula, within their ceilings, S1's configuration's; the CAP's R_b M's",
                    _ok(ok4), value={x: ss.get(x) for x in c3.s_fractions(camp)}, limit=sv, cap_r_b=cap_r_b))
    sb = (meas.get("M1") or {}).get("shard_bytes") or {}
    rows.append(row("5", "C2's unit within 1 % (M1)", _ok(sb.get("within_1pct")), value=sb.get("measured"),
                    limit=sb.get("expected")))
    if sv is None:
        return _record(m, k, s1_sha256, s1, ident, rows + [row(x, "needs S's values", UNKNOWN) for x in
                                                 ("6", "7", "8", "9", "10", "11", "12", "13", "14", "15",
                                                  "B1", "B2", "B3", "CAP")])
    L0, D1, S4, L1 = sv["l0"], sv["d1"], sv["stage4_max_new"], sv["l1"]
    churn_n = ss["churn_seconds"] * ss["churn_rate"]
    st5_del = S4 + (L0 - L1 - D1)
    ver = L1 + D1 + st5_del + churn_n
    distinct = L0 + 1 + S4 + churn_n
    att_m = 1020 + L0 + 2 + D1 + S4 + 3600 + st5_del + 360 + 2 * churn_n + S_HOURS * 3600 // 5 + ver
    puts_m = L0 + 1 + S4 + churn_n + 3600 + 360 + 1020
    m_h, k_h = m.span_h(), k.span_h()
    to15 = lambda x, h: None if x is None else x * S_HOURS / h  # noqa: E731

    # CAP2's own validity and its reclaim conditions (one model).
    # The cohort accounting revision reads the smoke loads' ledgers too.
    rep = cap.analyse(k.samples, k.records, k.tl, k.cfg,
                      tuple(f"node{i}" for i in range(k.cfg["settings"]["nodes"])),
                      smoke=accounting.read_smoke(k.dir) if cap.accounted(k.cfg) else None)
    cg = cap.gate(rep, k.tl, k.cfg)
    kres = k.result
    valid = kres.get("outcome") == c3.COMPLETE and kres.get("kind") == c3.CAP and kres.get("judged") is False \
        and all(rep[p]["evaluable"] for p in cap.PHASES)
    # A campaign whose CAP runs stage 4 refusal-first (r110-c6): its CAP in
    # that order, and its row 13a (D1's progress inside the refusal) passed.
    order = c3.stage4_order(k.run_id)
    r13a = (cg.get("13a") or {}).get("result")
    if order is not None:
        valid = valid and k.cfg.get("stage4_order") == order and cap.refusal_first(k.tl) and r13a == PASS
    rows.append(row("CAP", "CAP2 Complete (a valid measurement), every phase evaluable"
                    + ("; stage 4 refusal-first, row 13a passed" if order is not None else ""), _ok(valid),
                    value=kres.get("outcome"), cap_result_sha256=k.result_sha256,
                    problems={p: rep[p]["problems"] for p in cap.PHASES},
                    **({"row_13a": cg.get("13a")} if order is not None else {})))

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
        formula="ceil(1.5 x max(M: data x distinct keys / 20,000 + traces to 15 h; CAP2: data + traces to 15 h))",
        m_extrapolation=m_fdb, cap_measured=k_fdb))

    # 7 and B3: the test directories and the evidence (logs, samples, ledger).
    m9 = m.tl.get("m9") or {}
    m_ev = None if None in (m9.get("ledger_bytes_per_attempt"), m9.get("samples_bytes_per_round"),
                            m.logs_bytes, m9.get("attempts")) else (
        m9["ledger_bytes_per_attempt"] * att_m + m9["samples_bytes_per_round"] * S_HOURS * 3600 / 15
        + m.logs_bytes * max(S_HOURS / m_h, att_m / m9["attempts"]))
    k_ev = to15(k.run_bytes, k_h)
    ev = _max(m_ev, k_ev)
    nodes_k = [f"node{i}-dir" for i in range(k.cfg["settings"]["nodes"])]
    # CAP2's directories at their largest: every sampler round that read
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
                    formula="rows: nodes x allotment + #6 + 2 GiB; use: max(CAP2's peak directories, the nodes at "
                            "their allotments + #6's base) + the evidence (B3)", cap_peak_dirs=peak_dirs))
    rows.append(row("B3", "the evidence (ledger, samples, logs) within the 2 GiB row", _ok(
        None if ev is None else ev <= c3.TEST_DIR_EXTRA), value=ev, limit=c3.TEST_DIR_EXTRA,
        formula="max(M: per attempt and per round to S, logs by time or attempts; CAP2's run files as its "
                "collection recorded them, to 15 h)",
        m_extrapolation=m_ev, cap_measured=k_ev))

    # 8: the free floors, each value on its own machine and file system
    # (§15 "after CAP1: corrected rules", fix B); 9: the roots of HOST_A
    # and HOST_B (the same two machines in both preflights).
    roles = s1["host_roles"]
    pre = [p for p in (m.preflight, k.preflight) if p]
    r8 = floors(m, k, s1, identity, ev)
    rows.append(row("8", "free floors: each past run on its own machines, S1's headroom on the machines it writes",
                    r8["result"], value={x: r8[x]["result"] for x in ("m_fitness", "cap_fitness", "s1_headroom")},
                    formula="past runs: each operator file system's free at the run's preflight less the run's own "
                            "evidence (twice its collection) at least its own floor, HOST_B's data mount the run's "
                            "test-directory cap above its floor; S1: CAP2's preflight on HOST_C and HOST_B less what "
                            "CAP2 added after it (its evidence, its run directories) less S1's (its test-directory "
                            "cap; its evidence, twice B3) at least each file system's floor",
                    **{x: r8[x] for x in ("m_fitness", "cap_fitness", "s1_headroom")}))
    if len(pre) < 2:
        rows.append(row("9", "the roots of HOST_A and HOST_B", UNKNOWN, reason="a preflight record missing"))
    else:
        # That HOST_A and HOST_B are the same two machines in M2's preflight
        # and CAP2's is asserted by the plan (§15 "Operator moved to HOST_C":
        # only the operator moved), not proven by M2's records, which carry
        # no machine ID. Where both preflights record one, they must agree;
        # two that differ are a contradiction (not known). CAP2's tools
        # record them: there HOST_A and HOST_B each carry one, and the roles
        # are different machines.
        k_ids = {r: (k.preflight["checks"].get(f"host {roles[r]}") or {}).get("machine_id") for r in sorted(roles)}
        k_known = [x for x in k_ids.values() if isinstance(x, str) and x]
        cap_ok = all(isinstance(k_ids.get(r), str) and k_ids[r] for r in ("HOST_A", "HOST_B")) \
            and len(set(k_known)) == len(k_known)
        pct, same = {}, {}
        for h in (roles["HOST_A"], roles["HOST_B"]):
            vals = [p["checks"].get(f"host {h}") or {} for p in pre]
            ids = {run.run_id: v.get("machine_id") if isinstance(v.get("machine_id"), str) else None
                   for run, v in zip((m, k), vals)}
            known = {x for x in ids.values() if x is not None}
            same[h] = {"machine_ids": ids, "basis": "recorded in both preflights" if None not in ids.values()
                       else "asserted by the plan, not recorded in every preflight"}
            pct[h] = None if len(known) > 1 or any(v.get("free_root") is None or not v.get("total_root")
                                                   for v in vals) else min(
                100 * v["free_root"] / v["total_root"] for v in vals)
            if len(known) > 1:
                same[h]["basis"] = "contradictory: two machine IDs"
        rows.append(row("9", "the roots of HOST_A and HOST_B at least 10 % free", _ok(
            None if None in pct.values() or not cap_ok else all(v >= c3.ROOT_PREFLIGHT_PCT for v in pct.values())),
            value=pct, limit=c3.ROOT_PREFLIGHT_PCT, same_machines=same,
            cap_machines={"machine_ids": k_ids, "result": _ok(cap_ok)}))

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
        formula="max(M: each process linear from zero by its driver, FoundationDB with its 1 GiB cache; CAP2: the "
                "sum of the processes' peaks) + 256 MiB for the processes not sampled (the guards, the sentinel, "
                "sshd)", m_extrapolation=m_mem, cap_measured=k_mem, unsampled_allowance=UNSAMPLED_ALLOWANCE))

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
                    formula="each stage max(M at M4's rates with CAP2's P2 rate for stage 5 (reading A), CAP2 as "
                            "run + 75 s for stages 4 and 5); total max(M's sum + 3,000 s, CAP2's run + 150 s); and "
                            "cap.gate's 11",
                    m_extrapolation=t_m, cap_measured=t_k, cap_gate_11=cg.get("11")))
    rows.append(row("12", "stage 7 within 240 min", _ok(None if stages is None else stages["7"] <= 240 * 60),
                    value=None if stages is None else stages["7"], limit=240 * 60))
    for n, cond in (("13", "D1's records reclaimed within 1,200 s (CAP2 P1)"),
                    ("14", "C1b's 3,000 s from D1's last acknowledgement (CAP2 P1)")):
        rows.append(row(n, cond, (cg.get(n) or {}).get("result", UNKNOWN), value=cg.get(n)))
    # 15: the churn, M's (M4) and CAP2's at S's length with the reclaim under it.
    m_churn = (meas.get("M4") or {}).get("measured") and ((m.tl.get("6") or {}).get("churn") or {}).get("done")
    k_churn = (cg.get("churn") or {}).get("result")
    rows.append(row("15", "the churn 5 + 5/s sustained (M4 and CAP2's 5,400 s, the reclaim keeping pace)",
                    UNKNOWN if k_churn not in (PASS, FAIL) or m_churn is None else
                    PASS if (k_churn == PASS and m_churn) else FAIL, value={"m": m_churn, "cap": cg.get("churn")}))

    # B1, B2: the attempts and the PUT bytes.
    att = _max(att_m, k.intents())
    rows.append(row("B1", "attempts within S's limit", _ok(att <= lim.get("max_attempts", 0)), value=att,
                    limit=lim.get("max_attempts"), m_extrapolation=att_m, cap_measured=k.intents()))
    pb = _max(puts_m * ss["object_size"], k.intents("PUT") * ss["object_size"])
    rows.append(row("B2", "PUT bytes within S's limit", _ok(pb <= lim.get("max_body_bytes", 0)), value=pb,
                    limit=lim.get("max_body_bytes"), m_extrapolation=puts_m * ss["object_size"],
                    cap_measured=k.intents("PUT") * ss["object_size"]))
    return _record(m, k, s1_sha256, s1, ident, rows)


def _record(m, k, s1_sha256, s1, ident, rows):
    order = [str(i) for i in range(1, 16)] + ["B1", "B2", "B3", "CAP"]
    rows = sorted(rows, key=lambda r: order.index(r["n"]))
    camp = c3.campaign_of(s1["run_id"])
    out = {"campaign_record": c3.C4_RECORD, "m_manifest_sha256": m.digest(),
           "c3_ledger_head": c3.INHERITED_M["c3_ledger_head"]} if camp == c3.CAMPAIGN4 else \
        {"campaign_record": c3.campaign_record(camp)} if camp in c3.OWN_M else {}
    return {**out, "gate": "after M and CAP2 (r110-next-plan.md §6.4, §15 \"after CAP1: corrected rules\")",
            "campaign": c3.campaign_of(s1["run_id"]), "m_run_id": m.run_id, "m_result_sha256": m.result_sha256,
            "cap_run_id": k.run_id, "cap_result_sha256": k.result_sha256,
            "s1_run_id": s1["run_id"], "s1_config_sha256": s1_sha256, "capacity_identity": ident,
            "rows": rows, "verdict": MET if all(r["result"] == PASS for r in rows) and len(rows) == len(order)
            else NOT_MET,
            "note": "CAP2's data is used for this gate only, never for S's results"}


# -- r110-l: the check before LCAP1 (r110-l-plan.md §5; L-T8a) ---------------
#
# The rows LM alone can compute, each from LM's evidence with L's values at
# LM's R_b and LCAP1's configuration; anything unknown is not met. Rules
# fixed before LM (r110-next-plan.md §15, the maintainer's decisions of
# 2026-12-26), never changed after it:
# - M4: every 600 s window of LM's fills (stages 3, 4) and bulk deletes
#   (stage 5) at least 95/s of new attempts (``rate_windows``);
# - 6: ceil(1.5 x (the data at L's distinct keys + the traces to 20 h));
#   the traces' rate is not known when LM's traces reached 90 % of their
#   limit (rotated away);
# - T: the traces to 20 h within LCAP1's ``fdb_max_logs``, and the data
#   with that whole limit within its FoundationDB directory's cap;
# - 7, B3 and E: the test directories within 46 GiB and LCAP1's cap, the
#   load's files and the evidence within 8 GiB, the evidence with the
#   traces at their whole limit and ``hostio``'s files within 16 GiB;
# - 10: each process on the line through LM's points 1 and 2 along its own
#   axis (a node by its records to R_b; the FoundationDB, the controller and
#   the gateway by live objects to L's live set, 2 x L0; the load by
#   attempts to L's planned attempts), its slope never below that of the
#   segment from point 0 to 1 nor below zero, never below LM's own peak; the
#   FoundationDB with its whole 1 GiB cache; the sampler at its peak; 256
#   MiB for the processes not sampled;
# - 11, 12: L's stages at LM's rates, stage 5's reclaim at LM's M5 chain
#   (3 records per delete over the time from the bulk deletes' end to the
#   quiet point), within L's stage maxima, 20 h, stage 7's maximum and
#   D19's window with the drain and the collection;
# - OP: the operator's peak (the driver and its largest child, the
#   watchdog among them) scaled by the larger of L's attempts over LM's and
#   20 h over LM's span, within 2.5 GiB.
# C, the collection at L (L-T9; the user's decisions of 2026-12-26), LM's
# collection scaled as B3's logs (the larger of L's attempts over LM's and
# 20 h over LM's span), the traces at LCAP1's whole limit:
# - the largest log (the traces' largest file as it is) within LCAP1's
#   ``--log-cap`` minimum (``campaign.MIN_LOG_CAP_L``);
# - the logs, the traces' limit and one trace file within the
#   ``--log-total-cap`` minimum (``campaign.MIN_LOG_TOTAL_L``);
# - LM's collection time (``driver.collection_time``, complete) at its own
#   rate for L's bytes (every file but the traces scaled, the traces at the
#   limit) within the deadline's maximum (``campaign.COLLECT_MAX_L``).

PRE_LCAP1 = "before LCAP1 (r110-l-plan.md §5)"
PRE_ORDER = ("1", "2", "3", "4", "5", "M4", "6", "T", "7", "B3", "E", "C", "10", "11", "12", "OP")
L_HOURS = 20
RATE_WINDOW_S, RATE_MIN, RATE_TAIL_MIN_S = 600, 95, 60
TRACE_KNOWN_SHARE = 0.9
EVIDENCE_CAP = 16 * GIB
OPERATOR_MAX = 5 * GIB // 2
DRAIN_S = 1800  # driver.DRAIN_OBSERVE_S


def rate_windows(records, stage, op):
    """The new attempts' (``kind`` op) rate of ``op`` in ``stage`` per 600 s
    window from its first intent; the last window by its own length, left
    out when shorter than 60 s. ``[{start_ms, seconds, attempts, rate}]``,
    or None when no window is known."""
    xs = sorted(r["wall_ms"] for r in ledger_mod.of_type(records, "intent")
                if str(r.get("stage")) == stage and r.get("op") == op and r.get("kind") == "op")
    if len(xs) < 2:
        return None
    out, t0, w = [], xs[0], RATE_WINDOW_S * 1000
    while t0 < xs[-1]:
        t1 = t0 + w
        last = t1 >= xs[-1]
        n = (bisect.bisect_right(xs, xs[-1]) if last else bisect.bisect_left(xs, t1)) - bisect.bisect_left(xs, t0)
        secs = (min(t1, xs[-1]) - t0) / 1000
        if not last or secs >= RATE_TAIL_MIN_S:
            out.append({"start_ms": t0, "seconds": secs, "attempts": n, "rate": n / secs})
        t0 = t1
    return out or None


def _line(pts, target):
    """A process on the line through points 1 and 2 (``pts``: three ``(x,
    y)``) to ``target``: the slope the larger of 1→2's, 0→1's and zero, from
    whichever of the two points gives more. None when not known."""
    (x0, y0), (x1, y1), (x2, y2) = pts
    if None in (x0, y0, x1, y1, x2, y2) or not x0 < x1 < x2:
        return None
    s = max((y2 - y1) / (x2 - x1), (y1 - y0) / (x1 - x0), 0)
    return max(y1 + s * (target - x1), y2 + s * (target - x2))


def _hostio_bytes(d, hosts):
    """The sizes of the run's ``hostio`` files, one per host of ``hosts``
    (``hostio/<host>.jsonl``), or None when one is missing."""
    try:
        return {h: os.path.getsize(os.path.join(d, "hostio", f"{h}.jsonl")) for h in sorted(hosts)} or None
    except OSError:
        return None


def _collection(ls, k, max_logs, col):
    """Row C's figures at L from one run's collection: ``ls`` its manifest's
    sizes (``log_sizes``), ``k`` its scale to L, ``max_logs`` L's trace
    limit, ``col`` its collection's time (``driver.collection_time``); the
    seconds None unless that collection was the run's first (a later one
    saves again only what changed) and complete, its time and bytes known
    and above zero."""
    nbytes = (ls["all"] - ls["traces"]) * k + max_logs
    timed = type(col.get("attempt")) is int and col["attempt"] == 1 and col.get("complete") is True \
        and _known(col.get("seconds"), col.get("bytes")) and col["seconds"] > 0 and col["bytes"] > 0
    return {"largest_log": max(ls["largest"] * k, ls["trace_largest"]),
            "logs_total": ls["logs"] * k + max_logs + ls["trace_largest"], "bytes": nbytes,
            "seconds": col["seconds"] * nbytes / col["bytes"] if timed else None}


def _c_row(coll, **inputs):
    """Row C from its figures (``_collection``'s keys; None not known)."""
    lim = {"largest_log": c3.MIN_LOG_CAP_L, "logs_total": c3.MIN_LOG_TOTAL_L, "seconds": c3.COLLECT_MAX_L}
    ok = None if coll is None or any(coll[x] is None for x in lim) else all(coll[x] <= lim[x] for x in lim)
    return row("C", "the collection at L: no log capped, the logs and the traces within the total, within the "
               "deadline's 1.5 h", _ok(ok), value=coll, limit=lim, **inputs)


def _known(*xs):
    """Whether every value is a finite number not below zero (a bool is not
    one): an input read from evidence, else not known."""
    return all(type(x) in (int, float) and math.isfinite(x) and x >= 0 for x in xs)


def evaluate_pre(lm_dir, cfg, cfg_sha256):
    """The check before LCAP1: LM's evidence (``lm_dir``) against LCAP1's
    configuration as read (``cfg``) with its file's sha256."""
    rid = cfg.get("run_id")
    if c3.campaign_of(rid) != c3.CAMPAIGN_L or c3.kind(rid) != c3.CAP:
        raise ValueError(f"the check before LCAP1 takes r110-l's LCAP1 ({rid})")
    m = Run(lm_dir)
    if c3.campaign_of(m.run_id) != c3.CAMPAIGN_L or c3.label(m.run_id) not in ("m1", "m2"):
        raise ValueError(f"the check before LCAP1 takes r110-l's own LM ({m.run_id})")
    return _pre(m, cfg, cfg_sha256)[0]


def _pre(m, cfg, cfg_sha256):
    """The check's record of LM (``m``, a ``Run``) against an LCAP1's or an
    L1's configuration, and its terms (the gate after LCAP1 takes LM's
    side from them): ``(record, terms)``; the terms None without L's
    values."""
    camp, sc = c3.CAMPAIGN_L, c3.scale(c3.CAMPAIGN_L)
    ss, sr = cfg["settings"], cfg["stop_rules"]
    rows = []
    mres = m.result
    meas = mres.get("measurements") or {}
    ok1 = mres.get("outcome") == c3.COMPLETE and mres.get("kind") == "m" and bool(meas) \
        and all(x.get("measured") for x in meas.values())
    rows.append(row("1", "LM Complete, M1 to M9 measured", _ok(ok1), value=mres.get("outcome"),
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
    band = sc["r_b_band"]
    rows.append(row("3", "R_b in L's band", _ok(None if d is None else r_b is not None and band[0] <= r_b <= band[1]),
                    value=r_b, limit=list(band)))
    sv = None
    if r_b is not None and rows[-1]["result"] == PASS:
        try:
            sv = c3.s_values(r_b, camp)
        except ValueError:
            sv = None
    ok4 = None if sv is None else all(ss.get(x) == sv[x] for x in c3.s_fractions(camp)) and ss.get("r_b") == r_b
    rows.append(row("4", "L's values by their formula, within their ceilings, LCAP1's configuration's at LM's R_b",
                    _ok(ok4), value={x: ss.get(x) for x in c3.s_fractions(camp)}, limit=sv, lcap1_r_b=ss.get("r_b")))
    sb = (meas.get("M1") or {}).get("shard_bytes") or {}
    rows.append(row("5", "C2's unit within 1 % (M1)", _ok(sb.get("within_1pct")), value=sb.get("measured"),
                    limit=sb.get("expected")))
    win = {f"{st} {op}": rate_windows(m.records, st, op) for st, op in (("3", "PUT"), ("4", "PUT"), ("5", "DELETE"))}
    low = None if any(w is None for w in win.values()) else min(x["rate"] for w in win.values() for x in w)
    rows.append(row("M4", "M4 measured and the rate held: every 600 s window of LM's fills and bulk deletes at least "
                    "95/s", _ok(None if low is None or not (meas.get("M4") or {}).get("measured") else low >= RATE_MIN),
                    value=low, limit=RATE_MIN, windows=win))
    if sv is None:
        return _record_pre(m, cfg, cfg_sha256, rows + [row(x, "needs L's values", UNKNOWN)
                                                       for x in PRE_ORDER[6:]]), None

    from . import remote
    L0, D1, S4, L1 = sv["l0"], sv["d1"], sv["stage4_max_new"], sv["l1"]
    churn_n = ss["churn_seconds"] * ss["churn_rate"]
    st5_del = S4 + (L0 - L1 - D1)
    ver = L1 + D1 + st5_del + churn_n
    distinct = L0 + 1 + S4 + churn_n
    att = c3.planned_attempts(cfg)
    m_objects = sc["m_max"][0]
    m_h = m.span_h()
    if not _known(m_h) or m_h == 0:
        raise ValueError(f"LM's span {m_h!r} h: not a positive time")
    m_s = m_h * 3600
    to20 = lambda x: None if x is None else x * L_HOURS / m_h  # noqa: E731
    max_logs = remote.parse_memory(c3.fdb_max_logs(cfg))
    m_logs = remote.parse_memory(c3.fdb_max_logs(m.cfg))

    # 6 and T: the private FoundationDB's data and traces.
    md, mt = m.peak("fdb-data", "allocated_bytes"), m.peak("fdb-trace", "allocated_bytes")
    traces_known = _known(mt) and mt <= TRACE_KNOWN_SHARE * m_logs
    data = md * distinct / m_objects if _known(md) else None
    traces = to20(mt) if traces_known else None
    fdb = None if None in (data, traces) else data + traces
    fdb15 = None if fdb is None else math.ceil(1.5 * fdb)
    cap6 = min(c3.FDB_DIR_CAP_MAX, sr["fdb_dir_cap_bytes"])
    rows.append(row("6", "the private FoundationDB x 1.5 within 6 GiB and LCAP1's cap",
                    _ok(None if fdb15 is None else fdb15 <= cap6), value=fdb15, limit=cap6,
                    formula="ceil(1.5 x (LM's data x L's distinct keys / 200,000 + LM's traces to 20 h))",
                    data=data, traces=traces, lm_trace_peak=mt, lm_trace_limit=m_logs))
    rows.append(row("T", "the traces to 20 h within LCAP1's trace limit; the data with that whole limit within its "
                    "cap", _ok(None if None in (data, traces) else traces <= max_logs
                               and data + max_logs <= sr["fdb_dir_cap_bytes"]),
                    value={"traces": traces, "data_and_limit": None if data is None else data + max_logs},
                    limit={"fdb_max_logs": max_logs, "fdb_dir_cap": sr["fdb_dir_cap_bytes"]},
                    formula="LM's trace peak to 20 h <= fdb_max_logs (none rotated away); data + fdb_max_logs <= "
                            "the directory cap; not known when LM's traces reached 90 % of LM's limit"))

    # 7, B3 and E: the test directories and the evidence.
    m9 = m.tl.get("m9") or {}
    iv = judge.VALUES["interval_s"]
    ev = None if not _known(m9.get("ledger_bytes_per_attempt"), m9.get("samples_bytes_per_round"), m.logs_bytes,
                            m9.get("attempts")) or not m9.get("attempts") else (
        m9["ledger_bytes_per_attempt"] * att + m9["samples_bytes_per_round"] * L_HOURS * 3600 / iv
        + m.logs_bytes * max(L_HOURS / m_h, att / m9["attempts"]))
    extra = sc["test_dir_extra"]
    allot = ss["nodes"] * ss["allotment_bytes"]
    form = None if fdb15 is None else allot + fdb15 + extra
    use = None if None in (fdb, ev) else allot + fdb + ev
    lim7 = 46 * GIB
    rows.append(row("7", "the test directories: the plan's rows within 46 GiB, the projected use within LCAP1's cap",
                    _ok(None if None in (form, use) else form <= lim7 and use <= sr["max_test_dir_bytes"]),
                    value={"rows": form, "projected_use": use},
                    limit={"rows": lim7, "lcap1_cap": sr["max_test_dir_bytes"]},
                    formula="rows: nodes x allotment + #6 + 8 GiB; use: nodes x allotment + #6's base + the "
                            "evidence (B3)"))
    rows.append(row("B3", "the evidence (ledger, samples, logs) within the 8 GiB row", _ok(
        None if ev is None else ev <= extra), value=ev, limit=extra,
        formula="LM per attempt to L's planned attempts, per round to 20 h, logs by time or attempts",
        attempts=att))
    hio = _hostio_bytes(m.dir, m.cfg["hosts"])
    hio_l = None if hio is None else sum(hio.values()) * (sc["run_max_s"][c3.CAP] + DRAIN_S) / m_s
    evc = None if None in (ev, hio_l) else ev + max_logs + hio_l
    rows.append(row("E", "the evidence with the traces at their limit and hostio's files within 16 GiB", _ok(
        None if evc is None else evc <= EVIDENCE_CAP), value=evc, limit=EVIDENCE_CAP,
        formula="B3 + fdb_max_logs + LM's hostio files to 20 h and the drain", hostio=hio, hostio_l=hio_l))
    # B3's scale of the logs (known with B3: LM's attempts known, above 0).
    k9 = None if ev is None else max(L_HOURS / m_h, att / m9["attempts"])
    m_col = m9.get("collection") if isinstance(m9.get("collection"), dict) else {}
    coll = None if None in (k9, m.log_sizes) else _collection(m.log_sizes, k9, max_logs, m_col)
    rows.append(_c_row(coll, formula="largest: LM's largest log x k (the largest trace file as it is); total: LM's "
                       "logs x k + fdb_max_logs + one trace file; seconds: LM's collection x L's bytes (LM's files "
                       "but the traces x k + fdb_max_logs) / its bytes; k as B3's logs", scale=k9,
                       lm_sizes=m.log_sizes, lm_collection=m_col))

    # 10: HOST_B's memory at L.
    pts = {p.get("label"): p for p in m.tl.get("m_points") or []}
    labels = c3.M_POINT_LABELS
    nodes_m = sorted(d["nodes"]) if isinstance(d, dict) else []

    def at(p, lb):
        return m.ix.before(f"proc-{p}", "rss_bytes", pts[lb]["ms"], 30_000) if lb in pts else None

    def attempts_at(lb):
        if lb not in pts:
            return None
        t = pts[lb]["ms"]
        return sum(1 for r in ledger_mod.of_type(m.records, "intent") if r["wall_ms"] <= t)

    parts, axes = {}, {}
    for n in nodes_m:
        xs = [d["nodes"][n][lb]["records"] for lb in labels]
        axes[n] = {"axis": "records", "points": xs, "target": r_b}
    for p in ("fdb", "controller", "gateway0"):
        axes[p] = {"axis": "live objects", "points": [(pts.get(lb) or {}).get("live") for lb in labels],
                   "target": sv["max_live"]}
    axes["load"] = {"axis": "attempts", "points": [attempts_at(lb) for lb in labels], "target": att}
    for p, a in axes.items():
        ys = [at(p, lb) for lb in labels]
        series = [v for _, v in m.ix.series(f"proc-{p}", "rss_bytes")]
        ok = _known(*a["points"], *ys, *series) and bool(series)
        v = _line(list(zip(a["points"], ys)), a["target"]) if ok else None
        pk = max(series) if ok else None
        parts[p] = dict(a, rss=ys, line=v, lm_peak=pk, value=None if None in (v, pk) else max(v, pk))
    samp = [v for _, v in m.ix.series("proc-sampler", "rss_bytes")]
    samp = max(samp) if samp and _known(*samp) else None
    vals = [x["value"] for x in parts.values()]
    mem = None if not nodes_m or None in vals or samp is None else sum(vals) + GIB + samp + UNSAMPLED_ALLOWANCE
    roles = m.cfg["host_roles"]
    first = m.ix.series("host", "mem_available_bytes")[:1]
    avail = [first[0][1] if first else None, ((((m.preflight or {}).get("checks") or {}).get(
        f"host {roles['HOST_B']}")) or {}).get("mem_available")]
    limit10 = min(avail) - 2 * GIB if _known(*avail) else None
    rows.append(row("10", "memory at L within HOST_B's available memory less 2 GiB", _ok(
        None if None in (mem, limit10) else mem <= limit10), value=mem, limit=limit10,
        formula="each process on the line through LM's points 1 and 2 along its own axis (slope at least 0->1's "
                "and 0), never below LM's peak; the FoundationDB + 1 GiB cache; the sampler's peak; + 256 MiB",
        processes=parts, sampler=samp, unsampled_allowance=UNSAMPLED_ALLOWANCE))

    # 11, 12: L's stages at LM's rates.
    r3, rd, rg = m.rate("3", "PUT"), m.rate("5", "DELETE"), m.rate("7", "GET", "verify")
    m6 = meas.get("M6") or {}
    scrub = None if None in (m6.get("manifests_s"), m6.get("scrub_s")) else (
        (m6["manifests_s"] + m6["scrub_s"]) * r_b / m_objects)
    t_d, t_q = (m.tl.get("5") or {}).get("deletes_done_ms"), (m.tl.get("6") or {}).get("quiet_ms")
    chain = None if None in (t_d, t_q) or t_q <= t_d else 3 * m.cfg["settings"]["m_delete"] / ((t_q - t_d) / 1000)
    t = None
    if None not in (r3, rd, rg, scrub, chain):
        refused = min(r3, c3.step_rate(cfg, "refused"))
        t = {"1": sc["stage_max_s"]["1"], "2": (m.tl["2"]["end_ms"] - m.tl["2"]["start_ms"]) / 1000,
             "3": L0 / r3 + 180, "4": D1 / rd + S4 / refused + 3600,
             "5": max(3 * st5_del / chain, st5_del / rd + 1500) + cap.STAGE5_TAIL_S,
             "6": ss["churn_seconds"] + 120, "7": 1500 + ver / rg + scrub + 60}
    mx = {s: min(v, (cfg.get("stage_max_s") or {}).get(s, v)) for s, v in sc["stage_max_s"].items()}
    total = None if t is None else sum(t.values()) + TRANSITIONS_S
    w = c3.START_WINDOW[camp]
    window = ((24 + w[2][0] - w[1][0]) * 60 + w[2][1] - w[1][1]) * 60
    run_lim = min(L_HOURS * 3600, c3.run_max_s(cfg), (cfg.get("limits") or {}).get("run_seconds", L_HOURS * 3600))
    whole = None if total is None else total + DRAIN_S + c3.COLLECT_S7
    rows.append(row("11", "L within 20 h; each stage within its maximum; with the drain and the collection within "
                    "D19's window", _ok(None if t is None else all(t[s] <= mx[s] for s in t) and total <= run_lim
                                        and whole <= window),
                    value={"stages_s": t, "total_s": total, "window_s": whole},
                    limit={"stages_s": mx, "total_s": run_lim, "window_s": window},
                    formula="LM's rates: 3 L0/r3 + 180; 4 D1/rd + S4/min(r3, 50) + 3,600; 5 max(3 x deletes / LM's "
                            "M5 chain rate, deletes/rd + 1,500) + 780; 6 churn + 120; 7 1,500 + verified/rg + "
                            "scrub at R_b + 60; total + 3,000 s; + 1,800 s drain + 5,400 s collection",
                    rates={"r3": r3, "rd": rd, "rg": rg, "m5_chain_records_per_s": chain}))
    rows.append(row("12", "stage 7 within its maximum", _ok(None if t is None else t["7"] <= mx["7"]),
                    value=None if t is None else t["7"], limit=mx["7"]))

    # OP: the operator's memory.
    om = mres.get("operator_memory") or {}
    scale_op = max(att / max(1, m.intents()), L_HOURS / m_h)
    op = None if _bytes(om.get("bytes")) is None else om["bytes"] * scale_op
    rows.append(row("OP", "the operator's memory at L within 2.5 GiB", _ok(None if op is None else op <= OPERATOR_MAX),
                    value=op, limit=OPERATOR_MAX, lm=om, scale=scale_op,
                    formula="LM's peak (the driver + its largest child) x max(L's attempts / LM's, 20 h / LM's "
                            "span)"))
    terms = dict(r_b=r_b, d=d, sv=sv, L0=L0, D1=D1, S4=S4, L1=L1, churn_n=churn_n, st5_del=st5_del, ver=ver,
                 distinct=distinct, att=att, m_h=m_h, max_logs=max_logs, data=data, traces=traces, ev=ev, evc=evc,
                 mem=mem, avail=avail, t=t, rates=(r3, rd, rg), scrub=scrub, op=op, coll=coll,
                 rows={r["n"]: r for r in rows})
    return _record_pre(m, cfg, cfg_sha256, rows), terms


def _record_pre(m, cfg, cfg_sha256, rows):
    rows = sorted(rows, key=lambda r: PRE_ORDER.index(r["n"]))
    return {"campaign_record": c3.campaign_record(c3.CAMPAIGN_L), "gate": PRE_LCAP1, "campaign": c3.CAMPAIGN_L,
            "m_run_id": m.run_id, "m_result_sha256": m.result_sha256, "lcap1_run_id": cfg["run_id"],
            "lcap1_config_sha256": cfg_sha256, "rows": rows,
            "verdict": MET if [r["n"] for r in rows] == list(PRE_ORDER) and all(r["result"] == PASS for r in rows)
            else NOT_MET}


# -- r110-l: the gate after LCAP1 (r110-l-plan.md §5; L-T8b) -----------------
#
# S's gate with L's values, every row from LM's and LCAP1's evidence and
# L1's configuration; anything unknown is not met; the larger of LM's side
# (the check before LCAP1's terms, ``_pre``) and LCAP1's measurement at L.
# The maintainer's decisions of 2026-12-26 (r110-next-plan.md §15):
# - E: LCAP1's collection (every file of its manifest) and its ``hostio``
#   files to 20 h, or LM's; row 8 takes twice E as L1's evidence;
# - C (L-T9): the larger of LM's row C and LCAP1's collection to 20 h;
# - 11: stage 5 the largest of LM's chain, LCAP1's P2 (reading A) and the
#   deletes at LM's rate (+ 1,500 s), with the tail; each stage the larger
#   of LM's and LCAP1's (+ 75 s for stages 4 and 5); cap.gate's 11 at L's
#   limits;
# - OP: the larger of LM's scaled and LCAP1's measured; and the claim's own
#   peak after it computed the gate again (``campaign.check_gate_l``).

L_GATE = "after LCAP1 (r110-l-plan.md §5)"
L_ORDER = ("1", "2", "3", "4", "5", "M4", "CAP", "6", "T", "7", "B3", "E", "C", "8", "9", "10", "11", "12", "13",
           "13a", "14", "15", "B1", "B2", "OP")


def own_peak_rss():
    """This process's peak RSS so far (bytes)."""
    import resource
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)


def _roots(runs, roles):
    """Row 9's value: HOST_A's and HOST_B's roots, the smaller free share
    of the runs' preflights, each role the same machine in every one that
    records it and different machines in the last (``(pct, same, last)``;
    a value None when not known)."""
    pre = [(r, r.preflight) for r in runs if r.preflight]
    if len(pre) < len(runs):
        return None, {"reason": "a preflight record missing"}, None
    checks = lambda p, role: (p.get("checks") or {}).get(f"host {roles[role]}") or {}  # noqa: E731
    last = {role: checks(pre[-1][1], role).get("machine_id") for role in sorted(roles)}
    known = [x for x in last.values() if isinstance(x, str) and x]
    last_ok = all(isinstance(last.get(r), str) and last[r] for r in ("HOST_A", "HOST_B")) \
        and len(set(known)) == len(known)
    pct, same = {}, {}
    for role in ("HOST_A", "HOST_B"):
        vals = [checks(p, role) for _, p in pre]
        ids = {r.run_id: v.get("machine_id") if isinstance(v.get("machine_id"), str) else None
               for (r, _), v in zip(pre, vals)}
        seen = {x for x in ids.values() if x is not None}
        same[roles[role]] = {"machine_ids": ids, "contradictory": len(seen) > 1}
        shares = [100 * v["free_root"] / v["total_root"] if _known(v.get("free_root"), v.get("total_root"))
                  and v["total_root"] > 0 else None for v in vals]
        pct[roles[role]] = None if len(seen) > 1 or None in shares else min(shares)
    return pct, same, {"machine_ids": last, "result": _ok(last_ok)} if last_ok else None


def _peak(run, target, key):
    """The largest of the run's samples of ``key``, or None when there are
    none or any is not a finite number not below zero (never skipped)."""
    xs = [v for _, v in run.ix.series(target, key)]
    return max(xs) if xs and _known(*xs) else None


def evaluate_l(m_dir, cap_dir, l1, l1_sha256, identity_path, identity_raw=None, cap_run_id=None):
    """The gate after LCAP1: LM's evidence (``m_dir``), LCAP1's
    (``cap_dir``) and L1's configuration as read (``l1``) with its file's
    sha256 and the capacity identity mapping (its bytes ``identity_raw`` as
    the claim read them; ``cap_run_id``: the CAP the claim chose)."""
    if c3.campaign_of(l1.get("run_id")) != c3.CAMPAIGN_L or c3.label(l1.get("run_id")) != "s1":
        raise ValueError(f"the gate after LCAP1 takes r110-l's L1 ({l1.get('run_id')})")
    m, k = Run(m_dir), Run(cap_dir)
    if c3.campaign_of(m.run_id) != c3.CAMPAIGN_L or c3.label(m.run_id) not in ("m1", "m2"):
        raise ValueError(f"the gate after LCAP1 takes r110-l's own LM ({m.run_id})")
    if c3.campaign_of(k.run_id) != c3.CAMPAIGN_L or c3.label(k.run_id) != "cap1" or not cap.accounted(k.cfg):
        raise ValueError(f"the gate after LCAP1 takes r110-l's LCAP1 under the cohort accounting ({k.run_id})")
    if cap_run_id is not None and k.run_id != cap_run_id:
        raise ValueError(f"the CAP's evidence is {k.run_id}'s, not {cap_run_id}'s")
    identity, identity_sha = load_identity(identity_path, identity_raw)
    ident = {"path": os.path.abspath(identity_path), "sha256": identity_sha}
    pre, T = _pre(m, l1, l1_sha256)
    rows = [dict(r) for r in pre["rows"] if r["n"] in ("1", "2", "3", "5", "M4")]
    r4 = dict(next(r for r in pre["rows"] if r["n"] == "4"))
    cap_r_b = (k.cfg.get("settings") or {}).get("r_b")
    r4.update(condition="L's values by their formula, within their ceilings, L1's configuration's; LCAP1's R_b LM's",
              result=_ok(None if T is None or r4["result"] == UNKNOWN else r4["result"] == PASS
                         and cap_r_b == T["r_b"]))
    r4["inputs"] = dict(r4["inputs"], cap_r_b=cap_r_b)
    rows.append(r4)
    if T is None:
        return _record_l(m, k, l1_sha256, l1, ident, rows + [row(x, "needs L's values", UNKNOWN) for x in L_ORDER
                                                             if x not in ("1", "2", "3", "4", "5", "M4")])
    sc, ss, sr = c3.scale(c3.CAMPAIGN_L), l1["settings"], l1["stop_rules"]
    k_h = k.span_h()
    if not _known(k_h) or k_h == 0:
        raise ValueError(f"LCAP1's span {k_h!r} h: not a positive time")
    to20 = lambda x: x * L_HOURS / k_h if _known(x) else None  # noqa: E731
    add = cap.RECLAIM_INTERVAL_S + judge.VALUES["interval_s"]

    # LCAP1's own validity and its reclaim rows (one model, L's limits).
    rep = cap.analyse(k.samples, k.records, k.tl, k.cfg, tuple(f"node{i}" for i in range(k.cfg["settings"]["nodes"])),
                      smoke=accounting.read_smoke(k.dir))
    cg = cap.gate(rep, k.tl, k.cfg)
    kres = k.result
    valid = kres.get("outcome") == c3.COMPLETE and kres.get("kind") == c3.CAP and kres.get("judged") is False \
        and all(rep[p]["evaluable"] for p in cap.PHASES) and k.cfg.get("stage4_order") == c3.stage4_order(k.run_id) \
        and cap.refusal_first(k.tl)
    rows.append(row("CAP", "LCAP1 Complete (a valid measurement), every phase evaluable, stage 4 refusal-first",
                    _ok(valid), value=kres.get("outcome"), cap_result_sha256=k.result_sha256,
                    problems={p: rep[p]["problems"] for p in cap.PHASES}))

    # 6 and T: the private FoundationDB, LM's terms or LCAP1's to 20 h.
    kd, kt = _peak(k, "fdb-data", "allocated_bytes"), _peak(k, "fdb-trace", "allocated_bytes")
    k_logs = _parse_size(c3.fdb_max_logs(k.cfg))
    k_traces = to20(kt) if _known(kt) and kt <= TRACE_KNOWN_SHARE * k_logs else None
    k_data = kd if _known(kd) else None
    data, traces = _max(T["data"], k_data), _max(T["traces"], k_traces)
    fdb = None if None in (data, traces) else data + traces
    fdb15 = None if fdb is None else math.ceil(1.5 * fdb)
    cap6 = min(c3.FDB_DIR_CAP_MAX, sr["fdb_dir_cap_bytes"])
    rows.append(row("6", "the private FoundationDB x 1.5 within 6 GiB and L1's cap",
                    _ok(None if fdb15 is None else fdb15 <= cap6), value=fdb15, limit=cap6,
                    formula="ceil(1.5 x (max(LM's data at L, LCAP1's) + max(LM's traces, LCAP1's) to 20 h))",
                    lm={"data": T["data"], "traces": T["traces"]}, lcap1={"data": k_data, "traces": k_traces}))
    ml = T["max_logs"]
    rows.append(row("T", "the traces to 20 h within L1's trace limit; the data with that whole limit within its cap",
                    _ok(None if None in (data, traces) else traces <= ml and data + ml <= sr["fdb_dir_cap_bytes"]),
                    value={"traces": traces, "data_and_limit": None if data is None else data + ml},
                    limit={"fdb_max_logs": ml, "fdb_dir_cap": sr["fdb_dir_cap_bytes"]}))

    # 7, B3, E: the test directories and the evidence.
    ev = _max(T["ev"], to20(k.run_bytes))
    hio = _hostio_bytes(k.dir, k.cfg["hosts"])
    k_all = None if k.operator_bytes is None or hio is None else to20(k.operator_bytes // 2 + sum(hio.values()))
    evc = _max(T["evc"], k_all)
    nodes_k = [f"node{i}-dir" for i in range(k.cfg["settings"]["nodes"])] + ["fdb-data", "fdb-trace"]
    dirs_peak = None
    # Every reading of the directories known (``_peak``), never a round
    # skipped for a bad one.
    for at_ms, _ in k.ix.rows("controller") if all(_peak(k, x, "allocated_bytes") is not None for x in nodes_k) \
            else ():
        got = [k.ix.before(x, "allocated_bytes", at_ms, 30_000) for x in nodes_k]
        if _known(*got):
            dirs_peak = max(dirs_peak or 0, sum(got))
    allot, extra = ss["nodes"] * ss["allotment_bytes"], sc["test_dir_extra"]
    form = None if fdb15 is None else allot + fdb15 + extra
    use = None if None in (dirs_peak, fdb, ev) else max(dirs_peak + ev, allot + fdb + ev)
    rows.append(row("7", "the test directories: the plan's rows within 46 GiB, the projected use within L1's cap",
                    _ok(None if None in (form, use) else form <= 46 * GIB and use <= sr["max_test_dir_bytes"]),
                    value={"rows": form, "projected_use": use},
                    limit={"rows": 46 * GIB, "l1_cap": sr["max_test_dir_bytes"]}, lcap1_peak_dirs=dirs_peak))
    rows.append(row("B3", "the evidence (ledger, samples, logs) within the 8 GiB row",
                    _ok(None if ev is None else ev <= extra), value=ev, limit=extra,
                    lm=T["ev"], lcap1=to20(k.run_bytes)))
    rows.append(row("E", "the evidence with the traces and hostio's files within 16 GiB",
                    _ok(None if evc is None else evc <= EVIDENCE_CAP), value=evc, limit=EVIDENCE_CAP,
                    lm=T["evc"], lcap1=k_all, lcap1_hostio=hio))
    k_col = (k.tl.get("m9") or {}).get("collection")
    k_col = k_col if isinstance(k_col, dict) else {}
    k_coll = None if k.log_sizes is None else _collection(k.log_sizes, L_HOURS / k_h, ml, k_col)
    lm_coll = T["coll"]
    coll = None if None in (lm_coll, k_coll) else {x: _max(lm_coll[x], k_coll[x]) for x in k_coll}
    rows.append(_c_row(coll, formula="the larger of LM's row C (L1's trace limit) and LCAP1's collection to 20 h "
                       "(the same terms, k = 20 h / LCAP1's span)", lm=lm_coll, lcap1=k_coll,
                       lcap1_sizes=k.log_sizes, lcap1_collection=k_col))

    # 8, 9: the free floors (L1's evidence twice E) and the roots.
    r8 = floors(m, k, l1, identity, evc)
    rows.append(row("8", "free floors: each past run on its own machines, L1's headroom on the machines it writes",
                    r8["result"], value={x: r8[x]["result"] for x in ("m_fitness", "cap_fitness", "s1_headroom")},
                    **{x: r8[x] for x in ("m_fitness", "cap_fitness", "s1_headroom")}))
    pct, same, last = _roots((m, k), l1["host_roles"])
    rows.append(row("9", "the roots of HOST_A and HOST_B at least 10 % free", _ok(
        None if pct is None or last is None or None in pct.values() else
        all(v >= c3.ROOT_PREFLIGHT_PCT for v in pct.values())), value=pct, limit=c3.ROOT_PREFLIGHT_PCT,
        same_machines=same, cap_machines=last))

    # 10: HOST_B's memory: LM's line or LCAP1's peaks.
    kp = [_peak(k, f"proc-{p}", "rss_bytes") for p in [f"node{i}" for i in range(k.cfg["settings"]["nodes"])]
          + ["load", "controller", "gateway0", "fdb", "sampler"]]
    k_mem = sum(kp) + UNSAMPLED_ALLOWANCE if _known(*kp) else None
    mem = _max(T["mem"], k_mem)
    first = k.ix.series("host", "mem_available_bytes")[:1]
    avail = list(T["avail"]) + [first[0][1] if first else None, ((((k.preflight or {}).get("checks") or {}).get(
        f"host {l1['host_roles']['HOST_B']}")) or {}).get("mem_available")]
    limit10 = min(avail) - 2 * GIB if _known(*avail) else None
    rows.append(row("10", "memory at L within HOST_B's available memory less 2 GiB",
                    _ok(None if None in (mem, limit10) else mem <= limit10), value=mem, limit=limit10,
                    lm=T["mem"], lcap1=k_mem))

    # 11, 12: the stages, LM's at L or LCAP1's.
    p2 = rep["P2"]
    t_m = None
    if T["t"] is not None and p2.get("evaluable") and _known(p2.get("first_reclaim_after_first_delete_s"),
                                                             p2.get("drain_rate_records_per_s")) \
            and p2["drain_rate_records_per_s"] > 0:
        a5 = p2["first_reclaim_after_first_delete_s"] + 3 * T["st5_del"] / p2["drain_rate_records_per_s"] \
            + cap.STAGE5_TAIL_S
        t_m = dict(T["t"], **{"5": max(T["t"]["5"], a5)})
    t_k = None
    if all(_known((k.tl.get(x) or {}).get("start_ms"), (k.tl.get(x) or {}).get("end_ms"))
           and k.tl[x]["end_ms"] >= k.tl[x]["start_ms"] for x in "1234567"):
        t_k = {x: (k.tl[x]["end_ms"] - k.tl[x]["start_ms"]) / 1000 + (add if x in "45" else 0) for x in "1234567"}
    mx = {x: min(v, (l1.get("stage_max_s") or {}).get(x, v)) for x, v in sc["stage_max_s"].items()}
    stages = None if None in (t_m, t_k) else {x: max(t_m[x], t_k[x]) for x in "1234567"}
    total = None if stages is None else max(sum(t_m.values()) + TRANSITIONS_S, k_h * 3600 + 2 * add)
    w = c3.START_WINDOW[c3.CAMPAIGN_L]
    window = ((24 + w[2][0] - w[1][0]) * 60 + w[2][1] - w[1][1]) * 60
    run_lim = min(L_HOURS * 3600, c3.run_max_s(l1), (l1.get("limits") or {}).get("run_seconds", L_HOURS * 3600))
    c11 = (cg.get("11") or {}).get("result")
    ok11 = None if stages is None or c11 not in (PASS, FAIL) else (
        all(stages[x] <= mx[x] for x in stages) and total <= run_lim
        and total + DRAIN_S + c3.COLLECT_S7 <= window and c11 == PASS)
    rows.append(row("11", "L within 20 h; each stage within its maximum; with the drain and the collection within "
                    "D19's window; stage 5 by LM's chain, LCAP1's P2 and cap.gate's 11", _ok(ok11),
                    value={"stages_s": stages, "total_s": total,
                           "window_s": None if total is None else total + DRAIN_S + c3.COLLECT_S7},
                    limit={"stages_s": mx, "total_s": run_lim, "window_s": window},
                    lm=t_m, lcap1=t_k, cap_gate_11=cg.get("11")))
    rows.append(row("12", "stage 7 within its maximum", _ok(None if stages is None else stages["7"] <= mx["7"]),
                    value=None if stages is None else stages["7"], limit=mx["7"]))
    for n, cond in (("13", "D1's records reclaimed within 1,200 s (LCAP1's P1R)"),
                    ("13a", "D1's progress inside the refusal (LCAP1's P1R)"),
                    ("14", "C1b's 3,000 s from D1's last acknowledgement (LCAP1's P1R)")):
        rows.append(row(n, cond, (cg.get(n) or {}).get("result", UNKNOWN), value=cg.get(n)))
    m_churn = bool(((m.result.get("measurements") or {}).get("M4") or {}).get("measured")
                   and ((m.tl.get("6") or {}).get("churn") or {}).get("done"))
    k_churn = (cg.get("churn") or {}).get("result")
    rows.append(row("15", "the churn sustained (LM's M4 and LCAP1's, the reclaim keeping pace)",
                    UNKNOWN if k_churn not in (PASS, FAIL) else PASS if k_churn == PASS and m_churn else FAIL,
                    value={"m": m_churn, "cap": cg.get("churn")}))

    # B1, B2: the attempts and the PUT bytes within L1's limits.
    lim = {x: min(v, l1.get("limits", {}).get(x, v)) for x, v in budget.CEILINGS[c3.ceilings_name(l1["run_id"])].items()}
    att = max(T["att"], k.intents())
    rows.append(row("B1", "attempts within L's limit", _ok(att <= lim["max_attempts"]), value=att,
                    limit=lim["max_attempts"], planned=T["att"], lcap1=k.intents()))
    puts = T["L0"] + 1 + T["S4"] + T["churn_n"] + c3.HOLD_ATTEMPTS + c3.PROBE_ATTEMPTS + c3.SMOKE_ATTEMPTS
    pb = max(puts, k.intents("PUT")) * ss["object_size"]
    rows.append(row("B2", "PUT bytes within L's limit", _ok(pb <= lim["max_body_bytes"]), value=pb,
                    limit=lim["max_body_bytes"], planned=puts * ss["object_size"],
                    lcap1=k.intents("PUT") * ss["object_size"]))

    # OP: the operator, LM's scaled or LCAP1's measured.
    ko = (kres.get("operator_memory") or {}).get("bytes")
    ko = ko if _bytes(ko) is not None else None
    op = _max(T["op"], ko)
    rows.append(row("OP", "the operator's memory at L within 2.5 GiB", _ok(None if op is None else op <= OPERATOR_MAX),
                    value=op, limit=OPERATOR_MAX, lm=T["op"], lcap1=ko))
    return _record_l(m, k, l1_sha256, l1, ident, rows)


def _parse_size(text):
    """Bytes of a FoundationDB size (``remote.parse_memory``)."""
    from . import remote
    return remote.parse_memory(text)


def _record_l(m, k, l1_sha256, l1, ident, rows):
    rows = sorted(rows, key=lambda r: L_ORDER.index(r["n"]))
    return {"campaign_record": c3.campaign_record(c3.CAMPAIGN_L), "gate": L_GATE, "campaign": c3.CAMPAIGN_L,
            "m_run_id": m.run_id, "m_result_sha256": m.result_sha256, "cap_run_id": k.run_id,
            "cap_result_sha256": k.result_sha256, "s1_run_id": l1["run_id"], "s1_config_sha256": l1_sha256,
            "capacity_identity": ident, "rows": rows,
            "verdict": MET if [r["n"] for r in rows] == list(L_ORDER) and all(r["result"] == PASS for r in rows)
            else NOT_MET,
            "note": "LCAP1's data is used for this gate only, never for L's results"}


def write(record, path):
    """The record, canonical JSON; returns its sha256 (S1's approval names it)."""
    raw = (json.dumps(record, indent=1, sort_keys=True, default=str) + "\n").encode()
    with open(path, "xb") as f:
        f.write(raw)
    return hashlib.sha256(raw).hexdigest()


def main(argv=None):
    """``<M evidence dir> <CAP2 evidence dir> <S1 configuration> <capacity
    identity mapping> <record path>`` (offline; the record is never
    overwritten)."""
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["before-lcap1"]:
        return main_pre(argv[1:])
    if len(argv) != 5:
        print("usage: python3 -I -m r110.gate <M evidence> <CAP2 evidence> <S1 configuration> <capacity identity> "
              "<record>", file=sys.stderr)
        return 2
    out = os.path.realpath(argv[4])
    for d in argv[:2]:
        if os.path.commonpath([out, os.path.realpath(d)]) == os.path.realpath(d):
            print(f"the record is stored outside both evidence directories, not in {d}", file=sys.stderr)
            return 2
    try:
        rec = evaluate(*argv[:4])
    except ValueError as e:
        print(str(e), file=sys.stderr)
        return 2
    sha = write(rec, argv[4])
    print(json.dumps({"verdict": rec["verdict"], "record": argv[4], "sha256": sha,
                      "rows": {r["n"]: r["result"] for r in rec["rows"]}}, indent=1))
    return 0 if rec["verdict"] == MET else 1


def main_pre(argv):
    """``before-lcap1 <LM evidence dir> <LCAP1 configuration> <record path>``
    (offline; r110-l-plan.md §5; the record is never overwritten)."""
    if len(argv) != 3:
        print("usage: python3 -I -m r110.gate before-lcap1 <LM evidence> <LCAP1 configuration> <record>",
              file=sys.stderr)
        return 2
    out, d = os.path.realpath(argv[2]), os.path.realpath(argv[0])
    if os.path.commonpath([out, d]) == d:
        print(f"the record is stored outside the evidence directory, not in {argv[0]}", file=sys.stderr)
        return 2
    try:
        with open(argv[1], "rb") as f:
            raw = f.read()
        rec = evaluate_pre(argv[0], json.loads(raw), hashlib.sha256(raw).hexdigest())
    except (ValueError, OSError) as e:
        print(str(e), file=sys.stderr)
        return 2
    sha = write(rec, argv[2])
    print(json.dumps({"verdict": rec["verdict"], "record": argv[2], "sha256": sha,
                      "rows": {r["n"]: r["result"] for r in rec["rows"]}}, indent=1))
    return 0 if rec["verdict"] == MET else 1


if __name__ == "__main__":
    sys.exit(main())
