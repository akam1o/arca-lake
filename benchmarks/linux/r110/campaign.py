"""The third R-110 campaign (docs/verification/r110-next-plan.md): its run
IDs, its values, its approvals and its attempt ledger (T1, T2, T6, T7).

Run IDs (§7): ``r110-c3-m<n>-<UTC time>`` for the pre-measurement M (n 1
or 2) and ``r110-c3-s<n>-<UTC time>`` for the small-object stage S (n 1 to
3). The label (``m1``, ``m2``, ``s1``, ``s2``, ``s3``) names the run; the
time only tells attempts apart.

The attempt ledger (``ATTEMPTS`` in the evidence root, §7): one JSON line
per event, each naming its sequence number and the sha256 of the line
before it, appended under a lock and ``fsync``ed before anything else
happens. A ``contact`` line is written before a preflight's or a run's
first contact with a host: from then on the run's slot is consumed,
whatever follows (a failed preflight, an abort, an operator failure).
A run's preflight and the run itself share one slot (the same run ID).
At most ``MAX_RUNS`` run IDs, ever: a new session, a new time in the run
ID or a lost evidence directory adds none, because every slot rule is
read from the ledger and every ``r110-c3-*`` evidence entry in the root
must be in it. A ledger that cannot be read, whose chain is broken, or
that misses a run found in the evidence refuses everything (it is never
taken as empty). Order: M1 first; M2 only when M1 is not Complete, and
it takes S3's slot; S1 only after a Complete M; S2 after S1, S3 after S2.

M's outcome (§6.3) is ``Complete`` or ``Incomplete`` (or ``Not run``),
never ``Passed``; for the slot rules anything but a ledger ``verdict``
line whose saved ``result.json`` still has its recorded sha256 and says
``Complete`` is not Complete.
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

from . import budget, common, judge

CAMPAIGN = "r110-c3"
RUN_ID = re.compile(r"r110-c3-(m[12]|s[123])-([0-9]{8}T[0-9]{6}Z)")
MAX_RUNS = 4
ATTEMPTS = "r110-c3-attempts.jsonl"
GENESIS = "0" * 64
COMPLETE, INCOMPLETE, NOT_RUN = "Complete", "Incomplete", "Not run"
# Each run after the first names the run it follows (its rerun record).
PREVIOUS = {"m2": "m1", "s2": "s1", "s3": "s2"}
RERUN_FIELDS = ("previous_run_id", "cause", "change", "hypothesis")
PIN_ITEMS = ("archive", "tools")


def label(run_id):
    """``m1`` … ``s3`` for a run ID of this campaign, else None."""
    m = RUN_ID.fullmatch(run_id) if isinstance(run_id, str) else None
    if not m:
        return None
    try:
        datetime.datetime.strptime(m.group(2), "%Y%m%dT%H%M%SZ")
    except ValueError:
        return None
    return m.group(1)


def kind(run_id):
    """``m`` or ``s`` (None: not this campaign's)."""
    lb = label(run_id)
    return lb[0] if lb else None


def ceilings_name(run_id):
    """The name of this run's limits in ``budget.CEILINGS``."""
    return f"{CAMPAIGN}-{kind(run_id)}"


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
S_CEILINGS = {"l0": 69_000, "d1": 17_000, "stage4_max_new": 69_000, "l1": 34_000}
S_LIVE_CEILING = 138_000
S_CHURN_SECONDS = 5400
CHURN_WINDOW_S = 600

# M's work (§6.2): 2 x 10^4 objects created in all (the baseline probe's
# object, the two fills and the churn's PUTs) and 10^4 deletes (the churn's
# and the bulk deletes), live set at most 2 x 10^4.
M_SETTINGS = {"m_fill1": 9_999, "m_fill2": 7_000, "m_delete": 7_000, "churn_seconds": 600}
M_MAX_OBJECTS, M_MAX_DELETES, M_MAX_LIVE = 20_000, 10_000, 20_000

STAGE_MAX_S = {"1": 1800, "2": 1800, "3": 9000, "4": 12000, "5": 9000, "6": 6000, "7": 14400}
RUN_MAX_S = {"m": 4 * 3600, "s": 15 * 3600}
# The test directories (§9): the four allotments, the private
# FoundationDB's cap (at most 6 GiB) and 2 GiB of logs, samples and ledger.
FDB_DIR_CAP_MAX = 6 * GIB
TEST_DIR_EXTRA = 2 * GIB
# Free space (§9; T4, T5): every file system the run writes keeps max(10
# GiB, 20 % of its size) (the run stops below it; the preflight also asks
# the test-directory cap above it on the load host's data mount); the root
# of a host with a system FoundationDB keeps 7 % (10 % at the preflight);
# the evidence root at least 20 GiB at the preflight.
FREE_FLOOR_GIB, FREE_FLOOR_PCT = 10, 20
ROOT_STOP_PCT, ROOT_PREFLIGHT_PCT = 7, 10
EVIDENCE_MIN_FREE_GIB = 20


def shard_bytes_per_object(cfg_settings):
    """§12.1: the live payload one object adds over all nodes,
    ``(k + m) * ceil(ceil(b / k) / a) * a`` (integers only)."""
    s = cfg_settings
    return judge.shard_bytes_per_object(s["object_size"], s["k"], s["m"], EC_ALIGNMENT)


def s_values(r_b):
    """The S values from ``r_b`` (§4.2): ``{name: value}``; raises
    ``ValueError`` when R_b is outside the band, not an integer, or puts a
    value above its ceiling."""
    if isinstance(r_b, bool) or not isinstance(r_b, int):
        raise ValueError(f"r_b={r_b!r}: an integer count of records")
    lo, hi = R_B_BAND
    if not lo <= r_b <= hi:
        raise ValueError(f"r_b={r_b} outside [{lo}, {hi}]: back to the maintainer (§5.3)")
    out = {}
    for k, f in S_FRACTIONS.items():
        v = f * r_b
        out[k] = v.numerator // v.denominator
        if out[k] > S_CEILINGS[k]:
            raise ValueError(f"{k}={out[k]} from r_b={r_b} is above its ceiling {S_CEILINGS[k]} (§5.3): "
                             "refused, never clamped")
    out["max_live"] = 2 * out["l0"]
    if out["max_live"] > S_LIVE_CEILING:
        raise ValueError(f"live set {out['max_live']} above {S_LIVE_CEILING}")
    return out


def churn_floors(seconds, rate):
    """T8's floors: ``(overall, per window, windows)`` per operation (90 %,
    rounded up, exact arithmetic); None when the churn is not whole
    windows of positive rate."""
    s, r = judge._exact(seconds), judge._exact(rate)
    if s is None or r is None or s <= 0 or r <= 0 or s % CHURN_WINDOW_S:
        return None
    ceil = lambda f: -(-f.numerator // f.denominator)  # noqa: E731
    f = judge.CHURN_MIN_FRACTION
    return ceil(f * s * r), ceil(f * CHURN_WINDOW_S * r), int(s // CHURN_WINDOW_S)


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def validate(cfg, error):
    """The campaign's values in ``cfg`` (settings, limits, stage maxima,
    stop rules, judgement), never looser than the plan and only by its
    formulas; ``error(text)`` raises. Fills the limits left out with the
    plan's."""
    rid = cfg["run_id"]
    k = kind(rid)
    if cfg.get("campaign") != CAMPAIGN:
        error(f"campaign: {CAMPAIGN!r} for a run ID of the third campaign")
    s = cfg["settings"]
    for name, v in SETTINGS.items():
        got = s.get(name)
        if not _num(got) or got != v:
            error(f"setting {name}={got!r}: the plan's is {v}")
    if s["object_size"] > s["chunk_bytes"]:
        error("object_size above chunk_bytes: not one chunk (§12.1)")
    if k == "s":
        try:
            want = s_values(s.get("r_b"))
        except ValueError as e:
            error(str(e))
        for name in S_FRACTIONS:
            if s.get(name) != want[name]:
                error(f"setting {name}={s.get(name)!r}: the formula gives {want[name]} from r_b={s['r_b']}")
        if s.get("churn_seconds") != S_CHURN_SECONDS:
            error(f"churn_seconds: {S_CHURN_SECONDS}")
        live_max = want["max_live"]
    else:
        for name, v in M_SETTINGS.items():
            if s.get(name) != v:
                error(f"setting {name}={s.get(name)!r}: M's is {v}")
        live_max = M_MAX_LIVE
    extra = set(s) - set(SETTINGS) - (set(M_SETTINGS) if k == "m" else set(S_FRACTIONS) | {"r_b", "churn_seconds"})
    if extra:
        error(f"settings not in the plan: {sorted(extra)}")
    if churn_floors(s["churn_seconds"], s["churn_rate"]) is None:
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
        error(f"limit max_live={lim['max_live']} above {live_max} (2 x L0, §5.1)" if k == "s"
              else f"limit max_live={lim['max_live']} above M's {live_max}")
    mx = cfg["stage_max_s"]
    for st, v in STAGE_MAX_S.items():
        if not budget.valid_limit(mx.get(st, v)) or mx.get(st, v) > v:
            error(f"stage {st} maximum above the plan's {v} s")
    if set(mx) - set(STAGE_MAX_S):
        error("stage_max_s: stages 1 to 7 only")
    want_j = dict(judge.VALUES, shard_bytes_per_object=shard_bytes_per_object(s))
    j = cfg["judgement"]
    if j.get("shard_bytes_per_object") != want_j["shard_bytes_per_object"]:
        error(f"judgement.shard_bytes_per_object: {want_j['shard_bytes_per_object']} (§12.1), stated")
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
    sr = cfg["stop_rules"]
    g = sr.get("guard", {})
    if not (_num(g.get("min_free_gib")) and g["min_free_gib"] >= FREE_FLOOR_GIB
            and _num(g.get("min_free_pct")) and FREE_FLOOR_PCT <= g["min_free_pct"] <= 100):
        error(f"stop_rules.guard: min_free_gib >= {FREE_FLOOR_GIB} and min_free_pct >= {FREE_FLOOR_PCT} (§9, T4)")
    for name, low in (("root_min_free_pct_system_fdb", ROOT_STOP_PCT),
                      ("preflight_root_min_free_pct_system_fdb", ROOT_PREFLIGHT_PCT)):
        if not (_num(sr.get(name)) and low <= sr[name] <= 100):
            error(f"stop_rules.{name}: at least {low} (§9, T5)")
    if sr["preflight_root_min_free_pct_system_fdb"] < sr["root_min_free_pct_system_fdb"]:
        error("the preflight's root floor below the stop's")
    fcap = sr.get("fdb_dir_cap_bytes")
    if not (isinstance(fcap, int) and not isinstance(fcap, bool) and 0 < fcap <= FDB_DIR_CAP_MAX):
        error(f"stop_rules.fdb_dir_cap_bytes: the private FoundationDB's cap, at most {FDB_DIR_CAP_MAX}")
    cap = s["nodes"] * s["allotment_bytes"] + fcap + TEST_DIR_EXTRA
    if not (isinstance(sr.get("max_test_dir_bytes"), int) and 0 < sr["max_test_dir_bytes"] <= cap):
        error(f"stop_rules.max_test_dir_bytes: at most the allotments, the FoundationDB cap and 2 GiB ({cap})")


def judgement_values(cfg):
    """The values this run is judged with (``judge.VALUES`` and the
    configuration's, which ``validate`` allows only as the plan's)."""
    return dict(judge.VALUES, **cfg["judgement"])


def run_max_s(cfg):
    return RUN_MAX_S[kind(cfg["run_id"])]


def smoke_shares(cfg):
    """The smoke stage's sub-runs (``budget.SMOKE``'s attempts), each with
    at most one object's body per attempt."""
    size = cfg["settings"]["object_size"]
    return {n: {"max_attempts": v["max_attempts"], "max_body_bytes": v["max_attempts"] * size}
            for n, v in budget.SMOKE.items()}


def allocation(cfg):
    """``budget.allocate`` of a run's approved limits: its campaign's
    ceilings and smoke shares (the 0.2.0 ones for any other run)."""
    if label(cfg["run_id"]):
        return budget.allocate(cfg["limits"], budget.CEILINGS[ceilings_name(cfg["run_id"])], smoke_shares(cfg))
    return budget.allocate(cfg["limits"])


# -- approvals (§14; T1, T6) ----------------------------------------------------


class Refused(Exception):
    pass


def check_approval(a, cfg, tools_tree):
    """The campaign's part of an approval: this campaign and run, the
    configuration's archive, the final candidate, the tools' tree as
    computed now (T6), the plan's commit, C2's shard bytes, and a rerun
    record from the second run of a kind on. The ledger's rules are
    ``claim``'s."""
    lb = label(cfg["run_id"])
    if a.get("campaign") != CAMPAIGN or a.get("campaign_run") != lb:
        raise Refused(f"the approval is not for run {lb} of the {CAMPAIGN} campaign")
    if a.get("archive_sha256") != cfg["binary"]["archive_sha256"]:
        raise Refused("archive_sha256: the approval names another archive")
    if a.get("candidate") != "final":
        raise Refused("candidate: \"final\" (the published archive, §3)")
    if not isinstance(tools_tree, str) or a.get("tools_sha256") != tools_tree:
        raise Refused(f"tools_sha256: the approval names {a.get('tools_sha256')!r}, the tools here are "
                      f"{tools_tree!r} (T6)")
    if not re.fullmatch(r"[0-9a-f]{40}", str(a.get("plan_commit", ""))):
        raise Refused("plan_commit: the plan's commit (§3)")
    if a.get("shard_bytes_per_object") != cfg["judgement"].get("shard_bytes_per_object"):
        raise Refused("shard_bytes_per_object: as the configuration's (§12.1, §14 item 7)")
    if lb in PREVIOUS:
        r = a.get("rerun")
        if not isinstance(r, dict) or not all(isinstance(r.get(x), str) and r[x].strip() for x in RERUN_FIELDS):
            raise Refused(f"rerun: {', '.join(RERUN_FIELDS)} of the previous run, recorded before this one")
        if label(r["previous_run_id"]) != PREVIOUS[lb]:
            raise Refused(f"rerun.previous_run_id: run {PREVIOUS[lb]}'s ID")
    pc = a.get("pin_changes", [])
    if not isinstance(pc, list) or not all(
            isinstance(x, dict) and x.get("item") in PIN_ITEMS and isinstance(x.get("record"), str)
            and x["record"].strip() and re.fullmatch(r"[0-9a-f]{64}", str(x.get("from", ""))) for x in pc):
        raise Refused("pin_changes: [{item: archive|tools, from: sha256, record: the plan's §15 record}]")


# -- the attempt ledger ----------------------------------------------------------


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(root):
    """``(entries, last line's sha256)`` of the ledger in ``root``; raises
    ``Refused`` when it cannot be read, its chain is broken, or an
    ``r110-c3-*`` entry of the evidence root is not in it."""
    path = os.path.join(root, ATTEMPTS)
    entries, prev = [], GENESIS
    try:
        with open(path, "rb") as f:
            data = f.read()
    except FileNotFoundError:
        data = b""
    except OSError as e:
        raise Refused(f"the attempt ledger cannot be read: {e}") from None
    if data and not data.endswith(b"\n"):
        raise Refused("the attempt ledger's last line is torn: nothing is taken from it")
    for n, raw in enumerate(data.splitlines(keepends=True), 1):
        try:
            e = json.loads(raw)
        except ValueError:
            raise Refused(f"the attempt ledger's line {n} does not parse") from None
        if not isinstance(e, dict) or e.get("seq") != n or e.get("prev") != prev:
            raise Refused(f"the attempt ledger's line {n} breaks its chain")
        if e.get("event") not in ("contact", "verdict") or label(e.get("run_id")) is None:
            raise Refused(f"the attempt ledger's line {n} is not an event of this campaign")
        entries.append(e)
        prev = _sha(raw)
    known = {e["run_id"] for e in entries if e["event"] == "contact"}
    try:
        names = os.listdir(root)
    except FileNotFoundError:
        names = []
    for name in names:
        rid = name[:-len(".preflight.json")] if name.endswith(".preflight.json") else name
        if label(rid) is not None and rid not in known:
            raise Refused(f"{name} is in the evidence root but not in the attempt ledger: refused")
    return entries, prev


@contextlib.contextmanager
def locked(root):
    """The ledger's lock (one writer at a time; a second waits)."""
    if not os.path.isdir(root):
        os.makedirs(root)
    fd = os.open(os.path.join(root, ATTEMPTS + ".lock"), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _append(root, entries, prev, rec):
    line = (json.dumps(dict(rec, seq=len(entries) + 1, prev=prev), sort_keys=True) + "\n").encode()
    path = os.path.join(root, ATTEMPTS)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        if os.write(fd, line) != len(line):
            raise OSError("short write")
        os.fsync(fd)
    finally:
        os.close(fd)
    common.fsync_dir(root)


def runs(entries):
    """run ID -> {"label", "slot", "commands"} in the order of their first
    contact."""
    out = {}
    for e in entries:
        if e["event"] != "contact":
            continue
        r = out.setdefault(e["run_id"], {"label": label(e["run_id"]), "slot": len(out) + 1, "commands": [],
                                         "archive_sha256": e.get("archive_sha256"),
                                         "tools_sha256": e.get("tools_sha256")})
        r["commands"].append(e.get("command"))
    return out


def verdict(root, entries, run_id):
    """A run's outcome for the slot rules: the ledger's last ``verdict``
    for it, if its ``result.json`` still has the recorded sha256 and
    outcome; else Incomplete (an M run without a readable result is never
    Complete)."""
    vs = [e for e in entries if e["event"] == "verdict" and e["run_id"] == run_id]
    if not vs:
        return INCOMPLETE
    v = vs[-1]
    try:
        with open(os.path.join(root, run_id, "result.json"), "rb") as f:
            raw = f.read()
        res = json.loads(raw)
    except (OSError, ValueError):
        return INCOMPLETE
    if _sha(raw) != v.get("result_sha256") or not isinstance(res, dict) or res.get("outcome") != v.get("outcome"):
        return INCOMPLETE
    return v["outcome"]


def check_slot(root, entries, run_id, command):
    """The slot ``run_id`` takes (an int), or ``Refused`` (§7)."""
    lb = label(run_id)
    rs = runs(entries)
    if run_id in rs:
        if "run" in rs[run_id]["commands"]:
            raise Refused(f"{run_id} was run already: a run is never repeated")
        return rs[run_id]["slot"]
    by = {r["label"]: rid for rid, r in rs.items()}
    if lb in by:
        raise Refused(f"run {lb} took its slot as {by[lb]}: a new run ID adds none")
    if len(rs) >= MAX_RUNS:
        raise Refused(f"the campaign's {MAX_RUNS} runs are used")
    if lb == "m2":
        if "m1" not in by:
            raise Refused("m2 follows m1")
        if any(x in by for x in ("s1", "s2", "s3")):
            raise Refused("no M after an S run")
        if verdict(root, entries, by["m1"]) == COMPLETE:
            raise Refused("m1 is Complete: no second M")
    elif lb == "s1":
        m = by.get("m2") or by.get("m1")
        if m is None or verdict(root, entries, m) != COMPLETE:
            raise Refused("S1 needs a Complete M run (§6.3, §7)")
    elif lb in ("s2", "s3"):
        if PREVIOUS[lb] not in by:
            raise Refused(f"{lb} follows {PREVIOUS[lb]}")
        if lb == "s3" and "m2" in by:
            raise Refused("m2 took S3's slot (§7)")
    elif lb == "m1" and rs:
        raise Refused("m1 is the campaign's first run")
    return len(rs) + 1


def _pins(rs, approval, cfg_archive, tools_tree):
    """Every earlier run on the same archive and tools, unless the approval
    records the change (§3: a pinned item changed is a §15 record)."""
    changes = {(x["item"], x["from"]) for x in approval.get("pin_changes", [])}
    for rid, r in rs.items():
        for item, now in (("archive", cfg_archive), ("tools", tools_tree)):
            was = r.get(f"{item}_sha256")
            if was != now and (item, was) not in changes:
                raise Refused(f"{rid} ran on another {item} ({was}): a changed pin needs its §15 record in the "
                              "approval's pin_changes")


def claim(root, cfg, command, approval, tools_tree, approval_sha256, now_iso):
    """Under the ledger's lock: check the slot rules and the previous run's
    rerun record, then write the ``contact`` line, before the caller's first
    contact with a host. Returns the entry. Raises ``Refused``."""
    rid = cfg["run_id"]
    with locked(root):
        entries, prev = read(root)
        slot = check_slot(root, entries, rid, command)
        rs = runs(entries)
        _pins({k: v for k, v in rs.items() if k != rid}, approval, cfg["binary"]["archive_sha256"], tools_tree)
        lb = label(rid)
        if lb in PREVIOUS:
            r = approval["rerun"]
            by = {x["label"]: k for k, x in rs.items()}
            if by.get(PREVIOUS[lb]) != r["previous_run_id"]:
                raise Refused(f"rerun.previous_run_id: {by.get(PREVIOUS[lb])} is run {PREVIOUS[lb]}")
            try:
                rec = common.read_json(os.path.join(root, r["previous_run_id"], "rerun-record.json"))
            except (OSError, ValueError) as e:
                raise Refused(f"the rerun record of {r['previous_run_id']} not in its evidence: {e}") from None
            if not isinstance(rec, dict) or any(rec.get(x) != r[x] for x in RERUN_FIELDS):
                raise Refused("the rerun record in the previous run's evidence differs from the approval's")
        e = {"event": "contact", "run_id": rid, "label": lb, "slot": slot, "command": command, "at": now_iso,
             "archive_sha256": cfg["binary"]["archive_sha256"], "tools_sha256": tools_tree,
             "approval_sha256": approval_sha256}
        _append(root, entries, prev, e)
        return e


def record_verdict(root, run_id, outcome, result_path):
    """The run's outcome and its ``result.json``'s sha256, appended."""
    with open(result_path, "rb") as f:
        sha = _sha(f.read())
    with locked(root):
        entries, prev = read(root)
        if run_id not in runs(entries):
            raise Refused(f"{run_id} has no contact in the attempt ledger")
        _append(root, entries, prev, {"event": "verdict", "run_id": run_id, "outcome": outcome,
                                      "result_sha256": sha})


def known(root, run_id):
    """Whether ``run_id`` made contact (collect and teardown are only for
    those)."""
    entries, _ = read(root)
    return run_id in runs(entries)
