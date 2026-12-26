#!/usr/bin/env python3
"""The R-110 retest driver (plan §7, §9 P4): checks a run configuration,
and only with an approval runs the stages, keeps the evidence and judges.

  driver.py check CONFIG                      (the default: local only)
  driver.py preflight CONFIG --approval FILE --execute --evidence DIR
  driver.py run CONFIG --approval FILE --execute --evidence DIR
  driver.py collect CONFIG --approval FILE --execute --evidence DIR
  driver.py teardown CONFIG --approval FILE --execute --evidence DIR

``check`` validates CONFIG against the plan (nothing looser than its
values: limits, stage maxima, settings, stop rules, judgement values;
paths, ports, the binary's features) and prints the stages and their
steps. It never connects anywhere, starts a process or creates a
directory outside ``--evidence`` (which it does not use).

Every other command contacts the hosts, so it needs ``--execute`` and an
approval file (JSON, written by the approver, never by this tool):
``config_sha256`` (the sha256 of CONFIG's bytes: any change of the
configuration voids the approval), ``scope`` (``preflight``, ``run``,
``collect``, ``teardown``), ``window_start`` and ``window_end`` (ISO 8601
UTC; the command is refused outside), ``approved_by``; for a preflight or
a run of the 0.2.0 campaign (docs/verification/0.2.0-r110-plan.md §3,
§6) also ``campaign``, ``campaign_run``, ``candidate`` and, from the
second main run, ``rerun``. ``--evidence`` is the campaign's evidence
root: its ledger of main runs (``campaign_ledger``) and the preflight's
record (``<run id>.preflight.json``, every host's boot ID) that a run
needs. The example configuration in this directory is not approved.

Evidence before teardown (``evidence.py``): at a run's end, after the
safe stops, every file of the run on the host is saved under
``DIR/<run id>/private/host/`` and verified (sha256), with a manifest;
``collect`` does it again (a lost connection, a retry), resuming what is
already saved. ``teardown`` stops, collects, and removes the host's run
directories only when every process is confirmed stopped and the
collection is complete and verified; otherwise it keeps everything and
says why. A log over its cap keeps the run: ``--log-cap``,
``--log-total-cap``, ``--collect-deadline``, ``--inventory-timeout`` and
``--call-timeout`` set the collection's limits (recorded in the
manifest) for ``run``, ``collect`` and ``teardown``.

Stages (plan §7), each with its start condition, exit condition and
maximum time; a stage that ends any other way ends the run. The smoke
stage exercises the stop layers in a sub-run of its own (its own run
directory, budget and stop file): an intentional stop there never
touches the main run's budget or stop state. Any stop of the main run
(its stop file, by the load, the guard, the watchdog or this driver) is
recorded with its stage; the evidence collected so far is saved; the
judgement (``judge.py``) is computed from what exists. A run never
overwrites another's evidence: its directory is created exclusively.
"""

import argparse
import datetime
import hashlib
import json
import math
import os
import re
import sys

from . import accounting, budget, campaign as c3, candidate, cap, common, hostio, judge, ledger as ledger_mod

# The plan's values (docs/verification/phase-4.1-r110-retest-plan.md).
STAGE_MAX_S = {"1": 1800, "2": 1800, "3": 3600, "4": 3600, "5": 3600, "6": 6000, "7": 3600}
RUN_MAX_S = 7.5 * 3600
SETTINGS = {
    "nodes": 4,
    "allotment_bytes": 1 << 30,          # at most; 768 MiB allowed (plan §4.2)
    "segment_max_bytes": 64 << 20,
    "reclaim_retention_secs": 600,
    "reclaim_skew_secs": 60,
    "chunk_bytes": 1 << 20,
    "admission_max_chunk_bytes": 1 << 20,
    "object_size": 256 << 10,
    "l0": 4000,
    "d1": 1000,
    "stage4_max_new": 5000,
    "l1": 2000,
    "churn_seconds": 5400,
    "churn_rate": 1.0,
}
STOP_RULES = {"guard": {"min_free_gib": 3.0, "min_mem_mib": 1024.0, "heartbeat_timeout_s": 120.0},
              "preflight_free_gib": 12.2, "preflight_root_free_gib": 3.0}
SCOPES = ("preflight", "run", "collect", "teardown")
MAX_WINDOW_H = 24
# The 0.2.0 campaign (docs/verification/0.2.0-r110-plan.md): at most three
# main runs, numbered in the run ID; the 0.1.0 campaign's IDs, configurations
# and approvals are not taken for a preflight or a run (its leftovers can
# still be collected and torn down).
CAMPAIGN = "0.2.0"
CAMPAIGN_RUNS = 3
CAMPAIGN_RUN_ID = re.compile(r"r110-020-([1-9][0-9]*)-[0-9]{8}T[0-9]{6}Z")
LEGACY_RUN_ID = re.compile(r"r110-[0-9]{8}T[0-9]{6}Z")
RERUN_FIELDS = ("previous_run_id", "cause", "change", "hypothesis")
CANDIDATES = ("interim", "final")


def campaign_run(run_id):
    """The 0.2.0 campaign's main-run number of ``run_id``, or None."""
    m = CAMPAIGN_RUN_ID.fullmatch(run_id) if isinstance(run_id, str) else None
    return int(m.group(1)) if m else None


def run_max_s(cfg):
    """The plan's run time of ``cfg``'s campaign (the third: M's or S's)."""
    return c3.run_max_s(cfg) if c3.third(cfg["run_id"]) else RUN_MAX_S


def stage_max(cfg, stage):
    plan = c3.plan_stage_max_s(cfg["run_id"]) if c3.third(cfg["run_id"]) else STAGE_MAX_S
    return cfg["stage_max_s"].get(stage, plan[stage])


def limit_ceilings(cfg):
    """``budget.CEILINGS``' entry of ``cfg``'s campaign."""
    return budget.CEILINGS[c3.ceilings_name(cfg["run_id"])] if c3.third(cfg["run_id"]) else budget.DEFAULTS


allocation = c3.allocation


class ConfigError(Exception):
    pass


class NotApproved(Exception):
    pass


def check_path(name, p, depth=3):
    if not isinstance(p, str) or not p.startswith("/") or os.path.normpath(p) != p \
            or p.count("/") < depth or not re.fullmatch(r"[A-Za-z0-9/._-]+", p):
        raise ConfigError(f"{name}={p!r}: an absolute, normalised path {depth} levels deep")
    if any(part.startswith("p41") for part in p.split("/")):
        raise ConfigError(f"{name}: a directory of the retained cluster")


def validate(cfg, execute=False, legacy=False):
    """Raise ``ConfigError`` for anything missing or looser than the plan.
    ``execute``: the configuration is about to be run (preflight, run,
    teardown): a value left undetermined (``fdb_memory`` null) is refused.
    ``legacy``: a run of the 0.1.0 campaign is accepted too (``collect`` and
    ``teardown`` of its leftovers only)."""
    for k in ("run_id", "hosts", "load_host", "remote", "binary", "limits", "settings", "stage_max_s",
              "stop_rules", "judgement", "teardown"):
        if k not in cfg:
            raise ConfigError(f"{k} missing")
    n = campaign_run(cfg["run_id"])
    third = c3.third(cfg["run_id"])
    if n is None and third is None and not (
            legacy and isinstance(cfg["run_id"], str) and LEGACY_RUN_ID.fullmatch(cfg["run_id"])):
        raise ConfigError("run_id: r110-c3-<m1|m2|cap1|cap2|s1|s2|s3>-YYYYMMDDTHHMMSSZ (the third campaign), "
                          "r110-c4-<cap1|cap2|s1>-YYYYMMDDTHHMMSSZ (the fourth), "
                          "r110-rh-m-YYYYMMDDTHHMMSSZ (a rehearsal of its M), or "
                          "r110-020-<n>-YYYYMMDDTHHMMSSZ (the 0.2.0 campaign's main run n)")
    if n is not None:
        if not 1 <= n <= CAMPAIGN_RUNS:
            raise ConfigError(f"run_id: the 0.2.0 campaign has at most {CAMPAIGN_RUNS} main runs")
        if cfg.get("campaign") != CAMPAIGN:
            raise ConfigError(f"campaign: {CAMPAIGN!r} for a run ID of the 0.2.0 campaign")
    if third is not None and cfg["binary"].get("kind") not in candidate.KINDS:
        raise ConfigError(f"binary.kind: one of {candidate.KINDS}")
    if third is not None and cfg["binary"].get("kind") == candidate.KIND:
        # The third campaign's unpublished candidate H (§3, §15): its build
        # record on the load host, no archive.
        check_path("build_record_path", cfg["remote"].get("build_record_path"))
        if not re.fullmatch(r"[0-9a-f]{64}", str(cfg["binary"].get("record_sha256", ""))):
            raise ConfigError("binary.record_sha256: the sha256 of candidate H's build record")
        if "archive_sha256" in cfg["binary"]:
            raise ConfigError("binary.archive_sha256: none for an unpublished candidate (no archive)")
        if os.path.basename(cfg["remote"]["binary_path"]) != f"arca-lake-{cfg['binary'].get('commit')}":
            raise ConfigError("remote.binary_path: candidate H's own path, arca-lake-<commit> (never replaced in "
                              "place)")
    elif n is not None or third is not None:
        if not re.fullmatch(r"[0-9a-f]{64}", str(cfg["binary"].get("archive_sha256", ""))):
            raise ConfigError("binary.archive_sha256: the candidate archive the binary was extracted from")
        # 0.2.0 plan §5: the preflight extracts it on the load host.
        check_path("archive_path", cfg["remote"].get("archive_path"))
    if cfg["load_host"] not in cfg["hosts"]:
        raise ConfigError("load_host not among the hosts")
    r = cfg["remote"]
    for k in ("run_dir", "fdb_data"):
        check_path(k, r.get(k))
    check_path("data_mount", r.get("data_mount"), depth=2)
    check_path("binary_path", r.get("binary_path"))
    if r["run_dir"] == r["fdb_data"] or r["run_dir"].startswith(r["fdb_data"] + "/") \
            or r["fdb_data"].startswith(r["run_dir"] + "/"):
        raise ConfigError("run_dir and fdb_data overlap")
    if not (r["run_dir"].startswith(r["data_mount"] + "/") and r["fdb_data"].startswith(r["data_mount"] + "/")):
        raise ConfigError("the run's directories must be below the data mount")
    ports = r.get("ports", {})
    if not ports or not all(isinstance(v, int) and 1024 < v < 65536 for v in ports.values()) \
            or len(set(ports.values())) != len(ports):
        raise ConfigError("ports: distinct unprivileged integers")
    b = cfg["binary"]
    if b.get("features") != ["fdb"]:
        raise ConfigError("binary features: exactly [\"fdb\"] (a release build without fault-injection)")
    if not re.fullmatch(r"[0-9a-f]{40}", b.get("commit", "")) or not re.fullmatch(r"[0-9a-f]{64}", b.get("sha256", "")):
        raise ConfigError("binary: the full commit and sha256")
    if third is not None:
        # The third campaign's values (r110-next-plan.md §4–§6, §9, §12.1):
        # from its plan and formulas, never the 0.2.0 ones.
        def error(text):
            raise ConfigError(text)
        c3.validate(cfg, error)
        _guard_rules(cfg)
    else:
        _values_020(cfg)
    _rest(cfg, n, third, execute)
    return cfg


def _guard_rules(cfg):
    g = cfg["stop_rules"].get("guard", {})
    pg = STOP_RULES["guard"]
    if not all(budget.valid_limit(g.get(k)) for k in pg):
        raise ConfigError("guard stop rules: finite positive numbers")
    if g.get("min_free_gib", 0) < pg["min_free_gib"] or g.get("min_mem_mib", 0) < pg["min_mem_mib"] \
            or g.get("heartbeat_timeout_s", 1e9) > pg["heartbeat_timeout_s"]:
        raise ConfigError("guard stop rules looser than the plan's")


def _values_020(cfg):
    """The 0.2.0 campaign's values (and the 0.1.0 one's, for its
    leftovers), as before."""
    for k, v in cfg["limits"].items():
        if k not in budget.DEFAULTS or not budget.valid_limit(v) or v > budget.DEFAULTS[k]:
            raise ConfigError(f"limit {k}={v} above the plan's {budget.DEFAULTS.get(k)}")
    for k, v in budget.DEFAULTS.items():
        cfg["limits"].setdefault(k, v)
    s = cfg["settings"]
    for k, v in SETTINGS.items():
        got = s.get(k)
        if k == "allotment_bytes":
            if got not in (1 << 30, 768 << 20):
                raise ConfigError("allotment_bytes: 1 GiB, or 768 MiB (plan §4.2)")
        elif got != v:
            raise ConfigError(f"setting {k}={got}: the plan's is {v}")
    for k, v in STAGE_MAX_S.items():
        if not budget.valid_limit(cfg["stage_max_s"].get(k, v)) or cfg["stage_max_s"].get(k, v) > v:
            raise ConfigError(f"stage {k} maximum above the plan's {v} s")
    _guard_rules(cfg)
    for k, v in cfg["judgement"].items():
        if judge.VALUES.get(k) != v:
            raise ConfigError(f"judgement value {k}={v}: the plan's is {judge.VALUES.get(k)}")
    cap = s["nodes"] * s["allotment_bytes"] + (3 << 30)
    if not 0 < cfg["stop_rules"].get("max_test_dir_bytes", 0) <= cap:
        raise ConfigError(f"stop_rules.max_test_dir_bytes: at most the allotments plus 3 GiB ({cap})")


def _rest(cfg, n, third, execute):
    check_path("local_dir", cfg.get("local_dir"), depth=2)
    def listing_record(rr):
        return isinstance(rr, dict) and all(
            isinstance(k, str) and k.startswith("/") and os.path.normpath(k) == k
            and isinstance(d, str) and re.fullmatch(r"[0-9a-f]{64}", d) for k, d in rr.items())

    rr = cfg.get("retained_record")
    if n is not None or third is not None:
        # 0.2.0 plan §5: the retained directories of every host, each host
        # named (an empty record: none there; the preflight fails if it finds
        # one the record does not name).
        if not isinstance(rr, dict) or set(rr) != set(cfg["hosts"]) or not all(
                listing_record(v) for v in rr.values()):
            raise ConfigError("retained_record: every host -> {absolute directory -> sha256 of its listing} "
                              "(0.2.0 plan §5)")
    elif not rr or not listing_record(rr):
        raise ConfigError("retained_record: absolute directory -> sha256 of its listing (plan §10)")
    sf = cfg.get("system_fdb_hosts")
    if not isinstance(sf, list) or not sf or not set(sf) <= set(cfg["hosts"]):
        raise ConfigError("system_fdb_hosts: the hosts whose system FoundationDB is checked (plan §6.2)")
    opt = cfg.get("optional_checks", [])
    if not isinstance(opt, list) or not set(opt) <= {"kernel_log", "swap"}:
        raise ConfigError("optional_checks: a list of kernel_log, swap (declared and approved, never implied)")
    try:
        allocation(cfg)
    except ValueError as e:
        raise ConfigError(f"limits: {e}") from None
    mem = cfg.get("fdb_memory")
    if mem is None:
        if execute:
            raise ConfigError("fdb_memory undetermined: set the test FoundationDB's memory limit (preflight)")
    else:
        from .remote import FDB_DEFAULT_CACHE, parse_memory
        try:
            cache = parse_memory(cfg["fdb_cache_memory"]) if cfg.get("fdb_cache_memory") is not None \
                else FDB_DEFAULT_CACHE
            # fdbserver refuses to start otherwise ("--memory has to be
            # larger than --cache-memory").
            if parse_memory(mem) <= cache:
                raise ValueError(f"fdb_memory {mem} not above the cache memory ({cache >> 20} MiB)")
        except ValueError as e:
            raise ConfigError(str(e)) from None
    if cfg["teardown"] != {"scope": "run-directories-and-processes"}:
        raise ConfigError("teardown scope: the run's own directories and processes only")


def load_config(path, execute=False, legacy=False):
    with open(path, "rb") as f:
        raw = f.read()
    return validate(json.loads(raw), execute, legacy), hashlib.sha256(raw).hexdigest()


def campaign_ledger(root):
    """The campaign's main runs with evidence under ``root`` (0.2.0 plan
    §3): run number -> [{"run_id", "connected", "candidate",
    "archive_sha256"}]. An attempt is connected once its ``events.jsonl``
    exists (the driver writes it before its first contact with a host);
    the candidate and the archive are read from its saved approval (None:
    unreadable)."""
    out = {}
    try:
        names = sorted(os.listdir(root))
    except FileNotFoundError:
        return out
    for name in names:
        n, p = campaign_run(name), os.path.join(root, name)
        if n is None or not os.path.isdir(p):
            continue
        try:
            a = common.read_json(os.path.join(p, "approval.json"))
        except (OSError, ValueError):
            a = {}
        a = a if isinstance(a, dict) else {}
        out.setdefault(n, []).append({"run_id": name, "connected": os.path.exists(os.path.join(p, "events.jsonl")),
                                      "candidate": a.get("candidate"), "archive_sha256": a.get("archive_sha256")})
    return out


def check_campaign_approval(a, cfg, ledger, root):
    """The 0.2.0 campaign's part of an approval (0.2.0 plan §3): of this
    campaign, this main run, this candidate archive; main run n not made
    yet (no connected attempt in ``ledger``); from run 2 on, run n − 1 made,
    and its cause, change and hypothesis recorded with its evidence
    (``<root>/<previous run>/rerun-record.json``) and in the approval, the
    same; ``interim`` refused for the last run and after any final run."""
    run_n = campaign_run(cfg["run_id"])
    if a.get("campaign") != CAMPAIGN or a.get("campaign_run") != run_n:
        raise NotApproved(f"the approval is not for main run {run_n} of the {CAMPAIGN} campaign")
    if a.get("archive_sha256") != cfg["binary"]["archive_sha256"]:
        raise NotApproved("archive_sha256: the approval names another candidate archive")
    if a.get("candidate") not in CANDIDATES:
        raise NotApproved(f"candidate: one of {CANDIDATES}")
    made = [x["run_id"] for x in ledger.get(run_n, []) if x["connected"] and x["run_id"] != cfg["run_id"]]
    if made:
        raise NotApproved(f"main run {run_n} was already made ({', '.join(made)}): the next is {run_n + 1}")
    earlier = [x for k in range(1, run_n) for x in ledger.get(k, []) if x["connected"]]
    if a["candidate"] == "interim":
        if run_n == CAMPAIGN_RUNS:
            raise NotApproved(f"main run {run_n} is the last: kept for the final candidate")
        if any(x["candidate"] != "interim" for x in earlier):
            raise NotApproved("an earlier main run was on the final candidate (or its approval is unreadable): "
                              "no interim run after it")
    if run_n > 1:
        r = a.get("rerun")
        if not isinstance(r, dict) or not all(isinstance(r.get(k), str) and r[k].strip() for k in RERUN_FIELDS):
            raise NotApproved(f"rerun: {', '.join(RERUN_FIELDS)} of the previous run, recorded before this one")
        prev = [x["run_id"] for x in ledger.get(run_n - 1, []) if x["connected"]]
        if r["previous_run_id"] not in prev:
            raise NotApproved(f"rerun.previous_run_id: a made main run {run_n - 1} with its evidence in {root} "
                              f"(found: {prev})")
        try:
            rec = common.read_json(os.path.join(root, r["previous_run_id"], "rerun-record.json"))
        except (OSError, ValueError) as e:
            raise NotApproved(f"the rerun record of {r['previous_run_id']} not in its evidence: {e}") from None
        if not isinstance(rec, dict) or any(rec.get(k) != r[k] for k in RERUN_FIELDS):
            raise NotApproved("the rerun record in the previous run's evidence differs from the approval's")


def preflight_record_path(root, cfg):
    return os.path.join(root, cfg["run_id"] + ".preflight.json")


def preflight_boot_ids(root, cfg):
    """Every host's boot ID from this run's preflight record (0.2.0 plan
    §4.5): the watchdog's first reference, so that a reboot between the
    preflight and its first round is seen. Raises ``NotApproved`` without
    a record naming every host's."""
    try:
        rec = common.read_json(preflight_record_path(root, cfg))
        ids = {h: rec["checks"][f"host {h}"]["boot_id"] for h in cfg["hosts"]}
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise NotApproved(f"no preflight record with every host's boot ID for {cfg['run_id']}: {e!r}") from None
    if rec.get("run_id") != cfg["run_id"] or not all(isinstance(v, str) and v for v in ids.values()):
        raise NotApproved("the preflight record names another run or lacks a boot ID")
    return ids


def check_approval(path, config_sha, scope, now, duration_s=0, campaign=None, tools_tree=None):
    """Raise ``NotApproved`` unless the approval names this configuration,
    this scope and a window containing ``now`` (an aware datetime).
    ``campaign``: ``(cfg, evidence root)`` of a preflight or run of the
    0.2.0 campaign (``check_campaign_approval``) or of the third
    (``campaign.check_approval``, with ``tools_tree``: the tools' sha256
    computed now, T6; its ledger is ``campaign.claim``'s)."""
    if not path:
        raise NotApproved("no approval file")
    try:
        a = common.read_json(path)
    except (OSError, ValueError) as e:
        raise NotApproved(f"approval unreadable: {e}") from None
    if a.get("config_sha256") != config_sha:
        raise NotApproved("the approval names another configuration")
    sc = a.get("scope")
    if not isinstance(sc, list) or not all(isinstance(x, str) and x in SCOPES for x in sc):
        raise NotApproved(f"scope: a list of {SCOPES}")
    if scope not in sc:
        raise NotApproved(f"the approval does not cover {scope}")
    if not a.get("approved_by"):
        raise NotApproved("approved_by missing")
    if campaign is not None and c3.label(campaign[0]["run_id"]):
        try:
            c3.check_approval(a, campaign[0], tools_tree)
        except c3.Refused as e:
            raise NotApproved(str(e)) from None
    elif campaign is not None and c3.rehearsal(campaign[0]["run_id"]):
        try:
            c3.check_rehearsal_approval(a, campaign[0], tools_tree)
        except c3.Refused as e:
            raise NotApproved(str(e)) from None
    elif campaign is not None:
        check_campaign_approval(a, campaign[0], campaign_ledger(campaign[1]), campaign[1])
    try:
        w0 = datetime.datetime.fromisoformat(a["window_start"])
        w1 = datetime.datetime.fromisoformat(a["window_end"])
    except (KeyError, ValueError) as e:
        raise NotApproved(f"window: {e}") from None
    if w0.tzinfo is None or w1.tzinfo is None:
        raise NotApproved("window times need a time zone")
    if not w0 < w1 or w1 - w0 > datetime.timedelta(hours=MAX_WINDOW_H):
        raise NotApproved(f"the window must end after it starts, within {MAX_WINDOW_H} h")
    if not w0 <= now <= w1:
        raise NotApproved(f"now ({now.isoformat()}) is outside the approved window")
    end = now + datetime.timedelta(seconds=duration_s)
    if end > w1:
        raise NotApproved(f"the {scope} would end ({end.isoformat()}) after the approved window")
    return a


BASE_KEY = "base-probe"


def live_limit(result, kind):
    """A hold or probe step's ticks skipped for a full live set, from its
    result; None when the result was not read."""
    if not isinstance(result, dict) or not isinstance(result.get("counts", {}), dict):
        return None
    return result.get("counts", {}).get(f"{kind}-live-limit", 0)


def _rehearsal_operations(records, keys, start, now, method, allowed):
    """Single-attempt simulation: bind every planned key to its own outcome."""
    remaining = set(keys)
    if not remaining or len(remaining) != len(keys):
        return None
    ids = set()
    for r in records:
        if r.get("type") in ("intent", "outcome") and type(r.get("op_id")) is not int:
            return None
        if r.get("type") == "intent" and r.get("stage") == "4" and r.get("op") == method:
            ids.add(r["op_id"])
    if len(ids) != len(keys):
        return None
    intents, outcomes = {}, {}
    for record in records:
        op = record.get("op_id")
        if record.get("type") not in ("intent", "outcome") or op not in ids:
            continue
        t = record.get("wall_ms")
        if (type(t) is not int or not start <= t <= now
                or type(record.get("attempt")) is not int or record["attempt"] != 1):
            return None
        if record.get("type") == "intent":
            key = record.get("key")
            if (op in intents or record.get("kind") != "op" or not isinstance(key, str) or key not in remaining
                    or record.get("stage") != "4" or record.get("op") != method):
                return None
            remaining.remove(key)
            intents[op] = t
        elif (record.get("type") == "outcome" and record.get("result") in allowed
              and op in intents and op not in outcomes and t >= intents[op]):
            outcomes[op] = (t, record["result"])
        else:
            return None
    if remaining or outcomes.keys() != ids:
        return None
    return min(intents.values()), list(outcomes.values())


def rehearsal_d1_window(records, keys, start, now):
    bound = _rehearsal_operations(records, keys, start, now, "DELETE", ("ack",))
    if bound is None:
        return None
    first, outcomes = bound
    return first, max(t for t, _ in outcomes)


def rehearsal_fill_complete(records, step, result, start, now):
    """Require a terminal refusal span corroborated by the simulated PUT ledger."""
    if (not isinstance(result, dict) or result.get("error") or result.get("headroom_reached")
            or result.get("refusal_reached") is not True or not isinstance(result.get("counts"), dict)):
        return False
    counts = result["counts"]
    ack, refused = counts.get("op-PUT-ack", 0), counts.get("op-PUT-refused")
    if (type(ack) is not int or type(refused) is not int or ack < 0 or refused < 2
            or ack + refused > step["max_new"]
            or any(k.startswith("op-PUT-") and k not in ("op-PUT-ack", "op-PUT-refused") for k in counts)):
        return False
    keys = [f"{step['prefix']}{i:06d}" for i in range(ack + refused)]
    bound = _rehearsal_operations(records, keys, start, now, "PUT", ("ack", "refused"))
    if bound is None:
        return False
    _, outcomes = bound
    acks = [t for t, result in outcomes if result == "ack"]
    # A simultaneous ACK makes the start ambiguous. Require both refusal
    # endpoints strictly after the last successful completion.
    last = max(acks, default=start - 1)
    tail = [t for t, result in outcomes if result == "refused" and t > last]
    return len(acks) == ack and len(tail) >= 2 and max(tail) - min(tail) >= step["refused_for"] * 1000


def rehearsal_quiet(samples, nodes, floor, now, interval_ms):
    """Corroborate quiet with reads wholly inside the window (the
    refusal-first order's quiet point, live or rehearsed)."""
    required = {node: cap.PENDING for node in nodes}
    required[cap.CONTROLLER] = "arca_controller_gc_backlog"
    latest = {}
    seen = set()
    for sample in samples:
        target = sample.get("target")
        key = required.get(target)
        if not key or sample.get("status") not in ("ok", "partial") or key not in sample["values"]:
            continue
        end = sample.get("ended_wall_ms")
        if type(end) not in (int, float) or not math.isfinite(end) or end > now:
            return False
        if end < max(floor, now - interval_ms):
            continue
        start = sample.get("started_wall_ms")
        if type(start) not in (int, float) or not floor <= start <= end:
            return False
        if (target, end) in seen:
            return False
        seen.add((target, end))
        if target not in latest or latest[target][0] < end:
            latest[target] = (end, sample["values"][key]["value"])
    return len(latest) == len(required) and all(value == 0 for _, value in latest.values())


def rehearsal_hold_limit(result, elapsed_ms, interval_s):
    """Fake-clock hold: every scheduled tick needs a known PUT outcome."""
    if not isinstance(result, dict) or result.get("error") or not isinstance(result.get("counts"), dict):
        return None
    counts = result["counts"]
    skipped = counts.get("hold-live-limit", 0)
    if type(skipped) is not int or skipped < 0:
        return None
    if skipped:
        return skipped
    # A tick at dispatch, then one per interval strictly before step_done.
    # Use the driver's clock, not a truncated step's self-reported duration.
    attempts = result.get("attempts")
    if (elapsed_ms <= 0 or type(attempts) is not int
            or attempts != math.ceil(elapsed_ms / (interval_s * 1000))):
        return None
    outcomes = {k: v for k, v in counts.items() if k.startswith("op-PUT-")}
    if (any(k not in ("op-PUT-ack", "op-PUT-refused") or type(v) is not int or v < 0
            for k, v in outcomes.items()) or sum(outcomes.values()) != attempts):
        return None
    return 0


def rehearsal_hold_complete(records, result, start, stop, observed, interval_s=1, prefix="h"):
    """Match a simulated hold's ledger slice to dispatch slots and reported outcomes."""
    if rehearsal_hold_limit(result, stop - start, interval_s) != 0:
        return False
    if len(records) != 2 * result["attempts"] or observed < stop:
        return False
    seen = set()
    counts = {"ack": 0, "refused": 0}
    previous = start
    interval = interval_s * 1000
    for tick, (intent, outcome) in enumerate(zip(records[::2], records[1::2], strict=True)):
        op = intent.get("op_id")
        if (intent.get("type") != "intent" or intent.get("stage") != "4" or intent.get("kind") != "op"
                or intent.get("op") != "PUT" or intent.get("key") != f"{prefix}{tick:06d}"
                or type(op) is not int or op in seen or outcome.get("type") != "outcome"
                or type(outcome.get("op_id")) is not int or outcome["op_id"] != op
                or outcome.get("result") not in ("ack", "refused")
                or any(type(r.get("wall_ms")) is not int or type(r.get("attempt")) is not int
                       or r["attempt"] != 1 for r in (intent, outcome))):
            return False
        due = start + tick * interval
        if not (max(previous, due) <= intent["wall_ms"] < min(stop, due + interval)
                and intent["wall_ms"] <= outcome["wall_ms"] <= observed):
            return False
        previous = outcome["wall_ms"]
        seen.add(op)
        counts[outcome["result"]] += 1
    return all(result["counts"].get(f"op-PUT-{k}", 0) == v for k, v in counts.items())


def hold_ledger_complete(records, result, sent_ms, interval_s=1, prefix="h"):
    """The live hold's ledger against its result (the refusal-first order):
    one never-retried PUT intent per tick, key ``prefix`` + the tick, a
    fresh operation, at or after the step was sent, each tick dispatched in
    its slot of the load's fixed schedule (from the first tick, within
    ``accounting.DELTA_MS`` of clock slew, never before the previous
    outcome) and its outcome an ACK or a refusal; the counts equal the
    result's. The load's schedule starts on its own clock, so the slots are
    anchored at the first intent, not at the driver's send."""
    if not isinstance(result, dict) or result.get("error") or not isinstance(result.get("counts"), dict):
        return False
    n = result.get("attempts")
    if type(n) is not int or n < 1 or result["counts"].get("hold-live-limit", 0):
        return False
    def held(r):
        return r.get("stage") == "4" and str(r.get("key") or "").startswith(prefix)

    intents = [r for r in ledger_mod.of_type(records, "intent") if held(r)]
    # Operations of every other step: a hold tick never reuses one (only
    # the hold's op_ids are kept, L-T5).
    ops = {r.get("op_id") for r in intents if type(r.get("op_id")) is int}
    prior = {r.get("op_id") for r in ledger_mod.of_type(records, "intent") if not held(r) and r.get("op_id") in ops}
    if len(intents) != n:
        return False
    outcomes = {}
    for r in ledger_mod.of_type(records, "outcome"):
        if r.get("op_id") in ops:
            outcomes.setdefault((r.get("op_id"), r.get("attempt")), []).append(r)
    interval, slew = interval_s * 1000, accounting.DELTA_MS
    counts, seen, previous = {"ack": 0, "refused": 0}, set(), None
    intents.sort(key=lambda r: (r.get("wall_ms") if type(r.get("wall_ms")) is int else -1))
    t0 = intents[0].get("wall_ms")
    for tick, intent in enumerate(intents):
        op, t = intent.get("op_id"), intent.get("wall_ms")
        out = outcomes.get((op, 1), [])
        if (intent.get("kind") != "op" or intent.get("op") != "PUT" or intent.get("key") != f"{prefix}{tick:06d}"
                or intent.get("attempt") != 1 or type(op) is not int or op in seen or op in prior
                or type(t) is not int or t < sent_ms or len(out) != 1 or out[0].get("result") not in counts
                or type(out[0].get("wall_ms")) is not int or out[0]["wall_ms"] < t):
            return False
        due = t0 + tick * interval
        if not due - slew <= t < due + interval + slew or (previous is not None and t < previous):
            return False
        previous = out[0]["wall_ms"]
        seen.add(op)
        counts[out[0]["result"]] += 1
    reported = {k: v for k, v in result["counts"].items() if k.startswith("op-PUT-")}
    return set(reported) <= {"op-PUT-ack", "op-PUT-refused"} and \
        all(reported.get(f"op-PUT-{k}", 0) == v for k, v in counts.items())


def churn_end(result, planned_seconds, rate):
    """The churn step's end as the load reported it: its reason, iterations
    and seconds, and ``done`` only when it ran its planned schedule
    (``schedule-done``, the planned seconds elapsed, at least
    ``judge.churn_floor`` iterations made, no error). An
    iteration counts when its PUT and its DELETE (when one was due) were
    made, whatever their outcome. A result not read gives ``end_reason``
    None."""
    r = result if isinstance(result, dict) else {}
    out = {"end_reason": r.get("end_reason"), "iterations": r.get("iterations"), "seconds": r.get("seconds"),
           "planned_seconds": planned_seconds, "rate": rate,
           "min_iterations": judge.churn_floor(planned_seconds, rate),
           "error": r.get("error"), "result_read": isinstance(result, dict),
           # T8's time base: the load's clock (its ledger's).
           "start_wall_ms": r.get("start_wall_ms"), "end_wall_ms": r.get("end_wall_ms"),
           "monotonic_s": r.get("monotonic_s"), "delete_skipped": r.get("delete_skipped")}
    num = lambda v: isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)  # noqa: E731
    out["done"] = bool(out["end_reason"] == "schedule-done" and not out["error"]
                       and num(out["seconds"]) and out["seconds"] >= planned_seconds
                       and out["min_iterations"] is not None
                       and num(out["iterations"]) and out["iterations"] >= out["min_iterations"])
    return out


def m_stages(cfg):
    """The pre-measurement M's stages (r110-next-plan.md §6; a pure
    description): the fills to 10^4 and to 2 x 10^4 live objects (M1's
    and M2's points with the empty cluster; every PUT of a new key before
    any delete), the bulk deletes, the churn at S's planned rate for one
    600 s window (M4; its PUTs write again keys the bulk deletes removed,
    so 2 x 10^4 objects in all), the 10^4 deletes' reclaim chain (M5), the
    verification of every key, the manifests and the scrub of every group
    (M4, M6)."""
    s, rate = cfg["settings"], c3.step_rate(cfg, "m")
    a, b = s["m_fill1"], s["m_fill1"] + s["m_fill2"]
    return [
        {"stage": "1", "name": "preflight", "max_s": stage_max(cfg, "1"), "steps": []},
        {"stage": "2", "name": "smoke", "max_s": stage_max(cfg, "2"), "steps": []},
        {"stage": "3", "name": "M: fill to 10^4 objects", "max_s": stage_max(cfg, "3"),
         "steps": [{"kind": "create-bucket"}, {"kind": "put", "keys": [f"b{i:05d}" for i in range(a)], "rate": rate},
                   {"keys": [BASE_KEY], "kind": "put"}]},
        {"stage": "4", "name": "M: fill", "max_s": stage_max(cfg, "4"),
         "steps": [{"kind": "put", "keys": [f"b{i:05d}" for i in range(a, b)], "rate": rate}]},
        {"stage": "5", "name": "M: deletes", "max_s": stage_max(cfg, "5"),
         "steps": [{"kind": "delete", "keys": f"the {s['m_delete']} oldest fill keys", "rate": rate}]},
        {"stage": "6", "name": "M: churn and the deletes' reclaim", "max_s": stage_max(cfg, "6"),
         "steps": [{"kind": "churn", "keys": f"the first {s['churn_seconds'] * s['churn_rate']} keys deleted",
                    "seconds": s["churn_seconds"], "rate": s["churn_rate"], "min_live": 0}]},
        {"stage": "7", "name": "M: verification, manifests and scrub", "max_s": stage_max(cfg, "7"),
         "steps": [{"kind": "verify"}, {"kind": "finish"}]},
    ]


def stages(cfg):
    """The stages and the load steps each sends (a pure description)."""
    if c3.kind(cfg["run_id"]) == "m":
        return m_stages(cfg)
    s, mx = cfg["settings"], cfg["stage_max_s"]
    mx = {k: stage_max(cfg, k) for k in STAGE_MAX_S}
    l0 = [f"b{i:05d}" for i in range(s["l0"])]
    d1 = l0[: s["d1"]]
    more = l0[s["d1"]: s["d1"] + (s["l0"] - s["d1"] - s["l1"])]
    return [
        {"stage": "1", "name": "preflight", "max_s": mx.get("1", STAGE_MAX_S["1"]), "steps": []},
        {"stage": "2", "name": "smoke", "max_s": mx.get("2", STAGE_MAX_S["2"]), "steps": []},
        {"stage": "3", "name": "fill and baseline", "max_s": mx.get("3", STAGE_MAX_S["3"]),
         "steps": [{"kind": "create-bucket"}, {"kind": "put", "keys": l0, "rate": c3.step_rate(cfg, "fill")},
                   # The baseline probe's own object: never deleted by the test.
                   {"kind": "put", "keys": [BASE_KEY]}]},
        {"stage": "4", "name": "pressure", "max_s": mx.get("4", STAGE_MAX_S["4"]),
         "steps": [{"kind": "delete", "keys": d1, "rate": c3.step_rate(cfg, "d1")},
                   # The live set's last slots kept for the hold's and the probes'
                   # attempts (one per worker), inside the plan's 8,000.
                   {"kind": "put-until-refused", "prefix": "p", "max_new": s["stage4_max_new"],
                    "rate": c3.step_rate(cfg, "refused"),
                    "live_headroom": 4,
                    "refused_for": 30},
                   {"kind": "hold", "prefix": "h", "interval": 1.0, "until": "driver"}]},
        {"stage": "5", "name": "drain and recovery", "max_s": mx.get("5", STAGE_MAX_S["5"]),
         "steps": [{"kind": "probe", "prefix": "q", "put": True, "interval": 10.0,
                    "until": "driver", "background": True},
                   {"kind": "delete", "keys": "stage-4 keys + " + str(len(more)) + " baseline",
                    "rate": c3.step_rate(cfg, "drain")}]},
        {"stage": "6", "name": "steady churn", "max_s": mx.get("6", STAGE_MAX_S["6"]),
         "steps": [{"kind": "churn", "prefix": "c", "seconds": s["churn_seconds"], "rate": s["churn_rate"],
                    "min_live": s["l1"]}]},
        {"stage": "7", "name": "integrity and evidence", "max_s": mx.get("7", STAGE_MAX_S["7"]),
         "steps": [{"kind": "verify"}, {"kind": "finish"}]},
    ]


class Evidence:
    """The run's evidence directory, created exclusively (never reused)."""

    def __init__(self, root, run_id):
        os.makedirs(root, exist_ok=True)
        self.dir = os.path.join(root, run_id)
        os.mkdir(self.dir)  # FileExistsError: a run's evidence is never overwritten
        self.events = os.path.join(self.dir, "events.jsonl")
        self.failures = []

    def event(self, wall_ms, what, **kw):
        with open(self.events, "a") as f:
            f.write(json.dumps(dict(kw, wall_ms=wall_ms, event=what), sort_keys=True) + "\n")
            f.flush()
            os.fsync(f.fileno())

    def save(self, name, obj):
        try:
            common.atomic_write_json(os.path.join(self.dir, name), obj)
            return True
        except OSError as e:
            self.failures.append(f"{name}: {e}")
            return False


FINAL_STOP_ROUNDS = 2  # retries of the unconfirmed final stops


def stop_confirmed(v):
    """A stop verdict (``proc.stop_identified`` through remote.STOP, or the
    watchdog's) that confirms the process is not running: stopped, gone, or
    not started (STOP answers it only when started.list exists and does not
    name it)."""
    return isinstance(v, dict) and v.get("verdict") in ("stopped", "gone", "not-started")


def gone_verdicts(v):
    """Every "gone" stop verdict in a final stops' record, at any depth."""
    if isinstance(v, dict):
        if v.get("verdict") == "gone":
            yield v
        for x in v.values():
            yield from gone_verdicts(x)
    elif isinstance(v, list):
        for x in v:
            yield from gone_verdicts(x)


def services_problems(svc, setup_started):
    """name -> problem of a ``stop_services`` result: a failed listing, a
    missing started.list after setup, a service started and not
    accounted for, any verdict that is not a confirmed stop. An empty
    listing is confirmed only when nothing was ever set up."""
    if not isinstance(svc, dict) or "error" in svc:
        return {"stop_services": (svc or {}).get("error", "no result") if isinstance(svc, dict) else "no result"}
    listing = svc.get("listing") or {}
    if "error" in listing:
        return {"listing": listing["error"]}
    out = {}
    if not listing.get("exists"):
        if setup_started:
            out["listing"] = "the services directory is missing after setup"
        return out
    started = listing.get("started")
    if started is None:
        out["listing"] = "started.list is missing"
        return out
    if setup_started and not started:
        out["listing"] = "started.list is empty after setup"
    verdicts = svc.get("verdicts") or {}
    for name in started:
        if not name.startswith(("guard", "sampler", "sentinel")) and name + ".json" not in verdicts:
            out[name + ".json"] = "started, no stop verdict"
    for n, v in verdicts.items():
        if not stop_confirmed(v):
            out[n] = v
    return out


# Plan §7: D1's chain (GC grace 600 s, a GC interval, the retention 600 s,
# a reclaim interval: about 25 min) before the GC and reclaim gauges can
# mean "done"; before it, 0 pending records is only "not retired yet".
CHAIN_S = judge.VALUES["d1_chain_s"]
SETTLE_S = 180  # three compaction passes after the last reclaim (§8 C2)
# Plan v3 §7 stage 7: the controller's orphan age (900 s) and two reconcile
# intervals (2 x 300 s) after stage 6's end before the scrub; the scrub keeps
# this reserve of the stage's time.
SETTLE7_S = 1500
SCRUB_RESERVE_S = 900
DRAIN_OBSERVE_S = 1800  # §6.2: observe the drain after a stop that is not a resource danger
STRICT_WAIT_S = 120  # 0.2.0 plan §4.2: the nodes strict before stage 3's first write
# Stage 2 of the third campaign: every sampler target read fresh within
# three sampling intervals of the cluster's start, before any load.
TARGETS_WAIT_S = 3 * judge.VALUES["interval_s"]
COLLECT_S = 1800  # the host's evidence at the run's end (after the stops); a teardown collects again


class Run:
    """The stage engine over a ``cluster`` (an object with the methods used
    below; ``SshCluster`` for hosts, a fake in tests). Polls every
    ``poll_s``; every wait has its stage's maximum. Marks of the timeline
    are on the load host's clock (the samples' and the ledger's): the
    driver's wall clock plus the offset measured at each stage's start."""

    def __init__(self, cfg, cluster, evidence, clock=None, poll_s=15.0, collect=None):
        self.cfg, self.c, self.ev = cfg, cluster, evidence
        self.collect_kw = dict({"deadline_s": COLLECT_S}, **(collect or {}))
        self.clock = clock or common.Clock()
        self.poll_s = poll_s
        # This driver records the hold's and the probes' skipped ticks (a
        # timeline without the mark is the 0.2.0 driver's: judge.ticks_sent).
        # It also records the baseline probe's end (judge.baseline_probe_lost)
        # and how the churn ended (judge.churn_not_done).
        self.tl = {"clock_offsets": [], "skipped_ticks_recorded": True, "baseline_probe_recorded": True,
                   "churn_end_recorded": True,
                   # The churn the run's configuration plans (judge.churn_not_done
                   # checks the churn's own record against it).
                   "churn_planned": {"seconds": cfg["settings"]["churn_seconds"],
                                     "rate": cfg["settings"]["churn_rate"]}}
        if campaign_run(cfg["run_id"]) is not None:
            # The judge applies the 0.2.0 plan's amendments to this timeline.
            self.tl["campaign"] = CAMPAIGN
        self.kind = c3.kind(cfg["run_id"])
        if self.kind:
            # The third campaign (the 0.2.0 amendments too): an S run judged
            # by the criteria, an M run by its measurements only, CAP1 by
            # its capacity analysis (never judged, cap.judge_cap).
            self.tl["campaign"] = c3.campaign_of(cfg["run_id"])
            self.tl["kind"] = self.kind
            if c3.rehearsal(cfg["run_id"]):
                # Never a run of the campaign (§15 "Rehearsal of M's stages"): its
                # evidence never reads as an M's (judge.judge_m: never
                # Complete; campaign.derive_r_b refuses it). The engine is
                # M's all the same (self.kind).
                self.tl.update(campaign=c3.REHEARSAL, kind="rehearsal", rehearsal=True)
            # The binary under test as evidence and results name it (§3): the
            # unpublished candidate H is never called a published release.
            self.tl["binary"] = {k: cfg["binary"].get(k) for k in ("kind", "commit", "sha256", "record_sha256",
                                                                  "archive_sha256")}
            self.tl["binary"]["label"] = candidate.label(cfg["binary"])
            if self.kind in c3.S_KINDS and cfg["settings"].get("churn_window_s") == c3.CHURN_WINDOW_S:
                # T8: stage 6 established only with its planned PUTs and
                # DELETEs, overall and per 600 s window (judge.churn_windows);
                # an S configuration states its windows (campaign.validate).
                self.tl["churn_windows_required"] = True
        self.stop = None
        self.current = None
        self.offset_ms = 0
        self.iv_ms = judge.VALUES["interval_s"] * 1000
        # The chains' waits: the plan's, or a rehearsal's shorter ones.
        self.times = c3.times(cfg) or {"chain_s": CHAIN_S, "settle7_s": SETTLE7_S, "scrub_reserve_s": SCRUB_RESERVE_S}
        self.start = self.clock.monotonic()
        # The run's time: the approved limit (never above the plan's 7.5 h),
        # counted once from the run's start, never reset by a stage.
        self.run_max = min(run_max_s(cfg), cfg["limits"].get("run_seconds", run_max_s(cfg)))
        self._prot_n, self._prot_seen = 0, None
        self._why, self._last_blocking = [], None
        self.hostio_factory = hostio.HostIo

    def remaining(self):
        return max(0.0, self.run_max - (self.clock.monotonic() - self.start))

    def host_ms(self):
        return self.clock.wall_ms() + self.offset_ms

    def _offset(self, stage):
        self.offset_ms = int(self.c.clock_offset_ms())
        self.tl["clock_offsets"].append({"stage": stage, "offset_ms": self.offset_ms})

    def _stopped(self, stage):
        if self.stop:
            return True
        rec = self.c.stop_record()
        if rec:
            self.stop = dict(rec, stage=stage)
            self._stop_event()
            return True
        if self.clock.monotonic() - self.start >= self.run_max:
            self._stop(stage, "run-deadline")
            return True
        return False

    def _stop(self, stage, reason, **detail):
        try:
            self.c.write_stop(reason)
            rec = self.c.stop_record() or {"reason": reason}
        except Exception as e:  # noqa: BLE001 - the stop is recorded whatever happens
            self.ev.failures.append(f"write_stop: {e}")
            rec = {"reason": reason}
        self.stop = dict(rec, stage=stage, **detail)
        self._stop_event()

    def _stop_event(self):
        """The stop in the events, its record's own time kept apart: a stop
        record carries ``wall_ms`` (run r110-20261122T162239Z: the
        watchdog's record made the event call fail, and every stop path
        with it)."""
        rec = {k: v for k, v in self.stop.items() if k != "wall_ms"}
        self.ev.event(self.clock.wall_ms(), "stop", record_wall_ms=self.stop.get("wall_ms"), **rec)

    def run_step(self, step, deadline):
        """The cluster's run_step, the protection counters checked while it
        runs (plan §6.2): a violation stops the run at once."""
        def check():
            bad = self.protection(self.c.samples())
            if bad:
                self._stop(self.current, "protection-violation", **bad)
                return True
            return False
        r = self.c.run_step(step, deadline, check=check)
        if r is None and not self.stop:
            # No result by the deadline or the load ended: what it was on
            # (a wait that ran out names what blocked it).
            try:
                st = self.c.load_status() if hasattr(self.c, "load_status") else None
            except Exception as e:  # noqa: BLE001 - the reason is recorded, the run goes on to its stop
                st = {"error": str(e)[:160]}
            st = st if isinstance(st, dict) else {}
            done = [x.get("n") for x in st.get("steps", []) if isinstance(x, dict)]
            why = (f"load step {step.get('kind')}: no result; the load "
                   + (f"ended ({st.get('exit')})" if st.get("exit") else
                      f"status unreadable ({st['error']})" if st.get("error") else
                      f"still running (steps ended: {done[-3:]})"))
            stage = step.get("stage") or self.current
            self.tl.setdefault(stage, {}).setdefault("wait_timeouts", []).append(
                {"at_ms": self.host_ms(), "blocking": [why]})
            self.ev.event(self.clock.wall_ms(), "wait timeout", stage=stage, blocking=[why])
            self._last_blocking = (stage, [why])
        return r

    def protection(self, samples):
        """A protection counter above 0 in any sample (plan §6.2): the run
        stops at once (an integrity stop: Failed). Each new sample is looked
        at once (the samples only grow); a violation once seen is kept,
        whatever later samples show. The final judgement checks every
        sample again."""
        if len(samples) < self._prot_n:
            self._prot_n = 0  # a list that shrank: look at it all again
        watch = (("arca_controller_gc_skipped_referenced_total", "controller"), ("arca_node_reclaim_damaged", None))
        if self.tl.get("campaign"):
            # 0.2.0 plan §4.2: a strict cluster takes no unproven write.
            watch += (("arca_node_writes_unproven_total", None),)
        for x in samples[self._prot_n:]:
            if self._prot_seen:
                break
            for k, t in watch:
                if (t is None or x.get("target") == t) and x.get("values", {}).get(k, {}).get("value", 0) > 0:
                    self._prot_seen = {"target": x.get("target"), "counter": k}
                    break
        self._prot_n = len(samples)
        return self._prot_seen

    def _block(self, why):
        """A reason the condition being waited for is false now (what a
        wait that runs out names, §15 "Rehearsal of M's stages")."""
        self._why.append(why)

    def wait(self, stage, deadline, cond):
        """Poll ``cond(samples)`` until true, a stop, or the deadline. A wait
        that runs out records what blocked it at its last poll (the
        conditions' ``_block`` reasons) in the timeline and the events."""
        while True:
            if self._stopped(stage):
                return False
            samples = self.c.samples()
            bad = self.protection(samples)
            if bad:
                self._stop(stage, "protection-violation", **bad)
                return False
            self._why = []
            v = cond(samples)
            if v:
                return v
            if self.clock.monotonic() >= deadline:
                blocking = list(dict.fromkeys(self._why))[:20] or ["a time condition (no value named)"]
                self.tl.setdefault(stage, {}).setdefault("wait_timeouts", []).append(
                    {"at_ms": self.host_ms(), "blocking": blocking})
                self.ev.event(self.clock.wall_ms(), "wait timeout", stage=stage, blocking=blocking)
                self._last_blocking = (stage, blocking)
                return False
            self.clock.sleep(self.poll_s)

    def stage(self, st, body):
        self.current = st["stage"]
        self._offset(st["stage"])
        self.tl[st["stage"]] = {"start_ms": self.host_ms(), "name": st["name"]}
        self.ev.event(self.clock.wall_ms(), "stage start", stage=st["stage"])
        deadline = self.clock.monotonic() + st["max_s"]
        try:
            ok = body(st, deadline)
        finally:
            self.tl[st["stage"]]["end_ms"] = self.host_ms()
        self.ev.event(self.clock.wall_ms(), "stage end", stage=st["stage"], ok=bool(ok))
        if not ok and not self.stop:
            # Its exit condition not met by its maximum (or a precondition
            # not formed): the run ends here.
            lb = getattr(self, "_last_blocking", None)
            self._stop(st["stage"], "stage-exit", stage_name=st["name"],
                       **({"blocking": lb[1]} if lb and lb[0] == st["stage"] else {}))
        return ok

    # -- samples: fresh values only ---------------------------------------------

    def _fresh(self, samples, target, key):
        """``target``'s latest value of ``key``, or None when it is missing
        or older than two intervals behind the newest sample (a target
        whose scrapes now fail never shows its last good value)."""
        now = self.host_ms()
        for x in reversed(samples):
            if x.get("target") == target and x.get("status") in ("ok", "partial") and key in x["values"]:
                # Against the host's time now (the offset measured at the
                # stage's start): a dead sampler makes every value stale.
                if now - x["ended_wall_ms"] > 2 * self.iv_ms:
                    return None
                return x["values"][key]["value"]
        return None

    def _all_nodes(self, samples, key, pred):
        vals = [self._fresh(samples, n, key) for n in self.c.nodes()]
        for n, v in zip(self.c.nodes(), vals):
            if v is None or not pred(v):
                self._block(f"{n} {key}: {'not sampled fresh' if v is None else v}")
        return all(v is not None and pred(v) for v in vals)

    def _complete(self, samples, targets=None):
        """Every sampler target's latest sample fresh and read (plan §7
        stage 3: samples complete); ``targets``: those of them only (stage
        2's: the ones whose process exists by then)."""
        now = self.host_ms()
        last = {}
        for x in samples:
            last[x.get("target")] = x
        ok = True
        for t in self.c.targets() if targets is None else targets:
            x = last.get(t)
            if x is None:
                self._block(f"target {t}: never sampled")
            elif x.get("status") not in ("ok", "partial"):
                self._block(f"target {t}: {x.get('status')} {str(x.get('error') or '')[:160]}".rstrip())
            elif now - x["ended_wall_ms"] > 2 * self.iv_ms:
                self._block(f"target {t}: stale ({(now - x['ended_wall_ms']) // 1000} s)")
            else:
                continue
            ok = False
        return ok

    def _quiet(self, s):
        g = self._fresh(s, "controller", "arca_controller_gc_backlog")
        if g != 0:
            self._block(f"controller arca_controller_gc_backlog: {'not sampled fresh' if g is None else g}")
            return False
        return self._all_nodes(s, "arca_node_reclaim_pending_records", lambda v: v == 0)

    def _rejecting(self, v):
        # 3 write rejected, 4 recovery only (stricter): client writes refused.
        return v is not None and v >= 3

    def _left(self, s, state):
        """A gateway's fresh value known and out of ``state`` (3: no longer
        rejecting); a missing or stale value is not a change."""
        vals = [self._fresh(s, g, "arca_gateway_admission_state") for g in self.c.gateways()]
        if state == 3:
            return any(v is not None and not self._rejecting(v) for v in vals)
        return any(v is not None and v != state for v in vals)

    def _admission(self, s, state):
        vals = [self._fresh(s, g, "arca_gateway_admission_state") for g in self.c.gateways()]
        if state == 3:
            ok = all(self._rejecting(v) for v in vals)
        else:
            bp = self._fresh(s, "controller", "arca_controller_backpressure_state") if state == 0 else 0
            ok = all(v == state for v in vals) and bp == 0
            if bp != 0:
                self._block(f"controller arca_controller_backpressure_state: {bp}")
        if not ok:
            self._block(f"gateway admission state {vals}, waiting for {'>= 3' if state == 3 else state}")
        return ok

    # -- stage bodies ---------------------------------------------------------

    def s1(self, st, deadline):
        checks = self.c.preflight()
        self.tl["1"]["checks"] = checks
        missing = sorted(set(self.c.required_checks()) - set(checks))
        self.tl["1"]["missing_checks"] = missing
        return bool(checks) and not missing and all(c.get("ok") for c in checks.values())

    def s2(self, st, deadline):
        if self.kind:
            # The cluster first, then every sampler target fresh and read
            # (the same condition as M's points, ``_complete``) before any
            # load: a target that cannot be read stops the run here, in
            # TARGETS_WAIT_S, as a tooling stop, never after a stage's
            # maximum (§15 "Rehearsal of M's stages"). No load stage has
            # started: M's outcome is Not run, S's criteria are not run.
            if hasattr(self.c, "setup"):
                self.c.setup()
            # The targets whose process exists before any load (not the main
            # load's, started in stage 3); M's points require every target.
            ready = self.c.ready_targets() if hasattr(self.c, "ready_targets") else self.c.targets()
            self.tl["2"]["targets_checked"] = list(ready)
            if not self.wait("2", min(deadline, self.clock.monotonic() + TARGETS_WAIT_S),
                             lambda s: self._complete(s, ready)):
                if not self.stop:
                    lb = self._last_blocking
                    self._stop("2", "sampler-targets", **({"blocking": lb[1]} if lb and lb[0] == "2" else {}))
                return False
        r = self.c.smoke(remaining_s=self.remaining())  # its own sub-runs: their stops are not this run's
        self.tl["2"]["smoke"] = r
        if self.kind:
            # T6: the tools the setup copied to the host, each checked against
            # the approved tree's digest and read back there.
            self.tl["tools"] = getattr(self.c, "tools_transferred", None)
            if not (isinstance(self.tl["tools"], dict) and self.tl["tools"].get("verified")):
                return False
        return bool(r.get("stop_layers_exercised")) and bool(r.get("limits_exercised")) and r.get("errors") == 0

    def _strict(self, stage, deadline):
        """0.2.0 plan §4.2: every node strict (ADR-0037) and the controller
        counting none lenient before the first write of the main run."""
        ok = self.wait(stage, min(deadline, self.clock.monotonic() + STRICT_WAIT_S), lambda s: self._all_nodes(
            s, "arca_node_write_ownership_strict", lambda v: v == 1)
            and self._fresh(s, "controller", "arca_controller_nodes_write_ownership_lenient") == 0)
        self.tl[stage]["write_ownership_strict"] = bool(ok)
        return bool(ok)

    def _put_all(self, step, stage, deadline, name):
        r = self.run_step(dict(step, stage=stage), deadline)
        if not r or self._stopped(stage):
            return False
        counts = r.get("counts", {})
        acked = counts.get("op-PUT-ack", 0) + counts.get("retry-PUT-ack", 0)
        self.tl[stage][name] = acked
        return acked == len(step["keys"])

    def _exe_hashes(self):
        """The third campaign: the sha256 of each running service's
        ``/proc/<pid>/exe`` (the binary it runs, by its recorded identity),
        before the first write (evidence; a difference from the approved
        binary keeps the run from Passed or Complete)."""
        if self.kind:
            self.tl["binary_exe"] = self._call("service_exe_hashes") if hasattr(self.c, "service_exe_hashes") \
                else {"error": "not read"}
            # Every service of the run: the four nodes, the controller and the
            # gateway run the approved binary; the private FoundationDB is
            # hashed as evidence. One missing is not shown (never Passed).
            self.tl["binary_exe_expected"] = {"arca-lake": list(self.c.nodes()) + ["controller"]
                                              + list(self.c.gateways()), "other": ["fdb"]}

    def _settled(self, samples):
        """No compaction between any node's last two samples (M's points,
        §15 "R_b derivation fixed": none half done at the point)."""
        moving = [n for n in self.c.nodes() if not c3.compaction_settled(samples, n, self.host_ms(), 2 * self.iv_ms)]
        for n in moving:
            self._block(f"{n}: compaction counters moving or not sampled twice")
        return not moving

    def _sampled_after(self, samples, t):
        """Every node and the controller read in a sample started after
        ``t`` (the host's time when the point's wait began, after its
        writes ended): the point's values are then the writes' (the audit
        of rehearsal r110-rh-m-20261202T161703Z: point 1 was taken on a
        sample from before the fill's end, and the nodes' records did not
        match the ledger)."""
        late = set()
        for x in samples:
            if x.get("status") in ("ok", "partial") and x.get("started_wall_ms", x.get("ended_wall_ms", 0)) > t:
                late.add(x.get("target"))
        missing = [n for n in list(self.c.nodes()) + ["controller"] if n not in late]
        for n in missing:
            self._block(f"target {n}: no sample started after the point's writes ended")
        return not missing

    def _snapshot_quiet(self, samples, t):
        """r110-c5's and r110-c6's M points (r110-c5-plan.md §9): the controller's GC
        snapshot read after ``t`` (the host's time when the point's wait
        began) with nothing retired or pending and not truncated: no
        generation outstanding that the backlog gauge could miss. Other
        campaigns: no condition."""
        if c3.campaign_of(self.cfg["run_id"]) not in c3.OWN_M:
            return True
        # Every value from one sample: the newest controller sample with
        # them all, fresh as ``_fresh`` takes it.
        names = ("started", "finished", "retired", "pending", "truncated")
        want = [accounting.SNAP[k] for k in names] + [accounting.LEADER]
        x = next((x for x in reversed(samples) if x.get("target") == "controller"
                  and x.get("status") in ("ok", "partial") and all(k in x["values"] for k in want)), None)
        if x is not None and self.host_ms() - x["ended_wall_ms"] > 2 * self.iv_ms:
            x = None
        snap = {k: None if x is None else x["values"][accounting.SNAP[k]]["value"] for k in names}
        leader = None if x is None else x["values"][accounting.LEADER]["value"]
        # Its read began after ``t``, by the leader (a follower exports
        # zeros).
        if leader != 1 or snap["started"] is None or snap["started"] * 1000 <= t \
                or any(snap[k] != 0 for k in ("retired", "pending", "truncated")):
            self._block(f"controller GC snapshot: leader {leader}, {snap}, not quiet after {t}")
            return False
        self._snapshot_at = snap
        return True

    def _point(self, stage, label, live):
        """M1's and M2's measuring point (r110-next-plan.md §6.1): the
        host time and the live objects the ledger acknowledges."""
        p = {"label": label, "stage": stage, "ms": self.host_ms(), "live": live}
        if c3.campaign_of(self.cfg["run_id"]) in c3.OWN_M:
            # The quiet GC snapshot the point's wait ended on.
            p["gc_snapshot"] = dict(self._snapshot_at)
        self.tl.setdefault("m_points", []).append(p)

    def m3(self, st, deadline):
        bucket, fill, base = st["steps"]
        if not self._strict("3", deadline):
            return False
        self._exe_hashes()
        self.c.start_load(remaining_s=self.remaining())
        if not self.run_step(dict(bucket, stage="3"), deadline) or self._stopped("3"):
            return False
        # The empty cluster's point: every target sampled fresh, and quiet
        # (the smoke's deletes collected and reclaimed), so that no record
        # leaves a node between the points (§15 "R_b derivation fixed").
        t0 = self.host_ms()
        if not self.wait("3", deadline, lambda s: self._quiet(s) and self._complete(s) and self._settled(s)
                         and self._sampled_after(s, t0) and self._snapshot_quiet(s, t0)):
            return False
        self._point("3", "0", 0)
        for step, name in ((fill, "fill_acknowledged"), (base, "base_acknowledged")):
            if not self._put_all(step, "3", deadline, name):
                return False
        if not self.run_step({"kind": "start-probe", "key": BASE_KEY, "interval": 5.0, "stage": "3"}, deadline):
            return False
        self.tl["3"].update(baseline_probe_started=True)
        t1 = self.host_ms()
        if not self.wait("3", deadline, lambda s: self._quiet(s) and self._admission(s, 0) and self._complete(s)
                         and self._settled(s) and self._sampled_after(s, t1) and self._snapshot_quiet(s, t1)):
            return False
        self._point("3", "1", len(fill["keys"]) + 1)
        return True

    def m4(self, st, deadline):
        (fill,) = st["steps"]
        if not self._put_all(fill, "4", deadline, "fill_acknowledged"):
            return False
        t2 = self.host_ms()
        if not self.wait("4", deadline, lambda s: self._quiet(s) and self._admission(s, 0) and self._complete(s)
                         and self._settled(s) and self._sampled_after(s, t2) and self._snapshot_quiet(s, t2)):
            return False
        s = self.cfg["settings"]
        self._point("4", "2", s["m_fill1"] + 1 + s["m_fill2"])
        return True

    def m5(self, st, deadline):
        tl = self.tl["5"]
        s = self.cfg["settings"]
        keys = [f"b{i:05d}" for i in range(s["m_delete"])]  # the oldest fill keys
        tl["deletes_planned"] = len(keys)
        r = self.run_step({"kind": "delete", "keys": keys, "rate": c3.step_rate(self.cfg, "m"), "stage": "5"},
                          deadline)
        if not r or self._stopped("5"):
            return False
        counts = r.get("counts", {})
        tl["deletes_acknowledged"] = counts.get("op-DELETE-ack", 0) + counts.get("retry-DELETE-ack", 0)
        tl["deletes_done_ms"] = self.host_ms()
        return tl["deletes_acknowledged"] == s["m_delete"]

    def m6(self, st, deadline):
        (churn,) = st["steps"]
        s = self.cfg["settings"]
        # The churn's PUTs write again keys the bulk deletes removed: no new
        # object (§6.2's 2 x 10^4), the rate and the requests as S's churn.
        churn = dict(churn, keys=[f"b{i:05d}" for i in range(s["churn_seconds"] * s["churn_rate"])])
        if not self._churn("6", churn, deadline):
            return False
        tl = self.tl["6"]
        dels_done = self.clock.monotonic()
        tl["deletes_done_ms"] = self.host_ms()
        # M5: the 10^4 deletes' chain (GC grace, retention, reclaim) to its end.
        if not self.wait("6", deadline, lambda x: self.clock.monotonic() >= dels_done + self.times["chain_s"]
                         and self._quiet(x)):
            return False
        tl["quiet_ms"] = self.host_ms()
        return True

    def s3(self, st, deadline):
        if self.tl.get("campaign"):
            # 0.2.0 plan §4.2: every node strict (ADR-0037) and the controller
            # counting none lenient before the first write of the main run;
            # otherwise the precondition is not formed and the run ends.
            ok = self.wait("3", min(deadline, self.clock.monotonic() + STRICT_WAIT_S), lambda s: self._all_nodes(
                s, "arca_node_write_ownership_strict", lambda v: v == 1)
                and self._fresh(s, "controller", "arca_controller_nodes_write_ownership_lenient") == 0)
            self.tl["3"]["write_ownership_strict"] = bool(ok)
            if not ok:
                return False
        self._exe_hashes()
        self.c.start_load(remaining_s=self.remaining())
        bucket, fill, base = st["steps"]
        if not self.run_step(dict(bucket, stage="3"), deadline) or self._stopped("3"):
            return False
        for step, name in ((fill, "l0_acknowledged"), (base, "base_acknowledged")):
            r = self.run_step(dict(step, stage="3"), deadline)
            if not r or self._stopped("3"):
                return False
            counts = r.get("counts", {})
            acked = counts.get("op-PUT-ack", 0) + counts.get("retry-PUT-ack", 0)
            self.tl["3"][name] = acked
            if acked != len(step["keys"]):
                return False
        # The baseline-key probe (plan §6.2), from here to the end, on its
        # own object (protected: no step of the run deletes it).
        if not self.run_step({"kind": "start-probe", "key": BASE_KEY, "interval": 5.0, "stage": "3"},
                               deadline):
            return False
        # Required from here to the load's end (plan §6.2).
        self.tl["3"]["baseline_probe_started"] = True
        return bool(self.wait("3", deadline, lambda s: self._quiet(s) and self._admission(s, 0) and self._complete(s)))

    def rehearse_refusal_first(self, st, deadline):
        """D13: exercise the proposed S order on a virtual clock only.

        Not dispatched by execute(): live use needs a new CAP P1 bound
        and a reviewed campaign. Do not reinterpret old run IDs.
        """
        if not isinstance(self.clock, common.FakeClock) or list(self.c.gateways()) != ["gateway0"]:
            raise ValueError("refusal-first rehearsal requires a simulated single gateway")
        d1, fill, hold = st["steps"]
        tl = self.tl["4"]
        tl.update(order="refusal-first-rehearsal", fill_start_ms=self.host_ms(), hold_live_limit=None)
        # D1 no longer frees any slots before the fill. Retain the probe
        # object and the same headroom as the load's own live-set guard.
        slots = self.cfg["limits"]["max_live"] - self.cfg["settings"]["l0"] - 1 - fill["live_headroom"]
        if slots <= 0:
            return False
        step = dict(fill, stage="4", max_new=min(slots, fill["max_new"]))
        result = self.run_step(step, deadline)
        if self._stopped("4") or not rehearsal_fill_complete(
                self.c.ledger_records(), step, result, tl["fill_start_ms"], self.host_ms()):
            return False
        if not self.wait("4", deadline, lambda s: self._admission(s, 3)):
            return False

        key = "arca_gateway_admission_state"
        points = judge.series(self.c.samples(), "gateway0", key, tl["fill_start_ms"])
        start = next((t for t, state in points if self._rejecting(state)), None)
        if start is None:
            return False
        tl["refusal_start_ms"] = start

        def observing(samples):
            # Include samples taken during the blocking DELETE step. A
            # recovery followed by a second refusal is not one long hold.
            if "refusal_end_ms" in tl:
                return False
            now = self.host_ms()
            pts = judge.series(samples, "gateway0", key, start, now)
            end = next((t for t, state in pts if not self._rejecting(state)), None)
            until = now if end is None else end
            window = [(t, state) for t, state in pts if t <= until]
            if not judge.covered(window, start, until, self.iv_ms, judge.VALUES["max_gap_factor"]):
                tl["admission_gap"] = True
                return False
            if end is not None:
                tl.update(refusal_end_ms=end, refusal_ended_by="natural recovery")
                return False
            return True

        if not observing(self.c.samples()) or self.clock.monotonic() >= deadline:
            return False
        tl["d1_start_ms"] = self.host_ms()
        if start >= tl["d1_start_ms"]:
            return False
        if not self.run_step(dict(d1, stage="4"), deadline) or self._stopped("4"):
            return False
        # A copy that does not grow (``ledger.Records``: never a list of a
        # dict per record, L-T5; a view of the read ledger is one already).
        before_hold = ledger_mod.Records.of(self.c.ledger_records())
        window = rehearsal_d1_window(before_hold, d1["keys"], tl["d1_start_ms"], self.host_ms())
        if window is None:
            return False
        first, done = window
        tl["d1_done_ms"] = done
        # C1b counts from the last ACK. A delete old enough to be
        # reclaimed during D1 requires a different attribution rule. Use
        # Bound.at's earliest possible count, including skew and clock slew.
        floor = cap.GC_GRACE_S + accounting.earliest_reclaim_s(self.cfg)
        if done - first >= floor * 1000 - accounting.DELTA_MS:
            tl["early_reclaim_possible"] = True
            return False
        due = done + judge.VALUES["c1b_deadline_s"] * 1000
        limit = min(deadline, self.clock.monotonic() + (due - self.host_ms()) / 1000)
        if self.clock.monotonic() >= limit:
            return False
        active = observing(self.c.samples())
        if tl.get("admission_gap"):
            return False
        pending = None
        if active:
            hold_start = self.host_ms()
            pending = self.c.send_step(dict(hold, stage="4", max_seconds=limit - self.clock.monotonic()))

        hold_end = None

        def quiet(samples):
            nonlocal active, hold_end
            if active and not observing(samples):
                active = False
                hold_end = self.host_ms()
                self.c.step_done(pending)
            if tl.get("admission_gap"):
                return True  # stop the wait, never record a quiet point
            now = self.host_ms()
            floor = done + CHAIN_S * 1000
            if (floor <= now <= due and self.clock.monotonic() <= limit
                    and rehearsal_quiet(samples, self.c.nodes(), floor, now, self.iv_ms)):
                tl["d1_quiet_ms"] = now
                return True
            return False

        try:
            self.wait("4", limit, quiet)
        finally:
            if active:
                hold_end = self.host_ms()
                tl.update(refusal_end_ms=hold_end,
                          refusal_ended_by="D1's chain over" if "d1_quiet_ms" in tl else "stage end")
                self.c.step_done(pending)
            if pending is not None:
                result = self.c.wait_step(pending, deadline)
                tl["hold_live_limit"] = rehearsal_hold_limit(result, hold_end - hold_start, hold["interval"])
                if tl["hold_live_limit"] == 0:
                    records = self.c.ledger_records()
                    offset = len(before_hold)
                    tail = records[offset:]
                    # Only the tail's op_ids looked for before the hold (L-T5).
                    ids = {r.get("op_id") for r in tail}
                    prior_ids = {r.get("op_id") for r in ledger_mod.of_type(before_hold, "intent")
                                 if r.get("op_id") in ids}
                    if (len(records) < offset or any(a != b for a, b in zip(records, before_hold))
                            or not rehearsal_hold_complete(
                            tail, result, hold_start, hold_end, self.host_ms(),
                            hold["interval"], hold["prefix"]) or any(r["op_id"] in prior_ids for r in tail)):
                        tl["hold_live_limit"] = None
        if "d1_quiet_ms" not in tl or tl["hold_live_limit"] != 0:
            return False
        # Polling uses scrape ends to stop the hold. Recheck the bounded
        # read interval separately: recovery and scrape tails earn no time.
        return cap.refusal_first_window(self.c.samples(), start, tl["refusal_end_ms"],
                                        first, judge.VALUES) is not None

    def s4_refusal_first(self, st, deadline):
        """Stage 4 in the refusal-first order (docs/verification/
        r110-refusal-first-p1.md; only a campaign whose plan names it): the
        fill to the refusal, D1 under it, the hold until the refusal ends,
        then D1's chain from its last acknowledgement: the quiet point from
        its chain time to C1b's deadline. Two refusals are never joined."""
        if list(self.c.gateways()) != ["gateway0"]:
            raise ValueError("the refusal-first order is defined for one gateway")
        d1, fill, hold = st["steps"]
        tl = self.tl["4"]
        tl.update(order=cap.REFUSAL_FIRST, fill_start_ms=self.host_ms(), hold_live_limit=None)
        # D1 frees no slot before the fill: keep the probe object and the
        # load's own live headroom.
        slots = self.cfg["limits"]["max_live"] - self.cfg["settings"]["l0"] - 1 - fill["live_headroom"]
        if slots <= 0:
            return False
        r = self.run_step(dict(fill, stage="4", max_new=min(slots, fill["max_new"])), deadline)
        if not r or not r.get("refusal_reached") or self._stopped("4"):
            return False
        if not self.wait("4", deadline, lambda s: self._admission(s, 3)):
            return False
        key = "arca_gateway_admission_state"
        # The refusal's start: the onset (host clock) of the refusal in force
        # now, not the driver's poll; a short refusal earlier in the fill that
        # ended is counted, never its start.
        start, earlier = cap.refusal_onset(self.c.samples(), tl["fill_start_ms"], self.host_ms())
        if start is None:
            return False
        tl.update(refusal_start_ms=start, fill_refusals_ended=earlier)

        def observing(samples):
            # Samples taken during the blocking DELETE step included. A
            # recovery followed by a second refusal is not one refusal; a gap
            # ends the observation (a write could land unseen).
            if "refusal_end_ms" in tl:
                return False
            now = self.host_ms()
            pts = judge.series(samples, "gateway0", key, start, now)
            end = next((t for t, state in pts if not self._rejecting(state)), None)
            until = now if end is None else end
            if not judge.covered([p for p in pts if p[0] <= until], start, until, self.iv_ms,
                                 judge.VALUES["max_gap_factor"]):
                tl.update(admission_gap=True, refusal_end_ms=now, refusal_ended_by="admission gap")
                return False
            if end is not None:
                tl.update(refusal_end_ms=end, refusal_ended_by="natural recovery")
                return False
            return True

        # From here on neither a recovery nor a gap stops the stage: D1's
        # chain and its quiet point (C1b, stage 5's baseline) are still due;
        # the samples decide what the refusal shows.
        observing(self.c.samples())
        tl["d1_start_ms"] = self.host_ms()
        if not self.run_step(dict(d1, stage="4"), deadline) or self._stopped("4"):
            return False
        # D1's first request and last acknowledgement from the ledger (the
        # load's clock), not from when the driver read it.
        records = self.c.ledger_records()
        n, first, _, done = cap._deletes(records, {"4"})
        if not n or first is None or done is None:
            return False
        tl.update(d1_first_ms=first, d1_done_ms=done, d1_planned=len(d1["keys"]),
                  d1_acknowledged=len(ledger_mod.acknowledged(records, "DELETE", stage="4")))
        # Recorded, not a stop: P1R's witnesses count from before D1.
        floor = cap.GC_GRACE_S + accounting.earliest_reclaim_s(self.cfg)
        tl["early_reclaim_possible"] = done - first >= floor * 1000 - accounting.DELTA_MS
        due = done + judge.VALUES["c1b_deadline_s"] * 1000
        limit = min(deadline, self.clock.monotonic() + (due - self.host_ms()) / 1000)
        if self.clock.monotonic() >= limit:
            return False
        active = first > start and observing(self.c.samples())
        pending = None
        if active:
            sent = self.host_ms()
            pending = self.c.send_step(dict(hold, stage="4", max_seconds=limit - self.clock.monotonic()))

        def quiet(samples):
            nonlocal active
            if active and not observing(samples):
                active = False
                self.c.step_done(pending)
            now = self.host_ms()
            chain = done + CHAIN_S * 1000
            if chain <= now <= due and rehearsal_quiet(samples, self.c.nodes(), chain, now, self.iv_ms):
                tl["d1_quiet_ms"] = now
                return True
            return False

        failed = False
        try:
            self.wait("4", limit, quiet)
        except BaseException:
            failed = True
            raise
        finally:
            if active:
                tl["refusal_end_ms"] = self.host_ms()
                tl["refusal_ended_by"] = ("stop" if self.stop is not None else "error" if failed
                                          else "D1's chain over" if "d1_quiet_ms" in tl else "stage end")
                self.c.step_done(pending)
            if pending is not None:
                # The hold's ticks skipped for a full live set (C1a, judge.ticks_sent);
                # unknown when its ledger does not show every tick.
                result = self.c.wait_step(pending, deadline)
                tl["hold_live_limit"] = live_limit(result, "hold")
                tl["hold_ledger_complete"] = hold_ledger_complete(self.c.ledger_records(), result, sent,
                                                                  hold["interval"], hold["prefix"])
                if tl["hold_live_limit"] == 0 and not tl["hold_ledger_complete"]:
                    tl["hold_live_limit"] = None
        return "d1_quiet_ms" in tl

    def s4(self, st, deadline):
        d1, fill, hold = st["steps"]
        tl = self.tl["4"]
        if not self.run_step(dict(d1, stage="4"), deadline) or self._stopped("4"):
            return False
        d1_done = self.clock.monotonic()
        tl["d1_done_ms"] = self.host_ms()
        tl["fill_start_ms"] = self.host_ms()
        r = self.run_step(dict(fill, stage="4"), deadline)
        if not r or not r.get("refusal_reached") or self._stopped("4"):
            return False
        if not self.wait("4", deadline, lambda s: self._admission(s, 3)):
            return False
        samples = self.c.samples()
        # The refusal's start: the first sample showing write rejected after
        # the fill began (host clock), not the driver's poll time.
        first = [x["ended_wall_ms"] for x in samples
                 if x.get("target") in self.c.gateways() and x.get("status") in ("ok", "partial")
                 and x["ended_wall_ms"] >= tl["fill_start_ms"]
                 and self._rejecting(x["values"].get("arca_gateway_admission_state", {}).get("value"))]
        tl["refusal_start_ms"] = min(first) if first else None
        if tl["refusal_start_ms"] is None:
            return False
        ctl = judge.series(samples, "controller", "arca_controller_reclaimed_total")
        at_d1 = judge.at_or_before(ctl, tl["d1_done_ms"], self.iv_ms)
        at_r = judge.at_or_before(ctl, tl["refusal_start_ms"], self.iv_ms)
        # D1's reclaims before the refusal do not count for C1 (plan §8).
        tl["reclaimed_before_refusal"] = (at_r - at_d1) if at_r is not None and at_d1 is not None else None
        n = self.c.send_step(dict(hold, stage="4", max_seconds=max(1, deadline - self.clock.monotonic())))
        tl["hold_live_limit"] = None  # unknown until the hold's result is read
        # Plan v2 §7: the hold lasts while admission refuses; a natural
        # recovery ends the hold (no write is sent to a cluster that accepts
        # again), not the stage. The stage waits for D1's chain to be over
        # (GC backlog 0, no pending record on any node, D1's chain time
        # passed) until C1b's deadline; only then does stage 5 take its
        # baseline, so that D1's reclaim never counts in C2.
        c1b_end = min(deadline, d1_done + judge.VALUES["c1b_deadline_s"])
        hold_on = True

        def cond(s):
            nonlocal hold_on
            if hold_on and self._left(s, 3):
                hold_on = False
                # The first sample out of the refusal (host clock), as for its
                # start; the poll's time if none is found.
                out = [x["ended_wall_ms"] for x in self.c.samples()
                       if x.get("target") in self.c.gateways() and x.get("status") in ("ok", "partial")
                       and x["ended_wall_ms"] >= tl["refusal_start_ms"]
                       and not self._rejecting(x["values"].get("arca_gateway_admission_state", {}).get("value", 3))]
                tl["refusal_end_ms"] = min(out) if out else self.host_ms()
                tl["refusal_ended_by"] = "natural recovery"
                self.c.step_done(n)
            return self.clock.monotonic() >= d1_done + CHAIN_S and self._quiet(s)

        quiet = failed = False
        try:
            quiet = self.wait("4", c1b_end, cond)
        except BaseException:
            failed = True
            raise
        finally:
            if hold_on:
                tl["refusal_end_ms"] = self.host_ms()
                tl["refusal_ended_by"] = ("stop" if self.stop is not None else "error" if failed
                                          else "D1's chain over" if quiet else "stage end")
                self.c.step_done(n)
        # The hold's ticks skipped for a full live set (C1a, judge.ticks_sent).
        tl["hold_live_limit"] = live_limit(self.c.wait_step(n, deadline), "hold")
        tl["admission_recovered_early"] = tl.get("refusal_ended_by") == "natural recovery" and \
            tl["refusal_end_ms"] < tl["d1_done_ms"] + CHAIN_S * 1000
        if quiet:
            tl["d1_quiet_ms"] = self.host_ms()
        # Not quiet by the deadline: stage 5 cannot take a clean baseline.
        return bool(quiet)

    def s5(self, st, deadline):
        probe, _ = st["steps"]
        tl = self.tl["5"]
        n = self.c.send_step(dict(probe, stage="5", max_seconds=max(1, deadline - self.clock.monotonic())))
        tl["probe_live_limit"] = None  # unknown until the probes' result is read
        try:
            s = self.cfg["settings"]
            keys = self.c.stage4_keys() + [f"b{i:05d}" for i in range(s["d1"], s["l0"] - s["l1"])]
            if not self.run_step({"kind": "delete", "keys": keys, "rate": c3.step_rate(self.cfg, "drain"),
                                  "stage": "5"}, deadline) \
                    or self._stopped("5"):
                return False
            dels_done = self.clock.monotonic()
            # C2: the chain of the deletes, then three compaction passes.
            if self.wait("5", deadline, lambda x: self.clock.monotonic() >= dels_done + CHAIN_S and self._quiet(x)):
                settle = self.clock.monotonic() + SETTLE_S
                if self.wait("5", deadline, lambda x: self.clock.monotonic() >= settle):
                    tl["c2_judge_ms"] = self.host_ms()
                    c2_end = self.clock.monotonic() + judge.VALUES["c2_hold_s"]
            # C3a: an uninterrupted window of the hold; a flap restarts it.
            hold = judge.VALUES["c3a_hold_s"]
            win = None
            while True:
                if self._stopped("5") or self.clock.monotonic() >= deadline:
                    break
                ok = self._admission(self.c.samples(), 0)
                now = self.clock.monotonic()
                if ok and win is None:
                    win = now
                    tl["c3a_window_start_ms"] = self.host_ms()
                elif not ok and win is not None:
                    tl.setdefault("c3a_flaps", 0)
                    tl["c3a_flaps"] += 1
                    win = None
                    tl.pop("c3a_window_start_ms", None)
                if win is not None and now - win >= hold:
                    break
                self.clock.sleep(self.poll_s)
            if win is None or self.clock.monotonic() - win < hold:
                # C3a's window not completed: what blocked it at the end (the
                # admission's reasons), as a wait that ran out records it.
                self._why = []
                if not self._admission(self.c.samples(), 0):
                    blocking = list(dict.fromkeys(self._why))[:20]
                else:
                    blocking = [f"C3a: an uninterrupted {hold} s window not completed by the deadline"]
                self.tl.setdefault("5", {}).setdefault("wait_timeouts", []).append(
                    {"at_ms": self.host_ms(), "blocking": blocking})
                self.ev.event(self.clock.wall_ms(), "wait timeout", stage="5", blocking=blocking)
                self._last_blocking = ("5", blocking)
                return False
            if "c2_judge_ms" in tl and not self.wait("5", deadline, lambda x: self.clock.monotonic() >= c2_end):
                return False
        finally:
            self.c.step_done(n)
        # Every probe of the window has its outcome once the probe step has
        # ended (it stops at done), before C3a is judged.
        res = self.c.wait_step(n, deadline)
        # The probes' ticks skipped for a full live set (C3a, judge.ticks_sent).
        tl["probe_live_limit"] = live_limit(res, "probe")
        if res is None or self._stopped("5"):
            return False
        tl["end_ms"] = self.host_ms()
        # Stage 6 starts only when C3a passed (plan §7).
        records = self.c.ledger_records()
        r = judge.c3a(self.c.samples(), records, self.tl, judge.VALUES, self.c.gateways())
        tl["c3a"] = r["outcome"]
        if r["outcome"] != judge.PASSED:
            return False
        # The probe PUTs' keys, deleted after the holds (stage "5-tail", not
        # C2's deletes): stage 6 starts at L1 (plan §7: within 5 % of it).
        probes = sorted(set(ledger_mod.acknowledged(records, "PUT", stage="5")) - {BASE_KEY})
        tl["probe_keys_deleted"] = len(probes)
        if probes and not self.run_step({"kind": "delete", "keys": probes, "rate": c3.step_rate(self.cfg, "drain"),
                                         "stage": "5-tail"},
                                        deadline):
            return False
        return True

    def s6(self, st, deadline):
        (churn,) = st["steps"]
        live = getattr(self.c, "live_count", lambda: None)()
        self.tl["6"]["live_at_start"] = live
        l1 = self.cfg["settings"]["l1"]
        # Plan §7: the churn holds the live set within 5 % of L1 (the
        # baseline object counted on top).
        self.tl["6"]["live_within_5pct_of_l1"] = None if live is None else abs(live - 1 - l1) <= 0.05 * l1
        return self._churn("6", churn, deadline)

    def _churn(self, stage, churn, deadline):
        """The churn step of ``stage`` (S: 6, M: 5), its end recorded
        (A2): completed only on its planned schedule."""
        self.tl[stage]["churn"] = {"end_reason": None, "planned_seconds": churn["seconds"]}  # unknown until read
        r = self.run_step(dict(churn, stage=stage), deadline)
        ch = self.tl[stage]["churn"] = churn_end(r, churn["seconds"], churn["rate"])
        plan = self.tl.get("churn_planned") or {}
        if (churn["seconds"], churn["rate"]) != (plan.get("seconds"), plan.get("rate")):
            # A churn step that is not the configuration's: never its planned one.
            ch["done"] = False
            ch["plan_mismatch"] = {"step": [churn["seconds"], churn["rate"]],
                                   "planned": [plan.get("seconds"), plan.get("rate")]}
        if self.kind:
            # T8: the planned PUTs and DELETEs counted from the ledger (S: a
            # condition of completion; M: recorded for the gate, §6.4).
            try:
                records = self.c.ledger_records()
            except Exception as e:  # noqa: BLE001 - an unread ledger is never established
                self.ev.failures.append(f"ledger for the churn's windows: {e}"[:300])
                records = None
            ch["windows"] = judge.churn_windows(records, self.tl, stage)
        stopped = self._stopped(stage)
        if not stopped and ch["end_reason"] == "live-limit":
            # The run's live-set limit (plan §6.1) cut the churn: a limit,
            # the test not established (Inconclusive), not a product finding.
            self._stop(stage, "live-limit", iterations=ch["iterations"], seconds=ch["seconds"])
            stopped = True
        # Completed only when the load says the planned schedule ran to its
        # end; a missing result, an unknown end or an error never is.
        self.tl[stage]["completed"] = ch["done"] and not stopped
        if self.kind in c3.S_KINDS:
            # T8: and only with the planned PUTs and DELETEs sent. The
            # schedule's own end is kept apart: C3b judges the PUTs that were
            # sent whether or not the churn was established.
            self.tl[stage]["schedule_completed"] = self.tl[stage]["completed"]
            if not ch["windows"]["established"]:
                self.tl[stage]["completed"] = False
        return self.tl[stage]["completed"]

    def s7(self, st, deadline):
        v0 = self.host_ms()
        r = self.run_step({"kind": "verify", "stage": "7"}, deadline)
        # The verification's span (M3: the load's memory while it reads the
        # whole ledger; M4: its GET rate).
        self.tl["7"]["verify_ms"] = [v0, self.host_ms()]
        self.tl["7"]["verify"] = r
        if self._stopped("7"):
            return False
        # Plan v3 §7: the manifests and the scrub are read once the background
        # passes had their time after stage 6's last write and delete: the
        # orphan age and two reconcile intervals, no GC backlog, no record
        # pending reclaim on any node. Retained records (deleted, waiting out
        # the retention) are listed by the scrub as unexpected shards (run
        # r110-20261122T030322Z). Bounded: the scrub keeps a reserve.
        tl7 = self.tl["7"]
        settle_from = (self.tl.get("6") or {}).get("end_ms") or tl7["start_ms"]
        tl7["settle_after_ms"] = settle_from + self.times["settle7_s"] * 1000
        wait_end = deadline - self.times["scrub_reserve_s"]
        settled = self.wait("7", wait_end, lambda s: self.host_ms() >= tl7["settle_after_ms"] and self._quiet(s)) \
            if self.clock.monotonic() < wait_end else False
        if self._stopped("7"):
            return False
        tl7["settled_ms"] = self.host_ms() if settled else None
        # The records pending reclaim on every node just before the scrub
        # (fresh; None if any is missing): the bound of the unexpected
        # shards a scrub read before the settle may excuse (independent review).
        pend = [self._fresh(self.c.samples(), n, "arca_node_reclaim_pending_records") for n in self.c.nodes()]
        tl7["pending_before_scrub"] = sum(pend) if pend and all(p is not None for p in pend) else None
        t0 = self.clock.monotonic()
        tl7["manifest_findings"] = self.c.integrity("verify-manifests")
        # M6: the manifests' and the scrub's times (the driver's clock).
        tl7["manifests_s"] = round(self.clock.monotonic() - t0, 3)
        if self._stopped("7"):
            return False
        t0 = self.clock.monotonic()
        tl7["scrub_findings"] = self.c.integrity("scrub")
        tl7["scrub_s"] = round(self.clock.monotonic() - t0, 3)
        tl7["scrub_by_class"] = getattr(self.c, "last_scrub_classes", None)
        tl7["scrub_held"] = getattr(self.c, "last_scrub_held", None)
        tl7["scrub_errors"] = getattr(self.c, "last_scrub_errors", None)
        tl7["scrub_unread_groups"] = getattr(self.c, "last_scrub_unread", None)
        tl7["scrub_groups_without_classes"] = getattr(self.c, "last_scrub_unclassed", None)
        if self._stopped("7"):
            return False
        self.run_step({"kind": "finish", "stage": "7"}, deadline)
        return r is not None and r.get("complete") is not None and not self._stopped("7")

    def bodies(self):
        """Each stage's body for this run's kind (and S's stage-4 order)."""
        bodies = {"1": self.s1, "2": self.s2, "3": self.s3, "4": self.s4, "5": self.s5, "6": self.s6, "7": self.s7}
        if self.kind == "m":
            bodies.update({"3": self.m3, "4": self.m4, "5": self.m5, "6": self.m6})
        elif self.cfg.get("stage4_order") == cap.REFUSAL_FIRST:
            bodies["4"] = self.s4_refusal_first
        return bodies

    def execute(self):
        bodies = self.bodies()
        # Before the first contact with a host: from here on the attempt
        # counts as made (0.2.0 plan §3, ``campaign_ledger``).
        self.ev.event(self.clock.wall_ms(), "contact")
        try:
            self.start_hostio()
            for st in stages(self.cfg):
                if self._stopped(st["stage"]):
                    break
                try:
                    ok = self.stage(st, bodies[st["stage"]])
                except KeyboardInterrupt:
                    self._stop(st["stage"], "operator", detail="interrupted (SIGINT)")
                    break
                except Exception as e:  # noqa: BLE001 - a failure of the driver is a stop
                    self._stop(st["stage"], "driver-error", error=f"{type(e).__name__}: {e}"[:500])
                    break
                if not ok:
                    break
        finally:
            try:
                self.finish()
            finally:
                # A finish cut short never leaves the hosts' sessions running.
                self.stop_hostio()
        return self.result

    def start_hostio(self):
        """r110-c7 (r110-c7-plan.md §1, D16a): every host's disks and CPU
        sampled for the run's whole time (``hostio``), evidence only: a
        session that fails is recorded, never a stop."""
        if not c3.observed_run(self.cfg["run_id"]):
            return
        try:
            self.hostio = self.hostio_factory(self.cfg, self.ev.dir, self.run_max + DRAIN_OBSERVE_S
                                              + self.collect_kw["deadline_s"] + 3600)
            self.tl["hostio"] = {"start": self.hostio.start()}
        except Exception as e:  # noqa: BLE001 - evidence only
            self.hostio = None
            self.tl["hostio"] = {"error": f"{type(e).__name__}: {e}"[:300]}

    def stop_hostio(self):
        """The ``hostio`` sessions stopped, once (``finish`` stops them
        before the evidence is collected; ``execute`` again if ``finish``
        was cut short): recorded in the timeline, never a failure."""
        if getattr(self, "hostio", None) is None or "stop" in self.tl.get("hostio", {}):
            return
        try:
            res = self.hostio.stop()
        except Exception as e:  # noqa: BLE001 - evidence only
            res = {"error": f"{type(e).__name__}: {e}"[:300]}
        self.tl.setdefault("hostio", {})["stop"] = res

    def drain(self):
        """Plan §6.2: after a stop that is not a resource danger, keep the
        samplers up to 30 min to observe the drain; a resource or monitor
        rule firing meanwhile (the watchdog keeps watching) stops the test's
        services too."""
        d = self.tl["drain"] = {"start_ms": self.host_ms()}
        end = self.clock.monotonic() + DRAIN_OBSERVE_S
        while self.clock.monotonic() < end:
            rec = self.c.escalation()
            if rec and common.reason_class(rec.get("reason")) in ("resource", "monitor"):
                d["escalation"] = rec
                d["services"] = self.c.stop_services()
                break
            self.clock.sleep(self.poll_s)
        d["end_ms"] = self.host_ms()

    def _call(self, name, *args, **kw):
        """A final stop of the cluster: its result, or {"error": ...}."""
        try:
            return getattr(self.c, name)(*args, **kw)
        except KeyboardInterrupt:
            return {"error": "interrupted (SIGINT)"}
        except Exception as e:  # noqa: BLE001 - evidence first
            return {"error": f"{type(e).__name__}: {e}"[:300]}

    def final_stops(self):
        """The load, then the services, then the sampler, each stop confirmed
        from its verdict; the watching (the sentinel, then the watchdog) ends
        only when every
        process of the run is confirmed stopped. Unconfirmed stops are
        retried ``FINAL_STOP_ROUNDS`` times; if any is left, the sentinel and
        the watchdog are kept running, the run cannot pass, and the timeline
        says what needs an operator (``intervention``). Nothing is signalled
        on a guess: every stop goes through a recorded identity."""
        fs = self.tl.setdefault("final_stops", {})
        problems = {}
        load = fs["stop_load"] = self._call("stop_load")
        if not isinstance(load, dict):
            problems["stop_load"] = f"no result: {load!r}"[:300]
        elif "error" in load:
            problems["stop_load"] = load["error"]
        else:
            for n, v in load.items():
                if n == "guard_result":
                    if v and v.get("group_empty") is False:
                        problems["guard_result"] = f"the guard did not confirm its load's group empty: {v}"
                elif not stop_confirmed(v):
                    problems[n] = v
        setup = bool(getattr(self.c, "setup_started", False))
        left = None  # names to stop again; None: all
        merged = None  # the latest verdict of each service over the rounds
        for attempt in range(1 + FINAL_STOP_ROUNDS):
            svc = self._call("stop_services", left) if left is not None else self._call("stop_services")
            fs.setdefault("stop_services_rounds", []).append(svc)
            if merged is None or not isinstance(svc, dict) or "error" in svc or "error" in (svc.get("listing") or {}):
                merged = svc
            else:
                # A retry restates only what it stopped again; the listing is
                # the latest one.
                merged = dict(svc, verdicts=dict(merged.get("verdicts") or {}, **(svc.get("verdicts") or {})))
            fs["stop_services"] = merged
            bad = services_problems(merged, setup)
            if not bad:
                break
            left = {n for n in bad if n.endswith(".json")} or None
            if left is None:
                break  # a listing failure: retrying the same read decides nothing
            self.clock.sleep(5)
        problems.update(bad)
        # Every guard started.list names has a verdict from stop_load (the
        # services' stop never stops guards).
        listing = (merged or {}).get("listing") if isinstance(merged, dict) else None
        if isinstance(load, dict) and "error" not in load and isinstance(listing, dict):
            for name in listing.get("started") or []:
                key = "guard" if name == "guard" else name + ".json"
                if name.startswith("guard") and key not in load:
                    problems[name + ".json"] = "started, no stop verdict"
        # The sampler is the last process of the run watched by the sentinel.
        sampler = fs["stop_sampler"] = self._call("stop_sampler")
        if not stop_confirmed(sampler):
            problems["sampler.json"] = sampler
        if problems:
            fs["intervention"] = {
                "unconfirmed": problems,
                "watching": "kept: the sentinel and the watchdog were not stopped",
                "action": "stop the processes named above by their records, confirm, then stop the sentinel "
                          "(services/sentinel.json) and the watchdog; teardown refuses to remove anything until then",
            }
            self.ev.failures.append(f"final stops not confirmed: {sorted(problems)}")
            return False
        for name in ("stop_sentinel", "stop_watchdog"):
            v = fs[name] = self._call(name)
            if not stop_confirmed(v):
                self.ev.failures.append(f"{name}: not confirmed: {v}")
        return True

    def finish(self):
        if self.stop is None:
            try:
                rec = self.c.stop_record()
                if rec:
                    self.stop = dict(rec, stage=self.current)
            except Exception as e:  # noqa: BLE001
                self.ev.failures.append(f"stop_record: {e}")
                self.stop = {"reason": "monitor-failed", "stage": self.current, "detail": str(e)[:300]}
        cls = common.reason_class(self.stop["reason"]) if self.stop else None
        if self.stop and cls not in ("resource", "monitor") and self.stop.get("stage") not in (None, "1", "2"):
            try:
                self.drain()
            except KeyboardInterrupt:
                self.ev.failures.append("drain: interrupted (SIGINT): the stops and the evidence follow")
            except Exception as e:  # noqa: BLE001
                self.ev.failures.append(f"drain: {e}")
        # The safe stops first: the evidence is read only after them, and a
        # collection that fails or is cut short never delays a stop.
        stopped = self.final_stops() and all(stop_confirmed(self.tl["final_stops"].get(n))
                                             for n in ("stop_sentinel", "stop_watchdog"))
        # The baseline probe as the load last recorded it, once the load is
        # stopped (its final status): how and in which stage it ended.
        st = self._call("load_status")
        self.tl["baseline_probe"] = {
            "observed": st.get("baseline_probe") if isinstance(st, dict) and "error" not in st else None,
            "load_exit": st.get("exit") if isinstance(st, dict) else None,
            "read_error": st.get("error") if isinstance(st, dict) and "error" in st else
            (None if isinstance(st, dict) else f"no status: {st!r}"[:300])}
        if self.kind:
            # The binary file again at the run's end (evidence, as above).
            self.tl["binary_end"] = self._call("binary_end_hash") if hasattr(self.c, "binary_end_hash") \
                else {"error": "not read"}
        if hasattr(self.c, "boot_check"):
            boot = self.tl["host_boot"] = self._call("boot_check")
            rebooted = boot.get("rebooted") if isinstance(boot, dict) else None
            if rebooted:
                self.ev.failures.append("the host booted again during the run: processes found gone ended with it")
            elif rebooted is None:
                self.ev.failures.append(f"host_boot: not compared ({str(boot)[:200]}): a process found gone may "
                                        "have ended with a reboot")
            if rebooted is not False:
                cause = "host-reboot" if rebooted else "unknown (the host's boot could not be compared)"
                for v in gone_verdicts(self.tl.get("final_stops", {})):
                    v["cause"] = cause
        self.stop_hostio()
        parts = {}
        for name, f in (("samples", self.c.samples), ("ledger", self.c.ledger_records)):
            try:
                parts[name] = f()
            except Exception as e:  # noqa: BLE001
                self.ev.failures.append(f"{name}: {e}")
                parts[name] = None
        # Every file of the run on the host, saved and verified (bounded):
        # incomplete keeps the run on the host for a later collection.
        man = self._call("collect_evidence", self.ev.dir, meta={"host_boot": self.tl.get("host_boot")},
                         **self.collect_kw)
        if not isinstance(man, dict) or "error" in man:
            self.ev.failures.append(f"host_evidence: {(man or {}).get('error') if isinstance(man, dict) else man}")
            self.tl["host_evidence"] = {"complete": False, "error": str(man)[:300]}
        else:
            # A writer not confirmed stopped may still change what was saved:
            # complete as read, never taken as final.
            self.tl["host_evidence"] = {"complete": man["complete"] and stopped, "attempt": man["attempt"],
                                        "files": len(man["files"]), "incomplete": man["incomplete"]}
            if man["complete"] and not stopped:
                self.tl["host_evidence"]["state"] = "complete, writers not confirmed stopped"
            if not man["complete"]:
                self.ev.failures.append(f"host_evidence: incomplete: {man['incomplete'][:5]}")
        if self.kind in ("m", c3.CAP):
            # M9 (r110-next-plan.md §6.1): the evidence's size, from the saved
            # manifest (the ledger's bytes per attempt, the samples per round);
            # CAP1's too, as S's budget evidence.
            self.tl["m9"] = m9(man if isinstance(man, dict) else None, parts["ledger"], parts["samples"],
                               len(self.c.targets()))
            if c3.campaign_of(self.cfg["run_id"]) in c3.TIMED_COLLECTION:
                self.tl["m9"]["collection"] = collection_time(man if isinstance(man, dict) else None)
        self.ev.save("timeline.json", self.tl)
        for name in ("samples", "ledger"):
            if parts[name] is not None:
                self.ev.save(f"{name}.json", parts[name])
        if self.kind == "m":
            # Never Passed: Complete or Incomplete (Not run), §6.3.
            self.result = judge.judge_m(parts["samples"], parts["ledger"], self.tl, self.stop,
                                        self.cfg["judgement"], tuple(self.c.nodes()), tuple(self.c.gateways()),
                                        tuple(self.c.targets()))
        elif self.kind == c3.CAP:
            # Never judged for R-110 (§15 "CAP1"): Complete, Incomplete or
            # Not run, with the reclaim capacity's analysis (pre-fixed rules).
            self.result = cap.judge_cap(parts["samples"], parts["ledger"], self.tl, self.stop, self.cfg,
                                        tuple(self.c.nodes()), tuple(self.c.gateways()),
                                        accounting.read_smoke(self.ev.dir) if cap.accounted(self.cfg) else None)
        else:
            # A refusal-first stage 4's C1a and C1b read the cohort accounting.
            rf = judge.refusal_first(self.tl)
            self.result = judge.judge(parts["samples"] or [], parts["ledger"] or [], self.tl, self.stop,
                                      self.cfg["judgement"], tuple(self.c.nodes()), tuple(self.c.gateways()),
                                      cfg=self.cfg if rf else None,
                                      smoke=accounting.read_smoke(self.ev.dir) if rf and cap.accounted(self.cfg)
                                      else None)
        if getattr(self, "hostio", None) is not None:
            # Read by no criterion (r110-c7-plan.md D17a).
            try:
                self.result["observations"] = hostio.observations(self.ev.dir, self.cfg["hosts"], parts["samples"],
                                                                  self.tl, tuple(self.c.gateways()))
            except Exception as e:  # noqa: BLE001 - evidence only
                self.result["observations"] = {"error": f"{type(e).__name__}: {e}"[:300]}
        if self.ev.failures:
            self.result["evidence_failures"] = list(self.ev.failures)
            if self.result["outcome"] == judge.PASSED:
                self.result["outcome"] = judge.INCONCLUSIVE
            if self.result["outcome"] == judge.M_COMPLETE:
                self.result["outcome"] = judge.M_INCOMPLETE
                self.result.setdefault("missing", []).append("evidence: " + "; ".join(self.ev.failures)[:300])
        if self.tl.get("binary"):
            self.result["binary"] = self.tl["binary"]
        if c3.campaign_of(self.cfg["run_id"]) == c3.CAMPAIGN_L:
            # Read by the check before LCAP1 (r110-l-plan.md §5): after the
            # judge, so with its reading of the evidence.
            self.result["operator_memory"] = operator_memory((self.tl.get("final_stops") or {}).get("stop_watchdog"))
        self.ev.save("result.json", self.result)


def operator_memory(watchdog, rusage=None):
    """The operator's peak memory so far (r110-l-plan.md §5, the operator's
    row): this process's peak RSS and its largest waited-for child's (the
    watchdog among them), summed; ``bytes`` None unless the watchdog was
    stopped and waited for (its peak then counted)."""
    import resource
    get = rusage or resource.getrusage
    unit = 1 if sys.platform == "darwin" else 1024  # ru_maxrss: bytes on macOS, KiB on Linux
    own = get(resource.RUSAGE_SELF).ru_maxrss * unit
    kids = get(resource.RUSAGE_CHILDREN).ru_maxrss * unit
    waited = isinstance(watchdog, dict) and watchdog.get("verdict") == "stopped"
    return {"driver_peak_rss_bytes": own, "children_peak_rss_bytes": kids, "watchdog": watchdog,
            "bytes": own + kids if waited else None}


def m9(man, ledger, samples, n_targets):
    """M9's figures from a collection's manifest: the ledger's bytes per
    attempt and the samples' bytes per round; None where not known."""
    files = {f["path"]: f for f in (man or {}).get("files", []) if "size" in f}
    led, smp = files.get("run/load/ledger.jsonl"), files.get("run/samples.jsonl")
    attempts = ledger_mod.count(ledger, "intent") if ledger is not None else None
    rounds = (len(samples) / n_targets) if samples is not None and n_targets else None
    return {"manifest_complete": bool(man and man.get("complete")),
            "ledger_bytes": led["size"] if led else None, "attempts": attempts,
            "ledger_bytes_per_attempt": (led["size"] / attempts) if led and attempts else None,
            "samples_bytes": smp["size"] if smp else None, "sample_rounds": rounds,
            "samples_bytes_per_round": (smp["size"] / rounds) if smp and rounds else None}


def collection_time(man):
    """r110-l's collection at the run's end (L-T9): its attempt, whether it
    was complete, its seconds and the bytes it saved (the files carried from
    an earlier attempt not counted); None where not known."""
    if not man:
        return {"attempt": None, "complete": False, "seconds": None, "bytes": None}
    t0, t1 = man.get("started_wall_ms"), man.get("ended_wall_ms")
    saved = [f.get("saved_bytes") for f in man.get("files", []) if "link" not in f and "host" not in f]
    return {"attempt": man.get("attempt"), "complete": bool(man.get("complete")),
            "started_wall_ms": t0, "ended_wall_ms": t1,
            "seconds": (t1 - t0) / 1000 if isinstance(t0, int) and isinstance(t1, int) and t1 >= t0 else None,
            "bytes": sum(saved) if all(isinstance(b, int) for b in saved) else None}


def size_arg(s):
    """A positive byte count: an integer, or one with a K, M or G suffix
    (binary)."""
    m = re.fullmatch(r"([0-9]+)([KMG]?)", s.strip())
    n = int(m.group(1)) << {"": 0, "K": 10, "M": 20, "G": 30}[m.group(2)] if m else 0
    if n <= 0:
        raise argparse.ArgumentTypeError(f"not a positive size: {s!r}")
    return n


def seconds_arg(s):
    try:
        v = float(s)
    except ValueError:
        v = 0.0
    if not (0 < v < float("inf")):
        raise argparse.ArgumentTypeError(f"not a positive number of seconds: {s!r}")
    return v


def main(argv=None, now=None, cluster_factory=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("command", nargs="?", default="check", choices=["check", "preflight", "run", "collect", "teardown",
                                                                 "init-ledger", "close",
                                                                 "repair-orphan-sidecar", "build-candidate",
                                                                 "derive-s", "rejudge"])
    p.add_argument("config")
    p.add_argument("--approval")
    p.add_argument("--execute", action="store_true")
    p.add_argument("--evidence")
    # The host's evidence collection (run, collect, teardown): a log over its
    # cap keeps the run on the host until collected again with a larger cap.
    p.add_argument("--log-cap", type=size_arg, help="bytes saved of each log (K, M, G suffixes; default 64M)")
    p.add_argument("--log-total-cap", type=size_arg, help="bytes saved of all logs (default 512M)")
    p.add_argument("--collect-deadline", type=seconds_arg, help="seconds for the whole collection (default 1800)")
    p.add_argument("--inventory-timeout", type=seconds_arg, help="seconds for the host's listing (default 600)")
    p.add_argument("--call-timeout", type=seconds_arg, help="seconds for each hash or read (default 120)")
    a = p.parse_args(argv)
    if a.command == "derive-s":
        # Local only: R_b and S's values from a Complete M run's evidence
        # directory (its config.json, timeline.json, samples.json and
        # result.json), for the feasibility report (§6.4, §15 "R_b
        # derivation fixed"). Here ``config`` names that directory.
        try:
            d = a.config
            saved = common.read_json(os.path.join(d, "config.json"))
            out = c3.derive_r_b(saved["config"], common.read_json(os.path.join(d, "timeline.json")),
                                common.read_json(os.path.join(d, "samples.json")),
                                common.read_json(os.path.join(d, "result.json")))
        except (OSError, ValueError, KeyError, TypeError) as e:
            print(f"R_b not derived (the gate after M fails): {e}", file=sys.stderr)
            return 1
        print(json.dumps(dict(out, m_config_sha256=saved.get("config_sha256")), indent=1))
        return 0
    collect_kw = {k: v for k, v in (("log_cap", a.log_cap), ("total_cap", a.log_total_cap),
                                    ("deadline_s", a.collect_deadline), ("inventory_s", a.inventory_timeout),
                                    ("call_s", a.call_timeout)) if v is not None}
    try:
        # The memory limit is chosen at the preflight: only a run needs it.
        cfg, sha = load_config(a.config, execute=a.command == "run", legacy=a.command in ("collect", "teardown"))
    except (ConfigError, OSError, ValueError) as e:
        print(f"configuration refused: {e}", file=sys.stderr)
        return 2
    third = c3.third(cfg["run_id"]) is not None
    # A run of the campaign (the attempt ledger's), never a rehearsal.
    ledgered = c3.label(cfg["run_id"]) is not None
    # T6: the tools as they are now (every r110/*.py), named by the approval
    # of the third campaign's preflights and runs; the files the run copies
    # to the host are checked against the same digests.
    from . import evidence as evidence_mod
    tools = evidence_mod.tools_sha256() if third else None
    if a.command == "check":
        print(json.dumps({"run_id": cfg["run_id"], "config_sha256": sha,
                          **({"tools_sha256": tools["tree"]} if tools else {}),
                          "stages": [{k: v for k, v in s.items() if k != "steps"} | {
                              "steps": [st["kind"] for st in s["steps"]]} for s in stages(cfg)]}, indent=1))
        print("check only: nothing contacted. Connecting needs an approval and --execute.", file=sys.stderr)
        return 0
    if a.command == "rejudge":
        # Local only (r110-next-plan.md §15, after r110-c6's CAP2): a CAP of
        # r110-c6 whose only failure was a log capped at collection,
        # re-judged once its collection is complete (``campaign.rejudge``).
        try:
            out = c3.rejudge(cfg)
        except (OSError, c3.Refused) as e:
            print(f"refused: {e}", file=sys.stderr)
            return 2
        print(json.dumps(out, indent=1))
        return 0
    if a.command in ("init-ledger", "close", "repair-orphan-sidecar"):
        # The third campaign's attempt ledger (local only, no host): created
        # once; a run that left no verdict closed (never as Passed).
        if not ledgered:
            print(f"{a.command}: the third campaign's runs only (never a rehearsal)", file=sys.stderr)
            return 2
        try:
            if a.command == "init-ledger":
                out = {"attempt_ledger": cfg["attempt_ledger"],
                       "ledger_anchor": c3.init(cfg["attempt_ledger"], (now or datetime.datetime.now(
                           datetime.timezone.utc)).isoformat(), c3.campaign_of(cfg["run_id"]))}
            elif a.command == "repair-orphan-sidecar":
                out = c3.repair_orphan_sidecar(cfg)
            else:
                out = c3.close(cfg)
        except (OSError, c3.Refused) as e:
            print(f"refused: {e}", file=sys.stderr)
            return 2
        print(json.dumps(out, indent=1))
        return 0
    if not a.execute:
        print(f"{a.command} contacts the hosts: --execute and an approval are required", file=sys.stderr)
        return 2
    if a.command == "build-candidate":
        # Candidate H (§3, §15): built on the load host from the
        # configuration's commit; not a run (no ledger line, no load). It
        # prints the record and its sha256 for the configuration.
        if not ledgered or cfg["binary"].get("kind") != candidate.KIND:
            print("build-candidate: a third-campaign configuration of an unpublished candidate", file=sys.stderr)
            return 2
        from . import remote
        cl = (cluster_factory or remote.SshCluster)(cfg)
        repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
        try:
            rec, rsha = candidate.build(cfg, lambda cmd, stdin, timeout: cl.runner(
                cfg["hosts"][cfg["load_host"]], cmd, stdin, timeout), repo)
        except (RuntimeError, OSError, ValueError) as e:
            print(f"build-candidate failed: {e}", file=sys.stderr)
            return 1
        print(json.dumps({"record": rec, "record_sha256": rsha}, indent=1))
        return 0
    if third:
        # The third campaign's evidence root is the approved configuration's
        # (§7): the command line may only repeat it.
        if a.evidence and os.path.abspath(a.evidence) != cfg["evidence_root"]:
            print(f"--evidence {a.evidence} is not the configuration's evidence_root {cfg['evidence_root']}",
                  file=sys.stderr)
            return 2
        a.evidence = cfg["evidence_root"]
    if not a.evidence:
        print(f"{a.command} needs --evidence (the evidence root: the campaign's runs and preflights are read and "
              f"saved there; the host's evidence under <root>/{cfg['run_id']} before anything on the host is "
              "removed)", file=sys.stderr)
        return 2
    if c3.observed_run(cfg["run_id"]):
        # r110-c7: the test's FoundationDB traces collected whole take longer.
        collect_kw.setdefault("deadline_s", c3.COLLECT_S7)
    least = c3.collection_minimum(cfg["run_id"])
    if a.command in ("run", "collect", "teardown") and least is not None \
            and not (collect_kw.get("log_cap", 0) >= least[0] and collect_kw.get("total_cap", 0) >= least[1]):
        # r110-c6's CAP2 and S1: the collection limits of S's scale (§15);
        # r110-c7's CAP and S runs: with the test's FoundationDB traces.
        print(f"not approved: {cfg['run_id']} needs --log-cap of at least {least[0] >> 20}M and --log-total-cap of "
              f"at least {least[1] >> 20}M", file=sys.stderr)
        return 2
    if a.command in ("run", "collect", "teardown") and c3.campaign_of(cfg["run_id"]) == c3.CAMPAIGN_L \
            and not collect_kw["deadline_s"] <= c3.COLLECT_MAX_L:
        # r110-l: the collection within D19's 1.5 h (L-T9).
        print(f"not approved: {cfg['run_id']} takes --collect-deadline of at most {c3.COLLECT_MAX_L} s",
              file=sys.stderr)
        return 2
    now = now or datetime.datetime.now(datetime.timezone.utc)
    campaign = a.command in ("preflight", "run") and (campaign_run(cfg["run_id"]) is not None or third)
    try:
        # A run must end inside the window: its time and the drain's (the
        # third campaign's: and the collection of its evidence).
        duration = (min(run_max_s(cfg), cfg["limits"]["run_seconds"]) + DRAIN_OBSERVE_S
                    + (collect_kw.get("deadline_s", COLLECT_S) if third else 0)) if a.command == "run" else 0
        # r110-l's runs start in D19's hours only and end before the next
        # stall (r110-l-plan.md §2).
        why = c3.start_problem(cfg["run_id"], now, duration) if a.command == "run" else None
        if why:
            raise NotApproved(why)
        approval = check_approval(a.approval, sha, a.command, now, duration,
                                  campaign=(cfg, a.evidence) if campaign else None,
                                  tools_tree=tools["tree"] if tools else None)
        seed = preflight_boot_ids(a.evidence, cfg) if campaign and a.command == "run" else None
        if ledgered and not campaign and not c3.known(cfg, cfg["run_id"]):
            # Collect and teardown only for a run the ledger knows.
            raise NotApproved(f"{cfg['run_id']} made no contact in the campaign's attempt ledger")
        if ledgered and campaign:
            # The run's slot (r110-next-plan.md §7), consumed here, before
            # its first contact with a host.
            with open(a.approval, "rb") as f:
                approval_sha = hashlib.sha256(f.read()).hexdigest()
            claimed = c3.claim(cfg, a.command, approval, tools["tree"], approval_sha, now.isoformat(), a.evidence)
    except (NotApproved, c3.Refused) as e:
        print(f"not approved: {e}", file=sys.stderr)
        return 2
    if cluster_factory is None:
        from . import remote
        cluster_factory = remote.SshCluster
    cluster = cluster_factory(cfg)
    if tools is not None:
        cluster.tools_pin = tools
        # T4: the evidence root is one of the file systems the run writes.
        cluster.evidence_root = os.path.abspath(a.evidence)
    if seed is not None:
        # 0.2.0 plan §4.5: the watchdog starts from the preflight's boot IDs.
        cluster.boot_seed = seed
    if a.command == "preflight":
        res = cluster.preflight()
        if campaign:
            if not os.path.isdir(a.evidence):
                os.makedirs(a.evidence)
            common.atomic_write_json(preflight_record_path(a.evidence, cfg), {
                "run_id": cfg["run_id"], "config_sha256": sha, "at": now.isoformat(), "checks": res})
        print(json.dumps(res, indent=1))
        return 0
    if a.command in ("collect", "teardown"):
        d = os.path.join(a.evidence, cfg["run_id"])
        os.makedirs(d, exist_ok=True)
        res = cluster.collect_evidence(d, **collect_kw) if a.command == "collect" else cluster.teardown(d, **collect_kw)
        print(json.dumps(res if a.command == "teardown" else
                         {k: res[k] for k in ("complete", "attempt", "incomplete", "errors")}, indent=1))
        return 0 if (res.get("complete") if a.command == "collect" else "kept" not in res) else 1
    ev = Evidence(a.evidence, cfg["run_id"])
    if ledgered:
        # The ledger's head the run's own claim wrote (§7), with its evidence.
        ev.save("ledger-head.json", claimed["ledger_head"])
    ev.save("config.json", {"config": cfg, "config_sha256": sha})
    # The campaign's ledger reads the candidate and the archive from here.
    ev.save("approval.json", approval)
    res = Run(cfg, cluster, ev, collect=collect_kw).execute()
    if ledgered:
        try:
            c3.record_verdict(cfg, res["outcome"], os.path.join(ev.dir, "result.json"))
        except (OSError, c3.Refused) as e:
            # Not recorded: the slot rules take the run as not Complete.
            print(f"verdict not recorded in the attempt ledger: {e}", file=sys.stderr)
    print(json.dumps({"outcome": res["outcome"], "evidence": ev.dir}))
    if c3.rehearsal(cfg["run_id"]):
        return 0 if res["outcome"] == judge.REHEARSAL and not res.get("stop") else 1
    return 0 if res["outcome"] in (judge.PASSED, c3.COMPLETE) else 1


if __name__ == "__main__":
    sys.exit(main())
