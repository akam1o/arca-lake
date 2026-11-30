#!/usr/bin/env python3
"""Post-0.2.1 hardening, part B: functional checks on a private cluster.
Plan, conditions, increments, stop rules and envelope:
docs/verification/post-0.2.1-hardening.md.

  HOST_B=<ssh target of host B> HOST_C=<ssh target of host C> SOURCE_SHA=<commit> hardening-b.py build
  HOST_B=... HOST_C=... RUN_ID=<id> [OUT=dir] hardening-b.py run b1|b2|b3
  HOST_B=... HOST_C=... RUN_ID=<id> hardening-b.py teardown

HOST_A is not used. Run areas: HOST_B /mnt/arca-fdb/v022h-v3h, HOST_C
~/r110-dev/v022h-v3h (each with the marker file `.owner`); each run lives
in run-<id>/ under them. Only processes whose pid file is there and whose
command line names that directory are signalled. Host addresses and names
are replaced in every output, and the output is passed through
sanitize.py at the end. The binary under test is a plain release build of
SOURCE_SHA (`build`, record kind `rehearsal-build`).
"""

import json
import os
import re
import secrets
import shlex
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
HOSTS = {"b": os.environ.get("HOST_B", ""), "c": os.environ.get("HOST_C", "")}
RUN_ID = os.environ.get("RUN_ID") or time.strftime("%Y%m%d-%H%M%S")
OUT = Path(os.environ.get("OUT", str(HERE / "results" / f"hb-{RUN_ID}")))
MARKER = "post-0.2.1 hardening v3h (agent)"
RUN_MARKER = "post-0.2.1 hardening run"
ROOT_SPEC = {"b": "/mnt/arca-fdb/v022h-v3h", "c": "$HOME/r110-dev/v022h-v3h"}
ROOT = {}  # host -> absolute run area (resolved at start)
TD = "hb.arca-lake.invalid"
# S3 bucket names are 3-63 characters (the gateway refuses shorter ones
# with InvalidBucketName).
BUCKET = "hardening-b"
GIB = 1 << 30
MIB = 1 << 20

# Envelope (plan § Envelope).
MAX_SECONDS = 30 * 60
MAX_HTTP_ATTEMPTS = 20_000
MAX_WRITE_BYTES = 512 * MIB
MAX_LIVE = 1_000
FREE_FLOOR_BYTES = 10 * GIB
FREE_FLOOR_FRACTION = 0.20
MAX_RUN_BYTES = 10 * GIB

# Layout (plan § Hosts and layout): name -> (host, port, device_class).
NODES = {"h0": ("b", 9711, "hot"), "h1": ("b", 9712, "hot"), "c0": ("b", 9713, "cold"),
         "c1": ("b", 9714, "cold"), "k0": ("b", 9715, "nvme"),
         "h2": ("c", 9711, "hot"), "c2": ("c", 9712, "cold"), "c3": ("c", 9713, "cold")}
CONTROLLERS = {"ctl-1": "b", "ctl-2": "c"}
GATEWAY, GW_HOST, GW_PORT, GW_METRICS = "gw", "c", 9700, "127.0.0.1:9730"
CTL_HTTP = "127.0.0.1:9740"
FDB_PORT = 4710
PROXY_PORT = 9719
CACHE_CAPACITY = 4718592  # 4.5 MiB: four 1 MiB copies fit, a fifth does not
CHUNK = MIB

ADDR, HOSTNAMES, IDS, BINS, SECRETS = {}, {}, {}, {}, []
RESULTS = []
STATE = {"scenario": None, "ctl_watermarks": (1.0, 0.5), "h2_addr": None}


class Abort(Exception):
    """A stop condition (plan § Envelope): the scenario stops here."""


# --- pure helpers (tested locally) -----------------------------------------

M64 = (1 << 64) - 1


def id_salt(gen):
    """Port of arca_lake_placement::id_salt (crates/placement/src/lib.rs):
    splitmix64 finalizer of the two little-endian halves."""
    a = int.from_bytes(gen[:8], "little")
    b = int.from_bytes(gen[8:], "little")
    z = a ^ (((b << 29) | (b >> 35)) & M64)
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & M64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & M64
    return z ^ (z >> 31)


def tier_move_index(gen, pool_len):
    """Port of tier_move_index (crates/controller/src/tiering.rs)."""
    return 0 if pool_len == 0 else id_salt(gen) % pool_len


def expected_target(gen_hex, pool_ids):
    """The cold group a generation moves to: its pool sorted by id."""
    pool = sorted(pool_ids)
    return pool[tier_move_index(bytes.fromhex(gen_hex), len(pool))]


def free_floor(total_bytes):
    return max(FREE_FLOOR_BYTES, int(FREE_FLOOR_FRACTION * total_bytes))


def floor_problems(disks):
    """disks: {label: (total, free)} -> what crosses the floor."""
    return [f"{k}: {free >> 20} MiB free, floor {free_floor(total) >> 20} MiB"
            for k, (total, free) in sorted(disks.items()) if free < free_floor(total)]


def parse_metrics(text, names):
    """name -> value (sum over label sets) or None."""
    out = {}
    for n in names:
        vals = []
        for m in re.finditer(rf"^{re.escape(n)}(?:\{{[^}}]*\}})? (\S+)$", text, re.M):
            try:
                vals.append(float(m.group(1)))
            except ValueError:
                pass
        out[n] = sum(vals) if vals else None
    return out


def evict_reports(log_text):
    """`evict pass` lines of a controller log: [(evicted, delete_failures)]."""
    return [(int(m.group(1)), int(m.group(2))) for m in
            re.finditer(r"evict pass .*?evicted: (\d+), skipped_pinned: \d+, delete_failures: (\d+)", log_text)]


def reconcile_deleted(log_text):
    return sum(int(m.group(1)) for m in re.finditer(r"reconcile pass deleted=(\d+)", log_text))


def tiering_reports(log_text):
    """`tiering pass` lines: [(demoted_chunks, skipped_chunks)]."""
    return [(int(m.group(1)), int(m.group(2))) for m in
            re.finditer(r"tiering pass .*?demoted_chunks: (\d+), skipped_chunks: (\d+)", log_text)]


def not_whole_groups(out, key, bucket):
    """`integrity verify-object` output -> {chunk index: group} of the
    chunks it lists (not whole); None if the object line is missing."""
    if not re.search(rf"^object {re.escape(bucket)}/{re.escape(key)} .* verdict \w+", out, re.M):
        return None
    return {int(c): int(g) for c, g in re.findall(r"^  part \S+ chunk (\d+) id \S+ group (\d+) ", out, re.M)}


JUDGED_HEADERS = ("etag", "content-length", "content-type", "x-amz-meta-b2")


def headers_differ(before, after):
    """B2 condition 3: the judged headers of a HEAD before and after, and
    both answered 200 (Last-Modified is recorded, not judged)."""
    return (before.get("status") != 200 or after.get("status") != 200
            or any(before["headers"].get(h) != after["headers"].get(h) for h in JUDGED_HEADERS)
            or any(before["headers"].get(h) is None for h in JUDGED_HEADERS))


def generation_table(gens, chunks, expected, observed):
    """B2 condition 2, one row per object: its generation, its chunk count,
    the predicted cold group and the group each chunk was observed in by
    the probe; `match` when every chunk was observed, each in the
    predicted group. Stored with the evidence (b2-1 kept only the
    mismatches and the split)."""
    rows = []
    for k in sorted(gens):
        obs = {int(c): g for c, g in (observed.get(k) or {}).items()}
        match = sorted(obs) == list(range(chunks[k])) and set(obs.values()) == {expected[k]}
        rows.append({"key": k, "generation": gens[k], "chunks": chunks[k], "expected": expected[k],
                     "observed": {str(c): obs[c] for c in sorted(obs)}, "match": match})
    return rows


def unique_members(groups):
    """{group: [members]} -> {group: a member of that group only}."""
    out = {}
    for g, members in groups.items():
        others = {m for h, ms in groups.items() if h != g for m in ms}
        only = [m for m in members if m not in others]
        if only:
            out[g] = only[0]
    return out


def counter_delta(before, after, name):
    """The increment of a counter between two samples of one process, or
    None when the process changed (pid or start time): a reset is never
    read as no increment."""
    if (before["pid"], before["start"]) != (after["pid"], after["start"]):
        return None
    b, a = before["metrics"].get(name), after["metrics"].get(name)
    return None if a is None or b is None else a - b


# B3: synthetic messages. The identifiers are put together here so that no
# literal address or host name appears in a public file.
def b3_messages():
    host = "storage-7" + ".lab" + ".example"
    v6_digitless = "cafe" + "::" + "beef"
    v6_doc = "2001" + ":db8::7"
    at = "@"
    long_tail = " ".join(f"part{i} {host} {v6_doc}" for i in range(12))
    msgs = [
        ("M1", "dotted host without port", 13, f"B3M1 upstream {host} closed the stream", [host], True),
        ("M2", "digit-free IPv6", 13, f"B3M2 peer {v6_digitless} reset", [v6_digitless], True),
        ("M3", "bracketed address with port", 13, f"B3M3 connect [{v6_doc}]:9611 refused", [v6_doc], True),
        ("M4", "bracketed address without port", 13, f"B3M4 peer [{v6_digitless}] refused", [v6_digitless], True),
        ("M5", "user at dotted host", 13, f"B3M5 denied for ops{at}{host}", ["ops" + at, host], True),
        ("M6", "user at single label", 13, f"B3M6 denied for ops{at}node7", ["ops" + at + "node7"], True),
        ("M7", "fixed reason", 9, f"incarnation rejected: node adopted {host}, request carries B3M7", [], False),
        ("M8", "ordinary text", 13, "B3M8 segment seg-0001.arca at v0.2.1 failed, e.g. ratio 1.5", [], False),
        ("M9", "length bound", 13, f"B3M9 {long_tail}", [host, v6_doc], True),
        ("M10", "known limits", 13, "B3M10 node7 refused by ストレージ.example", [], False),
    ]
    return [{"id": i, "class": c, "code": code, "text": t, "identifiers": ids, "redacts": red}
            for i, c, code, t, ids, red in msgs]


FIXED_REASONS = ("node schema", "incarnation rejected", "node rejected", "capacity")


def judge_b3_text(msg, stored):
    """One stored `last_error` (or a displayed copy of it) against its
    message's class (plan § B3, table). Returns (ok, why); `ok` None for
    the documented limits (recorded, not judged)."""
    m = re.match(r"^write failed: ([^:]+): (.*)$", stored or "", re.S)
    if not m:
        return False, "not a write failure text"
    body = m.group(2)
    if msg["id"] == "M7":
        return body == "incarnation rejected", "fixed reason"
    if msg["id"] == "M10":
        return None, "known limits (recorded)"
    if len(body.encode()) > 256:
        return False, f"{len(body.encode())} bytes after the prefix"
    if msg["id"] == "M8":
        return body == msg["text"], "ordinary text unchanged"
    marker = msg["text"].split()[0]
    if marker not in body and msg["id"] != "M9":
        return False, "marker missing"
    low = body.lower()
    leaked = [i for i in msg["identifiers"] if i.lower() in low]
    if leaked:
        return False, f"identifiers kept: {leaked}"
    if msg["redacts"] and "<redacted>" not in body:
        return False, "no <redacted>"
    return True, "redacted"


def match_message(msgs, stored):
    """The message a stored text came from, by its marker (M7: its fixed
    reason; M9: its marker when kept)."""
    for msg in msgs:
        marker = msg["text"].split()[0] if msg["id"] != "M7" else "B3M7"
        if re.search(rf"(?<![\w]){re.escape(marker)}(?![\w])", stored or ""):
            return msg
    if stored and stored.endswith(": incarnation rejected"):
        return next(m for m in msgs if m["id"] == "M7")
    return None


def parse_task_lines(out):
    """`admin integrity list`: [(group, chunk, attempts, last_error)]."""
    rows = []
    for line in out.splitlines():
        m = re.match(r"^task group (\d+) chunk (\S+) .* attempts (\d+) next_attempt_ms .* "
                     r"last_error (None|Some\((.*)\))$", line)
        if m:
            err = None
            if m.group(5) is not None:
                try:
                    err = json.loads(m.group(5))
                except ValueError:
                    err = m.group(5).strip('"')
            rows.append((int(m.group(1)), m.group(2), int(m.group(3)), err))
    return rows


def parse_fence(out):
    """`admin delete-fence status` -> {generation, open, hold, nodes_at,
    nodes_other} (None when the record line is missing)."""
    m = re.search(r"^record generation (\d+) (open|closed)( operator_hold)? ", out, re.M)
    if not m:
        return None
    n = re.search(r"^nodes (\d+) at the record's generation and state (\d+) other (\d+)", out, re.M)
    return {"generation": int(m.group(1)), "open": m.group(2) == "open", "hold": bool(m.group(3)),
            "nodes_at": int(n.group(2)) if n else None, "nodes_other": int(n.group(3)) if n else None}


def checksum_tasks(out):
    """`admin integrity list`: {chunk: attempts} of the ChecksumMismatch tasks."""
    return {m.group(1): int(m.group(2)) for m in
            re.finditer(r"^task group \d+ chunk (\S+) reason ChecksumMismatch .* attempts (\d+) ", out, re.M)}


def remaining_messages(msgs, stored_texts):
    """B3: the messages whose class no stored text shows yet (the proxy
    serves only these; a class is dropped as soon as it is stored)."""
    done = {id(match_message(msgs, t)) for t in stored_texts if match_message(msgs, t)}
    return [m for m in msgs if id(m) not in done]


def b3_label(per_class):
    """`PASS for M1,M2; NOT RUN for M3` (M10 recorded, not judged); FAIL
    when any judged class failed, NOT RUN when none was stored."""
    by = {}
    for i, v in per_class.items():
        if i != "M10":
            by.setdefault(v["verdict"], []).append(i)
    key = lambda i: int(i[1:])  # noqa: E731
    parts = [f"{v} for {','.join(sorted(by[v], key=key))}" for v in ("FAIL", "PASS", "NOT RUN") if v in by]
    head = "FAIL" if "FAIL" in by else "PASS" if "PASS" in by else "NOT RUN"
    return head, "; ".join(parts)


def labeled(text, name, label, value):
    """The sample of `name{label="value"}`, or None."""
    m = re.search(rf'^{re.escape(name)}\{{[^}}]*\b{re.escape(label)}="{re.escape(value)}"[^}}]*\}} (\S+)$', text, re.M)
    return float(m.group(1)) if m else None


def task_passes(text):
    """`arca_controller_passes_total{task=...}` -> {task: passes}."""
    return {m.group(1): int(float(m.group(2))) for m in
            re.finditer(r'^arca_controller_passes_total\{task="([^"]+)"\} (\S+)$', text, re.M)}


def task_running(text):
    """`arca_controller_pass_running_since_seconds{task=...}` -> {task:
    unix seconds the running pass started, 0 when none runs}."""
    return {m.group(1): int(float(m.group(2))) for m in
            re.finditer(r'^arca_controller_pass_running_since_seconds\{task="([^"]+)"\} (\S+)$', text, re.M)}


def senders_running(running, senders=None):
    """The quieted senders with a pass running (their first pass, at the
    leader's start, not finished): it could send to k0 in the window."""
    senders = K0_SENDERS if senders is None else senders
    return sorted(t for t in senders if running.get(t, 0) != 0)


def attribute_k0_refusals(k0_ref, fails, window, senders=None):
    """C2: k0's fence refusals in the window (fault to the end of the evict
    pass) against the pass's delete failures. Only an exact match with no
    other task that may send to k0 having run in the window passes:
    cache reconciliation keeps a fenced copy without a log line or a
    counter, so an extra refusal could not be attributed."""
    senders = K0_SENDERS if senders is None else senders
    others = {t: n for t, n in window.items() if t in senders}
    if k0_ref is None:
        return False, "k0's refusal count unavailable (k0 restarted?)"
    if others:
        return False, f"other tasks that may send to k0 ran in the window: {others}"
    if k0_ref != fails:
        return False, f"k0 refused {k0_ref}, the pass failed {fails}: difference unattributed"
    return True, f"k0 refused {k0_ref} = the pass's delete failures; no other sender in the window"


def new_leader(old_holder, leader, now):
    """The controller id of a live lease holder other than `old_holder`
    (full holder string, id and instance), or None."""
    if not leader or leader["lease_until_ms"] / 1000 <= now:
        return None
    if old_holder is not None and leader.get("holder_full") == old_holder:
        return None
    return leader["holder"]


def population_outcome(before, after):
    """refill: what a GET's population did, from the gateway's counters
    (`populated`, `rejected` over capacity) before and after, or None
    while neither moved."""
    if (after.get("populated") or 0) > (before.get("populated") or 0):
        return "populated"
    if (after.get("rejected") or 0) > (before.get("rejected") or 0):
        return "rejected"
    return None


def quiet_between(end, now, mode):
    """B1 C cases: nothing of the previous controllers evicted between the
    previous case's end (`end`) and just before they are stopped (`now`),
    both sample() results. `mode` "c": controllers of a C case (evict every
    150 s): their evict pass counts unchanged. "setup": the setup's
    controllers (watermark 1.0, evict every 5 s: passes go on but cannot
    evict, usage <= capacity): evicted copies and cleanup counters
    unchanged. Same processes in both. Returns (ok, why)."""
    for cid in CONTROLLERS:
        a, b = end.get(cid) or {}, now.get(cid) or {}
        if (a.get("pid"), a.get("start")) != (b.get("pid"), b.get("start")):
            return False, f"{cid} is not the same process at the previous case's end and before the stop"
        if mode == "c":
            pa, pb = (a.get("passes") or {}).get("evict"), (b.get("passes") or {}).get("evict")
            if pa != pb:
                return False, f"{cid} ran an evict pass between the cases ({pa} -> {pb})"
        names = ("arca_controller_cache_evicted_total",) + CLEANUP["ctl"]
        moved = [n for n in names if (a.get("metrics") or {}).get(n) != (b.get("metrics") or {}).get(n)]
        if moved:
            return False, f"{cid}: {moved} changed between the cases"
    return True, f"{mode} controllers quiet between the cases"


def first_pass_ok(pre_copies, after_copies, fenced, counters_zero):
    """B1 C cases: the new leader's first evict pass (at its start) deletes
    nothing. Either the cache is below the 0.5 watermark (at most 2 of the
    4.5 MiB; any build), or the pass is fenced: since #90 a pass while this
    process holds no delete fence evicts nothing and counts
    evict_fenced_passes_total. Every case's read-back GETs all objects and
    refills the cache to capacity (each uncached GET populates), so the
    fenced form is the usual one. Populations still in flight may add
    copies meanwhile; an eviction would only remove them."""
    if not counters_zero:
        return False, "cleanup counters moved in the first pass"
    if pre_copies is None or after_copies is None:
        return False, "cache usage unreadable"
    if pre_copies <= 2:
        return True, f"below the watermark ({pre_copies} copies)"
    if fenced is not None and fenced >= 1 and after_copies >= pre_copies:
        return True, f"fenced no-op ({int(fenced)} fenced pass, {pre_copies} -> {after_copies} copies)"
    return False, (f"{pre_copies} -> {after_copies} copies, evict_fenced_passes_total {fenced}: "
                   "the first pass may have evicted without a fence")


def fault_slot(t_health, t_evict, health_every, now, lead=8, margin=10):
    """B1 C cases: whether to apply the fault now, at a health pass that
    just ended at `t_health`, before the evict pass expected at `t_evict`:
    "apply" when the pass is at least `lead` s away and the next health
    pass (which would carry an operator close into the controllers' own
    fence) comes at least `margin` s after it; "wait" for the next health
    pass when that one still leaves `lead` s; else "missed"."""
    if t_evict - now >= lead and t_health + health_every >= t_evict + margin:
        return "apply"
    if t_health + health_every + lead <= t_evict:
        return "wait"
    return "missed"


def unknown_processes(procs, known, marker_ok=True):
    """Processes in the run area (cmdline names it) that are neither one of
    ours by pid file (pid and start time) nor a command of this driver
    (its environment marker): [(pid, start, has_marker, cmdline)]."""
    return [p for p in procs if (p[0], p[1]) not in known and not (marker_ok and p[2])]


def parse_pidfiles(out):
    """`pid start` lines -> {(pid, start)}."""
    known = set()
    for line in out.splitlines():
        parts = line.split()
        if len(parts) == 2 and all(x.isdigit() for x in parts):
            known.add((int(parts[0]), int(parts[1])))
    return known


LEDGER = Path(os.environ.get("HB_LEDGER", str(Path.home() / "r110-runs" / "hardening-b-attempts.json")))
MAX_ATTEMPTS = 3


class Refused(Exception):
    """A fourth load-starting attempt of a scenario (rules: at most 3)."""


def ledger_claim(path, scenario, run_id, when):
    """Record a load-starting attempt of `scenario` before its load starts;
    refuse a fourth. The ledger lives on the operator's machine and is
    only appended to."""
    data = json.loads(path.read_text()) if path.exists() else {}
    runs = data.setdefault(scenario, [])
    if len(runs) >= MAX_ATTEMPTS:
        raise Refused(f"{scenario}: {len(runs)} attempts recorded ({', '.join(r['run_id'] for r in runs)}); "
                      "a fourth is refused")
    runs.append({"run_id": run_id, "claimed": when})
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")
    os.replace(tmp, path)
    return len(runs)


# --- plumbing ---------------------------------------------------------------

def redact(text):
    for h, a in ADDR.items():
        if a:
            text = re.sub(re.escape(a), f"<host-{h}>", text, flags=re.I)
    for h, names in HOSTNAMES.items():
        for n in names:
            text = re.sub(rf"(?<![\w.-]){re.escape(n)}(?![\w-])", f"<host-{h}>", text, flags=re.I)
    for h, t in HOSTS.items():
        if t:
            text = text.replace(t, f"<host-{h}>")
    for s in SECRETS:
        text = text.replace(s, "<secret>")
    return text


def log(msg):
    line = redact(f"{time.strftime('%H:%M:%S')} {msg}")
    print(line, flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / "driver.log", "a") as f:
        f.write(line + "\n")


def save(name, text):
    p = OUT / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(redact(text))


def ssh(h, cmd, timeout=120, check=False, input=None):
    try:
        # Every remote command carries this run's marker in its environment
        # (the unknown-process check tells the driver's commands by it).
        p = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", HOSTS[h],
                            f"export {DRIVER_ENV}={RUN_ID}; {cmd}"],
                           capture_output=True, text=True, timeout=timeout, input=input)
    except subprocess.TimeoutExpired:
        if check:
            raise RuntimeError(f"timeout on host {h}: {redact(cmd)[:200]}")
        return 124, "", "timeout"
    if check and p.returncode != 0:
        raise RuntimeError(f"host {h} rc {p.returncode}: {redact(cmd)[:200]}: {redact(p.stderr)[-400:]}")
    return p.returncode, p.stdout, p.stderr


def q(s):
    return shlex.quote(s)


def R(h):
    return f"{ROOT[h]}/run-{RUN_ID}"


def bin_(h):
    return f"{ROOT[h]}/bin/arca-lake"


def pki(h, cert):
    return f"{R(h)}/pki/{cert}"


def node_tls(h, cert):
    d = pki(h, cert)
    return f"ARCA_TLS_CA={d}/ca.pem ARCA_TLS_CERT={d}/cert.pem ARCA_TLS_KEY={d}/key.pem ARCA_TRUST_DOMAIN={TD}"


def fdb_tls(h, cert):
    d = pki(h, cert)
    return (f"ARCA_FDB_TLS_CA={d}/ca.pem ARCA_FDB_TLS_CERT={d}/cert.pem ARCA_FDB_TLS_KEY={d}/key.pem "
            f"ARCA_FDB_TLS_VERIFY_PEERS={q(f'Check.Valid=1,S.subjectAltName>=URI:spiffe://{TD}/fdb/')}")


DRIVER_ENV = "HB_DRIVER_RUN"


def start_time_sh(pid, proc="/proc"):
    """Shell: the start time (field 22 of /proc/<pid>/stat, clock ticks)."""
    return f"sed 's/.*) //' {proc}/{pid}/stat 2>/dev/null | cut -d' ' -f20"


def own_sh(r, proc="/proc"):
    """Shell function `own <pidfile>`: true when the file's pid runs with
    the recorded start time and a command line naming the run directory
    `r`; sets $q to the pid. Nothing else is ever signalled."""
    return (f'own() {{ read q s < "$1" 2>/dev/null && [ -n "$s" ] && '
            f'[ "$({start_time_sh("$q", proc)})" = "$s" ] && grep -qa {r}/ {proc}/$q/cmdline 2>/dev/null; }}; ')


def start_sh(r, name, cmd, env="", proc="/proc"):
    """Shell starting a process of the run: without the driver's marker
    (only its pid file makes it known, so one left over after a failed stop
    and a restart is an unknown process), its pid and start time recorded."""
    return (f"cd {r} && {{ echo \"=== start $(date -u +%FT%TZ)\" >> {r}/logs/{name}.log; "
            f"nohup env -u {DRIVER_ENV} {env} {cmd} >> {r}/logs/{name}.log 2>&1 < /dev/null & p=$!; "
            f"echo $p $({start_time_sh('$p', proc)}) > {r}/{name}.pid; }}")


def start(h, name, cmd, env=""):
    ssh(h, start_sh(R(h), name, cmd, env), check=True)


def alive(h, name):
    return ssh(h, f"{own_sh(R(h))}own {R(h)}/{name}.pid")[0] == 0


def signal(h, name, sig):
    rc, _, err = ssh(h, f"{own_sh(R(h))}own {R(h)}/{name}.pid && kill -{sig} $q")
    if rc != 0:
        raise RuntimeError(f"cannot signal {name} on host {h}: {redact(err)}")


def stop(h, name, secs=30):
    """Stop a process of the run: "TERM", "KILL" (it needed SIGKILL) or
    "not running"."""
    if not alive(h, name):
        return "not running"
    how = "TERM"
    signal(h, name, "TERM")
    end = time.time() + secs
    while time.time() < end and alive(h, name):
        time.sleep(0.5)
    if alive(h, name):
        how = "KILL"
        signal(h, name, "KILL")
        time.sleep(1)
    if alive(h, name):
        raise RuntimeError(f"{name} on host {h} still runs after SIGKILL")
    return how


def proc_identity(h, name):
    """(pid, start time in clock ticks since boot) of a process of ours."""
    rc, out, _ = ssh(h, f"{own_sh(R(h))}own {R(h)}/{name}.pid && echo $q $s")
    if rc != 0:
        return None, None
    pid, st = out.split()
    return int(pid), int(st)


def admin(args, timeout=90):
    return ssh("b", f"env {node_tls('b', 'admin')} {fdb_tls('b', 'admin')} timeout {timeout} {bin_('b')} admin "
                    f"--cluster-file {R('b')}/fdb.cluster {args}", timeout=timeout + 30)


def metrics_text(h, endpoint):
    return ssh(h, f"curl -s --max-time 5 http://{endpoint}/metrics")[1]


def log_size(h, name):
    _, out, _ = ssh(h, f"stat -c %s {R(h)}/logs/{name}.log 2>/dev/null || echo 0")
    return int(out.strip() or 0)


def log_since(h, name, offset):
    return ssh(h, f"tail -c +{offset + 1} {R(h)}/logs/{name}.log 2>/dev/null")[1]


def status():
    rc, out, err = admin("status")
    if rc != 0:
        raise RuntimeError(f"admin status: {redact(err)[-300:]}")
    groups, leader = {}, None
    for line in out.splitlines():
        m = re.match(r"^group (\d+) tier (\S+) (\S+) (\d+)\+(\d+) epoch (\d+) (\w+) members \[([\d, ]*)\]", line)
        if m:
            groups[int(m.group(1))] = {"tier": m.group(2), "scheme": m.group(3), "state": m.group(7),
                                       "members": [int(x) for x in m.group(8).split(",") if x.strip()]}
        m = re.match(r"^leader (\S+) token (\d+) lease_until_ms (\d+)", line)
        if m:
            leader = {"holder": m.group(1).split("@")[0], "holder_full": m.group(1),
                      "lease_until_ms": int(m.group(3))}
    return {"groups": groups, "leader": leader, "raw": out}


def fence_status():
    return parse_fence(admin("delete-fence status")[1])


def wait_for(what, fn, secs, every=2.0):
    end = time.time() + secs
    while time.time() < end:
        ENV.check()
        v = fn()
        if v:
            return v
        time.sleep(every)
    return None


# --- envelope and stop conditions ---------------------------------------------

class Envelope:
    def __init__(self):
        self.t0 = time.time()
        self.attempts = 0
        self.writes = 0
        self.live = set()
        self.stop_reason = None
        self.boot = {}
        self.samples = []

    def check(self):
        if self.stop_reason:
            raise Abort(self.stop_reason)
        if time.time() - self.t0 > MAX_SECONDS:
            self.stop_reason = "30 min wall time reached"
        elif self.attempts > MAX_HTTP_ATTEMPTS:
            self.stop_reason = f"{self.attempts} HTTP attempts"
        elif self.writes > MAX_WRITE_BYTES:
            self.stop_reason = f"{self.writes} bytes written"
        elif len(self.live) > MAX_LIVE:
            self.stop_reason = f"{len(self.live)} live objects"
        if self.stop_reason:
            raise Abort(self.stop_reason)

    def resources(self):
        """Free space on every file system used, the run areas' size and
        the boot ids; sets the stop reason when one is crossed."""
        disks, sizes, why = {}, {}, []
        for h in "bc":
            _, out, _ = ssh(h, f"df -B1 --output=size,avail {ROOT[h]} | tail -1; du -sb {R(h)} 2>/dev/null | cut -f1; "
                               "cat /proc/sys/kernel/random/boot_id")
            parts = out.split()
            if len(parts) < 4:
                why.append(f"host {h}: no resource sample")
                continue
            disks[f"host {h} run area"] = (int(parts[0]), int(parts[1]))
            sizes[h] = int(parts[2])
            boot = parts[3]
            if self.boot.setdefault(h, boot) != boot:
                why.append(f"host {h}: boot id changed")
            if sizes[h] > MAX_RUN_BYTES:
                why.append(f"host {h}: run area {sizes[h] >> 20} MiB above 10 GiB")
        why += floor_problems(disks)
        if STATE.get("processes_started"):
            for h in "bc":
                for p in area_unknown(h):
                    why.append(f"host {h}: unknown process {p[0]} in the run area: {p[3][:120]}")
        self.samples.append({"t": round(time.time() - self.t0, 1), "disks": {k: list(v) for k, v in disks.items()},
                             "run_bytes": sizes})
        if why and not self.stop_reason:
            self.stop_reason = "; ".join(why)
        return why


# Run on a host (stdin): every process whose command line names the run
# directory, with its start time and whether it carries the driver's marker.
AREA_PROCS = r"""
import json, os, sys
r, marker = sys.argv[1].encode(), sys.argv[2].encode()
out = []
for p in os.listdir("/proc"):
    if not p.isdigit() or int(p) in (os.getpid(), os.getppid()):
        continue
    try:
        with open(f"/proc/{p}/cmdline", "rb") as f:
            c = f.read()
        if r not in c:
            continue
        with open(f"/proc/{p}/stat") as f:
            st = int(f.read().rsplit(")", 1)[1].split()[19])
    except (OSError, ValueError, IndexError):
        continue
    try:
        with open(f"/proc/{p}/environ", "rb") as f:
            mine = marker in f.read().split(b"\0")
    except OSError:
        mine = False
    out.append([int(p), st, mine, c.replace(b"\0", b" ").decode(errors="replace")[:300]])
print(json.dumps(out))
"""


def area_processes(h):
    """Every process naming host h's run directory (but the listing's own)."""
    rc, out, _ = ssh(h, f"python3 -I - {R(h)}/ {DRIVER_ENV}={RUN_ID}", input=AREA_PROCS)
    if rc != 0:
        return None
    return json.loads(out.strip().splitlines()[-1])


def area_unknown(h):
    """Unknown processes in host h's run directory (plan § Envelope)."""
    procs = area_processes(h)
    _, pids, _ = ssh(h, f"cat {R(h)}/*.pid 2>/dev/null; true")
    if procs is None:
        return [("?", "?", False, "process listing failed")]
    return unknown_processes(procs, parse_pidfiles(pids))


ENV = Envelope()


def monitor():
    while True:
        time.sleep(60)
        try:
            ENV.resources()
        except Exception as e:  # noqa: BLE001 - recorded, never a silent pass
            ENV.stop_reason = ENV.stop_reason or f"resource monitor: {e}"


# --- S3 client ------------------------------------------------------------------

def s3(ops, bucket=BUCKET):
    """Run S3 operations on host C; counts attempts, writes and live keys."""
    ENV.check()
    rc, out, err = ssh("c", f"cd {R('c')} && python3 -I hardening-b-client.py {q(f'gw={ADDR[GW_HOST]}:{GW_PORT}')} "
                            f"{R('c')}/creds.json {bucket}", input=json.dumps(ops), timeout=900)
    if rc != 0 or "Traceback" in err:
        raise RuntimeError(f"client rc {rc}: {redact(err)[-600:]}")
    res = json.loads(out.strip().splitlines()[-1])
    ENV.attempts += res["attempts"]
    for o, r in zip(ops, res["results"]):
        if o["op"] == "put":
            ENV.writes += o["size"]
            if r["status"] == 200:
                ENV.live.add((bucket, o["key"]))
    ENV.check()
    return res["results"]


def put_objects(objs, bucket):
    """objs: [(key, size, meta)]; returns {key: (sha, size, etag)}."""
    ops = [{"op": "put", "key": k, "size": z, "seed": f"{RUN_ID}/{bucket}/{k}", "meta": m,
            "ctype": "application/x-hardening"} for k, z, m in objs]
    res = s3(ops, bucket)
    bad = [r for r in res if r["status"] != 200]
    if bad:
        raise RuntimeError(f"PUT failed: {bad[:3]}")
    return {r["key"]: (r["sha"], r["size"], r["etag"]) for r in res}


def read_back(expected, bucket):
    """GET every key; the keys that do not read back exactly."""
    res = s3([{"op": "get", "key": k} for k in sorted(expected)], bucket)
    return [r["key"] for r in res if r["status"] != 200 or r["sha"] != expected[r["key"]][0]]


# --- setup ----------------------------------------------------------------------

def addresses():
    for h in "bc":
        ADDR[h] = ssh(h, "hostname -I | awk '{print $1}'", check=True)[1].strip()
        HOSTNAMES[h] = sorted({n for n in ssh(h, "hostname; hostname -f; true")[1].split() if n},
                              key=len, reverse=True)
        ROOT[h] = ssh(h, f"echo {ROOT_SPEC[h]}", check=True)[1].strip()


# B1's controller cases run the health pass every 60 s (C_HEALTH), longer
# than the nodes' default rejoin lease (30 s): the nodes get 300 s there.
FENCE_LEASE = 300
# Retired shard records stay for the retention (B2 counts them as
# retained); the default, written out so that the command line shows it.
RECLAIM_RETENTION = 86_400


def cluster_line():
    """The private FoundationDB's cluster file line (TLS, on HOST_B)."""
    return f"hb:{RUN_ID.replace('-', '')}@{ADDR['b']}:{FDB_PORT}:tls"


def write_cluster_files():
    """The same cluster file on both hosts: HOST_C's controller and gateway
    reach the private FoundationDB on HOST_B through it."""
    for h in "bc":
        ssh(h, f"cat > {R(h)}/fdb.cluster", check=True, input=cluster_line() + "\n")


def valid_bucket(name):
    """S3 bucket naming: 3-63 lowercase letters, digits, '-' and '.',
    starting and ending with a letter or digit."""
    return bool(re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", name))


def node_cmd(n):
    h, port, _ = NODES[n]
    listen = f"{ADDR[h]}:{port}"
    lease = f" --fence-lease-secs {FENCE_LEASE}" if STATE["scenario"] == "b1" else ""
    return (f"{bin_(h)} storage-node --listen {listen} --dir {R(h)}/n-{n} --metrics-listen 127.0.0.1:{port + 100} "
            f"--capacity-bytes {GIB} --segment-max-bytes {64 * MIB} --reclaim-retention-secs {RECLAIM_RETENTION}"
            f"{lease}")


def cache_flags(high, low):
    return (f"--cache-tier fast --cache-capacity-bytes {CACHE_CAPACITY} --cache-high-watermark {high} "
            f"--cache-low-watermark {low} --cache-admit-after-misses 1")


# B1 C cases: evict every 150 s, health every 60 s (plan § B1, sequencing).
C_EVICT, C_HEALTH = 150, 60
FAULT_LEAD = 20  # s left before the evict pass when the fault starts
QUIET = 600  # C cases: gc, reconcile, reclaim interval (only their first pass)
# Leader tasks that may send a delete or a reclaim to k0 (a node counts
# both as fence refusals); evict is the one judged. Each has an interval
# flag `--<task>-interval-secs`. Not listed: health and scrub (no delete),
# recovery (returns at once unless the cluster is Restoring or
# VerificationPending, crates/controller/src/recovery.rs:85-90).
K0_SENDERS = ("gc", "reconcile", "reclaim", "repair", "rebalance", "tiering", "stripe-repair")
# B3: no repair pass while the tasks are created (600 s), then every 20 s.
B3_REPAIR_IDLE, B3_REPAIR = 600, 20


def ctl_cmd(cid, scenario, high=1.0, low=0.5, evict=5, health=5, repair=B3_REPAIR_IDLE, quiet=False):
    """`quiet` (B1 C cases): every other pass that may send a delete or a
    reclaim to k0 runs only at the leader's start."""
    h = CONTROLLERS[cid]
    other = (" ".join(f"--{t}-interval-secs {QUIET}" for t in K0_SENDERS) if quiet
             else "--reconcile-interval-secs 30")
    base = (f"{bin_(h)} controller --cluster-file {R(h)}/fdb.cluster --id {cid} --http {CTL_HTTP} "
            f"--failure-domain node --unhealthy-after-secs 600 --health-interval-secs {health} "
            f"{other} --scrub-interval-secs 0 --min-orphan-age-secs 60")
    if scenario == "b1":
        return f"{base} {cache_flags(high, low)} --evict-interval-secs {evict}"
    if scenario == "b2":
        return (f"{base} --tiering-tier cold --tiering-tier default --tiering-demote-after-secs 120 "
                "--tiering-interval-secs 15 --tiering-promote-reads 1000000")
    return f"{base} --stripe-repair-interval-secs {repair}"


def gw_cmd(scenario):
    h = GW_HOST
    base = (f"{bin_(h)} gateway --backend cluster --cluster-file {R(h)}/fdb.cluster --credentials-file "
            f"{R(h)}/creds.toml --listen {ADDR[h]}:{GW_PORT} --metrics-listen {GW_METRICS} --tier default "
            f"--k 2 --m 1 --chunk-bytes {CHUNK} --small-threshold 0 --failure-domain node --lease-secs 60")
    return f"{base} {cache_flags(1.0, 0.5)}" if scenario == "b1" else base


def tls_issue(role, name, cert):
    ssh("b", f"{bin_('b')} tls issue --ca-dir {R('b')}/ca --trust-domain {TD} --role {role} --name {q(name)} "
             f"--out {pki('b', cert)} --days 7 > /dev/null", check=True)


def push_pki():
    p = subprocess.run(f"ssh -o BatchMode=yes {HOSTS['b']} 'tar -cf - -C {R('b')} pki' | "
                       f"ssh -o BatchMode=yes {HOSTS['c']} 'tar -xf - -C {R('c')}'", shell=True, timeout=120)
    if p.returncode != 0:
        raise RuntimeError("pki copy failed")


def setup(scenario):
    for h in "bc":
        rc, out, _ = ssh(h, f"cat {ROOT[h]}/.owner 2>/dev/null; test -e {R(h)}")
        if not out.startswith(MARKER):
            raise RuntimeError(f"host {h}: no owner marker in the run area")
        if rc == 0:
            raise RuntimeError(f"host {h}: run directory exists: pick another RUN_ID")
        ssh(h, f"mkdir -p {R(h)}/logs && echo '{RUN_MARKER}' > {R(h)}/.owner", check=True)
    STATE["processes_started"] = True
    ENV.resources()
    if ENV.stop_reason:
        raise Abort(ENV.stop_reason)
    # Counted before any process or load starts; a fourth is refused.
    STATE["attempt"] = ledger_claim(LEDGER, scenario, RUN_ID, time.strftime("%Y-%m-%dT%H:%M:%S%z"))
    log(f"{scenario}: attempt {STATE['attempt']} of {MAX_ATTEMPTS} (ledger {LEDGER.name})")
    for f in ("three-host-client.py", "hardening-b-client.py", "hardening-proxy.py"):
        subprocess.run(["scp", "-q", "-o", "BatchMode=yes", str(HERE / f), f"{HOSTS['c']}:{R('c')}/{f}"],
                       check=True, timeout=60)
    write_cluster_files()
    ssh("b", f"mkdir -p {R('b')}/pki {R('b')}/fdb/data {R('b')}/fdb/log && "
             f"{bin_('b')} tls init-ca --dir {R('b')}/ca --name 'hb CA' --days 7 > /dev/null", check=True)
    for role, name in (("fdb", "1"), ("admin", "admin"), ("gateway", GATEWAY)):
        tls_issue(role, name, name if role != "fdb" else "fdb")
    for cid in CONTROLLERS:
        tls_issue("controller", cid, cid)
    d = pki("b", "fdb")
    start("b", "fdb", f"fdbserver -p {ADDR['b']}:{FDB_PORT}:tls -C {R('b')}/fdb.cluster -d {R('b')}/fdb/data "
                      f"-L {R('b')}/fdb/log --tls-certificate-file {d}/cert.pem --tls-key-file {d}/key.pem "
                      f"--tls-ca-file {d}/ca.pem --memory 2GiB --cache-memory 256MiB")
    time.sleep(3)
    a = pki("b", "admin")
    cli = (f"timeout 40 fdbcli -C {R('b')}/fdb.cluster --tls-certificate-file {a}/cert.pem --tls-key-file "
           f"{a}/key.pem --tls-ca-file {a}/ca.pem --timeout 30 --exec")
    ssh("b", f"{cli} 'configure new single ssd'", timeout=60)
    if not wait_for("fdb", lambda: "is available" in ssh("b", f"{cli} 'status minimal'", timeout=60)[1], 90):
        raise RuntimeError("private FoundationDB not available")
    rc, out, err = admin("init")
    if rc != 0:
        raise RuntimeError(f"admin init: {redact(err)[-300:]}")
    for n, (h, port, cls) in NODES.items():
        addr = f"{ADDR[h]}:{port}"
        if scenario == "b3" and n == "h2":
            addr = f"{ADDR[h]}:{PROXY_PORT}"  # registered at the proxy's address
            STATE["h2_addr"] = addr
        rc, out, err = admin(f"register-node --address {addr} --label node={n} --label device_class={cls}")
        m = re.search(r"node (\d+) registered", out)
        if rc != 0 or not m:
            raise RuntimeError(f"register {n}: {redact(out + err)[-300:]}")
        IDS[n] = int(m.group(1))
        tls_issue("node", str(IDS[n]), f"n-{n}")
    if scenario == "b3":
        tls_issue("node", str(IDS["h2"]), "proxy-h2")
    push_pki()
    write_credentials()
    for n, (h, _, _) in NODES.items():
        start(h, f"n-{n}", node_cmd(n), node_tls(h, f"n-{n}"))
    if scenario == "b3":
        start_proxy()
    time.sleep(3)
    for args in ("create-groups --tier default --device-class hot --count 1 --k 2 --m 1 "
                 f"--chunk-bytes {CHUNK} --small-threshold 0 --failure-domain node",
                 "create-groups --tier cold --device-class cold --count 2 --k 2 --m 1 "
                 f"--chunk-bytes {CHUNK} --small-threshold 0 --failure-domain node"):
        rc, out, err = admin(args)
        save(f"setup/{args.split()[2]}.txt", out + err)
        if rc != 0:
            raise RuntimeError(f"create-groups: {redact(err)[-300:]}")
    if scenario == "b2":
        st = status()
        cold = {g: x["members"] for g, x in st["groups"].items() if x["tier"] == "cold"}
        uniq = unique_members(cold)
        STATE["b2_probe"] = uniq
        if len(cold) != 2 or len(uniq) != len(cold):
            save("setup/status.txt", st["raw"])
            return result("setup", "FAIL", {"cold_groups": cold, "unique_members": uniq},
                          "B2: each of the 2 cold groups has a member in no other cold group (the mapping probe)")
    if scenario == "b1":
        rc, out, err = admin("create-cache-groups --tier fast --device-class nvme --protection none "
                             "--failure-domain node")
        save("setup/cache-groups.txt", out + err)
        if rc != 0:
            raise RuntimeError(f"create-cache-groups: {redact(err)[-300:]}")
    for cid, h in CONTROLLERS.items():
        start(h, cid, ctl_cmd(cid, scenario), f"{node_tls(h, cid)} {fdb_tls(h, cid)}")
    start(GW_HOST, GATEWAY, gw_cmd(scenario), f"{node_tls(GW_HOST, GATEWAY)} {fdb_tls(GW_HOST, GATEWAY)}")
    buckets = [BUCKET]
    ready = wait_for("gateway", lambda: s3([{"op": "mkbucket", "bucket": b} for b in buckets])[0]["status"] in
                     (200, 409), 180, every=5)
    st = status()
    save("setup/status.txt", st["raw"])
    fence = wait_for("fence open", lambda: (lambda f: f if f and f["open"] and f["nodes_at"] == len(NODES) else None)(
        fence_status()), 180, every=5)
    procs = {f"{h}:{p}": alive(h, p) for h, p in [("b", "fdb")] + [(NODES[n][0], f"n-{n}") for n in NODES]
             + [(h, c) for c, h in CONTROLLERS.items()] + [(GW_HOST, GATEWAY)]}
    ok = bool(ready) and all(procs.values()) and st["leader"] is not None and bool(fence)
    return result("setup", "PASS" if ok else "FAIL", {"processes": procs, "node_ids": IDS, "groups": st["groups"],
                                                       "leader": st["leader"], "delete_fence": fence},
                  "every process runs, a leader holds the lease, the gateway answers, and the delete fence is "
                  "open on every node")


def write_credentials():
    ak, sk = f"AKIAHB{secrets.token_hex(4).upper()}", secrets.token_hex(20)
    SECRETS.append(sk)
    toml = f'[[principal]]\nname = "owner"\n[[principal.key]]\nid = "{ak}"\nsecret = "{sk}"\n'
    ssh("c", f"umask 077 && cat > {R('c')}/creds.toml", check=True, input=toml)
    ssh("c", f"umask 077 && cat > {R('c')}/creds.json", check=True,
        input=json.dumps({"owner": [ak, sk], "other": [ak, sk]}))


def result(step, verdict, evidence, expected=""):
    RESULTS.append({"step": step, "verdict": verdict, "expected": expected, "evidence": evidence})
    save("results.json", json.dumps(RESULTS, indent=1, sort_keys=True, default=str))
    log(f"STEP {step}: {verdict}")
    return verdict


# --- B1 ---------------------------------------------------------------------------

CLEANUP = {"gw": ("arca_gateway_cache_cleanup_refused_total", "arca_gateway_cache_cleanup_failed_total"),
           "ctl": ("arca_controller_cleanup_refused_total", "arca_controller_cleanup_failed_total")}
GW_CACHE = ("arca_gateway_cache_populated_total", "arca_gateway_cache_admission_rejected_capacity_total",
            "arca_gateway_cache_fallback_node_total", "arca_gateway_cache_invalidations_total")
K0 = ("arca_node_index_entries", "arca_node_delete_fence_refusals_total", "arca_node_delete_fence_open",
      "arca_node_reclaim_pending_records", "arca_node_delete_fence_generation")
CTL = CLEANUP["ctl"] + ("arca_controller_cache_evicted_total", "arca_controller_delete_fence_open",
                        "arca_controller_delete_fence_generation", "arca_controller_leader_token",
                        "arca_controller_evict_fenced_passes_total")
# Local refusal (the process holds no open fence: nothing is sent) and the
# node's refusal (the delete reached k0), as the code words them.
LOCAL_REFUSAL = "delete fence closed in this process"
NODE_REFUSAL = "delete fence: node holds generation"


def sample():
    """Counters of every process of interest, each with its pid and start."""
    s = {"leader": (status()["leader"] or {}).get("holder")}
    pid, st = proc_identity(GW_HOST, GATEWAY)
    s["gw"] = {"pid": pid, "start": st,
               "metrics": parse_metrics(metrics_text(GW_HOST, GW_METRICS), CLEANUP["gw"] + GW_CACHE)}
    for cid, h in CONTROLLERS.items():
        pid, st = proc_identity(h, cid)
        text = metrics_text(h, CTL_HTTP)
        s[cid] = {"pid": pid, "start": st, "metrics": parse_metrics(text, CTL), "tasks": task_passes(text),
                  "running": task_running(text),
                  "passes": {t: labeled(text, "arca_controller_passes_total", "task", t) for t in ("evict", "health")},
                  "evict_running": labeled(text, "arca_controller_pass_running_since_seconds", "task", "evict")}
    h, port, _ = NODES["k0"]
    pid, st = proc_identity(h, "n-k0")
    s["k0"] = {"pid": pid, "start": st,
               "metrics": parse_metrics(metrics_text(h, f"127.0.0.1:{port + 100}"), K0) if pid else {}}
    rc, out, _ = admin("cache-usage --tier fast")
    m = re.search(r'"usage_bytes":(\d+)', out)
    s["cache_usage"] = int(m.group(1)) if m else None
    s["t"] = time.time()
    return s


def copies(s):
    return None if s["cache_usage"] is None else s["cache_usage"] // CHUNK


def wait_metric(proc_key, name, at_least, secs=60):
    def f():
        s = sample()
        v = s[proc_key]["metrics"].get(name)
        return s if v is not None and v >= at_least else None
    return wait_for(name, f, secs)


def gw_case(name, before, after, want_refused, want_failed, extra_ok, evidence, expected):
    refused = counter_delta(before["gw"], after["gw"], CLEANUP["gw"][0])
    failed = counter_delta(before["gw"], after["gw"], CLEANUP["gw"][1])
    ok = refused == want_refused and failed == want_failed and extra_ok
    return result(name, "PASS" if ok else "FAIL",
                  {"gateway_refused_delta": refused, "gateway_failed_delta": failed, "before": before,
                   "after": after, **evidence}, expected)


def k0_delta(before, after, name):
    b, a = before["k0"]["metrics"].get(name), after["k0"]["metrics"].get(name)
    same = (before["k0"]["pid"], before["k0"]["start"]) == (after["k0"]["pid"], after["k0"]["start"])
    return a - b if same and a is not None and b is not None else None


LEASE_SECS = 10  # the controllers' --lease-secs default
TAKEOVER_SECS = 60  # waiting for a new leader after a clean stop
TAKEOVER_AFTER_KILL_SECS = 90  # after a SIGKILL the old lease runs out first


def stop_controllers():
    """Stop both controllers: (the lease holder before, {cid: how})."""
    st = status()
    old = (st["leader"] or {}).get("holder_full")
    return old, {cid: stop(h, cid) for cid, h in CONTROLLERS.items()}


def start_controllers(scenario, high, low, old_holder, stops, evict=5, health=5, repair=B3_REPAIR, quiet=False):
    """Start both controllers and wait for a leader that is one of them: a
    lease holder other than `old_holder` (a SIGKILLed leader's lease stays
    in the record until it runs out, under the same controller id), bounded.
    Returns (leader id, log offsets, start time, takeover record)."""
    STATE["ctl_watermarks"] = (high, low)
    offsets = {}
    for cid, h in CONTROLLERS.items():
        offsets[cid] = log_size(h, cid)
        start(h, cid, ctl_cmd(cid, scenario, high, low, evict, health, repair, quiet),
              f"{node_tls(h, cid)} {fdb_tls(h, cid)}")
    t0 = time.time()
    killed = sorted(c for c, how in stops.items() if how == "KILL")
    bound = TAKEOVER_AFTER_KILL_SECS if killed else TAKEOVER_SECS
    lead = wait_for("new leader", lambda: new_leader(old_holder, status()["leader"], time.time()), bound)
    takeover = {"stops": stops, "killed": killed, "old_holder_changed": bool(lead), "bound_s": bound,
                "waited_s": round(time.time() - t0, 1)}
    if killed:
        log(f"controllers {killed} needed SIGKILL: waited {takeover['waited_s']} s for a new lease holder")
    return lead, offsets, t0, takeover


def restart_controllers(scenario, high, low, evict=5, health=5, repair=B3_REPAIR, quiet=False):
    old, stops = stop_controllers()
    lead, offsets, t0, takeover = start_controllers(scenario, high, low, old, stops, evict, health, repair, quiet)
    STATE.setdefault("takeovers", []).append(takeover)
    return lead, offsets, t0


def gw_population(s):
    m = s["gw"]["metrics"]
    return {"populated": m.get(GW_CACHE[0]), "rejected": m.get(GW_CACHE[1])}


def refill(objects, target_copies=4):
    """GET objects until the cache holds `target_copies` copies. A key
    whose population is rejected (over capacity) is passed over at once,
    not waited for. Returns (last sample, {key: outcome})."""
    outcomes = {}
    for k in sorted(objects):
        s = sample()
        if (copies(s) or 0) >= target_copies:
            return s, outcomes
        before = gw_population(s)
        s3([{"op": "get", "key": k}])
        got = wait_for("population", lambda: population_outcome(before, gw_population(sample())), 30)
        outcomes[k] = got or "no population in 30 s"
    return sample(), outcomes


def warning_lines(text):
    return [l for l in text.splitlines() if "cache copy not deleted" in l]


def b1_gateway(o, keys):
    # G1: four copies, then a fifth population rejected over capacity; its
    # copy's delete reaches k0 and succeeds.
    for k in keys[:4]:
        before = sample()
        s3([{"op": "get", "key": k}])
        wait_metric("gw", GW_CACHE[0], (before["gw"]["metrics"][GW_CACHE[0]] or 0) + 1, 30)
    before = sample()
    off = log_size(GW_HOST, GATEWAY)
    s3([{"op": "get", "key": keys[4]}])
    wait_metric("gw", GW_CACHE[1], (before["gw"]["metrics"][GW_CACHE[1]] or 0) + 1, 60)
    time.sleep(3)
    after = sample()
    warn = warning_lines(log_since(GW_HOST, GATEWAY, off))
    rej = counter_delta(before["gw"], after["gw"], GW_CACHE[1])
    v = gw_case("B1-G1-gateway-normal", before, after, 0, 0,
                rej == 1 and not warn and copies(after) == copies(before) and not read_back(o, BUCKET),
                {"path": "the delete reaches k0 and succeeds", "rejected_capacity_delta": rej,
                 "not_deleted_warnings": len(warn), "copies": [copies(before), copies(after)]},
                "population over capacity: copy deleted on k0; gateway refused +0, failed +0; rejected_capacity "
                "+1; cache usage unchanged; every object reads back")
    if v != "PASS":
        return v
    # G2: the fence closed. Within its 2 s refresh the gateway drops its own
    # fence and refuses the delete locally: nothing reaches k0.
    rc, out, err = admin("delete-fence close --reason 'hardening B1 G2' --yes")
    closed = rc == 0 and bool(wait_for("k0 closed", lambda: sample()["k0"]["metrics"].get(K0[2]) == 0, 60))
    if not closed:
        return result("B1-G2-gateway-refused-local", "FAIL", {"fence_close": redact(out + err)[-400:]})
    time.sleep(10)  # five gateway refreshes (2 s): its fence is closed
    before = sample()
    off = log_size(GW_HOST, GATEWAY)
    s3([{"op": "get", "key": keys[5]}])
    wait_metric("gw", GW_CACHE[1], (before["gw"]["metrics"][GW_CACHE[1]] or 0) + 1, 60)
    time.sleep(3)
    after = sample()
    lines = warning_lines(log_since(GW_HOST, GATEWAY, off))
    fence_ref = k0_delta(before, after, K0[1])
    rc2, out2, err2 = admin("delete-fence release --reason 'hardening B1 G2'")
    opened = wait_for("fence open", lambda: (lambda f: f if f and f["open"] and f["nodes_at"] == len(NODES)
                                             else None)(fence_status()), 90)
    off_ctl = {cid: log_size(h, cid) for cid, h in CONTROLLERS.items()}
    time.sleep(70)  # past the minimum orphan age (60 s) and a reconcile pass
    rec = sum(reconcile_deleted(log_since(h, cid, off_ctl[cid])) for cid, h in CONTROLLERS.items())
    return gw_case("B1-G2-gateway-refused-local", before, after, 1, 0,
                   len(lines) == 1 and LOCAL_REFUSAL in lines[0] and fence_ref == 0 and rc2 == 0 and bool(opened)
                   and rec >= 1 and not read_back(o, BUCKET),
                   {"path": "local refusal in the gateway (its fence closed): no delete sent",
                    "not_deleted_warnings": [redact(l)[-300:] for l in lines], "k0_fence_refusals_delta": fence_ref,
                    "fence_released": rc2 == 0 and bool(opened), "reconcile_deleted_after_release": rec},
                   "fence closed: the gateway refuses the over-capacity copy's delete locally; gateway refused +1, "
                   f"failed +0; one warning with '{LOCAL_REFUSAL}'; k0's fence refusals +0 (nothing reached it); "
                   "after release reconciliation deletes the orphan; every object reads back")


def b1_gateway_transport(o, keys):
    # G3: k0 stopped; a cached object's read fails, falls back, invalidates;
    # the invalidation's delete fails in transport.
    cached = keys[:4]
    stop("b", "n-k0")
    before = sample()
    res = s3([{"op": "get", "key": k} for k in cached])
    wait_metric("gw", CLEANUP["gw"][1], (before["gw"]["metrics"][CLEANUP["gw"][1]] or 0) + 1, 60)
    time.sleep(5)
    after = sample()
    fb = counter_delta(before["gw"], after["gw"], GW_CACHE[2])
    exact = all(r["status"] == 200 and r["sha"] == o[r["key"]][0] for r in res)
    start("b", "n-k0", node_cmd("k0"), node_tls("b", "n-k0"))
    time.sleep(10)
    again = sample()
    s3([{"op": "get", "key": cached[0]}])
    repop = wait_metric("gw", GW_CACHE[0], (again["gw"]["metrics"][GW_CACHE[0]] or 0) + 1, 60)
    return gw_case("B1-G3-gateway-transport", before, after, 0, fb, exact and fb is not None and fb >= 1
                   and bool(repop) and not read_back(o, BUCKET),
                   {"path": "the delete is sent to the stopped k0 (transport error)", "fallback_node_delta": fb,
                    "reads_exact": exact, "repopulated": bool(repop)},
                   "k0 stopped: every cached read falls back with the exact bytes and invalidates its copy; gateway "
                   "failed + (fallback_node delta, >= 1), refused +0; after k0's start a GET populates again")


def passes(cid):
    """One metrics read of a controller: (time, evict passes, health
    passes, whether an evict pass is running). The leader's scheduled tasks
    start together when it takes the lease."""
    text = metrics_text(CONTROLLERS[cid], CTL_HTTP)
    t = time.time()
    return (t, labeled(text, "arca_controller_passes_total", "task", "evict") or 0,
            labeled(text, "arca_controller_passes_total", "task", "health") or 0,
            bool(labeled(text, "arca_controller_pass_running_since_seconds", "task", "evict")))


def k0_fence_open_at(lead, generation_above):
    """The leader and k0 hold the same open generation, above the given
    one (the leader's own fence is set in the pass that opens it)."""
    lm = parse_metrics(metrics_text(CONTROLLERS[lead], CTL_HTTP), CTL)
    km = parse_metrics(metrics_text(NODES["k0"][0], f"127.0.0.1:{NODES['k0'][1] + 100}"), K0)
    g = lm.get("arca_controller_delete_fence_generation")
    if (lm.get("arca_controller_delete_fence_open") == 1 and g is not None and g > generation_above
            and km.get(K0[4]) == g and km.get(K0[2]) == 1):
        return {"generation": g}
    return None


def b1_controller_case(o, keys, case, fault):
    """One controller case (plan § B1, sequencing): restart at watermark 0.5
    with a long evict interval; the first evict pass finds the cache below
    the watermark; refill; apply the fault right after the last health pass
    before the second evict pass, once the new leader's fence is open on
    k0; judge that pass."""
    before_stop = sample()
    quiet, quiet_why = quiet_between(STATE.get("case_end") or {}, before_stop, STATE.get("ctl_mode", "setup"))
    if not quiet:
        return result(case, "FAIL", {"sequencing": quiet_why, "case_end": STATE.get("case_end"),
                                     "before_stop": before_stop},
                      "sequencing: the previous controllers evicted nothing between the previous case's end and "
                      "their stop")
    gen_before = (fence_status() or {}).get("generation", 0)
    old_holder, stops = stop_controllers()
    pre = sample()  # no controller runs: the cache as the new leader finds it
    lead, offsets, t0, takeover = start_controllers("b1", 0.5, 0.25, old_holder, stops, C_EVICT, C_HEALTH,
                                                    quiet=True)
    STATE["ctl_mode"] = "c"
    if not lead:
        return result(case, "FAIL", {"takeover": takeover}, "a new leader (a lease holder other than the "
                                                            "stopped one) within the bound")
    first = lead and wait_for("first evict pass", lambda: (lambda p: p if p[1] >= 1 and not p[3] else None)(
        passes(lead)), 60, every=0.5)
    if not first:
        return result(case, "FAIL", {"leader": lead, "first_pass": bool(first)}, "a leader and its first evict pass")
    # The next evict pass starts C_EVICT after this one ended (observed
    # within 0.5 s and one metrics read).
    t_evict = first[0] + C_EVICT
    after_first = sample()
    first_clean = all((after_first[lead]["metrics"].get(n) or 0) == 0 for n in CLEANUP["ctl"])
    fenced = after_first[lead]["metrics"].get("arca_controller_evict_fenced_passes_total")
    first_ok, first_why = first_pass_ok(copies(pre), copies(after_first), fenced, first_clean)
    if not first_ok:
        return result(case, "FAIL", {"leader": lead, "copies": [copies(pre), copies(after_first)],
                                     "evict_fenced_passes": fenced, "first_pass_counters_zero": first_clean,
                                     "why": first_why},
                      "the new leader's first evict pass deletes nothing: the cache below the 0.5 watermark, or the "
                      "pass fenced (#90: evict_fenced_passes_total >= 1, no copy evicted), cleanup counters 0")
    refilled, refill_outcomes = refill(keys)
    ev = {"leader": lead, "fence_generation_before": gen_before, "first_pass_counters_zero": first_clean,
          "first_pass": first_why, "evict_fenced_passes_first": fenced, "copies_before_restart": copies(pre),
          "copies_refilled": copies(refilled), "refill": refill_outcomes, "between_cases": quiet_why,
          "takeover": takeover}
    applied, h_seen = None, passes(lead)[2]
    while applied is None:
        ENV.check()
        t_now, _, h_now, _ = passes(lead)
        if h_now > h_seen:
            h_seen = h_now
            slot = fault_slot(t_now, t_evict, C_HEALTH, time.time(), lead=FAULT_LEAD)
            open_now = k0_fence_open_at(lead, gen_before)
            if slot == "apply" and open_now:
                applied = open_now
                break
            if slot == "missed" or (slot == "apply" and not open_now and t_now + C_HEALTH > t_evict):
                ev.update({"sequencing": slot, "fence_open": bool(open_now)})
                return result(case, "FAIL", ev, "the fault applied after the new leader's fence opened on k0 and "
                                                "before the second evict pass (driver sequencing)")
        if time.time() > t_evict + 30:
            return result(case, "FAIL", {**ev, "sequencing": "no slot"}, "driver sequencing")
        time.sleep(0.5)
    health_at_fault = h_seen
    ev["fence_open_generation"] = applied["generation"]
    at_fault = sample()  # k0's refusal count before any delete of the pass
    if fault == "fence":
        rc, out, err = admin("delete-fence close --reason 'hardening B1 C2' --yes")
        if rc != 0:
            return result(case, "FAIL", {**ev, "fence_close": redact(out + err)[-400:]})
    if fault == "k0":
        stop("b", "n-k0")
    ev["fault_applied_s_before_pass"] = round(t_evict - time.time(), 1)
    done = wait_for("second evict pass", lambda: (lambda p: p if p[1] >= 2 and not p[3] else None)(passes(lead)),
                    max(30, t_evict - time.time() + 60), every=0.5)
    health_after = done[2] if done else passes(lead)[2]
    after = sample()
    lead_after = after["leader"]
    if fault == "fence":
        rc2, _, _ = admin("delete-fence release --reason 'hardening B1 C2'")
        ev["fence_released"] = rc2 == 0 and bool(wait_for(
            "open", lambda: (lambda f: f if f and f["open"] and f["nodes_at"] == len(NODES) else None)(fence_status()),
            C_HEALTH + 60, every=5))
    if fault == "k0":
        start("b", "n-k0", node_cmd("k0"), node_tls("b", "n-k0"))
        time.sleep(10)
    h = CONTROLLERS[lead]
    text = log_since(h, lead, offsets[lead])
    reports = evict_reports(text)
    warns = warning_lines(text)
    evicted = sum(e for e, _ in reports)
    fails = sum(f for _, f in reports)
    lv = after[lead]["metrics"]
    ref, fl = lv.get(CLEANUP["ctl"][0]), lv.get(CLEANUP["ctl"][1])
    followers = [after[c]["metrics"] for c in CONTROLLERS if c != lead]
    k0_ref = k0_delta(at_fault, after, K0[1]) if fault == "fence" else None
    want = {None: (0, 0), "fence": (fails, 0), "k0": (0, fails)}[fault]
    ok = (bool(done) and lead_after == lead and first_clean and copies(refilled) == 4 and evicted >= 1
          and (ref, fl) == want and all(f.get(CLEANUP["ctl"][0]) == 0 and f.get(CLEANUP["ctl"][1]) == 0
                                        for f in followers)
          and not any(LOCAL_REFUSAL in w for w in warns) and not read_back(o, BUCKET)
          and ev.get("fence_released", True))
    if fault is None:
        ok = ok and fails == 0 and not warns
    else:
        ok = ok and fails >= 1 and len(warns) == fails
    window = {t: n - at_fault[lead]["tasks"].get(t, 0) for t, n in after[lead]["tasks"].items()
              if n > at_fault[lead]["tasks"].get(t, 0)}
    ev["tasks_in_window"] = window
    # No quieted sender may have a pass running at the fault or at the end
    # of the judged pass (its pass count alone would not show it).
    busy = {"at_fault": senders_running(at_fault[lead]["running"]),
            "after_pass": senders_running(after[lead]["running"])}
    ev["senders_running"] = busy
    ok = ok and not busy["at_fault"] and not busy["after_pass"]
    if fault == "fence":
        # The deletes reached k0: no health pass carried the close into
        # the leader's own fence before the pass ended; every k0 refusal
        # in the window is one of the pass's.
        attributed, why = attribute_k0_refusals(k0_ref, fails, window)
        ev["k0_refusals_attribution"] = why
        ok = ok and health_after == health_at_fault and attributed and all(NODE_REFUSAL in w for w in warns)
    ev.update({"path": {None: "deletes reach k0 and succeed", "fence": "deletes reach k0, which refuses them "
                        "(its fence closed; the leader's still open)", "k0": "deletes sent to the stopped k0 "
                        "(transport error)"}[fault],
               "second_pass_done": bool(done), "leader_after": lead_after, "evict_reports": reports,
               "evicted": evicted, "delete_failures": fails, "leader_refused": ref, "leader_failed": fl,
               "warnings": [redact(w)[-300:] for w in warns], "k0_fence_refusals_delta": k0_ref,
               "health_passes": [health_at_fault, health_after], "pre_restart": pre, "at_fault": at_fault,
               "after": after})
    return result(case, "PASS" if ok else "FAIL", ev,
                  "the new leader's first evict pass finds the cache below 0.5 (counters 0); after the refill and "
                  "the fault its second pass evicts (>= 1); its refused/failed equal (0,0) normal, "
                  "(delete_failures,0) with k0's fence closed, (0,delete_failures) with k0 stopped, delete_failures "
                  ">= 1 under a fault, one warning per failure and none a local refusal; with the fence closed no "
                  "health pass between the fault and the end of the pass, k0's fence refusals + delete_failures; "
                  "no quieted sender (gc, reconcile, reclaim, repair, rebalance, tiering, stripe-repair) with a "
                  "pass running at the fault or at the end of the pass (else FAIL, the task named in "
                  "senders_running); the follower stays (0,0); every object reads back")


def b1(objs):
    o = put_objects(objs, BUCKET)
    keys = sorted(o)
    STATE["ctl_mode"] = "setup"
    for step in (lambda: b1_gateway(o, keys), lambda: b1_gateway_transport(o, keys),
                 lambda: b1_controller_case(o, keys, "B1-C1-controller-normal", None),
                 lambda: b1_controller_case(o, keys, "B1-C2-controller-refused-node", "fence"),
                 lambda: b1_controller_case(o, keys, "B1-C3-controller-transport", "k0")):
        if step() != "PASS":
            return
        STATE["case_end"] = sample()  # after the case's read-back and recovery


# --- B2 ---------------------------------------------------------------------------

def object_generation(key, bucket):
    _, out, _ = admin(f"integrity verify-object --bucket {bucket} --key {q(key)}")
    m = re.search(r"generation ([0-9a-f]{32})", out)
    return m.group(1) if m else None


def decode_ok(key, bucket):
    return admin(f"integrity verify-object --bucket {bucket} --key {q(key)} --decode", timeout=300)[0] == 0


def tiers_of(bucket):
    _, out, _ = admin(f"tiering objects --bucket {bucket}")
    return {m.group(1): set(m.group(2).split("+")) for m in
            re.finditer(r"^object (\S+) generation \S+ tiers (\S+) ", out, re.M)}


def scrub_group(g):
    rc, out, _ = admin(f"integrity scrub --group {g} --wait", timeout=600)
    m = re.search(r"verified (\d+) bytes (\d+) findings \[([\d, ]+)\] enqueued (\d+) errors (\d+) retained (\d+) "
                  r"retained_damaged (\d+) in_flight (\d+) unclassified (\d+)", out)
    if not m:
        return None
    f = [int(x) for x in m.group(3).split(",")]
    v = {k: int(m.group(i)) for i, k in ((1, "verified"), (5, "errors"), (6, "retained"), (8, "in_flight"),
                                           (9, "unclassified"))}
    v["findings"] = f
    v["placed"] = v["verified"] - v["retained"] - v["in_flight"] - f[4]
    return v


def b2():
    objs = [(f"b2/s{i:02d}", 100_000 + i * 45_000, {"b2": f"v{i}"}) for i in range(20)]
    objs += [(f"b2/m{i}", 3 * MIB, {"b2": f"m{i}"}) for i in range(4)]
    o = put_objects(objs, BUCKET)
    chunks = {k: -(-z // CHUNK) for k, z, _ in objs}
    before = {r["key"]: r for r in s3([{"op": "head", "key": k} for k in sorted(o)])}
    gens = {k: object_generation(k, BUCKET) for k in o}
    decoded = all(decode_ok(k, BUCKET) for k in o)
    st = status()
    cold = sorted(g for g, x in st["groups"].items() if x["tier"] == "cold")
    hot = [g for g, x in st["groups"].items() if x["tier"] == "default"]
    sc0 = {g: scrub_group(g) for g in st["groups"]}
    offsets = {cid: log_size(h, cid) for cid, h in CONTROLLERS.items()}
    t_written = time.time()
    moved = wait_for("all cold", lambda: (lambda t: t if len(t) == len(o) and all(v == {"cold"} for v in t.values())
                                          else None)(tiers_of(BUCKET)), 12 * 60, every=15)
    if not moved:
        return result("B2-tier-moves", "FAIL", {"tiers": {k: sorted(v) for k, v in tiers_of(BUCKET).items()},
                                                "waited_s": round(time.time() - t_written)})
    time.sleep(150)  # quiet: past the orphan age and a reconcile pass
    reports = {cid: tiering_reports(log_since(h, cid, offsets[cid])) for cid, h in CONTROLLERS.items()}
    demoted = sum(d for r in reports.values() for d, _ in r)
    skipped = sum(s for r in reports.values() for _, s in r)
    failed_moves = sum(log_since(h, cid, offsets[cid]).count("chunk migration failed") for cid, h in CONTROLLERS.items())
    sc1 = {g: scrub_group(g) for g in st["groups"]}
    expected = {k: expected_target(gens[k], cold) for k in o}
    # Mapping probe: stop a node of one cold group only, read which chunks
    # are not whole, start it again; for each cold group.
    uniq = unique_members({g: st["groups"][g]["members"] for g in cold})
    by_id = {i: n for n, i in IDS.items()}
    observed = {k: {} for k in o}
    for g in cold:
        n = by_id[uniq[g]]
        stop(NODES[n][0], f"n-{n}")
        for k in o:
            _, out, _ = admin(f"integrity verify-object --bucket {BUCKET} --key {q(k)}")
            nw = not_whole_groups(out, k, BUCKET) or {}
            for c, grp in nw.items():
                observed[k][c] = grp
        start(NODES[n][0], f"n-{n}", node_cmd(n), node_tls(NODES[n][0], f"n-{n}"))
        time.sleep(10)
    table = generation_table(gens, chunks, expected, observed)
    mapping_bad = {r["key"]: {"expected": r["expected"], "observed": r["observed"]} for r in table if not r["match"]}
    after = {r["key"]: r for r in s3([{"op": "head", "key": k} for k in sorted(o)])}
    meta_bad = [k for k in o if headers_differ(before[k], after[k])]
    content_bad = read_back(o, BUCKET)
    decoded_after = all(decode_ok(k, BUCKET) for k in o)
    want_placed = {g: 3 * sum(chunks[k] for k in o if expected[k] == g) for g in cold}
    placed_ok = all(sc1[g] and sc1[g]["placed"] == want_placed[g] for g in cold)
    hot_ok = all(sc1[g] and sc1[g]["placed"] == 0 and sc1[g]["retained"] - (sc0[g] or {}).get("retained", 0)
                 == 3 * sum(chunks.values()) for g in hot)
    clean = all(v and v["errors"] == 0 and v["unclassified"] == 0 and v["in_flight"] == 0 and not any(v["findings"])
                for v in sc1.values())
    ok = (decoded and demoted == sum(chunks.values()) and skipped == 0 and failed_moves == 0 and not mapping_bad
          and len(uniq) == len(cold) and not meta_bad and not content_bad and decoded_after and placed_ok and hot_ok
          and clean)
    split = {g: sum(1 for k in o if expected[k] == g) for g in cold}
    return result("B2-tier-moves", "PASS" if ok else "FAIL",
                  {"objects": len(o), "chunks": sum(chunks.values()), "demoted_chunks": demoted,
                   "skipped_chunks": skipped, "migration_failed_lines": failed_moves,
                   "moved_after_s": round(time.time() - t_written), "cold_groups": cold, "split_recorded": split,
                   "probe_nodes": {g: by_id[uniq[g]] for g in uniq}, "mapping_mismatches": mapping_bad,
                   "metadata_mismatches": meta_bad, "content_mismatches": content_bad, "decode_before": decoded,
                   "decode_after": decoded_after, "placed_expected": want_placed, "scrub_before": sc0,
                   "scrub_after": sc1, "per_generation": table},
                  f"all {len(o)} generations ({sum(chunks.values())} chunks) in cold; demoted_chunks "
                  f"{sum(chunks.values())}, skipped 0, no migration failure; every chunk in pool[id_salt(gen) % 2] "
                  "(per_generation); content, ETag, length, type and x-amz-meta-b2 unchanged; decode exit 0; cold "
                  f"placed shards = 3 x predicted chunks; default group 0 placed, retained +{3 * sum(chunks.values())}; "
                  "scrubs clean")


# --- B3 ---------------------------------------------------------------------------

def start_proxy():
    h = "c"
    d = pki(h, "proxy-h2")
    ssh(h, f"echo '{{\"mode\": \"pass\"}}' > {R(h)}/proxy.json", check=True)
    start(h, "proxy", f"python3 -I {R(h)}/hardening-proxy.py --listen {ADDR[h]}:{PROXY_PORT} "
                      f"--target {ADDR[h]}:{NODES['h2'][1]} --control {R(h)}/proxy.json --log {R(h)}/logs/proxy.jsonl "
                      f"--cert {d}/cert.pem --key {d}/key.pem")


def proxy_mode(mode, messages=None):
    body = {"mode": mode}
    if messages:
        body["messages"] = [{"code": m["code"], "text": m["text"]} for m in messages]
    ssh("c", f"cat > {R('c')}/proxy.json.new && mv {R('c')}/proxy.json.new {R('c')}/proxy.json", check=True,
        input=json.dumps(body))
    time.sleep(1)


def b3():
    objs = [(f"b3/o{i:02d}", MIB, {}) for i in range(12)]
    o = put_objects(objs, BUCKET)
    st = status()
    hot = next(g for g, x in st["groups"].items() if x["tier"] == "default")
    idx = st["groups"][hot]["members"].index(IDS["h2"])
    gens = {k: object_generation(k, BUCKET) for k in o}
    stop("c", "n-h2")
    flipped = []
    for k, gen in gens.items():
        rc, out, err = ssh("c", f"env {node_tls('c', 'n-h2')} {bin_('c')} storage-node corrupt-shard --dir "
                                f"{R('c')}/n-h2 --group {hot} --chunk {gen[:24]}00000000 --index {idx}")
        if rc == 0:
            flipped.append(k)
    start("c", "n-h2", node_cmd("h2"), node_tls("c", "n-h2"))
    time.sleep(10)
    # The controllers run the repair worker every 600 s (its first pass at
    # their start found no task): the tasks wait for the proxy's errors.
    sc = scrub_group(hot)
    tasks = checksum_tasks(admin("integrity list")[1])
    pre = {"flipped": len(flipped), "checksum_tasks": len(tasks), "attempts": sorted(set(tasks.values())), "scrub": sc}
    if len(flipped) != len(o) or len(tasks) != len(o) or any(tasks.values()):
        return result("B3-redaction-classes", "FAIL", pre,
                      "precondition: 12 shards flipped and 12 ChecksumMismatch tasks, none attempted yet")
    msgs = b3_messages()
    proxy_mode("grpc-error", msgs)
    restart_controllers("b3", 1.0, 0.5)  # the repair worker every 20 s from here
    seen = {}  # (group, chunk, attempts, text) -> first sample
    displays = {"list": set(), "status": set()}
    served = [m["id"] for m in msgs]
    t0 = time.time()
    while time.time() - t0 < 300:
        ENV.check()
        _, out, _ = admin("integrity list")
        for g, c, a, e in parse_task_lines(out):
            if e:
                seen.setdefault((g, c, a, e), round(time.time() - t0, 1))
                displays["list"].add(e)
        _, out2, _ = admin("integrity status")
        for line in out2.splitlines():
            m = re.search(r"last_error Some\((.*)\)$", line)
            if m:
                try:
                    displays["status"].add(json.loads(m.group(1)))
                except ValueError:
                    displays["status"].add(m.group(1))
        left = remaining_messages(msgs, [e for (_, _, _, e) in seen])
        if [m["id"] for m in left] != served:
            served = [m["id"] for m in left]
            log(f"B3: classes still served: {served}")
            if not left:
                break
            proxy_mode("grpc-error", left)  # a class stored is no longer served
        time.sleep(5)
    proxy_mode("pass")
    logs = "".join(log_since(h, cid, 0) for cid, h in CONTROLLERS.items())
    log_whys = re.findall(r"stripe repair attempt failed.*?why=(\"(?:[^\"\\]|\\.)*\"|\S+)", logs)
    per_class = {}
    for msg in msgs:
        texts = sorted({e for (_, _, _, e) in seen if match_message(msgs, e) is msg})
        if not texts:
            per_class[msg["id"]] = {"class": msg["class"], "verdict": "NOT RUN", "reason": "never stored"}
            continue
        verdicts = [judge_b3_text(msg, t) for t in texts]
        shown = [judge_b3_text(msg, t) for t in displays["status"] if match_message(msgs, t) is msg]
        oks = [v for v, _ in verdicts + shown if v is not None]
        verdict = "RECORDED" if msg["id"] == "M10" else "PASS" if oks and all(oks) else "FAIL"
        per_class[msg["id"]] = {"class": msg["class"], "verdict": verdict, "stored": texts,
                                "judged": [w for _, w in verdicts], "in_status": len(shown)}
    leak_in_logs = [w for w in log_whys for m in msgs if m["id"] not in ("M7", "M10", "M8")
                    for i in m["identifiers"] if i.lower() in w.lower()]
    natural = sorted({e for (_, _, _, e) in seen if match_message(msgs, e) is None})
    # Recovery: the proxy passes; every task repaired.
    rec = wait_for("queue empty", lambda: (lambda m: m and m.group(1) == "0" and m.group(2) == "0" and m.group(3) == "0")(
        re.search(r"repair queue depth (\d+) unrecoverable (\d+) failed (\d+)", admin("integrity status")[1])), 300, 10)
    exact = not read_back(o, BUCKET)
    decoded = all(decode_ok(k, BUCKET) for k in o)
    head, label = b3_label(per_class)
    if head != "NOT RUN" and (leak_in_logs or not rec or not exact or not decoded):
        head = "FAIL"
    verdict = head if head != "PASS" else f"PASS ({label})" if "NOT RUN" in label else "PASS"
    return result("B3-redaction-classes", verdict,
                  {"precondition": pre, "label": label, "per_class": per_class, "natural_errors": natural,
                   "attempts_seen": len(seen), "log_leaks": leak_in_logs, "recovered": bool(rec),
                   "read_back_exact": exact, "decode_ok": decoded},
                  "every stored proxied message of M1-M9 (by marker) in integrity list and status holds none of its "
                  "identifiers, <redacted> where expected, the fixed reason exactly, ordinary text unchanged, at "
                  "most 256 bytes; M10 recorded as known limits; no identifier in the controllers' warnings; queue "
                  "drains after the proxy passes again; the proxy serves only classes not yet stored; labelled "
                  "PASS for M..., NOT RUN for M...; NOT RUN if no proxied error was stored")


# --- run, build, teardown ------------------------------------------------------------

def teardown():
    for h in "bc":
        r = R(h)
        rc, out, _ = ssh(h, f"cat {r}/.owner 2>/dev/null")
        if out.strip() != RUN_MARKER:
            continue
        # Only a pid file's process with its recorded start time and a
        # command line naming the run directory is signalled.
        ssh(h, f"{own_sh(r)}for p in {r}/*.pid; do [ -f \"$p\" ] || continue; own \"$p\" && kill -CONT $q; "
               f"own \"$p\" && kill $q; done; sleep 3; for p in {r}/*.pid; do [ -f \"$p\" ] || continue; "
               f"own \"$p\" && kill -9 $q; done; sleep 1; true", timeout=60)
        dest = OUT / "logs" / f"host-{h}"
        dest.mkdir(parents=True, exist_ok=True)
        subprocess.run(f"ssh -o BatchMode=yes {HOSTS[h]} 'cd {r} && tar -cf - logs fdb/log 2>/dev/null' | "
                       f"tar -xf - -C {dest}", shell=True, timeout=300)
        left = area_processes(h)
        if left is None or left:
            log(f"host {h}: processes still running, run directory kept")
            continue
        ssh(h, f"rm -rf {r}", timeout=300)
    for f in list((OUT / "logs").rglob("*")):
        if f.is_file():
            name = redact(f.name).replace("<", "").replace(">", "")
            if f.suffix not in (".log", ".txt", ".json", ".jsonl"):
                name += ".log"
            if name != f.name:
                f.rename(f.with_name(name))


def run(scenario):
    OUT.mkdir(parents=True, exist_ok=True)
    addresses()
    STATE["scenario"] = scenario
    meta = {"run_id": RUN_ID, "scenario": scenario, "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "source_sha": os.environ.get("SOURCE_SHA", "")}
    _, rec, _ = ssh("b", f"cat {ROOT['b']}/bin/build-record.json 2>/dev/null")
    meta["build_record"] = json.loads(rec) if rec.strip() else None
    meta["binary_sha256"] = {h: ssh(h, f"sha256sum {bin_(h)} | cut -c1-64")[1].strip() for h in "bc"}
    threading.Thread(target=monitor, daemon=True).start()
    try:
        try:
            v = setup(scenario)
            if v == "PASS":
                {"b1": lambda: b1([(f"b1/o{i}", MIB, {}) for i in range(1, 9)]), "b2": b2, "b3": b3}[scenario]()
        except Refused as e:
            result(f"{scenario}-refused", "NOT RUN", {"ledger": str(LEDGER.name), "refused": str(e)})
        except Abort as e:
            result(f"{scenario}-stopped", "FAIL", {"stop_condition": str(e)})
        except Exception as e:  # noqa: BLE001
            result(f"{scenario}-error", "FAIL", {"exception": redact(repr(e))[-1500:]})
    finally:
        meta.update({"attempt": STATE.get("attempt"), "attempts": ENV.attempts, "write_bytes": ENV.writes, "live_objects": len(ENV.live),
                     "resource_samples": ENV.samples, "stop_reason": ENV.stop_reason,
                     "elapsed_s": round(time.time() - ENV.t0, 1)})
        try:
            teardown()
        except Exception as e:  # noqa: BLE001
            meta["teardown_error"] = redact(repr(e))[-500:]
        meta["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        save("meta.json", json.dumps(meta, indent=1, default=str))
        subprocess.run([sys.executable, str(HERE / "sanitize.py"), str(OUT)])
    for r in RESULTS:
        print(f"{r['step']}: {r['verdict']}")


def build():
    """A plain release build of SOURCE_SHA on host B (`git archive`), its
    record (kind rehearsal-build) next to the binary; binary and record
    copied to host C with a SHA-256 check; the target directory removed."""
    sha = os.environ.get("SOURCE_SHA", "")
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        sys.exit("build: SOURCE_SHA must be a full commit id")
    addresses()
    d = f"{ROOT['b']}/build-{sha[:12]}"
    for h in "bc":
        if not ssh(h, f"cat {ROOT[h]}/.owner 2>/dev/null")[1].startswith(MARKER):
            sys.exit(f"build: host {h} has no owner marker")
    total, free = (int(x) for x in ssh("b", f"df -B1 --output=size,avail {ROOT['b']} | tail -1")[1].split())
    if free - 8 * GIB < free_floor(total):
        sys.exit("build: the build would cross host B's free-space floor")
    p = subprocess.run(f"git -C {q(str(HERE.parent.parent))} archive --format=tar {sha} | ssh -o BatchMode=yes "
                       f"{HOSTS['b']} 'rm -rf {d} && mkdir -p {d}/src {ROOT['b']}/bin && tar -xf - -C {d}/src'",
                       shell=True, timeout=600)
    if p.returncode != 0:
        sys.exit("build: source copy failed")
    cmd = "cargo build --release --locked -p arca-lake --features fdb"
    ssh("b", f"cd {d}/src && export PATH=$HOME/.cargo/bin:$PATH CARGO_INCREMENTAL=0 && CARGO_TARGET_DIR={d}/target "
             f"timeout 5400 nice {cmd} > {d}/build.log 2>&1", timeout=5500, check=True)
    _, out, _ = ssh("b", f"cp {d}/target/release/arca-lake {bin_('b')}.new && mv {bin_('b')}.new {bin_('b')} && "
                         f"sha256sum {bin_('b')} | cut -c1-64 && {bin_('b')} --version && $HOME/.cargo/bin/rustc -V && "
                         f"rm -rf {d}/target", check=True)
    bsha, version, rustc = out.strip().splitlines()[:3]
    record = {"kind": "rehearsal-build", "source_sha": sha, "binary_sha256": bsha, "version": version,
              "command": cmd, "rustc": rustc, "built_on": "host B",
              "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    ssh("b", f"cat > {ROOT['b']}/bin/build-record.json", check=True, input=json.dumps(record, indent=1) + "\n")
    ssh("c", f"mkdir -p {ROOT['c']}/bin", check=True)
    p = subprocess.run(f"ssh -o BatchMode=yes {HOSTS['b']} 'tar -cf - -C {ROOT['b']} bin/arca-lake bin/build-record.json' "
                       f"| ssh -o BatchMode=yes {HOSTS['c']} 'tar -xf - -C {ROOT['c']}'", shell=True, timeout=600)
    if p.returncode != 0 or ssh("c", f"sha256sum {bin_('c')} | cut -c1-64")[1].strip() != bsha:
        sys.exit("build: copy to host C failed")
    print(json.dumps(record))


def main():
    if not all(HOSTS.values()):
        sys.exit("HOST_B and HOST_C are required (HOST_A is not used)")
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "run" and len(sys.argv) == 3 and sys.argv[2] in ("b1", "b2", "b3"):
        run(sys.argv[2])
    elif cmd == "build":
        build()
    elif cmd == "teardown":
        OUT.mkdir(parents=True, exist_ok=True)
        addresses()
        teardown()
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
