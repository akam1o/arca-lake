"""The hosts' disks and CPU, sampled every second for a run of r110-c7
(docs/verification/r110-c7-plan.md §1, D16a): evidence only, read by no
criterion (D17a).

Each host of the configuration (``hosts``, all three: one that runs none of
the test tells a slowdown it shares from one of the load host alone) runs
``SCRIPT`` through an ssh session the driver holds open for the run
(``HostIo``): it reads ``/proc/diskstats`` (the whole disks of
``/sys/block``) and the first line of ``/proc/stat`` every ``interval``
seconds and prints one JSON line, flushed, which the session writes to the
run's evidence directory (``hostio/<host>.jsonl``). Nothing is written on
the hosts, and nothing of the run is left there: the script ends when its
output breaks (the session closed), when its parent is gone, or after
``max_seconds``. A session that ends early is recorded, never restarted.

``observations`` reads those files after the run: per host and disk, the
intervals of at least ``MIN_INTERVAL_S`` where the await exceeded
``AWAIT_FACTOR`` times its run median (or I/O was in flight with none
completing), and the gateway's samples above ``warning`` in stage 6 with
the nearest such interval on every host. The hosts' clocks are their own
(the preflight records each one's offset)."""

import atexit
import hashlib
import json
import os
import shlex
import statistics
import subprocess

from . import judge

INTERVAL_S = 1.0
MAX_OUT_BYTES = 256 << 20
AWAIT_FACTOR = 10
MIN_INTERVAL_S = 5
# Slow seconds this many samples apart are one interval.
MERGE_GAP = 2
MAX_INTERVALS = 200
WARNING = 1

SCRIPT = r'''# r110:hostio
import json, os, sys, time
run_id, interval, max_s, max_bytes = sys.argv[1], float(sys.argv[2]), float(sys.argv[3]), int(sys.argv[4])
skip = ("loop", "ram", "sr", "zram", "fd")
parent = os.getppid()
t0 = time.monotonic()
n = written = 0
while time.monotonic() - t0 < max_s and os.getppid() == parent and written < max_bytes:
    rec = {"run_id": run_id, "n": n, "wall_ms": time.time_ns() // 1000000,
           "mono_ms": int(time.monotonic() * 1000)}
    try:
        disks = set(os.listdir("/sys/block"))
        rec["disks"] = {}
        for line in open("/proc/diskstats"):
            f = line.split()
            if len(f) >= 14 and f[2] in disks and not f[2].startswith(skip):
                rec["disks"][f[2]] = [int(x) for x in f[3:]]
        rec["cpu"] = [int(x) for x in open("/proc/stat").readline().split()[1:]]
    except (OSError, ValueError) as e:
        rec["error"] = "%s: %s" % (type(e).__name__, e)
    line = json.dumps(rec, sort_keys=True) + "\n"
    try:
        sys.stdout.write(line)
        sys.stdout.flush()
    except (OSError, ValueError):
        break
    written += len(line)
    n += 1
    # The next tick after now: ticks missed by a late sample are skipped.
    now = time.monotonic()
    time.sleep(max(0.0, t0 + (int((now - t0) / interval) + 1) * interval - now))
'''

SSH = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15"]


def path(dest, host):
    return os.path.join(dest, "hostio", f"{host}.jsonl")


class HostIo:
    """The sessions of one run, one per host (``popen``: tests give their
    own). ``start`` and ``stop`` never raise: what failed is in their
    result."""

    def __init__(self, cfg, dest, max_seconds, popen=subprocess.Popen, interval=INTERVAL_S):
        self.cfg, self.dest, self.max_seconds, self.popen, self.interval = cfg, dest, max_seconds, popen, interval
        self.procs = {}

    def start(self):
        out = {}
        os.makedirs(os.path.join(self.dest, "hostio"), exist_ok=True)
        args = " ".join(shlex.quote(str(a)) for a in (self.cfg["run_id"], self.interval, int(self.max_seconds),
                                                       MAX_OUT_BYTES))
        for host in sorted(self.cfg["hosts"]):
            try:
                with open(path(self.dest, host), "ab") as f, open(path(self.dest, host) + ".err", "ab") as e:
                    p = self.popen(SSH + [self.cfg["hosts"][host], "python3 -I - " + args], stdin=subprocess.PIPE,
                                   stdout=f, stderr=e, start_new_session=True)
                # Kept from here on, so that ``stop`` reaps it whatever follows.
                self.procs[host] = p
                p.stdin.write(SCRIPT.encode())
                p.stdin.close()
                out[host] = {"started": True, "pid": p.pid}
            except Exception as e:  # noqa: BLE001 - evidence only: never stops the run
                out[host] = {"started": False, "error": f"{type(e).__name__}: {e}"[:300]}
        # The driver's exit (an exception past ``finish``) stops them too.
        atexit.register(self.stop)
        return out

    def stop(self):
        out = {}
        procs, self.procs = self.procs, {}
        for host, p in sorted(procs.items()):
            rec = {"ended_before_stop": p.poll() is not None}
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(15)
                except subprocess.TimeoutExpired:
                    p.kill()  # our own child, by its handle
                    try:
                        p.wait(15)
                    except subprocess.TimeoutExpired:
                        pass
            rec["returncode"] = p.poll()
            rec.update(digest(path(self.dest, host)))
            rec["stderr"] = digest(path(self.dest, host) + ".err")
            out[host] = rec
        return out


def digest(p):
    """``{"lines", "bytes", "sha256"}`` of a saved file (or its error)."""
    try:
        with open(p, "rb") as f:
            data = f.read()
    except OSError as e:
        return {"error": f"{type(e).__name__}: {e}"[:300]}
    return {"lines": data.count(b"\n"), "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def read(p):
    """The parsed lines of a host's file, a torn or unreadable line left
    out (counted)."""
    recs, bad = [], 0
    try:
        with open(p) as f:
            for line in f:
                try:
                    r = json.loads(line)
                except ValueError:
                    bad += 1
                    continue
                if isinstance(r, dict) and "wall_ms" in r:
                    recs.append(r)
                else:
                    bad += 1
    except OSError:
        return None, 0
    return recs, bad


def _ios_ms(f):
    # Completed I/Os and their milliseconds: reads, writes, discards, flushes
    # (the fields a kernel has; older ones lack the last two pairs).
    ios = f[0] + f[4] + (f[11] if len(f) > 11 else 0) + (f[15] if len(f) > 15 else 0)
    ms = f[3] + f[7] + (f[14] if len(f) > 14 else 0) + (f[16] if len(f) > 16 else 0)
    return ios, ms


def seconds(recs):
    """Per disk, one row per pair of consecutive samples: ``(end wall ms,
    span ms, await ms or None, I/Os, in flight, busy fraction, iowait %,
    steal %)``."""
    out = {}
    for a, b in zip(recs, recs[1:]):
        span = b.get("mono_ms", 0) - a.get("mono_ms", 0)
        if span <= 0 or "disks" not in a or "disks" not in b:
            continue
        ca, cb = a.get("cpu") or [], b.get("cpu") or []
        cpu = [y - x for x, y in zip(ca, cb)]
        tot = sum(cpu[:8]) if len(cpu) >= 8 else 0
        iowait = 100.0 * cpu[4] / tot if tot else None
        steal = 100.0 * cpu[7] / tot if tot else None
        for d, fb in b["disks"].items():
            fa = a["disks"].get(d)
            if not fa or len(fa) < 11 or len(fb) < 11:
                continue
            (ia, ma), (ib, mb) = _ios_ms(fa), _ios_ms(fb)
            ios, ms = ib - ia, mb - ma
            out.setdefault(d, []).append((b["wall_ms"], span, ms / ios if ios > 0 else None, ios, fb[8],
                                          (fb[9] - fa[9]) / span, iowait, steal))
    return out


def intervals(rows, factor=AWAIT_FACTOR, min_s=MIN_INTERVAL_S, gap=MERGE_GAP):
    """``(median await ms, [interval])`` of one disk's rows: the slow rows
    (await above ``factor`` x the median of the rows with I/O, or I/O in
    flight with none completed and the disk busy half the time or more),
    merged when at most ``gap`` rows apart, kept when ``min_s`` or longer."""
    awaits = [r[2] for r in rows if r[2] is not None]
    med = statistics.median(awaits) if awaits else None
    slow = []
    for i, r in enumerate(rows):
        if (med is not None and r[2] is not None and r[2] > factor * med) or (r[3] == 0 and r[4] > 0 and r[5] >= 0.5):
            slow.append(i)
    out, cur = [], None
    for i in slow:
        if cur is not None and i - cur[1] <= gap + 1:
            cur[1] = i
        else:
            if cur is not None:
                out.append(cur)
            cur = [i, i]
    if cur is not None:
        out.append(cur)
    res = []
    for i, j in out:
        start, end = rows[i][0] - rows[i][1], rows[j][0]
        if end - start < min_s * 1000:
            continue
        part = rows[i:j + 1]
        mx = [r[2] for r in part if r[2] is not None]
        res.append({"start_ms": start, "end_ms": end, "seconds": round((end - start) / 1000, 1),
                    "max_await_ms": round(max(mx), 2) if mx else None,
                    "stuck_seconds": sum(1 for r in part if r[3] == 0 and r[4] > 0),
                    "max_iowait_pct": _max(r[6] for r in part), "max_steal_pct": _max(r[7] for r in part)})
    return (None if med is None else round(med, 3)), res


def _max(xs):
    xs = [x for x in xs if x is not None]
    return round(max(xs), 1) if xs else None


def observations(dest, hosts, samples, tl, gateways=("gateway0",)):
    """What the run's ``hostio`` files show (``dest``: the run's evidence
    directory): per host and disk the slow intervals, and stage 6's
    gateway samples above ``warning`` with each host's nearest interval.
    Evidence only (r110-c7-plan.md D17a)."""
    out = {"read_by_criteria": False, "hosts": {}}
    found = {}
    for host in sorted(hosts):
        recs, bad = read(path(dest, host))
        if recs is None:
            out["hosts"][host] = {"error": "no hostio file"}
            continue
        mono = [r.get("mono_ms", 0) for r in recs]
        late = sum(1 for x, y in zip(mono, mono[1:]) if y - x > 3000)
        h = out["hosts"][host] = {"samples": len(recs), "unparsed_lines": bad, "gaps_over_3s": late,
                                  "first_ms": recs[0]["wall_ms"] if recs else None,
                                  "last_ms": recs[-1]["wall_ms"] if recs else None, "disks": {}}
        for d, rows in sorted(seconds(recs).items()):
            med, iv = intervals(rows)
            h["disks"][d] = {"median_await_ms": med, "intervals": iv[:MAX_INTERVALS],
                             **({"intervals_left_out": len(iv) - MAX_INTERVALS} if len(iv) > MAX_INTERVALS else {})}
            found.setdefault(host, []).extend(dict(x, disk=d) for x in iv)
    s6 = (tl or {}).get("6") or {}
    above = []
    if s6.get("start_ms") is not None and s6.get("end_ms") is not None:
        # The samples C3b reads (judge._admission_window): each gateway's
        # admission state and the controller's backpressure state.
        for g in list(gateways) + ["controller"]:
            key = "arca_controller_backpressure_state" if g == "controller" else "arca_gateway_admission_state"
            for t, v in judge.series(samples or [], g, key, s6["start_ms"], s6["end_ms"]):
                if v <= WARNING:
                    continue
                near = {}
                for host in sorted(hosts):
                    best = None
                    for x in found.get(host, []):
                        dist = 0 if x["start_ms"] <= t <= x["end_ms"] else min(abs(t - x["start_ms"]),
                                                                                abs(t - x["end_ms"]))
                        if best is None or dist < best["distance_ms"]:
                            best = {"distance_ms": dist, **x}
                    near[host] = best
                above.append({"target": g, "at_ms": t, "state": v, "nearest": near})
        above.sort(key=lambda x: (x["at_ms"], x["target"]))
    out["stage6_above_warning"] = above
    return out
