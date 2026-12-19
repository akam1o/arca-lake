"""Bounded overlap check for staging-smoke.sh's disposable loopback cluster."""

import http.client
import json
import math
import os
import re
import resource
import selectors
import runpy
import statistics
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def persistent_foreground(connection, secret):
    """One signed loopback connection, with no silent reconnect or retry."""
    sign = runpy.run_path(str(Path(__file__).with_name("three-host-client.py")))["sign_headers"]
    path = "/stage-test/foreground"
    connection.connect()
    sock = connection.sock

    def request(payload=None):
        method = "GET" if payload is None else "PUT"
        headers = sign(method, connection.host, connection.port, path, "", payload,
                       ("stage-test", secret), {})
        start = time.monotonic_ns()
        connection.request(method, path, body=payload, headers=headers)
        sent = time.monotonic_ns()
        response = connection.getresponse()
        headers_received = time.monotonic_ns()
        body = response.read()
        end = time.monotonic_ns()
        if response.status != 200 or connection.sock is not sock:
            raise RuntimeError(f"{method}: status {response.status} or lost connection")
        return body, end, end - start, (sent, headers_received)

    # Load the signer and exercise the socket before any timed phase.
    request(b"warmup")
    if request()[0] != b"warmup":
        raise RuntimeError("warmup mismatch")
    return request


def p95_ms(times):
    return sorted(times)[math.ceil(0.95 * len(times)) - 1] / 1e6 if times else None


def http_parts(sample, op):
    end = sample["put_end" if op == "put" else "end"]
    start = end - sample[op + "_ns"]
    sent, headers = sample[op + "_http"]
    if not sample[op] <= start <= sent <= headers <= end:
        raise ValueError("invalid HTTP timeline")
    return dict(before_send=start - sample[op], send=sent - start,
                response_headers=headers - sent, body=end - headers)


def http_breakdown(samples, op):
    """Decompose the actual nearest-rank request, not a sum of marginal p95s."""
    rows = []
    for index, sample in enumerate(samples):
        end = sample["put_end" if op == "put" else "end"]
        rows.append((end - sample[op], index, http_parts(sample, op)))
    wall, index, parts = sorted(rows)[math.ceil(0.95 * len(rows)) - 1]
    return dict(sample=index, wall_ns=wall, parts_ns=parts,
                mean_ns={k: sum(p[k] for _, _, p in rows) / len(rows) for k in parts})


def start_cohorts(samples, fills, op):
    """Classify by request start, not duration (slow requests overlap more often)."""
    groups = {name: [] for name in ("probe", "command", "outside")}
    for sample in samples:
        start = sample[op]
        group = "outside"
        for row in fills:
            if row.get("probe", row["start"]) <= start < row["end"]:
                group = "probe" if row["mode"] == "usage" or start < row["start"] else "command"
                break
        end = sample["put_end" if op == "put" else "end"]
        groups[group].append(end - start)
    return {name: dict(count=len(values), p95_ms=p95_ms(values))
            for name, values in groups.items()}


PAIR_PERIOD_NS = 125_000_000
BATCH_PERIOD_NS = 470_000_000


CADENCE_STEP_MS = {"F": 0, "M": 25, "N": 1}


def pair_offset(index, timing):
    """Alternate ten shorter and ten longer gaps, preserving the mean."""
    shift = min(index % 20, 20 - index % 20)
    return index * PAIR_PERIOD_NS - shift * CADENCE_STEP_MS[timing] * 1_000_000


def cadence_order(value, order):
    # F = fixed, M = mixed, N = narrow. All phases have the same 125 ms
    # response budget, even when the next arrival is earlier or later.
    if value != "" and (order != "AAAA" or value not in ("FMMF", "MFFM", "FNNF", "NFFN")):
        raise ValueError("cadence control requires AAAA and FMMF, MFFM, FNNF or NFFN")
    return value or "FFFF"


def verify_affinity(value, order, group, workers):
    """Diagnostic only: hold Tokio workers fixed while limiting the CLI CPUs."""
    if value is not None and (value not in ("0", "0-3") or order not in ("ABBA", "BAAB")
                              or group != 3 or workers != 4):
        raise ValueError("CLI CPUs require 0 or 0-3, group 3, four workers and ABBA or BAAB")
    return value


def verify_shift(value, order, group):
    """Move command starts by about half a foreground period, never the pairs."""
    if type(value) is not int or (value and (
            value != 62 or order not in ("BAAB", "ABBA") or group != 3)):
        raise ValueError("verify shift requires 62 ms, group 3 and BAAB or ABBA")
    return value * 1_000_000


def idle_settle(value, order, cadence, stride):
    """Diagnostic pause after warming cache, never part of an active order."""
    if type(value) is not int or value not in (0, 45) or (
            value and (order != "AAAA" or cadence or stride)):
        raise ValueError("settle requires 45 seconds and ordinary fixed-cadence AAAA")
    return value


def settle_pairs(value, pause):
    if type(value) is not int or value not in (0, 360) or (value and pause != 45):
        raise ValueError("settle pairs require 360 pairs and a 45-second settle window")
    return value


def settle_summary(samples, window):
    """Report the preliminary load separately, including its own misses."""
    if not isinstance(samples, list) or len(samples) != 360:
        raise ValueError("incomplete settle load")
    previous = window[0]
    for i, s in enumerate(samples):
        if (not isinstance(s, dict)
                or any(type(s.get(k)) is not int for k in ("due", "put", "put_end", "get", "end"))
                or s["due"] != window[0] + i * PAIR_PERIOD_NS
                or not max(previous, s["due"]) <= s["put"] < s["put_end"] <= s["get"] < s["end"] <= window[1]):
            raise ValueError("invalid settle pair")
        previous = s["end"]
    return dict(pairs=len(samples), late=sum(s["end"] - s["due"] > PAIR_PERIOD_NS for s in samples),
                put_p95_ms=p95_ms([s["put_end"] - s["put"] for s in samples]),
                get_p95_ms=p95_ms([s["end"] - s["get"] for s in samples]))


def phase_stride(value, order, cadence):
    """Idle diagnostic: preserve or shift the phase origin modulo 500 ms."""
    if type(value) is not int or (value != 0 and (
            value not in (16000, 16100) or order != "AAAA" or cadence)):
        raise ValueError("phase stride requires fixed-cadence AAAA and 16000 or 16100 ms")
    return value * 1_000_000


def cadence_lags(samples, timing):
    """Compare equal index lags within ten-slot blocks, excluding transitions."""
    def lagged(series, lag):
        left = [v for block in series for v in block[:-lag]]
        right = [v for block in series for v in block[lag:]]
        return correlation(left, right)

    if len(samples) != 120:
        raise ValueError("expected a full foreground interval")
    result = {}
    step = CADENCE_STEP_MS[timing]
    for parity, gap in enumerate((125-step, 125+step)):
        blocks = [samples[i:i+10] for i in range(10 * parity, 120, 20)]
        rows = {}
        for op, end in (("put", "put_end"), ("get", "end")):
            wall = [[s[end] - s[op] for s in block] for block in blocks]
            # Ten times the within-block deviation, keeping integer ns.
            # Centering itself can induce negative correlations, so retain
            # the raw values and compare against identically split controls.
            centered = []
            for times in wall:
                total = sum(times)
                centered.append([10 * t - total for t in times])
            for lag in range(1, 6):
                row = rows.setdefault(str(lag), dict(count=len(blocks)*(10-lag), gap_ms=lag * gap))
                row[op] = lagged(wall, lag)
                row[op + "_centered"] = lagged(centered, lag)
        result["second" if parity else "first"] = rows
    return result


def scheduled_window(index, group, shift=0):
    # No more commands after 30 batches, including the final idle tail.
    offset = index * PAIR_PERIOD_NS - shift
    if offset < 0 or offset >= 30 * BATCH_PERIOD_NS:
        return 3
    return min(3, offset % (BATCH_PERIOD_NS * group) // 100_000_000)


def scheduled_deltas(test, baseline, group, shift=0):
    """Match foreground slots independent of actual PUT or CLI duration."""
    if group not in (1, 2, 3) or len(test) != 120 or len(baseline) != 120:
        raise ValueError("invalid fixed verify schedule")
    windows = ("first_100ms", "100_to_200ms", "200_to_300ms", "later")
    split = {key: {"put": [], "get": []} for key in (*windows, "rest")}
    for i, (a, b) in enumerate(zip(test, baseline, strict=True)):
        offset = i * PAIR_PERIOD_NS
        if any(rows[i]["due"] - rows[0]["due"] != offset for rows in (test, baseline)):
            raise ValueError("mismatched foreground schedule")
        slot = scheduled_window(i, group, shift)
        for op, end in (("put", "put_end"), ("get", "end")):
            delta = (a[end] - a[op]) - (b[end] - b[op])
            split[windows[slot]][op].append(delta)
            if slot:
                split["rest"][op].append(delta)
    return {k: dict(count=len(rows["get"]), mean_delta_us={
        op: sum(values) / len(values) / 1000 for op, values in rows.items()
    }) for k, rows in split.items()}


BLOCK_FIELDS = {"reads": 0, "read_ms": 3, "writes": 4, "write_sectors": 6,
                "write_ms": 7, "busy_ms": 9, "weighted_ms": 10}


def block_counters(device, text):
    """Linux block stat fields; skip the in-flight gauge and discard fields."""
    fields = [int(n) for n in text.split()]
    if (len(fields) not in (11, 15) and len(fields) < 17) or any(n < 0 for n in fields):
        raise ValueError("invalid block statistics")
    values = {key: fields[i] for key, i in BLOCK_FIELDS.items()}
    if len(fields) >= 17:
        values.update(flushes=fields[15], flush_ms=fields[16])
    return dict(device=device, counters=values)


def pressure_snapshot(run):
    """Host PSI, run filesystem's device if visible, and reaped child CPU."""
    totals = {}
    for name in ("cpu", "io", "memory"):
        text = (Path("/proc/pressure") / name).read_text()
        for kind in (("some",) if name == "cpu" else ("some", "full")):
            match = re.search(rf"(?m)^{kind} .*\btotal=(\d+)$", text)
            if not match:
                raise RuntimeError(f"missing {name} {kind} pressure total")
            totals[f"{name}_{kind}"] = int(match[1])
    dev = run.stat().st_dev
    device = f"{os.major(dev)}:{os.minor(dev)}"
    try:
        block = block_counters(device, (Path("/sys/dev/block") / device / "stat").read_text())
    except (FileNotFoundError, PermissionError):
        # Overlay and network filesystems may not expose a block device.
        block = None
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    snapshot = dict(at_ns=time.monotonic_ns(), stall_us=totals,
                    child_cpu_s=children.ru_utime + children.ru_stime)
    if block is not None:
        snapshot["block"] = block
    return snapshot


def pressure_delta(before, after):
    for sample in (before, after):
        if (type(sample["at_ns"]) is not int or sample["at_ns"] < 0
                or not math.isfinite(sample["child_cpu_s"]) or sample["child_cpu_s"] < 0
                or any(type(n) is not int or n < 0 for n in sample["stall_us"].values())):
            raise ValueError("invalid pressure snapshot")
    elapsed = after["at_ns"] - before["at_ns"]
    cpu = after["child_cpu_s"] - before["child_cpu_s"]
    if elapsed <= 0 or not math.isfinite(cpu) or cpu < 0:
        raise RuntimeError("invalid pressure interval")
    stalls = {}
    if before["stall_us"].keys() != after["stall_us"].keys():
        raise ValueError("inconsistent pressure totals")
    for name, initial in before["stall_us"].items():
        delta = after["stall_us"][name] - initial
        if delta < 0:
            raise RuntimeError(f"regressing {name} pressure")
        stalls[name] = round(100_000 * delta / elapsed, 3)
    result = dict(elapsed_ms=elapsed / 1e6, stall_pct=stalls, child_cpu_ms=round(cpu * 1000, 3))
    if "block" in before or "block" in after:
        a, b = before.get("block"), after.get("block")
        if (not a or not b or a["device"] != b["device"]
                or not re.fullmatch(r"[0-9]+:[0-9]+", a["device"])
                or a["counters"].keys() != b["counters"].keys()
                or set(a["counters"]) not in (set(BLOCK_FIELDS), set(BLOCK_FIELDS) | {"flushes", "flush_ms"})):
            raise ValueError("inconsistent block statistics")
        delta = {}
        for key, initial in a["counters"].items():
            final = b["counters"][key]
            if type(initial) is not int or type(final) is not int or not 0 <= initial <= final:
                raise ValueError("invalid block counter")
            delta[key] = final - initial
        result["block"] = dict(device=a["device"], **delta)
    return result


def deadline_misses(samples):
    """Break down missed slots on a validated, serial foreground timeline."""
    misses = []
    for i, s in enumerate(samples):
        due = s["due"]
        excess = s["end"] - due - PAIR_PERIOD_NS
        if excess <= 0:
            continue
        previous = samples[i - 1] if i else None
        pair_end = max(due, previous["end"]) if previous else due
        ready = max(pair_end, previous.get("scrape_end", pair_end)) if previous else due
        if ready > s["put"]:
            raise ValueError("overlapping foreground slots")
        misses.append(dict(slot=i, excess_ns=excess,
                           previous_pair_ns=pair_end - due,
                           previous_profile_ns=ready - pair_end,
                           remaining_delay_ns=s["put"] - ready,
                           put_ns=s["put_end"] - s["put"],
                           gap_ns=s["get"] - s["put_end"], get_ns=s["end"] - s["get"]))
    return misses


def deadline_runs(samples, misses, fills):
    """Group consecutive misses without counting inherited lag as new work."""
    def request(slot, op, end):
        s = samples[slot]
        # Validated commands do not overlap. A command may begin while
        # the client is already waiting for the server's response.
        overlap = sum(max(0, min(s[end], f["end"]) - max(s[op], f["start"]))
                      for f in fills)
        return dict(slot=slot, duration_ns=s[end] - s[op], cli_overlap_ns=overlap,
                    starts_in_cli=any(f["start"] <= s[op] < f["end"] for f in fills),
                    http_ns=http_parts(s, op) if op + "_http" in s else None)

    runs = []
    for row in misses:
        i = row["slot"]
        if not runs or runs[-1]["last"] + 1 != i:
            runs.append(dict(first=i, last=i, peak_slot=i, peak_excess_ns=0,
                             slow_pair=[], dispatch_delay=[], carry_only=[]))
        run = runs[-1]
        run["last"] = i
        if row["excess_ns"] > run["peak_excess_ns"]:
            run.update(peak_slot=i, peak_excess_ns=row["excess_ns"])
        elapsed = row["put_ns"] + row["gap_ns"] + row["get_ns"]
        if elapsed > PAIR_PERIOD_NS:
            kind = "slow_pair"
        elif elapsed + row["remaining_delay_ns"] > PAIR_PERIOD_NS:
            kind = "dispatch_delay"
        else:
            kind = "carry_only"
        run[kind].append(i)
    for run in runs:
        slots = range(run["first"], run["last"] + 1)
        for op, end in (("put", "put_end"), ("get", "end")):
            i = max(slots, key=lambda j: samples[j][end] - samples[j][op])
            run["longest_" + op] = request(i, op, end)
            run["over_period_" + op] = [
                request(j, op, end) for j in slots
                if samples[j][end] - samples[j][op] > PAIR_PERIOD_NS]
    return runs


def foreground_deadlines(samples):
    """Split misses by whether the pair would overrun even with an on-time start."""
    delays, elapsed, response = [], [], []
    for s in samples:
        if not s["due"] <= s["put"] <= s["put_end"] <= s["get"] <= s["end"]:
            raise RuntimeError("invalid foreground timeline")
        delays.append(s["put"] - s["due"])
        elapsed.append(s["end"] - s["put"])
        response.append(s["end"] - s["due"])
    late = sum(t > PAIR_PERIOD_NS for t in response)
    slow = sum(t > PAIR_PERIOD_NS for t in elapsed)
    return dict(late=late, late_slow_pair=slow, late_start_only=late - slow,
                start_delay_max_ms=max(delays) / 1e6, start_delay_p95_ms=p95_ms(delays),
                scheduled_pair_p95_ms=p95_ms(response), scheduled_pair_max_ms=max(response) / 1e6)


def timed_stage_command(argv, log, env, timeout=15):
    """Observe stdout readiness without relying on a newline or an unbounded read."""
    deadline = time.monotonic() + timeout
    with subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=log, env=env) as proc:
        try:
            with ExitStack() as stack:
                selector = stack.enter_context(selectors.DefaultSelector())
                # Wait on the child itself as well as its pipe on Linux.
                # A timed Popen.wait() can add exponential-backoff sleeps.
                pidfd = None
                if hasattr(os, "pidfd_open"):
                    pidfd = os.pidfd_open(proc.pid)
                    stack.callback(os.close, pidfd)
                selector.register(proc.stdout, selectors.EVENT_READ)
                if not selector.select(max(0, deadline - time.monotonic())):
                    raise subprocess.TimeoutExpired(argv, timeout)
                ready = time.monotonic_ns()
                if pidfd is not None:
                    # Drain before waiting for exit, even if the report
                    # exceeds a pipe buffer. Bound EOF by the same deadline.
                    output = bytearray()
                    while data := os.read(proc.stdout.fileno(), 65536):
                        output.extend(data)
                        remaining = deadline - time.monotonic()
                        if remaining <= 0 or not selector.select(remaining):
                            raise subprocess.TimeoutExpired(argv, timeout)
                    selector.unregister(proc.stdout)
                    selector.register(pidfd, selectors.EVENT_READ)
                    if not selector.select(max(0, deadline - time.monotonic())):
                        raise subprocess.TimeoutExpired(argv, timeout)
                    proc.wait()
                else:
                    output, _ = proc.communicate(timeout=max(0, deadline - time.monotonic()))
            reaped = time.monotonic_ns()
        except BaseException:
            proc.kill()
            raise
        if proc.returncode:
            raise subprocess.CalledProcessError(proc.returncode, argv, output)
        report = json.loads(output)
        report["stdout_ready_ns"] = ready
        report["reaped_ns"] = reaped
        return report


def stage_costs(timings, elapsed_ns, wait_ms):
    """Keep nested pacing in execution and uninstrumented process time separate."""
    required = {"metadata_open", "backend_open", "preflight", "execution", "backend_shutdown"}
    if (not isinstance(timings, dict) or set(timings) != required
            or any(type(v) is not int or v < 0 for v in timings.values())
            or type(wait_ms) is not int or not 0 <= wait_ms * 1000 <= timings["execution"]):
        raise ValueError("invalid staging phase durations")
    outside = elapsed_ns - 1000 * sum(timings.values())
    if outside < 0:
        raise ValueError("staging phases exceed command duration")
    return {**timings, "outside": outside // 1000}


def execution_costs(parts, execution_us, wait_ms, mode):
    """These subphases are nested in execution, not extra command time."""
    if (not isinstance(parts, dict)
            or set(parts) != {"records", "fill", "readback", "verification_checks"}
            or any(type(v) is not int or v < 0 for v in parts.values())
            or (mode == "verify" and parts["fill"] != 0)):
        raise ValueError("invalid staging execution breakdown")
    other = execution_us - sum(parts.values()) - wait_ms * 1000
    if other < 0:
        raise ValueError("staging work exceeds execution duration")
    return {**parts, "pacing": wait_ms * 1000, "other": other}


def verify_comparison(results, order):
    """Compare adjacent intervals in both directions. AAAA is diagnostic only."""
    if order not in ("AAAA", "ABBA", "BAAB") or len(results) != 4:
        raise ValueError("invalid verify comparison")
    for row, arm in zip(results, order, strict=True):
        if row["enabled"] != (arm == "B") or row["verified_entries"] != (240 if arm == "B" else 0):
            raise ValueError("verify work does not match order")
    pairs = [(0, 1), (3, 2)] if order == "BAAB" else [(1, 0), (2, 3)]
    comparisons = []
    passed = True
    for test, baseline in pairs:
        change = {}
        for op in ("put", "get"):
            # Compare the integer nanoseconds, not rounded percentages.
            a, b = (round(results[i][op] * 1e6) for i in (baseline, test))
            if min(a, b) <= 0:
                raise ValueError("invalid foreground percentile")
            change[op] = (b - a) * 100 / a
            passed &= b * 100 <= a * 105
        comparisons.append(dict(test=test, baseline=baseline, change_pct=change))
    return dict(order=order, comparisons=comparisons,
                p95_within_5pct=None if order == "AAAA" else passed,
                late=sum(row["late"] for row in results))


GET_PHASES = ("describe", "map", "chunk")
TXN_FIELDS = ("attempts", "conflicts", "unknown_retries", "exhausted")


def gateway_transactions(text):
    rows = re.findall(r"(?m)^arca_gateway_meta_txn_([a-z_]+)_total (\S+)$", text)
    selected = [(key, value) for key, value in rows if key in TXN_FIELDS]
    if (len(selected) != len(TXN_FIELDS) or set(dict(selected)) != set(TXN_FIELDS)
            or any(not re.fullmatch("[0-9]+", value) for _, value in selected)):
        raise ValueError("invalid gateway transaction metrics")
    return {key: int(value) for key, value in selected}


def transaction_activity(data, profiled):
    """Process-wide counters. A scrape interval can include background work."""
    snapshots = [data.get("txn_start")]
    for sample in data["samples"]:
        if profiled:
            snapshots.append(sample.get("txn_counters"))
        elif "txn_counters" in sample:
            raise ValueError("unexpected transaction scrape")
    snapshots.append(data.get("txn_end"))
    for snapshot in snapshots:
        if (not isinstance(snapshot, dict) or set(snapshot) != set(TXN_FIELDS)
                or any(type(n) is not int or n < 0 for n in snapshot.values())):
            raise ValueError("incomplete transaction scrape")
    changes = []
    for a, b in zip(snapshots, snapshots[1:]):
        delta = {k: b[k] - a[k] for k in TXN_FIELDS}
        if min(delta.values()) < 0:
            raise ValueError("gateway transaction counter reset")
        changes.append(delta)
    result = dict(total={k: sum(d[k] for d in changes) for k in TXN_FIELDS})
    if profiled:
        result.update(after_last=changes.pop(),
                      retry_slots=[i for i, d in enumerate(changes)
                                   if d["conflicts"] or d["unknown_retries"] or d["exhausted"]],
                      attempts_by_slot=[d["attempts"] for d in changes])
    return result


PUT_PHASES = ("begin_put", "body_read", "encode", "shard_write", "append",
              "lease_renew", "commit", "total")


def phase_sums(before, after, names, count):
    """Seconds for successful single-chunk operations between gateway scrapes."""
    if set(before) != set(names) or set(after) != set(names):
        raise ValueError("missing or unexpected gateway phase")
    deltas = {}
    for name in names:
        a, b = before[name], after[name]
        if (any(not math.isfinite(x[k]) or x[k] < 0 for x in (a, b) for k in ("count", "sum"))
                or a["count"] % 1 or b["count"] - a["count"] != (0 if name == "lease_renew" else count)
                or b["sum"] < a["sum"] or (name == "lease_renew" and a["sum"] != b["sum"])):
            raise ValueError("unexpected gateway phase counter change")
        deltas[name] = b["sum"] - a["sum"]
    return deltas


def phase_deltas(before, after, names):
    """One successful single-chunk operation, in nanoseconds."""
    return {k: round(v * 1e9) for k, v in phase_sums(before, after, names, 1).items()}


PUT_COMMITS = (("begin", "begin_put"), ("append", "append"))


def put_sums(before, after, count):
    # Older gateways may expose only the inclusive phase timers.
    names = PUT_PHASES + tuple(k for k in ("begin_commit", "append_commit") if k in before)
    sums = phase_sums(before, after, names, count)
    for prefix, parent in PUT_COMMITS:
        key = prefix + "_commit"
        if key in sums:
            if round(sums[key] * 1e9) > round(sums[parent] * 1e9):
                raise ValueError(f"{key} exceeds {parent}")
            sums[prefix + "_other"] = max(0, sums[parent] - sums[key])
    return sums


def put_means(before, after, count):
    return {k: round(v * 1000 / count, 3) for k, v in put_sums(before, after, count).items()}


def get_trace(data):
    previous = data["get_start"]
    values = []
    for s in data["samples"]:
        spans = phase_deltas(previous, s["get_counters"], GET_PHASES)
        # This workload always has one chunk, after description and map.
        # Allow one ns per rounded Prometheus delta.
        if sum(spans.values()) > s["end"] - s["get"] + len(GET_PHASES):
            raise ValueError("GET phases exceed wall time")
        values.append(spans)
        previous = s["get_counters"]
    if previous != data["get_end"]:
        raise ValueError("extra GET activity after final scrape")
    return values


def put_trace(data):
    previous = data["put_start"]
    values = []
    last = 0
    for s in data["samples"]:
        if not last <= s["put"] or not s["end"] <= s["scrape_start"] <= s["scrape_end"]:
            raise ValueError("overlapping PUT observation")
        last = s["scrape_end"]
        sums = put_sums(previous, s["put_counters"], 1)
        spans = {k: round(v * 1e9) for k, v in sums.items()}
        if not spans["begin_put"] <= spans["total"] <= s["put_end"] - s["put"]:
            raise ValueError("PUT phases exceed enclosing time")
        values.append(spans)
        previous = s["put_counters"]
    if previous != data["put_end"]:
        raise ValueError("extra PUT activity after final scrape")
    return values


def correlation(x, y):
    # Constant series have no defined Pearson correlation.
    if min(x) == max(x) or min(y) == max(y):
        return None
    return statistics.correlation(x, y)


def slot_lags(series):
    """Within one phase only; never wrap an interval or splice two phases."""
    if len(series) != 120:
        raise ValueError("expected a full foreground interval")
    return {str(lag): correlation(series[:-lag], series[lag:]) for lag in range(1, 13)}


def commit_cadence(samples):
    """Replay the metadata-only control; never score it as staging traffic."""
    if not isinstance(samples, list) or len(samples) != 480:
        raise ValueError("expected 480 commit cadence samples")
    phases = []
    due = previous = 0
    for phase, period in enumerate((125, 100, 100, 125)):
        series = {k: [] for k in ("start_lag", "begin_commit", "begin_other",
                                  "append", "publish", "total")}
        misses = []
        extra = 0
        budget = period * 1_000_000
        for slot in range(120):
            row = samples[phase * 120 + slot]
            if (not isinstance(row, list) or len(row) != 9
                    or any(type(n) is not int or n < 0 for n in row)
                    or row[:3] != [phase, slot, due]):
                raise ValueError("invalid commit cadence slot")
            start, opened, appended, end, commit, attempts = row[3:]
            if (not max(due, previous) <= start < opened < appended < end
                    or not 0 < commit <= opened - start or attempts < 3):
                raise ValueError("invalid commit cadence observation")
            series["start_lag"].append(start - due)
            series["begin_commit"].append(commit)
            series["begin_other"].append(opened - start - commit)
            series["append"].append(appended - opened)
            series["publish"].append(end - appended)
            series["total"].append(end - start)
            extra += attempts - 3
            if end > due + budget:
                # The previous update may have crossed a phase boundary.
                # Preserve its actual finish rather than resetting the queue.
                backlog = max(0, previous - due)
                work = end - start
                misses.append(dict(slot=slot, backlog_ns=backlog,
                                   dispatch_ns=start - due - backlog, work_ns=work,
                                   overrun_ns=end - due - budget,
                                   work_alone_late=work > budget,
                                   on_time_without_backlog=end - backlog <= due + budget))
            previous = end
            due += budget
        phases.append(dict(period_ms=period, late=len(misses), misses=misses, extra_attempts=extra,
                           timings={k: dict(mean_ns=statistics.mean(v), p95_ns=sorted(v)[113],
                                            lags=slot_lags(v)) for k, v in series.items()}))
    return phases


def lag4_components(wall, parts):
    """Split wall lag-4 correlation symmetrically across additive time spans."""
    if len(wall) != 120 or not parts:
        raise ValueError("expected a full foreground interval with timing parts")
    for total, *spans in zip(wall, *parts.values(), strict=True):
        if total <= 0 or min(spans) < 0 or sum(spans) != total:
            raise ValueError("invalid wall time decomposition")
    left, right = wall[:-4], wall[4:]
    scale = 2 * statistics.stdev(left) * statistics.stdev(right)
    if not scale:
        return None
    # Average the split at each end of the lag pair. This includes cross
    # terms; signed contributions sum to r, not to one.
    return {name: (statistics.covariance(left, span[4:])
                   + statistics.covariance(span[:-4], right)) / scale
            for name, span in parts.items()}


def put_lag4(samples, trace=None):
    wall = [s["put_end"] - s["put"] for s in samples]
    result = {}
    if any("put_http" in s for s in samples):
        if not all("put_http" in s for s in samples):
            raise ValueError("partial PUT HTTP coverage")
        parts = [http_parts(s, "put") for s in samples]
        result["http"] = lag4_components(wall, {k: [p[k] for p in parts] for k in parts[0]})
    if trace is not None:
        # Do not sum overlapping pipeline counters. Begin is inside the
        # gateway total, which in turn is inside the client wall time.
        result["gateway"] = lag4_components(wall, {
            "begin_put": [v["begin_put"] for v in trace],
            "after_begin": [v["total"] - v["begin_put"] for v in trace],
            "outside": [w - v["total"] for w, v in zip(wall, trace, strict=True)]})
        if "begin_commit" in trace[0]:
            result["opening"] = lag4_components(wall, {
                "begin_commit": [v["begin_commit"] for v in trace],
                "begin_other": [v["begin_put"] - v["begin_commit"] for v in trace],
                "rest": [w - v["begin_put"] for w, v in zip(wall, trace, strict=True)]})
            if "append_commit" in trace[0]:
                result["commit_waits"] = lag4_components(wall, {
                    "begin_commit": [v["begin_commit"] for v in trace],
                    "append_commit": [v["append_commit"] for v in trace],
                    "rest": [w - v["begin_commit"] - v["append_commit"]
                             for w, v in zip(wall, trace, strict=True)]})
    return result


def put_components(samples, trace):
    """Split single-chunk PUT wall times without double counting nested timers."""
    if len(samples) != 120 or len(trace) != 120:
        raise ValueError("expected a full PUT interval")
    wall = [s["put_end"] - s["put"] for s in samples]
    parts = []
    for duration, v in zip(wall, trace, strict=True):
        # One shard-write phase finishes before the only append. Body and
        # encode timers can overlap the pipeline; leave them in the residual.
        row = dict(begin_commit=v["begin_commit"],
                   begin_other=v["begin_put"] - v["begin_commit"],
                   shard_write=v["shard_write"],
                   append_commit=v["append_commit"],
                   append_other=v["append"] - v["append_commit"],
                   publication=v["commit"])
        accounted = sum(row.values())
        if min(row.values()) < 0 or not accounted <= v["total"] <= duration:
            raise ValueError("inconsistent single-chunk PUT timing")
        row["residual"] = duration - accounted
        parts.append(row)
    return wall, parts


def put_rank_components(samples, trace):
    """Account for wall ranks 114–120 of a profiled single-chunk interval."""
    wall, parts = put_components(samples, trace)

    def summarize(rows):
        sums = {k: sum(row[k] for row in rows) for k in rows[0]}
        largest = dict.fromkeys(sums, 0)
        largest["tie"] = 0
        for row in rows:
            peak = max(row.values())
            keys = [k for k, value in row.items() if value == peak]
            largest[keys[0] if len(keys) == 1 else "tie"] += 1
        return dict(count=len(rows), sum_ns=sums, largest=largest)

    # Stable sort breaks equal wall times by original slot, not phase cost.
    slots = sorted(range(120), key=wall.__getitem__)[113:]
    return dict(slots=slots, all=summarize(parts), tail=summarize([parts[i] for i in slots]))


def put_drift(values):
    """Describe ordered foreground slots; never adjust the acceptance percentile."""
    series = {k: [v[k] for v in values]
              for k in ("begin_put", "append", "commit", "shard_write", "total",
                         "begin_commit", "begin_other", "append_commit", "append_other") if k in values[0]}
    begin = series["begin_put"]

    return dict(
        p95_ms={k: p95_ms(v) for k, v in series.items()},
        scheduled_second_mean_ms={
            k: [sum(v[i:i+8]) / 8e6 for i in range(0, len(v), 8)]
            for k, v in series.items()},
        # Three successive 40-slot blocks. Each column contains ten
        # observations of one slot modulo four, even across a phase shift.
        slot_mod4_mean_ms={
            k: [[sum(v[i+j:i+40:4]) / 10e6 for j in range(4)] for i in (0, 40, 80)]
            for k, v in series.items()},
        begin_lag=slot_lags(begin),
        begin_correlation={k: correlation(begin, v) for k, v in series.items()
                           if k != "begin_put"},
    )


def verify_trace(results, phases, order, group):
    """Validate phase summaries against raw samples before deciding the gate."""
    if group not in (1, 2, 3) or len(phases) != 4 or len(results) != 4:
        raise ValueError("invalid verification trace")
    cursor = 0
    prior_end = None
    settings = ("client", "interval_ms", "cli_workers", "preflight_parallelism")
    probes = None
    nice = results[0].get("cli_nice", 0)
    priority = results[0].get("cli_priority", "normal")
    if priority not in ("normal", "background") or any(
            row.get("cli_priority", "normal") != priority for row in results):
        raise ValueError("inconsistent stage metadata priority")
    cpus = verify_affinity(results[0].get("cli_cpus"), order, group, results[0]["cli_workers"])
    profiled = results[0].get("put_profile", False)
    txn_activity = []
    has_txns = any("txn_start" in p or "txn_end" in p
                   or any("txn_counters" in s for s in p["samples"]) for p in phases)
    get_profile = results[0].get("get_profile", False)
    cadence = results[0].get("cadence_order", "")
    schedule = cadence_order(cadence, order)
    shift = verify_shift(results[0].get("verify_shift_ms", 0), order, group)
    stride = phase_stride(results[0].get("phase_stride_ms", 0), order, cadence)
    pause = idle_settle(results[0].get("settle_seconds", 0), order, cadence, stride)
    preliminary = settle_pairs(results[0].get("settle_pairs", 0), pause)
    window = phases[0].get("settle_window_ns")
    if pause:
        if (not isinstance(window, list) or len(window) != 2
                or any(type(t) is not int or t < 0 for t in window)
                or window[1] - window[0] < pause * 1_000_000_000):
            raise ValueError("invalid settle window")
    first_due = None
    if type(get_profile) is not bool or (get_profile and not profiled):
        raise ValueError("invalid GET profile flag")
    if not isinstance(profiled, bool):
        raise ValueError("invalid PUT profile flag")
    for index, (row, data, arm, timing) in enumerate(zip(results, phases, order, schedule, strict=True)):
        if verify_shift(row.get("verify_shift_ms", 0), order, group) != shift:
            raise ValueError("inconsistent verify shift")
        adjustment = row.get("cli_nice", 0)
        if row.get("cli_cpus") != cpus or any(f.get("cli_cpus") != cpus for f in data["fills"]):
            raise ValueError("inconsistent CLI CPUs")
        if type(adjustment) is not int or adjustment != nice or not 0 <= adjustment <= 19:
            raise ValueError("inconsistent verify CLI priority")
        samples, fills = data["samples"], data["fills"]
        if (idle_settle(row.get("settle_seconds", 0), order, cadence, stride) != pause
                or settle_pairs(row.get("settle_pairs", 0), pause) != preliminary
                or ("settle_samples" in data) != (bool(preliminary) and index == 0)
                or ("settle_window_ns" in data) != (bool(pause) and index == 0)):
            raise ValueError("inconsistent settle window")
        # Replay must retain the integer nanosecond boundary used for the
        # p95 gate and for deciding whether a command touches a request.
        if (any(type(s[k]) is not int or s[k] < 0 for s in samples
                for k in ("due", "put", "put_end", "get", "end"))
                or any(type(f[k]) is not int or f[k] < 0 for f in fills
                       for k in ("due", "start", "end", "probe") if k in f)):
            raise ValueError("invalid foreground or command timestamp")
        if has_txns:
            activity = transaction_activity(data, profiled)
            if index and any(data["txn_start"][k] < phases[index-1]["txn_end"][k] for k in TXN_FIELDS):
                raise ValueError("gateway transaction counter reset between phases")
            txn_activity.append(activity)
        if (row.get("get_profile", False) is not get_profile
                or any((k in data) != get_profile for k in ("get_start", "get_end"))
                or any(("get_counters" in s) != get_profile for s in samples)):
            raise ValueError("inconsistent GET profiling")
        if get_profile:
            get_trace(data)
        if (row.get("put_profile", False) is not profiled
                or any((k in s) != profiled for s in samples
                       for k in ("put_counters", "scrape_start", "scrape_end"))):
            raise ValueError("inconsistent PUT profiling")
        if any(row[k] != results[0][k] for k in settings):
            raise ValueError("inconsistent verification settings")
        if (row["verify_group"] != group or row["verify_order"] != order
                or row["workload"] != "verify" or len(samples) != 120
                or row["batches"] != len(fills) or len(fills) != (30 // group if arm == "B" else 0)
                or row["before"] != 4 << 20 or row["after"] != row["before"]
                or row["inserted_mib"] or row["evicted"]):
            raise ValueError("unexpected workload or cache occupancy")
        origin = samples[0]["due"]
        if first_due is None:
            first_due = origin
        if (phase_stride(row.get("phase_stride_ms", 0), order, cadence) != stride
                or data.get("phase_stride_ns", 0) != stride
                or (stride and origin != first_due + index * stride)):
            raise ValueError("inconsistent phase stride")
        if (row.get("cadence_order", "") != cadence
                or any(s["due"] != origin + pair_offset(i, timing)
                       for i, s in enumerate(samples))):
            raise ValueError("inconsistent foreground cadence")
        previous_phase_end = prior_end
        if prior_end is not None and origin <= prior_end:
            raise ValueError("overlapping or reordered phases")
        if any(a["end"] > b["put"] for a, b in zip(samples, samples[1:])):
            raise ValueError("overlapping foreground pairs")
        if (data["blocked_probes"] or row["verify_probes"] != sum("probe" in f for f in fills)
                or row["wait_ms"] != sum(f["wait_ms"] for f in fills)):
            raise ValueError("unexpected probes or pacing")
        previous = origin
        for i, fill in enumerate(fills):
            if fill.get("cli_nice", 0) != nice:
                raise ValueError("unexpected verify CLI priority")
            due = origin + shift + i * group * BATCH_PERIOD_NS
            if probes is None:
                probes = "probe" in fill
            if (fill["mode"] != "verify" or fill["inserted"] or fill["batch"] != cursor
                    or fill["due"] != due
                    or ("probe" in fill) != probes
                    or not max(previous, due) <= fill.get("probe", fill["start"]) <= fill["start"]
                    or not fill["start"] < fill["end"] <= origin + 15_000_000_000):
                raise ValueError("unexpected verify batch or timing")
            previous = fill["end"]
            cursor = (cursor + group) % 4
        prior_end = max(previous, samples[-1]["end"])
        if profiled:
            put_trace(data)
            prior_end = max(prior_end, samples[-1]["scrape_end"])
        for prefix, _ in PUT_COMMITS:
            key = prefix + "_commit"
            if (key in data.get("put_start", {})) != (key in phases[0].get("put_start", {})):
                raise ValueError(f"inconsistent {key} coverage")
        if ("mean_ms_per_put" in row) != ("mean_ms_per_put" in results[0]):
            raise ValueError("inconsistent PUT phase coverage")
        if "mean_ms_per_put" in row:
            if ("put_start" not in data or "put_end" not in data
                    or put_means(data["put_start"], data["put_end"], len(samples)) != row["mean_ms_per_put"]):
                raise ValueError("PUT phase mean mismatch")
        snapshots = data.get("pressure_snapshots", [])
        if bool(snapshots) != ("pressure" in row) or ("pressure" in row) != ("pressure" in results[0]):
            raise ValueError("inconsistent pressure coverage")
        if snapshots:
            if (len(snapshots) != 2 or snapshots[0]["at_ns"] > origin
                    or (previous_phase_end is not None and snapshots[0]["at_ns"] < previous_phase_end)
                    or snapshots[1]["at_ns"] < prior_end
                    or pressure_delta(*snapshots) != row["pressure"]):
                raise ValueError("pressure snapshot mismatch")
            prior_end = snapshots[1]["at_ns"]
            block = row["pressure"].get("block", {})
            first = results[0]["pressure"].get("block", {})
            if block.get("device") != first.get("device") or block.keys() != first.keys():
                raise ValueError("inconsistent run device")
        deadlines = foreground_deadlines(samples)
        if any(row.get(k) != value for k, value in deadlines.items()):
            raise ValueError("foreground deadline mismatch")
        for op, end in (("put", "put_end"), ("get", "end")):
            times = [s[end] - s[op] for s in samples]
            if min(times) <= 0 or row[op] != p95_ms(times):
                raise ValueError("foreground p95 mismatch")
            if "http" in row and row["http"][op] != http_breakdown(samples, op):
                raise ValueError("HTTP breakdown mismatch")
    report = verify_comparison(results, order)
    if has_txns:
        report["gateway_transactions"] = txn_activity
    if stride:
        report["phase_stride_ms"] = stride // 1_000_000
    if pause:
        if window[1] > phases[0]["samples"][0]["due"]:
            raise ValueError("settle overlaps measurement")
        report["settle_seconds"] = pause
        report["settle_elapsed_ns"] = window[1] - window[0]
        if preliminary:
            report["settle_load"] = settle_summary(phases[0]["settle_samples"], window)
    if nice:
        report["cli_nice"] = nice
    if priority != "normal":
        report["cli_priority"] = priority
    if cpus:
        report["cli_cpus"] = cpus
        report["p95_within_5pct"] = None
    if profiled:
        report["put_profile"] = True
        report["p95_within_5pct"] = None
    if get_profile:
        report["get_profile"] = True
    if shift:
        report["verify_shift_ms"] = shift // 1_000_000
        report["p95_within_5pct"] = None
    if cadence:
        report["cadence_order"] = cadence
        # No nominal command windows: the two schedules differ by design.
        return report
    for pair in report["comparisons"]:
        pair["scheduled"] = scheduled_deltas(
            phases[pair["test"]]["samples"], phases[pair["baseline"]]["samples"], group, shift)
    return report


def scheduled_tails(test, baseline, shift=0):
    """Group-three slot cohorts fixed before observing command or request duration."""
    period = 3 * BATCH_PERIOD_NS
    bounds = (-125, 0, 50, 125, 250, 375)
    result = []
    for lo, hi in zip(bounds, bounds[1:]):
        slots = [i for i in range(120) if any(
            lo * 1_000_000 <= i * PAIR_PERIOD_NS - shift - j * period < hi * 1_000_000
            for j in range(10))]
        result.append(dict(window_ms=[lo, hi], slots=slots))
    for op, end in (("get", "end"), ("put", "put_end")):
        a, b = ([s[end] - s[op] for s in phase] for phase in (test, baseline))
        ta, tb = sorted(a)[113], sorted(b)[113]
        for row in result:
            slots = row["slots"]
            row[op] = dict(test_above_p95=sum(a[i] > ta for i in slots),
                           baseline_above_p95=sum(b[i] > tb for i in slots),
                           delta_ns=[a[i] - b[i] for i in slots])
    return result


def execution_state(command, start, end=None):
    """Bound the request start or entire half-open interval against CLI execution."""
    if end is None:
        end = start + 1
    if end < start:
        raise ValueError("inverted request interval")
    t = command["timings_us"]
    names = ("metadata_open", "backend_open", "preflight", "execution", "backend_shutdown")
    if any(type(t.get(k)) is not int or t[k] < 0 for k in names):
        raise ValueError("invalid staging phase durations")
    earliest = command["start"] + 1000 * sum(t[k] for k in names[:3])
    latest_end = command["stdout_ready_ns"] - 1000 * t["backend_shutdown"]
    duration = 1000 * t["execution"]
    if earliest + duration > latest_end:
        raise ValueError("staging phases exceed command duration")
    if start < earliest and end <= earliest:
        return "before_execution"
    if start >= latest_end:
        return "after_execution"
    # All unmeasured time may fall on either side of execution.
    if latest_end - duration <= start < earliest + duration and end <= earliest + duration:
        return "in_execution"
    return "uncertain"


def command_http(test, baseline, fills, op, limit, *, split_execution=False):
    """Classify by CLI state at request start, without looking at its end."""
    end = {"put": "put_end", "get": "end"}[op]
    states = {}
    for f in fills:
        if not f["start"] <= f["stdout_ready_ns"] <= f["reaped_ns"] <= f["end"]:
            raise ValueError("invalid stage process timeline")
    for s, ref in zip(test, baseline, strict=True):
        start = s[op]
        command = next((f for f in fills if f["start"] <= start < f["end"]), None)
        if command is None:
            state = "idle_at_start"
        elif start < command["stdout_ready_ns"]:
            state = execution_state(command, start) if split_execution else "before_stdout"
        elif start < command["reaped_ns"]:
            state = "output_to_exit"
        else:
            state = "after_exit"
        row = states.setdefault(state, dict(count=0, test_over=0, baseline_over=0, delta_ns={}))
        row["count"] += 1
        row["test_over"] += s[end] - start > limit
        row["baseline_over"] += ref[end] - ref[op] > limit
        if split_execution and state in ("before_execution", "in_execution"):
            # Completion depends on request duration. Keep this descriptive
            # subset separate from the start-based comparison above.
            whole = row.setdefault("fully_contained", dict(count=0, test_over=0, baseline_over=0))
            if execution_state(command, start, s[end]) == state:
                whole["count"] += 1
                whole["test_over"] += s[end] - start > limit
                whole["baseline_over"] += ref[end] - ref[op] > limit
        reference = http_parts(ref, op)
        for key, value in http_parts(s, op).items():
            row["delta_ns"][key] = row["delta_ns"].get(key, 0) + value - reference[key]
    return states


def command_state_at_start(start, fills):
    """Use only events up to the operation start, never its duration."""
    for command in reversed(fills):
        if start < command["start"]:
            continue
        gap = start - command["end"]
        if gap < 0:
            return "running"
        if gap < 125_000_000:
            return "after_under_125ms"
        if gap < 500_000_000:
            return "after_125_to_500ms"
        return "after_500ms_or_more"
    return "before_first" if fills else "no_commands"


def quiet_excess_span(samples, op, end, limit, allowed, fills):
    """Shortest interval containing enough slow requests to exceed the allowance."""
    slow = [i for i, s in enumerate(samples) if s[end] - s[op] > limit]
    # For any first exceedance, a later endpoint can only expand the
    # interval. Include probes and commands entirely between requests.
    best = None
    for j, last in enumerate(slow[allowed:]):
        first = slow[j]
        start, stop = samples[first][op], samples[last][end]
        if any(f.get("probe", f["start"]) < stop and start < f["end"] for f in fills):
            continue
        if best is None or stop - start < best["elapsed_ns"]:
            best = dict(slots=slow[j:j + allowed + 1], elapsed_ns=stop - start)
    return best


def rank_reduction(test, control, rank, limit, test_p95):
    """Minimum one-sided latency reduction that reverses the p95 comparison."""
    if test_p95 > limit:
        side, values, target = "test", test, limit
    else:
        # A faster control must make the inequality strictly false.
        side, values, target = "baseline", control, (100 * test_p95 - 1) // 105
    if target < 1:
        return None  # No positive duration can reach this target.
    ordered = sorted((ns, i) for i, ns in enumerate(values))
    # Among all ways to get rank values at or below target, the cheapest
    # uses the rank smallest observations, breaking ties by slot.
    changes = [(ns - target, i) for ns, i in ordered[:rank] if ns > target]
    return dict(side=side, target_ns=target, slots=[i for _, i in changes],
                reduction_ns=sum(delta for delta, _ in changes))


def rerank_changes(wall, changes, rank, limit):
    """Apply signed substitutions at matching slots, including fast requests."""
    result = {}
    for key, delta in changes.items():
        adjusted = [w + d for w, d in zip(wall, delta, strict=True)]
        result[key] = dict(
            p95_minus_limit_ns=sorted(adjusted)[rank - 1] - limit,
            moved_under=sum(w > limit >= x for w, x in zip(wall, adjusted, strict=True)),
            moved_over=sum(w <= limit < x for w, x in zip(wall, adjusted, strict=True)))
    return result


def tail_counts(test, baseline, group, op, fills=(), shift=0):
    """Explain the nearest-rank gate without dropping or retiming any slot."""
    end = {"put": "put_end", "get": "end"}[op]
    rank = math.ceil(0.95 * len(baseline))
    control = [s[end] - s[op] for s in baseline]
    limit = sorted(control)[rank - 1] * 105 // 100
    windows = {name: dict(count=0, test_over=0, baseline_over=0, both_over=0)
               for name in ("first_100ms", "rest")}
    timed = op + "_http" in baseline[0]
    overlap = dict(count=0, test_over=0, baseline_over=0)
    outside_excess = []
    extensions = []
    # Relative to the scheduled pair index within each phase, not to
    # wall-clock boundaries or the actual start of the GET after its PUT.
    mod4 = [dict(count=0, test_over=0, baseline_over=0, overlap_over=0,
                 delta_ns=0) for _ in range(4)]
    timing = {name: dict(count=0, test_over=0, baseline_over=0, delta_ns=0,
                         scheduled_first_100ms=0)
              for name in ("active_under_100ms", "active_longer", "starts_during", "none")}
    states = {}
    for i, (s, duration) in enumerate(zip(test, control, strict=True)):
        if any((op + "_http" in sample) != timed for sample in (s, baseline[i])):
            raise ValueError("inconsistent HTTP timing coverage")
        row = windows["first_100ms" if scheduled_window(i, group, shift) == 0 else "rest"]
        a, b = s[end] - s[op] > limit, duration > limit
        # Actual CLI wall intervals, excluding any preceding probe. This
        # duration-dependent partition is diagnostic only. Count each
        # operation once, even if it intersects two commands.
        # verify_trace validates command order and disjointness. The first
        # intersecting command determines the class, including exact starts.
        first = next((f for f in fills if f["start"] < s[end] and s[op] < f["end"]), None)
        if a and first is None:
            outside_excess.append(s[end] - s[op] - limit)
            # A command ending exactly at request start needs one more
            # nanosecond to overlap it. A future command cannot reach back.
            previous = next((f for f in reversed(fills) if f["end"] <= s[op]), None)
            if previous is not None:
                extensions.append(s[op] - previous["end"] + 1)
        state = command_state_at_start(s[op], fills)
        bucket = states.setdefault(state, dict(count=0, test_over=0, baseline_over=0,
                                               delta_ns=0, starts_during=0))
        bucket["count"] += 1
        bucket["test_over"] += a
        bucket["baseline_over"] += b
        bucket["delta_ns"] += s[end] - s[op] - duration
        bucket["starts_during"] += first is not None and first["start"] > s[op]
        slot = mod4[i % 4]
        slot["count"] += 1
        slot["test_over"] += a
        slot["baseline_over"] += b
        slot["overlap_over"] += a and first is not None
        slot["delta_ns"] += s[end] - s[op] - duration
        category = "none"
        if first is not None:
            overlap["count"] += 1
            overlap["test_over"] += a
            overlap["baseline_over"] += b
            age = s[op] - first["start"]
            if age < 0:
                category = "starts_during"
            else:
                category = "active_under_100ms" if age < 100_000_000 else "active_longer"
        cohort = timing[category]
        cohort["count"] += 1
        cohort["test_over"] += a
        cohort["baseline_over"] += b
        cohort["delta_ns"] += s[end] - s[op] - duration
        cohort["scheduled_first_100ms"] += scheduled_window(i, group, shift) == 0
        row["count"] += 1
        row["test_over"] += a
        row["baseline_over"] += b
        row["both_over"] += a and b
        if a and timed:
            # Sum deltas only for test exceedances versus their own control
            # slots. Integer totals allow pooling windows of different sizes.
            parts = row.setdefault("test_over_http_delta_ns", {})
            reference = http_parts(baseline[i], op)
            for key, value in http_parts(s, op).items():
                parts[key] = parts.get(key, 0) + value - reference[key]
    allowed = len(baseline) - rank
    over = sum(row["test_over"] for row in windows.values())
    durations = [s[end] - s[op] for s in test]
    test_p95 = sorted(durations)[rank - 1]
    result = dict(limit_ns=limit, p95_minus_limit_ns=test_p95 - limit,
                  rank_reduction=rank_reduction(durations, control, rank, limit, test_p95),
                  allowed=allowed, over=over, windows=windows, slot_mod4=mod4,
                  quiet_excess_span=quiet_excess_span(test, op, end, limit, allowed, fills),
                  command_overlap=overlap, command_timing=timing, command_state=states)
    reduction = result["rank_reduction"]
    if timed:
        # Unlike http_cover_ns, replace each part independently across
        # every slot. Never use the end of a request to assign exposure.
        changes = {}
        for sample, ref in zip(test, baseline, strict=True):
            reference = http_parts(ref, op)
            for key, value in http_parts(sample, op).items():
                changes.setdefault(key, []).append(reference[key] - value)
        if fills:
            running = [command_state_at_start(s[op], fills) == "running" for s in test]
            headers = changes["response_headers"]
            changes["headers_running_at_start"] = [
                d if active else 0 for active, d in zip(running, headers, strict=True)]
            changes["headers_idle_at_start"] = [
                0 if active else d for active, d in zip(running, headers, strict=True)]
        result["http_sensitivity"] = rerank_changes(durations, changes, rank, limit)
    if timed and reduction and reduction["side"] == "test":
        # Independent upper bounds on how much of the minimum reduction
        # each HTTP component could cover. Never sum across components.
        covered = {}
        for i in reduction["slots"]:
            excess = durations[i] - limit
            reference = http_parts(baseline[i], op)
            for key, value in http_parts(test[i], op).items():
                credit = min(excess, max(0, value - reference[key]))
                covered[key] = covered.get(key, 0) + credit
        reduction["http_cover_ns"] = covered
    # Even fixing every overlapping request leaves at most `allowed`
    # exceptions. The cheapest remaining changes are the smallest excesses.
    # Hold the control, timestamps and original rank fixed; no adjusted p95.
    if fills:
        needed = max(0, len(outside_excess) - allowed)
        result["outside_minimum"] = dict(
            count=needed, reduction_ns=sum(sorted(outside_excess)[:needed]))
        # Give every overlap full credit. How far would *all* command
        # windows need to extend to cover enough additional exceedances?
        # None means too many requests ended before the first command.
        extension = 0
        if needed:
            extension = sorted(extensions)[needed - 1] if needed <= len(extensions) else None
        result["minimum_extension_ns"] = extension
    if timed and any("stdout_ready_ns" in f or "reaped_ns" in f for f in fills):
        if not all("stdout_ready_ns" in f and "reaped_ns" in f for f in fills):
            raise ValueError("partial stage process timeline")
        result["command_http"] = command_http(test, baseline, fills, op, limit)
        if all("timings_us" in f for f in fills):
            result["execution_http"] = command_http(
                test, baseline, fills, op, limit, split_execution=True)
    return result


def gateway_sensitivity(test, baseline, op, active, idle, limit):
    """Replace one gateway component at a time, preserving HTTP slot order."""
    def components(samples, trace):
        if op == "put":
            return put_components(samples, trace)
        if op != "get" or len(samples) != 120:
            raise ValueError("expected a full GET interval")
        wall = [s["end"] - s["get"] for s in samples]
        parts = []
        for duration, spans in zip(wall, trace, strict=True):
            row = {k: spans[k] for k in GET_PHASES}
            # As in get_trace, keep the signed rounding remainder. These
            # counters span the GET, not necessarily just the header wait.
            residual = duration - sum(row.values())
            if min(row.values()) < 0 or residual < -len(GET_PHASES):
                raise ValueError("inconsistent GET timing")
            parts.append(dict(row, residual=residual))
        return wall, parts

    wall, a = components(test["samples"], active)
    _, b = components(baseline["samples"], idle)
    running = [command_state_at_start(s[op], test["fills"]) == "running"
               for s in test["samples"]]
    groups = {"all": [True] * len(wall)}
    if test["fills"]:
        groups.update(running_at_start=running, idle_at_start=[not x for x in running])
    result = {}
    for group, mask in groups.items():
        changes = {k: [y[k] - x[k] if enabled else 0
                       for x, y, enabled in zip(a, b, mask, strict=True)] for k in a[0]}
        result[group] = rerank_changes(wall, changes, 114, limit)
    return result


def commit_sensitivity(samples, active, idle, limit):
    """Substitute matched waits across all slots, never just slow requests."""
    if len(samples) != 120:
        raise ValueError("expected a full PUT interval")
    wall = [s["put_end"] - s["put"] for s in samples]
    # Opening and append are disjoint in this one-chunk workload. Do not
    # include their enclosing timers or the final publication phase.
    changes = {"begin_commit": [], "append_commit": [], "both": []}
    for a, b in zip(active, idle, strict=True):
        for row in (a, b):
            if row["begin_commit"] + row["append_commit"] > row["total"]:
                raise ValueError("commit waits exceed PUT total")
        opening = b["begin_commit"] - a["begin_commit"]
        append = b["append_commit"] - a["append_commit"]
        changes["begin_commit"].append(opening)
        changes["append_commit"].append(append)
        changes["both"].append(opening + append)
    return rerank_changes(wall, changes, 114, limit)


def opening_deltas(test, baseline, active, idle, indices):
    """Nested opening timers for over-limit slots, split by actual CLI overlap."""
    groups = {name: dict(count=0, wall_ns=0, begin_commit_ns=0, begin_other_ns=0, rest_ns=0)
              for name in ("overlap", "outside")}
    for i in indices:
        s, ref = test["samples"][i], baseline["samples"][i]
        overlap = any(f["start"] < s["put_end"] and s["put"] < f["end"] for f in test["fills"])
        row = groups["overlap" if overlap else "outside"]
        wall = (s["put_end"] - s["put"]) - (ref["put_end"] - ref["put"])
        begin = active[i]["begin_put"] - idle[i]["begin_put"]
        commit = active[i]["begin_commit"] - idle[i]["begin_commit"]
        row["count"] += 1
        row["wall_ns"] += wall
        row["begin_commit_ns"] += commit
        row["begin_other_ns"] += begin - commit
        row["rest_ns"] += wall - begin
    return groups


def get_phase_groups(test, baseline, limit):
    """Signed paired deltas, classified before the GET duration is known."""
    a, b = get_trace(test), get_trace(baseline)
    totals = {k: dict(count=0, wall_ns=0, other_ns=0, phases_ns=dict.fromkeys(GET_PHASES, 0))
              for k in ("all", "over", "before_stdout", "running", "not_running",
                        "over_running", "over_not_running")}
    if any("stdout_ready_ns" not in f or not f["start"] <= f["stdout_ready_ns"] <= f["end"]
           for f in test["fills"]):
        raise ValueError("invalid verify output time")
    for s, ref, x, y in zip(test["samples"], baseline["samples"], a, b, strict=True):
        elapsed = s["end"] - s["get"]
        wall = elapsed - (ref["end"] - ref["get"])
        delta = {k: x[k] - y[k] for k in GET_PHASES}
        # A command starting during this GET does not move it into running.
        # Process teardown after stdout is still part of the command.
        state = ("running" if command_state_at_start(s["get"], test["fills"]) == "running"
                 else "not_running")
        groups = ["all", state]
        if elapsed > limit:
            groups.extend(("over", "over_" + state))
        if any(f["start"] <= s["get"] < f["stdout_ready_ns"] for f in test["fills"]):
            groups.append("before_stdout")
        for group in groups:
            row = totals[group]
            row["count"] += 1
            row["wall_ns"] += wall
            row["other_ns"] += wall - sum(delta.values())
            for k, v in delta.items():
                row["phases_ns"][k] += v
    return totals


def control_sensitivity(rows, phases, op):
    """Compare each active p95 with both controls; do not reassign pairs."""
    controls = {i: round(row[op] * 1e6) for i, row in enumerate(rows) if not row["enabled"]}
    if len(controls) != 2 or len(rows) != 4 or min(controls.values()) <= 0:
        raise ValueError("expected two positive control percentiles")
    low, high = min(controls.values()), max(controls.values())
    end = {"get": "end", "put": "put_end"}[op]
    active = []
    for i, row in enumerate(rows):
        if row["enabled"]:
            ns = round(row[op] * 1e6)
            # Count against the higher limit without changing the 120-slot
            # denominator. A command touching only an endpoint is disjoint.
            outside = sum(
                (s[end] - s[op]) * 100 > high * 105
                and not any(f["start"] < s[end] and s[op] < f["end"] for f in phases[i]["fills"])
                for s in phases[i]["samples"])
            active.append(dict(test=i, over_both_outside=outside,
                               over_controls=[j for j, base in controls.items() if ns * 100 > base * 105]))
    return dict(spread_pct=(high - low) * 100 / low, active=active)


def clock_anchor():
    """Bracket the system clock read in the foreground clock domain."""
    return [time.monotonic_ns(), time.time_ns(), time.monotonic_ns()]


def phase_clock(phases):
    """Bound the wall-minus-monotonic offset observed across all phases."""
    if not any("clock_anchors" in phase for phase in phases):
        return None
    offsets = []
    previous = 0
    for phase in phases:
        anchors = phase.get("clock_anchors")
        if not isinstance(anchors, list) or len(anchors) != 2:
            raise ValueError("incomplete staging clock anchors")
        for anchor in anchors:
            if (not isinstance(anchor, list) or len(anchor) != 3
                    or any(type(n) is not int or n <= 0 for n in anchor)):
                raise ValueError("invalid staging clock anchor")
            before, wall, after = anchor
            if not previous <= before <= after:
                raise ValueError("unordered staging clock anchors")
            previous = after
            offsets.extend((wall - after, wall - before))
        samples = phase["samples"]
        if not anchors[0][2] <= samples[0]["due"] < samples[-1]["end"] <= anchors[1][0]:
            raise ValueError("clock anchors do not cover foreground")
    return min(offsets), max(offsets)


def disk_window(line, elapsed, windows, spread):
    """Classify the row and bound its interior relative to the first due time."""
    timestamp = re.search(rb' Time="([^"]*)"', line)
    if not timestamp:
        return None, None
    stamp = float(timestamp[1])
    if not math.isfinite(stamp) or stamp <= 0:
        raise ValueError("invalid FDB observation time")
    end = round(stamp * 1e9)
    start = end - round(elapsed * 1e9)
    # windows[0][0] uses the smallest wall-minus-monotonic offset.
    # The latest possible start and earliest possible end delimit the
    # safe interior for associating *complete* foreground requests.
    origin = windows[0][0]
    left_ns = start - origin + 1_000_000
    right_ns = end - origin - spread - 1_000_000
    interior = [left_ns, right_ns] if left_ns < right_ns else None
    margin = spread + 1_000_000
    if end < windows[0][0] - margin:
        return "before", interior
    if start > windows[-1][1] + margin:
        return "after", interior
    for i, (left, right) in enumerate(windows):
        if left + margin <= start and end <= right - margin:
            return i, interior
    return "boundary_or_gap", interior


def disk_peak_coverage(samples, origin, peak):
    """Match whole requests to one phase's peak, never clipping at its edges."""
    if not peak or peak["interior_ns"] is None:
        return None
    left, right = peak["interior_ns"]
    if len(samples) != 120 or left >= right:
        raise ValueError("invalid peak coverage window")
    left += origin
    right += origin
    result = {}
    for op, end in (("put", "put_end"), ("get", "end")):
        # Rank the entire interval first. A boundary request cannot promote
        # a faster request into the tail merely by being excluded.
        top = sorted(range(120), key=lambda i: samples[i][end] - samples[i][op])[113:]
        inside = {i for i, s in enumerate(samples) if left <= s[op] and s[end] <= right}
        result[op] = dict(count=len(inside), tail_slots=[i for i in top if i in inside],
                          over_period_slots=[i for i, s in enumerate(samples)
                                             if i in inside and s[end] - s[op] > PAIR_PERIOD_NS])
    result["late_pairs"] = [i for i, s in enumerate(samples)
                            if left <= s["due"] and s["end"] <= right
                            and s["end"] - s["due"] > PAIR_PERIOD_NS]
    return result


def run_peak_coverage(phases, interior):
    """Keep a crossing observation separate from each phase's own peak."""
    if interior is None:
        return None
    origin = phases[0]["samples"][0]["due"]
    peak = dict(interior_ns=interior)
    return [disk_peak_coverage(phase["samples"], origin, peak) for phase in phases]


def fdb_diagnostics(logs, phases=()):
    """One device, several observers. Never sum their overlapping samples."""
    peak = None
    offsets = phase_clock(phases)
    alignment = None
    windows = []
    if offsets:
        low, high = offsets
        spread = high - low
        alignment = dict(offset_spread_ns=spread, usable=spread <= 1_000_000)
        if alignment["usable"]:
            # Only retain windows wholly inside the timed foreground,
            # allowing for offset uncertainty and rounded FDB timestamps.
            windows = [(phase["samples"][0]["due"] + low,
                        phase["samples"][-1]["end"] + high)
                       for phase in phases]
            alignment.update(disk_peaks=[None] * len(windows), timed_rows=0,
                             peak_position=None, peak_interior_ns=None)
    observations = warnings = files = 0
    min_ratio = None
    kinds = {b"CommitLatencyMetrics": "commit", b"GRVLatencyMetrics": "read_version",
             b"AsyncFileKAIOSyncLatency": "sync"}
    latency = {}
    event = re.compile(rb' Type="(ProcessMetrics|DiskNearCapacity|CommitLatencyMetrics|'
                       rb'GRVLatencyMetrics|AsyncFileKAIOSyncLatency)"')
    for path in sorted(logs.glob("trace*.xml")):
        files += 1
        with path.open("rb") as stream:
            for line in stream:
                match = event.search(line)
                if not match:
                    continue
                kind = match[1]
                if kind == b"DiskNearCapacity":
                    warnings += 1
                    ratio = re.search(rb' AvailableSpaceRatio="([^"]*)"', line)
                    if ratio:
                        value = float(ratio[1])
                        if not 0 <= value <= 1:
                            raise ValueError("invalid FDB available space ratio")
                        min_ratio = value if min_ratio is None else min(value, min_ratio)
                    continue
                if kind in kinds:
                    fields = dict(re.findall(rb' (Count|Elapsed|Mean|P95|Max)="([^"]*)"', line))
                    if len(fields) != 5:
                        continue
                    count = int(fields[b"Count"])
                    elapsed, mean, p95, maximum = (float(fields[k]) for k in
                                                   (b"Elapsed", b"Mean", b"P95", b"Max"))
                    if count == 0:
                        continue
                    if (count < 0 or elapsed <= 0 or not all(math.isfinite(v) and v >= 0
                            for v in (elapsed, mean, p95, maximum))):
                        raise ValueError("invalid FDB latency observation")
                    # Retain the full row with the largest reported p95.
                    # Quantiles from separate processes cannot be pooled.
                    key = kinds[kind]
                    old = latency.get(key)
                    if old is None or p95 > old["p95_s"]:
                        latency[key] = dict(count=count, elapsed_s=elapsed, mean_s=mean,
                                            p95_s=p95, max_s=maximum, observations=0)
                    latency[key]["observations"] = 1 + (old["observations"] if old else 0)
                    continue
                fields = dict(re.findall(rb' (Elapsed|DiskWrites|DiskWriteSeconds|DiskIdleSeconds)="([^"]*)"', line))
                if len(fields) != 4:
                    continue
                elapsed = float(fields[b"Elapsed"])
                writes = int(fields[b"DiskWrites"])
                seconds = float(fields[b"DiskWriteSeconds"])
                idle = float(fields[b"DiskIdleSeconds"])
                if (elapsed <= 0 or writes < 0
                        or not all(math.isfinite(v) and v >= 0 for v in (elapsed, seconds, idle))):
                    raise ValueError("invalid FDB disk observation")
                observations += 1
                position = None
                sample = dict(write_s=seconds, writes=writes, idle_s=idle, elapsed_s=elapsed)
                if windows:
                    position, interior = disk_window(line, elapsed, windows, spread)
                    alignment["timed_rows"] += position is not None
                    if isinstance(position, int):
                        old = alignment["disk_peaks"][position]
                        count = 1 + (old["observations"] if old else 0)
                        if old is None or seconds > old["write_s"]:
                            old = sample.copy()
                            old["interior_ns"] = interior
                            alignment["disk_peaks"][position] = old
                        old["observations"] = count
                if peak is None or seconds > peak["write_s"]:
                    peak = sample
                    if windows:
                        alignment["peak_position"] = position
                        alignment["peak_interior_ns"] = interior
    if peak is not None:
        peak["observations"] = observations
    return dict(fdb_disk_peak=peak, fdb_latency_peaks=latency, fdb_alignment=alignment,
                fdb_capacity=dict(trace_files=files, warnings=warnings, min_available_ratio=min_ratio))


def order_gate(report, rows):
    """One order only. A slow control can make every p95 ratio look good."""
    p95 = report["p95_within_5pct"]
    if p95 is None:
        return None
    active = sum(row["late"] for row in rows if row["enabled"])
    control = report["late"] - active
    return dict(passed=p95 and report["late"] == 0,
                late_active=active, late_control=control)


def read_verify_trace(run, *, tails=False):
    rows = json.loads((run / "churn.json").read_text())
    phases = [json.loads((run / f"phase-{i}.json").read_text()) for i in range(4)]
    group = rows[0]["verify_group"]
    report = verify_trace(rows, phases, rows[0]["verify_order"], group)
    if tails:
        report["order_gate"] = order_gate(report, rows)
        report["deadline_misses"] = [deadline_misses(d["samples"]) for d in phases]
        report["deadline_runs"] = [
            deadline_runs(d["samples"], misses, d["fills"])
            for d, misses in zip(phases, report["deadline_misses"], strict=True)]
        report.update(fdb_diagnostics(run / "fdb" / "logs", phases))
        alignment = report["fdb_alignment"]
        if alignment and alignment["usable"] and "cadence_order" not in report:
            origin = phases[0]["samples"][0]["due"]
            alignment["peak_coverage"] = [
                disk_peak_coverage(phase["samples"], origin, peak)
                for phase, peak in zip(phases, alignment["disk_peaks"], strict=True)]
            alignment["run_peak_coverage"] = run_peak_coverage(
                phases, alignment["peak_interior_ns"])
        if report["p95_within_5pct"] is not None:
            report["control_sensitivity"] = {
                op: control_sensitivity(rows, phases, op) for op in ("put", "get")}
    if tails and "cadence_order" in report:
        report["cadence_lags"] = [
            cadence_lags(data["samples"], timing)
            for data, timing in zip(phases, report["cadence_order"], strict=True)]
        return report
    if tails:
        report["wall_lag"] = [
            {op: slot_lags([s[end] - s[op] for s in data["samples"]])
             for op, end in (("put", "put_end"), ("get", "end"))}
            for data in phases]
        if report.get("put_profile"):
            traces = [put_trace(data) for data in phases]
            report["put_drift"] = [put_drift(values) for values in traces]
            if {"begin_commit", "append_commit"} <= traces[0][0].keys():
                report["put_rank_components"] = [
                    put_rank_components(data["samples"], values)
                    for data, values in zip(phases, traces, strict=True)]
        report["put_lag4"] = [
            put_lag4(data["samples"], traces[i] if report.get("put_profile") else None)
            for i, data in enumerate(phases)]
        for pair in report["comparisons"]:
            test = phases[pair["test"]]
            if group == 3:
                pair["scheduled_tails"] = scheduled_tails(
                    test["samples"], phases[pair["baseline"]]["samples"],
                    report.get("verify_shift_ms", 0) * 1_000_000)
            if report["order"] == "AAAA":
                # The stored idle comparison follows ABBA. Reverse each
                # adjacent pair to expose BAAB drift with its own denominator.
                pair["idle_reverse"] = {}
                for op in ("put", "get"):
                    ref = round(rows[pair["test"]][op] * 1e6)
                    value = round(rows[pair["baseline"]][op] * 1e6)
                    pair["idle_reverse"][op] = dict(
                        change_pct=(value - ref) * 100 / ref,
                        p95_minus_limit_ns=value - ref * 105 // 100)
            pair["tails"] = {op: tail_counts(test["samples"],
                                              phases[pair["baseline"]]["samples"], group, op,
                                              test["fills"], report.get("verify_shift_ms", 0) * 1_000_000)
                             for op in ("put", "get")}
            if "mean_ms_per_put" in rows[pair["test"]]:
                active, idle = (rows[pair[k]]["mean_ms_per_put"] for k in ("test", "baseline"))
                # Whole-interval means, not a decomposition of p95.
                pair["tails"]["put"]["mean_phase_delta_us"] = {
                    k: round(active[k] * 1000) - round(idle[k] * 1000) for k in active}
            if report.get("put_profile"):
                a, b = traces[pair["test"]], traces[pair["baseline"]]
                tail = pair["tails"]["put"]
                indices = [i for i, s in enumerate(test["samples"])
                           if s["put_end"] - s["put"] > tail["limit_ns"]]
                tail["test_over_phase_delta_ns"] = {
                    k: sum(a[i][k] - b[i][k] for i in indices) for k in a[0]}
                if "begin_commit" in a[0]:
                    tail["opening_deltas"] = opening_deltas(test, phases[pair["baseline"]], a, b, indices)
                    if "append_commit" in a[0]:
                        tail["commit_sensitivity"] = commit_sensitivity(
                            test["samples"], a, b, tail["limit_ns"])
                        tail["gateway_sensitivity"] = gateway_sensitivity(
                            test, phases[pair["baseline"]], "put", a, b, tail["limit_ns"])
            if report.get("get_profile"):
                tail = pair["tails"]["get"]
                tail["gateway_deltas"] = get_phase_groups(
                    test, phases[pair["baseline"]], tail["limit_ns"])
                baseline = phases[pair["baseline"]]
                tail["gateway_sensitivity"] = gateway_sensitivity(
                    test, baseline, "get", get_trace(test), get_trace(baseline), tail["limit_ns"])
    return report


def churn_settings():
    """Validate before allocating the private cluster or creating input objects."""
    for name in ("STAGE_KEEPALIVE", "STAGE_CONTROL", "STAGE_PRESSURE"):
        if os.environ.get(name, "0") not in ("0", "1"):
            raise ValueError(f"{name} must be 0 or 1")
    fixed = os.environ.get("STAGE_FIXED", "")
    if fixed not in ("", "usage", "plan", "verify", "fill"):
        raise ValueError("STAGE_FIXED must be usage, plan, verify or fill")
    verify_order = os.environ.get("STAGE_VERIFY_ORDER", "ABBA" if fixed == "verify" else "")
    cadence = os.environ.get("STAGE_CADENCE_ORDER", "")
    cadence_order(cadence, verify_order)
    stride = phase_stride(int(os.environ.get("STAGE_PHASE_STRIDE_MS", "0")), verify_order, cadence)
    pause = idle_settle(int(os.environ.get("STAGE_SETTLE_SECONDS", "0")), verify_order, cadence, stride)
    preliminary = settle_pairs(int(os.environ.get("STAGE_SETTLE_PAIRS", "0")), pause)
    if ((fixed == "verify" and verify_order not in ("AAAA", "ABBA", "BAAB"))
            or (fixed != "verify" and verify_order)):
        raise ValueError("STAGE_VERIFY_ORDER requires fixed verify and AAAA, ABBA or BAAB")
    combine = int(os.environ.get("STAGE_VERIFY_GROUP", "1"))
    shift = verify_shift(int(os.environ.get("STAGE_VERIFY_SHIFT_MS", "0")), verify_order, combine)
    probe_setting = os.environ.get("STAGE_VERIFY_PROBE", "1")
    if probe_setting not in ("0", "1") or (probe_setting == "0" and fixed != "verify"):
        raise ValueError("STAGE_VERIFY_PROBE=0 requires fixed verify")
    probe_enabled = probe_setting == "1"
    if combine not in (1, 2, 3) or (combine != 1 and fixed != "verify"):
        raise ValueError("STAGE_VERIFY_GROUP must be 1, or 2 or 3 for fixed verify")
    comparison = os.environ.get("STAGE_PLAN_ORDER", "")
    if comparison and (fixed != "plan" or comparison not in ("ABBA", "BAAB")):
        raise ValueError("STAGE_PLAN_ORDER requires STAGE_FIXED=plan and ABBA or BAAB")
    interval = int(os.environ.get("STAGE_INTERVAL_MS", "0"))
    if fixed and os.environ.get("STAGE_CONTROL") == "1":
        raise ValueError("fixed comparisons require enabled work")
    if fixed and interval and (fixed not in ("fill", "verify") or interval > 40):
        raise ValueError("fixed pacing requires fill or verify and at most 40 ms between entries")
    workers = os.environ.get("STAGE_CLI_WORKERS")
    nice = int(os.environ.get("STAGE_CLI_NICE", "0"))
    if not 0 <= nice <= 19 or (nice and fixed != "verify"):
        raise ValueError("STAGE_CLI_NICE requires fixed verify and 0–19")
    if nice and os.getpriority(os.PRIO_PROCESS, 0) != 0:
        raise ValueError("start the comparison driver at normal priority")
    if workers is not None and (fixed not in ("fill", "verify") or workers not in ("1", "2", "4")):
        raise ValueError("STAGE_CLI_WORKERS requires fixed fill or verify and 1, 2 or 4 workers")
    cpus = verify_affinity(os.environ.get("STAGE_CLI_CPUS"), verify_order, combine,
                           int(workers) if workers else None)
    if cpus and (not hasattr(os, "sched_getaffinity") or os.sched_getaffinity(0) != set(range(4))):
        raise ValueError("CLI CPU comparison requires Linux CPUs 0-3")
    parallelism = int(os.environ.get("STAGE_PREFLIGHT", "8"))
    if not 1 <= parallelism <= 8 or (parallelism != 8 and fixed not in ("fill", "verify")):
        raise ValueError("STAGE_PREFLIGHT requires fixed fill or verify and a limit of 1–8")
    if not 0 <= interval <= 80:
        raise ValueError("use 0–80 ms for the bounded churn workload")
    profile = os.environ.get("STAGE_PUT_PROFILE", "0")
    if profile not in ("0", "1") or (profile == "1" and not verify_order):
        raise ValueError("STAGE_PUT_PROFILE=1 requires fixed verify")
    return (fixed, verify_order, cadence, combine, probe_enabled, comparison,
            interval, workers, nice, parallelism, profile, stride, pause, preliminary, shift, cpus)


def metadata_priority(fixed):
    """FoundationDB priority requested by timed stage commands."""
    priority = os.environ.get("STAGE_CLI_PRIORITY", "normal")
    if priority not in ("normal", "background") or (
            priority == "background" and fixed not in ("fill", "verify")):
        raise ValueError("STAGE_CLI_PRIORITY=background requires fixed fill or verify")
    return priority


def churn(run, command, admin, s3, persistent=None):
    """Two opposite orders or an idle cadence control."""
    (fixed, verify_order, cadence, combine, probe_enabled, comparison,
     interval, workers, nice, parallelism, profile, stride, pause, preliminary, shift, cpus) = churn_settings()
    priority = metadata_priority(fixed)
    schedule = cadence or "FFFF"
    warm = fixed in ("usage", "plan", "verify")
    mib = 1 << 20
    size = mib // 8
    batches = []
    payload = run / "payload"
    for batch in range(16):
        entries = []
        for i in range(batch * 8, batch * 8 + 8):
            payload.write_bytes(bytes([i]) * size)
            key = f"input-{i}"
            headers = s3(key, "-T", str(payload), "-D", "-")
            version = re.search(rb"(?im)^x-amz-version-id: ([a-f0-9]{32})\r?$", headers)
            if not version:
                raise RuntimeError("missing version")
            entries.append(dict(bucket="stage-test", key=key, version_id=version[1].decode()))
        path = run / f"batch-{batch}.json"
        path.write_text(json.dumps(dict(format=1, entries=entries)))
        batches.append(path)

    # Only the timed verify operation changes. Warm-up still fills four
    # separate manifests and every phase boundary checks occupancy.
    grouped = {}
    if combine > 1:
        prefix = "pair" if combine == 2 else "triple"
        for index in range(0, 4, math.gcd(4, combine)):
            # Wrap within the four warmed manifests, never into cold input.
            entries = [entry for j in range(index, index + combine)
                       for entry in json.loads(batches[j % 4].read_text())["entries"]]
            grouped[index] = run / f"{prefix}-{index}.json"
            grouped[index].write_text(json.dumps(dict(format=1, entries=entries)))

    def usage():
        return json.loads(command([*admin, "cache-usage", "--tier", "fast"]))["usage_bytes"]

    def evictions():
        metrics = command(["curl", "--noproxy", "*", "-fsS", "http://127.0.0.1:14950/metrics"])
        return int(re.search(rb"(?m)^arca_controller_cache_evicted_total (\d+)$", metrics)[1])

    def gateway_phases():
        text = command(["curl", "--noproxy", "*", "-fsS", "http://127.0.0.1:14901/metrics"]).decode()
        rows = {"put": {}, "get": {}}
        for op, field, name, value in re.findall(
                r'(?m)^arca_gateway_(put|get)_phase_seconds_(sum|count)\{phase="([a-z_]+)"\} (\S+)$', text):
            rows[op].setdefault(name, {})[field] = float(value)
        for prefix, parent in PUT_COMMITS:
            fields = re.findall(rf'(?m)^arca_gateway_{parent}_commit_seconds_(sum|count) (\S+)$', text)
            if fields:
                if len(fields) != 2 or {k for k, _ in fields} != {"sum", "count"}:
                    raise ValueError(f"incomplete {parent} commit metrics")
                rows["put"][prefix + "_commit"] = {k: float(v) for k, v in fields}
        return rows["put"], rows["get"], gateway_transactions(text)

    def settle(inserted):
        # Placement removal precedes shard deletion; the controller only
        # publishes its eviction count after the whole pass returns.
        observations = []
        for _ in range(50):
            used = usage()
            if used <= 6 * mib:
                status = command([*admin, "node", "status", "--node", "4"])
                live = re.search(rb"live shards (\d+) ", status)
                removed = evictions()
                count = int(live[1]) if live else None
                observations.append((used, count, removed))
                if (count is not None and count * size == used == inserted - removed * size
                        and usage() == used):
                    return used, removed
            time.sleep(0.1)
        raise RuntimeError(f"cache did not settle: inserted={inserted}, used/live/evicted={observations}")

    now = time.monotonic_ns
    cursor = 0

    def stage(index, mode):
        units = combine if mode == "verify" else 1
        manifest = grouped[index] if units > 1 else batches[index]
        inputs = ["--cache-tier", "fast", "--manifest", str(manifest),
                  "--allow-bucket", "out-of-scope" if mode == "denied" else "stage-test"]
        if mode == "denied":
            try:
                command([*admin, "dataset-plan", *inputs])
            except subprocess.CalledProcessError as exc:
                if exc.returncode != 1:
                    raise
                plan = json.loads(exc.stdout)
            else:
                raise RuntimeError("out-of-scope plan succeeded")
            if (plan["entries"] != 8 or plan["duplicates"]
                    or plan["unresolved"] != [dict(index=i, reason="denied") for i in range(8)]
                    or any(plan[k] for k in ("unique_chunks", "recorded_chunks", "recorded_bytes",
                                             "additional_bytes", "protected_bytes"))):
                raise RuntimeError(plan)
            return dict(mode=mode, inserted_bytes=0, pacing_wait_ms=0)
        if mode == "plan":
            plan = json.loads(command([*admin, "dataset-plan", *inputs]))
            if (plan["entries"] != 8 or plan["duplicates"] or plan["unresolved"]
                    or plan["unique_chunks"] != 8 or plan["recorded_chunks"] != 8
                    or plan["recorded_bytes"] != mib or plan["additional_bytes"]):
                raise RuntimeError(plan)
            return dict(mode=mode, inserted_bytes=0, pacing_wait_ms=0)
        # Limit only the short-lived stage process, not the gateway, nodes,
        # controller or the cache-usage probes.
        stage_env = dict(os.environ, TOKIO_WORKER_THREADS=workers) if workers and mode == fixed else None
        argv = [*admin, "dataset-stage", "--mode", mode,
                *inputs, "--max-chunks", str(8 * units),
                "--preflight-parallelism", str(parallelism),
                "--max-bytes", str(mib * units), "--cache-capacity-bytes", str(8 * mib),
                "--min-entry-interval-ms", str(0 if warm and mode == "fill" else interval)]
        background = priority == "background" and mode == fixed
        if background:
            argv += ["--metadata-priority", "background"]
        if nice and mode == "verify":
            argv = ["nice", "-n", str(nice), *argv]
        if cpus and mode == "verify":
            argv = ["taskset", "--cpu-list", cpus, *argv]
        with (run / "load.log").open("ab") as log:
            report = timed_stage_command(argv, log, stage_env)
        expected = mib if mode == "fill" else 0
        if (report["error"] or report["mode"] != mode or report["checked"] != 8 * units
                or report["checked_chunks"] != 8 * units or report["checked_bytes"] != mib * units
                or report["verified_inserted_bytes"] != expected or report["inserted_bytes"] != expected
                or report["preflight_parallelism"] != parallelism
                or report.get("metadata_priority", "normal") != ("background" if background else "normal")
                or report["cleanup_unconfirmed_copies"]):
            raise RuntimeError(report)
        return report

    def work(origin, trace, mode, blocked):
        nonlocal cursor
        deadline = origin + 15_000_000_000
        count = 0
        while now() < deadline and count < 96:
            if fixed:
                if count == 30:
                    break
                # Walk across the 125 ms foreground cadence rather than
                # always starting alongside the same part of a PUT/GET.
                due = origin + shift + count * BATCH_PERIOD_NS
                time.sleep(max(0, due - now()) / 1e9)
            probe = now()
            # Only warm verify may omit this external CLI. The phase
            # boundaries still check usage, live shards and evictions.
            used = usage() if probe_enabled else None
            if fixed == "usage":
                if used != 4 * mib:
                    raise RuntimeError("unexpected baseline usage")
                trace.append(dict(batch=None, before=used, start=probe, end=now(),
                                  due=due, mode=fixed, inserted=0, wait_ms=0))
                count += 1
                continue
            if used is not None and used > 7 * mib:
                blocked.append(dict(start=probe, end=now(), mode="usage", before=used))
                time.sleep(0.1)
                continue
            if now() >= deadline:
                break
            start = now()
            report = stage(cursor, mode)
            trace.append(dict(batch=cursor, before=used, start=start, end=now(),
                              due=due if fixed else None, mode=report["mode"],
                              inserted=report["inserted_bytes"],
                              wait_ms=report["pacing_wait_ms"]))
            if probe_enabled:
                trace[-1]["probe"] = probe
            if nice:
                trace[-1]["cli_nice"] = nice
            if cpus:
                trace[-1]["cli_cpus"] = cpus
            if mode in ("verify", "fill"):
                ready, reaped = report["stdout_ready_ns"], report["reaped_ns"]
                if not start <= ready <= reaped <= trace[-1]["end"]:
                    raise RuntimeError("invalid stage process timeline")
                trace[-1].update(stdout_ready_ns=ready, reaped_ns=reaped)
                trace[-1]["timings_us"] = stage_costs(
                    report["timings_us"], ready - start, report["pacing_wait_ms"])
                costs = trace[-1]["timings_us"]
                trace[-1]["execution_us"] = execution_costs(
                    report["execution_us"], costs["execution"], report["pacing_wait_ms"], mode)
                costs["before_output"] = costs.pop("outside")
                costs["output_to_exit"] = (reaped - ready) // 1000
                costs["after_exit"] = (trace[-1]["end"] - reaped) // 1000
            cursor = (cursor + combine) % (4 if warm else len(batches))
            count += combine
        if count == 96 and now() < deadline:
            raise RuntimeError("fill work budget exhausted")

    results = []
    control = os.environ.get("STAGE_CONTROL") == "1"
    pressure = os.environ.get("STAGE_PRESSURE") == "1"
    def curl_request(payload=None):
        args = [] if payload is None else ["-X", "PUT", "--data-binary", payload.decode()]
        response = s3("foreground", *args, "--write-out", "\n%{time_total}")
        end = now()
        body, timing = response.rsplit(b"\n", 1)
        return body, end, round(float(timing) * 1e9), None

    foreground = persistent or curl_request
    inserted = 0
    if warm:
        for index in range(4):
            inserted += stage(index, "fill")["inserted_bytes"]
    if pause:
        preliminary_samples = []
        pause_start = now()
        for i in range(preliminary):
            due = pause_start + i * PAIR_PERIOD_NS
            time.sleep(max(0, due - now()) / 1e9)
            expected = f"prime-{i//120}-{i%120}".encode()
            put = now()
            _, put_end, _, _ = foreground(expected)
            get = now()
            body, end, _, _ = foreground()
            if body != expected:
                raise RuntimeError("settle foreground mismatch")
            preliminary_samples.append(dict(due=due, put=put, put_end=put_end, get=get, end=end))
        time.sleep(max(0, pause_start + pause * 1_000_000_000 - now()) / 1e9)
        pause_end = now()
    for phase, enabled in enumerate((False, not control, not control, False)):
        mode = fixed or "fill"
        if verify_order:
            enabled = verify_order[phase] == "B"
        if comparison:
            enabled = True
            mode = "denied" if comparison[phase] == "A" else "plan"
            cursor = 0
        before, first = settle(inserted)
        initial, get_initial, txn_initial = gateway_phases()
        samples, fills, blocked = [], [], []
        if stride:
            if phase == 0:
                first_due = now() + 10_000_000
            planned = first_due + phase * stride
            time.sleep(max(0, planned - now() - 5_000_000) / 1e9)
        snapshots = [pressure_snapshot(run)] if pressure else []
        first_clock = clock_anchor()
        start = planned if stride else now()
        if stride and first_clock[2] > start:
            raise RuntimeError("missed diagnostic phase origin")
        with ThreadPoolExecutor(1) as pool:
            worker = pool.submit(work, start, fills, mode, blocked) if enabled else None
            for i in range(120):
                due = start + pair_offset(i, schedule[phase])
                time.sleep(max(0, due - now()) / 1e9)
                expected = f"churn-{phase}-{i}".encode()
                put = now()
                _, put_end, put_ns, put_http = foreground(expected)
                get = now()
                body, end, get_ns, get_http = foreground()
                if body != expected:
                    raise RuntimeError("foreground mismatch")
                samples.append(dict(due=due, put=put, put_end=put_end, get=get, end=end,
                                    put_ns=put_ns, get_ns=get_ns))
                if persistent:
                    samples[-1].update(put_http=put_http, get_http=get_http)
                if profile == "1":
                    scrape_start = now()
                    put_counts, get_counts, txn_counts = gateway_phases()
                    samples[-1].update(scrape_start=scrape_start, put_counters=put_counts,
                                       txn_counters=txn_counts, scrape_end=now())
                    if get_initial:
                        samples[-1]["get_counters"] = get_counts
            if worker:
                worker.result()
        last_clock = clock_anchor()
        if pressure:
            snapshots.append(pressure_snapshot(run))
        final, get_final, txn_final = gateway_phases()
        phase_ms = put_means(initial, final, len(samples))
        trace = dict(
            samples=samples, fills=fills, blocked_probes=blocked, put_start=initial, put_end=final,
            pressure_snapshots=snapshots, clock_anchors=[first_clock, last_clock],
            txn_start=txn_initial, txn_end=txn_final)
        if stride:
            trace["phase_stride_ns"] = stride
        if pause and phase == 0:
            trace["settle_window_ns"] = [pause_start, pause_end]
            if preliminary:
                trace["settle_samples"] = preliminary_samples
        if profile == "1" and get_initial:
            trace.update(get_start=get_initial, get_end=get_final)
        (run / f"phase-{phase}.json").write_text(json.dumps(trace))
        added = sum(f["inserted"] for f in fills)
        inserted += added
        after, last = settle(inserted)
        removed = last - first
        if before + added - removed * size != after:
            raise RuntimeError("cache accounting mismatch")
        if enabled and fixed and (len(fills) * combine != 30 or fills[-1]["end"] > start + 15_000_000_000):
            raise RuntimeError("fixed work did not complete within the phase")
        if warm and (removed or before != 4 * mib or after != before):
            raise RuntimeError("warm workload changed cache occupancy")
        if enabled and not warm and (len(fills) < 16 or removed < 8):
            raise RuntimeError("insufficient churn")
        result = dict(enabled=enabled, client="persistent" if persistent else "curl",
                      cli_workers=int(workers) if workers else None,
                      preflight_parallelism=parallelism if mode in ("verify", "fill") else None,
                      mean_ms_per_put=phase_ms,
                      interval_ms=interval, wait_ms=sum(f["wait_ms"] for f in fills),
                      workload=mode if fixed else "churn", batches=len(fills),
                      inserted_mib=added // mib, evicted=removed,
                      before=before, after=after, **foreground_deadlines(samples))
        if pressure:
            result["pressure"] = pressure_delta(*snapshots)
        if cadence:
            result["cadence_order"] = cadence
        if stride:
            result["phase_stride_ms"] = stride // 1_000_000
        if pause:
            result["settle_seconds"] = pause
            if preliminary:
                result["settle_pairs"] = preliminary
        if profile == "1":
            result["put_profile"] = True
            if get_initial:
                result["get_profile"] = True
        if persistent:
            result["http"] = {op: http_breakdown(samples, op) for op in ("put", "get")}
        if fills and mode in ("verify", "fill"):
            result["command_total_ms"] = {
                name: sum(f["timings_us"][name] for f in fills) / 1000
                for name in fills[0]["timings_us"]}
            result["execution_total_ms"] = {
                name: sum(f["execution_us"][name] for f in fills) / 1000
                for name in fills[0]["execution_us"]}
        if fixed and priority != "normal":
            result["cli_priority"] = priority
        if mode == "verify":
            if cpus:
                result["cli_cpus"] = cpus
            if shift:
                result["verify_shift_ms"] = shift // 1_000_000
            result.update(verify_order=verify_order, verify_group=combine, cli_nice=nice,
                          verified_entries=8 * combine * len(fills),
                          verify_probes=sum("probe" in f for f in fills) + len(blocked))
        if enabled and fixed:
            slip = [f.get("probe", f["start"]) - f["due"] for f in fills]
            if min(slip) < 0:
                raise RuntimeError("batch started before scheduled time")
            prefix = "probe" if probe_enabled else "command"
            result[f"{prefix}_slip_p95_ms"] = p95_ms(slip)
            result[f"{prefix}_slip_max_ms"] = max(slip) / 1e6
            result.update(command_p95_ms=p95_ms([f["end"] - f["start"] for f in fills
                                                 if f["mode"] != "usage"]),
                          blocked_probes=len(blocked),
                          start_cohorts={op: start_cohorts(samples, fills + blocked, op)
                                         for op in ("put", "get")})
        for op, end in (("put", "put_end"), ("get", "end")):
            wall = [s[end] - s[op] for s in samples]
            transfer = [s[op + "_ns"] for s in samples]
            outside = [w - t for w, t in zip(wall, transfer, strict=True)]
            if min(outside) < 0 or min(transfer) <= 0:
                raise RuntimeError("inconsistent foreground timing")
            for suffix, times in (("", wall), ("_transfer", transfer), ("_outside", outside)):
                result[op + suffix] = p95_ms(times)
        print("churn", phase, result, flush=True)
        results.append(result)
    (run / "churn.json").write_text(json.dumps(results))
    if verify_order:
        report = read_verify_trace(run)
        (run / "verify-comparison.json").write_text(json.dumps(report, allow_nan=False))
        print("order_gate", verify_order, json.dumps(order_gate(report, results)), flush=True)


def check_space(fs, runs=1):
    """Leave headroom on the run filesystem, excluding reserved blocks."""
    if type(runs) is not int or runs < 1:
        raise ValueError("expected a positive number of staging runs")
    if not (fs.f_frsize > 0 and 0 <= fs.f_bavail <= fs.f_bfree <= fs.f_blocks):
        raise ValueError("invalid staging filesystem counters")
    available = fs.f_bavail * fs.f_frsize
    total = fs.f_blocks * fs.f_frsize
    # Recent fixtures retained roughly 600–660 MiB each. This is a
    # preflight estimate, not a reservation or a bound on log growth.
    # DiskNearCapacity occurred at 29.62% available / total. Reserved
    # blocks do not count as available, but remain in the denominator.
    floor = max(3 << 30, (3 * total + 9) // 10)
    required = (runs << 30) + floor
    if available < required:
        raise ValueError(f"insufficient staging space: {available} bytes available, "
                         f"{required} required for {runs} run(s); "
                         f"budget fits {max(0, available - floor) >> 30}; choose a larger TMPDIR")


def main():
    if sys.argv[1:2] == ["--commit-cadence"]:
        if len(sys.argv) != 3:
            raise SystemExit("usage: staging-load.py --commit-cadence TEST_LOG")
        rows = re.findall(r"commit_cadence_ns=(.*)", Path(sys.argv[2]).read_text())
        if len(rows) != 1:
            raise SystemExit("expected one commit cadence trace")
        print(json.dumps(commit_cadence(json.loads(rows[0])), allow_nan=False))
        return
    if sys.argv[1:2] == ["--check-space"]:
        if len(sys.argv) not in (3, 4):
            raise SystemExit("usage: staging-load.py --check-space DIRECTORY [RUNS]")
        try:
            check_space(os.statvfs(sys.argv[2]), int(sys.argv[3]) if len(sys.argv) == 4 else 1)
        except (OSError, ValueError) as error:
            raise SystemExit(str(error)) from None
        return
    if sys.argv[1:] == ["--check-churn"]:
        try:
            metadata_priority(churn_settings()[0])
        except ValueError as error:
            raise SystemExit(str(error)) from None
        return
    if len(sys.argv) > 1 and sys.argv[1] in ("--recheck-verify", "--verify-tails"):
        if len(sys.argv) != 3:
            raise SystemExit(f"usage: staging-load.py {sys.argv[1]} RUN_DIRECTORY")
        report = read_verify_trace(Path(sys.argv[2]), tails=sys.argv[1] == "--verify-tails")
        print(json.dumps(report, allow_nan=False))
        return
    run = Path(sys.argv[1]).resolve()
    cluster = run / "fdb/fdb.cluster"
    if cluster != Path(os.environ["ARCA_FDB_CLUSTER_FILE"]).resolve():
        raise RuntimeError("unexpected cluster file")
    secret = sys.stdin.read()
    if not re.fullmatch("[a-f0-9]{40}", secret):
        raise RuntimeError("expected temporary smoke credential")
    admin = [os.environ["ARCA_BIN"], "admin", "--cluster-file", str(cluster)]
    manifest = run / "load.json"
    events = run / "overlap.jsonl"
    stop = threading.Event()
    cold = os.environ.get("STAGE_COLD") == "1"
    repair_started = threading.Event()
    now = time.monotonic_ns

    def command(argv, body=None, *, env=None):
        with (run / "load.log").open("ab") as log:
            return subprocess.run(argv, input=body, stdout=subprocess.PIPE, env=env,
                                  stderr=log, check=True, timeout=15).stdout

    def s3(key, *args):
        # Credentials go through stdin, not subprocess exceptions or the trace.
        return command(["curl", "--noproxy", "*", "-fsS", "--max-time", "10",
                        "--aws-sigv4", "aws:amz:us-east-1:s3", "--config", "-",
                        *args, f"http://127.0.0.1:14900/stage-test/{key}"],
                       f'user = "stage-test:{secret}"\n'.encode())

    if os.environ.get("STAGE_CHURN") == "1":
        if os.environ.get("STAGE_KEEPALIVE") == "1":
            connection = http.client.HTTPConnection("127.0.0.1", 14900, timeout=10)
            try:
                churn(run, command, admin, s3, persistent_foreground(connection, secret))
            finally:
                connection.close()
        else:
            churn(run, command, admin, s3)
        return

    entries = []
    size = 96 * 1024
    total = 96 * size
    payload = run / "payload"
    # The scheduler can finish rebuilding 96 shards faster than one full
    # verification. Add bounded non-staged EC work to the same group.
    payload.write_bytes(b"x" * size)
    for i in range(384):
        s3(f"durable-{i}", "-T", str(payload))
    for i in range(96):
        # Above the 64 KiB replication threshold: these versions must
        # contribute shards to the EC group being rebuilt.
        payload.write_bytes(bytes([i]) * size)
        key = f"stage-{i}"
        headers = s3(key, "-T", str(payload), "-D", "-")
        version = re.search(rb"(?im)^x-amz-version-id: ([a-f0-9]{32})\r?$", headers)
        if not version:
            raise RuntimeError("missing version")
        entries.append(dict(bucket="stage-test", key=key, version_id=version[1].decode()))
    manifest.write_text(json.dumps(dict(format=1, entries=entries)))
    stage = [*admin, "dataset-stage", "--cache-tier", "fast", "--manifest", str(manifest),
             "--allow-bucket", "stage-test", "--max-chunks", "96", "--max-bytes", str(total)]
    batches = []
    if cold:
        for i in range(0, len(entries), 8):
            path = run / f"cold-{i}.json"
            path.write_text(json.dumps(dict(format=1, entries=entries[i:i+8])))
            batches.append(path)
    original = rb"(?m)^group 1 tier default rs-gf8-v1 2\+1 epoch 1 Active members \[1, 2, 3\]"
    rebuilt = rb"(?m)^group 1 tier default rs-gf8-v1 2\+1 epoch 2 Active members \[5, 2, 3\]"
    repairing = rb"(?m)^group 1 tier default rs-gf8-v1 2\+1 epoch 2 Repairing "
    if not re.search(original, command([*admin, "status"])):
        raise RuntimeError("unexpected starting group")

    lock = threading.Lock()
    records = []

    def record(kind, start, retries=0):
        row = dict(kind=kind, start=start, end=now(), retries=retries)
        with lock, events.open("a") as trace:
            records.append(row)
            print(json.dumps(row), file=trace)

    def foreground():
        for i in range(400):
            if stop.is_set():
                return
            expected = f"foreground-{i}".encode()
            start = now()
            s3("foreground", "-X", "PUT", "--data-binary", expected.decode())
            record("put", start)
            start = now()
            if s3("foreground") != expected:
                raise RuntimeError("foreground read mismatch")
            record("get", start)
            stop.wait(0.1)

    def check_pass(path, count, fill):
        start = now()
        args = stage.copy()
        args[args.index("--manifest") + 1] = str(path)
        if fill:
            args.extend(["--mode", "fill", "--cache-capacity-bytes", "16777216"])
        try:
            report = json.loads(command(args))
        except subprocess.CalledProcessError as error:
            (run / "failed-stage.json").write_bytes(error.stdout)
            raise
        expected = count * size if fill else 0
        if (report["error"] or report["checked"] != count or report["checked_chunks"] != count
                or report["checked_bytes"] != count * size or report["cleanup_unconfirmed_copies"]
                or report["inserted_bytes"] != expected or report["verified_inserted_bytes"] != expected):
            raise RuntimeError(report)
        record("fill" if fill else "verify", start, report["preflight_retries"])

    def staging():
        if cold:
            while not repair_started.wait(0.1):
                if stop.is_set():
                    raise RuntimeError("repair not observed")
            for path in batches:
                if stop.is_set():
                    return
                check_pass(path, 8, True)
        for i in range(100):
            if stop.is_set() and (cold or i):
                return
            check_pass(manifest, 96, not cold and i == 0)

    with ThreadPoolExecutor(2) as pool:
        traffic = pool.submit(foreground)
        try:
            requested = now()
            command([*admin, "replace-member", "--group", "1", "--index", "0", "--node", "5", "--yes"])
            accepted = now()
            passes = pool.submit(staging)
            while now() - requested < 45_000_000_000:
                for task in (traffic, passes):
                    if task.done():
                        task.result()
                        raise RuntimeError("work budget exhausted before replacement")
                probe = now()
                status = command([*admin, "status"])
                if re.search(repairing, status):
                    record("repairing", probe)
                    repair_started.set()
                if re.search(rebuilt, status):
                    active = now()
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("replacement timed out")
        finally:
            stop.set()
        traffic.result()
        passes.result()

    counts = {kind: sum(accepted <= r["start"] <= r["end"] <= active and r["kind"] == kind
                        for r in records) for kind in ("put", "get", "fill", "verify")}
    summary = dict(requested=requested, accepted=accepted, active=active,
                   elapsed_ms=(active - accepted) // 1_000_000, completed=counts)
    samples = [r for r in records if r["kind"] == "repairing"]
    if len(samples) < 2:
        raise RuntimeError("insufficient Repairing samples")
    # Exclude both status RPCs and the wait for the scheduler.
    left, right = samples[0]["end"], samples[-1]["start"]
    during = {kind: sum(left <= r["start"] <= r["end"] <= right and r["kind"] == kind
                        for r in records) for kind in counts}
    summary.update(repair_samples=len(samples), repair_ms=(right - left) // 1_000_000,
                   cold_batches=cold, inserted_during_repair=during["fill"] * (8 * size if cold else total),
                   preflight_retries=sum(r["retries"] for r in records),
                   completed_during_repair=during)
    (run / "overlap.json").write_text(json.dumps(summary))
    print("overlap", summary)
    if not during["put"] or not during["get"] or not (during["fill"] or (not cold and during["verify"])):
        raise RuntimeError("insufficient progress between Repairing observations")
    # Finish any unstarted batches outside the measured interval. Never
    # credit these or a pass straddling the last probe to repair progress.
    completed = sum(r["kind"] == "fill" for r in records)
    for path in batches[completed:]:
        check_pass(path, 8, True)
    check_pass(manifest, 96, False)


if __name__ == "__main__":
    main()
