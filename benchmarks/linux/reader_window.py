"""Validate and summarize release-mode staging and reader comparisons."""

import argparse
import json
import math
import random
import re
import statistics
from pathlib import Path


CHUNK = 256 << 10
FOREGROUND = re.compile(
    r"foreground arm=(\d+) ahead=(true|false) epoch=(\d+) op=(get|put) "
    r"max_lag_us=(\d+) samples_us=(\[\d+(?:, \d+)*\])"
    r"(?: lag_us=(\[[\d, ]+\]) phases_us=(\[[\d, \[\]]*\]))?"
    r"(?: txns=(\[[\d, \[\]]*\]))?"
)
PRESSURE = re.compile(
    r"pressure arm=(\d+) ahead=(true|false) epoch=(\d+) evicted=(\d+) "
    r"eviction_us=(\d+) peak_sample=(\d+) rejected=(\d+)"
)
METRICS = ("get_sum_us", "get_p95_us", "compute_us", "job_us", "after_setup_us")
ROW = re.compile(
    r"pair=(\d+) ahead=(true|false) setup_us=(\d+) get_sum_us=(\d+) "
    r"get_p95_us=(\d+) job_us=(\d+) hits=(\d+) abandoned=(\d+) "
    r"acknowledged=(\d+) follow=(true|false) compute_us=(\d+) admit_us=(\d+)"
    r"(?: entries=(\d+) reads=(\d+)(?: staged=(\d+)(?: epoch=(\d+))?)?)?"
)


def timing_samples(values, lag, raw_lags, raw_phases, op):
    lags, phases = json.loads(raw_lags), json.loads(raw_phases)
    if (len(lags) != len(values) or not all(type(x) is int and x >= 0 for x in lags)
            or max(lags) != int(lag)):
        raise ValueError("invalid dispatch lag series")
    service = [total - wait for total, wait in zip(values, lags)]
    if min(service) <= 0 or any(a > b + 25000 for a, b in zip(values, lags[1:])):
        raise ValueError("invalid serial request timeline")
    if len(phases) != (len(values) if op == "put" else 0):
        raise ValueError("invalid phase count")
    for row, elapsed in zip(phases, service):
        if (not isinstance(row, list) or len(row) not in (4, 5) or len(row) != len(phases[0])
                or not all(type(x) is int and x >= 0 for x in row)
                or not 0 < row[0] <= elapsed or sum(row[1:]) > row[0]):
            raise ValueError("inconsistent PUT phase durations")
    result = {op + "_dispatch": lags, op + "_request": service}
    if phases:
        # One chunk per PUT in this fixture: no overlap between these phases.
        result["put_other"] = [row[0] - sum(row[1:]) for row in phases]
        for key, column in zip(("put_total", "shard_write", "append", "commit", "begin_put"), zip(*phases)):
            result[key] = column
    return result


def put_transactions(rows, epochs):
    totals = dict(attempts=0, conflicts=0, unknown_retries=0, exhausted=0)
    slow = []
    retried = 0
    for index, row in enumerate(rows):
        if row.get("get_txns") != [] or len(row.get("put_txns", [])) != len(row["put"]):
            raise ValueError("incomplete transaction attribution")
        for counts in row["put_txns"]:
            if (not isinstance(counts, list) or len(counts) != 4 or not all(type(n) is int and n >= 0 for n in counts)
                    or counts[0] < 3 + counts[1] + counts[2] or counts[3] > counts[1] + counts[2]):
                raise ValueError("invalid PUT transaction counts")
            for name, value in zip(totals, counts):
                totals[name] += value
            retried += bool(counts[1] or counts[2])
        late = sum(x > 25000 for x in row["put"])
        if late:
            timing = row["timing"]
            slow.append(dict(arm=index // epochs + 1, epoch=index % epochs + 1, over_period=late,
                             retried=sum(bool(t[1] or t[2]) for t in row["put_txns"]),
                             p95_us={k: sorted(v)[113] for k, v in timing.items()}))
    return dict(**totals, retried_puts=retried, late_windows=slow)


def align_probes(rows, probes):
    samples = []
    previous = 0
    for line in probes.splitlines():
        sample = json.loads(line)
        start, end = sample.get("start_us"), sample.get("end_us")
        qos = sample.get("qos", {})
        commit = sample.get("commit_s")
        storage = qos.get("worst_queue_bytes_storage_server")
        log = qos.get("worst_queue_bytes_log_server")
        if (type(start) is not int or type(end) is not int or not previous <= start < end
                or sample.get("healthy") is not True or sample.get("available") is not True
                or type(commit) not in (int, float) or not math.isfinite(commit) or commit < 0
                or any(type(v) is not int or v < 0 for v in (storage, log))):
            raise ValueError("invalid or unhealthy database probe")
        samples.append((start, end, commit, storage, log))
        previous = end
    windows = []
    previous = 0
    for i, row in enumerate(rows):
        if "window" not in row:
            raise ValueError("missing PUT window")
        pair, position, epoch, start, duration = row["window"]
        if ((pair, position, epoch) != (i // 4 + 1, i // 2 % 2 + 1, i % 2 + 1)
                or start < previous or not 119 * 25000 + row["put"][-1] <= duration <= row["job_us"]):
            raise ValueError("misaligned PUT window")
        previous = start + duration
        inside = [s for s in samples if start <= s[0] and s[1] <= previous]
        if not inside:
            raise ValueError("no complete probe in PUT window")
        windows.append(dict(pair=pair, position=position, epoch=epoch, probes=len(inside),
                            put_p95_us=foreground_p95([row], "put"),
                            max_commit_us=round(max(s[2] for s in inside) * 1e6),
                            max_storage_bytes=max(s[3] for s in inside),
                            max_log_bytes=max(s[4] for s in inside)))
    return dict(total=len(samples), matched=sum(w["probes"] for w in windows), windows=windows)


def disk_intervals(text):
    counters = ("writes", "write_ms", "flushes", "flush_ms", "io_ms", "weighted_ms")
    previous = None
    for line in text.splitlines():
        item = json.loads(line)
        if (not isinstance(item, dict) or any(type(item.get(k)) is not int or item[k] < 0
                for k in (*counters, "start_us", "end_us", "monotonic_us", "inflight"))
                or ("placement" in item and item["placement"] not in ("root", "separate"))
                or item["start_us"] > item["end_us"]):
            raise ValueError("invalid disk sample")
        if previous is not None:
            if item.get("placement") != previous.get("placement"):
                raise ValueError("disk placement changed during capture")
            elapsed = item["monotonic_us"] - previous["monotonic_us"]
            wall = item["end_us"] - previous["end_us"]
            if (item["start_us"] < previous["end_us"] or not 150000 <= elapsed <= 300000
                    or abs(wall - elapsed) > 1000 or any(item[k] < previous[k] for k in counters)):
                raise ValueError("disk counter reset, gap or clock step")
            delta = {k: item[k] - previous[k] for k in counters}
            for op, count in (("write", "writes"), ("flush", "flushes")):
                delta[op + "_await_ms"] = delta[op + "_ms"] / delta[count] if delta[count] else None
            yield dict(start=previous["start_us"], end=item["end_us"],
                       placement=item.get("placement", "unrecorded"), **delta)
        previous = item


def align_disk(rows, text):
    intervals = list(disk_intervals(text))
    windows = []
    for row in rows:
        pair, position, epoch, start, duration = row["window"]
        inside = [d for d in intervals if start <= d["start"] and d["end"] <= start + duration]
        if (not inside or inside[0]["start"] - start > 300000
                or start + duration - inside[-1]["end"] > 300000):
            raise ValueError("insufficient disk coverage")
        timing = row.get("timing", {})
        if "put_dispatch" not in timing:
            raise ValueError("disk alignment needs dispatch times")
        late = []
        for i, total in enumerate(row["put"]):
            if total <= 25000:
                continue
            due = start + i * 25000
            lag = timing["put_dispatch"][i]
            overlap = [j for j, d in enumerate(inside)
                       if d["start"] < due + total and d["end"] > due + lag]
            late.append(dict(index=i, scheduled_us=total, lag_us=lag,
                             request_us=total-lag, append_us=timing["append"][i], intervals=overlap))
        windows.append(dict(pair=pair, position=position, epoch=epoch, intervals=inside, late=late))
    return dict(placement=intervals[0]["placement"], total=len(intervals),
                matched=sum(len(w["intervals"]) for w in windows), windows=windows)


def disk_summary(result):
    """Report per-window peaks without confusing dispatch backlog with slow service."""
    disk = result["disk"]
    windows = []
    for db, window in zip(result["database"]["windows"], disk["windows"], strict=True):
        late = window["late"]
        slow = sum(x["request_us"] > 25000 for x in late)
        peaks = {}
        for key in ("flush_await_ms", "write_await_ms"):
            values = [d[key] for d in window["intervals"] if d[key] is not None]
            peaks["max_" + key] = max(values, default=None)
        windows.append(dict(**db, **peaks, late=len(late), slow_after_dispatch=slow,
                            late_only_with_dispatch=len(late) - slow))
    return dict(placement=disk["placement"], intervals=disk["matched"], windows=windows)


FAN_IN = re.compile(r"test cache::trace::reader_(multipart_)?fan_in \.\.\.")


def summarize_fan_in(text):
    tests = FAN_IN.findall(text)
    if (len(tests) != 1 or text.count("test result:") != 1
            or "test result: ok. 1 passed; 0 failed; 0 ignored;" not in text):
        raise ValueError("expected one successful fan-in test")
    # A two-byte range crossing the part boundary warms the middle two
    # chunks. Only the first full chunk and the 11-byte tail are missing.
    initial = "partial" if tests[0] else "cold"
    missing = CHUNK + 11 if tests[0] else CHUNK
    widths = (1, 2, 4, 8, 16)
    columns = 6 if tests[0] else None
    transactions = {}
    result = {w: [] for w in widths}
    lines = iter(line for line in text.splitlines() if "fanin " in line)
    for number in range(8):
        for i in range(len(widths)):
            width = widths[(i + number) % len(widths)]
            order = ("verify", "warm") if number % 2 else ("warm", "verify")
            row = {"first_warm_mode": order[0]}
            for mode in (initial, *order):
                line = next(lines, "")
                marker = f"fanin round={number} width={width} mode={mode} samples="
                if marker not in line or line.count("fanin ") != 1:
                    raise ValueError("missing or reordered fan-in step")
                samples = json.loads(line.split(marker)[1])
                if not isinstance(samples, list) or len(samples) != width:
                    raise ValueError("wrong reader count")
                for sample in samples:
                    if (not isinstance(sample, list) or len(sample) not in (3, 6)
                            or (columns is not None and len(sample) != columns)
                            or any(type(x) is not int for x in sample)):
                        raise ValueError("invalid reader sample")
                    columns = len(sample)
                    elapsed, wait, inserted = sample[:3]
                    if columns == 6:
                        attempts, conflicts, unknown = sample[3:]
                        if min(conflicts, unknown) < 0 or attempts <= conflicts + unknown:
                            raise ValueError("invalid reader transaction counts")
                        group = ("writer" if inserted else "peer") if mode == initial else mode
                        totals = transactions.setdefault(group, dict(steps=0, attempts=0, conflicts=0, unknown=0))
                        totals["steps"] += 1
                        totals["attempts"] += attempts
                        totals["conflicts"] += conflicts
                        totals["unknown"] += unknown
                    if (not 0 <= wait < elapsed or inserted not in (0, missing)
                            or (wait and (mode == "verify" or width == 1))):
                        raise ValueError("invalid reader wait or charge")
                if sum(s[2] for s in samples) != (missing if mode == initial else 0):
                    raise ValueError("invalid shared insert accounting")
                row[mode] = max(s[0] for s in samples)
                row[mode + "_wait"] = max(s[1] for s in samples)
            result[width].append(row)
    if next(lines, None) is not None:
        raise ValueError("extra fan-in step")
    summary = {}
    for width, rows in result.items():
        medians = {k: statistics.median(row[k] for row in rows) for k in rows[0] if k != "first_warm_mode"}
        ratios = {first: statistics.median(row["warm"] / row["verify"]
                                           for row in rows if row["first_warm_mode"] == first)
                  for first in ("warm", "verify")}
        summary[width] = dict(median_max_us=medians, warm_over_verify_by_first=ratios,
                              warm_groups_with_wait=sum(row["warm_wait"] > 0 for row in rows))
    return dict(mode=tests[0] + "fan_in", widths=summary, transactions=transactions or None,
                inserted_per_group=missing)


BURST_TEST = "test cache::trace::staging_admission_burst ... "


def summarize_admission(text):
    lines = text.strip().splitlines()
    widths = (4, 16, 64, 64, 16, 4)
    if (len(lines) != len(widths) + 4 or lines[0] != "running 1 test"
            or not lines[1].startswith(BURST_TEST) or lines[-3:-1] != ["ok", ""]
            or not lines[-1].startswith("test result: ok. 1 passed; 0 failed; 0 ignored;")):
        raise ValueError("expected one complete admission test")
    lines[1] = lines[1].removeprefix(BURST_TEST)
    rows = []
    for width, line in zip(widths, lines[1:-3], strict=True):
        match = re.fullmatch(
            rf"burst width={width} admitted=4 refused={width - 4} "
            r"admitted_attempts=([0-9]+) refused_attempts=0 elapsed_us=([1-9][0-9]*)", line)
        if not match or int(match[1]) < 4 * 97:
            raise ValueError(f"invalid admission accounting at burst {len(rows) + 1}")
        rows.append(dict(width=width, admitted=4, refused=width - 4,
                         admitted_attempts=int(match[1]), refused_attempts=0,
                         elapsed_us=int(match[2])))
    return dict(mode="admission", bursts=rows,
                totals={key: sum(row[key] for row in rows)
                        for key in ("admitted", "refused", "admitted_attempts", "refused_attempts")})


def summarize(text, probes=None, disk=None, *, block_size=None, include_windows=False):
    if BURST_TEST in text:
        if probes is not None or disk is not None or block_size is not None or include_windows:
            raise ValueError("admission has no foreground schedule")
        return summarize_admission(text)
    if block_size is not None and not re.search(
            r"test cache::trace::reader_recorded_(drift|extended|staggered)_audio_pairs \.\.\.", text):
        raise ValueError("resampling requires a recorded ordinary-only control")
    if FAN_IN.search(text):
        if probes is not None or disk is not None:
            raise ValueError("fan-in has no foreground schedule")
        return summarize_fan_in(text)
    if disk is not None and probes is None:
        raise ValueError("disk alignment requires database probes")
    tests = re.findall(r"test cache::trace::reader_(long_|warm_|repeat_|pressure_|compute_|bounded_|recorded_(?:foreground_|drift_|staggered_|extended_)?|foreground_|drift_|resident_)?audio_pairs \.\.\.", text)
    if (len(tests) != 1 or text.count("test result:") != 1
            or "test result: ok. 1 passed; 0 failed; 0 ignored;" not in text):
        raise ValueError("expected one successful audio comparison")
    entries, reads = (257, 240) if tests[0] else (33, 24)
    epochs = 3 if tests[0] == "repeat_" else 1
    warm = tests[0] in ("warm_", "repeat_")
    resident = tests[0] == "resident_"
    if probes is not None and not resident:
        raise ValueError("database alignment requires same-cluster windows")
    staggered = tests[0] == "recorded_staggered_"
    extended = tests[0] == "recorded_extended_"
    drift = resident or staggered or extended or tests[0] in ("drift_", "recorded_drift_")
    foreground = drift or tests[0] in ("foreground_", "recorded_foreground_")
    recorded = tests[0].startswith("recorded_")
    bounded = foreground or tests[0] == "bounded_" or recorded
    pressure = bounded or tests[0] in ("pressure_", "compute_")
    if pressure:
        entries, reads, epochs = 97, 96, 8 if extended else 2
    if text.count("recorded orders=") != int(recorded):
        raise ValueError("missing or unexpected loader orders")
    if recorded:
        orders = json.loads(text.split("recorded orders=")[1].splitlines()[0])
        if (not isinstance(orders, list) or len(orders) != 2
                or any(not isinstance(order, list) or any(type(i) is not int for i in order)
                       or sorted(order) != list(range(entries)) for order in orders)
                or orders[0] == orders[1]):
            raise ValueError("expected two distinct loader permutations")
    pending = None
    markers = 0
    resets = 0
    rows = []
    for line in text.splitlines():
        if "reset arm=" in line:
            reset = re.fullmatch(r"reset arm=(\d+) position=(\d+) populated=(\d+) evicted=(\d+) remaining=0", line)
            if (not resident or not reset or pending or markers != resets + 1
                    or len(rows) != markers * epochs or "put" not in rows[-1]):
                raise ValueError("missing or misplaced cache reset")
            number, position, populated, removed = map(int, reset.groups())
            arm_rows = rows[-epochs:]
            if (number != resets // 2 + 1 or position != resets % 2 + 1
                    or populated + sum(r["hits"] for r in arm_rows) != epochs * reads
                    or removed + sum(r["evicted"] for r in arm_rows) != populated):
                raise ValueError("cache reset accounting mismatch")
            resets += 1
            continue
        if "drift arm=" in line:
            marker = f"drift arm={markers // 2 + 1} position={markers % 2 + 1}"
            if (not drift or pending or (resident and markers != resets) or len(rows) != markers * epochs
                    or not line.endswith(marker) or (rows and "put" not in rows[-1])):
                raise ValueError("invalid drift position")
            markers += 1
            continue
        if "window arm=" in line:
            window = re.fullmatch(r"window arm=(\d+) position=(\d+) epoch=(\d+) unix_us=(\d+) put_us=(\d+)(?: get_offset_us=(\d+))?", line)
            if not window or not rows or pending or "window" in rows[-1] or "get" in rows[-1]:
                raise ValueError("unexpected PUT window")
            if int(window[6] or 0) != (12500 if staggered else 0):
                raise ValueError("unexpected GET schedule offset")
            rows[-1]["window"] = tuple(map(int, window.groups()[:5]))
            continue
        if "foreground arm=" in line:
            sample = FOREGROUND.fullmatch(line)
            if not foreground or not rows or pending or not sample:
                raise ValueError("unexpected foreground stream")
            number, flag, step, op, lag, raw, lags, phases, txns = sample.groups()
            if (number, flag, step) != (pair, mode, epoch) or op in rows[-1]:
                raise ValueError("misattributed or duplicate foreground stream")
            values = json.loads(raw)
            if (len(values) != 120 or not all(type(x) is int and x > 0 for x in values)
                    or int(lag) > max(values)):
                raise ValueError("incomplete or inconsistent foreground samples")
            rows[-1][op] = values
            rows[-1][op + "_lag_us"] = int(lag)
            if lags is not None:
                rows[-1].setdefault("timing", {}).update(timing_samples(values, lag, lags, phases, op))
            if txns is not None:
                if "begin_put" not in rows[-1].get("timing", {}) and op == "put":
                    raise ValueError("missing PUT phase timing")
                rows[-1][op + "_txns"] = json.loads(txns)
            continue
        if "pressure arm=" in line:
            match = PRESSURE.fullmatch(line[line.index("pressure arm="):])
            if not pressure or pending or not match:
                raise ValueError("unexpected pressure sample")
            pending = match.groups()
            continue
        if "pair=" not in line:
            continue
        match = ROW.fullmatch(line[line.index("pair="):])
        if not match or line.count("pair=") != 1:
            raise ValueError("malformed comparison row")
        pair, mode, *fields, follow, compute, admit, count, length, staged, epoch = match.groups()
        ahead = mode == "true"
        arm, offset = divmod(len(rows), epochs)
        if (epoch is None and epochs > 1) or int(epoch or 1) != offset + 1:
            raise ValueError("missing or reordered epoch")
        if drift and (markers != arm + 1 or ahead):
            raise ValueError("expected ordinary drift arm")
        if int(pair) != arm // 2 + 1 or (not drift and ahead != (arm % 4 in (1, 2))):
            raise ValueError("missing, duplicated or reordered arm")
        # Original short runs predate the explicit size fields.
        if (count, length) != (str(entries), str(reads)) and not (
                entries == 33 and count is None):
            raise ValueError("unexpected trace dimensions")
        if (follow == "true") == warm or ((warm or pressure) and staged is None):
            raise ValueError("unexpected reader mode")
        setup, total, p95, job, hits, lost, ack = map(int, fields)
        compute, admit, staged = int(compute), int(admit), int(staged or 0)
        if staged != (reads * CHUNK if warm and ahead and offset == 0 else 0):
            raise ValueError("unexpected staged bytes")
        if not (0 < p95 <= total and compute > 0 and setup + total + compute <= job):
            raise ValueError("inconsistent elapsed times")
        if pressure:
            if not pending or pending[:3] != (pair, mode, epoch):
                raise ValueError("unmatched pressure sample")
            evicted, eviction, peak, rejected = map(int, pending[3:])
            pending = None
            if not (0 < evicted <= reads + 32 and 20 * CHUNK < peak <= 32 * CHUNK
                    and peak % CHUNK == 0 and 0 < eviction <= job - setup - total - compute):
                raise ValueError("invalid eviction accounting")
        if offset and not pressure:
            if any((setup, admit, lost, ack)) or hits > reads or (ahead and hits != reads):
                raise ValueError("invalid repeated epoch")
        elif warm and ahead:
            if not (0 < admit < setup and hits == reads and lost == ack == 0):
                raise ValueError("incomplete warm cache")
        elif bounded and ahead:
            if not (0 < admit <= setup and hits <= reads - (offset == 0) and lost == 0
                    and ack <= (reads - 1) * CHUNK and ack % CHUNK == 0):
                raise ValueError("invalid bounded reader accounting")
        elif ahead:
            if not (0 < admit <= setup and 1 <= hits <= reads and lost in (0, CHUNK)
                    and CHUNK <= ack <= reads * CHUNK and ack % CHUNK == 0):
                raise ValueError("invalid prefetch accounting")
        elif any((setup, admit, lost, ack)) or hits > (reads if offset else 0):
            raise ValueError("unexpected baseline activity")
        rows.append(dict(get_sum_us=total, get_p95_us=p95, compute_us=compute,
                         job_us=job, after_setup_us=job - setup, hits=hits,
                         abandoned=lost, acknowledged=ack, staged=staged, setup_us=setup))
        if pressure:
            rows[-1].update(evicted=evicted, eviction_us=eviction, peak_sample=peak,
                            rejected=rejected)
    if pending or len(rows) != 8 * epochs or (drift and markers != 8) or (resident and resets != 8):
        raise ValueError("expected four complete pairs")
    if foreground and any("get" not in r or "put" not in r for r in rows):
        raise ValueError("missing foreground stream")
    if recorded and foreground:
        previous_end = 0
        offset_us = 12500 if staggered else 0
        for i, row in enumerate(rows):
            if not {"window", "timing", "put_txns", "get_txns"} <= row.keys():
                raise ValueError("incomplete recorded foreground window")
            pair_id, position, epoch_id, start, duration = row["window"]
            arm_id, step = divmod(i, epochs)
            if ((pair_id, position, epoch_id) != (arm_id // 2 + 1, arm_id % 2 + 1, step + 1)
                    or start < previous_end or duration < 119 * 25000 + row["put"][-1]
                    or duration > row["job_us"]
                    or 119 * 25000 + offset_us + row["get"][-1] > row["job_us"]
                    or not {"put_request", "get_request"} <= row["timing"].keys()):
                raise ValueError("invalid recorded foreground window")
            previous_end = start + duration
    if epochs > 1:
        result = (summarize_drift(rows, epochs, resident) if drift else
                  summarize_repeats(rows, entries, reads, epochs, tests[0].rstrip("_")))
        if recorded:
            result["mode"] = tests[0].rstrip("_")
            result["loader_accesses"] = [orders[i % 2][:reads] for i in range(epochs)]
            if foreground:
                result["get_offset_us"] = offset_us
                result["puts_overlapping_get"] = sum(overlapping_puts(r, offset_us) for r in rows)
        if any("timing" in row for row in rows):
            keys = rows[0].get("timing", {}).keys()
            if not all({"get_request", "put_request"} <= row.get("timing", {}).keys() == keys
                       for row in rows):
                raise ValueError("incomplete request timing")
            result["timing_us"] = {}
            for key in rows[0]["timing"]:
                values = sorted(v for row in rows for v in row["timing"][key])
                result["timing_us"][key] = dict(count=len(values), p50=values[(len(values)-1)//2],
                                                 p95=values[(95*len(values)-1)//100], maximum=values[-1])
        if any("put_txns" in row or "get_txns" in row for row in rows):
            result["transactions"] = put_transactions(rows, epochs)
        if block_size is not None:
            result["sensitivity"] = drift_sensitivity(rows, epochs, block_size)
        if probes is not None:
            result["database"] = align_probes(rows, probes)
        if disk is not None:
            result["disk"] = align_disk(rows, disk)
        if include_windows and recorded and foreground:
            result["windows"] = rows
        return result
    pairs = []
    for i in range(4):
        ordinary, ahead = rows[2*i:2*i+2][::1 if i % 2 == 0 else -1]
        ratios = {k: ahead[k] / ordinary[k] for k in METRICS}
        pairs.append(dict(pair=i+1, ahead_first=bool(i % 2), ratio=ratios,
                          hits=ahead["hits"], abandoned=ahead["abandoned"],
                          acknowledged=ahead["acknowledged"], staged=ahead["staged"],
                          setup_us=ahead["setup_us"]))
    return dict(mode="warm" if warm else "follow", entries=entries, reads=reads, pairs=pairs,
                median={k: statistics.median(p["ratio"][k] for p in pairs) for k in METRICS})


def overlapping_puts(row, offset_us):
    """Count PUTs with any overlapping dispatched GET, even across periods."""
    def intervals(op, shift):
        for i, (lag, total) in enumerate(zip(row["timing"][op + "_dispatch"], row[op], strict=True)):
            due = i * 25000 + shift
            yield due + lag, due + total

    gets = iter(intervals("get", offset_us))
    current = next(gets, None)
    count = 0
    for start, end in intervals("put", 0):
        while current and current[1] <= start:
            current = next(gets, None)
        if current and current[0] < end:
            count += 1
    return count


def foreground_p95(arm, op):
    values = sorted(x for row in arm for x in row[op])
    return values[(95 * len(values) - 1) // 100]


def drift_sensitivity(rows, epochs, block_size, draws=2000):
    """Resample contiguous scheduled slots within each epoch, never across arms."""
    if block_size not in (10, 40):
        raise ValueError("use 10 or 40 requests per block")
    rng = random.Random(1215)
    pairs = []
    for start in range(0, len(rows), 2 * epochs):
        blocks = [[(r["get"][i:i+block_size], r["put"][i:i+block_size])
                   for i in range(0, 120, block_size)] for r in rows[start:start+2*epochs]]
        ratios = {"get": [], "put": []}
        for _ in range(draws):
            arms = []
            for offset in (0, epochs):
                sample = {"get": [], "put": []}
                for epoch in blocks[offset:offset+epochs]:
                    for _ in epoch:
                        get, put = rng.choice(epoch)
                        sample["get"].extend(get)
                        sample["put"].extend(put)
                arms.append({op: sorted(v)[114 * epochs - 1] for op, v in sample.items()})
            for op in ratios:
                ratios[op].append(arms[1][op] / arms[0][op])
        bounds = {}
        for op, values in ratios.items():
            values.sort()
            bounds[op] = [values[(draws - 1) // 40], values[(39 * draws - 1) // 40]]
        pairs.append(bounds)
    return dict(block_size=block_size, draws=draws, seed=1215, pairs=pairs)


def summarize_drift(rows, epochs, resident):
    """Keep chronological order: neither arm runs speculative work."""
    arms = []
    pacing = []
    for start in range(0, len(rows), epochs):
        arm = rows[start:start + epochs]
        arms.append(dict(get_p95_us=foreground_p95(arm, "get"),
                         put_p95_us=foreground_p95(arm, "put"),
                         job_us=sum(r["job_us"] for r in arm)))
        pacing.append({op: dict(max_lag_us=max(r[op + "_lag_us"] for r in arm),
                                over_period=sum(x > 25000 for r in arm for x in r[op]))
                       for op in ("get", "put")})
    pairs = []
    for i in range(0, len(arms), 2):
        first, second = arms[i:i + 2]
        ratio = {k: second[k] / first[k] for k in first}
        pairs.append(dict(pair=i // 2 + 1, first=first, second=second, ratio=ratio,
                          first_pacing=pacing[i], second_pacing=pacing[i+1]))
    return dict(mode="resident" if resident else "drift", pairs=pairs, requests_per_arm=epochs * 120,
                median={k: statistics.median(p["ratio"][k] for p in pairs) for k in arms[0]},
                outside_5pct={k: sum(not 0.95 <= p["ratio"][k] <= 1.05 for p in pairs)
                              for k in ("get_p95_us", "put_p95_us")})


def interleaved_controls(logs, block_size=None):
    """Four chronological runs, each containing eight fresh two-epoch arms."""
    if len(logs) != 4:
        raise ValueError("expected four control logs")
    balanced, chronological = [], []
    runs = []
    previous_end = 0
    for text in logs:
        run = summarize(text, include_windows=True)
        if run["mode"] != "recorded_drift" or run["requests_per_arm"] != 240:
            raise ValueError("expected aligned two-epoch recorded controls")
        if runs and run["loader_accesses"] != runs[0]["loader_accesses"]:
            raise ValueError("different loader orders")
        rows = run.pop("windows")
        if rows[0]["window"][3] <= previous_end:
            raise ValueError("overlapping or reordered controls")
        previous_end = sum(rows[-1]["window"][3:])
        runs.append(run)
        chronological.extend(rows)
        # AB BA AB BA: each side includes two first and two second slots.
        for slots in ((0, 3, 4, 7), (1, 2, 5, 6)):
            for slot in slots:
                balanced.extend(rows[2*slot:2*slot+2])
    result = dict(mode="interleaved_controls",
                  loader_accesses=runs[0]["loader_accesses"],
                  runs=[dict(outside_5pct=r["outside_5pct"], transactions=r["transactions"])
                        for r in runs])
    for name, samples in (("interleaved", balanced), ("blocked", chronological)):
        comparison = summarize_drift(samples, 8, False)
        comparison["mode"] = name
        comparison["schedule"] = "ABBAABBA" if name == "interleaved" else "AAAABBBB"
        for i, pair in enumerate(comparison["pairs"]):
            for j, side in enumerate(("first", "second")):
                start = i * 16 + j * 8
                timing = [r["timing"] for r in samples[start:start+8]]
                for op in ("get", "put"):
                    pacing = pair[side + "_pacing"][op]
                    service = op + "_request"
                    pacing["request_p95_us"] = foreground_p95(timing, service)
                    pacing["dispatch_p95_us"] = foreground_p95(timing, op + "_dispatch")
                    pacing["slow_after_dispatch"] = sum(
                        x > 25000 for row in timing for x in row[service])
                    pacing["late_only_with_dispatch"] = (
                        pacing["over_period"] - pacing["slow_after_dispatch"])
        if block_size is not None:
            comparison["sensitivity"] = drift_sensitivity(samples, 8, block_size)
        result[name] = comparison
    return result


def summarize_repeats(rows, entries, reads, epochs, mode):
    foreground = mode in ("foreground", "recorded_foreground")
    pressure = foreground or mode in ("pressure", "compute", "bounded", "recorded")
    arms = [rows[i:i+epochs] for i in range(0, len(rows), epochs)]
    pairs = []
    for i in range(4):
        ordinary, ahead = arms[2*i:2*i+2][::1 if i % 2 == 0 else -1]
        # Sum before dividing. Per-epoch percentiles cannot be pooled.
        ratios = {k: sum(r[k] for r in ahead) / sum(r[k] for r in ordinary)
                  for k in METRICS if k != "get_p95_us"}
        label = "ahead" if pressure else "warm"
        pairs.append(dict(pair=i+1, ratio=ratios,
                          ordinary_hits=[r["hits"] for r in ordinary],
                          get_ratios=[w["get_sum_us"] / o["get_sum_us"]
                                      for w, o in zip(ahead, ordinary)]))
        pairs[-1][label + "_first"] = bool(i % 2)
        pairs[-1][label + "_hits"] = [r["hits"] for r in ahead]
        if pressure:
            for name, arm in (("ordinary", ordinary), ("ahead", ahead)):
                pairs[-1][name] = {k: sum(r[k] for r in arm)
                                   for k in ("evicted", "eviction_us", "rejected", "abandoned")}
                pairs[-1][name]["peak_sample"] = max(r["peak_sample"] for r in arm)
        if foreground:
            for op in ("get", "put"):
                metric = f"foreground_{op}_p95_us"
                for name, arm in (("ordinary", ordinary), ("ahead", ahead)):
                    pairs[-1][name][metric] = foreground_p95(arm, op)
                ratios[metric] = pairs[-1]["ahead"][metric] / pairs[-1]["ordinary"][metric]
                if mode == "recorded_foreground":
                    service = f"{op}_request_p95_us"
                    for name, arm in (("ordinary", ordinary), ("ahead", ahead)):
                        pairs[-1][name][service] = foreground_p95(
                            [r["timing"] for r in arm], op + "_request")
                    ratios[service] = pairs[-1]["ahead"][service] / pairs[-1]["ordinary"][service]
    by_order = {}
    for first in (False, True):
        group = [p for p in pairs if p[label + "_first"] == first]
        by_order[label if first else "ordinary"] = {
            k: statistics.median(p["ratio"][k] for p in group) for k in pairs[0]["ratio"]
        }
    summary = dict(mode=mode, entries=entries, reads=reads, epochs=epochs, pairs=pairs,
                   median_by_first_arm=by_order,
                   median={k: statistics.median(p["ratio"][k] for p in pairs)
                           for k in pairs[0]["ratio"]})
    if foreground:
        summary["foreground_p95_within_5pct"] = all(
            ratios[f"foreground_{op}_p95_us"] <= 1.05
            for ratios in by_order.values() for op in ("get", "put"))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--interleaved", action="store_true",
                        help="read 1-drift.txt through 4-drift.txt from the supplied directory")
    parser.add_argument("--probes", type=Path)
    parser.add_argument("--disk", type=Path)
    parser.add_argument("--block-size", type=int, choices=(10, 40),
                        help="resample recorded A/A controls in 250 ms or 1 s blocks")
    parser.add_argument("--disk-summary", action="store_true",
                        help="show disk and database peaks and PUT overruns by window")
    args = parser.parse_args()
    if args.disk_summary and not args.disk:
        parser.error("--disk-summary requires --disk")
    if args.interleaved:
        if args.probes or args.disk:
            parser.error("interleaved controls do not support probe alignment")
        result = interleaved_controls([(args.log / f"{i}-drift.txt").read_text()
                                       for i in range(1, 5)], args.block_size)
    else:
        result = summarize(args.log.read_text(), args.probes.read_text() if args.probes else None,
                           args.disk.read_text() if args.disk else None, block_size=args.block_size)
    print(json.dumps(disk_summary(result) if args.disk_summary else result, indent=2))
