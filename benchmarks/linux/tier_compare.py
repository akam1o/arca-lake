"""Compare matching single/cache/migration tier_replay JSONL files."""

import argparse
import csv
import hashlib
import json
import math
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace


def verified_get(report):
    count = report["total_ops"]
    get = report["ops"]["get"]
    if (type(count) is not int or count <= 0 or report["trace_requests"] != count
            or get["ops"] != count or get["missing"] or get["errors"] or get["mismatches"]
            or any(report[k] for k in ("total_errors", "unverified", "integrity_violations",
                                       "ops_cancelled", "ops_rejected"))):
        raise ValueError("incomplete reader trace")
    return get


def validate_attempts(report, count):
    """One HTTP attempt per scheduled GET or checkpoint PUT, including drain."""
    for field in ("warmup_s", "ops_rejected_whole_run", "retries"):
        if type(report.get(field)) is not int or report[field] != 0:
            raise ValueError(f"unexpected replay activity: {field}")
    expected = {"requests": count, "http_attempts": count, "retries": 0}
    for period in ("requests", "requests_whole_run"):
        counters = report.get(period)
        if not isinstance(counters, dict) or any(
                type(counters.get(k)) is not int or counters[k] != v for k, v in expected.items()):
            raise ValueError(f"unexpected HTTP attempts: {period}")


def validate_get_payload(report, streamed, ranged):
    """Check the GET summary against an independent expected payload."""
    get = verified_get(report)
    validate_attempts(report, report["total_ops"])
    size, remainder = divmod(streamed, report["total_ops"])
    if (report["workload"] != "get" or get["bytes"] != streamed or remainder
            or not 0 < size <= report["size"] or (not ranged and size != report["size"])
            or not 0 < report["measured_s"] < math.inf or not 0 <= get["lat_ms_p99"] < math.inf
            or not math.isclose(get["mib_per_s"], streamed / 1048576 / report["measured_s"])):
        raise ValueError("inconsistent GET client evidence")


def validate_bytes(row):
    """Cross-check the client body count against independently scraped GET deltas."""
    counters = row["get_bytes"]
    streamed, cache, durable = (counters[k] for k in ("streamed", "cache", "durable"))
    if any(type(v) is not int or v < 0 for v in (streamed, cache, durable)) or not streamed:
        raise ValueError("invalid GET counters")
    validate_get_payload(row["arcabench"], streamed, row["trace"] == "ranges")
    if cache + durable < streamed or row["logical_amplification"] != (cache + durable) / streamed:
        raise ValueError("inconsistent GET amplification")


def validate_mode(row):
    """Reject observed activity incompatible with the isolated replay modes."""
    mode = row["mode"]
    before, after = row["cache_usage_before_bytes"], row["cache_usage_after_bytes"]
    rejected, migrated = row["cache_admissions_rejected"], row["migration_payload_bytes"]
    if ((before is None) != (after is None) or rejected is None
            or any(type(v) is not int or v < 0 for v in (before, after, rejected, migrated) if v is not None)):
        raise ValueError("invalid tier counters")
    if mode != "cache" and (row["get_bytes"]["cache"] or rejected or before or after):
        raise ValueError(f"{mode}: unexpected cache activity")
    if mode == "migration" and migrated is None:
        raise ValueError("missing migration counters")
    if mode != "migration" and migrated:
        raise ValueError(f"{mode}: unexpected migration activity")


def validate_reader(report):
    """A zero-compute reader cannot finish after its verified GET phase."""
    if "reader" not in report:
        return
    reader = report["reader"]
    fields = ("batch_reads", "batches", "waits", "positive_waits",
              "first_batch_us", "wait_total_us", "wait_max_us")
    if not isinstance(reader, dict) or any(type(reader.get(k)) is not int or reader[k] < 0 for k in fields):
        raise ValueError("invalid reader counters")
    size, batches = reader["batch_reads"], reader["batches"]
    waits, positive = reader["waits"], reader["positive_waits"]
    total, longest = reader["wait_total_us"], reader["wait_max_us"]
    count = report["total_ops"]
    if (not size or not count or batches != (count + size - 1) // size or waits != batches - 1
            or positive > waits or bool(positive) != bool(longest)
            or not longest + max(0, positive - 1) <= total <= positive * longest):
        raise ValueError("inconsistent reader waits")
    verified_get(report)
    duration = report["measured_s"]
    if not 0 < duration < math.inf or reader["first_batch_us"] + total > duration * 1e6 + 1:
        raise ValueError("reader readiness exceeds measured interval")
    p99 = reader.get("wait_p99_ms")
    if ("wait_p99_ms" not in reader or (waits == 0 and p99 is not None)
            or (waits and (type(p99) not in (int, float) or not 0 <= p99 <= longest / 1000
                           or (p99 == 0) != (positive <= waits // 100)))):
        raise ValueError("invalid reader p99")
    if p99:
        # arcabench Hist reports the upper edge of a 2% bucket, capped
        # at the observed maximum. Allow roundoff at integer µs boundaries.
        tail = waits // 100
        if not tail:
            if p99 != longest / 1000:
                raise ValueError("reader p99 must equal the maximum")
            return
        # Reconstruct the actual bucket. An uncapped percentile must
        # be a power of 1.02; a capped one shares the maximum's bucket.
        if p99 == longest / 1000:
            bucket = math.floor(math.log(longest) / math.log(1.02))
        else:
            bucket = round(math.log(p99 * 1000) / math.log(1.02)) - 1
            if bucket < 0 or not math.isclose(p99 * 1000, 1.02 ** (bucket + 1), rel_tol=1e-12):
                raise ValueError("reader p99 is not a histogram edge")
        low = max(1, math.ceil(1.02 ** bucket - 1e-6))
        high = min(longest, math.floor(1.02 ** (bucket + 1) + 1e-6))
        # Of the positive waits, one is the maximum. The rank and all
        # later waits are >= low; those through the rank are <= high.
        through_rank = positive - tail
        minimum = through_rank - 1 + tail * low + longest
        maximum = through_rank * high + tail * longest
        if low > high or not minimum <= total <= maximum:
            raise ValueError("reader p99 inconsistent with wait total")


def validate_checkpoint(cp, index, count, size, seed):
    """Check the write burst independently of agreement between modes."""
    if not isinstance(cp, dict) or type(count) is not int or count <= 0:
        raise ValueError("missing checkpoint burst")
    writes = cp["arcabench"]
    if (writes["workload"] != "put" or writes["objects"] != count or writes["total_ops"] != count
            or writes["size"] != size or writes["seed"] != seed or writes["concurrency"] != 1
            or writes["layout"] != "sequential" or writes["size_max"] != 0
            or writes["buckets"] != 1 or writes["endpoints"] != 1
            or cp["first"] != index * count or not 0 < cp["client_overlap_s"] < math.inf):
        raise ValueError("invalid checkpoint schedule or overlap")
    put = writes["ops"]["put"]
    validate_attempts(writes, count)
    if (put["ops"] != count or put["bytes"] != count * size or put["missing"] or put["errors"]
            or put["mismatches"] or writes["unverified"]
            or any(writes[k] for k in ("total_errors", "ops_rejected", "ops_cancelled", "integrity_violations"))):
        raise ValueError("incomplete checkpoint PUTs")
    # One writer: request times cannot overlap one another. The outer
    # client overlap includes startup, so use only the writer's own clock.
    elapsed = writes["measured_s"]
    mean, p99, longest = (put[k] for k in ("lat_ms_mean", "lat_ms_p99", "lat_ms_max"))
    if (any(type(v) not in (int, float) or not 0 <= v < math.inf
            for v in (elapsed, mean, p99, longest, put["mib_per_s"]))
            or not elapsed or not math.isclose(put["mib_per_s"], count * size / 1048576 / elapsed)
            or mean > longest or longest > mean * count + 1e-9
            or mean * count > elapsed * 1000 + 1e-9 or p99 > longest
            or (count < 100 and not math.isclose(p99, longest))):
        raise ValueError("inconsistent checkpoint throughput or latency")


def signature(row):
    def client(report):
        return tuple(report[k] for k in ("seed", "size", "objects", "concurrency", "total_ops"))

    cp = row.get("checkpoint")
    return (row["trace"], row["phase"], row["trace_sha256"], row["idle_s"], row.get("settle_s", 0),
            row["get_bytes"]["streamed"], client(row["arcabench"]),
            row["arcabench"].get("reader", {}).get("batch_reads"),
            (cp["first"], client(cp["arcabench"])) if cp else None)


def validate_schedule(rows):
    """Check each mode independently, including plans shared by all three modes."""
    trace = rows[0]["trace"]
    client = rows[0]["arcabench"]
    objects = client["objects"]
    settle = rows[0].get("settle_s", 0)
    if (type(objects) is not int or not 2 <= objects <= 1_000_000
            or any(type(client[k]) is not int or client[k] < 1 for k in ("concurrency", "size"))
            or type(client["seed"]) is not int or not 0 <= client["seed"] < 2**64
            or type(settle) is not int or settle < 0):
        raise ValueError("invalid replay settings")
    hot = max(1, objects // 8)
    counts = {"release": (hot, 4 * hot, hot), "rollback": (4 * hot, hot),
              "scan": (2 * hot, objects - hot, hot), "shards": (objects, objects),
              "ranges": (objects, objects)}
    for row, expected in zip(rows, counts[trace], strict=True):
        report = row["arcabench"]
        if (any(report[k] != client[k] for k in ("objects", "concurrency", "size", "seed"))
                or report["total_ops"] != expected or row.get("settle_s", 0) != settle
                or type(row["idle_s"]) is not int or row["idle_s"] < 0
                or (row["idle_s"] > 0) != (row["phase"] == "rollback")):
            raise ValueError("inconsistent replay schedule")
    if trace in ("ranges", "shards"):
        first, repeat = rows
        if (first["trace_sha256"] != repeat["trace_sha256"]
                or first["get_bytes"]["streamed"] != repeat["get_bytes"]["streamed"]):
            raise ValueError("repeat differs from the first pass")

    # A matching hash across all modes can still describe the wrong
    # trace. Recover the fixed range length from independent stream bytes.
    sample = client["size"]
    if trace == "ranges":
        streamed = rows[0]["get_bytes"]["streamed"]
        if type(streamed) is not int or streamed % objects or not 0 < streamed // objects <= sample:
            raise ValueError("invalid range payload")
        sample = streamed // objects
    args = SimpleNamespace(trace=trace, seed=client["seed"], objects=objects, size=client["size"], sample=sample)
    phases = runpy.run_path(str(Path(__file__).with_name("tier_replay.py")))["phases"]
    for row, (name, requests) in zip(rows, phases(args), strict=True):
        digest = hashlib.sha256()
        for request in requests:
            digest.update(f"{request}\n".encode("ascii"))
        if row["phase"] != name or row["trace_sha256"] != digest.hexdigest():
            raise ValueError("trace hash does not match scheduled reads")


def compare(trials):
    phases = {
        "release": ["launch", "repeat", "next"], "rollback": ["recent", "rollback"],
        "scan": ["hot", "restore", "revisit"], "shards": ["first", "repeat"], "ranges": ["first", "repeat"],
    }
    reference = None
    for mode, rows in zip(("single", "cache", "migration"), trials, strict=True):
        if not rows or [r["phase"] for r in rows] != phases[rows[0]["trace"]]:
            raise ValueError(f"{mode}: incomplete or out-of-order phases")
        if any(r["mode"] != mode or r["trace"] != rows[0]["trace"] for r in rows):
            raise ValueError(f"{mode}: unexpected mode or mixed traces")
        for row in rows:
            validate_reader(row["arcabench"])
        current = [signature(r) for r in rows]
        if reference is not None and current != reference:
            raise ValueError(f"{mode}: different replay parameters or trace")
        if len({r["arcabench"].get("reader", {}).get("batch_reads") for r in rows}) != 1:
            raise ValueError(f"{mode}: different batch sizes across phases")
        validate_schedule(rows)
        for row in rows:
            validate_bytes(row)
            validate_mode(row)
        initial = rows[0].get("checkpoint")
        if any(row.get("checkpoint") is not None for row in rows):
            if not initial:
                raise ValueError(f"{mode}: missing initial checkpoint")
            count = initial["arcabench"]["objects"]
            for index, row in enumerate(rows):
                get = row["arcabench"]
                validate_checkpoint(row.get("checkpoint"), index, count, get["size"], get["seed"])
        reference = current
    for group in zip(*trials, strict=True):
        for row in group:
            cp = row.get("checkpoint")
            yield (row["trace"], row["phase"], row["mode"], row["arcabench"]["ops"]["get"]["lat_ms_p99"],
                   cp["arcabench"]["ops"]["put"]["lat_ms_p99"] if cp else None,
                   cp["client_overlap_s"] if cp else None,
                   *(row["get_bytes"][k] for k in ("streamed", "durable", "cache")),
                   row["logical_amplification"], row["cache_usage_before_bytes"], row["cache_usage_after_bytes"],
                   row["cache_admissions_rejected"], row["migration_payload_bytes"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs=3, help="single, cache, migration (in that order)")
    trials = []
    for path in parser.parse_args().files:
        with open(path, encoding="utf-8") as f:
            trials.append([json.loads(line) for line in f])
    results = list(compare(trials))
    writer = csv.writer(sys.stdout)
    writer.writerow(("trace", "phase", "mode", "get_p99_ms", "put_p99_ms", "client_overlap_s",
                     "streamed_bytes", "durable_bytes", "cache_bytes", "logical_amplification",
                     "usage_before_bytes", "usage_after_bytes", "admissions_rejected", "migration_payload_bytes"))
    writer.writerows(results)


if __name__ == "__main__":
    main()
