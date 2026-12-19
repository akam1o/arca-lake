"""T2 GET replay with optional checkpoint PUTs on an isolated gateway."""

import argparse
import hashlib
import json
import random
import runpy
import subprocess
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

GET = {k: f"arca_gateway_get_{k}_bytes_total" for k in ("cache", "durable", "streamed")}
GET["rejected"] = "arca_gateway_cache_admissions_rejected_total"
MIGRATION = 'arca_node_written_bytes_total{kind="migration"}'
OCCUPANCY = "arca_controller_cache_usage_bytes"


def valid_trace_settings(objects, seed):
    """Bound trace allocation and match arcabench's unsigned seed."""
    return (type(objects) is int and 2 <= objects <= 1_000_000
            and type(seed) is int and 0 <= seed < 2**64)


def phases(a):
    """Reuse the same rows across passes; never infer warmth from pass number."""
    keys = list(range(a.objects))
    hot = max(1, a.objects // 8)
    if a.trace == "release":
        return [("launch", keys[:hot]), ("repeat", keys[:hot] * 4), ("next", keys[hot:2 * hot])]
    if a.trace == "rollback":
        return [("recent", keys[:hot] * 4), ("rollback", keys[:hot])]
    if a.trace == "scan":
        return [("hot", keys[:hot] * 2), ("restore", keys[hot:]), ("revisit", keys[:hot])]
    if a.trace == "ranges":
        rng = random.Random(a.seed)
        rng.shuffle(keys)
        keys = [f"{k} {rng.randrange(a.size - a.sample + 1)} {a.sample}" for k in keys]
    return [("first", keys), ("repeat", keys)]


def scrape(url, names, parse=int, *, optional=()):
    with urllib.request.urlopen(url, timeout=10) as response:
        values = {}
        for line in response:
            parts = line.decode().split()
            if parts and (parts[0] in names or parts[0] in optional):
                if len(parts) < 2 or parts[0] in values:
                    raise ValueError(f"invalid sample for {parts[0]}")
                values[parts[0]] = parse(parts[1])
    missing = set(names) - values.keys()
    if missing:
        raise ValueError(f"missing metrics: {sorted(missing)}")
    return values


def snapshot(a):
    raw = scrape(a.metrics, GET.values())
    counters = {k: raw[name] for k, name in GET.items()}
    for i, url in enumerate(a.node):
        counters[f"migration_{i}"] = scrape(url, [MIGRATION])[MIGRATION]
    usage = scrape(a.controller, [OCCUPANCY])[OCCUPANCY] if a.controller else None
    return counters, usage


def delta(before, after, expected):
    change = {k: after[k] - v for k, v in before.items()}
    if min(change.values()) < 0:
        raise ValueError("counter reset during replay")
    if change["streamed"] != expected or not expected or change["cache"] + change["durable"] < expected:
        raise ValueError("GET bytes disagree with verified replay: check traffic isolation")
    return change


def run_client(command, timeout):
    start = time.monotonic()
    output = subprocess.check_output(command, timeout=timeout)
    return start, time.monotonic(), json.loads(output)


def run_phase(a, command, index):
    if not a.checkpoint_prefix:
        return run_client(command, a.timeout)[2], None
    put = [a.arcabench, "--endpoint", a.endpoint, "--bucket-prefix", a.checkpoint_prefix,
           "--workload", "put", "--objects", str(a.checkpoint_objects),
           "--first", str(index * a.checkpoint_objects), "--size", str(a.size),
           "--concurrency", "1", "--seed", str(a.seed)]
    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(run_client, put, a.timeout)
        start, end, report = run_client(command, a.timeout)
        p_start, p_end, writes = writer.result()
    overlap = min(end, p_end) - max(start, p_start)
    if overlap <= 0:
        raise ValueError("checkpoint and GET clients did not overlap")
    put_stats = writes["ops"].get("put", {})
    expected_bytes = a.checkpoint_objects * a.size
    if (writes["total_ops"] != a.checkpoint_objects or writes["total_errors"]
            or writes["integrity_violations"] or put_stats.get("bytes") != expected_bytes):
        raise ValueError(
            f"incomplete checkpoint PUTs: ops={writes['total_ops']}/{a.checkpoint_objects} "
            f"bytes={put_stats.get('bytes')}/{expected_bytes} errors={writes['total_errors']} "
            f"integrity={writes['integrity_violations']} classes={put_stats.get('errors_by_class', {})} "
            f"cancelled={writes.get('ops_cancelled')} rejected={writes.get('ops_rejected_whole_run')}")
    return report, {"client_overlap_s": overlap, "first": index * a.checkpoint_objects, "arcabench": writes}


def replay(a, path):
    command = [a.arcabench, "--endpoint", a.endpoint, "--bucket-prefix", a.bucket_prefix,
               "--workload", "get", "--objects", str(a.objects), "--size", str(a.size),
               "--concurrency", str(a.concurrency), "--seed", str(a.seed), "--get-trace", str(path)]
    if a.batch_reads:
        command.extend(["--batch-reads", str(a.batch_reads)])
    # Load the archive checks before any snapshots, even for untimed GETs.
    # Isolated Python (-I) does not import sibling modules.
    checks = runpy.run_path(str(Path(__file__).with_name("tier_compare.py")))
    previous = None
    for index, (name, rows) in enumerate(phases(a)):
        trace = "".join(f"{row}\n" for row in rows).encode()
        path.write_bytes(trace)
        before, initial = snapshot(a)
        if previous is not None:
            # Printing the last row and preparing this trace are outside
            # both measurement windows. Only background work may advance.
            for key, value in previous.items():
                if before[key] < value:
                    raise ValueError(f"{key} counter reset between phases")
                if before[key] != value and not (
                    (key.startswith("migration_") and a.mode == "migration")
                    or (key == "rejected" and a.mode == "cache")
                ):
                    raise ValueError(f"unexpected {key} activity between phases")
        if name == "rollback":
            time.sleep(a.idle_secs)  # include migration during the idle window
        report, checkpoint = run_phase(a, command, index)
        time.sleep(a.settle_secs)
        after, final = snapshot(a)
        previous = after
        if (report.get("trace_requests") != len(rows)
                or any(report.get(k) != getattr(a, k) for k in ("objects", "size", "seed", "concurrency"))):
            raise ValueError("GET client settings do not match replay")
        checks["validate_reader"](report)
        if report.get("reader", {}).get("batch_reads") != a.batch_reads:
            raise ValueError("missing or inconsistent reader measurements")
        if a.checkpoint_prefix:
            checks["validate_checkpoint"](checkpoint, index, a.checkpoint_objects, a.size, a.seed)
        expected = len(rows) * (a.sample if a.trace == "ranges" else a.size)
        change = delta(before, after, expected)
        assembled = change["cache"] + change["durable"]
        row = {
            "mode": a.mode, "trace": a.trace, "phase": name,
            "trace_sha256": hashlib.sha256(trace).hexdigest(),
            "idle_s": a.idle_secs if name == "rollback" else 0,
            "settle_s": a.settle_secs, "checkpoint": checkpoint,
            "get_bytes": {k: change[k] for k in ("cache", "durable", "streamed")},
            "logical_amplification": assembled / change["streamed"],
            "cache_admissions_rejected": change["rejected"],
            "cache_usage_before_bytes": initial, "cache_usage_after_bytes": final,
            "migration_payload_bytes": sum(change[f"migration_{i}"] for i in range(len(a.node))) if a.node else None,
            "arcabench": report,
        }
        checks["validate_bytes"](row)
        checks["validate_mode"](row)
        print(json.dumps(row, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arcabench", default="target/release/arcabench")
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--metrics", required=True, help="isolated gateway metrics URL")
    parser.add_argument("--controller", help="leader metrics URL")
    parser.add_argument("--node", action="append", default=[], help="repeat for each storage node metrics URL")
    parser.add_argument("--mode", required=True, choices=["single", "cache", "migration"])
    parser.add_argument("--trace", required=True, choices=["release", "rollback", "scan", "shards", "ranges"])
    parser.add_argument("--objects", type=int, default=16)
    parser.add_argument("--size", type=int, default=8 << 20)
    parser.add_argument("--sample", type=int, default=64 << 10)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--batch-reads", type=int, help="trace rows per ordered reader batch")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--bucket-prefix", default="bench")
    parser.add_argument("--idle-secs", type=int, default=0)
    parser.add_argument("--settle-secs", type=int, default=0, help="observe background work after each phase")
    parser.add_argument("--checkpoint-prefix", help="enable PUTs to a separate disposable bucket prefix")
    parser.add_argument("--checkpoint-objects", type=int, default=4, help="PUTs per phase")
    parser.add_argument("--timeout", type=int, default=120, help="per arcabench phase, seconds")
    a = parser.parse_args()
    if a.batch_reads is not None and a.batch_reads < 1:
        parser.error("batch size must be positive")
    if a.settle_secs < 0 or a.checkpoint_objects < 1:
        parser.error("need nonnegative settle time and positive checkpoint count")
    if a.checkpoint_prefix is not None and (not a.checkpoint_prefix or a.checkpoint_prefix == a.bucket_prefix):
        parser.error("checkpoint prefix must be nonempty and distinct from the source")
    if not valid_trace_settings(a.objects, a.seed):
        parser.error("need 2–1,000,000 objects and an unsigned 64-bit seed")
    if min(a.size, a.concurrency, a.timeout) < 1:
        parser.error("need positive size, concurrency and timeout")
    if a.trace == "ranges" and not 0 < a.sample <= a.size:
        parser.error("sample must fit the object")
    if a.idle_secs < 0 or (a.trace == "rollback") != (a.idle_secs > 0):
        parser.error("specify a positive --idle-secs for rollback only")
    if len(set(a.node)) != len(a.node) or (a.mode == "migration" and not a.node):
        parser.error("supply each node once; required for migration")
    with tempfile.TemporaryDirectory() as directory:
        replay(a, Path(directory) / "reads.txt")


if __name__ == "__main__":
    main()
