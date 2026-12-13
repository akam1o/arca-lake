"""Read-only T2 replay against an isolated, pre-populated gateway."""

import argparse
import hashlib
import json
import random
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

GET = {k: f"arca_gateway_get_{k}_bytes_total" for k in ("cache", "durable", "streamed")}
GET["rejected"] = "arca_gateway_cache_admissions_rejected_total"
MIGRATION = 'arca_node_written_bytes_total{kind="migration"}'
OCCUPANCY = "arca_controller_cache_usage_bytes"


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


def scrape(url, names):
    with urllib.request.urlopen(url, timeout=10) as response:
        values = {}
        for line in response:
            parts = line.decode().split()
            if parts and parts[0] in names:
                if len(parts) < 2 or parts[0] in values:
                    raise ValueError(f"invalid sample for {parts[0]}")
                values[parts[0]] = int(parts[1])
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


def replay(a, path):
    command = [a.arcabench, "--endpoint", a.endpoint, "--bucket-prefix", a.bucket_prefix,
               "--workload", "get", "--objects", str(a.objects), "--size", str(a.size),
               "--concurrency", str(a.concurrency), "--seed", str(a.seed), "--get-trace", str(path)]
    for name, rows in phases(a):
        trace = "".join(f"{row}\n" for row in rows).encode()
        path.write_bytes(trace)
        before, initial = snapshot(a)
        if name == "rollback":
            time.sleep(a.idle_secs)  # include migration during the idle window
        report = json.loads(subprocess.check_output(command, timeout=a.timeout))
        after, final = snapshot(a)
        if (report.get("trace_requests") != len(rows) or report["total_ops"] != len(rows)
                or report["total_errors"] or report["integrity_violations"] or report["ops"]["get"]["missing"]):
            raise ValueError("incomplete trace or unsupported arcabench")
        expected = len(rows) * (a.sample if a.trace == "ranges" else a.size)
        if report["ops"]["get"]["bytes"] != expected:
            raise ValueError("GET body size does not match trace")
        change = delta(before, after, expected)
        assembled = change["cache"] + change["durable"]
        print(json.dumps({
            "mode": a.mode, "trace": a.trace, "phase": name,
            "trace_sha256": hashlib.sha256(trace).hexdigest(),
            "idle_s": a.idle_secs if name == "rollback" else 0,
            "get_bytes": {k: change[k] for k in ("cache", "durable", "streamed")},
            "logical_amplification": assembled / change["streamed"],
            "cache_admissions_rejected": change["rejected"],
            "cache_usage_before_bytes": initial, "cache_usage_after_bytes": final,
            "migration_payload_bytes": sum(change[f"migration_{i}"] for i in range(len(a.node))) if a.node else None,
            "arcabench": report,
        }, sort_keys=True), flush=True)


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
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--bucket-prefix", default="bench")
    parser.add_argument("--idle-secs", type=int, default=0)
    parser.add_argument("--timeout", type=int, default=120, help="per arcabench phase, seconds")
    a = parser.parse_args()
    if a.objects < 2 or min(a.size, a.concurrency, a.timeout) < 1:
        parser.error("need at least two objects and positive size, concurrency and timeout")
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
