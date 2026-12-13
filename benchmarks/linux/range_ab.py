"""One fresh single-tier cluster per trial. Writes disposable S3 buckets."""

import argparse
import hashlib
import importlib.util
import json
import math
import random
import statistics
import subprocess
import tempfile
from pathlib import Path
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("tier_replay", Path(__file__).with_name("tier_replay.py"))
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)

MIB = 1 << 20
SIZE, SAMPLE = 8 * MIB, 64 << 10
KEYS, WRITES, READS = 16, 128, 3072
ORDER = (4, 1, 1, 4, 4, 1)
FIXED_WRITES, FIXED_READS = 256, 6144
PHASES = ("shard_write", "append", "commit", "total")


def ranges(seed, count=READS):
    rng = random.Random(seed)
    rows = []
    for i in range(count):
        offset = SIZE // 2 - SAMPLE // 2 if i % 4 == 0 else rng.randrange(SIZE - SAMPLE + 1)
        rows.append((rng.randrange(KEYS), offset, SAMPLE))
    return rows


def assembled(rows, chunk):
    return sum(((off + length - 1) // chunk - off // chunk + 1) * chunk for _, off, length in rows)


def digest(rows):
    return hashlib.sha256(rows.encode()).hexdigest()


def check(report, count, size):
    if (report["total_ops"] != count or report["total_errors"] or report["integrity_violations"]
            or report["ops_rejected"] or report["ops_cancelled"] or report["client"]["client_saturated"]
            or report["requests"]["retries"] or report["ops"][report["workload"]]["bytes"] != count * size):
        raise ValueError("incomplete, retried or client-limited run")


def put_snapshot(url):
    keys = {p: [f'arca_gateway_put_phase_seconds_{field}{{phase="{p}"{label}}}'
                for field, label in (("count", ""), ("sum", ""), ("bucket", ',le="0.05"'))]
            for p in PHASES}
    raw = replay.scrape(url, {k for names in keys.values() for k in names}, float)
    return {p: [raw[k] for k in names] for p, names in keys.items()}


def put_delta(before, after):
    result = {}
    for p in PHASES:
        count, seconds, fast = (y - x for x, y in zip(before[p], after[p], strict=True))
        if not (count.is_integer() and fast.is_integer() and count > 0 and 0 <= fast <= count
                and math.isfinite(seconds) and seconds >= 0):
            raise ValueError(f"invalid PUT histogram delta: {p}")
        result[p] = dict(count=int(count), seconds=seconds, over_50ms=int(count - fast))
    if (result["total"]["count"] != FIXED_WRITES or result["commit"]["count"] != FIXED_WRITES
            or result["shard_write"]["count"] != 2 * FIXED_WRITES):
        raise ValueError("expected two 4 MiB placements per PUT; check writer profile and isolation")
    return result


def trial(args):
    args.node, args.controller = [], None
    chunk = ORDER[args.index] * MIB
    seed = 1 + args.index // 2
    fixed = args.source_endpoint is not None
    writes, reads = (FIXED_WRITES, FIXED_READS) if fixed else (WRITES, READS)
    common = [args.arcabench, "--endpoint", args.endpoint]
    data, control, paired = (f"{args.prefix}-{name}" for name in ("data", "control", "paired"))
    for prefix in (data, control, paired):
        subprocess.run(common + ["--bucket-prefix", prefix, "--workload", "create-buckets"],
                       stdout=subprocess.DEVNULL, timeout=30, check=True)
    options = ["--concurrency", "1", "--size", str(SIZE), "--seed", str(seed)]

    def put(prefix, count, endpoint):
        cmd = [args.arcabench, "--endpoint", endpoint, *options, "--bucket-prefix", prefix,
               "--workload", "put", "--objects", str(count)]
        report = replay.run_client(cmd, 120)[2]
        check(report, count, SIZE)
        return report

    put(data, KEYS, args.source_endpoint if fixed else args.endpoint)
    rows = ranges(seed, reads)
    if fixed:
        baseline = put_snapshot(args.metrics)
    result = dict(index=args.index, chunk_bytes=chunk, seed=seed, control=put(control, writes, args.endpoint))
    if fixed:
        result["control_phases"] = put_delta(baseline, put_snapshot(args.metrics))
    for name, text, count, size, expected in (
        ("full", "".join(f"{i % KEYS}\n" for i in range(128)), 128, SIZE, 128 * SIZE),
        ("range", "".join(f"{k} {off} {n}\n" for k, off, n in rows), reads, SAMPLE, assembled(rows, chunk)),
    ):
        settings = SimpleNamespace(arcabench=args.arcabench, endpoint=args.endpoint, seed=seed, size=SIZE,
                                   checkpoint_prefix=paired if name == "range" else None,
                                   checkpoint_objects=writes, timeout=180 if fixed else 120)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "trace"
            path.write_text(text, encoding="ascii")
            cmd = common + options + ["--bucket-prefix", data, "--workload", "get", "--objects", str(KEYS),
                            "--get-trace", str(path)]
            before, _ = replay.snapshot(args)
            if fixed and name == "range":
                baseline = put_snapshot(args.metrics)
            report, checkpoint = replay.run_phase(settings, cmd, 0)
            after, _ = replay.snapshot(args)
        check(report, count, size)
        delta = replay.delta(before, after, count * size)
        if (report.get("trace_requests") != count or report["ops"]["get"]["missing"]
                or delta["cache"] or delta["durable"] != expected):
            raise ValueError("check trace, tier isolation and chunk geometry")
        if checkpoint:
            check(checkpoint["arcabench"], writes, SIZE)
            if fixed:
                result["paired_phases"] = put_delta(baseline, put_snapshot(args.metrics))
            if checkpoint["client_overlap_s"] < 0.95 * checkpoint["arcabench"]["measured_s"]:
                raise ValueError(f"range client overlap {checkpoint['client_overlap_s']:.3f}s "
                                 f"too short for {checkpoint['arcabench']['measured_s']:.3f}s of PUTs")
        result[name] = dict(sha256=digest(text), delta=delta, get=report, checkpoint=checkpoint)
    return result


def metrics(row):
    r = row["range"]
    return dict(amplification=r["delta"]["durable"] / r["delta"]["streamed"],
                full_mib_s=row["full"]["get"]["ops"]["get"]["mib_per_s"],
                control_p99_ms=row["control"]["ops"]["put"]["lat_ms_p99"],
                paired_p99_ms=r["checkpoint"]["arcabench"]["ops"]["put"]["lat_ms_p99"],
                range_p99_ms=r["get"]["ops"]["get"]["lat_ms_p99"])


def summarize(rows):
    if len(rows) != len(ORDER):
        raise ValueError("need all six trials in schedule order")
    if len({"paired_phases" in row for row in rows}) != 1:
        raise ValueError("cannot mix fixed and variable writer trials")
    for i, row in enumerate(rows):
        seed = 1 + i // 2
        if (row["index"], row["chunk_bytes"], row["seed"]) != (i, ORDER[i] * MIB, seed):
            raise ValueError("wrong trial order or settings")
        if i % 2 and any(row[k]["sha256"] != rows[i - 1][k]["sha256"] for k in ("full", "range")):
            raise ValueError("trace mismatch")
    measurements = [metrics(r) for r in rows]
    ratios = []
    for i in range(0, len(rows), 2):
        a, b = sorted(range(i, i + 2), key=lambda j: -ORDER[j])
        ratios.append({k: measurements[b][k] / v for k, v in measurements[a].items()})
    median = {k: statistics.median(pair[k] for pair in ratios) for k in ratios[0]}
    limits = dict(amplification=median["amplification"] <= 0.5, full=median["full_mib_s"] >= 0.95,
                  control=median["control_p99_ms"] <= 1.05, paired=median["paired_p99_ms"] <= 1.05)
    return dict(trials=measurements, candidate_over_baseline=ratios, median_ratio=median, limits_met=limits)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(required=True)
    run = sub.add_parser("trial")
    run.add_argument("--arcabench", default="target/release/arcabench")
    run.add_argument("--endpoint", required=True)
    run.add_argument("--source-endpoint", help="fixed 4 MiB writer protocol: upload sources via this second gateway")
    run.add_argument("--metrics", required=True)
    run.add_argument("--prefix", required=True, help="fresh disposable bucket prefix")
    run.add_argument("--index", type=int, choices=range(len(ORDER)), required=True)
    sub.add_parser("compare").add_argument("files", nargs=len(ORDER), type=Path)
    args = parser.parse_args()
    if hasattr(args, "files"):
        print(json.dumps(summarize([json.loads(p.read_text()) for p in args.files]), indent=2))
    else:
        print(json.dumps(trial(args), sort_keys=True))


if __name__ == "__main__":
    main()
