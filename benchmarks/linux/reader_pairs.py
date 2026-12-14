"""Compare arcabench GETs with and without ordered reader timing on an existing dataset."""

import argparse
import hashlib
import json
import math
import runpy
import statistics
import subprocess
import tempfile
from pathlib import Path

validate_reader = runpy.run_path(str(Path(__file__).with_name("tier_compare.py")))["validate_reader"]
READS = 33 * 31


def run(args, path, timed):
    command = [args.arcabench, "--endpoint", args.endpoint, "--bucket-prefix", args.bucket_prefix,
               "--workload", "get", "--objects", "33", "--size", "262144", "--seed", "1",
               "--concurrency", "4", "--get-trace", str(path)]
    if timed:
        command += ["--batch-reads", str(args.batch_reads)]
    report = json.loads(subprocess.check_output(command, timeout=30))
    validate_reader(report)
    if ((timed and report.get("reader", {}).get("batch_reads") != args.batch_reads)
            or (not timed and "reader" in report)):
        raise ValueError("unexpected reader configuration")
    return report


def check(report, count, size):
    get = report["ops"]["get"]
    if (report["trace_requests"] != count or report["total_ops"] != count or get["ops"] != count
            or get["bytes"] != count * size or get["missing"] or get["mismatches"] or get["errors"]
            or not 0 < report["measured_s"] < math.inf
            or any(report[k] for k in ("total_errors", "integrity_violations", "unverified",
                                       "ops_cancelled", "ops_rejected", "retries"))):
        raise ValueError("incomplete, unverified or retried reader comparison")


def pairs(args, path, size):
    # Cycle through all keys, including a short final batch. Each phase
    # starts a new client. Reverse the order in alternate pairs.
    suffix = "" if size == 262144 else f" 4113 {size}"
    count = READS
    trace = "".join(f"{i * 17 % 33}{suffix}\n" for i in range(count)).encode()
    path.write_bytes(trace)
    results = []
    for order in ((False, True), (True, False)) * 3:
        reports = {}
        for timed in order:
            reports[timed] = run(args, path, timed)
            check(reports[timed], count, size)
        plain, timed = reports[False], reports[True]
        reader = timed["reader"]
        results.append((timed["measured_s"] / plain["measured_s"], reader["first_batch_us"],
                        reader["wait_total_us"], reader["wait_p99_ms"]))
    return [f"{size} bytes/read sha256={hashlib.sha256(trace).hexdigest()}"] + [
        f"{name}: {list(values)} median={statistics.median(values):.6g}"
        for name, values in zip(("elapsed_ratio", "first_batch_us", "wait_total_us", "wait_p99_ms"),
                                zip(*results, strict=True), strict=True)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arcabench", default="target/release/arcabench")
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--bucket-prefix", required=True)
    parser.add_argument("--batch-reads", type=int, default=4,
                        help="GETs per timed batch (default 4; require at least two batches)")
    args = parser.parse_args()
    if not 1 <= args.batch_reads < READS:
        parser.error(f"--batch-reads must be between 1 and {READS - 1} for a wait p99")
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "reads"
        lines = [line for size in (262144, 65536) for line in pairs(args, path, size)]
    if args.batch_reads != 4:
        print(f"batch_reads={args.batch_reads} waits_per_client={(READS - 1) // args.batch_reads}")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
