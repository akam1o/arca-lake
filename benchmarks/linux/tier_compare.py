"""Compare matching single/cache/migration tier_replay JSONL files."""

import argparse
import csv
import json
import sys


def signature(row):
    def client(report):
        return tuple(report[k] for k in ("seed", "size", "objects", "concurrency", "total_ops"))

    cp = row.get("checkpoint")
    return (row["trace"], row["phase"], row["trace_sha256"], row["idle_s"], row.get("settle_s", 0),
            row["get_bytes"]["streamed"], client(row["arcabench"]),
            row["arcabench"].get("reader", {}).get("batch_reads"),
            (cp["first"], client(cp["arcabench"])) if cp else None)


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
        current = [signature(r) for r in rows]
        if reference is not None and current != reference:
            raise ValueError(f"{mode}: different replay parameters or trace")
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
