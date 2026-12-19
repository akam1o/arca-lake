"""Sample a dedicated FoundationDB alongside a reader-window test on the same host."""

import argparse
import json
import os
import subprocess
import time
from pathlib import Path


def extract(status):
    cluster = status["cluster"]
    db = status["client"]["database_status"]
    roles = []
    for proc in cluster["processes"].values():
        for role in proc["roles"]:
            if role["role"] in ("storage", "log"):
                roles.append(dict(role=role["role"],
                                  incoming=role.get("input_bytes", {}).get("counter"),
                                  durable=role.get("durable_bytes", {}).get("counter"),
                                  queue=role.get("queue_bytes")))
    return dict(healthy=db["healthy"], available=db["available"],
                commit_s=cluster.get("latency_probe", {}).get("commit_seconds"),
                qos={k: v for k, v in cluster.get("qos", {}).items()
                     if "queue" in k and type(v) in (float, int)},
                roles=roles)


def sample(cluster_file):
    start = time.time_ns() // 1000
    try:
        raw = subprocess.run(["fdbcli", "-C", cluster_file, "--exec", "status json"],
                             capture_output=True, check=True, timeout=4)
        result = extract(json.loads(raw.stdout))
    except (subprocess.SubprocessError, KeyError, ValueError) as exc:
        result = dict(error=type(exc).__name__)
    return dict(start_us=start, end_us=time.time_ns() // 1000, **result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    cf = Path(os.environ["ARCA_FDB_CLUSTER_FILE"]).resolve(strict=True)
    if not cf.is_file() or not cf.stat().st_size or not args.command:
        parser.error("expected a dedicated cluster file and test command")
    with args.output.open("x") as out, subprocess.Popen(args.command) as reader:
        while reader.poll() is None:
            tick = time.monotonic()
            print(json.dumps(sample(cf)), file=out, flush=True)
            try:
                reader.wait(timeout=max(0, tick + 1 - time.monotonic()))
            except subprocess.TimeoutExpired:
                pass
        raise SystemExit(reader.returncode)
