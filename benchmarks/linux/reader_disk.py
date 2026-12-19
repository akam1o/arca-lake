"""Sample the whole Linux block device backing a dedicated FDB data directory."""

import argparse
import json
import os
import time
from pathlib import Path


def device_stat(directory):
    dev = directory.stat().st_dev
    node = Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}").resolve(strict=True)
    if (node / "partition").exists():
        node = node.parent
    return node / "stat"


def sample(stat):
    start = time.time_ns() // 1000
    counters = list(map(int, stat.read_text().split()))
    return dict(start_us=start, end_us=time.time_ns() // 1000,
                monotonic_us=time.monotonic_ns() // 1000,
                writes=counters[4], write_ms=counters[7], inflight=counters[8],
                io_ms=counters[9], weighted_ms=counters[10],
                flushes=counters[15], flush_ms=counters[16])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("stop_file", type=Path)
    args = parser.parse_args()
    stat = device_stat(args.data)
    placement = "root" if stat == device_stat(Path("/")) else "separate"
    while not args.stop_file.exists():
        tick = time.monotonic()
        print(json.dumps(dict(placement=placement, **sample(stat))), flush=True)
        time.sleep(max(0, tick + 0.2 - time.monotonic()))
