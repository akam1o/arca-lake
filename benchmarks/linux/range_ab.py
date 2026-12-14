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
import time
from pathlib import Path
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("tier_replay", Path(__file__).with_name("tier_replay.py"))
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)

MIB = 1 << 20
SIZE, SAMPLE = 8 * MIB, 64 << 10
KEYS, WRITES, READS = 16, 128, 3072
ORDER = (4, 1, 1, 4, 4, 1)
# Keep A/A indices disjoint so a control cannot silently replace an A/B arm.
REPEATS = range(len(ORDER), 2 * len(ORDER))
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


def check_latency(op, count, elapsed):
    """Bound serial request time using arcabench's nearest-rank histogram."""
    mean, longest = op["lat_ms_mean"], op["lat_ms_max"]
    quantiles = [(math.ceil(count * p), op[f"lat_ms_p{label}"])
                 for p, label in ((0.5, 50), (0.95, 95), (0.99, 99), (0.999, 999))]
    if any(type(v) not in (int, float) or not 0 <= v < math.inf
           for v in (mean, longest, *(edge for _, edge in quantiles))):
        raise ValueError("invalid latency summary")
    # Every rank through a quantile is bounded above by its reported
    # bucket edge. From that rank onward use the bucket's lower edge,
    # allowing for the maximum cap and the shared 0/1 us bucket.
    previous, upper = 0, 0.0
    last_edge = 0.0
    for rank, edge in quantiles:
        if (not last_edge <= edge <= longest or (rank == previous and edge != last_edge)
                or (rank == count and edge != longest)):
            raise ValueError("inconsistent latency ranks")
        upper += (rank - previous) * edge
        previous, last_edge = rank, edge
    upper += (count - previous) * longest
    previous = count
    lower = longest
    for rank, edge in reversed(quantiles):
        lower += (previous - rank) * (edge / 1.02 if edge > 0.00102 else 0)
        previous = rank
    total = mean * count
    if not lower - 1e-8 <= total <= min(upper, elapsed * 1000) + 1e-8:
        raise ValueError("inconsistent serial latency total")


def check(report, workload, count, size, seed):
    # Warmup can alter cache state even when measured operations match.
    # These single-request workloads must have no extra HTTP attempts.
    if ("reader" in report or report["warmup_s"] or report["ops_rejected_whole_run"]
            or report["client"]["max_in_flight"] != 1 or report["retries"]
            or any(r["requests"] != count or r["http_attempts"] != count or r["retries"]
                   for r in (report["requests"], report["requests_whole_run"]))):
        raise ValueError("unexpected client activity or warmup")
    # Source upload reports are not archived. Check even the unused layout
    # here: aggregate PUT counters cannot identify a different key set.
    expected = dict(size=SIZE, size_max=0, seed=seed, objects=KEYS if workload == "get" else count,
                    concurrency=1, buckets=1, endpoints=1)
    if (report["workload"] != workload or report["layout"] != "sequential" or report["dist"] != "uniform"
            or any(type(report.get(k)) is not int or report[k] != v for k, v in expected.items())):
        raise ValueError("client settings or verification mismatch")
    op = report["ops"][workload]
    if (report["total_ops"] != count or report["total_errors"] or report["integrity_violations"]
            or report["ops_rejected"] or report["ops_cancelled"] or report["client"]["client_saturated"]
            or report["unverified"] or op["bytes"] != count * size):
        raise ValueError("incomplete, retried or client-limited run")
    if (op["missing"] or op["ops"] != count or op["errors"] or op["mismatches"]
            or not 0 < report["measured_s"] < math.inf
            or not math.isclose(op["mib_per_s"], count * size / MIB / report["measured_s"])):
        raise ValueError("client settings or verification mismatch")
    check_latency(op, count, report["measured_s"])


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


def check_requests(puts, gets, completed, expected_gets):
    if puts != completed or gets != expected_gets:
        raise ValueError("unexpected GET or PUT request counts")


def source_counts(url, gets=0):
    names = ["arca_gateway_put_in_flight", 'arca_gateway_put_phase_seconds_count{phase="total"}',
             'arca_gateway_put_phase_seconds_count{phase="shard_write"}',
             'arca_gateway_put_phase_seconds_count{phase="commit"}',
             replay.GET["cache"], replay.GET["durable"], replay.GET["streamed"], replay.GET["rejected"]]
    def request(op, status):
        return f'arca_gateway_s3_requests_total{{op="{op}Object",status="{status}xx"}}'

    # Only observed operation/status pairs are exported. Both gateways
    # have completed PUTs, so that series must always exist.
    put, get = request("Put", 2), request("Get", 2)
    failures = {request(op, status) for op in ("Put", "Get") for status in (3, 4, 5)}
    raw = replay.scrape(url, [*names, put], optional=failures | {get})
    check_requests(raw[put], raw.get(get, 0), raw[names[1]], gets)
    if any(raw.get(k, 0) for k in failures):
        raise ValueError("unexpected GET or PUT request counts or status")
    return [raw[name] for name in names]


def verify_totals(urls, writes=0, durable=0, streamed=0, gets=0):
    """Absolute counts catch traffic between phase snapshots on either gateway."""
    writer, uploader = urls
    return check_totals([source_counts(writer, gets), source_counts(uploader)], writes, durable, streamed)


def check_totals(observed, writes, durable, streamed):
    expected = [[0, KEYS + writes, (KEYS + writes) * (SIZE // (4 * MIB)), KEYS + writes,
                 0, durable, streamed, 0],
                [0, KEYS, KEYS * (SIZE // MIB), KEYS, 0, 0, 0, 0]]
    if observed != expected:
        raise ValueError("expected idle gateways with only scheduled source and trial traffic")
    return [counts[2] for counts in expected]


def verify_setup(urls):
    """Fresh gateways only: check both uploads, including the unused layout."""
    for i in range(3):
        if i:
            time.sleep(1)
        placements = verify_totals(urls)
    return {"placements": placements, "idle_samples": 3}


def traces(seed, reads, chunk):
    rows = ranges(seed, reads)
    yield "full", "".join(f"{i % KEYS}\n" for i in range(128)), 128, SIZE, 128 * SIZE
    yield "range", "".join(f"{k} {off} {n}\n" for k, off, n in rows), reads, SAMPLE, assembled(rows, chunk)


def layout_and_seed(index):
    if index in REPEATS:
        return 4 * MIB, 1 + (index - REPEATS.start) // 2
    return ORDER[index] * MIB, 1 + index // 2


def trial(args):
    args.node, args.controller = [], None
    chunk, seed = layout_and_seed(args.index)
    fixed = args.source_endpoint is not None
    writes, reads = (FIXED_WRITES, FIXED_READS) if fixed else (WRITES, READS)
    common = [args.arcabench, "--endpoint", args.endpoint]
    data, control, paired = (f"{args.prefix}-{name}" for name in ("data", "control", "paired"))
    sources = [data, f"{args.prefix}-small"] if args.source_metrics else [data]
    for prefix in (*sources, control, paired):
        subprocess.run(common + ["--bucket-prefix", prefix, "--workload", "create-buckets"],
                       stdout=subprocess.DEVNULL, timeout=30, check=True)
    options = ["--concurrency", "1", "--size", str(SIZE), "--seed", str(seed)]

    def put(prefix, count, endpoint):
        cmd = [args.arcabench, "--endpoint", endpoint, *options, "--bucket-prefix", prefix,
               "--workload", "put", "--objects", str(count)]
        report = replay.run_client(cmd, 120)[2]
        check(report, "put", count, SIZE, seed)
        return report

    result = dict(index=args.index, chunk_bytes=chunk, seed=seed)
    if args.source_metrics:
        put(sources[0], KEYS, args.endpoint)
        put(sources[1], KEYS, args.source_endpoint)
        urls = (args.metrics, args.source_metrics)
        result["equal_setup"] = verify_setup(urls)
        data = sources[0] if chunk == 4 * MIB else sources[1]
    else:
        put(data, KEYS, args.source_endpoint if fixed else args.endpoint)
    if fixed:
        baseline = put_snapshot(args.metrics)
    result["control"] = put(control, writes, args.endpoint)
    if fixed:
        result["control_phases"] = put_delta(baseline, put_snapshot(args.metrics))
    if args.source_metrics:
        verify_totals(urls, writes)
    durable = streamed = gets = 0
    for name, text, count, size, expected in traces(seed, reads, chunk):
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
        check(report, "get", count, size, seed)
        delta = replay.delta(before, after, count * size)
        if (report.get("trace_requests") != count
                or delta["cache"] or delta["rejected"] or delta["durable"] != expected):
            raise ValueError("check trace, tier isolation and chunk geometry")
        if checkpoint:
            check(checkpoint["arcabench"], "put", writes, SIZE, seed)
            if fixed:
                result["paired_phases"] = put_delta(baseline, put_snapshot(args.metrics))
            if checkpoint["client_overlap_s"] < 0.95 * checkpoint["arcabench"]["measured_s"]:
                raise ValueError(f"range client overlap {checkpoint['client_overlap_s']:.3f}s "
                                 f"too short for {checkpoint['arcabench']['measured_s']:.3f}s of PUTs")
        if args.source_metrics:
            durable += expected
            streamed += count * size
            gets += count
            verify_totals(urls, writes * (2 if checkpoint else 1), durable, streamed, gets)
        result[name] = dict(sha256=digest(text), delta=delta, get=report, checkpoint=checkpoint)
    return result


def validate_evidence(row):
    """Check saved summaries against the schedule, not just against their partner."""
    fixed = "paired_phases" in row
    writes, reads = (FIXED_WRITES, FIXED_READS) if fixed else (WRITES, READS)
    if "equal_setup" in row and (not fixed or row["equal_setup"] != {"idle_samples": 3, "placements": [32, 128]}):
        raise ValueError("invalid equal source setup")
    if fixed != ("control_phases" in row):
        raise ValueError("incomplete writer phases")
    if fixed:
        for phases in (row["control_phases"], row["paired_phases"]):
            for p in PHASES:
                v = phases[p]
                if (type(v["count"]) is not int or type(v["over_50ms"]) is not int
                        or not 0 <= v["over_50ms"] <= v["count"] or not 0 <= v["seconds"] < math.inf
                        or v["seconds"] + 1e-9 < 0.05 * v["over_50ms"]
                        or v["count"] <= 0 or (p != "append" and v["count"] != writes * (2 if p == "shard_write" else 1))):
                    raise ValueError("invalid writer phase evidence")

    cp = row["range"]["checkpoint"]
    check(row["control"], "put", writes, SIZE, row["seed"])
    check(cp["arcabench"], "put", writes, SIZE, row["seed"])
    if cp["first"] != 0 or row["full"]["checkpoint"] is not None:
        raise ValueError("unexpected checkpoint schedule")
    if not 0.95 * cp["arcabench"]["measured_s"] <= cp["client_overlap_s"] < math.inf:
        raise ValueError("insufficient client overlap")
    for name, text, count, size, expected in traces(row["seed"], reads, row["chunk_bytes"]):
        phase = row[name]
        check(phase["get"], "get", count, size, row["seed"])
        delta = phase["delta"]
        if (phase["sha256"] != digest(text) or phase["get"]["trace_requests"] != count
                or delta["streamed"] != count * size or delta["durable"] != expected
                or delta["cache"] or delta["rejected"]):
            raise ValueError("trace or geometry mismatch")


def metrics(row):
    validate_evidence(row)
    r = row["range"]
    return dict(amplification=r["delta"]["durable"] / r["delta"]["streamed"],
                full_mib_s=row["full"]["get"]["ops"]["get"]["mib_per_s"],
                control_p99_ms=row["control"]["ops"]["put"]["lat_ms_p99"],
                paired_p99_ms=r["checkpoint"]["arcabench"]["ops"]["put"]["lat_ms_p99"],
                range_p99_ms=r["get"]["ops"]["get"]["lat_ms_p99"])


def measurements_for(rows, indices):
    if len(rows) != len(ORDER):
        raise ValueError("need all six trials in schedule order")
    if len({"paired_phases" in row for row in rows}) != 1:
        raise ValueError("cannot mix fixed and variable writer trials")
    if any(row.get("equal_setup") != rows[0].get("equal_setup") for row in rows):
        raise ValueError("cannot mix different source setups")
    for i, (row, index) in enumerate(zip(rows, indices, strict=True)):
        if (row["index"], row["chunk_bytes"], row["seed"]) != (index, *layout_and_seed(index)):
            raise ValueError("wrong trial order or settings")
        if i % 2 and any(row[k]["sha256"] != rows[i - 1][k]["sha256"] for k in ("full", "range")):
            raise ValueError("trace mismatch")
    measurements = [metrics(r) for r in rows]
    if any(not 0 < v < math.inf for measurement in measurements for v in measurement.values()):
        raise ValueError("invalid comparison metric")
    return measurements


def equal_measurements(rows):
    if any(not row.get("equal_setup") for row in rows):
        raise ValueError("diagnostic requires equal source setup")
    return measurements_for(rows, REPEATS if rows and rows[0]["index"] in REPEATS else range(len(ORDER)))


def order_ratios(rows):
    """Second / first in scheduled order, without sorting by layout or latency."""
    measurements = equal_measurements(rows)
    return [{key: second[key] / first[key] for key in first}
            for first, second in zip(measurements[::2], measurements[1::2], strict=True)]


def control_spread(rows):
    """Pre-GET negative control. Keep trial order, independent of the future read arm."""
    equal_measurements(rows)

    def control(row):
        phases = row["control_phases"]
        return dict(elapsed_s=row["control"]["measured_s"],
                    p99_ms=row["control"]["ops"]["put"]["lat_ms_p99"],
                    **{f"{p}_mean_ms": 1000 * phases[p]["seconds"] / phases[p]["count"] for p in PHASES})

    pairs = []
    for left, right in zip(rows[::2], rows[1::2], strict=True):
        a, b = control(left), control(right)
        if any(min(a[k], b[k]) <= 0 for k in a):
            raise ValueError("cannot compute spread from zero control timings")
        pairs.append({k: max(a[k], b[k]) / min(a[k], b[k]) for k in a})
    return pairs


def repeatability(rows):
    """Within-pair spread is direction-free: opposite drifts must not cancel."""
    if any(not row.get("equal_setup") for row in rows):
        raise ValueError("repeatability requires equal source setup")
    measurements = measurements_for(rows, REPEATS)
    return {k: [max(a[k], b[k]) / min(a[k], b[k])
                for a, b in zip(measurements[::2], measurements[1::2], strict=True)]
            for k in measurements[0]}


def summarize(rows):
    measurements = measurements_for(rows, range(len(ORDER)))
    ratios = []
    for i in range(0, len(rows), 2):
        a, b = sorted(range(i, i + 2), key=lambda j: -ORDER[j])
        ratios.append({k: measurements[b][k] / v for k, v in measurements[a].items()})
    median = {k: statistics.median(pair[k] for pair in ratios) for k in ratios[0]}
    limits = dict(amplification=median["amplification"] <= 0.5, full=median["full_mib_s"] >= 0.95,
                  control=median["control_p99_ms"] <= 1.05, paired=median["paired_p99_ms"] <= 1.05)
    return dict(trials=measurements, candidate_over_baseline=ratios, median_ratio=median, limits_met=limits)


def crossover_plan():
    """Offline only: each seed gets both orders on separate fresh clusters."""
    for seed in (1, 2, 3):
        for order in ((4, 1), (1, 4)):
            prefix = f"cross-{seed}-{order[0]}first"
            sources = {n: f"{prefix}-data{n}" for n in (4, 1)}
            for position, layout in enumerate(order, 1):
                writes = f"{prefix}-p{position}"
                phases = list(traces(seed, FIXED_READS, layout * MIB))
                yield dict(cluster=prefix, seed=seed, position=position, layout=layout,
                           source=sources[layout], control=f"{writes}-control", paired=f"{writes}-paired",
                           hashes=tuple(digest(text) for _, text, *_ in phases),
                           assembled=sum(p[-1] for p in phases),
                           streamed=sum(count * size for _, _, count, size, _ in phases),
                           written=(2 * KEYS + position * 2 * FIXED_WRITES) * SIZE)


def rehearse_crossover(rows):
    """Replay saved deltas against planned cumulative counters, never timings."""
    if any(not row.get("equal_setup") for row in rows):
        raise ValueError("crossover rehearsal requires equal source setup")
    measurements_for(rows, range(len(ORDER)))
    archived = {(r["seed"], r["chunk_bytes"] // MIB): r for r in rows}
    finals = {}
    for period in crossover_plan():
        row = archived[period["seed"], period["layout"]]
        if period["position"] == 1:
            large, small = row["equal_setup"]["placements"]
            writer = [0, KEYS, large, KEYS, 0, 0, 0, 0]
            uploader = [0, KEYS, small, KEYS, 0, 0, 0, 0]
            writes = durable = streamed = gets = 0
            attempts = {"put": KEYS, "get": 0}
        phases = {name: (count, count * size, expected) for name, _, count, size, expected
                  in traces(period["seed"], FIXED_READS, period["layout"] * MIB)}
        for step in ("control", "full", "range"):
            if step != "full":
                client = row["control"] if step == "control" else row["range"]["checkpoint"]["arcabench"]
                attempts["put"] += client["requests_whole_run"]["http_attempts"]
                put = row["control_phases" if step == "control" else "paired_phases"]
                for i, phase in enumerate(("total", "shard_write", "commit"), 1):
                    writer[i] += put[phase]["count"]
                writes += FIXED_WRITES
            if step != "control":
                attempts["get"] += row[step]["get"]["requests_whole_run"]["http_attempts"]
                for i, key in enumerate(("cache", "durable", "streamed", "rejected"), 4):
                    writer[i] += row[step]["delta"][key]
                count, payload, assembled_bytes = phases[step]
                gets += count
                streamed += payload
                durable += assembled_bytes
            check_requests(attempts["put"], attempts["get"], writer[1], gets)
            check_totals([writer, uploader], writes, durable, streamed)
        if period["position"] == 2:
            finals[period["cluster"]] = tuple(writer)
    return finals


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(required=True, dest="command")
    run = sub.add_parser("trial")
    run.add_argument("--arcabench", default="target/release/arcabench")
    run.add_argument("--endpoint", required=True)
    run.add_argument("--source-endpoint", help="fixed 4 MiB writer protocol: upload sources via this second gateway")
    run.add_argument("--source-metrics", help="enable equal setup: second gateway metrics (1 MiB uploads)")
    run.add_argument("--metrics", required=True)
    run.add_argument("--prefix", required=True, help="fresh disposable bucket prefix")
    run.add_argument("--index", type=int, choices=range(REPEATS.stop), required=True,
                     help="0–5: A/B; 6–11: identical 4 MiB A/A controls with equal setup")
    sub.add_parser("compare").add_argument("files", nargs=len(ORDER), type=Path)
    sub.add_parser("repeatability").add_argument("files", nargs=len(REPEATS), type=Path)
    sub.add_parser("control-spread", help="offline pre-GET variation for equal-source A/B or A/A").add_argument(
        "files", nargs=len(ORDER), type=Path)
    sub.add_parser("order-ratios", help="offline second/first ratios for equal-source A/B or A/A").add_argument(
        "files", nargs=len(ORDER), type=Path)
    sub.add_parser("crossover-plan", help="offline only: show balanced read order and logical byte budgets")
    sub.add_parser("crossover-rehearsal", help="simulate cumulative counters from equal-source A/B deltas").add_argument(
        "files", nargs=len(ORDER), type=Path)
    args = parser.parse_args()
    if args.command == "crossover-plan":
        print("Offline plan only. Upload data4 then data1 once per cluster; use a 4 MiB writer.")
        for p in crossover_plan():
            print(f'{p["cluster"]} period {p["position"]} seed={p["seed"]} source={p["source"]} '
                  f'control={p["control"]} paired={p["paired"]} cumulative_put_bytes={p["written"]} '
                  f'get_bytes={p["streamed"]} assembled_bytes={p["assembled"]} '
                  f'full_sha256={p["hashes"][0]} range_sha256={p["hashes"][1]}')
    elif hasattr(args, "files"):
        rows = [json.loads(p.read_text()) for p in args.files]
        if args.command == "crossover-rehearsal":
            finals = rehearse_crossover(rows)
            print("Simulated final writer counters only; no crossover timings.")
            for cluster, counts in finals.items():
                print(f"{cluster}: puts={counts[1]} placements={counts[2]} durable={counts[5]} streamed={counts[6]}")
        elif args.command == "order-ratios":
            print("Second / first in scheduled order (diagnostic only)")
            for left, right, ratios in zip(rows[::2], rows[1::2], order_ratios(rows), strict=True):
                print(f'{left["index"]}->{right["index"]} '
                      f'{left["chunk_bytes"] // MIB}->{right["chunk_bytes"] // MIB} MiB: '
                      + " ".join(f"{k}={v:.4f}" for k, v in ratios.items()))
        elif args.command == "control-spread":
            print("Before any GET: larger / smaller within each pair (diagnostic only)")
            for left, right, ratios in zip(rows[::2], rows[1::2], control_spread(rows), strict=True):
                print(f'{left["index"]}/{right["index"]}: ' + " ".join(f"{k}={v:.4f}" for k, v in ratios.items()))
        elif args.command == "repeatability":
            spreads = repeatability(rows)
            print("4 MiB A/A: larger / smaller within each pair (diagnostic only)")
            for metric, values in spreads.items():
                print(f"{metric}: {values} median={statistics.median(values):.4f}")
        else:
            print(json.dumps(summarize(rows), indent=2))
    else:
        if args.index in REPEATS and not args.source_metrics:
            parser.error("A/A controls require equal source setup")
        if args.source_metrics is not None and (not args.source_metrics or not args.source_endpoint
                                                or args.source_endpoint == args.endpoint
                                                or args.source_metrics == args.metrics):
            parser.error("equal setup needs two distinct gateways and metrics URLs")
        print(json.dumps(trial(args), sort_keys=True))


if __name__ == "__main__":
    main()
