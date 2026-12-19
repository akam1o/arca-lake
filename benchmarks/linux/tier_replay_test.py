"""Offline tests for trace generation and counter isolation."""

import hashlib
import importlib.util
import io
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("tier_replay", Path(__file__).with_name("tier_replay.py"))
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)
spec = importlib.util.spec_from_file_location("tier_compare", Path(__file__).with_name("tier_compare.py"))
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)
spec = importlib.util.spec_from_file_location("reader_pairs", Path(__file__).with_name("reader_pairs.py"))
pairs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pairs)


def attempts(count):
    counters = dict(requests=count, http_attempts=count, retries=0)
    return dict(warmup_s=0, retries=0, ops_rejected_whole_run=0,
                requests=counters, requests_whole_run=counters.copy())


class Replay(unittest.TestCase):
    def test_uncomparable_trace_stops_before_running_checkpoint_or_get(self):
        command = ["tier_replay.py", "--endpoint", "test", "--metrics", "test", "--mode", "single",
                   "--trace", "ranges", "--checkpoint-prefix", "writer"]
        for objects, seed, valid in ((2, 0, True), (1_000_000, 2**64 - 1, True),
                                     (1_000_001, 1, False), (2, -1, False), (2, 2**64, False)):
            argv = command + ["--objects", str(objects), "--seed", str(seed)]
            with (self.subTest(objects=objects, seed=seed), patch("sys.argv", argv),
                  patch("sys.stderr", new_callable=io.StringIO), patch.object(replay, "replay") as run):
                if valid:
                    replay.main()
                    run.assert_called_once()
                else:
                    with self.assertRaises(SystemExit) as error:
                        replay.main()
                    self.assertEqual(error.exception.code, 2)
                    run.assert_not_called()

    def test_pair_batch_size_is_checked_against_the_client(self):
        args = SimpleNamespace(batch_reads=64, arcabench="client", endpoint="test", bucket_prefix="bench")
        reader = dict(batch_reads=64, batches=16, waits=15, positive_waits=15,
                      first_batch_us=200, wait_total_us=150, wait_max_us=10, wait_p99_ms=0.01)
        report = dict(total_ops=1023, trace_requests=1023, measured_s=1, total_errors=0, unverified=0,
                      integrity_violations=0, ops_rejected=0, ops_cancelled=0,
                      ops={"get": dict(ops=1023, missing=0, errors=0, mismatches=0)}, reader=reader)
        with patch.object(pairs.subprocess, "check_output", return_value=json.dumps(report)) as run:
            pairs.run(args, "trace", True)
            self.assertEqual(run.call_args.args[0][-2:], ["--batch-reads", "64"])
            args.batch_reads = 4
            with self.assertRaisesRegex(ValueError, "configuration"):
                pairs.run(args, "trace", True)

    def test_reader_pairs_preserve_ratio_direction_and_reject_retried_controls(self):
        order = []
        get = dict(ops=1023, bytes=1023 * 65536, missing=0, errors=0, mismatches=0,
                   lat_ms_p99=1, mib_per_s=1023 / 16)
        plain = dict(trace_requests=1023, total_ops=1023, measured_s=1, ops={"get": get},
                     workload="get", objects=33, size=262144, concurrency=4, seed=1,
                     total_errors=0, integrity_violations=0, unverified=0, ops_cancelled=0,
                     ops_rejected=0, **attempts(1023))

        def client(args, path, timed):
            order.append(timed)
            if not timed:
                return plain
            return plain | dict(measured_s=2, ops={"get": dict(get, mib_per_s=1023 / 32)},
                                reader=dict(first_batch_us=10, wait_total_us=30, wait_p99_ms=0.01))

        with tempfile.TemporaryDirectory() as tmp, patch.object(pairs, "run", side_effect=client):
            trace = Path(tmp) / "trace"
            lines = pairs.pairs(None, trace, 65536)
            self.assertEqual(order, [False, True, True, False] * 3)
            self.assertTrue(lines[1].endswith("median=2"))
            self.assertEqual(len(trace.read_text().splitlines()), 1023)
            for change in (dict(objects=34), dict(size=131072), dict(seed=True), dict(seed=2),
                           dict(concurrency=8), dict(workload="put")):
                with self.subTest(change=change), patch.dict(plain, change), self.assertRaises(ValueError):
                    pairs.pairs(None, trace, 65536)
            for change in (dict(mib_per_s=1023 / 32), dict(lat_ms_p99=float("nan")), dict(bytes=1023)):
                with self.subTest(change=change), patch.dict(get, change), self.assertRaises(ValueError):
                    pairs.pairs(None, trace, 65536)
            with patch.dict(plain["requests_whole_run"], http_attempts=1024), self.assertRaises(ValueError):
                pairs.pairs(None, trace, 65536)
            plain["retries"] = 1
            with self.assertRaisesRegex(ValueError, "retried"):
                pairs.pairs(None, trace, 65536)

    def test_reader_evidence_fits_verified_measurement_window(self):
        reader = dict(batch_reads=2, batches=3, waits=2, positive_waits=1,
                      first_batch_us=130, wait_total_us=70, wait_max_us=70, wait_p99_ms=0.07)
        report = dict(total_ops=5, trace_requests=5, measured_s=0.0002, total_errors=0, unverified=0,
                      integrity_violations=0, ops_rejected=0, ops_cancelled=0,
                      ops={"get": dict(ops=5, missing=0, errors=0, mismatches=0)}, reader=reader)
        compare.validate_reader(report)
        for change in (dict(first_batch_us=140), dict(batches=2), dict(positive_waits=2),
                       dict(wait_max_us=69), dict(wait_p99_ms=None), dict(wait_p99_ms=float("nan")),
                       dict(wait_total_us=-1), dict(wait_p99_ms=0)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare.validate_reader(report | {"reader": reader | change})
        with self.assertRaisesRegex(ValueError, "incomplete"):
            compare.validate_reader(report | {"unverified": 1})
        with self.assertRaisesRegex(ValueError, "invalid reader counters"):
            compare.validate_reader(report | {"reader": None})
        single = dict(batch_reads=8, batches=1, waits=0, positive_waits=0,
                      first_batch_us=200, wait_total_us=0, wait_max_us=0, wait_p99_ms=None)
        compare.validate_reader(report | {"reader": single})
        trials = [[dict(trace="shards", phase=phase, mode=mode, trace_sha256="same", idle_s=0,
                        get_bytes={"streamed": 160}, arcabench=report | dict(seed=1, size=32, objects=5,
                        concurrency=1, reader=single if phase == "first" else reader))
                   for phase in ("first", "repeat")] for mode in ("single", "cache", "migration")]
        with self.assertRaisesRegex(ValueError, "different batch sizes"):
            list(compare.compare(trials))

    def test_reader_p99_rank_constrains_the_wait_total(self):
        def check(waits, positive, total, p99):
            count = waits + 1
            reader = dict(batch_reads=1, batches=count, waits=waits, positive_waits=positive,
                          first_batch_us=10, wait_total_us=total, wait_max_us=500, wait_p99_ms=p99)
            compare.validate_reader(dict(total_ops=count, trace_requests=count, measured_s=1,
                                         total_errors=0, unverified=0, integrity_violations=0,
                                         ops_rejected=0, ops_cancelled=0, reader=reader,
                                         ops={"get": dict(ops=count, missing=0, errors=0, mismatches=0)}))

        check(99, 1, 500, 0.5)
        check(100, 1, 500, 0)
        # 97 zero waits, 1 µs, 100 µs, 500 µs; p99 is a bucket edge.
        edge = 1.02 ** 233 / 1000
        check(100, 3, 601, edge)
        check(100, 3, 700, edge)
        check(200, 3, 1100, edge)
        # 492 and 500 us share a bucket capped at 500; 491 does not.
        check(100, 2, 992, 0.5)
        check(100, 2, 501, 0.00102)
        for args in ((99, 1, 500, 0.49), (100, 3, 599, edge),
                     (100, 2, 991, 0.5), (100, 2, 600, 0.1),
                     (100, 3, 703, edge), (200, 3, 690, edge), (100, 2, 501, 0.0005)):
            with self.subTest(args=args), self.assertRaisesRegex(ValueError, "reader p99"):
                check(*args)

    def test_live_replay_rejects_invalid_reader_before_printing_phase(self):
        args = SimpleNamespace(trace="shards", mode="single", objects=2, size=32, seed=1, concurrency=2,
                               batch_reads=1, arcabench="client", endpoint="test", bucket_prefix="bench",
                               settle_secs=0, node=[], checkpoint_prefix=None)
        reader = dict(batch_reads=1, batches=2, waits=1, positive_waits=1,
                      first_batch_us=100, wait_total_us=50, wait_max_us=50, wait_p99_ms=0.05)
        get = dict(ops=2, bytes=64, missing=0, errors=0, mismatches=0, lat_ms_p99=0.1,
                   mib_per_s=64 / 1048576 / 0.0002)
        report = dict(workload="get", objects=2, size=32, seed=1, concurrency=2, **attempts(2),
                      total_ops=2, trace_requests=2, measured_s=0.0002, total_errors=0, unverified=0,
                      integrity_violations=0, ops_rejected=0, ops_cancelled=0, ops={"get": get}, reader=reader)
        before = dict(cache=0, durable=0, streamed=0, rejected=0)
        after = before | dict(durable=64, streamed=64)
        with tempfile.TemporaryDirectory() as tmp:
            for change in ({}, dict(reader=reader | dict(first_batch_us=190)), dict(unverified=1),
                           dict(ops={"get": get | dict(mismatches=1)}), dict(ops={"get": get | dict(ops=1)}),
                           dict(reader=None), dict(ops_cancelled=1), dict(warmup_s=1),
                           dict(requests_whole_run=dict(requests=2, http_attempts=3, retries=1))):
                with (self.subTest(change=change), patch("sys.stdout", new_callable=io.StringIO) as out,
                      patch.object(replay, "snapshot", side_effect=[(before, None), (after, None),
                                   (after, None), ({k: 2 * v for k, v in after.items()}, None)]),
                      patch.object(replay, "run_phase", return_value=(report | change, None))):
                    if change:
                        with self.assertRaises(ValueError):
                            replay.replay(args, Path(tmp) / "trace")
                        self.assertEqual(out.getvalue(), "")
                    else:
                        replay.replay(args, Path(tmp) / "trace")
                        rows = [json.loads(line) for line in out.getvalue().splitlines()]
                        self.assertEqual([r["arcabench"]["reader"] for r in rows], [reader, reader])

    def test_untimed_replay_checks_get_evidence_before_printing(self):
        path = Path(__file__).parent / "results" / "t2-smoke" / "single-ranges.jsonl"
        row = json.loads(path.read_text().splitlines()[0])
        report = row["arcabench"]
        args = SimpleNamespace(trace="ranges", mode="single", objects=report["objects"], size=report["size"],
                               sample=row["get_bytes"]["streamed"] // report["total_ops"],
                               seed=report["seed"], concurrency=report["concurrency"], batch_reads=None,
                               arcabench="client", endpoint="test", bucket_prefix="bench", settle_secs=0,
                               node=[], checkpoint_prefix=None)
        before = dict(cache=0, durable=0, streamed=0, rejected=0)
        after = before | row["get_bytes"]
        get = report["ops"]["get"]
        with tempfile.TemporaryDirectory() as tmp:
            for target, change in ((report, {}), (report, dict(unverified=1)), (report, dict(seed=999)),
                                   (report, dict(ops_rejected=1)), (get, dict(mismatches=1)),
                                   (get, dict(mib_per_s=0)), (get, dict(bytes=1))):
                with (self.subTest(change=change), patch.dict(target, change),
                      patch("sys.stdout", new_callable=io.StringIO) as out,
                      patch.object(replay, "snapshot", side_effect=[(before, None), (after, None),
                                   (after, None), ({k: 2 * v for k, v in after.items()}, None)]),
                      patch.object(replay, "run_phase", return_value=(report, None))):
                    if change:
                        with self.assertRaises(ValueError):
                            replay.replay(args, Path(tmp) / "trace")
                        self.assertEqual(out.getvalue(), "")
                    else:
                        replay.replay(args, Path(tmp) / "trace")
                        self.assertEqual(len(out.getvalue().splitlines()), 2)

    def test_gap_traffic_stops_the_next_client_but_background_work_can_continue(self):
        path = Path(__file__).parent / "results" / "t2-smoke" / "single-shards.jsonl"
        row = json.loads(path.read_text().splitlines()[0])
        get = row["arcabench"]
        args = SimpleNamespace(trace="shards", objects=get["objects"], size=get["size"],
                               seed=get["seed"], concurrency=get["concurrency"], batch_reads=None,
                               arcabench="client", endpoint="test", bucket_prefix="bench", settle_secs=0,
                               node=["node"], checkpoint_prefix=None)
        start = dict(cache=0, durable=0, streamed=0, rejected=1, migration_0=0)
        end = start | row["get_bytes"]
        for mode, key, diff, allowed in (("single", "streamed", 1, False), ("cache", "cache", 1, False),
                                         ("migration", "durable", 1, False), ("single", "durable", -1, False),
                                         ("single", "migration_0", 1, False), ("migration", "migration_0", 1, True),
                                         ("cache", "rejected", 1, True), ("cache", "rejected", -1, False)):
            args.mode = mode
            second = end | {key: end[key] + diff}
            final = {k: second[k] + end[k] - start[k] for k in end}
            with (self.subTest(mode=mode, key=key, diff=diff), tempfile.TemporaryDirectory() as tmp,
                  patch("sys.stdout", new_callable=io.StringIO) as out,
                  patch.object(replay, "snapshot", side_effect=[(s, None) for s in (start, end, second, final)]),
                  patch.object(replay, "run_phase", return_value=(get, None)) as run):
                if allowed:
                    replay.replay(args, Path(tmp) / "trace")
                    repeat = json.loads(out.getvalue().splitlines()[1])
                    self.assertEqual(repeat["migration_payload_bytes"], 0)
                    self.assertEqual(repeat["cache_admissions_rejected"], 0)
                else:
                    with self.assertRaisesRegex(ValueError, "between phases"):
                        replay.replay(args, Path(tmp) / "trace")
                    self.assertEqual(run.call_count, 1)

    def test_single_replay_stops_before_emitting_cache_hits(self):
        path = Path(__file__).parent / "results" / "t2-smoke" / "cache-shards.jsonl"
        row = json.loads(path.read_text().splitlines()[1])
        get = row["arcabench"]
        args = SimpleNamespace(trace="shards", mode="single", objects=get["objects"], size=get["size"],
                               seed=get["seed"], concurrency=get["concurrency"], batch_reads=None,
                               arcabench="client", endpoint="test", bucket_prefix="bench", settle_secs=0,
                               node=[], checkpoint_prefix=None)
        before = dict(cache=0, durable=0, streamed=0, rejected=0)
        with (tempfile.TemporaryDirectory() as tmp, patch("sys.stdout", new_callable=io.StringIO) as out,
              patch.object(replay, "snapshot", side_effect=[(before, None), (before | row["get_bytes"], None)]),
              patch.object(replay, "run_phase", return_value=(get, None))):
            with self.assertRaisesRegex(ValueError, "unexpected cache"):
                replay.replay(args, Path(tmp) / "trace")
            self.assertEqual(out.getvalue(), "")

    def test_checkpoint_only_replay_checks_writer_before_printing(self):
        path = Path(__file__).parent / "results" / "t2-smoke" / "single-shardsput.jsonl"
        row = json.loads(path.read_text().splitlines()[0])
        get, cp = row["arcabench"], row["checkpoint"]
        args = SimpleNamespace(trace="shards", mode="single", objects=get["objects"], size=get["size"],
                               seed=get["seed"], concurrency=get["concurrency"], batch_reads=None,
                               arcabench="client", endpoint="test", bucket_prefix="bench", settle_secs=0,
                               node=[], checkpoint_prefix="writer", checkpoint_objects=cp["arcabench"]["objects"])
        cp["arcabench"]["ops_cancelled"] = 1
        with (tempfile.TemporaryDirectory() as tmp, patch("sys.stdout", new_callable=io.StringIO) as out,
              patch.object(replay, "snapshot", return_value=({}, None)),
              patch.object(replay, "run_phase", return_value=(get, cp))):
            with self.assertRaisesRegex(ValueError, "incomplete checkpoint"):
                replay.replay(args, Path(tmp) / "trace")
            self.assertEqual(out.getvalue(), "")

    def test_archives_without_reader_measurements_are_still_comparable(self):
        root = Path(__file__).parent / "results" / "t2-smoke"
        for suffix in ("ranges", "rangesput", "shards", "shardsput"):
            trials = [[json.loads(line) for line in (root / f"{mode}-{suffix}.jsonl").read_text().splitlines()]
                      for mode in ("single", "cache", "migration")]
            self.assertEqual(len(list(compare.compare(trials))), 6)

    def test_mode_isolation_preserves_optional_metrics_and_detects_mislabeled_runs(self):
        root = Path(__file__).parent / "results" / "t2-smoke"
        trials = [[json.loads(line) for line in (root / f"{mode}-ranges.jsonl").read_text().splitlines()]
                  for mode in ("single", "cache", "migration")]
        single, cache, migration = (rows[1] for rows in trials)
        # Omitted instruments differ from a sampled zero; background
        # eviction can reduce occupancy even while serving cache hits.
        for row in (single, cache):
            with patch.dict(row, cache_usage_before_bytes=None, cache_usage_after_bytes=None,
                            migration_payload_bytes=None):
                self.assertEqual(len(list(compare.compare(trials))), 6)
        with patch.dict(cache, cache_usage_after_bytes=0), patch.dict(migration, migration_payload_bytes=0):
            self.assertEqual(len(list(compare.compare(trials))), 6)
        for row, change in ((single, dict(cache_usage_before_bytes=1)),
                            (single, dict(migration_payload_bytes=1)),
                            (migration, dict(cache_admissions_rejected=1)),
                            (migration, dict(migration_payload_bytes=None)),
                            (cache, dict(migration_payload_bytes=1)),
                            (cache, dict(cache_usage_after_bytes=None)),
                            (cache, dict(cache_admissions_rejected=-1)),
                            (migration, dict(migration_payload_bytes=True))):
            with self.subTest(change=change), patch.dict(row, change), self.assertRaises(ValueError):
                list(compare.compare(trials))
        # Preserve total assembled bytes so byte accounting alone passes.
        for row in (single, migration):
            counters = row["get_bytes"]
            with patch.dict(counters, cache=1, durable=counters["durable"] - 1):
                with self.assertRaisesRegex(ValueError, "unexpected cache"):
                    list(compare.compare(trials))

    def test_extra_http_attempts_in_reader_or_writer_invalidate_comparison(self):
        root = Path(__file__).parent / "results" / "t2-smoke"
        trials = [[json.loads(line) for line in (root / f"{mode}-rangesput.jsonl").read_text().splitlines()]
                  for mode in ("single", "cache", "migration")]
        row = trials[1][1]
        for report in (row["arcabench"], row["checkpoint"]["arcabench"]):
            for change in (dict(warmup_s=1), dict(ops_rejected_whole_run=1), dict(retries=1),
                           dict(requests_whole_run=None)):
                with self.subTest(change=change), patch.dict(report, change), self.assertRaises(ValueError):
                    list(compare.compare(trials))
            for period in ("requests", "requests_whole_run"):
                count = report["total_ops"]
                for change in (dict(requests=count - 1), dict(http_attempts=count + 1), dict(retries=1)):
                    with (self.subTest(period=period, change=change), patch.dict(report[period], change),
                          self.assertRaisesRegex(ValueError, "HTTP attempts")):
                        list(compare.compare(trials))

    def test_matching_checkpoint_errors_across_all_modes_are_not_evidence(self):
        root = Path(__file__).parent / "results" / "t2-smoke"
        for field, value in (("first", 0), ("client_overlap_s", 0), ("client_overlap_s", float("nan")),
                             ("ops_cancelled", 1), ("bytes", 1), ("ops", 3), ("concurrency", 2),
                              ("seed", 99), ("lat_ms_p99", float("inf")), ("lat_ms_p99", 1),
                              ("lat_ms_mean", 0), ("lat_ms_max", 1), ("mib_per_s", 1),
                              ("measured_s", 0), ("size_max", 1), ("layout", "hashed"), ("unverified", 1)):
            trials = [[json.loads(line) for line in (root / f"{mode}-rangesput.jsonl").read_text().splitlines()]
                      for mode in ("single", "cache", "migration")]
            for rows in trials:
                cp = rows[1]["checkpoint"]
                writer = cp["arcabench"]
                target = cp if field in cp else writer["ops"]["put"] if field in writer["ops"]["put"] else writer
                target[field] = value
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "checkpoint"):
                list(compare.compare(trials))
        for rows in trials:
            rows[1]["checkpoint"] = None
        with self.assertRaisesRegex(ValueError, "missing checkpoint"):
            list(compare.compare(trials))

    def test_checkpoint_single_writer_clock_and_nearest_rank_boundary(self):
        path = Path(__file__).parent / "results" / "t2-smoke" / "single-shardsput.jsonl"
        cp = json.loads(path.read_text().splitlines()[0])["checkpoint"]
        writer = cp["arcabench"]
        put = writer["ops"]["put"]
        # Process overlap includes startup and may exceed measured time.
        cp["client_overlap_s"] = 2
        for n in (99, 100):
            writer.update(objects=n, total_ops=n, measured_s=1, **attempts(n))
            put.update(ops=n, bytes=n * writer["size"], mib_per_s=n * writer["size"] / 1048576,
                       lat_ms_mean=10, lat_ms_p99=20, lat_ms_max=20)
            check = (cp, 0, n, writer["size"], writer["seed"])
            compare.validate_checkpoint(*check)
            with patch.dict(put, lat_ms_mean=11), self.assertRaisesRegex(ValueError, "latency"):
                compare.validate_checkpoint(*check)
            with patch.dict(put, lat_ms_p99=15):
                if n == 99:
                    with self.assertRaisesRegex(ValueError, "latency"):
                        compare.validate_checkpoint(*check)
                else:
                    compare.validate_checkpoint(*check)

    def test_phase_counts_and_idle_windows_follow_all_five_workloads(self):
        for objects in (2, 17, 64):
            for trace in ("release", "rollback", "scan", "ranges", "shards"):
                args = SimpleNamespace(objects=objects, trace=trace, size=128, sample=32, seed=1)
                phases = replay.phases(args)
                rows = [dict(trace=trace, phase=name, idle_s=30 if name == "rollback" else 0,
                             trace_sha256=hashlib.sha256("".join(f"{k}\n" for k in keys).encode()).hexdigest(),
                             get_bytes=dict(streamed=len(keys) * (32 if trace == "ranges" else 128)),
                             arcabench=dict(objects=objects, size=128, seed=1, concurrency=4, total_ops=len(keys)))
                        for name, keys in phases]
                with self.subTest(objects=objects, trace=trace):
                    compare.validate_schedule(rows)
                    with patch.dict(rows[0], trace_sha256="0" * 64), self.assertRaises(ValueError):
                        compare.validate_schedule(rows)
                    for target, change in ((rows[-1], dict(idle_s=0 if trace == "rollback" else 1)),
                                           (rows[-1], dict(settle_s=5)),
                                           (rows[-1]["arcabench"], dict(seed=2)),
                                           (rows[-1]["arcabench"], dict(total_ops=0))):
                        with patch.dict(target, change), self.assertRaises(ValueError):
                            compare.validate_schedule(rows)

    def test_matching_modes_cannot_substitute_another_range_schedule(self):
        root = Path(__file__).parent / "results" / "t2-smoke"
        for change in ("hash", "seed", "length", "oversized"):
            trials = [[json.loads(line) for line in (root / f"{mode}-ranges.jsonl").read_text().splitlines()]
                      for mode in ("single", "cache", "migration")]
            for rows in trials:
                for row in rows:
                    if change == "hash":
                        row["trace_sha256"] = "0" * 64
                    elif change == "seed":
                        row["arcabench"]["seed"] += 1
                    elif change == "length":
                        row["get_bytes"]["streamed"] //= 2
                    else:
                        row["arcabench"]["objects"] = 2**63
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "trace hash|replay settings"):
                list(compare.compare(trials))

    def test_matching_modes_cannot_hide_a_changed_repeat_pass(self):
        root = Path(__file__).parent / "results" / "t2-smoke"
        trials = [[json.loads(line) for line in (root / f"{mode}-ranges.jsonl").read_text().splitlines()]
                  for mode in ("single", "cache", "migration")]
        for rows in trials:
            rows[1]["trace_sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "repeat differs"):
            list(compare.compare(trials))
        for rows in trials:
            rows[1]["trace_sha256"] = rows[0]["trace_sha256"]
            rows[1]["get_bytes"]["streamed"] //= 2
        with self.assertRaisesRegex(ValueError, "repeat differs"):
            list(compare.compare(trials))

    def test_archive_requires_independent_get_accounting(self):
        root = Path(__file__).parent / "results" / "t2-smoke"
        trials = [[json.loads(line) for line in (root / f"{mode}-ranges.jsonl").read_text().splitlines()]
                  for mode in ("single", "cache", "migration")]
        row = trials[1][1]
        report = row["arcabench"]
        get = report["ops"]["get"]
        for target, change in ((row, dict(logical_amplification=0)),
                               (row["get_bytes"], dict(cache=-1)),
                               (row["get_bytes"], dict(cache=0, durable=0)),
                               (get, dict(bytes=get["bytes"] - 1)), (get, dict(mib_per_s=0)),
                               (get, dict(mismatches=1)), (report, dict(unverified=1))):
            with self.subTest(change=change), patch.dict(target, change), self.assertRaises(ValueError):
                list(compare.compare(trials))
        with self.assertRaisesRegex(ValueError, "GET client"):
            compare.validate_bytes(row | dict(trace="shards"))

    def test_compare_rejects_partial_or_different_trials(self):
        root = Path(__file__).parent / "results" / "t2-smoke"
        trials = [[json.loads(line) for line in (root / f"{mode}-shards.jsonl").read_text().splitlines()]
                  for mode in ("single", "cache", "migration")]
        report = trials[2][1]["arcabench"]
        self.assertEqual(len(list(compare.compare(trials))), 6)
        for change in (dict(trace_sha256="other"), dict(settle_s=5), dict(arcabench=report | {"size": 48}),
                       dict(checkpoint=dict(first=0, arcabench=report))):
            with self.assertRaisesRegex(ValueError, "different"):
                list(compare.compare(trials[:2] + [[trials[2][0], trials[2][1] | change]]))
        trials[0].pop()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            list(compare.compare(trials))

    def test_checkpoint_distinct_indices_and_overlapping_clients(self):
        args = SimpleNamespace(checkpoint_prefix="ck", checkpoint_objects=4, size=100,
                               arcabench="bench", endpoint="test", seed=1, timeout=5)
        writes = dict(total_ops=4, total_errors=0, integrity_violations=0, ops={"put": {"bytes": 400}})

        def client(cmd, timeout):
            if cmd == ["reader"]:
                return 10, 12, {"get": True}
            self.assertEqual(cmd[cmd.index("--first") + 1], "4")
            self.assertEqual(cmd[cmd.index("--bucket-prefix") + 1], "ck")
            return 11, 13, writes

        with patch.object(replay, "run_client", side_effect=client):
            report, checkpoint = replay.run_phase(args, ["reader"], 1)
            self.assertTrue(report["get"])
            self.assertEqual(checkpoint["client_overlap_s"], 1)
            writes["total_errors"] = 1
            writes["ops"]["put"]["errors_by_class"] = {"timeout": 1}
            with self.assertRaisesRegex(ValueError, "incomplete.*ops=4/4 bytes=400/400 errors=1.*timeout"):
                replay.run_phase(args, ["reader"], 1)
            writes["ops"].clear()
            with self.assertRaisesRegex(ValueError, "incomplete.*bytes=None/400"):
                replay.run_phase(args, ["reader"], 1)
        with patch.object(replay, "run_client", side_effect=lambda cmd, _: (
                (1, 2, {}) if cmd == ["reader"] else (2, 3, writes))):
            with self.assertRaisesRegex(ValueError, "overlap"):
                replay.run_phase(args, ["reader"], 1)

    def test_ranges_repeat_with_all_keys_and_valid_offsets(self):
        args = SimpleNamespace(objects=33, seed=2, size=4096, sample=128, trace="ranges")
        phases = replay.phases(args)
        self.assertEqual(phases, replay.phases(args))
        self.assertEqual(phases[0][1], phases[1][1])
        rows = [tuple(map(int, line.split())) for line in phases[0][1]]
        self.assertEqual(sorted(k for k, _, _ in rows), list(range(args.objects)))
        for _, offset, length in rows:
            self.assertEqual(length, args.sample)
            self.assertTrue(0 <= offset <= args.size - length)

    def test_scan_disjoint_then_revisits_hot_set(self):
        hot, scan, revisit = replay.phases(SimpleNamespace(objects=64, trace="scan"))
        self.assertTrue(set(hot[1]).isdisjoint(scan[1]))
        self.assertEqual(set(revisit[1]), set(hot[1]))
        self.assertEqual(sorted(scan[1] + revisit[1]), list(range(64)))

    def test_reject_reset_other_traffic_or_inconsistent_assembly(self):
        start = dict(cache=100, durable=200, streamed=50, migration_0=100)
        end = dict(cache=110, durable=210, streamed=55, migration_0=150)
        self.assertEqual(replay.delta(start, end, 5)["migration_0"], 50)
        for change in (dict(migration_0=99), dict(streamed=56), dict(cache=100, durable=200)):
            with self.assertRaises(ValueError):
                replay.delta(start, end | change, 5)

    def test_metrics_require_exactly_one_integer_sample(self):
        name = replay.MIGRATION
        for text in ("", f"{name} 1\n{name} 2\n", f"{name} NaN\n"):
            with patch.object(replay.urllib.request, "urlopen", return_value=io.BytesIO(text.encode())):
                with self.assertRaises(ValueError):
                    replay.scrape("fixture", [name])
        raw = f'# TYPE arca_node_written_bytes_total counter\n{name} 123\n'
        with patch.object(replay.urllib.request, "urlopen", return_value=io.BytesIO(raw.encode())):
            self.assertEqual(replay.scrape("fixture", [name]), {name: 123})


if __name__ == "__main__":
    unittest.main()
