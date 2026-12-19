"""Offline checks for the T3 range comparison."""

import importlib.util
import io
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("range_ab", Path(__file__).with_name("range_ab.py"))
ab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ab)


class RangeAB(unittest.TestCase):
    def test_headroom_requires_normal_logs_even_when_every_put_succeeded(self):
        base = Path(__file__).parent / "results" / "t3-drift"
        files = [base / "headroom" / f"drift-{i}.json" for i in range(3)]
        ab.require_normal_admission(files)
        pairs = ab.drift_report([json.loads(f.read_text()) for f in files])
        self.assertAlmostEqual(pairs[2]["second_over_first"]["paired_p99_ms"], 0.4184, places=4)
        normal = (base / "headroom" / "admission-0.txt").read_text()
        pressure = (base / "diagnostic" / "admission.txt").read_text()
        for log in ("", normal, pressure, pressure.splitlines()[-1], "garbage"):
            with patch.object(Path, "read_text", return_value=log), self.assertRaises(ValueError):
                ab.require_normal_admission(files)

    def test_drift_reuses_only_the_large_source_and_preserves_direction(self):
        root = Path(__file__).parent / "results" / "t3-repeat"
        clusters = []
        for i, p in enumerate(ab.crossover_plan(drift=True)):
            if i % 2 == 0:
                clusters.append([])
            row = json.loads((root / f"repeat-{6+i}.json").read_text())
            del row["index"]
            self.assertEqual(p["source"], f'drift-{i // 2 + 1}-data4')
            row.update(cluster=p["cluster"], position=p["position"], source=p["source"],
                       control_prefix=p["control"], paired_prefix=p["paired"])
            clusters[-1].append(row)
        drift = ab.drift_report(clusters)
        self.assertAlmostEqual(drift[0]["second_over_first"]["paired_p99_ms"], 2.0399, places=4)
        self.assertAlmostEqual(drift[2]["second_over_first"]["control_p99_ms"], 0.7002, places=4)
        self.assertEqual(len(drift[0]["mean_ms"]["control_phases"]), 2)
        with patch.dict(clusters[1][1], source="drift-2-data1"), self.assertRaises(ValueError):
            ab.drift_report(clusters)
        with self.assertRaises(ValueError):
            ab.crossover_summary(clusters * 2)

    def test_archived_crossover_exposes_opposite_writer_effects_by_order(self):
        root = Path(__file__).parent / "results" / "t3-cross"
        clusters = [json.loads((root / f"cross-{i}.json").read_text()) for i in range(6)]
        medians = ab.crossover_report(clusters)["median_candidate_over_baseline_by_order"]
        self.assertAlmostEqual(medians["4_then_1"]["paired_p99_ms"], 0.6730, places=4)
        self.assertAlmostEqual(medians["1_then_4"]["paired_p99_ms"], 1.8845, places=4)
        for group in medians.values():
            self.assertLess(group["range_p99_ms"], 1)
        for change in ({"position": True}, {"paired_prefix": clusters[0][1]["paired_prefix"]},
                       {"source": clusters[0][1]["source"]}):
            with self.subTest(change=change), patch.dict(clusters[0][0], change), self.assertRaises(ValueError):
                ab.crossover_report(clusters)

    def test_crossover_live_path_preserves_counts_and_separates_writer_keys(self):
        root = Path(__file__).parent / "results" / "t3-equal"
        archive = [json.loads((root / f"equal-{i}.json").read_text()) for i in range(6)]
        lookup = {(r["seed"], r["chunk_bytes"] // ab.MIB): r for r in archive}
        args = SimpleNamespace(endpoint="writer", source_endpoint="small", metrics="a",
                               source_metrics="b", arcabench="bench")
        plan = list(ab.crossover_plan())
        clusters = []
        for start in range(0, 12, 2):
            periods = plan[start:start+2]
            rows = [lookup[p["seed"], p["layout"]] for p in periods]
            phases = [r[k] for r in rows for k in ("full", "range")]
            with (patch.object(ab.subprocess, "run") as buckets,
                  patch.object(ab.replay, "run_client", return_value=(0, 1, {})) as puts,
                  patch.object(ab, "verify_setup", return_value=rows[0]["equal_setup"]) as setup,
                  patch.object(ab, "verify_totals") as totals,
                  patch.object(ab, "put_snapshot"),
                  patch.object(ab, "put_delta", side_effect=[r[k] for r in rows for k in ("control_phases", "paired_phases")]),
                  patch.object(ab.replay, "snapshot", return_value=({}, None)),
                  patch.object(ab.replay, "delta", side_effect=[p["delta"] for p in phases]),
                  patch.object(ab.replay, "run_phase", side_effect=[(p["get"], p["checkpoint"]) for p in phases]) as gets,
                  patch.object(ab, "check")):
                puts.side_effect = [(0, 1, r["control"]) for r in [*rows, *rows]]
                clusters.append(ab.trial(args, periods))
            setup.assert_called_once()
            self.assertEqual(len({c.args[0][4] for c in buckets.call_args_list}), 6)
            self.assertEqual([(c.args[0][2], c.args[0][-5]) for c in puts.call_args_list],
                             [("writer", periods[0]["cluster"] + "-data4"), ("small", periods[0]["cluster"] + "-data1"),
                              ("writer", periods[0]["control"]), ("writer", periods[1]["control"])])
            for i, p in enumerate(periods):
                full, ranges = gets.call_args_list[2*i:2*i+2]
                self.assertIn(p["source"], full.args[1])
                self.assertIn(p["source"], ranges.args[1])
                self.assertEqual(ranges.args[0].checkpoint_prefix, p["paired"])
            self.assertEqual([(c.args[1], c.args[4]) for c in totals.call_args_list],
                             [(256, 0), (256, 128), (512, 6272), (768, 6272), (768, 6400), (1024, 12544)])
            self.assertEqual(totals.call_args.args[2:4], tuple(sum(p[k] for p in periods)
                                                              for k in ("assembled", "streamed")))
        results = ab.crossover_summary(clusters)
        for a, b in zip(results[::2], results[1::2], strict=True):
            self.assertEqual(a["candidate_over_baseline"], b["candidate_over_baseline"])
            self.assertAlmostEqual(a["control_second_over_first"] * b["control_second_over_first"], 1)
        clusters[0].reverse()
        with self.assertRaisesRegex(ValueError, "order"):
            ab.crossover_summary(clusters)

    def test_offline_crossover_balances_periods_and_preserves_trace_identity(self):
        with patch.object(ab.subprocess, "run", side_effect=AssertionError), \
                patch.object(ab.replay, "scrape", side_effect=AssertionError):
            plan = list(ab.crossover_plan())
        self.assertEqual(len(plan), 12)
        self.assertEqual(len({p["cluster"] for p in plan}), 6)
        self.assertEqual(len({p[k] for p in plan for k in ("source", "control", "paired")}), 36)
        for seed in (1, 2, 3):
            group = [p for p in plan if p["seed"] == seed]
            self.assertEqual(len({p["hashes"] for p in group}), 1)
            self.assertEqual({p["streamed"] for p in group}, {1408 * ab.MIB})
            for position in (1, 2):
                period = [p for p in group if p["position"] == position]
                self.assertEqual(sorted(p["layout"] for p in period), [1, 4])
                self.assertEqual({p["written"] for p in period}, {(256 + 4096 * position) * ab.MIB})
            for first, second in zip(group[::2], group[1::2], strict=True):
                self.assertEqual(first["cluster"], second["cluster"])
                self.assertNotEqual(first["layout"], second["layout"])
                for p in (first, second):
                    self.assertTrue(p["source"].endswith(f'data{p["layout"]}'))
                    self.assertEqual(p["assembled"], next(q["assembled"] for q in group
                                     if q["position"] != p["position"] and q["layout"] == p["layout"]))
            self.assertLess(group[1]["assembled"], group[0]["assembled"])
        root = Path(__file__).parent / "results" / "t3-equal"
        for i in range(6):
            row = json.loads((root / f"equal-{i}.json").read_text())
            for p in plan:
                if (p["seed"], p["layout"] * ab.MIB) == (row["seed"], row["chunk_bytes"]):
                    self.assertEqual(p["hashes"], (row["full"]["sha256"], row["range"]["sha256"]))
                    self.assertEqual(p["assembled"], sum(row[k]["delta"]["durable"] for k in ("full", "range")))

    def test_crossover_carries_counters_across_periods_but_not_clusters(self):
        root = Path(__file__).parent / "results" / "t3-equal"
        rows = [json.loads((root / f"equal-{i}.json").read_text()) for i in range(6)]
        with (patch.object(ab.replay, "scrape", side_effect=AssertionError),
              patch.object(ab, "check_requests", wraps=ab.check_requests) as requests,
              patch.object(ab, "check_totals", wraps=ab.check_totals) as check):
            finals = ab.rehearse_crossover(rows)
        self.assertEqual(len(finals), 6)
        self.assertEqual([call.args[1] for call in check.call_args_list], [256, 256, 512, 768, 768, 1024] * 6)
        self.assertEqual([call.args[:2] for call in requests.call_args_list],
                         [(272, 0), (272, 128), (528, 6272), (784, 6272), (784, 6400), (1040, 12544)] * 6)
        for seed in (1, 2, 3):
            durable = sum(r[name]["delta"]["durable"] for r in rows if r["seed"] == seed
                          for name in ("full", "range"))
            for first in (1, 4):
                self.assertEqual(finals[f"cross-{seed}-{first}first"],
                                 (0, 1040, 2080, 1040, 0, durable, 2816 * ab.MIB, 0))
        rows[0].pop("equal_setup")
        with self.assertRaisesRegex(ValueError, "equal source"):
            ab.rehearse_crossover(rows)

    def test_serial_latency_bounds_include_histogram_rounding_and_maximum(self):
        # 98 zeros, one 100 us request and one 500 us request.
        op = dict(lat_ms_mean=0.006, lat_ms_max=0.5, lat_ms_p50=0.00102, lat_ms_p95=0.00102,
                  lat_ms_p99=1.02 ** 233 / 1000, lat_ms_p999=0.5)
        ab.check_latency(op, 100, 0.0006)
        for change in (dict(lat_ms_mean=0.005), dict(lat_ms_mean=0.02), dict(lat_ms_p99=0.6),
                       dict(lat_ms_p999=0.4), dict(lat_ms_p95=float("nan"))):
            with self.subTest(change=change), self.assertRaises(ValueError):
                ab.check_latency(op | change, 100, 1)
        with self.assertRaisesRegex(ValueError, "serial latency"):
            ab.check_latency(op, 100, 0.00059)
        with self.assertRaisesRegex(ValueError, "ranks"):
            ab.check_latency(op, 99, 1)

    def test_unused_upload_settings_must_match_before_idle_sampling(self):
        args = SimpleNamespace(index=0, endpoint="writer", source_endpoint="small", metrics="a",
                               source_metrics="b", arcabench="bench", prefix="ab")
        root = Path(__file__).parent / "results" / "t3-equal"
        upload = json.loads((root / "equal-0.json").read_text())["control"]
        upload.update(objects=16, total_ops=16, measured_s=1)
        put = upload["ops"]["put"]
        put.update(ops=16, bytes=128 * ab.MIB, mib_per_s=128, lat_ms_p95=put["lat_ms_max"])
        for field in ("requests", "requests_whole_run"):
            upload[field].update(requests=16, http_attempts=16)
        for change in (dict(seed=2), dict(seed=True), dict(objects=32), dict(layout="hashed"),
                       dict(buckets=2), dict(endpoints=2), dict(size_max=ab.SIZE), dict(concurrency=2)):
            with (self.subTest(change=change), patch.object(ab.subprocess, "run"),
                  patch.object(ab.replay, "run_client", side_effect=[(0, 1, upload), (0, 1, upload | change)]) as puts,
                  patch.object(ab, "verify_setup") as idle, self.assertRaisesRegex(ValueError, "settings")):
                ab.trial(args)
            self.assertEqual(puts.call_count, 2)
            idle.assert_not_called()

    def test_repeated_trial_reads_only_the_baseline_after_both_uploads(self):
        args = SimpleNamespace(index=8, endpoint="writer", source_endpoint="small", metrics="a",
                               source_metrics="b", arcabench="bench", prefix="aa")
        root = Path(__file__).parent / "results" / "t3-equal"
        baseline = json.loads((root / "equal-3.json").read_text())
        phases = [baseline["full"], baseline["range"]]
        with (patch.object(ab.subprocess, "run"),
              patch.object(ab.replay, "run_client", return_value=(0, 1, baseline["control"])) as puts,
              patch.object(ab, "verify_setup", return_value=baseline["equal_setup"]),
              patch.object(ab, "verify_totals") as totals,
              patch.object(ab, "put_snapshot"), patch.object(ab, "put_delta"),
              patch.object(ab.replay, "snapshot", return_value=({}, None)),
              patch.object(ab.replay, "delta", side_effect=[p["delta"] for p in phases]),
              patch.object(ab.replay, "run_phase", side_effect=[(p["get"], p["checkpoint"]) for p in phases]) as gets,
              patch.object(ab, "check")):
            result = ab.trial(args)
        self.assertEqual((result["chunk_bytes"], result["seed"]), (4 * ab.MIB, 2))
        self.assertEqual([c.args[1] for c in totals.call_args_list], [256, 256, 512])
        self.assertEqual([c.args[4] for c in totals.call_args_list[1:]], [128, 6272])
        self.assertEqual(totals.call_args.args[2:4], tuple(sum(p["delta"][k] for p in phases)
                                                        for k in ("durable", "streamed")))
        self.assertEqual([call.args[0][2] for call in puts.call_args_list], ["writer", "small", "writer"])
        for call in gets.call_args_list:
            self.assertIn("aa-data", call.args[1])
            self.assertNotIn("aa-small", call.args[1])

    def test_identical_layout_controls_do_not_cancel_opposite_drift(self):
        root = Path(__file__).parent / "results" / "t3-equal"
        original = [json.loads((root / f"equal-{i}.json").read_text()) for i in range(6)]
        with self.assertRaisesRegex(ValueError, "order"):
            ab.repeatability(original)
        rows = []
        for index, source in zip(range(6, 12), (0, 0, 3, 3, 4, 4), strict=True):
            row = json.loads((root / f"equal-{source}.json").read_text())
            row["index"] = index
            rows.append(row)
        for row, latency in zip(rows, (10, 20, 20, 10, 10, 10), strict=True):
            for field in ("mean", "p50", "p95", "p99", "p999", "max"):
                row["control"]["ops"]["put"][f"lat_ms_{field}"] = latency
        spreads = ab.repeatability(rows)
        self.assertEqual(spreads["control_p99_ms"], [2, 2, 1])
        self.assertEqual(spreads["amplification"], [1, 1, 1])
        self.assertEqual([r["p99_ms"] for r in ab.control_spread(rows)], [2, 2, 1])
        self.assertEqual([r["control_p99_ms"] for r in ab.order_ratios(rows)], [2, 0.5, 1])
        with self.assertRaisesRegex(ValueError, "order"):
            ab.summarize(rows)
        rows[0].pop("equal_setup")
        with self.assertRaisesRegex(ValueError, "equal source"):
            ab.repeatability(rows)

    def test_order_ratios_preserve_reversed_layout_and_pre_read_drift(self):
        root = Path(__file__).parent / "results" / "t3-equal"
        rows = [json.loads((root / f"equal-{i}.json").read_text()) for i in range(6)]
        ratios = ab.order_ratios(rows)
        self.assertLess(ratios[1]["control_p99_ms"], 0.7)
        self.assertGreater(ratios[2]["control_p99_ms"], 1.9)
        for i, pair in enumerate(ab.summarize(rows)["candidate_over_baseline"]):
            for key, value in pair.items():
                self.assertAlmostEqual(ratios[i][key], 1 / value if i == 1 else value)
        with self.assertRaisesRegex(ValueError, "order"):
            ab.order_ratios(rows[::-1])
        rows[0].pop("equal_setup")
        with self.assertRaisesRegex(ValueError, "equal source"):
            ab.order_ratios(rows)

    def test_pre_read_spread_does_not_follow_the_later_read_arm(self):
        root = Path(__file__).parent / "results" / "t3-equal"
        rows = [json.loads((root / f"equal-{i}.json").read_text()) for i in range(6)]
        ratios = ab.control_spread(rows)
        self.assertTrue(all(r["elapsed_s"] >= 1 for r in ratios))
        self.assertLess(ratios[0]["append_mean_ms"], 1.05)
        for pair in ratios[1:]:
            self.assertGreater(pair["append_mean_ms"], 2)
            self.assertGreater(pair["elapsed_s"], 1.5)
        with patch.dict(rows[1]["control_phases"]["shard_write"], seconds=0.01):
            with self.assertRaisesRegex(ValueError, "phase evidence"):
                ab.control_spread(rows)
        with patch.dict(rows[1]["control"], measured_s=1):
            with self.assertRaisesRegex(ValueError, "verification"):
                ab.control_spread(rows)

    def test_archived_trials_are_checked_against_the_schedule(self):
        root = Path(__file__).parent / "results"
        for directory, prefix in (("t3-range", "trial"), ("t3-fixed", "fixed")):
            rows = [json.loads((root / directory / f"{prefix}-{i}.json").read_text()) for i in range(6)]
            self.assertFalse(all(ab.summarize(rows)["limits_met"].values()))
        for target, key, value in (
            (rows[0]["range"]["delta"], "durable", 1),
            (rows[0]["range"]["delta"], "rejected", 1),
            (rows[1]["control"], "unverified", 1),
            (rows[2]["paired_phases"]["shard_write"], "count", 1),
            (rows[3]["range"]["checkpoint"], "client_overlap_s", 0),
            (rows[4]["full"]["get"]["ops"]["get"], "mib_per_s", float("inf")),
            (rows[4]["control"]["ops"]["put"], "lat_ms_p99", 0.001),
            (rows[5]["range"]["checkpoint"]["arcabench"]["ops"]["put"], "lat_ms_mean", 0),
        ):
            with self.subTest(key=key), patch.dict(target, {key: value}), self.assertRaises(ValueError):
                ab.summarize(rows)
        # Matching hashes within a pair are insufficient if both are wrong.
        for row in rows[:2]:
            row["range"]["sha256"] = "same"
        with self.assertRaisesRegex(ValueError, "geometry"):
            ab.summarize(rows)

    def test_whole_run_activity_cannot_hide_outside_measurement(self):
        path = Path(__file__).parent / "results" / "t3-equal" / "equal-0.json"
        row = json.loads(path.read_text())
        with patch.dict(row["range"]["get"], reader={"batch_reads": 4}):
            with self.assertRaisesRegex(ValueError, "client activity"):
                ab.validate_evidence(row)
        for report in (row["control"], row["full"]["get"], row["range"]["get"],
                       row["range"]["checkpoint"]["arcabench"]):
            count = report["total_ops"]
            for target, change in ((report, dict(warmup_s=1)), (report, dict(ops_rejected_whole_run=1)),
                                   (report["requests_whole_run"], dict(http_attempts=count + 1)),
                                   (report["requests_whole_run"], dict(requests=count + 1)),
                                   (report["requests_whole_run"], dict(retries=1)),
                                   (report["requests"], dict(http_attempts=count - 1)),
                                   (report["client"], dict(max_in_flight=2))):
                with (self.subTest(count=count, change=change), patch.dict(target, change),
                      self.assertRaisesRegex(ValueError, "client activity")):
                    ab.validate_evidence(row)

    def test_both_layouts_are_stable_before_control(self):
        good = [[0, 16, 32, 16, 0, 0, 0, 0], [0, 16, 128, 16, 0, 0, 0, 0]]
        with patch.object(ab.time, "sleep"), patch.object(ab, "source_counts", side_effect=good * 3):
            self.assertEqual(ab.verify_setup(("a", "b"))["placements"], [32, 128])
        for i in range(len(good[1])):
            bad = good[1].copy()
            bad[i] += 1
            with patch.object(ab.time, "sleep"), patch.object(ab, "source_counts", side_effect=good * 2 + [good[0], bad]):
                with self.assertRaisesRegex(ValueError, "idle gateways"):
                    ab.verify_setup(("a", "b"))
        control = [0, 272, 544, 272, 0, 0, 0, 0]
        with patch.object(ab, "source_counts", side_effect=[control, good[1]]):
            ab.verify_totals(("a", "b"), 256)
        control[5] = 1  # assembled a byte but never streamed it
        with patch.object(ab, "source_counts", side_effect=[control, good[1]]):
            with self.assertRaisesRegex(ValueError, "idle gateways"):
                ab.verify_totals(("a", "b"), 256)
        with self.assertRaisesRegex(ValueError, "source setups"):
            ab.summarize([{"equal_setup": {}}] + [{}] * 5)

    def test_full_read_totals_distinguish_assembled_and_streamed_bytes(self):
        def scrape(extra=""):
            text = ('arca_gateway_s3_requests_total{op="PutObject",status="2xx"} 528\n'
                    'arca_gateway_s3_requests_total{op="GetObject",status="2xx"} 1\n'
                    'arca_gateway_put_in_flight 0\n'
                    'arca_gateway_put_phase_seconds_count{phase="total"} 528\n'
                    'arca_gateway_put_phase_seconds_count{phase="commit"} 528\n'
                    'arca_gateway_put_phase_seconds_count{phase="shard_write"} 1056\n'
                    'arca_gateway_get_streamed_bytes_total 65536\n'
                    'arca_gateway_get_durable_bytes_total 4194304\n'
                    'arca_gateway_get_cache_bytes_total 0\n'
                    'arca_gateway_cache_admissions_rejected_total 0\n')
            return io.BytesIO((text + extra).encode())
        with patch.object(ab.replay.urllib.request, "urlopen", return_value=scrape()):
            self.assertEqual(ab.source_counts("fixture", 1), [0, 528, 1056, 528, 0, 4194304, 65536, 0])
        for extra, gets in (("", 0), ("", 2),
                            ('arca_gateway_s3_requests_total{op="GetObject",status="4xx"} 1\n', 1),
                            ('arca_gateway_s3_requests_total{op="PutObject",status="5xx"} 1\n', 1)):
            with (self.subTest(extra=extra, gets=gets),
                  patch.object(ab.replay.urllib.request, "urlopen", return_value=scrape(extra)),
                  self.assertRaisesRegex(ValueError, "request counts")):
                ab.source_counts("fixture", gets)

    def test_setup_rejects_bodyless_traffic_before_any_read(self):
        text = ('arca_gateway_s3_requests_total{op="PutObject",status="2xx"} 16\n'
                'arca_gateway_put_in_flight 0\n'
                'arca_gateway_put_phase_seconds_count{phase="total"} 16\n'
                'arca_gateway_put_phase_seconds_count{phase="commit"} 16\n'
                'arca_gateway_put_phase_seconds_count{phase="shard_write"} 128\n'
                'arca_gateway_get_streamed_bytes_total 0\n'
                'arca_gateway_get_durable_bytes_total 0\n'
                'arca_gateway_get_cache_bytes_total 0\n'
                'arca_gateway_cache_admissions_rejected_total 0\n')
        with patch.object(ab.replay.urllib.request, "urlopen", return_value=io.BytesIO(text.encode())):
            self.assertEqual(ab.source_counts("fixture"), [0, 16, 128, 16, 0, 0, 0, 0])
        for bad in (text.split("\n", 1)[1], text.replace('2xx"} 16', '2xx"} 17'),
                    text + 'arca_gateway_s3_requests_total{op="GetObject",status="4xx"} 1\n'):
            with (patch.object(ab.replay.urllib.request, "urlopen", return_value=io.BytesIO(bad.encode())),
                  self.assertRaises(ValueError)):
                ab.source_counts("fixture")

    def test_writer_failure_keeps_original_error_and_pressure_samples(self):
        before = {"pressure": {"arca_gateway_admission_rejected_total": 0}}
        for after, expected in [({"pressure": {"arca_gateway_admission_rejected_total": 12}}, "12"),
                                (TimeoutError(), "TimeoutError")]:
            with patch.object(ab, "put_snapshot", side_effect=[after]), self.assertRaisesRegex(ValueError, "SlowDown") as ctx:
                with ab.writer_diagnostics("fixture", before, dict(seed=3, position=2), "range"):
                    raise ValueError("SlowDown")
            self.assertIn("seed=3 position=2 phase=range", ctx.exception.__notes__[0])
            self.assertIn(expected, ctx.exception.__notes__[0])

    def test_fixed_writer_histograms(self):
        def scrape(n):
            text = f"arca_gateway_admission_rejected_total {n}\n"
            for phase in ab.PHASES:
                count = n * (2 if phase == "shard_write" else 1)
                label = f'phase="{phase}"'
                text += (f'arca_gateway_put_phase_seconds_count{{{label}}} {count}\n'
                         f'arca_gateway_put_phase_seconds_sum{{{label}}} {count / 32}\n'
                         f'arca_gateway_put_phase_seconds_bucket{{{label},le="0.05"}} {count - n // 8}\n')
            with patch.object(ab.replay.urllib.request, "urlopen", return_value=io.BytesIO(text.encode())):
                return ab.put_snapshot("fixture")

        before, after = scrape(16), scrape(16 + ab.FIXED_WRITES)
        self.assertEqual(before["pressure"], {"arca_gateway_admission_rejected_total": 16})
        delta = ab.put_delta(before, after)
        self.assertEqual(delta["shard_write"], dict(count=512, seconds=16, over_50ms=32))
        with self.assertRaises(ValueError):
            ab.put_delta(after, before)
        after["shard_write"][0] += 512
        with self.assertRaisesRegex(ValueError, "profile"):
            ab.put_delta(before, after)

    def test_do_not_compare_different_writer_protocols(self):
        with self.assertRaisesRegex(ValueError, "mix"):
            ab.summarize([{"paired_phases": {}}] + [{}] * 5)

    def test_geometry(self):
        for seed in (1, 2, 3):
            rows = ab.ranges(seed)
            self.assertEqual(rows, ab.ranges(seed))
            self.assertTrue(all(0 <= k < ab.KEYS and 0 <= off <= ab.SIZE - length
                                for k, off, length in rows))
            for chunk in (ab.MIB, 4 * ab.MIB):
                touched = [sum(off < end and off + length > end - chunk
                               for end in range(chunk, ab.SIZE + 1, chunk)) for _, off, length in rows]
                self.assertGreaterEqual(touched.count(2), len(rows) // 4)
                self.assertEqual(ab.assembled(rows, chunk), sum(touched) * chunk)
        self.assertEqual(ab.assembled([(0, 1, 7), (0, 8, 8), (0, 15, 2)], 8), 32)

    def test_reversed_pair_and_independent_limits(self):
        rows = [dict(index=i, seed=i // 2 + 1, chunk_bytes=n * ab.MIB,
                     full=dict(sha256="full"), range=dict(sha256="range")) for i, n in enumerate(ab.ORDER)]
        base = dict(amplification=64, full_mib_s=100, control_p99_ms=100, paired_p99_ms=100)
        candidate = dict(amplification=32, full_mib_s=94, control_p99_ms=105, paired_p99_ms=106)
        with patch.object(ab, "metrics", side_effect=[base, candidate, candidate, base, base, base]):
            result = ab.summarize(rows)
            self.assertEqual(result["limits_met"], dict(amplification=True, full=False, control=True, paired=False))
        rows[1]["range"]["sha256"] = "other"
        with self.assertRaisesRegex(ValueError, "mismatch"):
            ab.summarize(rows)
        with self.assertRaisesRegex(ValueError, "six"):
            ab.summarize(rows[:-1])


if __name__ == "__main__":
    unittest.main()
