"""Regression checks against captured T8 runs."""

import json
import runpy
import unittest
from pathlib import Path


ROOT = Path(__file__).parent
reader = runpy.run_path(str(ROOT / "reader_window.py"))
summarize = reader["summarize"]
LOG = (ROOT / "results/t8-stride/long-audio/test.txt").read_text()


class ReaderWindowTest(unittest.TestCase):
    def test_admission_preserves_attempts_and_rejects_inconsistent_bursts(self):
        log = (ROOT / "results/t8-stride/reader-admission/test.txt").read_text()
        result = summarize(log)
        self.assertEqual(result["totals"], dict(admitted=24, refused=144,
                                                admitted_attempts=4656, refused_attempts=0))
        self.assertEqual([row["elapsed_us"] for row in result["bursts"] if row["width"] == 64],
                         [27066, 27501])
        self.assertEqual(summarize(log.replace("=776", "=778", 1))["totals"]["admitted_attempts"],
                         4658)
        for bad in (log + log, log.replace("refused_attempts=0", "refused_attempts=1", 1),
                    log.replace("refused=60", "refused=59", 1),
                    log.replace("=776", "=0", 1), log.replace("0 failed", "1 failed"),
                    log.replace("width=16", "width=64", 1), log.replace("elapsed_us=28018", "elapsed_us=0")):
            with self.assertRaises(ValueError):
                summarize(bad)

    def test_interleaved_controls_keep_stalls_and_reject_bad_run_order(self):
        root = ROOT / "results/t8-stride/reader-interleaved"
        logs = [(root / f"{i}-drift.txt").read_text() for i in range(1, 5)]
        compare = reader["interleaved_controls"]
        result = compare(logs)
        self.assertEqual(result["blocked"]["outside_5pct"]["put_p95_us"], 4)
        self.assertEqual(result["interleaved"]["outside_5pct"]["put_p95_us"], 2)
        for mode in ("blocked", "interleaved"):
            summary = result[mode]
            self.assertEqual(summary["requests_per_arm"], 960)
            pair = summary["pairs"][1]
            self.assertEqual(pair["first"]["put_p95_us"], 382102)
            pacing = pair["first_pacing"]["put"]
            self.assertEqual(pacing["slow_after_dispatch"] + pacing["late_only_with_dispatch"], 95)
        for invalid in (logs[:3], logs[::-1], [logs[0]] * 4,
                        [logs[0].replace("42, 56, 24", "56, 42, 24", 1), *logs[1:]]):
            with self.assertRaises(ValueError):
                compare(invalid)

    def test_extended_control_keeps_epoch_and_arm_boundaries(self):
        root = ROOT / "results/t8-stride"
        log = (root / "reader-extended/test.txt").read_text()
        result = summarize(log)
        self.assertEqual(result["requests_per_arm"], 960)
        self.assertEqual(result["loader_accesses"],
                         json.loads((root / "reader-recorded/orders.json").read_text()) * 4)
        self.assertEqual(result["transactions"]["attempts"], 23040)
        self.assertEqual(result["outside_5pct"], dict(get_p95_us=3, put_p95_us=2))
        for old, new in [("epoch=8", "epoch=2"), ("recorded_extended", "recorded_drift")]:
            with self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_resampling_preserves_constant_epochs_and_shared_get_put_blocks(self):
        sample = reader["drift_sensitivity"]
        rows = [dict(get=[x]*120, put=[2*x]*120) for x in (1, 10, 2, 30)]
        for size in (10, 40):
            result = sample(rows, 2, size, draws=100)
            self.assertEqual(result["pairs"], [dict(get=[3, 3], put=[3, 3])])
        rows[-1] = dict(get=[30]*80 + [60]*40, put=[60]*80 + [120]*40)
        result = sample(rows, 2, 40, draws=100)
        self.assertEqual(result["pairs"], [dict(get=[3, 6], put=[3, 6])])
        with self.assertRaises(ValueError):
            sample(rows, 2, 17)
        with self.assertRaises(ValueError):
            summarize(LOG, block_size=10)

    def test_offset_controls_keep_the_same_loader_and_distinct_schedules(self):
        root = ROOT / "results/t8-stride/reader-offset"
        expected = json.loads((root.parent / "reader-recorded/orders.json").read_text())
        for name, count in [("1-drift", 1920), ("1-staggered", 29),
                            ("2-staggered", 18), ("2-drift", 1920)]:
            log = (root / (name + ".txt")).read_text()
            result = summarize(log)
            self.assertEqual(result["loader_accesses"], expected)
            self.assertEqual(result["puts_overlapping_get"], count)
            self.assertEqual(result["get_offset_us"], 12500 if "staggered" in name else 0)
            self.assertNotIn("foreground_p95_within_5pct", result)
            with self.assertRaises(ValueError):
                summarize(log.replace("get_offset_us=", "get_offset_us=1", 1))

    def test_overlap_counts_each_put_once_across_periods(self):
        row = dict(get=[2000, 2000, 2000], put=[40000, 16000, 12500],
                   timing=dict(get_dispatch=[0, 0, 0], put_dispatch=[0, 15000, 0]))
        # PUT 1 crosses two GETs, PUT 2 starts after both, PUT 3 ends
        # exactly at GET 3's dispatch. Only the first PUT overlaps.
        self.assertEqual(reader["overlapping_puts"](row, 12500), 1)

    def test_recorded_foreground_and_control_are_separate(self):
        root = ROOT / "results/t8-stride/reader-recorded-load"
        log = (root / "foreground.txt").read_text()
        comparison = summarize(log)
        control = summarize((root / "drift.txt").read_text())
        self.assertEqual(comparison["loader_accesses"], control["loader_accesses"])
        self.assertEqual(comparison["mode"], "recorded_foreground")
        self.assertEqual(control["mode"], "recorded_drift")
        self.assertNotIn("foreground_p95_within_5pct", control)
        self.assertFalse(comparison["foreground_p95_within_5pct"])
        first = comparison["median_by_first_arm"]["ordinary"]
        self.assertAlmostEqual(first["foreground_put_p95_us"], 1.0982673)
        self.assertAlmostEqual(first["put_request_p95_us"], 1.11542977)
        self.assertEqual(control["outside_5pct"], dict(get_p95_us=2, put_p95_us=3))
        self.assertEqual(control["transactions"]["late_windows"][0]["over_period"], 80)
        for old, new in [("window arm=1", "window arm=2"), ("position=1", "position=2"),
                         ("put_us=2988157", "put_us=1"), ("window arm=", "omitted arm="),
                         ("[3, 0, 0, 0]", "[3, -1, 0, 0]"),
                         ("recorded_foreground_audio", "recorded_audio")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_recorded_loader_replays_only_delivered_indices(self):
        root = ROOT / "results/t8-stride/reader-recorded"
        log = (root / "test.txt").read_text()
        result = summarize(log)
        self.assertEqual(result["loader_accesses"], json.loads((root / "orders.json").read_text()))
        self.assertEqual(result["mode"], "recorded")
        self.assertEqual(result["pairs"][0]["ordinary_hits"], [0, 3])
        self.assertEqual(result["pairs"][0]["ahead_hits"], [95, 95])
        self.assertAlmostEqual(result["median"]["job_us"], 0.98928447)
        orders = json.loads(log.split("recorded orders=")[1].splitlines()[0])
        for invalid in [orders[:1], orders[:1] * 2, [orders[0][:-1], orders[1]],
                        [[97, *orders[0][1:]], orders[1]], [[56, *orders[0][1:]], orders[1]]]:
            with self.assertRaises(ValueError):
                summarize(log.replace(json.dumps(orders), json.dumps(invalid)))
        with self.assertRaises(ValueError):
            summarize(log.replace("reader_recorded_", "reader_bounded_"))

    def test_multipart_fan_in_charges_only_missing_chunks(self):
        log = (ROOT / "results/t8-stride/reader-multipart/test.txt").read_text()
        result = summarize(log)
        self.assertEqual(result["mode"], "multipart_fan_in")
        self.assertEqual(result["inserted_per_group"], (256 << 10) + 11)
        self.assertEqual(result["transactions"]["peer"]["attempts"], 208 * 14)
        self.assertEqual(result["widths"][16]["median_max_us"]["partial"], 35867)
        for old, new in [("mode=partial", "mode=cold"), ("262155", "262144"),
                         ("262155", "786436"), ("262155, 21, 0, 0", "262155"),
                         ("reader_multipart_fan_in", "reader_fan_in")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_fan_in_counts_writers_and_peers_separately(self):
        root = ROOT / "results/t8-stride"
        log = (root / "reader-coalesced/test.txt").read_text()
        stats = summarize(log)["transactions"]
        self.assertEqual(stats["peer"], dict(steps=208, attempts=1248, conflicts=0, unknown=0))
        self.assertEqual(stats["writer"]["attempts"], 400)
        self.assertEqual(stats["verify"], stats["warm"])
        self.assertIsNone(summarize((root / "reader-parallel/test.txt").read_text())["transactions"])
        for replacement in ("262144]", "262144, 2, 1, 1]", "262144, 10, -1, 0]"):
            with self.assertRaises(ValueError):
                summarize(log.replace("262144, 10, 0, 0]", replacement, 1))

    def test_parallel_verification_preserves_cold_fill_and_removes_warm_wait(self):
        log = (ROOT / "results/t8-stride/reader-parallel/test.txt").read_text()
        widths = summarize(log)["widths"]
        self.assertTrue(all(w["warm_groups_with_wait"] == 0 for w in widths.values()))
        self.assertEqual(widths[16]["median_max_us"]["warm"], 8362)
        self.assertEqual(widths[16]["median_max_us"]["cold_wait"], 23259.5)
        self.assertAlmostEqual(widths[16]["warm_over_verify_by_first"]["warm"], 0.982923, places=6)

    def test_fan_in_rotates_width_and_preserves_mode_order(self):
        log = (ROOT / "results/t8-stride/reader-fanin/test.txt").read_text()
        widths = summarize(log)["widths"]
        self.assertEqual(widths[1]["median_max_us"]["cold_wait"], 0)
        self.assertEqual(widths[16]["median_max_us"]["warm"], 63691)
        self.assertEqual(widths[16]["median_max_us"]["warm_wait"], 59702.5)
        self.assertEqual(widths[16]["warm_groups_with_wait"], 8)
        self.assertAlmostEqual(widths[16]["warm_over_verify_by_first"]["verify"], 6.954371, places=6)
        for old, new in [("round=1", "round=0"), ("width=2", "width=4"),
                         ("mode=verify", "mode=warm"), ("8479, 0, 262144", "8479, 0, 0"),
                         ("3290, 0, 0", "3290, 1, 0"), ("12911, 9110", "12911, 12911"),
                         ("3812, 0, 0", "3812, 0, 262144"), ("[7898, 3808, 0]", "[]")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_separate_disk_stall_distinguishes_backlog_from_slow_service(self):
        root = ROOT / "results/t8-stride/separate-audio-3"
        log, probes, disk = [(root / f).read_text() for f in ("test.txt", "probes.jsonl", "disk.jsonl")]
        report = reader["disk_summary"](summarize(log, probes, disk))
        self.assertEqual(report["placement"], "separate")
        stalled, = [w for w in report["windows"] if w["late"]]
        self.assertEqual((stalled["pair"], stalled["position"], stalled["epoch"]), (2, 1, 1))
        self.assertEqual(stalled["slow_after_dispatch"], 30)
        self.assertEqual(stalled["late_only_with_dispatch"], 90)
        self.assertEqual(stalled["max_flush_await_ms"], 14)
        self.assertEqual(stalled["max_commit_us"], 20421)
        for replacement in ('"placement": "root", ', '', '"placement": "other", '):
            with self.assertRaises(ValueError):
                summarize(log, probes, disk.replace('"placement": "separate", ', replacement, 1))

    def test_disk_intervals_separate_stall_from_queueing(self):
        root = ROOT / "results/t8-stride/disk-audio-2"
        log, probes, disk = [(root / f).read_text() for f in ("test.txt", "probes.jsonl", "disk.jsonl")]
        result = summarize(log, probes, disk)["disk"]
        self.assertEqual(result["placement"], "unrecorded")
        self.assertEqual((result["total"], result["matched"]), (402, 223))
        stalled, = [w for w in result["windows"] if w["late"]]
        self.assertEqual([x["index"] for x in stalled["late"]], list(range(6, 11)))
        self.assertEqual(stalled["late"][0]["append_us"], 73328)
        self.assertEqual(stalled["late"][0]["intervals"], [0])
        self.assertTrue(all(x["request_us"] < 25000 for x in stalled["late"][1:]))
        self.assertAlmostEqual(stalled["intervals"][0]["flush_await_ms"], 83 / 28)
        lines = disk.splitlines()
        for key, value in (("writes", 0), ("end_us", json.loads(lines[1])["end_us"] + 10000)):
            sample = dict(json.loads(lines[1]), **{key: value})
            with self.assertRaises(ValueError):
                summarize(log, probes, disk.replace(lines[1], json.dumps(sample), 1))
        for bad in (lines[:1] + lines[2:], lines[20:], lines[:-30]):
            with self.assertRaises(ValueError):
                summarize(log, probes, "\n".join(bad))

    def test_database_probes_must_fit_inside_the_correct_put_window(self):
        root = ROOT / "results/t8-stride/probe-audio"
        log = (root / "test.txt").read_text()
        probes = (root / "probes.jsonl").read_text()
        db = summarize(log, probes)["database"]
        self.assertEqual((db["total"], db["matched"]), (78, 47))
        self.assertEqual(len(db["windows"]), 16)
        self.assertEqual(db["windows"][10]["probes"], 2)
        self.assertEqual(max(w["max_commit_us"] for w in db["windows"]), 3226)
        for invalid in (probes.splitlines()[0] + "\n" + probes,
                        probes.replace('"healthy": true', '"healthy": false', 1),
                        probes.replace("worst_queue_bytes_log_server", "missing", 1),
                        "\n".join(probes.splitlines()[8:])):
            with self.assertRaises(ValueError):
                summarize(log, invalid)
        for old, new in [("window arm=1", "window arm=2"), ("put_us=2987865", "put_us=1")]:
            with self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1), probes)

    def test_transaction_counts_and_late_windows(self):
        log = (ROOT / "results/t8-stride/txn-audio/test.txt").read_text()
        stats = summarize(log)["transactions"]
        self.assertEqual(stats["attempts"], 5760)
        self.assertEqual(stats["retried_puts"], 0)
        window, = stats["late_windows"]
        self.assertEqual((window["arm"], window["epoch"], window["over_period"]), (8, 1, 120))
        self.assertEqual(window["p95_us"]["begin_put"], 29903)
        sample = "txns=[[3, 0, 0, 0]"
        changed = summarize(log.replace(sample, "txns=[[6, 2, 1, 0]", 1))["transactions"]
        self.assertEqual((changed["retried_puts"], changed["conflicts"], changed["unknown_retries"]),
                         (1, 2, 1))
        for old, new in [(sample, "txns=[[3, 1, 0, 0]"), (sample + ", ", "txns=["),
                         (" txns=[]", ""), (" txns=[]", " txns=[[3, 0, 0, 0]]")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_begin_put_column_is_consistent_across_streams(self):
        log = (ROOT / "results/t8-stride/begin-audio/test.txt").read_text()
        timing = summarize(log)["timing_us"]
        self.assertEqual(timing["begin_put"]["maximum"], 13210)
        self.assertEqual(timing["put_other"]["maximum"], 176)
        self.assertEqual(timing["begin_put"]["count"], 1920)
        with self.assertRaises(ValueError):
            summarize(log.replace("2669, 13210]", "2669]", 1))
        old = (ROOT / "results/t8-stride/timed-audio/test.txt").read_text()
        def first_put(text):
            return next(line for line in text.splitlines() if "op=put" in line)
        with self.assertRaises(ValueError):
            summarize(log.replace(first_put(log), first_put(old), 1))

    def test_request_timing_excludes_dispatch_and_checks_phases(self):
        log = (ROOT / "results/t8-stride/timed-audio/test.txt").read_text()
        timing = summarize(log)["timing_us"]
        self.assertEqual(timing["put_request"]["count"], 1920)
        self.assertEqual(timing["put_request"]["maximum"], 21124 - 770)
        self.assertEqual(timing["get_dispatch"]["p95"], 1791)
        self.assertEqual(timing["put_other"]["maximum"], 13254)
        stream = next(line for line in log.splitlines() if "20336, 1465, 2684, 2933" in line)
        for bad in (stream.split(" lag_us=")[0],
                    stream.replace(" lag_us=[", " lag_us=[0, "),
                    stream.replace(" phases_us=[[", " phases_us=[[1, "),
                    stream.replace("20336, 1465, 2684, 2933", "20336, 19000, 2684, 2933")):
            with self.assertRaises(ValueError):
                summarize(log.replace(stream, bad, 1))

    def test_resident_requires_empty_cache_and_preserves_backlog(self):
        log = (ROOT / "results/t8-stride/resident-audio/test.txt").read_text()
        summary = summarize(log)
        self.assertEqual(summary["mode"], "resident")
        last = summary["pairs"][-1]
        self.assertEqual(last["second"]["put_p95_us"], 1219534)
        self.assertEqual(last["second_pacing"]["put"]["over_period"], 142)
        self.assertEqual(last["second_pacing"]["get"]["over_period"], 0)
        for old, new in [("remaining=0", "remaining=1"), ("populated=192", "populated=190"),
                         ("evicted=20", "evicted=19"), ("reset arm=1", "reset arm=3")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))
        with self.assertRaises(ValueError):
            summarize("\n".join(l for l in log.splitlines() if not l.startswith("reset arm=4")))

    def test_drift_has_no_candidate_or_order_reversal(self):
        log = (ROOT / "results/t8-stride/drift-audio/test.txt").read_text()
        summary = summarize(log)
        self.assertEqual(summary["outside_5pct"], {"get_p95_us": 3, "put_p95_us": 2})
        self.assertNotIn("foreground_p95_within_5pct", summary)
        self.assertAlmostEqual(summary["pairs"][1]["ratio"]["put_p95_us"], 13236 / 16007)
        for old, new in [("position=1", "position=2"), ("drift arm=1 position=1", ""),
                         ("admit_us=0", "admit_us=5"), ("ahead=false", "ahead=true")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_order_and_ratios(self):
        summary = summarize(LOG)
        self.assertEqual(sum(p["hits"] for p in summary["pairs"]), 960)
        self.assertAlmostEqual(summary["median"]["job_us"], 1.019705, places=6)
        self.assertTrue(all(p["ratio"]["after_setup_us"] > 1 for p in summary["pairs"]))
        short = summarize((ROOT / "results/t8-stride/audio-window/test.txt").read_text())
        self.assertEqual(short["reads"], 24)
        self.assertAlmostEqual(short["median"]["job_us"], 1.026759, places=6)

    def test_reject_invalid_evidence(self):
        for original, replacement in [
            ("pair=2", "pair=1"), ("ahead=false", "ahead=true"),
            ("hits=240", "hits=241"), ("acknowledged=62914560", "acknowledged=17"),
            ("abandoned=262144", "abandoned=524288"), ("reads=240", "reads=24"),
            ("job_us=8810681", "job_us=8083151"), ("1 passed", "0 passed"),
        ]:
            with self.subTest(original=original), self.assertRaises(ValueError):
                summarize(LOG.replace(original, replacement, 1))
        with self.assertRaises(ValueError):
            summarize("\n".join(line for line in LOG.splitlines() if "pair=4" not in line))

    def test_warm_cost_and_coverage(self):
        log = (ROOT / "results/t8-stride/warm-audio/test.txt").read_text()
        summary = summarize(log)
        self.assertEqual(summary["mode"], "warm")
        for pair in summary["pairs"]:
            self.assertLess(pair["ratio"]["after_setup_us"], 1)
            self.assertGreater(pair["ratio"]["job_us"], 1)
        for old, new in [("hits=240", "hits=239"), ("follow=false", "follow=true"),
                         ("staged=62914560", "staged=0"), ("staged=0", "staged=1")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_reuse_counts_setup_once(self):
        log = (ROOT / "results/t8-stride/repeat-audio/test.txt").read_text()
        summary = summarize(log)
        self.assertEqual(summary["epochs"], 3)
        self.assertAlmostEqual(summary["median"]["job_us"], 1.070026, places=6)
        self.assertNotIn("get_p95_us", summary["median"])
        for pair in summary["pairs"]:
            self.assertEqual(pair["ordinary_hits"], [0, 240, 240])
            self.assertEqual(pair["warm_hits"], [240, 240, 240])
        for old, new in [("epoch=2", "epoch=1"), ("staged=0 epoch=3", "staged=62914560 epoch=3"),
                         ("hits=240", "hits=241"), ("epoch=1", "")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_pressure_requires_matching_eviction_samples(self):
        log = (ROOT / "results/t8-stride/pressure-audio/test.txt").read_text()
        summary = summarize(log)
        self.assertAlmostEqual(summary["median"]["job_us"], 1.014106, places=6)
        for pair in summary["pairs"]:
            self.assertEqual(pair["ordinary_hits"], [0, 0])
            self.assertEqual(pair["ahead_hits"], [96, 96])
            self.assertEqual(pair["ahead"]["evicted"], 174)
            self.assertEqual(pair["ordinary"]["evicted"], 172)
        for old, new in [("pressure arm=1", "pressure arm=2"), ("evicted=76", "evicted=0"),
                         ("peak_sample=7340032", "peak_sample=8650752"),
                         ("eviction_us=257684", "eviction_us=9000000")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_compute_hints_keep_order_effect_visible(self):
        log = (ROOT / "results/t8-stride/compute-audio/test.txt").read_text()
        summary = summarize(log)
        self.assertEqual(summary["mode"], "compute")
        self.assertTrue(all(p["ratio"]["get_sum_us"] < 1 for p in summary["pairs"]))
        orders = summary["median_by_first_arm"]
        self.assertAlmostEqual(orders["ordinary"]["job_us"], 0.998059, places=6)
        self.assertAlmostEqual(orders["ahead"]["job_us"], 1.010663, places=6)

    def test_bounded_reader_skips_first_and_stops_at_end(self):
        log = (ROOT / "results/t8-stride/bounded-audio/test.txt").read_text()
        summary = summarize(log)
        self.assertEqual(summary["mode"], "bounded")
        self.assertEqual([p["ahead_hits"] for p in summary["pairs"]], [[95, 95]] * 4)
        self.assertEqual(sum(p["ratio"]["job_us"] < 1 for p in summary["pairs"]), 3)
        for old, new in [("hits=95", "hits=96"), ("acknowledged=24903680", "acknowledged=25165824"),
                         ("hits=95 abandoned=0", "hits=95 abandoned=262144")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_foreground_guard_checks_both_orders_and_raw_samples(self):
        log = (ROOT / "results/t8-stride/foreground-audio/test.txt").read_text()
        summary = summarize(log)
        self.assertFalse(summary["foreground_p95_within_5pct"])
        self.assertLess(summary["median"]["foreground_put_p95_us"], 1.05)
        self.assertGreater(summary["median_by_first_arm"]["ordinary"]["foreground_put_p95_us"], 1.05)
        self.assertEqual(summary["pairs"][0]["ordinary"]["foreground_get_p95_us"], 4249)
        for old, new in [("foreground arm=1", "foreground arm=2"), ("op=put", "op=get"),
                         ("[5105, ", "["), ("max_lag_us=1691", "max_lag_us=999999")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))
        with self.assertRaises(ValueError):
            summarize("\n".join(line for line in log.splitlines() if "op=put" not in line))


if __name__ == "__main__":
    unittest.main()
