"""Decision boundaries for the bounded staging comparison."""

import json
import runpy
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace


load = runpy.run_path(str(Path(__file__).with_name("staging-load.py")))
compare = load["verify_comparison"]


def intervals(order):
    return [dict(enabled=arm == "B", verified_entries=240 if arm == "B" else 0,
                 late=0, put=10, get=2) for arm in order]


def idle_trace(start, spacing, **settings):
    rows = intervals("AAAA")
    phases = []
    for row in rows:
        row.update(verify_group=3, verify_order="AAAA", workload="verify",
                   interval_ms=0, client="persistent", preflight_parallelism=8,
                   cli_workers=None, verify_probes=0, wait_ms=0, **settings,
                   before=4 << 20, after=4 << 20, inserted_mib=0, evicted=0, batches=0)
        samples = [dict(due=t, put=t, put_end=t+10_000_000,
                        get=t+10_000_000, end=t+12_000_000)
                   for t in range(start, start+15_000_000_000, 125_000_000)]
        row.update(load["foreground_deadlines"](samples))
        phases.append(dict(samples=samples, fills=[], blocked_probes=[]))
        start += spacing
    return rows, phases


def snapshot(n):
    return {k: dict(count=n, sum=n * .001) for k in
            ("begin_put", "body_read", "encode", "shard_write", "append", "commit",
             "total")} | {"lease_renew": dict(count=0, sum=0)}


class StagingLoadTest(unittest.TestCase):
    def test_commit_cadence_separates_periods_and_keeps_slow_slots(self):
        replay = load["commit_cadence"]
        rows = []
        due = 0
        for phase, period in enumerate((125, 100, 100, 125)):
            for slot in range(120):
                wait = 200 if slot % (500 // period) == 0 else 100
                rows.append([phase, slot, due, due, due+300, due+400, due+500, wait, 3])
                due += period * 1_000_000
        rows[-1][6] = due + 1
        rows[-1][8] = 5
        phases = replay(rows)
        self.assertEqual([(p["late"], p["extra_attempts"]) for p in phases],
                         [(0, 0), (0, 0), (0, 0), (1, 2)])
        self.assertTrue(phases[-1]["misses"][0]["work_alone_late"])
        for phase, lag in zip(phases, ("4", "5", "5", "4"), strict=True):
            timing = phase["timings"]["begin_commit"]
            self.assertAlmostEqual(timing["lags"][lag], 1)
            self.assertEqual(timing["p95_ns"], 200)
            self.assertIsNone(phase["timings"]["append"]["lags"][lag])
        with self.assertRaises(ValueError):
            replay(rows[:-1])
        for i, value in [(1, 1), (2, 0), (7, 301), (8, 2), (8, True)]:
            bad = rows[120].copy()
            bad[i] = value
            with self.assertRaises(ValueError):
                replay(rows[:120] + [bad] + rows[121:])
        bad = rows[119].copy()
        bad[6] = rows[120][3] + 1
        with self.assertRaises(ValueError):
            replay(rows[:119] + [bad] + rows[120:])

        # Spill into a shorter period. Slot zero's work + dispatch is
        # exactly its budget; one nanosecond more changes the diagnosis.
        rows[119][6] = rows[120][2] + 100
        start = rows[119][6] + 10
        rows[120][3:7] = [start, start+300, start+400, start+100_000_000-10]
        rows[121][3:7] = [t+100 for t in rows[121][3:7]]
        self.assertEqual(replay(rows)[1]["misses"], [
            dict(slot=0, backlog_ns=100, dispatch_ns=10, work_ns=99_999_990,
                 overrun_ns=100, work_alone_late=False, on_time_without_backlog=True)])
        rows[120][6] += 1
        rows[121][3:7] = [t+1 for t in rows[121][3:7]]
        self.assertFalse(replay(rows)[1]["misses"][0]["on_time_without_backlog"])

    def test_space_guard_excludes_reserved_blocks_and_checks_both_floors(self):
        check = load["check_space"]
        gib = (1 << 30) // 4096
        for size, threshold in [(8, 4), (29, 10)]:
            # One extra GiB of blocks is reserved for privileged writers.
            fs = SimpleNamespace(f_frsize=4096, f_blocks=(size + 1)*gib,
                                 f_bfree=(threshold + 1)*gib, f_bavail=threshold*gib)
            check(fs)
            fs.f_bfree -= 1
            fs.f_bavail -= 1
            with self.assertRaisesRegex(ValueError, "larger TMPDIR"):
                check(fs)
            fs.f_bavail = fs.f_bfree + 1
            with self.assertRaisesRegex(ValueError, "invalid staging"):
                check(fs)

    def test_space_for_retained_runs_shares_one_floor(self):
        check = load["check_space"]
        gib = (1 << 30) // 4096
        fs = SimpleNamespace(f_frsize=4096, f_blocks=100*gib, f_bfree=55*gib, f_bavail=54*gib)
        check(fs, 24)
        fs.f_bavail -= 1
        with self.assertRaisesRegex(ValueError, "budget fits 23;"):
            check(fs, 24)
        check(fs, 23)
        for count in (0, -1, 1.5, True):
            with self.assertRaisesRegex(ValueError, "positive"):
                check(fs, count)

    def test_control_sensitivity_keeps_both_original_control_indices(self):
        sensitivity = load["control_sensitivity"]
        for order, controls in [("ABBA", [0, 3]), ("BAAB", [1, 2])]:
            rows = intervals(order)
            tests = [i for i in range(4) if i not in controls]
            rows[controls[0]]["put"] = 12
            rows[tests[0]]["put"] = 10.5
            rows[tests[1]]["put"] = 12.600001
            phases = [dict(samples=[], fills=[]) for _ in rows]
            phases[tests[1]] = dict(
                samples=[dict(put=t, put_end=t + 12_600_001) for t in (0, 20_000_000, 40_000_000)],
                fills=[dict(start=12_600_001, end=20_000_001)])
            self.assertEqual(sensitivity(rows, phases, "put"), dict(spread_pct=20, active=[
                dict(test=tests[0], over_controls=[], over_both_outside=0),
                dict(test=tests[1], over_controls=controls, over_both_outside=2)]))
            rows[tests[1]]["put"] = 12.6
            self.assertEqual(sensitivity(rows, phases, "put")["active"][1]["over_controls"], [controls[1]])
        with self.assertRaises(ValueError):
            sensitivity(intervals("AAAA"), [], "get")

    def test_disk_peak_keeps_one_observation_without_summing_observers(self):
        def peak(path):
            return load["fdb_diagnostics"](path)["fdb_disk_peak"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertIsNone(peak(root))
            line = ('<Event Type="ProcessMetrics" DiskIdleSeconds="2" DiskWrites="110" '
                    'Elapsed="5.1" DiskWriteSeconds="3.4" Machine="private"/>\n')
            (root / "trace1.xml").write_text(line + line.replace("3.4", "1"))
            (root / "trace2.xml").write_text(line + line.replace("ProcessMetrics", "Other"))
            self.assertEqual(peak(root), dict(write_s=3.4, writes=110, elapsed_s=5.1,
                                               idle_s=2, observations=3))
            (root / "trace2.xml").write_text(line.replace("3.4", "nan"))
            with self.assertRaises(ValueError):
                peak(root)

    def test_disk_peak_coverage_ranks_before_filtering_and_keeps_whole_pairs(self):
        coverage = load["disk_peak_coverage"]
        origin = 10**15
        period = 125_000_000
        samples = []
        for i in range(120):
            due = origin + i * period
            start = max(due, samples[-1]["end"] if samples else due)
            stop = start + (period if i in (40, 50) else i + 1)
            samples.append(dict(due=due, put=start, put_end=stop, get=stop, end=stop+5))
        peak = dict(interior_ns=[40*period+1, 115*period])
        r = coverage(samples, origin, peak)
        self.assertEqual(r["put"]["count"], 74)
        self.assertEqual(r["put"]["tail_slots"], [50])
        self.assertEqual(r["get"]["tail_slots"], [113, 114])
        self.assertEqual(r["late_pairs"], [50])
        self.assertIsNone(coverage(samples, origin, None))
        self.assertIsNone(coverage(samples, origin, dict(interior_ns=None)))
        with self.assertRaises(ValueError):
            coverage(samples[:-1], origin, peak)

    def test_run_peak_crossing_phases_keeps_separate_rankings(self):
        coverage = load["run_peak_coverage"]
        period = 125_000_000
        phases = []
        for start in (10**15, 10**15 + 121*period):
            samples = []
            for i in range(120):
                due = start + i*period
                duration = period+1 if i == 119 else 120-i
                samples.append(dict(due=due, put=due, put_end=due+duration,
                                    get=due+duration, end=due+duration+1))
            phases.append(dict(samples=samples))
        left, right = coverage(phases, [118*period, 124*period])
        self.assertEqual(left["put"], dict(count=2, tail_slots=[119], over_period_slots=[119]))
        self.assertEqual(left["late_pairs"], [119])
        self.assertEqual(right["put"], dict(count=3, tail_slots=[2, 1, 0], over_period_slots=[]))
        self.assertEqual(right["late_pairs"], [])
        self.assertIsNone(coverage(phases, None))

    def test_fdb_alignment_excludes_startup_and_crossing_rows_and_clock_steps(self):
        read = load["fdb_diagnostics"]
        sec = 10**9
        def anchor(t):
            return [t*sec-50, (100+t)*sec, t*sec+50]
        def phase(t):
            return dict(samples=[dict(due=t*sec, end=(t+15)*sec)],
                        clock_anchors=[anchor(t-1), anchor(t+16)])
        def row(end, write):
            return (f'<Event Type="ProcessMetrics" Time="{end}" DiskIdleSeconds="1" '
                    f'DiskWrites="3" Elapsed="5" DiskWriteSeconds="{write}"/>\n')
        phases = [phase(10), phase(30)]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/"trace1.xml").write_text(row(109, 5) + row(113, 4) + row(115, 3)
                                           + row(116, 1) + row(122, 2) + row(137, .5))
            self.assertIsNone(read(root)["fdb_alignment"])
            report = read(root, phases)
            self.assertEqual(report["fdb_disk_peak"]["write_s"], 5)
            a = report["fdb_alignment"]
            self.assertEqual((a["peak_position"], a["timed_rows"]), ("before", 6))
            self.assertEqual(a["peak_interior_ns"], [-6*sec+1_000_050, -sec-1_000_050])
            self.assertEqual(a["disk_peaks"][0]["interior_ns"],
                             [7*sec+1_000_050, 12*sec-1_000_050])
            self.assertEqual(a["disk_peaks"][1]["interior_ns"],
                             [22*sec+1_000_050, 27*sec-1_000_050])
            self.assertEqual([(r["write_s"], r["observations"]) for r in a["disk_peaks"]],
                             [(2, 2), (.5, 1)])
            (root/"trace2.xml").write_text(row(137, 5.1))
            self.assertEqual(read(root, phases)["fdb_alignment"]["peak_position"], 1)
            (root/"trace2.xml").write_text(row(113, 5.2))
            a = read(root, phases)["fdb_alignment"]
            self.assertEqual(a["peak_position"], "boundary_or_gap")
            self.assertEqual(a["peak_interior_ns"], [-2*sec+1_000_050, 3*sec-1_000_050])
            (root/"trace2.xml").write_text(row(113, 5.2).replace(' Time="113"', ''))
            a = read(root, phases)["fdb_alignment"]
            self.assertIsNone(a["peak_interior_ns"])
            self.assertIsNone(a["peak_position"])
            phases[1]["clock_anchors"][1][1] += sec
            a = read(root, phases)["fdb_alignment"]
            self.assertFalse(a["usable"])
            self.assertNotIn("disk_peaks", a)
            phases[1]["clock_anchors"][1] = anchor(44)
            with self.assertRaisesRegex(ValueError, "do not cover"):
                read(root, phases)
            del phases[1]["clock_anchors"]
            with self.assertRaisesRegex(ValueError, "incomplete"):
                read(root, phases)

    def test_fdb_latency_retains_the_peak_window_and_reports_capacity_separately(self):
        read = load["fdb_diagnostics"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(read(root)["fdb_capacity"]["trace_files"], 0)
            warning = '<Event Type="DiskNearCapacity" AvailableSpaceRatio="0.23"/>\n'
            sample = ('<Event Type="AsyncFileKAIOSyncLatency" Machine="private" Elapsed="30" '
                      'Count="111" Mean=".002" P95=".004" Max=".01"/>\n')
            (root / "trace1.xml").write_text(sample + warning)
            (root / "trace2.xml").write_text(sample.replace(".004", ".006").replace("111", "90")
                                             + sample + warning.replace("0.23", "0.19"))
            result = read(root)
            self.assertEqual(result["fdb_capacity"],
                             dict(trace_files=2, warnings=2, min_available_ratio=.19))
            self.assertEqual(result["fdb_latency_peaks"],
                             dict(sync=dict(observations=3, count=90, elapsed_s=30,
                                            mean_s=.002, p95_s=.006, max_s=.01)))
            for invalid in (sample.replace(".004", "NaN"), warning.replace("0.23", "1.1")):
                (root / "trace2.xml").write_text(invalid)
                with self.assertRaises(ValueError):
                    read(root)

    def test_block_totals_exclude_gauges_and_reject_device_changes(self):
        parse = load["block_counters"]
        delta = load["pressure_delta"]
        a = dict(at_ns=1, child_cpu_s=0, stall_us={"io_full": 0})
        b = dict(at_ns=1_000_000_001, child_cpu_s=.25, stall_us={"io_full": 12340})
        self.assertNotIn("block", delta(a, b))
        a["block"] = parse("8:16", "1 0 4 1 10 0 50 20 8 7 10 0 0 0 0 3 6")
        b["block"] = parse("8:16", "1 0 4 1 14 0 70 48 0 27 51 0 0 0 0 5 18")
        self.assertEqual(delta(a, b)["block"],
                         dict(device="8:16", reads=0, read_ms=0, writes=4, write_sectors=20,
                              write_ms=28, busy_ms=20, weighted_ms=41, flushes=2, flush_ms=12))
        for n in (11, 15):
            self.assertNotIn("flushes", parse("8:16", "0 " * n)["counters"])
        for n in (10, 12, 16):
            with self.assertRaises(ValueError):
                parse("8:16", "0 " * n)
        for change in (None, b["block"] | {"device": "8:17"},
                       parse("8:16", "0 " * 17), parse("8:16", "1 " * 11)):
            with self.assertRaises(ValueError):
                delta(a, b | {"block": change})
        for invalid in (dict(at_ns=1.5), dict(child_cpu_s=-1), dict(stall_us={"io_full": -1}),
                        dict(block=dict(device="8:16", counters={}))):
            with self.assertRaises(ValueError):
                delta(a | invalid, b | invalid)

    def test_check_churn_runs_without_cluster_or_credentials(self):
        cmd = [sys.executable, "-I", str(Path(__file__).with_name("staging-load.py")),
               "--check-churn"]
        env = dict(STAGE_FIXED="verify", STAGE_VERIFY_ORDER="AAAA", STAGE_CADENCE_ORDER="FNNF")
        subprocess.run(cmd, env=env, check=True)
        for override in (dict(STAGE_VERIFY_ORDER="BAAB"), dict(STAGE_PRESSURE="yes"),
                         dict(STAGE_VERIFY_GROUP="4"), dict(STAGE_PUT_PROFILE="2"),
                         dict(STAGE_PHASE_STRIDE_MS="16000")):
            result = subprocess.run(cmd, env=env | override, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn(b"Traceback", result.stderr)

    def test_settle_only_before_first_idle_phase(self):
        pause = load["idle_settle"]
        for args in [(45, "ABBA", "", 0), (45, "BAAB", "", 0), (45, "", "", 0),
                     (45, "AAAA", "FMMF", 0), (45, "AAAA", "", 16000000000),
                     (44, "AAAA", "", 0), (45.0, "AAAA", "", 0)]:
            with self.assertRaises(ValueError):
                pause(*args)
        rows, phases = idle_trace(46_000_000_000, 15_000_000_000, settle_seconds=45)
        replay = load["verify_trace"]
        for window in (None, [0, 44_999_999_999], [0, 46_000_000_001]):
            phases[0]["settle_window_ns"] = window
            with self.assertRaisesRegex(ValueError, "settle"):
                replay(rows, phases, "AAAA", 3)
        phases[0]["settle_window_ns"] = [10, 45_000_000_011]
        report = replay(rows, phases, "AAAA", 3)
        self.assertIsNone(report["p95_within_5pct"])
        self.assertEqual(report["settle_elapsed_ns"], 45_000_000_001)
        rows[3].pop("settle_seconds")
        with self.assertRaisesRegex(ValueError, "inconsistent settle"):
            replay(rows, phases, "AAAA", 3)

    def test_settle_load_has_its_own_deadlines_and_cannot_overlap(self):
        for pairs, seconds in [(360, 0), (359, 45), (True, 45)]:
            with self.assertRaises(ValueError):
                load["settle_pairs"](pairs, seconds)
        rows, phases = idle_trace(46_000_000_000, 15_000_000_000,
                                  settle_seconds=45, settle_pairs=360)
        phases[0]["settle_window_ns"] = [0, 45_100_000_000]
        samples = [dict(due=t, put=t, put_end=t+10_000_000, get=t+10_000_000, end=t+12_000_000)
                   for t in range(0, 45_000_000_000, 125_000_000)]
        samples[-1]["end"] = 45_000_000_001
        phases[0]["settle_samples"] = samples
        replay = load["verify_trace"]
        report = replay(rows, phases, "AAAA", 3)
        self.assertEqual(report["settle_load"], dict(pairs=360, late=1, put_p95_ms=10, get_p95_ms=2))
        self.assertEqual(report["late"], 0)
        self.assertIsNone(report["p95_within_5pct"])
        samples[-1]["end"] = 45_100_000_001
        with self.assertRaisesRegex(ValueError, "invalid settle pair"):
            replay(rows, phases, "AAAA", 3)
        samples.pop()
        with self.assertRaisesRegex(ValueError, "incomplete settle load"):
            replay(rows, phases, "AAAA", 3)

    def test_phase_stride_rejects_drift_and_active_orders(self):
        stride = load["phase_stride"]
        for order in ("ABBA", "BAAB", ""):
            with self.assertRaises(ValueError):
                stride(16000, order, "")
        for ms in (16000, 16100):
            step = stride(ms, "AAAA", "")
            rows, phases = idle_trace(0, step, phase_stride_ms=ms)
            for phase in phases:
                phase["phase_stride_ns"] = step
            replay = load["verify_trace"]
            report = replay(rows, phases, "AAAA", 3)
            self.assertIsNone(report["p95_within_5pct"])
            self.assertEqual(report["phase_stride_ms"], ms)
            for sample in phases[2]["samples"]:
                for k in sample:
                    sample[k] += 1
            with self.assertRaisesRegex(ValueError, "inconsistent phase stride"):
                replay(rows, phases, "AAAA", 3)

    def test_cadence_control_is_idle_only_and_excludes_block_transitions(self):
        offset = load["pair_offset"]
        for timing, step in [("F", 0), ("M", 25), ("N", 1)]:
            self.assertEqual([offset(i+1, timing)-offset(i, timing) for i in range(120)],
                             ([(125-step)*1_000_000]*10 + [(125+step)*1_000_000]*10)*6)
        for order in ("BAAB", "ABBA", ""):
            with self.assertRaises(ValueError):
                load["cadence_order"]("FMMF", order)
        rows = intervals("AAAA")
        phases = []
        for phase, (row, arm) in enumerate(zip(rows, "MFFM", strict=True)):
            row.update(verify_group=3, verify_order="AAAA", workload="verify",
                       interval_ms=0, client="persistent", preflight_parallelism=8,
                       cli_workers=None, verify_probes=0, wait_ms=0, cadence_order="MFFM",
                       before=4 << 20, after=4 << 20, inserted_mib=0, evicted=0,
                       batches=0, late_start_only=0, late_slow_pair=0,
                       start_delay_max_ms=0, start_delay_p95_ms=0,
                       scheduled_pair_max_ms=12, scheduled_pair_p95_ms=12)
            samples = []
            for i in range(120):
                due = phase * 16_000_000_000 + offset(i, arm)
                samples.append(dict(due=due, put=due, put_end=due+10_000_000,
                                    get=due+10_000_000, end=due+12_000_000))
            phases.append(dict(samples=samples, fills=[], blocked_probes=[]))
        replay = load["verify_trace"]
        report = replay(rows, phases, "AAAA", 3)
        self.assertIsNone(report["p95_within_5pct"])
        self.assertNotIn("scheduled", report["comparisons"][0])
        groups = load["cadence_lags"](phases[0]["samples"], "M")
        self.assertEqual(groups["first"]["5"], dict(count=30, gap_ms=500, put=None, get=None,
                                                    put_centered=None, get_centered=None))
        self.assertEqual(groups["second"]["4"]["gap_ms"], 600)
        for row in rows:
            row["cadence_order"] = "NFFN"
        with self.assertRaises(ValueError):
            replay(rows, phases, "AAAA", 3)
        for row in rows:
            row["cadence_order"] = "MFFM"
        phases[0]["samples"][1]["due"] -= 1
        with self.assertRaises(ValueError):
            replay(rows, phases, "AAAA", 3)

    def test_cadence_lags_separate_block_drift_from_within_block_pattern(self):
        samples = []
        for i in range(120):
            t = load["pair_offset"](i, "N")
            end = t + 1000 + 50 * (i // 10)
            samples.append(dict(put=t, put_end=end, get=end, end=end+100+(i % 2)))
        for block in load["cadence_lags"](samples, "N").values():
            self.assertAlmostEqual(block["4"]["put"], 1)
            self.assertIsNone(block["4"]["put_centered"])
            self.assertAlmostEqual(block["4"]["get_centered"], 1)
            self.assertAlmostEqual(block["3"]["get_centered"], -1)

    def test_cli_affinity_needs_matching_commands_and_disables_gate(self):
        rows, phases = self.active_trace()
        replay = load["verify_trace"]
        for row in rows:
            row["cli_cpus"] = "0"
        with self.assertRaisesRegex(ValueError, "four workers"):
            replay(rows, phases, "BAAB", 3)
        for row in rows:
            row["cli_workers"] = 4
        for phase in phases:
            for f in phase["fills"]:
                f["cli_cpus"] = "0"
        report = replay(rows, phases, "BAAB", 3)
        self.assertEqual(report["cli_cpus"], "0")
        self.assertIsNone(load["order_gate"](report, rows))
        phases[3]["fills"][-1]["cli_cpus"] = "0-3"
        with self.assertRaisesRegex(ValueError, "inconsistent CLI CPUs"):
            replay(rows, phases, "BAAB", 3)

    def test_shift_changes_only_command_windows_and_disables_gate(self):
        shift = load["verify_shift"]
        for args in [(62, "AAAA", 3), (62, "ABBA", 1), (61, "BAAB", 3), (62.0, "BAAB", 3)]:
            with self.assertRaises(ValueError):
                shift(*args)
        ns = shift(62, "BAAB", 3)
        self.assertEqual([load["scheduled_window"](i, 3, ns) for i in (0, 1)], [3, 0])
        rows, phases = self.active_trace()
        for row in rows:
            row["verify_shift_ms"] = 62
        replay = load["verify_trace"]
        with self.assertRaisesRegex(ValueError, "batch or timing"):
            replay(rows, phases, "BAAB", 3)
        for phase in phases:
            for fill in phase["fills"]:
                for k in ("due", "start", "end"):
                    fill[k] += ns
        report = replay(rows, phases, "BAAB", 3)
        self.assertIsNone(load["order_gate"](report, rows))
        self.assertEqual(report["verify_shift_ms"], 62)
        del rows[1]["verify_shift_ms"]
        with self.assertRaisesRegex(ValueError, "inconsistent verify shift"):
            replay(rows, phases, "BAAB", 3)

    def active_trace(self):
        order = "BAAB"
        rows = intervals(order)
        phases = []
        cursor = 0
        for phase, row in enumerate(rows):
            origin = phase * 16_000_000_000
            fills = []
            if row["enabled"]:
                for i in range(10):
                    due = origin + i * 1_410_000_000
                    fills.append(dict(batch=cursor, mode="verify", inserted=0, wait_ms=0,
                                      due=due, start=due, end=due + 100))
                    cursor = (cursor + 3) % 4
            row.update(verify_group=3, verify_order=order, workload="verify",
                       interval_ms=0, client="persistent", preflight_parallelism=8,
                       cli_workers=None, verify_probes=0, wait_ms=0,
                       before=4 << 20, after=4 << 20, inserted_mib=0, evicted=0,
                       batches=len(fills), late_start_only=0, late_slow_pair=0,
                       start_delay_max_ms=0, start_delay_p95_ms=0,
                       scheduled_pair_max_ms=12, scheduled_pair_p95_ms=12)
            samples = [dict(due=t, put=t, put_end=t + 10_000_000,
                            get=t + 10_000_000, end=t + 12_000_000)
                       for t in range(origin, origin + 15_000_000_000, 125_000_000)]
            phases.append(dict(samples=samples, fills=fills, blocked_probes=[]))
        return rows, phases

    def test_replay_rejects_mismatched_summaries_and_batch_order(self):
        order = "BAAB"
        rows, phases = self.active_trace()
        replay = load["verify_trace"]
        self.assertTrue(replay(rows, phases, order, 3)["p95_within_5pct"])
        for obj, key in [(phases[0]["samples"][0], "put"), (phases[0]["fills"][0], "end")]:
            original = obj[key]
            obj[key] = float(original)
            with self.assertRaisesRegex(ValueError, "timestamp"):
                replay(rows, phases, order, 3)
            obj[key] = original
        for i, data in enumerate(phases):
            base = dict(attempts=601*i, conflicts=0, unknown_retries=0, exhausted=0)
            data.update(txn_start=base, txn_end=base | dict(attempts=601*i+600))
        report = replay(rows, phases, order, 3)
        self.assertTrue(report["p95_within_5pct"])
        self.assertEqual([p["total"]["attempts"] for p in report["gateway_transactions"]], [600]*4)
        phases[2]["txn_start"]["attempts"] -= 2
        with self.assertRaisesRegex(ValueError, "reset between phases"):
            replay(rows, phases, order, 3)
        for data in phases:
            del data["txn_start"], data["txn_end"]
        for row, data in zip(rows, phases, strict=True):
            a = dict(at_ns=data["samples"][0]["due"], child_cpu_s=0, stall_us={"io_full": 0})
            b = dict(at_ns=a["at_ns"]+15_000_000_000, child_cpu_s=.5, stall_us={"io_full": 15000})
            data.update(pressure_snapshots=[a, b], put_start=snapshot(0), put_end=snapshot(120))
            row.update(pressure=load["pressure_delta"](a, b),
                       mean_ms_per_put=load["put_means"](snapshot(0), snapshot(120), 120))
        self.assertTrue(replay(rows, phases, order, 3)["p95_within_5pct"])
        for obj, key in [(rows[0]["pressure"], "child_cpu_ms"),
                         (rows[1], "start_delay_max_ms"), (rows[2], "scheduled_pair_p95_ms"),
                         (phases[1]["pressure_snapshots"][0], "at_ns"),
                         (rows[2]["mean_ms_per_put"], "commit"),
                         (phases[3]["put_end"]["append"], "count")]:
            obj[key] += 1
            with self.assertRaises(ValueError):
                replay(rows, phases, order, 3)
            obj[key] -= 1
        first, last = phases[1]["pressure_snapshots"]
        first["at_ns"] -= 1_000_000_001
        rows[1]["pressure"] = load["pressure_delta"](first, last)
        with self.assertRaisesRegex(ValueError, "pressure snapshot mismatch"):
            replay(rows, phases, order, 3)
        first["at_ns"] += 1_000_000_001
        rows[1]["pressure"] = load["pressure_delta"](first, last)
        for row in rows:
            row["cli_nice"] = 10
        with self.assertRaises(ValueError):
            replay(rows, phases, order, 3)
        for data in phases:
            for command in data["fills"]:
                command["cli_nice"] = 10
        self.assertEqual(replay(rows, phases, order, 3)["cli_nice"], 10)
        with self.assertRaises(ValueError):
            replay(rows, [phases[0], phases[2], phases[1], phases[3]], order, 3)
        for obj, key in [(rows[1], "get"), (rows[2], "late"), (rows[0], "after"),
                         (rows[2], "interval_ms"), (rows[3], "verify_probes"), (rows[1], "cli_nice"),
                         (phases[3]["fills"][0], "batch"), (phases[0]["fills"][1], "due")]:
            obj[key] += 1
            with self.assertRaises(ValueError):
                replay(rows, phases, order, 3)
            obj[key] -= 1
        for row, data in zip(rows, phases, strict=True):
            row["put_profile"] = True
            data.update(put_start=snapshot(0), put_end=snapshot(120))
            for i, sample in enumerate(data["samples"]):
                sample.update(scrape_start=sample["end"], scrape_end=sample["end"] + 1000,
                              put_counters=snapshot(i+1))
        self.assertIsNone(replay(rows, phases, order, 3)["p95_within_5pct"])
        def get_counts(n):
            return {k: dict(count=n, sum=n * .0005) for k in ("describe", "map", "chunk")}
        for row, data in zip(rows, phases, strict=True):
            row["get_profile"] = True
            data.update(get_start=get_counts(0), get_end=get_counts(120))
            for i, sample in enumerate(data["samples"]):
                sample["get_counters"] = get_counts(i+1)
        self.assertTrue(replay(rows, phases, order, 3)["get_profile"])
        self.assertEqual(load["get_trace"](phases[0])[119]["chunk"], 500_000)
        first = phases[0]["samples"][0]["get_counters"]
        for key, value in (("count", 2), ("sum", .002)):
            saved = first["chunk"][key]
            first["chunk"][key] = value
            with self.assertRaises(ValueError):
                replay(rows, phases, order, 3)
            first["chunk"][key] = saved
        phases[0]["get_end"] = get_counts(121)
        with self.assertRaises(ValueError):
            replay(rows, phases, order, 3)
        phases[0]["get_end"] = get_counts(120)
        del rows[2]["put_profile"]
        with self.assertRaises(ValueError):
            replay(rows, phases, order, 3)

    def test_scheduled_tails_follow_shift_and_each_phases_own_rank(self):
        a = [dict(put=0, put_end=10, get=10, end=30) for _ in range(120)]
        b = [dict(put=0, put_end=10, get=10, end=50) for _ in range(120)]
        a[34]["end"] += 2
        b[12]["end"] += 1
        cohorts = load["scheduled_tails"](a, b)
        self.assertEqual(cohorts[1]["slots"], [0, 34, 68, 79])
        self.assertEqual(cohorts[1]["get"], dict(test_above_p95=1, baseline_above_p95=0,
                                                 delta_ns=[-20, -18, -20, -20]))
        self.assertNotIn(113, [i for row in cohorts for i in row["slots"]])
        shifted = load["scheduled_tails"](a, b, 62_000_000)
        self.assertEqual(shifted[1]["slots"], [12, 46, 57, 91])
        self.assertEqual(shifted[1]["get"]["baseline_above_p95"], 1)
        self.assertIn(0, shifted[0]["slots"])
        self.assertIn(1, cohorts[3]["slots"])

    def test_scheduled_slots_ignore_backlog_and_final_idle_tail(self):
        def samples(origin):
            return [dict(due=origin + i * 125_000_000, put=1, put_end=2, get=3, end=4)
                    for i in range(120)]
        a, b = samples(1000), samples(3000)
        a[0].update(put=500_000_001, put_end=500_000_002, get=500_000_003, end=500_009_004)
        # Slot 113 falls 25 ms after a hypothetical eleventh command.
        b[113]["put_end"] += 111000
        compare_slots = load["scheduled_deltas"]
        result = compare_slots(a, b, 3)
        self.assertEqual(result["first_100ms"]["count"], 9)
        self.assertEqual([result[k]["count"] for k in ("100_to_200ms", "200_to_300ms", "later")],
                         [7, 8, 96])
        self.assertEqual(result["first_100ms"]["mean_delta_us"]["get"], 1)
        self.assertEqual(result["rest"]["mean_delta_us"]["put"], -1)
        b[10]["due"] += 1
        with self.assertRaises(ValueError):
            compare_slots(a, b, 3)

    def test_put_profile_rejects_extra_writes_and_counter_resets(self):
        trace = load["put_trace"]
        samples = [dict(put=t, put_end=t+2_000_000, end=t+5_000_000,
                        scrape_start=t+6_000_000, scrape_end=t+7_000_000,
                        put_counters=snapshot(i+2)) for i, t in enumerate((0, 10_000_000))]
        data = dict(put_start=snapshot(1), samples=samples, put_end=snapshot(3))
        self.assertEqual([v["commit"] for v in trace(data)], [1_000_000, 1_000_000])
        with self.assertRaises(ValueError):
            trace(dict(data, put_end=snapshot(4)))
        for key, value in (("count", 3), ("sum", 0), ("sum", float("nan"))):
            counters = snapshot(2)
            counters["append"][key] = value
            with self.assertRaises(ValueError):
                trace(dict(data, samples=[dict(samples[0], put_counters=counters), samples[1]]))
        for change in (dict(scrape_end=10_000_001), dict(put_end=999_999)):
            with self.assertRaises(ValueError):
                trace(dict(data, samples=[samples[0] | change, samples[1]]))

    def test_gateway_transaction_scrapes_separate_tail_activity_and_resets(self):
        parse = load["gateway_transactions"]
        activity = load["transaction_activity"]
        base = dict(attempts=2**54, conflicts=7, unknown_retries=1, exhausted=0)
        text = "".join(f"arca_gateway_meta_txn_{k}_total {v}\n" for k, v in base.items())
        self.assertEqual(parse(text), base)
        for broken in (text + text, text.replace(" 7", " -7"), text.split("\n", 1)[1]):
            with self.assertRaises(ValueError):
                parse(broken)
        a = base | dict(attempts=base["attempts"]+4)
        b = a | dict(attempts=a["attempts"]+5, conflicts=8)
        end = b | dict(attempts=b["attempts"]+1, unknown_retries=2)
        data = dict(txn_start=base, txn_end=end,
                    samples=[dict(txn_counters=a), dict(txn_counters=b)])
        result = activity(data, True)
        self.assertEqual(result["attempts_by_slot"], [4, 5])
        self.assertEqual(result["retry_slots"], [1])
        self.assertEqual(result["after_last"]["unknown_retries"], 1)
        self.assertEqual(result["total"], dict(attempts=10, conflicts=1, unknown_retries=1, exhausted=0))
        self.assertEqual(activity(data | dict(samples=[{}, {}]), False), dict(total=result["total"]))
        for invalid in (None, base | dict(attempts=0), base | dict(conflicts=True)):
            data["samples"][0]["txn_counters"] = invalid
            with self.assertRaises(ValueError):
                activity(data, True)

    def test_put_drift_keeps_order_and_undefined_correlations(self):
        drift = load["put_drift"]
        values = [dict(begin_put=i * 1_000_000, append=120-i, commit=1, shard_write=2,
                       total=i * 1_000_000 + 300) for i in range(120)]
        result = drift(values)
        self.assertEqual(result["p95_ms"]["begin_put"], 113)
        means = result["scheduled_second_mean_ms"]["begin_put"]
        self.assertEqual((len(means), means[0], means[-1]), (15, 3.5, 115.5))
        self.assertEqual(result["slot_mod4_mean_ms"]["begin_put"],
                         [[18, 19, 20, 21], [58, 59, 60, 61], [98, 99, 100, 101]])
        self.assertAlmostEqual(result["begin_correlation"]["append"], -1)
        self.assertIsNone(result["begin_correlation"]["commit"])
        for row in values:
            row["begin_put"] %= 4_000_000
        periodic = drift(values)
        self.assertAlmostEqual(periodic["begin_lag"]["4"], 1)
        self.assertLess(periodic["begin_lag"]["1"], 0)
        wall = load["slot_lags"]
        self.assertIsNone(wall([1] * 120)["12"])
        # An isolated spike at the end must not pair with the first slot.
        self.assertIsNone(wall([1] * 119 + [2])["1"])
        self.assertEqual(len(wall(list(range(120)))), 12)
        with self.assertRaises(ValueError):
            drift(values[:-1])

    def test_http_breakdown_uses_wall_rank_and_one_request(self):
        breakdown = load["http_breakdown"]
        rows = [dict(get=10, get_ns=8, get_http=(13, 17), end=20) for _ in range(18)]
        rows += [dict(get=10, get_ns=30, get_http=(20, 43), end=45),
                 dict(get=10, get_ns=9, get_http=(45, 47), end=50)]
        result = breakdown(rows, "get")
        self.assertEqual((result["sample"], result["wall_ns"]), (18, 35))
        self.assertEqual(result["parts_ns"], dict(before_send=5, send=5, response_headers=23, body=2))
        for invalid in ((14, 30), (25, 24), (25, 46)):
            with self.assertRaises(ValueError):
                breakdown([dict(rows[-2], get_http=invalid)], "get")

    def test_opening_commit_is_nested_and_requires_matching_attempt_coverage(self):
        means = load["put_means"]
        before = snapshot(10) | dict(begin_commit=dict(count=10, sum=.004))
        after = snapshot(12) | dict(begin_commit=dict(count=12, sum=.0055))
        result = means(before, after, 2)
        self.assertEqual((result["begin_put"], result["begin_commit"], result["begin_other"]),
                         (1, .75, .25))
        self.assertNotIn("begin_other", means(snapshot(10), snapshot(12), 2))
        for bad in [snapshot(12), after | dict(begin_commit=dict(count=13, sum=.0055)),
                    after | dict(begin_commit=dict(count=12, sum=.006000001))]:
            with self.assertRaises(ValueError):
                means(before, bad, 2)

    def test_append_commit_is_nested_and_absent_on_older_gateways(self):
        means = load["put_means"]
        start = snapshot(10) | dict(begin_commit=dict(count=10, sum=.004))
        end = snapshot(12) | dict(begin_commit=dict(count=12, sum=.0055))
        self.assertNotIn("append_other", means(start, end, 2))
        start["append_commit"] = dict(count=10, sum=.003)
        with self.assertRaises(ValueError):
            means(start, end, 2)
        end["append_commit"] = dict(count=12, sum=.0048)
        row = means(start, end, 2)
        self.assertEqual((row["append"], row["append_commit"], row["append_other"]), (1, .9, .1))
        self.assertEqual(row["begin_other"], .25)
        for bad in (dict(count=11, sum=.0048), dict(count=12, sum=.005000001)):
            with self.assertRaises(ValueError):
                means(start, end | dict(append_commit=bad), 2)

    def test_put_rank_components_follow_wall_not_commit_rank(self):
        split = load["put_rank_components"]
        samples = [dict(put=10, put_end=110) for _ in range(120)]
        samples[0]["put_end"] = 130
        row = dict(begin_put=40, begin_commit=35, append=20, append_commit=15,
                   shard_write=10, commit=20, total=95)
        trace = [row] * 120
        trace[0] = dict(row, begin_commit=20, commit=30, total=105)
        trace[119] = dict(row, begin_commit=20)
        result = split(samples, trace)
        self.assertEqual(result["slots"], [114, 115, 116, 117, 118, 119, 0])
        tail = result["tail"]
        self.assertEqual(sum(tail["sum_ns"].values()), 720)
        self.assertEqual(tail["sum_ns"]["append_other"], 35)
        self.assertEqual(tail["largest"]["begin_commit"], 5)
        self.assertEqual(tail["largest"]["publication"], 1)
        self.assertEqual(tail["largest"]["tie"], 1)
        self.assertEqual(sum(result["all"]["sum_ns"].values()), 12020)
        for bad in (dict(total=89), dict(append_commit=21), dict(total=101)):
            trace[1] = dict(row, **bad)
            with self.assertRaisesRegex(ValueError, "inconsistent single-chunk"):
                split(samples, trace)

    def test_gateway_sensitivity_keeps_new_exceedances_and_uses_operation_starts(self):
        sensitivity = load["gateway_sensitivity"]
        samples = [dict(get=200*i, end=200*i+(110 if i < 7 else 100)) for i in range(120)]
        test = dict(samples=samples, fills=[dict(start=0, end=1400)])
        base = dict(samples=[dict(get=0, end=100)] * 120)
        a = [dict(describe=25, map=5, chunk=40)] * 120
        b = a.copy()
        b[0] = dict(a[0], chunk=30)
        b[7] = dict(a[7], chunk=46)
        result = sensitivity(test, base, "get", a, b, 105)
        self.assertEqual(result["all"]["chunk"],
                         dict(p95_minus_limit_ns=1, moved_under=1, moved_over=1))
        self.assertEqual(result["running_at_start"]["chunk"]["p95_minus_limit_ns"], -5)
        self.assertEqual(result["idle_at_start"]["chunk"]["moved_over"], 1)
        self.assertEqual(result["all"]["residual"]["moved_under"], 6)
        b[8] = dict(a[8], chunk=74)
        with self.assertRaisesRegex(ValueError, "inconsistent GET"):
            sensitivity(test, base, "get", a, b, 105)

    def test_gateway_sensitivity_separates_nested_put_timers_on_idle_controls(self):
        samples = [dict(put=0, put_end=110 if i < 7 else 100) for i in range(120)]
        test = dict(samples=samples, fills=[])
        base = dict(samples=[dict(put=0, put_end=100)] * 120)
        row = dict(begin_put=40, begin_commit=35, append=20, append_commit=15,
                   shard_write=10, commit=20, total=95)
        a = [row] * 120
        b = a.copy()
        b[0] = dict(row, begin_commit=25, begin_put=30, total=85)
        result = load["gateway_sensitivity"](test, base, "put", a, b, 105)
        self.assertEqual(list(result), ["all"])
        self.assertEqual(result["all"]["begin_commit"]["p95_minus_limit_ns"], -5)
        self.assertEqual(result["all"]["begin_other"]["p95_minus_limit_ns"], 5)
        self.assertEqual(result["all"]["residual"]["moved_under"], 6)

    def test_commit_sensitivity_reorders_all_slots_including_new_exceedances(self):
        sensitivity = load["commit_sensitivity"]
        samples = [dict(put=0, put_end=110 if i < 7 else 100) for i in range(120)]
        active = [dict(total=90, begin_commit=20, append_commit=10)] * 120
        idle = active.copy()
        idle[0] = dict(active[0], begin_commit=15)  # lands on the limit
        idle[1] = dict(active[1], begin_commit=17, append_commit=8)
        idle[80] = dict(active[80], begin_commit=26)  # previously fast
        result = sensitivity(samples, active, idle, 105)
        self.assertEqual(result["begin_commit"],
                         dict(p95_minus_limit_ns=1, moved_under=1, moved_over=1))
        self.assertEqual(result["append_commit"]["p95_minus_limit_ns"], 3)
        self.assertEqual(result["both"],
                         dict(p95_minus_limit_ns=0, moved_under=2, moved_over=1))
        with self.assertRaises(ValueError):
            sensitivity(samples, active, idle[:-1], 105)
        idle[5] = dict(active[5], total=29)
        with self.assertRaisesRegex(ValueError, "exceed PUT total"):
            sensitivity(samples, active, idle, 105)

    def test_opening_deltas_use_matched_slots_and_do_not_count_commit_twice(self):
        data = dict(samples=[dict(put=t, put_end=t+20) for t in (0, 30, 60)],
                    fills=[dict(start=10, end=30)])
        ref = dict(samples=[dict(put=0, put_end=t) for t in (15, 24, 10)])
        active = [dict(begin_put=10, begin_commit=9)] * 3
        idle = [dict(begin_put=8, begin_commit=5), dict(begin_put=13, begin_commit=10)]
        groups = load["opening_deltas"](data, ref, active, idle, [0, 1])
        self.assertEqual(groups["overlap"], dict(count=1, wall_ns=5, begin_commit_ns=4,
                                                 begin_other_ns=-2, rest_ns=3))
        self.assertEqual(groups["outside"], dict(count=1, wall_ns=-4, begin_commit_ns=-1,
                                                 begin_other_ns=-2, rest_ns=-1))

    def test_lag_components_split_cross_terms_without_double_counting(self):
        split = load["lag4_components"]
        x = [i % 4 for i in range(120)]
        wall = [10 + n for n in x]
        parts = dict(growing=[2 * n for n in x], shrinking=[10 - n for n in x])
        result = split(wall, parts)
        self.assertAlmostEqual(result["growing"], 2)
        self.assertAlmostEqual(result["shrinking"], -1)
        self.assertIsNone(split([10] * 120, {"flat": [10] * 120}))
        with self.assertRaises(ValueError):
            split(wall, dict(parts, extra=[1] * 120))
        samples = [dict(put=0, put_end=w, put_ns=w-1, put_http=(2, w-1)) for w in wall]
        trace = [dict(begin_put=n, total=n+4) for n in x]
        report = load["put_lag4"](samples, trace)
        for key, name in (("http", "response_headers"), ("gateway", "begin_put")):
            self.assertAlmostEqual(report[key][name], 1)
            self.assertAlmostEqual(sum(report[key].values()), 1)
        self.assertNotIn("opening", report)
        for row in trace:
            row["begin_commit"] = row["begin_put"]
        opening = load["put_lag4"](samples, trace)["opening"]
        self.assertAlmostEqual(opening["begin_commit"], 1)
        self.assertAlmostEqual(opening["begin_other"], 0)
        self.assertAlmostEqual(sum(opening.values()), 1)
        self.assertNotIn("commit_waits", load["put_lag4"](samples, trace))
        for row in trace:
            row["append_commit"] = 3 - row["begin_commit"]
        waits = load["put_lag4"](samples, trace)["commit_waits"]
        self.assertAlmostEqual(waits["begin_commit"], 1)
        self.assertAlmostEqual(waits["append_commit"], -1)
        self.assertAlmostEqual(sum(waits.values()), 1)
        trace[-1]["total"] = 100
        with self.assertRaises(ValueError):
            load["put_lag4"](samples, trace)

    def test_tail_counts_keep_ties_and_match_control_slots(self):
        # 101 ns * 1.05 = 106.05 ns. Exactly six slower samples still pass.
        control = [dict(get=10, end=111) for _ in range(120)]
        control[0]["end"] = 117
        test = [dict(get=0, end=106) for _ in control]
        for i in range(6):
            test[i]["end"] = 107
        counts = load["tail_counts"]
        result = counts(test, control, 3, "get")
        self.assertEqual(result["p95_minus_limit_ns"], 0)
        self.assertEqual((result["limit_ns"], result["allowed"], result["over"]), (106, 6, 6))
        self.assertEqual(result["windows"]["first_100ms"],
                         dict(count=9, test_over=1, baseline_over=1, both_over=1))
        test[113]["end"] += 1
        failed = counts(test, control, 3, "get")
        self.assertEqual(failed["p95_minus_limit_ns"], 1)
        self.assertEqual(failed["over"], 7)
        slots = failed["slot_mod4"]
        self.assertEqual([s["count"] for s in slots], [30]*4)
        self.assertEqual([s["test_over"] for s in slots], [2, 3, 1, 1])
        self.assertEqual([s["baseline_over"] for s in slots], [1, 0, 0, 0])
        self.assertEqual([s["delta_ns"] for s in slots], [146, 153, 151, 151])
        self.assertEqual(failed["windows"]["rest"]["test_over"], 6)

    def test_rank_reduction_preserves_strict_boundary_and_chooses_cheapest_slots(self):
        counts = load["tail_counts"]
        def samples(values):
            return [dict(get=0, end=v) for v in values]

        # Equality passes. The control must reach 99, not 100, to flip it.
        base = samples([99]*112 + [101, 100, 101] + [200]*5)
        test = samples([105]*120)
        result = counts(test, base, 3, "get")["rank_reduction"]
        self.assertEqual(result, dict(side="baseline", target_ns=99,
                                      slots=[113, 112], reduction_ns=3))
        for i in result["slots"]:
            base[i]["end"] = 99
        self.assertEqual(counts(test, base, 3, "get")["p95_minus_limit_ns"], 2)
        test = samples([103]*112 + [107, 104, 105] + [200]*5)
        result = counts(test, base, 3, "get")["rank_reduction"]
        self.assertEqual(result, dict(side="test", target_ns=103,
                                      slots=[113, 114], reduction_ns=3))
        for i in result["slots"]:
            test[i]["end"] = 103
        self.assertEqual(counts(test, base, 3, "get")["p95_minus_limit_ns"], 0)
        self.assertIsNone(counts(samples([1]*120), base, 3, "get")["rank_reduction"])

    def test_rank_reduction_caps_each_http_component_per_slot(self):
        def sample(send, headers, body):
            duration = send + headers + body
            return dict(get=0, end=duration, get_ns=duration, get_http=[send, send+headers])

        base = [sample(20, 60, 20) for _ in range(120)]
        test = base[:112] + [sample(19, 68, 20), sample(30, 55, 25)] + [sample(50, 70, 40)]*6
        result = load["tail_counts"](test, base, 3, "get")["rank_reduction"]
        self.assertEqual(result["slots"], [112, 113])
        self.assertEqual(result["reduction_ns"], 7)
        self.assertEqual(result["http_cover_ns"],
                         dict(before_send=0, send=5, response_headers=2, body=5))

    def test_quiet_span_excludes_work_in_gaps_and_counts_strict_excesses(self):
        base = [dict(get=i*1000, end=i*1000+100) for i in range(120)]
        test = [dict(s) for s in base]
        for i in [0, 1, 2, 3, 4, 5, 6, 9, 10, 11, 12, 13, 14, 16]:
            test[i]["end"] += 6
        test[15]["end"] += 5  # exactly at the limit
        counts = load["tail_counts"]
        self.assertEqual(counts(test, base, 3, "get")["quiet_excess_span"],
                         dict(slots=list(range(7)), elapsed_ns=6106))
        fills = [dict(start=3200, end=9000), dict(start=16106, end=17000)]
        row = counts(test, base, 3, "get", fills)
        self.assertEqual(row["quiet_excess_span"],
                         dict(slots=[9, 10, 11, 12, 13, 14, 16], elapsed_ns=7106))
        fills[1]["probe"] = 15500
        row = counts(test, base, 3, "get", fills)
        self.assertIsNone(row["quiet_excess_span"])
        self.assertGreater(row["outside_minimum"]["count"], 0)

    def test_outside_minimum_keeps_rank_and_discounts_all_overlapping_requests(self):
        base = [dict(get=i*1000, end=i*1000+101) for i in range(120)]
        samples = [dict(s) for s in base]
        for i, excess in enumerate([5, 2, 2, 1, 9, 8, 4, 6, 3, 7]):
            samples[i]["end"] = samples[i]["get"] + 106 + excess
        counts = load["tail_counts"]
        # Discount the first and fourth requests; the endpoint touch
        # on the second leaves both 2 ns excesses outside.
        fills = [dict(start=100, end=1000), dict(start=3000, end=3001)]
        result = counts(samples, base, 3, "get", fills)
        self.assertEqual(result["outside_minimum"], dict(count=2, reduction_ns=4))
        self.assertEqual(result["over"], 10)
        fills.append(dict(start=4000, end=6000))
        self.assertEqual(counts(samples, base, 3, "get", fills)["outside_minimum"],
                         dict(count=0, reduction_ns=0))
        self.assertNotIn("outside_minimum", counts(samples, base, 3, "get"))

    def test_extension_only_credits_past_commands_and_keeps_the_six_exceptions(self):
        base = [dict(get=i*1000, end=i*1000+100) for i in range(120)]
        test = [dict(s) for s in base]
        for i in range(9):
            test[i]["end"] += 6
        def extension(fills):
            return load["tail_counts"](test, base, 3, "get", fills)["minimum_extension_ns"]
        # Six misses before launch, one overlapping, two after the end.
        self.assertEqual(extension([dict(start=6100, end=7000)]), 1001)
        self.assertEqual(extension([dict(start=6100, end=8000)]), 1)
        self.assertEqual(extension([dict(start=6100, end=8001)]), 0)
        self.assertIsNone(extension([dict(start=6106, end=9000)]))
        # A later command can cover the last request before the first
        # command's extension reaches it.
        self.assertEqual(extension([dict(start=6100, end=7000), dict(start=7500, end=7999)]), 2)

    def test_metadata_priority_is_validated_and_consistent_across_phases(self):
        import os
        old = os.environ.get("STAGE_CLI_PRIORITY")
        try:
            for value, fixed, ok in [("normal", "", True), ("background", "verify", True),
                                     ("background", "fill", True), ("background", "plan", False),
                                     ("batch", "verify", False)]:
                os.environ["STAGE_CLI_PRIORITY"] = value
                if ok:
                    self.assertEqual(load["metadata_priority"](fixed), value)
                else:
                    with self.assertRaises(ValueError):
                        load["metadata_priority"](fixed)
        finally:
            if old is None:
                os.environ.pop("STAGE_CLI_PRIORITY", None)
            else:
                os.environ["STAGE_CLI_PRIORITY"] = old
        rows, phases = idle_trace(0, 15_000_000_000, cli_priority="background")
        self.assertEqual(load["verify_trace"](rows, phases, "AAAA", 3)["cli_priority"], "background")
        rows[2]["cli_priority"] = "normal"
        with self.assertRaisesRegex(ValueError, "metadata priority"):
            load["verify_trace"](rows, phases, "AAAA", 3)
        rows, phases = idle_trace(0, 15_000_000_000)
        self.assertNotIn("cli_priority", load["verify_trace"](rows, phases, "AAAA", 3))

    def test_command_overlap_is_half_open_and_specific_to_each_operation(self):
        baseline = [dict(put=i*100, put_end=i*100+10, get=i*100+10, end=i*100+20)
                    for i in range(120)]
        test = [dict(s) for s in baseline]
        test[1].update(put_end=130, get=130, end=140)
        baseline[2].update(end=225)
        fills = [dict(start=10, end=100), dict(start=101, end=110),
                 dict(start=120, end=130), dict(start=210, end=211)]
        counts = load["tail_counts"]
        put = counts(test, baseline, 3, "put", fills)
        get = counts(test, baseline, 3, "get", fills)
        self.assertEqual(put["command_overlap"], dict(count=1, test_over=1, baseline_over=0))
        self.assertEqual([s["overlap_over"] for s in put["slot_mod4"]], [0, 1, 0, 0])
        self.assertEqual(get["command_overlap"], dict(count=2, test_over=0, baseline_over=1))
        self.assertEqual(put["command_timing"]["starts_during"]["delta_ns"], 20)
        self.assertEqual(get["command_timing"]["active_under_100ms"]["delta_ns"], -5)
        self.assertEqual(get["command_timing"]["none"]["count"], 118)
        self.assertEqual(put["over"], counts(test, baseline, 3, "put")["over"])

    def test_command_state_uses_last_end_and_not_request_duration(self):
        ms = 1_000_000
        fills = [dict(start=ms, end=2*ms), dict(start=502*ms, end=503*ms)]
        state = load["command_state_at_start"]
        self.assertEqual(state(0, []), "no_commands")
        self.assertEqual([state(t, fills) for t in (0, ms, 2*ms, 127*ms-1,
                                                    127*ms, 502*ms-1, 502*ms,
                                                    503*ms, 1003*ms)],
                         ["before_first", "running", "after_under_125ms", "after_under_125ms",
                          "after_125_to_500ms", "after_125_to_500ms", "running",
                          "after_under_125ms", "after_500ms_or_more"])
        base = [dict(get=i*125*ms, end=i*125*ms+10) for i in range(120)]
        test = [dict(s) for s in base]
        test[4]["end"] = 504*ms
        result = load["tail_counts"](test, base, 3, "get", fills)["command_state"]
        # Slots 2–4 and 6–8. Only slot 4 runs into the next command.
        self.assertEqual(result["after_125_to_500ms"],
                         dict(count=6, test_over=1, baseline_over=0, delta_ns=4*ms-10,
                              starts_during=1))
        self.assertEqual(sum(s["count"] for s in result.values()), 120)

    def test_command_age_is_distinct_from_pair_schedule(self):
        samples = [dict(get=i*125_000_000+10, end=i*125_000_000+20) for i in range(120)]
        fills = [dict(start=25_000_010, end=250_000_010),
                 dict(start=250_000_011, end=375_000_020)]
        split = load["tail_counts"](samples, samples, 3, "get", fills)["command_timing"]
        self.assertEqual(split["active_longer"]["count"], 2)
        self.assertEqual(split["active_longer"]["scheduled_first_100ms"], 0)
        self.assertEqual(split["starts_during"]["count"], 1)
        self.assertEqual(sum(v["count"] for v in split.values()), 120)
        self.assertEqual(sum(v["scheduled_first_100ms"] for v in split.values()), 9)

    def test_tail_parts_use_matching_slots_and_preserve_negative_deltas(self):
        base = [dict(put=0, put_end=100, put_ns=90, put_http=[20, 80]) for _ in range(120)]
        test = [dict(s) for s in base]
        test[0].update(put_end=120, put_ns=115, put_http=[15, 110])
        test[12].update(put_end=110, put_ns=100, put_http=[20, 90])
        counts = load["tail_counts"]
        first = counts(test, base, 3, "put")["windows"]["first_100ms"]
        self.assertEqual(first["test_over"], 2)
        self.assertEqual(first["test_over_http_delta_ns"],
                         dict(before_send=-5, send=0, response_headers=45, body=-10))
        del test[-1]["put_http"]
        with self.assertRaises(ValueError):
            counts(test, base, 3, "put")

    def test_header_substitution_reranks_fast_slots_and_uses_half_open_starts(self):
        base = [dict(get=i*200, end=i*200+100, get_ns=100,
                     get_http=[i*200+10, i*200+90]) for i in range(120)]
        test = [dict(s) for s in base]
        for i in range(7):
            test[i].update(end=i*200+110, get_ns=110, get_http=[i*200+10, i*200+100])
        # A fast request with a slower send crosses the other way when
        # its short header wait is replaced by the reference wait.
        test[7]["get_http"] = [1430, 1490]
        counts = load["tail_counts"](test, base, 3, "get", [dict(start=1200, end=1400)])
        self.assertEqual(counts["p95_minus_limit_ns"], 5)
        sensitivity = counts["http_sensitivity"]
        self.assertEqual(sensitivity["response_headers"],
                         dict(p95_minus_limit_ns=-5, moved_under=7, moved_over=1))
        self.assertEqual(sensitivity["headers_running_at_start"],
                         dict(p95_minus_limit_ns=-5, moved_under=1, moved_over=0))
        self.assertEqual(sensitivity["headers_idle_at_start"],
                         dict(p95_minus_limit_ns=-5, moved_under=6, moved_over=1))
        self.assertEqual(sensitivity["send"]["p95_minus_limit_ns"], 5)

    def test_http_command_state_uses_start_not_response_time(self):
        rows = [dict(get=i*100, end=i*100+20, get_ns=19, get_http=[i*100+5, i*100+15])
                for i in range(120)]
        test = [dict(row) for row in rows]
        test[1].update(end=125, get_ns=24, get_http=[105, 120])
        fills = [dict(start=10, stdout_ready_ns=200, reaped_ns=300, end=400)]
        counts = load["tail_counts"]
        result = counts(test, rows, 3, "get", fills)["command_http"]
        self.assertEqual(result["idle_at_start"]["count"], 117)
        self.assertEqual(result["before_stdout"]["delta_ns"]["response_headers"], 5)
        self.assertEqual(result["before_stdout"]["test_over"], 1)
        for key in ("output_to_exit", "after_exit"):
            self.assertEqual(result[key]["count"], 1)
        fills[0]["reaped_ns"] = 199
        with self.assertRaises(ValueError):
            counts(test, rows, 3, "get", fills)
        del fills[0]["reaped_ns"]
        with self.assertRaises(ValueError):
            counts(test, rows, 3, "get", fills)

    def test_execution_bounds_leave_unmeasured_time_unassigned(self):
        classify = load["execution_state"]
        command = dict(start=123, stdout_ready_ns=30123,
                       timings_us=dict(metadata_open=1, backend_open=2, preflight=3,
                                       execution=16, backend_shutdown=2))
        # Execution may start at 6..12 us and end at 22..28 us.
        for offset, state in [(5999, "before_execution"), (6000, "uncertain"),
                              (11999, "uncertain"), (12000, "in_execution"),
                              (21999, "in_execution"), (22000, "uncertain"),
                              (28000, "after_execution")]:
            self.assertEqual(classify(command, 123 + offset), state)
        for start, end, state in [(0, 6000, "before_execution"), (0, 6001, "uncertain"),
                                  (12000, 22000, "in_execution"), (12000, 22001, "uncertain")]:
            self.assertEqual(classify(command, 123 + start, 123 + end), state)
        with self.assertRaises(ValueError):
            classify(command, 125, 124)
        command["timings_us"]["execution"] = 5
        self.assertEqual(classify(command, 15123), "uncertain")
        command["timings_us"]["execution"] = 23
        with self.assertRaises(ValueError):
            classify(command, 15123)

    def test_get_phase_groups_preserve_signed_remainder_and_distinct_subsets(self):
        def phase(describe, wall):
            def snapshot(n):
                return {key: dict(count=n, sum=n * t / 1e9)
                        for key, t in (("describe", describe), ("map", 10), ("chunk", 20))}
            return dict(get_start=snapshot(0), get_end=snapshot(2),
                        samples=[dict(get=i*200, end=i*200+w, get_counters=snapshot(i+1))
                                 for i, w in enumerate(wall)],
                        fills=[dict(start=0, stdout_ready_ns=200, end=250)])
        totals = load["get_phase_groups"](phase(30, [100, 120]), phase(20, [100, 100]), 100)
        self.assertEqual(totals["all"]["count"], 2)
        self.assertEqual(totals["over"]["wall_ns"], 20)
        self.assertEqual(totals["before_stdout"]["other_ns"], -10)
        self.assertEqual(totals["all"]["phases_ns"]["describe"], 20)
        self.assertEqual(totals["over_running"], totals["over"])
        # First GET spans the command's start; second begins at its end.
        active = phase(30, [120, 100])
        active["fills"] = [dict(start=50, stdout_ready_ns=190, end=200)]
        totals = load["get_phase_groups"](active, phase(20, [100, 100]), 100)
        self.assertEqual(totals["running"]["count"], 0)
        self.assertEqual(totals["not_running"], totals["all"])
        self.assertEqual(totals["over_not_running"], totals["over"])

    def test_execution_subphases_cannot_hide_writes_or_overlap(self):
        costs = load["execution_costs"]
        parts = dict(records=100, fill=0, readback=700, verification_checks=200)
        self.assertEqual(costs(parts, 2001, 1, "verify")["other"], 1)
        with self.assertRaises(ValueError):
            costs(parts, 1999, 1, "verify")
        with self.assertRaises(ValueError):
            costs(dict(parts, fill=1), 2001, 1, "verify")
        self.assertEqual(costs(dict(parts, fill=1), 2001, 1, "fill")["other"], 0)

    def test_stdout_does_not_imply_success_or_exit(self):
        def invoke(code, timeout=5):
            return load["timed_stage_command"](
                [sys.executable, "-I", "-c", code], subprocess.DEVNULL, None, timeout)

        start = time.monotonic_ns()
        result = invoke("print('{}', end='', flush=True)")
        self.assertLessEqual(start, result["stdout_ready_ns"])
        self.assertLessEqual(result["stdout_ready_ns"], result["reaped_ns"])
        large = invoke("import json; print(json.dumps({'body': 'x' * 262144}))")
        self.assertEqual(len(large["body"]), 262144)
        with self.assertRaises(subprocess.CalledProcessError) as failure:
            invoke("print('{}', flush=True); raise SystemExit(7)")
        self.assertEqual(failure.exception.returncode, 7)
        for code in ("", "print('{}', flush=True); "):
            with self.assertRaises(subprocess.TimeoutExpired):
                invoke(code + "import time; time.sleep(30)", timeout=0.25)

    def test_pacing_is_inside_execution_not_added_twice(self):
        costs = load["stage_costs"]
        phases = dict(metadata_open=100, backend_open=300, preflight=200, execution=3000, backend_shutdown=0)
        self.assertEqual(costs(phases, 4_000_000, 3)["outside"], 400)
        for bad in (dict(phases, execution=2999), dict(phases, backend_open=-1),
                    dict(phases, preflight=True), dict(phases, unknown=1), {}):
            with self.assertRaises(ValueError):
                costs(bad, 4_000_000, 3)
        with self.assertRaises(ValueError):
            costs(phases, 3_599_999, 0)

    def test_exact_threshold_and_one_ns_over_in_either_direction(self):
        for order in ("ABBA", "BAAB"):
            for i, arm in enumerate(order):
                if arm == "B":
                    for op in ("put", "get"):
                        with self.subTest(order=order, phase=i, op=op):
                            rows = intervals(order)
                            rows[i][op] *= 1.05
                            self.assertTrue(compare(rows, order)["p95_within_5pct"])
                            rows[i][op] += 0.000001
                            self.assertFalse(compare(rows, order)["p95_within_5pct"])

    def test_order_gate_counts_control_deadlines_even_with_favorable_ratios(self):
        gate = load["order_gate"]
        rows = intervals("BAAB")
        self.assertTrue(gate(compare(rows, "BAAB"), rows)["passed"])
        rows[2].update(put=104, late=5)
        report = compare(rows, "BAAB")
        self.assertTrue(report["p95_within_5pct"])
        self.assertEqual(gate(report, rows), dict(passed=False, late_active=0, late_control=5))
        rows[0]["late"] = 1
        self.assertEqual(gate(compare(rows, "BAAB"), rows),
                         dict(passed=False, late_active=1, late_control=5))
        self.assertIsNone(gate(dict(report, p95_within_5pct=None), rows))
        rows = intervals("ABBA")
        rows[1]["get"] = 3
        self.assertFalse(gate(compare(rows, "ABBA"), rows)["passed"])

    def test_idle_control_reports_drift_but_has_no_verdict(self):
        rows = intervals("AAAA")
        rows[2].update(put=12, late=3)
        result = compare(rows, "AAAA")
        self.assertIsNone(result["p95_within_5pct"])
        self.assertEqual(result["comparisons"][1]["change_pct"]["put"], 20)
        self.assertEqual(result["late"], 3)

    def test_idle_reverse_uses_other_denominator_without_scoring(self):
        rows = intervals("AAAA")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for i, row in enumerate(rows):
                put = (12, 10, 10, 9)[i]
                row.update(put=put, verify_group=3, verify_order="AAAA", workload="verify",
                           interval_ms=0, client="persistent", preflight_parallelism=8,
                           cli_workers=None, verify_probes=0, wait_ms=0,
                           before=4 << 20, after=4 << 20, inserted_mib=0, evicted=0, batches=0)
                samples = [dict(due=t, put=t, put_end=t+put*1_000_000,
                                get=t+put*1_000_000, end=t+(put+2)*1_000_000)
                           for t in range(i*16_000_000_000, i*16_000_000_000+15_000_000_000, 125_000_000)]
                row.update(load["foreground_deadlines"](samples))
                (root / f"phase-{i}.json").write_text(json.dumps(
                    dict(samples=samples, fills=[], blocked_probes=[])))
            (root / "churn.json").write_text(json.dumps(rows))
            read = load["read_verify_trace"]
            self.assertNotIn("idle_reverse", read(root)["comparisons"][0])
            report = read(root, tails=True)
            self.assertIsNone(report["order_gate"])
            first, last = report["comparisons"]
            self.assertEqual(first["idle_reverse"]["put"],
                             dict(change_pct=20, p95_minus_limit_ns=1_500_000))
            self.assertEqual(last["idle_reverse"]["put"]["change_pct"], -10)

    def test_unmatched_work_is_not_a_latency_result(self):
        rows = intervals("ABBA")
        for data in (rows[:3], rows[1:] + rows[:1],
                     [rows[0], dict(rows[1], verified_entries=239), *rows[2:]],
                     [dict(rows[0], get=0), *rows[1:]]):
            with self.assertRaises(ValueError):
                compare(data, "ABBA")

    def test_deadline_breakdown_counts_only_carry_past_due(self):
        period = load["PAIR_PERIOD_NS"]
        def pair(due, delay, excess):
            return dict(due=due, put=due+delay, put_end=due+period-2,
                        get=due+period, end=due+period+excess)
        samples = [dict(pair(0, 0, 0), scrape_end=period+3),
                   dict(pair(period, 5, 7), scrape_end=2*period+11),
                   pair(2*period, 12, 1)]
        rows = load["deadline_misses"](samples)
        self.assertEqual([(r["slot"], r["previous_pair_ns"], r["previous_profile_ns"],
                           r["remaining_delay_ns"]) for r in rows], [(1, 0, 3, 2), (2, 7, 4, 1)])
        for row in rows:
            self.assertEqual(sum(v for k, v in row.items() if k not in ("slot", "excess_ns")),
                             period + row["excess_ns"])
        del samples[1]["scrape_end"]
        self.assertEqual(load["deadline_misses"](samples)[1]["remaining_delay_ns"], 5)

    def test_deadline_runs_separate_fresh_delay_from_inherited_lag(self):
        p = load["PAIR_PERIOD_NS"]
        def pair(i, delay, elapsed):
            start = i*p + delay
            return dict(due=i*p, put=start, put_end=start+elapsed-2,
                        get=start+elapsed-1, end=start+elapsed)
        samples = [pair(0, 0, p+10), pair(1, 11, p-1), pair(2, 10, 5),
                   dict(pair(3, 0, p), scrape_end=4*p+3), pair(4, 3, p), pair(5, 5, p-1)]
        samples[0].update(put_ns=p+7, put_http=[2, p+4])
        fills = [dict(start=1, end=5), dict(start=p+7, end=p+11)]
        runs = load["deadline_runs"](samples, load["deadline_misses"](samples), fills)
        self.assertEqual([(r["first"], r["last"], r["peak_slot"], r["peak_excess_ns"],
                           r["slow_pair"], r["dispatch_delay"], r["carry_only"]) for r in runs],
                         [(0, 1, 0, 10, [0], [], [1]), (4, 5, 5, 4, [], [5], [4])])
        self.assertEqual(runs[0]["longest_put"]["cli_overlap_ns"], 5)
        self.assertEqual(runs[0]["longest_put"]["http_ns"]["response_headers"], p+2)
        self.assertIsNone(runs[1]["longest_get"]["http_ns"])
        self.assertEqual(load["deadline_runs"](samples, [], fills), [])

    def test_single_request_overruns_distinguish_start_from_overlap_and_backlog(self):
        p = load["PAIR_PERIOD_NS"]
        samples = [
            dict(due=0, put=0, put_end=p+1, get=p+1, end=p+2),
            dict(due=p, put=p+2, put_end=2*p+6, get=2*p+6, end=2*p+7),
            dict(due=2*p, put=2*p+7, put_end=2*p+8, get=2*p+8, end=3*p+9),
            dict(due=3*p, put=3*p+9, put_end=4*p+9, get=4*p+9, end=4*p+9)]
        fills = [dict(start=p-1, end=p+3), dict(start=2*p+6, end=2*p+8)]
        run, = load["deadline_runs"](samples, load["deadline_misses"](samples), fills)
        self.assertEqual([(r["slot"], r["cli_overlap_ns"], r["starts_in_cli"])
                          for r in run["over_period_put"]], [(0, 2, False), (1, 1, True)])
        self.assertEqual([r["slot"] for r in run["over_period_get"]], [2])
        self.assertFalse(run["over_period_get"][0]["starts_in_cli"])
        self.assertEqual(run["carry_only"], [3])

    def test_deadline_miss_includes_backlog(self):
        def pair(delay, elapsed):
            return dict(due=0, put=delay, put_end=delay + 1, get=delay + 2, end=delay + elapsed)

        result = load["foreground_deadlines"]([
            pair(0, 125_000_000), pair(1, 125_000_000), pair(2, 125_000_001)])
        self.assertEqual((result["late"], result["late_start_only"], result["late_slow_pair"]),
                         (2, 1, 1))
        with self.assertRaises(RuntimeError):
            load["foreground_deadlines"]([pair(-1, 100)])


if __name__ == "__main__":
    unittest.main()
