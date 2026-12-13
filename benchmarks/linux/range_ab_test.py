"""Offline checks for the T3 range comparison."""

import importlib.util
import io
import json
import unittest
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("range_ab", Path(__file__).with_name("range_ab.py"))
ab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ab)


class RangeAB(unittest.TestCase):
    def test_archived_trials_are_checked_against_the_schedule(self):
        root = Path(__file__).parent / "results"
        for directory, prefix in (("t3-range", "trial"), ("t3-fixed", "fixed")):
            rows = [json.loads((root / directory / f"{prefix}-{i}.json").read_text()) for i in range(6)]
            self.assertFalse(all(ab.summarize(rows)["limits_met"].values()))
        for target, key, value in (
            (rows[0]["range"]["delta"], "durable", 1),
            (rows[1]["control"], "unverified", 1),
            (rows[2]["paired_phases"]["shard_write"], "count", 1),
            (rows[3]["range"]["checkpoint"], "client_overlap_s", 0),
            (rows[4]["full"]["get"]["ops"]["get"], "mib_per_s", float("inf")),
        ):
            with self.subTest(key=key), patch.dict(target, {key: value}), self.assertRaises(ValueError):
                ab.summarize(rows)
        # Matching hashes within a pair are insufficient if both are wrong.
        for row in rows[:2]:
            row["range"]["sha256"] = "same"
        with self.assertRaisesRegex(ValueError, "geometry"):
            ab.summarize(rows)

    def test_both_layouts_are_stable_before_control(self):
        good = [[0, 16, 32, 0], [0, 16, 128, 0]]
        with patch.object(ab.time, "sleep"), patch.object(ab, "source_counts", side_effect=good * 3):
            self.assertEqual(ab.verify_setup(("a", "b"))["placements"], [32, 128])
        for bad in ([0, 16, 32, 0], [1, 16, 128, 0], [0, 16, 128, 1], [0, 0, 0, 0]):
            with patch.object(ab.time, "sleep"), patch.object(ab, "source_counts", side_effect=good * 2 + [good[0], bad]):
                with self.assertRaisesRegex(ValueError, "idle gateways"):
                    ab.verify_setup(("a", "b"))
        with self.assertRaisesRegex(ValueError, "source setups"):
            ab.summarize([{"equal_setup": {}}] + [{}] * 5)

    def test_fixed_writer_histograms(self):
        def scrape(n):
            text = ""
            for phase in ab.PHASES:
                count = n * (2 if phase == "shard_write" else 1)
                label = f'phase="{phase}"'
                text += (f'arca_gateway_put_phase_seconds_count{{{label}}} {count}\n'
                         f'arca_gateway_put_phase_seconds_sum{{{label}}} {count / 32}\n'
                         f'arca_gateway_put_phase_seconds_bucket{{{label},le="0.05"}} {count - n // 8}\n')
            with patch.object(ab.replay.urllib.request, "urlopen", return_value=io.BytesIO(text.encode())):
                return ab.put_snapshot("fixture")

        before, after = scrape(16), scrape(16 + ab.FIXED_WRITES)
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
