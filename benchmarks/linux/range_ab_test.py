"""Offline checks for the T3 range comparison."""

import importlib.util
import unittest
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("range_ab", Path(__file__).with_name("range_ab.py"))
ab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ab)


class RangeAB(unittest.TestCase):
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
