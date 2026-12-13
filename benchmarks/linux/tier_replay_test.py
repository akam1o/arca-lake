"""Offline tests for trace generation and counter isolation."""

import importlib.util
import io
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("tier_replay", Path(__file__).with_name("tier_replay.py"))
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)


class Replay(unittest.TestCase):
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
