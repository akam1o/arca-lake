"""The tools' metric names against real sampler output (an excerpt of the
rehearsal r110-rh-m-20261202T161703Z, ``fixtures/real-samples-rh2.json``):
every name the judge, ``campaign.derive_r_b`` and the driver read is
sampled under that very name (or, for a reader of a family, as its
labelled series), and the product's rule ``derive_r_b`` checks holds on
the real values. M2's key was read under a name the product never exports
(found by that rehearsal: M2 missing at every point); this fails CI on such
a name before a run does."""

import json
import os
import unittest

from r110 import campaign as c3, judge
from r110.tests import audit_evidence as audit

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "real-samples-rh2.json")
# Read as a family (judge._family: any labelled series of it), never as an
# exact key.
FAMILY_READERS = {"arca_controller_pass_last_seconds"}


def samples():
    with open(FIXTURE) as f:
        return json.load(f)["samples"]


class RealNames(unittest.TestCase):
    def test_every_name_the_tools_read_is_in_the_real_output(self):
        keys = audit.sampled_keys(samples())
        names = audit.code_keys()
        self.assertGreater(len(names), 30)
        for name in names:
            with self.subTest(name=name):
                want = "family" if name in FAMILY_READERS else "exact"
                self.assertEqual(audit.found(name, keys), want)

    def test_ms_keys_by_name(self):
        keys = audit.sampled_keys(samples())
        for k in judge.M1_KEYS + judge.M2_KEYS + c3.WRITTEN_KEYS + c3.COMPACTION_KEYS + (c3.SEGMENTS_KEY,):
            self.assertIn(k, keys)
        # The unlabelled name M2 read before: never exported.
        self.assertNotIn("arca_node_index_entries", keys)

    def test_the_products_rule_on_the_real_values(self):
        cfg = {"settings": dict(c3.SETTINGS), "judgement": {"shard_bytes_per_object": 1536}}
        r = audit.product_rule(cfg, samples(), ("node0", "node1", "node2", "node3"))
        self.assertEqual((r["samples"], r["reserved_exact"], r["mismatches"]), (4, 4, []))


class AuditOutput(unittest.TestCase):
    def test_every_line_is_marked_and_no_outcome_is_bare(self):
        from unittest import mock
        import contextlib
        import io
        res = {"outcome": "Complete", "measurements": {"M1": {"measured": True, "missing": []}}, "missing": []}
        rb = {"node": "node0", "r_b": 1, "c_r": "8192/1"}
        with mock.patch.object(audit, "audit", lambda d: (res, {"arca_x": ("exact", ["judge.py"])}, rb, rb,
                                                          {"samples": 1})):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(audit.main(["audit", "/nowhere"]), 0)
        lines = out.getvalue().splitlines()
        self.assertTrue(lines)
        for line in lines:
            self.assertTrue(line.startswith(audit.PREFIX), line)
            self.assertNotRegex(line[len(audit.PREFIX):], r"^\s*(Complete|Incomplete|Passed)\b")
        self.assertIn("would-be judgement", lines[0])


if __name__ == "__main__":
    unittest.main()
