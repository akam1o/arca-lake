"""R_b from M (r110-next-plan.md §4.2, §6.1, §15 "R_b derivation fixed"):
the busiest node at M's 2 x 10^4 point, its used capacity at the empty,
10^4 and 2 x 10^4 points, c_r from the first and last, the 10^4 point
within 5 % of that line, R_b rounded down, then the band and ceilings.
Nothing here connects to a host."""

import contextlib
import fractions
import io
import json
import os
import tempfile
import unittest

from r110 import campaign as c3, driver, evidence
from r110.tests import test_c3 as t3

GIB, MIB = 1 << 30, 1 << 20
RESERVE = 196 * MIB
C = 8192
MS = {"0": 1_000_000, "1": 2_000_000, "2": 3_000_000}
LIVE = {"0": 0, "1": 10_000, "2": 20_000}


def records(n, objects):
    """Two 2+1 groups over four nodes (run 3's layout): node0 and node1 hold
    a record of every object, node2 and node3 one of half of them."""
    return objects if n in ("node0", "node1") else objects // 2


def evidence_for(reserve=RESERVE, c=None, skip=(), live=None, used_extra=None, total=GIB, objects=None):
    """M's timeline, samples and result: each node's used capacity is
    ``reserve + c[node] * records`` (``used_extra[(node, point)]`` added)."""
    c = dict({"node0": C, "node1": C, "node2": C, "node3": C}, **(c or {}))
    objects = dict(LIVE, **(objects or {}))
    tl = {"m_points": [{"label": p, "ms": MS[p], "live": (live or LIVE)[p]} for p in ("0", "1", "2")]}
    samples = []
    for p in ("0", "1", "2"):
        for n in ("node0", "node1", "node2", "node3"):
            if (n, p) in skip:
                continue
            r = records(n, objects[p])
            used = reserve + c[n] * r + (used_extra or {}).get((n, p), 0)
            samples.append({"target": n, "status": "ok", "ended_wall_ms": MS[p] - 500, "values": {
                'arca_node_capacity_bytes{kind="live"}': {"value": r * 512},
                'arca_node_capacity_bytes{kind="total"}': {"value": total},
                'arca_node_capacity_bytes{kind="available"}': {"value": total - used}}})
    return tl, samples, {"outcome": c3.COMPLETE, "kind": "m"}


class Derivation(unittest.TestCase):
    def setUp(self):
        self.cfg = driver.validate(t3.m_cfg())

    def derive(self, **kw):
        return c3.derive_r_b(self.cfg, *evidence_for(**kw))

    def test_the_exact_value(self):
        r = self.derive()
        # (1 GiB - 196 MiB) / 8 KiB = 105,984 exactly.
        self.assertEqual((r["r_b"], r["reserve"], r["c_r"]), (105_984, RESERVE, "8192/1"))
        self.assertEqual(r["busiest"], ["node0", "node1"])
        self.assertEqual(r["records"], [0, 10_000, 20_000])
        self.assertEqual(r["s_values"], c3.s_values(105_984))
        # The reserve is M's own (its empty point), not run 3's 196 MiB.
        r = self.derive(reserve=170 * MIB)
        self.assertEqual((r["r_b"], r["reserve"]), ((GIB - 170 * MIB) // C, 170 * MIB))

    def test_rounded_down_at_a_boundary(self):
        # A reserve 8,191 bytes smaller: 105,984 + 8191/8192, never 105,985.
        r = self.derive(reserve=RESERVE - (C - 1))
        self.assertEqual(r["r_b"], 105_984)
        q = fractions.Fraction(GIB - (RESERVE - (C - 1)), C)
        self.assertEqual(q.numerator // q.denominator, 105_984)
        self.assertGreater(q, 105_984)
        # A fractional c_r, in exact arithmetic.
        r = self.derive(c={"node0": 8193, "node1": 8193})
        self.assertEqual(r["r_b"], (GIB - RESERVE) // 8193)
        self.assertEqual(r["c_r"], "8193/1")

    def test_the_busiest_node_and_its_own_cost(self):
        # node2 costs less per record (it would give a larger R_b): never it.
        r = self.derive(c={"node2": 5000, "node3": 5000})
        self.assertEqual(r["r_b"], 105_984)
        self.assertEqual(r["node"], "node0")
        # A tie at the 2 x 10^4 point: the smaller R_b.
        r = self.derive(c={"node1": 8200})
        self.assertEqual((r["node"], r["r_b"]), ("node1", (GIB - RESERVE) // 8200))

    def test_linearity_within_5_pct_of_the_increase(self):
        inc = C * 10_000
        self.derive(used_extra={("node0", "1"): inc * 4 // 100, ("node1", "1"): inc * 4 // 100})
        self.derive(used_extra={("node0", "1"): -inc // 20, ("node1", "1"): -inc // 20})  # exactly 5 % of the line's
        self.derive(used_extra={("node0", "1"): inc // 20, ("node1", "1"): inc // 20})
        for off in (inc * 6 // 100, -(inc * 6 // 100)):
            with self.assertRaisesRegex(c3.Underived, "off the line"):
                self.derive(used_extra={("node0", "1"): off, ("node1", "1"): off})

    def test_a_missing_or_inconsistent_input_is_never_derived(self):
        for kw, text in (({"skip": {("node0", "1")}}, "not sampled"), ({"skip": {("node3", "0")}}, "not sampled"),
                         ({"live": {"0": 0, "1": 10_000, "2": 19_999}}, "ledger"),
                         ({"total": GIB - 1}, "allotment"), ({"objects": {"2": 20_001}}, "ledger")):
            with self.assertRaisesRegex(c3.Underived, text, msg=kw):
                self.derive(**kw)
        tl, samples, res = evidence_for()
        tl["m_points"] = tl["m_points"][:2]
        with self.assertRaisesRegex(c3.Underived, "points"):
            c3.derive_r_b(self.cfg, tl, samples, res)
        # A sample older than one interval at a point: not that point's.
        tl, samples, res = evidence_for()
        for x in samples:
            if x["target"] == "node0" and x["ended_wall_ms"] == MS["2"] - 500:
                x["ended_wall_ms"] = MS["2"] - 16_000
        with self.assertRaisesRegex(c3.Underived, "not sampled"):
            c3.derive_r_b(self.cfg, tl, samples, res)
        # Live bytes that are not whole records.
        tl, samples, res = evidence_for()
        samples[-1]["values"]['arca_node_capacity_bytes{kind="live"}']["value"] += 1
        with self.assertRaisesRegex(c3.Underived, "whole records"):
            c3.derive_r_b(self.cfg, tl, samples, res)

    def test_only_from_a_complete_m(self):
        tl, samples, _ = evidence_for()
        for res in ({"outcome": c3.INCOMPLETE, "kind": "m"}, {"outcome": "Passed"}, None,
                    {"outcome": c3.COMPLETE, "kind": "s"}):
            with self.assertRaisesRegex(c3.Underived, "Complete M"):
                c3.derive_r_b(self.cfg, tl, samples, res)

    def test_the_band_and_the_ceilings_refuse_never_clamp(self):
        # 2 KiB per record: R_b 423,936, far above the band.
        with self.assertRaisesRegex(ValueError, "outside"):
            self.derive(c={"node0": 2048, "node1": 2048})
        # 12 KiB: about 70,656, below it.
        with self.assertRaisesRegex(ValueError, "outside"):
            self.derive(c={"node0": 12288, "node1": 12288})
        # In the band, l1 above its ceiling (R_b 113,400): refused.
        c = fractions.Fraction(GIB - RESERVE, 113_400)
        with self.assertRaisesRegex(ValueError, "ceiling"):
            self.derive(c={"node0": int(c), "node1": int(c)})


class Command(unittest.TestCase):
    def write(self, d, cfg, tl, samples, result):
        for name, obj in (("config.json", {"config": cfg, "config_sha256": "c" * 64}), ("timeline.json", tl),
                          ("samples.json", samples), ("result.json", result)):
            with open(os.path.join(d, name), "w") as f:
                json.dump(obj, f)

    def test_derive_s_prints_r_b_and_s(self):
        cfg = driver.validate(t3.m_cfg())
        with tempfile.TemporaryDirectory() as d:
            self.write(d, cfg, *evidence_for())
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(driver.main(["derive-s", d]), 0)
            got = json.loads(out.getvalue())
            self.assertEqual((got["r_b"], got["s_values"]["l0"], got["m_config_sha256"]), (105_984, 63_590, "c" * 64))
            self.write(d, cfg, *evidence_for(skip={("node0", "2")}))
            with contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(driver.main(["derive-s", d]), 1)
            self.assertIn("gate after M fails", err.getvalue())


class ToolsAndBinary(unittest.TestCase):
    """The binary's commit (H) and the tools' commit are pinned apart: the
    approval's tools_sha256 is compared with the tools here whatever
    binary.commit names."""

    def test_independent_pins(self):
        cfg = driver.validate(t3.m_cfg())
        cfg["binary"]["commit"] = "6fa65b39c304d3590b50c98665cd78bb2b4060b5"
        cfg["remote"]["binary_path"] = "/mnt/data/r110-bin/arca-lake-6fa65b39c304d3590b50c98665cd78bb2b4060b5"
        tools = evidence.tools_sha256()["tree"]
        a = dict(t3.binary_approval(cfg), campaign=c3.CAMPAIGN, campaign_run="m1", tools_sha256=tools,
                 plan_commit="1" * 40, shard_bytes_per_object=1536, ledger_anchor={"seq": 1, "sha256": "0" * 64},
                 campaign_slot=1)
        c3.check_approval(a, cfg, tools)
        with self.assertRaisesRegex(c3.Refused, "tools_sha256"):
            c3.check_approval(a, cfg, "e" * 64)
        driver.validate(cfg)


if __name__ == "__main__":
    unittest.main()
