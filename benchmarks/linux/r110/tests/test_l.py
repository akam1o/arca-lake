"""R-110's 10^6-object step L, campaign r110-l (docs/verification/r110-l-plan.md,
L-T1): its run IDs (LM1, LM2, LCAP1, L1), its ledger and approvals, four
slots and no LCAP2, its place in the campaign-keyed rules (refusal-first,
D1 = 3/80 of R_b, the cohort accounting and closure on LCAP1 and L1,
r110-c7's observation and collection minimums), and every run refused until
its values and gates are in the tools. Local tests only, never a host
measurement."""

import io
import json
import os
import tempfile
import unittest
from unittest import mock

from r110 import cap, campaign as c3, driver, gate, judge
from r110.tests import test_c5 as t5
from r110.tests import test_c7 as t7

NAMES = (("lm1", "m1", "m"), ("lm2", "m2", "m"), ("lcap1", "cap1", c3.CAP), ("l1", "s1", "s"))


def l_id(name, day=1):
    return f"r110-l-{name}-2027010{day}T000000Z"


class Base(t5.Base):
    CAMP, RECORD = c3.CAMPAIGN_L, c3.L_RECORD

    def run_id(self, lb, day=1):
        return l_id({k: n for n, k, _ in NAMES}[lb], day)

    def cfg(self, lb, day=1):
        # Never validated: every run of r110-l is refused until L-T6.
        return self.raw(lb, day)

    def approval(self, cfg, **extra):
        return dict(super().approval(cfg, **extra), **({"campaign_run": c3.run_name(cfg["run_id"])}
                                                       if "campaign_run" not in extra else {}))


class RunIds(unittest.TestCase):
    def test_run_ids_kinds_and_rules(self):
        for name, lb, k in NAMES:
            rid = l_id(name)
            self.assertEqual((c3.run_name(rid), c3.label(rid), c3.campaign_of(rid), c3.kind(rid)),
                             (name, lb, c3.CAMPAIGN_L, k))
            self.assertEqual(c3.accounted_run(rid), k != "m")
            self.assertEqual(c3.stage4_order(rid), None if k == "m" else cap.REFUSAL_FIRST)
            self.assertEqual(c3.closure_run(rid), k != "m")
            self.assertTrue(c3.observed_run(rid))
            self.assertEqual(c3.collection_minimum(rid), (256 << 20, 3 << 30))
        for name in ("lcap2", "lm3", "l2", "m1", "cap1", "s1", "lcap"):
            self.assertIsNone(c3.label(l_id(name)), name)
            self.assertIsNone(c3.run_name(l_id(name)), name)
        self.assertIsNone(c3.label("r110-l-lm1-20271301T000000Z"))
        self.assertIn(c3.CAMPAIGN_L, judge.AMENDED)
        self.assertIn(c3.CAMPAIGN_L, c3.OWN_M)
        self.assertIn(c3.CAMPAIGN_L, c3.OBSERVED)
        self.assertNotIn(c3.CAMPAIGN_L, c3.C6_RULES)
        self.assertEqual((c3.L_MAX_RUNS, c3.campaign_record(c3.CAMPAIGN_L)), (4, "2026-12-25, L approved"))
        # The other campaigns' names are their labels.
        self.assertEqual(c3.run_name(t7.c7_id("cap2")), "cap2")
        self.assertIsNone(c3.run_name("x"))

    def test_d1_is_three_eightieths(self):
        mine, c7 = c3.s_values(105_876, c3.CAMPAIGN_L), c3.s_values(105_876, c3.CAMPAIGN7)
        self.assertEqual(mine["d1"], 3_970)
        self.assertEqual({k: v for k, v in mine.items() if k != "d1"}, {k: v for k, v in c7.items() if k != "d1"})


class Ledger(unittest.TestCase):
    def test_its_own_ledger(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "attempts.jsonl")
            c3.init(p, t5.NOW, c3.CAMPAIGN_L)
            self.assertEqual(len(c3.read(p, campaign=c3.CAMPAIGN_L)[0]), 1)
            with self.assertRaises(c3.Refused):
                c3.read(p, campaign=c3.CAMPAIGN7)


class Pending(Base):
    def test_no_run_validates_yet(self):
        for _, lb, _k in NAMES:
            with self.subTest(lb=lb), self.assertRaisesRegex(driver.ConfigError, "L-T6"):
                driver.validate(self.raw(lb))

    def test_no_command_reaches_a_host(self):
        def factory(cfg):
            raise AssertionError("a cluster for an r110-l run")
        for _, lb, _k in NAMES:
            p = os.path.join(self.tmp.name, f"{lb}.json")
            with open(p, "w") as f:
                json.dump(self.raw(lb), f)
            for command in ("check", "preflight", "run", "collect", "teardown", "init-ledger", "close",
                            "repair-orphan-sidecar", "build-candidate", "rejudge"):
                with self.subTest(lb=lb, command=command), \
                        mock.patch("sys.stderr", new_callable=io.StringIO) as err:
                    rc = driver.main([command, p, "--approval", os.path.join(self.tmp.name, "none.json"),
                                      "--execute", "--evidence", self.root], cluster_factory=factory)
                    self.assertEqual(rc, 2)
                    self.assertIn("L-T6", err.getvalue())

    def test_the_gate_is_not_computed_yet(self):
        with self.assertRaisesRegex(ValueError, "L-T8"):
            gate.evaluate_cfg("/nonexistent-m", "/nonexistent-cap", {"run_id": l_id("l1")}, "0" * 64, "/x")


class Approval(Base):
    def test_its_own_record_name_and_slots(self):
        cfg = self.cfg("m1")
        good = self.approval(cfg)
        self.assertEqual(good["campaign_run"], "lm1")
        c3.check_approval(good, cfg, self.tools)
        for bad, text in ((dict(good, campaign_run="m1"), "not for run lm1 of the r110-l campaign"),
                          (dict(good, campaign=c3.CAMPAIGN7), "not for run lm1"),
                          (dict(good, campaign_record=c3.C7_RECORD), "campaign_record"),
                          (dict(good, campaign_slot=5), r"campaign_slot: the slot \(1 to 4\)")):
            with self.subTest(bad=text), self.assertRaisesRegex(c3.Refused, text):
                c3.check_approval(bad, cfg, self.tools)
        c3.check_approval(dict(good, campaign_slot=4), cfg, self.tools)

    def test_lcap1_names_the_accounting_and_the_closure(self):
        cfg = self.cfg("cap1")
        good = self.approval(cfg)
        self.assertEqual((good["campaign_run"], good["kind"]), ("lcap1", c3.CAP))
        c3.check_approval(good, cfg, self.tools)
        for field in ("cohort_accounting", "cohort_closure"):
            with self.subTest(field=field), self.assertRaisesRegex(c3.Refused, field):
                c3.check_approval({k: v for k, v in good.items() if k != field}, cfg, self.tools)


class Slots(Base):
    def test_lm1_then_lm2_only_after_an_lm1_not_complete(self):
        self.assertEqual(self.claim(self.cfg("m1"))["slot"], 1)
        self.finish(self.cfg("m1"), c3.INCOMPLETE)
        self.assertEqual(self.claim(self.cfg("m2"))["slot"], 2)
        self.assertEqual(self.by(), {"m1": l_id("lm1"), "m2": l_id("lm2")})

    def test_lm2_refused_after_a_complete_lm1(self):
        self.done("m1", c3.COMPLETE)
        self.refused(self.cfg("m2"), "m2 only after an M1 recorded as not Complete")

    def test_lcap1_and_l1_never_claimed_yet(self):
        self.done("m1", c3.COMPLETE)
        self.refused(self.cfg("cap1"), "L-T8")
        # L1 even where its slot were free.
        with mock.patch.object(c3, "check_slot", lambda entries, rid, command, revised=False: 2):
            self.refused(self.cfg("s1"), "L-T8", gate_record="/x", gate_record_sha256="0" * 64,
                         cap_result_sha256="0" * 64)
        self.assertEqual(list(self.by()), ["m1"])

    def test_four_runs_at_most(self):
        with mock.patch.object(c3, "C5_MAX_RUNS", 1):
            self.done("m1", c3.INCOMPLETE)
            # r110-l's own maximum, not r110-c5's.
            self.assertEqual(self.claim(self.cfg("m2"))["slot"], 2)
        self.finish(self.cfg("m2"), c3.COMPLETE)
        with mock.patch.object(c3, "L_MAX_RUNS", 2), self.assertRaisesRegex(c3.Refused, "2 runs are used"):
            c3.check_slot(self.entries(), l_id("lcap1"), "run")

if __name__ == "__main__":
    unittest.main()
