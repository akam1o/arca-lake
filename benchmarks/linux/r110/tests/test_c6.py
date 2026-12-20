"""The sixth campaign, r110-c6 (docs/verification/r110-c6-plan.md):
r110-c5's runs and rules, with stage 4 refusal-first in its CAP and S runs,
D1 = 3/40 of R_b, the cohort accounting for its CAP and S runs, CAP2 also
after a Complete CAP1 whose row 13a did not pass, and S1's gate on the last
Complete CAP. Local tests only, never a host measurement."""

import copy
import os
import shutil
import json
from unittest import mock
import unittest

from r110 import campaign as c3, cap, driver, gate, judge
from r110.tests import test_c3 as t3
from r110.tests import test_c5 as t5
from r110.tests import test_gate as tg

R_B = t5.R_B
# arca-lake-0.4.0-x86_64-unknown-linux-gnu.tar.gz (r110-c6-plan.md §2, D15a).
V040_ARCHIVE = "8677a633102f3b453baf6c781217460626df2740fb10001adf0268ad1bdbd312"


def c6_id(lb, day=1):
    return f"r110-c6-{lb}-2027010{day}T000000Z"


class Base(t5.Base):
    CAMP, RECORD = c3.CAMPAIGN6, c3.C6_RECORD

    def claim(self, cfg, command="run", **extra):
        with mock.patch.object(c3, "check_c6_cap2", lambda entries: None):
            return super().claim(cfg, command, **extra)


class RunIds(unittest.TestCase):
    def test_run_ids_kinds_and_rules(self):
        for lb, k in (("m1", "m"), ("m2", "m"), ("cap1", c3.CAP), ("cap2", c3.CAP), ("s1", "s")):
            rid = c6_id(lb)
            self.assertEqual((c3.label(rid), c3.campaign_of(rid), c3.kind(rid)), (lb, c3.CAMPAIGN6, k))
            self.assertEqual(c3.accounted_run(rid), k != "m")
            self.assertEqual(c3.stage4_order(rid), None if k == "m" else cap.REFUSAL_FIRST)
        for lb in ("s2", "cap3", "m3"):
            self.assertIsNone(c3.label(c6_id(lb)))
        self.assertIn(c3.CAMPAIGN6, judge.AMENDED)
        self.assertIn(c3.CAMPAIGN6, c3.OWN_M)
        self.assertEqual(c3.campaign_record(c3.CAMPAIGN6), c3.C6_RECORD)
        # r110-c5's runs keep their rules.
        self.assertFalse(c3.accounted_run(t5.c5_id("s1")))
        self.assertIsNone(c3.stage4_order(t5.c5_id("cap1")))

    def test_d1_is_three_fortieths_for_r110_c6_only(self):
        self.assertEqual(c3.s_values(105_876, c3.CAMPAIGN6),
                         {"l0": 63_525, "d1": 7_940, "stage4_max_new": 63_525, "l1": 31_762, "max_live": 127_050})
        self.assertEqual(c3.s_values(105_876)["d1"], 15_881)
        self.assertEqual(c3.s_values(105_876, c3.CAMPAIGN5)["d1"], 15_881)
        self.assertEqual(set(c3.s_fractions(c3.CAMPAIGN6)), set(c3.S_FRACTIONS))


class Configuration(Base):
    def bad(self, lb, change, text):
        cfg = self.raw(lb)
        change(cfg)
        with self.assertRaisesRegex(driver.ConfigError, text):
            driver.validate(cfg)

    def test_every_run_validates_at_its_values(self):
        for lb in ("m1", "m2", "cap1", "cap2", "s1"):
            with self.subTest(lb=lb):
                cfg = self.cfg(lb)
                self.assertEqual(cfg["campaign"], c3.CAMPAIGN6)
                if not lb.startswith("m"):
                    self.assertEqual(cfg["settings"]["d1"], c3.s_values(R_B, c3.CAMPAIGN6)["d1"])
                    self.assertEqual(cfg["stage4_order"], cap.REFUSAL_FIRST)

    def test_d1_by_the_campaigns_formula(self):
        self.bad("s1", lambda c: c["settings"].update(d1=c3.s_values(R_B)["d1"]), "setting d1")
        # r110-c5 keeps 3/20.
        x = t3.s_cfg(t5.c5_id("s1"), r_b=R_B)
        x["settings"]["d1"] = c3.s_values(R_B, c3.CAMPAIGN6)["d1"]
        x.update(campaign=c3.CAMPAIGN5)
        with self.assertRaisesRegex(driver.ConfigError, "setting d1"):
            driver.validate(x)

    def test_the_order_on_cap_and_s_exactly_and_nowhere_else(self):
        for lb in ("cap1", "cap2", "s1"):
            self.bad(lb, lambda c: c.pop("stage4_order"), "stage4_order")
            self.bad(lb, lambda c: c.update(stage4_order="other"), "stage4_order")
        for lb in ("m1", "m2"):
            self.bad(lb, lambda c: c.update(stage4_order=cap.REFUSAL_FIRST), "stage4_order")
        for rid in (t5.c5_id("cap1"), t5.c5_id("s1"), "r110-c4-cap2-20270101T000000Z"):
            x = t3.s_cfg(rid)
            x["stage4_order"] = cap.REFUSAL_FIRST
            if c3.accounted_run(rid):
                x["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
            with self.subTest(rid=rid), self.assertRaisesRegex(driver.ConfigError, "stage4_order"):
                driver.validate(x)

    def test_cohort_accounting_on_cap_and_s_exactly(self):
        for lb in ("cap1", "cap2", "s1"):
            self.bad(lb, lambda c: c.pop("cohort_accounting"), "cohort_accounting")
        for lb in ("m1", "m2"):
            self.bad(lb, lambda c: c.update(cohort_accounting=copy.deepcopy(c3.ACCT_REVISION)), "cohort_accounting")

    def test_the_published_v0_4_0_archive_validates(self):
        # D15a: the release archive as r110-c3's runs took theirs.
        for lb in ("m1", "cap1", "s1"):
            cfg = self.raw(lb)
            cfg["binary"] = {"kind": "published-archive", "commit": "ec27c6e5" + "0" * 32, "features": ["fdb"],
                             "sha256": "1" * 64, "archive_sha256": V040_ARCHIVE}
            cfg["remote"]["archive_path"] = "/home/ubuntu/r110-dev/r110-c6-bin/arca-lake-0.4.0.tar.gz"
            with self.subTest(lb=lb):
                driver.validate(cfg)
            cfg["binary"].pop("archive_sha256")
            with self.subTest(lb=lb), self.assertRaisesRegex(driver.ConfigError, "archive_sha256"):
                driver.validate(cfg)

    def test_the_closure_on_cap2_and_s1_exactly(self):
        for lb in ("cap2", "s1"):
            self.bad(lb, lambda c: c.pop("cohort_closure"), "cohort_closure")
            self.bad(lb, lambda c: c.update(cohort_closure={"record": "x"}), "cohort_closure")
        for lb in ("m1", "m2", "cap1"):
            self.bad(lb, lambda c: c.update(cohort_closure=copy.deepcopy(c3.CLOSURE_REVISION)), "cohort_closure")
        for rid in (t5.c5_id("cap2"), t5.c5_id("s1")):
            x = t3.s_cfg(rid)
            x["cohort_closure"] = copy.deepcopy(c3.CLOSURE_REVISION)
            if c3.accounted_run(rid):
                x["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
            with self.subTest(rid=rid), self.assertRaisesRegex(driver.ConfigError, "cohort_closure"):
                driver.validate(x)
        self.assertEqual([lb for lb in ("m1", "m2", "cap1", "cap2", "s1") if c3.closure_run(c6_id(lb))],
                         ["cap2", "s1"])

    def test_other_campaigns_fields_refused(self):
        self.bad("cap1", lambda c: c.update(campaign_revision=copy.deepcopy(c3.REVISION)), "campaign_revision")
        self.bad("s1", lambda c: c.update(inherited_m={"run_id": "x"}), "inherited_m")
        self.bad("m1", lambda c: c.update(campaign=c3.CAMPAIGN5), "campaign: 'r110-c6'")


class Approval(Base):
    def test_s1_and_caps_name_the_accounting_m_never(self):
        for lb in ("cap1", "s1"):
            cfg = self.cfg(lb)
            extra = {"cap_result_sha256": "a" * 64, "gate_record": "/g", "gate_record_sha256": "b" * 64} \
                if lb == "s1" else {}
            good = self.approval(cfg, **extra)
            c3.check_approval(good, cfg, self.tools)
            with self.subTest(lb=lb), self.assertRaisesRegex(c3.Refused, "cohort_accounting"):
                c3.check_approval({k: v for k, v in good.items() if k != "cohort_accounting"}, cfg, self.tools)
            with self.subTest(lb=lb), self.assertRaisesRegex(c3.Refused, "campaign_record"):
                c3.check_approval(dict(good, campaign_record=c3.C5_RECORD), cfg, self.tools)
        for lb, has in (("cap1", False), ("cap2", True), ("s1", True)):
            cfg = self.cfg(lb)
            extra = {"cap_result_sha256": "a" * 64, "gate_record": "/g", "gate_record_sha256": "b" * 64} \
                if lb == "s1" else {}
            good = self.approval(cfg, **extra)
            self.assertEqual("cohort_closure" in good, has)
            bad = {k: v for k, v in good.items() if k != "cohort_closure"} if has \
                else dict(good, cohort_closure=copy.deepcopy(c3.CLOSURE_REVISION))
            with self.subTest(lb=lb), self.assertRaisesRegex(c3.Refused, "cohort_closure"):
                c3.check_approval(bad, cfg, self.tools)
        m1 = self.cfg("m1")
        with self.assertRaisesRegex(c3.Refused, "cohort_accounting"):
            c3.check_approval(dict(self.approval(m1), cohort_accounting=copy.deepcopy(c3.ACCT_REVISION)), m1,
                              self.tools)


class Slots(Base):
    def test_the_shortest_path(self):
        m1 = self.done("m1", c3.COMPLETE)
        cap1 = self.done("cap1", c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 3)
        self.assertEqual(self.recomputed, [(os.path.join(self.root, m1["run_id"]),
                                            os.path.join(self.root, cap1["run_id"]), cap1["run_id"])])

    def test_cap2_after_a_complete_cap1_needs_its_check_and_s1_takes_cap2(self):
        self.done("m1", c3.COMPLETE)
        self.done("cap1", c3.COMPLETE)
        seen = []

        def refuse(entries):
            seen.append(len(entries))
            raise c3.Refused("row 13a passed")

        with mock.patch.object(c3, "check_c6_cap2", refuse), \
                mock.patch.object(c3, "m_r_b", lambda d, sha: R_B), self.assertRaisesRegex(c3.Refused, "13a"):
            cfg = self.cfg("cap2")
            c3.claim(cfg, "run", self.approval(cfg), self.tools, t3.ZERO, t5.NOW, self.root)
        self.assertTrue(seen)
        cap2 = self.done("cap2", c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 4)
        self.assertEqual(self.recomputed[0][1:], (os.path.join(self.root, cap2["run_id"]), cap2["run_id"]))

    def test_no_third_cap_and_no_cap_before_m(self):
        self.refused(self.cfg("cap1"), "CAP1 needs a Complete M")
        self.done("m1", c3.COMPLETE)
        self.refused(self.cfg("cap2"), "CAP2 only after a CAP1")
        self.done("cap1", c3.COMPLETE)
        self.done("cap2", c3.COMPLETE)
        self.refused(self.cfg("cap2", day=2), "took its slot")
        self.refused(self.cfg("m2"), "m2 only after|no M after")


class Cap2Check(unittest.TestCase):
    """``check_c6_cap2``: CAP1's rows computed again from its evidence."""

    def entries(self, outcome=c3.COMPLETE):
        rid = c6_id("cap1")
        return [{"event": "contact", "run_id": rid, "label": "cap1", "slot": 2, "command": "run",
                 "evidence_dir": "/e/" + rid},
                {"event": "verdict", "run_id": rid, "outcome": outcome, "result_sha256": "f" * 64}]

    def check(self, rows, sha="f" * 64, outcome=c3.COMPLETE, cfg=None, first=True, run=None, analyse=None):
        cfg = {"settings": {"nodes": 4}, "cohort_accounting": copy.deepcopy(c3.ACCT_REVISION),
               "stage4_order": cap.REFUSAL_FIRST} if cfg is None else cfg
        k = mock.Mock(result_sha256=sha, run_id=c6_id("cap1"), cfg=cfg, samples=[], records=[], tl={}, dir="/e")
        g = {n: {"result": r} for n, r in rows.items()}
        self.smoke = []

        def an(*a, **kw):
            self.smoke.append(kw.get("smoke"))
            return analyse() if analyse else {}

        with mock.patch.object(c3, "runs", lambda e: {e[0]["run_id"]: {"label": "cap1", "evidence_dir": "/e"}}), \
                mock.patch.object(c3, "verdict", lambda e, rid: outcome), \
                mock.patch.object(gate, "Run", run or (lambda d: k)), mock.patch.object(cap, "analyse", an), \
                mock.patch.object(cap, "gate", lambda *a: g), mock.patch.object(cap, "refusal_first", lambda tl: first), \
                mock.patch("r110.accounting.read_smoke", lambda d: "smoke"):
            return c3.check_c6_cap2(self.entries(outcome))

    def test_only_a_row_13a_miss(self):
        ok = {"11": "PASS", "13": "PASS", "14": "PASS", "churn": "PASS"}
        self.assertIsNone(self.check(dict(ok, **{"13a": "FAIL"})))
        self.assertIsNone(self.check(dict(ok, **{"13a": "NOT EVALUABLE"})))
        for rows in (dict(ok, **{"13a": "PASS"}), dict(ok, **{"13": "FAIL", "13a": "FAIL"}),
                     dict(ok, churn="NOT EVALUABLE", **{"13a": "FAIL"})):
            with self.subTest(rows=rows), self.assertRaisesRegex(c3.Refused, "row 13a"):
                self.check(rows)
        with self.assertRaisesRegex(c3.Refused, "not the one the attempt ledger recorded"):
            self.check(dict(ok, **{"13a": "FAIL"}), sha="0" * 64)
        # A CAP1 not Complete: no row is read.
        self.assertIsNone(self.check({}, outcome=c3.INCOMPLETE))
        # The smoke ledgers read, as the gate reads them.
        self.check(dict(ok, **{"13a": "FAIL"}))
        self.assertEqual(self.smoke, ["smoke"])
        # Row 13a absent (stage 4 in the old order) or CAP1 not refusal-first.
        with self.assertRaisesRegex(c3.Refused, "row 13a"):
            self.check(ok)
        with self.assertRaisesRegex(c3.Refused, "refusal-first CAP"):
            self.check(dict(ok, **{"13a": "FAIL"}), first=False)
        for drop in ("cohort_accounting", "stage4_order"):
            cfg = {"settings": {"nodes": 4}, "cohort_accounting": copy.deepcopy(c3.ACCT_REVISION),
                   "stage4_order": cap.REFUSAL_FIRST}
            cfg.pop(drop)
            with self.subTest(drop=drop), self.assertRaisesRegex(c3.Refused, "refusal-first CAP"):
                self.check(dict(ok, **{"13a": "FAIL"}), cfg=cfg)

    def test_any_failure_refuses(self):
        def unreadable(d):
            raise OSError("gone")

        def broken():
            raise KeyError("nodes")

        with self.assertRaisesRegex(c3.Refused, "evidence not read"):
            self.check({}, run=unreadable)
        with self.assertRaisesRegex(c3.Refused, "rows not computed: KeyError"):
            self.check({}, analyse=broken)


class Dispatch(unittest.TestCase):
    def test_stage_4_body_by_the_configuration(self):
        for rid, want in ((c6_id("cap1"), "s4_refusal_first"), (c6_id("s1"), "s4_refusal_first"),
                          (t5.c5_id("cap1"), "s4"), (t5.c5_id("s1"), "s4")):
            cfg = t3.s_cfg(rid, r_b=R_B)
            cfg["campaign"] = c3.campaign_of(rid)
            if c3.accounted_run(rid):
                cfg["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
            if c3.stage4_order(rid):
                cfg["stage4_order"] = c3.stage4_order(rid)
            if c3.closure_run(rid):
                cfg["cohort_closure"] = copy.deepcopy(c3.CLOSURE_REVISION)
            r = driver.Run(driver.validate(cfg), None, None)
            with self.subTest(rid=rid):
                self.assertEqual(r.bodies()["4"].__name__, want)


class Gate(tg.GateBase):
    """The gate after r110-c6's own M and CAP: row 4 at its fractions, the
    CAP row requiring stage 4 refusal-first and row 13a."""

    def rename(self, d, rid, change=None):
        new = os.path.join(self.root, rid)
        shutil.copytree(d, new)
        old = os.path.basename(d)
        shutil.copy(os.path.join(self.root, f"{old}.preflight.json"), os.path.join(self.root, f"{rid}.preflight.json"))
        saved = c3.common.read_json(os.path.join(new, "config.json"))
        saved["config"].update(run_id=rid, campaign=c3.CAMPAIGN6)
        saved["config"].pop("campaign_revision", None)
        if change:
            change(saved["config"])
        c3.common.atomic_write_json(os.path.join(new, "config.json"), saved)
        return new

    def c6_settings(self, c):
        c["settings"].update(d1=c3.s_values(c["settings"]["r_b"], c3.CAMPAIGN6)["d1"])

    def setUp(self):
        super().setUp()
        self.m6 = self.rename(self.m, c6_id("m1"))
        self.k6 = self.rename(self.k, c6_id("cap1"), lambda c: (
            c.update(cohort_accounting=copy.deepcopy(c3.ACCT_REVISION), stage4_order=cap.REFUSAL_FIRST),
            self.c6_settings(c)))
        s1 = copy.deepcopy(self.s1)
        s1.pop("campaign_revision")
        s1.update(run_id=c6_id("s1"), campaign=c3.CAMPAIGN6, cohort_accounting=copy.deepcopy(c3.ACCT_REVISION),
                  stage4_order=cap.REFUSAL_FIRST)
        self.c6_settings(s1)
        self.s1_6 = os.path.join(self.t.name, "s1-c6.json")
        with open(self.s1_6, "w") as f:
            json.dump(s1, f)

    def test_row_4_at_the_campaigns_fractions_and_the_cap_row_needs_13a(self):
        rec = gate.evaluate(self.m6, self.k6, self.s1_6, self.ident)
        self.assertEqual((rec["campaign"], rec["campaign_record"]), (c3.CAMPAIGN6, c3.C6_RECORD))
        self.assertEqual(self.rows(rec)["4"]["result"], gate.PASS)
        row = self.rows(rec)["CAP"]
        self.assertIn("refusal-first", row["condition"])
        self.assertIn("row_13a", row["inputs"])
        # This evidence's stage 4 ran in the old order: never a refusal-first CAP.
        self.assertEqual(row["result"], gate.FAIL)
        self.assertEqual(rec["verdict"], gate.NOT_MET)

    def test_the_cap_row_on_a_refusal_first_cap_follows_row_13a(self):
        # The CAP's analysis as recorded (stage 4 in the old order, no smoke
        # ledgers, so no phase evaluable): after the analysis, the CAP row
        # reads no phase, the timeline's mark as set and row 13a as given; the
        # CAP row's own logic left as it is.
        real_analyse, real_gate, real_first = cap.analyse, cap.gate, cap.refusal_first
        for r13a, want in ((gate.PASS, gate.PASS), ("FAIL", gate.FAIL), ("NOT EVALUABLE", gate.FAIL)):
            state = {"done": False}

            def analyse(*a, **kw):
                out = real_analyse(*a, **kw)
                state["done"] = True
                cap.PHASES = {}
                return out

            def fake_gate(*a, r13a=r13a):
                return dict(real_gate(*a), **{"13a": {"result": r13a}})

            with mock.patch.object(cap, "PHASES", cap.PHASES), mock.patch.object(cap, "analyse", analyse), \
                    mock.patch.object(cap, "gate", fake_gate), \
                    mock.patch.object(cap, "refusal_first", lambda tl: state["done"] or real_first(tl)):
                rec = gate.evaluate(self.m6, self.k6, self.s1_6, self.ident)
            with self.subTest(r13a=r13a):
                self.assertEqual(self.rows(rec)["CAP"]["result"], want)
                self.assertEqual(self.rows(rec)["CAP"]["inputs"]["row_13a"], {"result": r13a})

    def test_s1_at_r110_c5s_d1_fails_row_4(self):
        s1 = json.load(open(self.s1_6))
        s1["settings"]["d1"] = c3.s_values(s1["settings"]["r_b"])["d1"]
        with open(self.s1_6, "w") as f:
            json.dump(s1, f)
        rec = gate.evaluate(self.m6, self.k6, self.s1_6, self.ident)
        self.assertEqual(self.rows(rec)["4"]["result"], gate.FAIL)

if __name__ == "__main__":
    unittest.main()
