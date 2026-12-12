"""The cohort accounting revision in ``cap`` (docs/verification/
r110-cohort-accounting.md §6): P1 and P2 by the bound, against the model's
truth; the earlier rules unchanged for a run without it; the revision
refused by every campaign so far; a replay of a run without it labelled
diagnostic. Synthetic runs only."""

import copy
import json
import os
import tempfile
import unittest

from r110 import accounting, campaign as c3, cap, driver, judge, ledger as ledger_mod, remote
from r110.tests import acct_model as am
from r110.tests import test_accounting as ta
from r110.tests import test_c3 as t3
from r110.tests import test_cap as tc


def cfg(accounted=True):
    c = copy.deepcopy(tc.cap_cfg())
    c["settings"].update(reclaim_retention_secs=600, reclaim_skew_secs=60)
    if accounted:
        c["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
    return c


def tl():
    return {"2": {"start_ms": am.ms(0), "end_ms": am.ms(100)},
            "4": {"start_ms": am.ms(ta.T_S - 10), "end_ms": am.ms(ta.T_S + 2600),
                  "refusal_start_ms": am.ms(ta.T_S + 2550)}}


def p1(m, c, smoke=True):
    smoke = [m.ledgers[1], m.ledgers[2], m.ledgers[3]] if smoke else None
    return cap.phase(cap.Index(m.samples), m.samples, m.ledgers[0], tl(), c, am.NODES, ("gateway0",), "P1", ("4",),
                     judge.VALUES, smoke)


class Phase(unittest.TestCase):
    def test_p1_ends_when_the_cohort_is_truly_reclaimed(self):
        m = ta.scenario()
        p = p1(m, cfg())
        self.assertTrue(p["evaluable"], p["problems"])
        inst = m.controller_count_instants()
        self.assertEqual(m.cohort_counted_by(inst[p["end_ms"]]), 600)
        # The first sample where the truth is 3n, or later (never earlier).
        truth = sorted((t, m.cohort_counted_by(i)) for t, i in inst.items())
        first = next(t for t, v in truth if v >= 600)
        self.assertGreaterEqual(p["end_ms"], first)
        self.assertEqual(p["records"], 600)
        self.assertAlmostEqual(p["drain_rate_records_per_s"], 600 / p["window_s"])
        self.assertGreaterEqual(p["cohort_lower_bound"], 600)

    def test_contamination_is_accounted_not_assumed_absent(self):
        def extra(m):
            m.put(ta.T_S - 100, "f1", how="failure", stage="4", counter="arca_gateway_meta_txn_exhausted_total",
                  abort_ok=False)
            m.put(ta.T_S - 70, "b00230", stage="4")
            m.delete(ta.T_S + 40, "b00241", stage="5")
        m = ta.scenario(extra=extra)
        p = p1(m, cfg())
        self.assertTrue(p["evaluable"], p["problems"])
        inst = m.controller_count_instants()
        self.assertEqual(m.cohort_counted_by(inst[p["end_ms"]]), 600)
        self.assertGreater(p["records_total_rise"], 600)
        # The rate is the cohort's 3n over the window, never the rise's.
        self.assertAlmostEqual(p["drain_rate_records_per_s"], 600 / p["window_s"])
        # The earlier rules on the same evidence: other records in the count.
        old = p1(m, cfg(False))
        self.assertFalse(old["evaluable"])

    def test_without_the_snapshot_or_the_smoke_ledgers_not_evaluable(self):
        m = ta.scenario()
        p = p1(m, cfg(), smoke=False)
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("ledger not read" in x for x in p["problems"]), p["problems"])
        for x in m.samples:
            if x["target"] == "controller":
                for k in accounting.SNAP.values():
                    x["values"].pop(k, None)
        p = p1(m, cfg())
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("no GC snapshot" in x for x in p["problems"]), p["problems"])

    def test_p1_keeps_its_refusal_rule(self):
        m = ta.scenario()
        t = tl()
        t["4"]["refusal_start_ms"] = am.ms(ta.T_S + 100)
        p = cap.phase(cap.Index(m.samples), m.samples, m.ledgers[0], t, cfg(), am.NODES, ("gateway0",), "P1",
                      ("4",), judge.VALUES, [m.ledgers[1], m.ledgers[2], m.ledgers[3]])
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("refusal began" in x for x in p["problems"]), p["problems"])

    def test_p3_keeps_the_earlier_rules(self):
        self.assertEqual(cap.ACCT_PHASES, ("P1", "P2"))


class Campaigns(unittest.TestCase):
    def test_no_campaign_so_far_takes_the_revision(self):
        for x in (t3.s_cfg(), tc.cap_cfg(), tc.cap_cfg(tc.CAP2_ID)):
            x = copy.deepcopy(x)
            x["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
            with self.subTest(run=x["run_id"]), self.assertRaisesRegex(driver.ConfigError, "cohort_accounting"):
                driver.validate(x)

    def test_a_run_without_it_keeps_the_earlier_rules(self):
        self.assertFalse(cap.accounted(tc.cap_cfg()))
        self.assertFalse(cap.accounted(dict(tc.cap_cfg(), cohort_accounting={"record": "other"})))

    def test_the_families_it_reads_are_sampled_under_it(self):
        c = driver.validate(tc.cap_cfg())
        c["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
        t = {x["name"]: x for x in remote.SshCluster(c, runner=lambda *a, **k: (0, "", "")).sampler_config()["targets"]}
        self.assertTrue(set(accounting.CONTROLLER_FAMILIES) <= set(t["controller"]["families"]))
        self.assertTrue(set(accounting.GATEWAY_FAMILIES) <= set(t["gateway0"]["families"]))
        plain = {x["name"]: x for x in remote.SshCluster(driver.validate(tc.cap_cfg()),
                                                         runner=lambda *a, **k: (0, "", "")).sampler_config()["targets"]}
        self.assertNotIn("arca_gateway_meta_txn_exhausted_total", plain["gateway0"]["families"])

    def test_the_families_are_the_products(self):
        root = os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "crates")
        with open(os.path.join(root, "controller", "src", "metrics.rs")) as f:
            ctl = f.read()
        with open(os.path.join(root, "common", "src", "metrics-registry.tsv")) as f:
            reg = f.read()
        for name in accounting.CONTROLLER_FAMILIES + accounting.GATEWAY_FAMILIES:
            self.assertIn(f"\n{name}\t", reg, name)
        for name in accounting.CONTROLLER_FAMILIES:
            self.assertIn(f'"{name}"', ctl, name)


class Message(unittest.TestCase):
    """The earlier rules' "base not quiet" names what and when (a wording
    change only: the same phases not evaluable)."""

    def test_a_base_not_quiet_names_what_and_when(self):
        s = tc.Synthetic()
        s.edit("controller", 0, 90, arca_controller_gc_backlog=1, arca_controller_gc_backlog_oldest_age_seconds=25)
        p = s.p1()
        msg = [x for x in p["problems"] if x.startswith("the base not quiet")]
        self.assertEqual(len(msg), 1)
        self.assertIn("GC backlog 1, its oldest 25 s", msg[0])
        self.assertIn(f"at the base sample {p['base_ms']}", msg[0])
        self.assertIn("'node0': 0", msg[0])
        self.assertIn(str(s.ms(90)), msg[0])
        self.assertFalse(p["evaluable"])


class Replay(unittest.TestCase):
    """A run without the revision analysed under it: diagnostic only."""

    def test_the_replay_is_labelled_and_never_admissible(self):
        m = ta.scenario()
        with tempfile.TemporaryDirectory() as d:
            c = cfg(False)
            for name, obj in (("config.json", {"config": c}), ("timeline.json", tl()), ("samples.json", m.samples),
                              ("ledger.json", m.ledgers[0])):
                with open(os.path.join(d, name), "w") as f:
                    json.dump(obj, f)
            for i, name in enumerate(accounting.SMOKE_LOADS, 1):
                p = os.path.join(d, "private", "host", "run", name)
                os.makedirs(p)
                with open(os.path.join(p, "ledger.jsonl"), "w") as f:
                    for r in m.ledgers[i]:
                        f.write(ledger_mod._line(r))
            plain = cap.report(d)
            self.assertNotIn("label", plain)
            rep = cap.report(d, replay_accounting=True)
            self.assertEqual(rep["label"], cap.DIAGNOSTIC)
            self.assertEqual(rep["analysis"]["label"], cap.DIAGNOSTIC)
            self.assertIsNone(rep["gate"])
            self.assertTrue(rep["analysis"]["P1"]["evaluable"], rep["analysis"]["P1"]["problems"])
            # The saved configuration is unchanged by the replay.
            with open(os.path.join(d, "config.json")) as f:
                self.assertNotIn("cohort_accounting", json.load(f)["config"])


if __name__ == "__main__":
    unittest.main()
