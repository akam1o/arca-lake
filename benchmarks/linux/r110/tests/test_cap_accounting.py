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


GC = "arca_controller_gc_collected_total"


def refused(start_s=ta.T_S - 30, stop_s=ta.T_S + 1500, extra=None, until=ta.T_S + 2600):
    """The fill's refusal from ``start_s`` to ``stop_s`` with D1 (200
    deletes at 1/s from T_S) inside it and the hold refused once a second;
    the model's GC count filled in. ``(model, timeline)``."""
    def hold(model):
        for tick in range(1300):
            model.put(ta.T_S + 200 + tick, f"h{tick:06d}", how="admission", stage="4")
        if extra:
            extra(model)

    m = ta.scenario(rate=1, extra=hold, until=until)
    start, stop = am.ms(start_s), am.ms(stop_s)
    for sample in m.samples:
        t = sample["ended_wall_ms"]
        if sample["target"] == "gateway0" and start <= t <= stop:
            sample["values"][cap.ADMISSION]["value"] = 3
        if sample["target"] == cap.CONTROLLER:
            # The generic accounting fixture otherwise stubs GC at zero.
            sample["values"][GC]["value"] = sum(
                g.collected is not None and am.ms(g.collected) <= sample["started_wall_ms"] for g in m.gens.values())
    gw = sorted(s["ended_wall_ms"] for s in m.samples if s["target"] == "gateway0")
    t = tl()
    t["4"].update(order=cap.REFUSAL_FIRST, fill_start_ms=am.ms(2000),
                  refusal_start_ms=next(x for x in gw if x >= start), refusal_end_ms=next(x for x in gw if x > stop))
    return m, t


def p1r(m, t, c=None):
    return cap.phase(cap.Index(m.samples), m.samples, m.ledgers[0], t, c or cfg(), am.NODES, ("gateway0",), "P1",
                     ("4",), judge.VALUES, [m.ledgers[1], m.ledgers[2], m.ledgers[3]])


def row13a(p, t):
    return cap.gate({"P1": p, "P2": {}, "P3": {}}, t, cfg())["13a"]


class RefusalFirstP1(unittest.TestCase):
    """P1R (docs/verification/r110-refusal-first-p1.md §4) and row 13a."""

    def test_clean_refusal_gives_both_witnesses_never_above_the_truth(self):
        m, t = refused()
        p = p1r(m, t)
        self.assertTrue(p["evaluable"], p["problems"])
        self.assertEqual(p["order"], cap.REFUSAL_FIRST)
        pr = p["progress"]
        self.assertTrue(pr["evaluable"] and pr["found"], pr["problems"])
        lo, hi = p["refusal_bracket_ms"]
        self.assertTrue(lo <= pr["ms"] <= hi)
        self.assertGreaterEqual(p["refusal_bracket_s"], judge.VALUES["c1a_min_refusal_s"])
        inst = m.controller_count_instants()
        self.assertLessEqual(pr["lower_bound"], m.cohort_counted_by(inst[pr["ms"]]))
        self.assertGreaterEqual(pr["lower_bound"], 60)
        self.assertEqual(m.cohort_counted_by(inst[p["end_ms"]]), 600)
        self.assertLess(pr["ms"], p["end_ms"])
        self.assertFalse(p["early_reclaim_possible"])
        self.assertEqual(row13a(p, t)["result"], "PASS")
        # A timeline without the mark keeps P1's refusal-free rule.
        del t["4"]["order"]
        old = p1r(m, t)
        self.assertFalse(old["evaluable"])
        self.assertTrue(any("refusal began" in x for x in old["problems"]), old["problems"])
        self.assertNotIn("13a", cap.gate({"P1": old, "P2": {}, "P3": {}}, t, cfg()))

    def test_the_refusal_must_come_first_and_be_the_recorded_one(self):
        m, t = refused(start_s=ta.T_S + 10)
        p = p1r(m, t)
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("before D1's first request" in x for x in p["problems"]), p["problems"])
        self.assertEqual(row13a(p, t)["result"], "NOT EVALUABLE")
        m, t = refused()
        t["4"]["refusal_start_ms"] += 15_000
        p = p1r(m, t)
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("onset of the refusal" in x for x in p["problems"]), p["problems"])

    def test_a_short_refusal_early_in_the_fill_is_not_the_start(self):
        m, t = refused()
        for s in m.samples:
            if s["target"] == "gateway0" and am.ms(2500) <= s["ended_wall_ms"] <= am.ms(2530):
                s["values"][cap.ADMISSION]["value"] = 3
        p = p1r(m, t)
        self.assertTrue(p["evaluable"], p["problems"])
        self.assertEqual(p["fill_refusals_ended"], 1)
        # The earlier refusal's onset recorded as the start: not the refusal
        # in force at D1.
        t["4"]["refusal_start_ms"] = min(s["ended_wall_ms"] for s in m.samples if s["target"] == "gateway0"
                                         and s["ended_wall_ms"] >= am.ms(2500))
        self.assertFalse(p1r(m, t)["evaluable"])

    def test_no_progress_needs_a_known_bound_near_the_bracket_end(self):
        m, t = refused(stop_s=ta.T_S + 1100)
        hi = p1r(m, t)["refusal_bracket_ms"][1]
        for s in m.samples:
            if s["target"] == cap.CONTROLLER and hi - 2 * ta.IV < s["ended_wall_ms"] <= hi:
                s["values"].pop(cap.RECLAIMED)
        pr = p1r(m, t)["progress"]
        self.assertFalse(pr["evaluable"])
        self.assertTrue(any("before the refusal's bracket ended" in x for x in pr["problems"]), pr["problems"])

    def test_later_refusal_unknown_without_samples(self):
        m, t = refused()
        lo = am.ms(ta.T_S + 1600)
        m.samples = [s for s in m.samples if s["target"] != "gateway0" or not lo <= s["ended_wall_ms"] <= lo + 60_000]
        self.assertIsNone(p1r(m, t)["later_refusal"])

    def test_early_recovery_during_the_deletes_gives_no_bracket(self):
        m, t = refused(stop_s=ta.T_S + 100)
        p = p1r(m, t)
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("continuous refusal" in x for x in p["problems"]), p["problems"])

    def test_recovery_before_ten_percent_fails_row_13a(self):
        # The model's bound is known from about T_S + 790 s; D1's first
        # records are counted at about T_S + 1,200 s.
        m, t = refused(stop_s=ta.T_S + 1100)
        p = p1r(m, t)
        self.assertTrue(p["evaluable"], p["problems"])
        pr = p["progress"]
        self.assertTrue(pr["evaluable"], pr["problems"])
        self.assertFalse(pr["found"])
        g = row13a(p, t)
        self.assertEqual(g["result"], "FAIL")
        self.assertLess(g["lower_bound"], g["needed"])
        # A bound unknown at the refusal's last read is no finding.
        m, t = refused(stop_s=ta.T_S + 700)
        pr = p1r(m, t)["progress"]
        self.assertFalse(pr["evaluable"])
        self.assertTrue(any("last controller read" in x for x in pr["problems"]), pr["problems"])

    def test_a_missed_admission_sample_leaves_it_not_evaluable(self):
        m, t = refused()
        lo = t["4"]["refusal_start_ms"]
        gone = [s for s in m.samples if s["target"] == "gateway0" and lo + 300_000 <= s["ended_wall_ms"]][:2]
        m.samples = [s for s in m.samples if not any(s is g for g in gone)]
        p = p1r(m, t)
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("continuous refusal" in x for x in p["problems"]), p["problems"])

    def test_a_second_refusal_is_recorded_never_joined(self):
        # r110-c4 CAP1's stage 5 left the refusal and re-entered it for 60 s.
        m, t = refused()
        clean = p1r(m, t)
        self.assertFalse(clean["later_refusal"])
        for s in m.samples:
            if s["target"] == "gateway0" and am.ms(ta.T_S + 1520) <= s["ended_wall_ms"] <= am.ms(ta.T_S + 1580):
                s["values"][cap.ADMISSION]["value"] = 3
        p = p1r(m, t)
        self.assertTrue(p["evaluable"], p["problems"])
        self.assertTrue(p["later_refusal"])
        self.assertEqual(p["refusal_bracket_ms"], clean["refusal_bracket_ms"])
        self.assertEqual(p["progress"]["ms"], clean["progress"]["ms"])

    def test_flat_gc_or_an_error_across_the_bracket_is_not_evaluable(self):
        m, t = refused()
        for s in m.samples:
            if s["target"] == cap.CONTROLLER:
                s["values"][GC]["value"] = 100
        p = p1r(m, t)
        self.assertFalse(p["progress"]["evaluable"])
        self.assertEqual(row13a(p, t)["result"], "NOT EVALUABLE")
        m, t = refused()
        hi = p1r(m, t)["refusal_bracket_ms"][1]
        errors = "arca_controller_reclaim_errors_total"
        rows = sorted((s for s in m.samples if s["target"] == cap.CONTROLLER), key=lambda s: s["ended_wall_ms"])
        edge = next(s for s in rows if s["started_wall_ms"] >= hi)
        for s in rows:
            if s["ended_wall_ms"] >= edge["ended_wall_ms"]:
                s["values"][errors]["value"] = 1
        # A rise first read by the read after the bracket: it may have
        # happened inside it.
        self.assertFalse(p1r(m, t)["progress"]["evaluable"])
        for s in rows:
            if s["ended_wall_ms"] == edge["ended_wall_ms"]:
                s["values"][errors]["value"] = 0
        self.assertTrue(p1r(m, t)["progress"]["evaluable"])

    def test_aborted_fill_writes_never_fake_progress(self):
        def extra(model):
            for i in range(25):
                model.put(ta.T_S - 240 + i, f"fill{i}", how="failure", stage="4",
                          counter="arca_gateway_meta_txn_exhausted_total")

        m, t = refused(extra=extra)
        p = p1r(m, t)
        self.assertTrue(p["evaluable"], p["problems"])
        pr = p["progress"]
        inst = m.controller_count_instants()
        self.assertGreaterEqual(m.cohort_counted_by(inst[pr["ms"]]), 60)
        self.assertLessEqual(pr["lower_bound"], m.cohort_counted_by(inst[pr["ms"]]))

    def test_needs_the_accounting_revision(self):
        m, t = refused()
        p = p1r(m, t, cfg(False))
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("accounting revision" in x for x in p["problems"]), p["problems"])


def judged(m, t, c=None, quiet=True):
    """C1a and C1b of a refusal-first timeline (``judge.c1*_refusal_first``),
    with D1's last acknowledgement and a quiet point at the first controller
    read started after the chain's floor."""
    _, _, _, ack = cap._deletes(m.ledgers[0], {"4"})
    t["4"]["d1_done_ms"] = ack
    if quiet:
        floor = ack + driver.CHAIN_S * 1000
        t["4"]["d1_quiet_ms"] = min(s["ended_wall_ms"] for s in m.samples if s["target"] == cap.CONTROLLER
                                    and s["started_wall_ms"] >= floor)
    args = (m.samples, m.ledgers[0], t, judge.VALUES, am.NODES, c or cfg(), [m.ledgers[1], m.ledgers[2], m.ledgers[3]])
    return judge.c1a_refusal_first(*args), judge.c1b_refusal_first(*args)


class RefusalFirstJudge(unittest.TestCase):
    """S's C1a and C1b of a refusal-first stage 4 (r110-refusal-first-p1.md
    §4.5, §4.6): P1R's witnesses, the old rules for every other timeline."""

    def test_clean_refusal_passes_both(self):
        m, t = refused()
        a, b = judged(m, t)
        self.assertEqual((a["outcome"], b["outcome"]), (judge.PASSED, judge.PASSED), (a, b))
        self.assertGreaterEqual(a["evidence"]["d1_reclaimed_at_least"], 60)
        self.assertLessEqual(b["evidence"]["drain_ms"], t["4"]["d1_quiet_ms"] + 2 * ta.IV)
        # The whole judgement takes this path only for a marked timeline.
        self.assertTrue(judge.refusal_first(t))
        self.assertFalse(judge.refusal_first({"4": {}}))

    def test_early_recovery_is_inconclusive_not_failed(self):
        m, t = refused(stop_s=ta.T_S + 1100)
        a, b = judged(m, t)
        self.assertEqual(a["outcome"], judge.INCONCLUSIVE)
        self.assertTrue(any("before D1's reclaim was due" in x for x in a["reasons"]), a["reasons"])
        self.assertEqual(b["outcome"], judge.PASSED, b)

    def test_a_reclaim_error_inside_the_refusal_fails_c1a(self):
        m, t = refused()
        lo = am.ms(ta.T_S + 600)
        for s in m.samples:
            if s["target"] == cap.CONTROLLER and s["ended_wall_ms"] >= lo:
                s["values"]["arca_controller_reclaim_errors_total"]["value"] = 1
        a, b = judged(m, t)
        self.assertEqual(a["outcome"], judge.FAILED)
        self.assertEqual(b["outcome"], judge.FAILED)

    def test_quiet_points_outside_the_window(self):
        m, t = refused(until=ta.T_S + 3400)
        a, b = judged(m, t, quiet=False)
        self.assertEqual(b["outcome"], judge.INCONCLUSIVE)
        t["4"]["end_ms"] = t["4"]["d1_done_ms"] + 3_000_001
        _, b = judged(m, t, quiet=False)
        self.assertEqual(b["outcome"], judge.FAILED)
        judged(m, t)
        t["4"].pop("end_ms")
        t["4"]["d1_quiet_ms"] = t["4"]["d1_done_ms"] + 1_000_000
        _, b = judged(m, t, quiet=False)
        self.assertEqual(b["outcome"], judge.INCONCLUSIVE)
        t["4"]["d1_quiet_ms"] = t["4"]["d1_done_ms"] + 3_000_001
        _, b = judged(m, t, quiet=False)
        self.assertEqual(b["outcome"], judge.FAILED)

    def test_without_the_accounting_revision_inconclusive(self):
        m, t = refused()
        a, b = judged(m, t, cfg(False))
        self.assertEqual((a["outcome"], b["outcome"]), (judge.INCONCLUSIVE, judge.INCONCLUSIVE))

    def test_the_whole_judgement_routes_by_the_mark(self):
        m, t = refused()
        judged(m, t)
        res = {r["criterion"]: r for r in judge.judge(m.samples, m.ledgers[0], t, nodes=am.NODES, cfg=cfg(),
                                                     smoke=[m.ledgers[1], m.ledgers[2], m.ledgers[3]])["criteria"]}
        self.assertEqual(res["C1b"]["outcome"], judge.PASSED, res["C1b"])
        self.assertIn("bracket_ms", res["C1a"]["evidence"])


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
