"""T8 (r110-next-plan.md §4.2): stage 6's churn established only with its
planned PUTs and DELETEs, each separately, overall (24,300) and in every
one of the nine 600 s windows (2,700), counted from the ledger's intents on
the load's clock. Negative controls: overall met but one window short, PUT
met and DELETE short, an intent on a boundary, data missing, the plan not
the configuration's. Establishment is apart from C3b's acknowledged share."""

import copy
import os
import unittest

from r110 import common, driver, judge, ledger as ledger_mod, s3
from r110.tests import fakes
from r110.tests import test_c3 as t3
from r110.tests import test_driver as td
from r110.tests import test_load as tl_

S = 1_800_000_000_000  # the churn's start on the load's clock (ms)
WIN = 600_000


def timeline(**churn):
    ch = dict({"planned_seconds": 5400, "rate": 5, "start_wall_ms": S, "end_wall_ms": S + 5_400_000,
               "monotonic_s": 5400.0, "done": True, "end_reason": "schedule-done", "iterations": 27_000}, **churn)
    return {"churn_windows_required": True, "churn_end_recorded": True, "churn_planned": {"seconds": 5400, "rate": 5},
            "6": {"start_ms": S, "end_ms": S + 5_400_000, "completed": True, "schedule_completed": True,
                  "churn": ch}}


class Ledger:
    def __init__(self):
        self.records, self.op = [], 0

    def intent(self, op, t, kind="op", attempt=1, op_id=None, stage="6"):
        if op_id is None:
            self.op += 1
            op_id = self.op
        self.records.append({"type": "intent", "op_id": op_id, "attempt": attempt, "key": f"k{op_id}", "op": op,
                             "stage": stage, "kind": kind, "wall_ms": t})
        self.records.append({"type": "outcome", "op_id": op_id, "attempt": attempt, "result": "ack", "wall_ms": t})
        return op_id

    def window(self, i, puts=3000, deletes=3000):
        """``puts`` and ``deletes`` intents spread over window ``i``."""
        for op, n in (("PUT", puts), ("DELETE", deletes)):
            for j in range(n):
                self.intent(op, S + i * WIN + (j * WIN) // max(n, 1))


def full(skip=None, per=None):
    per = per or {}
    lg = Ledger()
    for i in range(9):
        if i != skip:
            lg.window(i, **per.get(i, {}))
    return lg


class Windows(unittest.TestCase):
    def test_the_floors(self):
        self.assertEqual(judge.churn_window_floors(5400, 5), (24_300, 2_700, 9))
        self.assertEqual(judge.churn_window_floors(5400, 5.0), (24_300, 2_700, 9))
        self.assertIsNone(judge.churn_window_floors(5401, 5))

    def test_the_planned_churn_is_established(self):
        w = judge.churn_windows(full().records, timeline())
        self.assertTrue(w["established"], w["reasons"])
        self.assertEqual(w["put"]["windows"], [3000] * 9)
        self.assertEqual(w.get("delete", {}).get("total"), 27_000)
        # Exactly the floors, every window: still established.
        w = judge.churn_windows(full(per={i: {"puts": 2700, "deletes": 2700} for i in range(9)}).records, timeline())
        self.assertTrue(w["established"], w["reasons"])

    def test_overall_met_one_window_short(self):
        lg = full(per={4: {"puts": 2699}, 5: {"puts": 3500}})
        w = judge.churn_windows(lg.records, timeline())
        self.assertGreaterEqual(w["put"]["total"], 24_300)
        self.assertFalse(w["established"])
        self.assertTrue(any("windows [4]" in r for r in w["reasons"]), w["reasons"])
        # A stall that catches up later: a whole window empty.
        lg = full(skip=2, per={i: {"puts": 3400, "deletes": 3400} for i in range(9)})
        w = judge.churn_windows(lg.records, timeline())
        self.assertGreaterEqual(w["put"]["total"], 24_300)
        self.assertFalse(w["established"])

    def test_put_met_delete_short(self):
        lg = full(per={i: {"deletes": 2600} for i in range(9)})
        w = judge.churn_windows(lg.records, timeline())
        self.assertFalse(w["established"])
        self.assertTrue(w["reasons"] and all("DELETE" in r for r in w["reasons"]), w["reasons"])
        self.assertEqual(w["put"]["total"], 27_000)
        self.assertEqual(w.get("delete", {}).get("total"), 9 * 2600)

    def test_a_boundary_intent_counts_once_in_the_later_window(self):
        lg = full(per={0: {"puts": 2699}, 1: {"puts": 2700}})
        # On window 0's end: window 1's, never window 0's too.
        lg.intent("PUT", S + WIN)
        w = judge.churn_windows(lg.records, timeline())
        self.assertEqual(w["put"]["windows"][:2], [2699, 2701])
        self.assertFalse(w["established"])
        # At the last window's end: outside, in no window and not overall.
        lg = full(per={8: {"puts": 2699}})
        lg.intent("PUT", S + 9 * WIN)
        w = judge.churn_windows(lg.records, timeline())
        self.assertEqual((w["put"]["windows"][8], w["put"]["outside"], w["put"]["total"]), (2699, 1, 8 * 3000 + 2699))
        self.assertFalse(w["established"])
        # Just before the start: outside too, in no window (not the last).
        lg = full(per={0: {"puts": 2699}})
        lg.intent("PUT", S - 1)
        w = judge.churn_windows(lg.records, timeline())
        self.assertEqual((w["put"]["windows"][0], w["put"]["windows"][8], w["put"]["outside"]), (2699, 3000, 1))
        self.assertFalse(w["established"])
        # The last millisecond of window 0 is window 0's.
        lg = full(per={0: {"puts": 2699}})
        lg.intent("PUT", S + WIN - 1)
        self.assertTrue(judge.churn_windows(lg.records, timeline())["established"])

    def test_retries_and_repeated_records_are_not_new_intents(self):
        lg = full(per={3: {"puts": 2699}})
        # A retry (its first attempt's record lost): not a new intent.
        lg.intent("PUT", S + 3 * WIN + 10, kind="retry", attempt=2, op_id=10 ** 9)
        lg.intent("PUT", S + 3 * WIN + 20, op_id=1)  # the same operation's intent again
        lg.intent("PUT", S + 3 * WIN + 30, stage="5-tail")  # another stage's
        lg.intent("PUT", S + 3 * WIN + 40, kind="probe")  # the baseline probe's
        self.assertFalse(judge.churn_windows(lg.records, timeline())["established"])

    def test_missing_data_is_never_established(self):
        recs = full().records
        for tl, records in ((timeline(start_wall_ms=None), recs), (timeline(monotonic_s=None), recs),
                            (timeline(), None), ({"churn_planned": {"seconds": 5400, "rate": 5}}, recs),
                            (dict(timeline(), churn_planned={}), recs)):
            self.assertFalse(judge.churn_windows(records, tl)["established"])
        bad = copy.deepcopy(recs)
        bad[0]["wall_ms"] = None
        self.assertFalse(judge.churn_windows(bad, timeline())["established"])

    def test_a_wall_clock_that_moved_is_not_placed(self):
        w = judge.churn_windows(full().records, timeline(end_wall_ms=S + 5_400_000 + 1_001))
        self.assertFalse(w["established"])
        self.assertTrue(judge.churn_windows(full().records, timeline(end_wall_ms=S + 5_401_000))["established"])

    def test_the_plan_must_be_the_configurations(self):
        lg = full()
        self.assertFalse(judge.churn_windows(lg.records, timeline(rate=1))["established"])
        tl = timeline(rate=1, planned_seconds=5400)
        tl["churn_planned"] = {"seconds": 5400, "rate": 1}  # the 0.2.0 churn is not this campaign's
        # Both sides at 1/s on S's timeline: not S's plan (5,400 s at 5/s).
        w = judge.churn_windows(lg.records, tl)
        self.assertFalse(w["established"])
        self.assertIn("not the plan's", w["reasons"][0])
        tl = timeline(rate=5, planned_seconds=6000)
        tl["churn_planned"] = {"seconds": 6000, "rate": 5}
        self.assertFalse(judge.churn_windows(lg.records, tl)["established"])
        # Unmarked (M's own window): its configured plan is the reference.
        tl = timeline(rate=1)
        tl.pop("churn_windows_required")
        tl["churn_planned"] = {"seconds": 5400, "rate": 1}
        self.assertTrue(judge.churn_windows(lg.records, tl)["established"])
        self.assertFalse(judge.churn_windows(lg.records, timeline(planned_seconds=5000))["established"])


def samples(t0, t1):
    out, t = [], t0 - 15_000
    while t <= t1 + 15_000:
        for g, k in (("gateway0", "arca_gateway_admission_state"), ("controller", "arca_controller_backpressure_state")):
            out.append({"target": g, "status": "ok", "ended_wall_ms": t, "values": {k: {"value": 0}}})
        t += 15_000
    return out


class Criteria(unittest.TestCase):
    """C3b and C4 never Passed without the windows; C3b's acknowledged
    share is judged apart."""

    def test_c3b_needs_the_windows_and_judges_its_ratio_apart(self):
        sm = samples(S, S + 5_400_000)
        ok = judge.c3b(sm, full().records, timeline(), judge.VALUES)
        self.assertEqual(ok["outcome"], judge.PASSED, ok["reasons"])
        short = judge.c3b(sm, full(per={4: {"deletes": 10}}).records, timeline(), judge.VALUES)
        self.assertEqual(short["outcome"], judge.INCONCLUSIVE)
        self.assertIn("not established", short["reasons"][0])
        # Established, but the product refused PUTs: Failed on the ratio.
        lg = full()
        for r in lg.records:
            if r["type"] == "outcome" and r["op_id"] % 50 == 0:
                r["result"] = "unknown"
        res = judge.c3b(sm, lg.records, timeline(), judge.VALUES)
        self.assertEqual(res["outcome"], judge.FAILED, res["reasons"])

    def test_c4_needs_the_windows(self):
        res = judge.c4([], full(per={0: {"puts": 0}}).records, timeline(), judge.VALUES, ("node0",))
        self.assertEqual(res["outcome"], judge.INCONCLUSIVE)
        self.assertIn("not established", res["reasons"][0])

    def test_an_unmarked_timeline_is_judged_as_before(self):
        tl = timeline()
        tl.pop("churn_windows_required")
        sm = samples(S, S + 5_400_000)
        self.assertEqual(judge.c3b(sm, full(per={4: {"deletes": 10}}).records, tl, judge.VALUES)["outcome"],
                         judge.PASSED)


class LoadClock(tl_.Base):
    """The load's churn at 5 per second on its fixed schedule (virtual
    clock): its intents, on its own clock, fill every window."""

    churn = tl_.ChurnEnd.churn

    def test_the_load_records_the_time_base_and_fills_the_windows(self):
        ld, out = self.churn(fakes.ok, {"max_live": 10_000}, seconds=600, rate=5, min_live=0)
        self.assertEqual(out["end_reason"], "schedule-done")
        self.assertEqual(out["end_wall_ms"] - out["start_wall_ms"], round(out["monotonic_s"] * 1000))
        records, _ = ledger_mod.read(ld.ledger.path)
        tl = {"churn_planned": {"seconds": 600, "rate": 5},
              "6": {"churn": dict(out, planned_seconds=600, rate=5)}}
        w = judge.churn_windows(records, tl)
        self.assertTrue(w["established"], w["reasons"])
        self.assertEqual((w["put"]["total"], w["delete"]["total"]), (3000, 3000))
        ld.close()


class ProductFailure(tl_.Base):
    """The review of #103: the churn as load.py runs it (the S plan, 5,400 s
    at 5/s, the live set at L1 with the baseline object), its ledger judged.
    A product that does not acknowledge about 14 % of the PUTs (1 in 7) sends fewer
    DELETEs (an iteration whose PUT was not acknowledged leaves the live
    set at its minimum) and the churn is not established: C3b is still
    Failed on its own rule. A pure sending shortfall with every request
    acknowledged is Inconclusive."""

    L1 = 10

    def run_churn(self, answer):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, answer)
        ld = self.load(c, {"max_live": 10_000, "max_attempts": 200_000}, clock)
        ld.step({"kind": "put", "stage": "3", "keys": [f"b{i:05d}" for i in range(self.L1)]})
        ld.step({"kind": "put", "stage": "3", "keys": [driver.BASE_KEY]})
        ld.protected.add(driver.BASE_KEY)
        out = ld.step({"kind": "churn", "stage": "6", "prefix": "c", "seconds": 5400, "rate": 5,
                       "min_live": self.L1})
        records, _ = ledger_mod.read(ld.ledger.path)
        ch = driver.churn_end(out, 5400, 5)
        tl = {"churn_windows_required": True, "churn_end_recorded": True,
              "churn_planned": {"seconds": 5400, "rate": 5},
              "6": {"start_ms": out["start_wall_ms"], "end_ms": out["end_wall_ms"], "churn": ch,
                    "schedule_completed": ch["done"], "completed": False}}
        sm = samples(out["start_wall_ms"], out["end_wall_ms"])
        return out, records, tl, judge.c3b(sm, records, tl, judge.VALUES)

    def test_one_in_seven_puts_not_acknowledged_is_failed(self):
        n = {"puts": 0}

        def answer(method, *a):
            if method == "PUT":
                n["puts"] += 1
                if n["puts"] > self.L1 + 1 and n["puts"] % 7 == 0:  # ~14 % of the churn's PUTs lost
                    return s3.Response(0, b"", error="timeout", sent=True)
            return fakes.ok(method)

        out, records, tl, res = self.run_churn(answer)
        w = judge.churn_windows(records, tl)
        self.assertFalse(w["established"])
        # DELETE short, every window, and accounted for by the PUTs not acknowledged.
        self.assertTrue(all("DELETE" in r for r in w["reasons"]), w["reasons"])
        self.assertEqual(w["delete_shortfall_from_unacknowledged_puts"], list(range(9)))
        self.assertGreater(sum(out["delete_skipped"]["put-not-acknowledged"]), 3000)
        self.assertEqual(res["outcome"], judge.FAILED, res["reasons"])

    def test_a_sending_shortfall_with_every_request_acknowledged_is_inconclusive(self):
        """A stall of 700 s in window 3 (every answer acknowledged): window 3
        short, the churn not established, nothing for C3b to fail."""
        holder = {"done": False}

        def answer(method, *a):
            if method == "PUT" and not holder["done"] and holder["clock"].monotonic() > holder["t"] + 1900:
                holder["done"] = True
                holder["clock"].advance(700)
            return fakes.ok(method)

        clock = common.FakeClock()
        holder.update(clock=clock, t=clock.monotonic())
        orig = common.FakeClock
        try:
            common.FakeClock = lambda: clock  # the load below runs on this clock
            out, records, tl, res = self.run_churn(answer)
        finally:
            common.FakeClock = orig
        w = judge.churn_windows(records, tl)
        self.assertTrue(holder["done"])
        self.assertFalse(w["established"])
        self.assertEqual(w["put_not_acknowledged"], [0] * 9)
        self.assertEqual(res["outcome"], judge.INCONCLUSIVE, res["reasons"])
        self.assertTrue(any("not established" in r for r in res["reasons"]), res["reasons"])


class Driver(td.EngineBase):
    def setUp(self):
        super().setUp()
        cfg = t3.s_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        self.cfg = driver.validate(cfg)

    def cluster(self, ledger, result):
        c = td.FakeCluster(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.churn_result = result
        c.ledger_records = lambda: ledger.records
        return c

    def test_stage_6_completed_only_with_the_windows(self):
        res = {"start_wall_ms": S, "end_wall_ms": S + 5_400_000, "monotonic_s": 5400.0}
        run = driver.Run(self.cfg, self.cluster(full(per={6: {"deletes": 100}}), res), driver.Evidence(
            os.path.join(self.dir, "e1"), self.cfg["run_id"]), self.clock, poll_s=15)
        run.tl["6"] = {}
        churn = [st for st in driver.stages(self.cfg) if st["stage"] == "6"][0]["steps"][0]
        self.assertFalse(run._churn("6", churn, self.clock.monotonic() + 10_000))
        self.assertFalse(run.tl["6"]["churn"]["windows"]["established"])
        self.assertTrue(run.tl.get("churn_windows_required"))
        self.assertEqual((run.tl["6"]["completed"], run.tl["6"].get("schedule_completed")), (False, True))
        run = driver.Run(self.cfg, self.cluster(full(), res), driver.Evidence(
            os.path.join(self.dir, "e2"), self.cfg["run_id"]), self.clock, poll_s=15)
        run.tl["6"] = {}
        self.assertTrue(run._churn("6", churn, self.clock.monotonic() + 10_000))
        # An unreadable ledger: never completed.
        c = self.cluster(full(), res)

        def boom():
            raise OSError("ssh")
        c.ledger_records = boom
        run = driver.Run(self.cfg, c, driver.Evidence(os.path.join(self.dir, "e3"), self.cfg["run_id"]), self.clock,
                         poll_s=15)
        run.tl["6"] = {}
        self.assertFalse(run._churn("6", churn, self.clock.monotonic() + 10_000))


if __name__ == "__main__":
    unittest.main()
