"""CAP1, the reclaim capacity measurement (r110-next-plan.md §15 "CAP1"):
its run ID and kind, its approval and its place in the attempt ledger, its
outcome (never judged for R-110), the analysis by the pre-fixed rules on
synthetic evidence, and S's and CAP's whole stage paths through the real
driver against a simulated cluster.

Local tests only, never a host measurement: the samples and the ledger are
synthesised from a model of H's chain (GC grace 600 s on a 30 s GC
cadence, the nodes' retention 600 s, a reclaim pass every 60 s after the
last one), on a virtual clock."""

import bisect
import collections
import copy
import json
import math
import os
import tempfile
import unittest
from unittest.mock import patch

from r110 import cap, campaign as c3, common, driver, judge, remote
from r110.tests import test_c3 as t3
from r110.tests import test_driver as td

CAP_ID = "r110-c3-cap1-20270101T000000Z"
CAP2_ID = "r110-c3-cap2-20270101T000000Z"
NODES = ("node0", "node1", "node2", "node3")
PROCS = ("fdb", "controller", "gateway0", "load", "sampler") + NODES
IV = 15_000


def cap_cfg(run_id=CAP_ID, r_b=106_000):
    cfg = t3.s_cfg(run_id, r_b)
    for k in ("run_dir", "fdb_data"):
        cfg["remote"][k] = cfg["remote"][k].replace("r110-c3-m1-20270101T000000Z", run_id)
    return cfg


# -- a model of H's chain ------------------------------------------------------


class Chain:
    """Deletes and their records' path through GC and reclaim, as functions
    of time (seconds of the virtual clock): GC on a 30 s grid collects a
    generation ``grace`` after its delete and retires its 3 records on 3
    of the 4 nodes; each is due ``retention`` later and reclaimed by the
    next pass (passes every ``period`` s, each ``pass_s`` long, counted at
    its end)."""

    def __init__(self, t0, grace=600, retention=600, gc_every=30, period=61, pass_s=1.0, rate=1500.0):
        self.t0, self.grace, self.retention = t0, grace, retention
        self.gc_every, self.period, self.pass_s, self.rate = gc_every, period, pass_s, rate
        self.req, self.gc, self.rec = [], [], []
        self.node_gc = {n: [] for n in NODES}
        self.node_rec = {n: [] for n in NODES}
        self.per_pass = collections.Counter()
        self.dirty = False
        self.n = 0

    def _next(self, t, every, origin):
        k = -(-(t - origin) // every)
        return origin + k * every

    def delete(self, t):
        gc = self._next(t + self.grace, self.gc_every, self.t0)
        tick = self._next(gc + self.retention, self.period, self.t0)
        rec = tick + self.pass_s
        self.req.append(t)
        self.gc.append(gc)
        self.rec.append(rec)
        for i in range(3):
            n = NODES[(self.n + i) % 4]
            self.node_gc[n].append(gc)
            self.node_rec[n].append(rec)
        self.per_pass[rec] += 3
        self.n += 1
        self.dirty = True

    def _sort(self):
        if self.dirty:
            for x in [self.req, self.gc, self.rec] + list(self.node_gc.values()) + list(self.node_rec.values()):
                x.sort()
            self.dirty = False

    def state(self, t):
        self._sort()
        c = lambda xs: bisect.bisect_right(xs, t)  # noqa: E731
        last = self.t0 + ((t - self.t0 - self.pass_s) // self.period) * self.period + self.pass_s
        n = self.per_pass.get(last, 0) if last <= t else 0
        return {"reclaimed": 3 * c(self.rec), "gc_backlog": c(self.req) - c(self.gc), "collected": c(self.gc),
                "pending": {n_: c(self.node_gc[n_]) - c(self.node_rec[n_]) for n_ in NODES},
                "pass_s": round(0.2 + n / self.rate, 3)}


def metrics_round(chain, t_s, wall_ms, admission=0, extra=None):
    """One sampler round at virtual time ``t_s`` (wall ``wall_ms``)."""
    st = chain.state(t_s)
    mk = lambda target, vals: {"target": target, "status": "ok", "ended_wall_ms": wall_ms,  # noqa: E731
                               "started_wall_ms": wall_ms,
                               "values": {k: {"value": v, "unit": "count"} for k, v in vals.items()}}
    ctl = {"arca_controller_gc_backlog": st["gc_backlog"], "arca_controller_backpressure_state": 0,
           "arca_controller_reclaimed_total": st["reclaimed"], cap.PASS_RECLAIM: st["pass_s"], cap.PASS_GC: 0.1,
           "arca_controller_gc_collected_total": st["collected"], "arca_controller_gc_backlog_oldest_age_seconds": 0,
           "arca_controller_nodes_write_ownership_lenient": 0, "arca_controller_gc_skipped_referenced_total": 0,
           "arca_controller_reclaim_refused_total": 0, "arca_controller_reclaim_errors_total": 0,
           "arca_controller_leader": 1, "arca_controller_leader_token": 7,
           "arca_controller_leader_acquired_total": 1, "arca_controller_leader_lost_total": 0,
           "arca_controller_delete_fence_open": 1, "arca_controller_delete_fence_generation": 2,
           "arca_controller_delete_fence_nodes_stale": 0, "arca_controller_passes_skipped_by_state_total": 0,
           "arca_controller_task_errors_total": 0}
    out = [mk("gateway0", {"arca_gateway_admission_state": admission, "arca_gateway_node_capacity_refusals_total": 0,
                           **{k: 0 for k in judge.QUEUE_REFUSALS}}),
           mk("controller", ctl), mk("controller-log", {"reconcile_deleted": 0})]
    for n in NODES:
        out.append(mk(n, {cap.PENDING: st["pending"][n], "arca_node_write_ownership_strict": 1,
                          "arca_node_writes_unproven_total": 0, "arca_node_reclaim_damaged": 0,
                          "arca_node_delete_fence_open": 1, "arca_node_delete_fence_generation": 2,
                          "arca_node_compaction_backlog_bytes": 0, **{k: 0 for k in c3.COMPACTION_KEYS}}))
    # The third campaign's measurement targets (remote.measurement_targets):
    # every process's RSS and CPU time, the host's memory, the private
    # FoundationDB's and the nodes' directories.
    for p in PROCS:
        out.append(mk(f"proc-{p}", {"cpu_seconds": t_s, "rss_bytes": 64 << 20}))
    out.append(mk("host", {"mem_available_bytes": 6 << 30}))
    for d in ("fdb-data", "fdb-trace") + tuple(f"{n}-dir" for n in NODES):
        out.append(mk(d, {"allocated_bytes": 64 << 20, "apparent_bytes": 64 << 20}))
    for x in out:
        x["values"].update({k: {"value": v, "unit": "count"} for k, v in (extra or {}).get(x["target"], {}).items()})
    return out


class Ledger:
    def __init__(self):
        self.records, self.op = [], 0

    def op_(self, stage, kind, op, key, wall_ms, result="ack"):
        self.op += 1
        self.records.append({"type": "intent", "op_id": self.op, "attempt": 1, "key": key, "op": op,
                             "stage": stage, "kind": kind, "wall_ms": wall_ms})
        if result is not None:
            self.records.append({"type": "outcome", "op_id": self.op, "attempt": 1, "result": result,
                                 "wall_ms": wall_ms + 50, "seconds": 0.05})


# -- the analysis on synthetic evidence -----------------------------------------


WALL0 = 1_800_000_000_000


class Synthetic:
    """A run's evidence at the plan's chain: stage 4's D1 deletes at the
    bucket's rate from t = 100 s, sampled every 15 s to ``end``."""

    def __init__(self, d1=600, rate=19.8, end=4000, refusal_at=None, stage="4", admission=None):
        self.chain, self.ledger = Chain(0), Ledger()
        self.ms = lambda t: WALL0 + int(t * 1000)  # noqa: E731
        for i in range(d1):
            t = 100 + i / rate
            self.chain.delete(t)
            self.ledger.op_(stage, "op", "DELETE", f"b{i:05d}", self.ms(t))
        self.d1_done = 100 + d1 / rate
        self.samples = []
        t = 0
        while t <= end:
            adm = admission(t) if admission else 3 if refusal_at is not None and t >= refusal_at else 0
            self.samples += metrics_round(self.chain, t, self.ms(t), admission=adm)
            t += 15
        self.tl = {"4": {"start_ms": self.ms(50), "end_ms": self.ms(end), "d1_done_ms": self.ms(self.d1_done)}}
        if refusal_at is not None:
            self.tl["4"]["refusal_start_ms"] = self.ms(refusal_at)
        self.cfg = cap_cfg()

    def p1(self):
        return cap.phase(cap.Index(self.samples), self.samples, self.ledger.records, self.tl, self.cfg, NODES,
                         ("gateway0",), "P1", ("4",), judge.VALUES)

    def edit(self, target, t0, t1, **vals):
        for x in self.samples:
            if x["target"] == target and self.ms(t0) <= x["ended_wall_ms"] <= self.ms(t1):
                x["values"].update({k: {"value": v, "unit": "count"} for k, v in vals.items()})

    def drop(self, target, t0, t1):
        self.samples = [x for x in self.samples if not (x["target"] == target
                                                        and self.ms(t0) <= x["ended_wall_ms"] <= self.ms(t1))]


class Analysis(unittest.TestCase):
    def test_a_clean_drain_is_measured_by_the_rules(self):
        s = Synthetic()
        p = s.p1()
        self.assertTrue(p["evaluable"], p["problems"])
        self.assertEqual((p["deletes"], p["records_expected"], p["records"]), (600, 1800, 1800))
        # R2: the window from the first request + 1,200 s; R3: the first
        # sample showing every record reclaimed and nothing pending.
        self.assertEqual(p["window_start_ms"], s.ms(100 + 1200))
        st_end = (p["end_ms"] - WALL0) / 1000
        last_rec = max(s.chain.rec)
        self.assertGreaterEqual(st_end, last_rec)
        self.assertLess(st_end, last_rec + 15.001)
        self.assertAlmostEqual(p["window_s"], st_end - 1300, places=3)
        self.assertAlmostEqual(p["drain_rate_records_per_s"], 1800 / p["window_s"])
        # R6: each pass, its records and time; the in-pass capacity.
        self.assertEqual(sum(x["records"] for x in p["pass_list"]), 1800)
        for x in p["pass_list"]:
            self.assertAlmostEqual(x["seconds"], 0.2 + x["records"] / 1500, places=3)
        self.assertIsNotNone(p["capacity"]["c_lb_records_per_s"])
        self.assertEqual(p["compaction_tail"]["max_s"], 0.0)

    def test_the_end_needs_every_node_back_to_its_base(self):
        s = Synthetic()
        p0 = s.p1()
        # The count reached, one node still showing records pending for two
        # more rounds: the end moves to its first round at the base.
        s.edit("node2", (p0["end_ms"] - WALL0) / 1000 - 1, (p0["end_ms"] - WALL0) / 1000 + 20,
               **{cap.PENDING: 3})
        p = s.p1()
        self.assertTrue(p["evaluable"], p["problems"])
        self.assertEqual(p["end_ms"], p0["end_ms"] + 2 * IV)

    def test_a_refusal_before_the_drain_ended_is_not_evaluable(self):
        # The reviewer's P1 rule: aborted generations of refused writes are
        # retired too; a refusal (admission 3, or stage 4's recorded start)
        # before the end leaves P1 not evaluable.
        s = Synthetic(refusal_at=1000)
        p = s.p1()
        self.assertFalse(p["evaluable"])
        self.assertTrue(any("refusal began" in x for x in p["problems"]), p["problems"])
        self.assertTrue(any("admission state 3" in x for x in p["problems"]), p["problems"])
        s = Synthetic(refusal_at=3000)
        self.assertTrue(s.p1()["evaluable"])

    def test_aborted_writes_or_orphans_in_the_count_are_not_evaluable(self):
        for target, key in (("gateway0", "arca_gateway_node_capacity_refusals_total"),
                            ("gateway0", judge.QUEUE_REFUSALS[0]), ("controller-log", "reconcile_deleted")):
            s = Synthetic()
            s.edit(target, 600, 4000, **{key: 2})
            p = s.p1()
            self.assertFalse(p["evaluable"], key)
            self.assertTrue(any("other records in the reclaimed count" in x for x in p["problems"]), p["problems"])

    def test_gaps_resets_restarts_and_changes_are_not_evaluable(self):
        cases = [
            (lambda s: s.drop("controller", 1000, 1035), "controller: a sample gap"),
            (lambda s: s.drop("node3", 1000, 1035), "node3: a sample gap"),
            (lambda s: s.edit("controller", 1000, 4000, arca_controller_gc_collected_total=0),
             "went back"),
            (lambda s: s.edit("node1", 1000, 4000, **{c3.COMPACTION_KEYS[1]: -1}), "node1"),
            (lambda s: s.edit("controller", 1000, 4000, arca_controller_leader_token=8), "leader_token changed"),
            (lambda s: s.edit("controller", 1005, 1005, arca_controller_leader=0), "not the leader"),
            (lambda s: s.edit("controller", 1000, 4000, arca_controller_leader_acquired_total=2),
             "leader_acquired_total changed"),
            (lambda s: s.edit("controller", 1000, 4000, arca_controller_delete_fence_generation=3),
             "delete_fence_generation changed"),
            (lambda s: s.edit("controller", 1005, 1005, arca_controller_delete_fence_open=0), "fence not open"),
            (lambda s: s.edit("controller", 1005, 1005, arca_controller_delete_fence_nodes_stale=1), "stale"),
            (lambda s: s.edit("node0", 1005, 1005, arca_node_delete_fence_open=0), "node0"),
            (lambda s: s.edit("node0", 1000, 4000, arca_node_delete_fence_generation=3), "node0"),
            (lambda s: s.edit("controller", 1000, 4000, arca_controller_passes_skipped_by_state_total=1),
             "passes_skipped_by_state_total"),
        ]
        for f, want in cases:
            s = Synthetic()
            if "went back" in want:
                # A counter going back: the GC count from its value to 0.
                for x in s.samples:
                    if x["target"] == "controller" and x["ended_wall_ms"] >= s.ms(1000):
                        x["values"]["arca_controller_gc_collected_total"]["value"] = 0
            else:
                f(s)
            p = s.p1()
            self.assertFalse(p["evaluable"], want)
            self.assertTrue(any(want in x for x in p["problems"]), (want, p["problems"]))

    def test_a_process_restart_is_not_evaluable(self):
        s = Synthetic()
        s.edit("proc-controller", 1020, 4000, cpu_seconds=0.5)
        p = s.p1()
        self.assertFalse(p["evaluable"])
        self.assertIn("proc-controller: its CPU time went back (the process restarted)", p["problems"])

    def test_a_process_not_sampled_is_not_evaluable(self):
        # Review of #115: no samples must never read as no restart.
        for p_ in ("fdb", "controller", "gateway0", "node2"):
            s = Synthetic()
            s.drop(f"proc-{p_}", 0, 4000)
            p = s.p1()
            self.assertFalse(p["evaluable"], p_)
            self.assertIn(f"proc-{p_}: its CPU time not sampled over the window (a restart would not be seen)",
                          p["problems"])
        s = Synthetic()
        s.drop("proc-node1", 1000, 1035)  # a gap inside the window
        self.assertFalse(s.p1()["evaluable"])
        s = Synthetic()
        s.drop("proc-load", 0, 4000)  # not one whose restart the reclaim depends on
        self.assertTrue(s.p1()["evaluable"])

    def test_a_required_value_not_sampled_is_not_evaluable(self):
        s = Synthetic()
        for x in s.samples:
            x["values"].pop("arca_controller_leader_token", None)
        p = s.p1()
        self.assertIn("controller arca_controller_leader_token: not sampled", p["problems"])

    def test_not_drained_and_other_deletes_and_an_unquiet_base(self):
        s = Synthetic(end=1350)
        self.assertTrue(any("not drained" in x for x in s.p1()["problems"]))
        s = Synthetic()
        s.ledger.op_("3", "op", "DELETE", "x", s.ms(200))
        self.assertIn("1 DELETE requests of other stages could be reclaimed by the end", s.p1()["problems"])
        s = Synthetic()
        s.edit("node1", 0, 120, **{cap.PENDING: 5})
        self.assertTrue(any("the base not quiet" in x for x in s.p1()["problems"]))

    def test_a_counter_part_not_sampled_is_not_evaluable(self):
        s = Synthetic()
        s.drop("controller-log", 0, 4000)
        p = s.p1()
        self.assertIn("reconcile_deleted not sampled over the window", p["problems"])

    def test_a_gc_backlog_at_the_base_is_not_evaluable(self):
        # And the gauge at H's cap (L-T10: at least 200,000, never quiet).
        for backlog in (4, 200_000):
            with self.subTest(backlog=backlog):
                s = Synthetic()
                s.edit("controller", 0, 90, arca_controller_gc_backlog=backlog)
                p = s.p1()
                self.assertTrue(any("the base not quiet" in x for x in p["problems"]), p["problems"])

    def test_a_count_risen_before_the_chains_floor_is_not_evaluable(self):
        # Other records in the count: it reaches 3n at 300 s, before any of
        # the cohort's could be reclaimed (1,300 s), nothing pending.
        s = Synthetic()
        for x in s.samples:
            if x["target"] == "controller" and x["ended_wall_ms"] >= s.ms(300):
                x["values"][cap.RECLAIMED]["value"] += 1800
        p = s.p1()
        self.assertLessEqual(p["end_ms"], p["window_start_ms"])
        self.assertIn("drained before the chain's floor: other records in the reclaimed count", p["problems"])

    def test_a_base_sample_too_old_is_not_a_base(self):
        s = Synthetic()
        s.drop("controller", 40, 100)  # the last before the first delete (100 s) at 30 s
        p = s.p1()
        self.assertEqual(p["problems"], ["the reclaimed count not sampled before the first delete"])

    def test_a_refused_delete_is_not_in_the_cohort_and_an_unknown_one_is(self):
        s = Synthetic()
        s.ledger.op_("4", "op", "DELETE", "r", s.ms(120), result="refused")
        s.ledger.op_("4", "op", "DELETE", "u", s.ms(120), result=None)
        p = s.p1()
        self.assertEqual(p["deletes"], 601)
        self.assertFalse(p["evaluable"])  # 3 x 601 never reclaimed: not drained

    def test_the_compaction_tail_is_reported_apart(self):
        s = Synthetic()
        p0 = s.p1()
        e = (p0["end_ms"] - WALL0) / 1000
        s.edit("node1", e, e + 44, arca_node_compaction_backlog_bytes=1 << 20)
        p = s.p1()
        self.assertTrue(p["evaluable"])
        self.assertEqual(p["window_s"], p0["window_s"])
        self.assertEqual(p["compaction_tail"]["per_node_s"]["node1"], 45.0)
        self.assertEqual(p["compaction_tail"]["max_s"], 45.0)
        s.edit("node1", e, 4000, arca_node_compaction_backlog_bytes=1 << 20)
        self.assertIsNone(s.p1()["compaction_tail"]["max_s"])


class CarriedRefusal(unittest.TestCase):
    """R5a (§15 "2026-12-07, after CAP1: corrected rules, CAP2 (slot 4) and
    S1 (slot 5)"; from CAP2 on): stage 4 ends at its designed
    refusal, which stays in force into stage 5 until stage 5's own records
    are reclaimed (CAP1: admission 3 from 37 s before stage 5 to 1,388 s
    into it). P2 begins under it: not by itself a reason for not
    evaluable. P1 keeps the refusal rule, and every phase keeps its other
    checks."""

    REFUSAL, CLEAR = 60, 1200

    def carried(self, stage="5", admission=None, refusal_start=REFUSAL, own=False, **kw):
        adm = admission or (lambda t: 3 if self.REFUSAL <= t < self.CLEAR else 0)
        s = Synthetic(stage=stage, admission=adm, **kw)
        s.tl = {"4": {"start_ms": s.ms(-3000), "end_ms": s.ms(95)},
                "5": {"start_ms": s.ms(95), "end_ms": s.ms(4000)}}
        if refusal_start is not None:
            s.tl["5" if own else "4"]["refusal_start_ms"] = s.ms(refusal_start)
        return s

    def phase(self, s, name="P2"):
        st = cap.PHASES[name]
        return cap.phase(cap.Index(s.samples), s.samples, s.ledger.records, s.tl, s.cfg, NODES, ("gateway0",), name,
                         st, judge.VALUES)

    def test_p2_under_the_carried_refusal_is_evaluable(self):
        # Fails on 9bfe4c73: "gateway0: writes refused (admission state 3 or
        # more) before the drain ended".
        s = self.carried()
        p = self.phase(s)
        self.assertTrue(p["evaluable"], p["problems"])
        self.assertEqual((p["deletes"], p["records"]), (600, 1800))
        adm = dict(cap.Index(s.samples).series("gateway0", cap.ADMISSION))
        self.assertEqual(adm[p["base_ms"]], 3)
        self.assertEqual(adm[s.ms(105)], 3)  # after the first delete
        self.assertGreater(p["end_ms"], s.ms(self.CLEAR))
        # The carried refusal is the latest recorded at or before the base;
        # one a later stage records is not it.
        s.tl["6"] = {"start_ms": s.ms(5000), "end_ms": s.ms(6000), "refusal_start_ms": s.ms(5500)}
        self.assertTrue(self.phase(s)["evaluable"], self.phase(s)["problems"])
        # The same for P3 (stages 5-tail and 6): the rule is the phase's place.
        s = self.carried(stage="6")
        s.tl["6"] = s.tl.pop("5")
        self.assertTrue(self.phase(s, "P3")["evaluable"], self.phase(s, "P3")["problems"])

    def test_p1_keeps_the_refusal_rule(self):
        # The same carried state inside P1's window (stage 4's deletes): not
        # evaluable, whether it began before the base or after it.
        s = self.carried(stage="4")
        s.tl["3"] = dict(s.tl["4"])
        s.tl["4"] = {"start_ms": s.ms(95), "end_ms": s.ms(4000)}
        p = self.phase(s, "P1")
        self.assertFalse(p["evaluable"])
        self.assertIn("gateway0: writes refused (admission state 3 or more) before the drain ended", p["problems"])
        s = Synthetic(admission=lambda t: 3 if 500 <= t < 520 else 0)
        self.assertIn("gateway0: writes refused (admission state 3 or more) before the drain ended",
                      self.phase(s, "P1")["problems"])

    def test_the_refusal_start_before_at_and_after_the_drains_end(self):
        end = Synthetic().p1()["end_ms"]
        for name, stage in (("P1", "4"), ("P2", "5")):
            for dt, ok in ((-1, False), (0, False), (1, True)):
                s = Synthetic(stage=stage)
                s.tl = {stage: {"start_ms": s.ms(50), "end_ms": s.ms(4000), "refusal_start_ms": end + dt}}
                p = self.phase(s, name)
                self.assertEqual(p["end_ms"], end)
                self.assertEqual(p["evaluable"], ok, (name, dt, p["problems"]))
                if not ok:
                    self.assertIn(f"stage {stage}'s refusal began at {end + dt}, before the drain ended at {end}",
                                  p["problems"])

    def test_a_refusal_not_carried_in_is_not_evaluable(self):
        cases = [
            # No earlier stage recorded the refusal in force at the base.
            (dict(refusal_start=None), "not carried in from an earlier stage's recorded refusal"),
            # Recorded, but the state not refused from that start to the base.
            (dict(admission=lambda t: 3 if t >= self.REFUSAL and not 70 <= t < 80 and t < self.CLEAR else 0),
             "not carried in from an earlier stage's recorded refusal"),
            # Recorded by the phase's own stage, not an earlier one.
            (dict(own=True), "not carried in from an earlier stage's recorded refusal"),
            # Recorded after the base.
            (dict(refusal_start=92), "not carried in from an earlier stage's recorded refusal"),
            # Back to 3 after it fell below.
            (dict(admission=lambda t: 3 if self.REFUSAL <= t < self.CLEAR or 1250 <= t < 1270 else 0),
             "beginning inside the window"),
            # A refusal beginning inside the window.
            (dict(admission=lambda t: 3 if 600 <= t < 700 else 0), "beginning inside the window"),
        ]
        for kw, want in cases:
            with self.subTest(want=want, kw=sorted(kw)):
                p = self.phase(self.carried(**kw))
                self.assertFalse(p["evaluable"])
                self.assertTrue(any(want in x for x in p["problems"]), p["problems"])

    def test_the_carried_state_never_rises(self):
        # Another refusal replacing the carried one (a worse state is
        # entered at once): a rise from its start, before the base or inside
        # the window's refused part, is not evaluable.
        hold = lambda t, v: v if self.REFUSAL <= t < self.CLEAR else 0  # noqa: E731
        for when in (75, 600):
            with self.subTest(rise_at=when):
                p = self.phase(self.carried(admission=lambda t, w=when: hold(t, 4 if t >= w else 3)))
                self.assertFalse(p["evaluable"])
                self.assertIn("gateway0: the carried refusal's state rose (3 to 4): another refusal replaced it",
                              p["problems"])
        # The same value throughout (3 or 4), or the controller's one-step
        # recovery 4 to 3 (backpressure.rs step_inner): carried.
        for adm in (lambda t: hold(t, 4), lambda t: hold(t, 4 if t < 75 else 3),
                    lambda t: hold(t, 4 if t < 600 else 3)):
            p = self.phase(self.carried(admission=adm))
            self.assertTrue(p["evaluable"], p["problems"])

    def test_the_admission_state_not_sampled_is_not_evaluable(self):
        for name, stage in (("P1", "4"), ("P2", "5")):
            s = self.carried(stage=stage) if name == "P2" else Synthetic()
            for x in s.samples:
                if x["target"] == "gateway0" and s.ms(600) <= x["ended_wall_ms"] <= s.ms(640):
                    x["values"].pop(cap.ADMISSION)
            p = self.phase(s, name)
            self.assertIn("gateway0: its admission state not sampled over the window (a refusal would not be seen)",
                          p["problems"])
        # The refusal's course before the base not sampled: not carried.
        s = self.carried()
        s.drop("gateway0", 60, 91)
        self.assertTrue(any("not carried in" in x or "not sampled" in x for x in self.phase(s)["problems"]))

    def test_every_contamination_check_still_holds_under_the_carried_refusal(self):
        for target, key in (("gateway0", "arca_gateway_node_capacity_refusals_total"),
                            ("gateway0", judge.QUEUE_REFUSALS[0]), ("gateway0", judge.QUEUE_REFUSALS[1]),
                            ("controller-log", "reconcile_deleted")):
            with self.subTest(key=key):
                s = self.carried()
                s.edit(target, 600, 4000, **{key: 2})
                p = self.phase(s)
                self.assertFalse(p["evaluable"])
                self.assertTrue(any("other records in the reclaimed count" in x for x in p["problems"]), p["problems"])
        s = self.carried()
        s.ledger.op_("4", "op", "DELETE", "x", s.ms(200))
        self.assertIn("1 DELETE requests of other stages could be reclaimed by the end", self.phase(s)["problems"])
        s = self.carried()
        s.edit("node1", 0, 95, **{cap.PENDING: 5})
        self.assertTrue(any("the base not quiet" in x for x in self.phase(s)["problems"]))
        s = self.carried()
        s.drop("controller-log", 0, 4000)
        self.assertIn("reconcile_deleted not sampled over the window", self.phase(s)["problems"])
        # A shard write refused between the base and the first delete counts
        # too (from the base, not from the first delete): a gateway sample
        # at 95 s, between the base's (90 s) and the first delete (100 s).
        for key in ("arca_gateway_node_capacity_refusals_total",) + judge.QUEUE_REFUSALS:
            with self.subTest(between=key):
                s = self.carried()
                at90 = [x for x in s.samples if x["target"] == "gateway0" and x["ended_wall_ms"] == s.ms(90)][0]
                x95 = copy.deepcopy(at90)
                x95["ended_wall_ms"] = x95["started_wall_ms"] = s.ms(95)
                s.samples.insert(s.samples.index(at90) + 1, x95)
                s.edit("gateway0", 95, 4000, **{key: 1})
                p = self.phase(s)
                self.assertEqual(p["base_ms"], s.ms(90))
                self.assertFalse(p["evaluable"])
                self.assertTrue(any("rose by 1" in x for x in p["problems"]), p["problems"])

    def test_gaps_resets_restarts_leader_and_fence_under_the_carried_refusal(self):
        cases = [
            (lambda s: s.drop("controller", 1000, 1035), "controller: a sample gap"),
            (lambda s: s.drop("node3", 1000, 1035), "node3: a sample gap"),
            (lambda s: s.edit("node1", 1000, 4000, **{c3.COMPACTION_KEYS[1]: -1}), "node1"),
            (lambda s: s.edit("proc-controller", 1020, 4000, cpu_seconds=0.5), "proc-controller"),
            (lambda s: s.drop("proc-gateway0", 0, 4000), "proc-gateway0"),
            (lambda s: s.edit("controller", 1000, 4000, arca_controller_leader_token=8), "leader_token changed"),
            (lambda s: s.edit("controller", 1005, 1005, arca_controller_leader=0), "not the leader"),
            (lambda s: s.edit("controller", 1000, 4000, arca_controller_delete_fence_generation=3),
             "delete_fence_generation changed"),
            (lambda s: s.edit("node0", 1005, 1005, arca_node_delete_fence_open=0), "node0"),
            (lambda s: s.edit("controller", 1000, 4000, arca_controller_passes_skipped_by_state_total=1),
             "passes_skipped_by_state_total"),
        ]
        for f, want in cases:
            with self.subTest(want=want):
                s = self.carried()
                f(s)
                p = self.phase(s)
                self.assertFalse(p["evaluable"])
                self.assertTrue(any(want in x for x in p["problems"]), p["problems"])
        s = self.carried(end=1350)
        self.assertTrue(any("not drained" in x for x in self.phase(s)["problems"]))


class Stage4Timing(unittest.TestCase):
    def test_c5_cap1_shape_despite_fast_drain(self):
        # Seconds relative to D1's last delete, r110-l-design §5.5.
        tl = {"4": {"d1_done_ms": 0, "refusal_start_ms": 5_455_000,
                    "refusal_end_ms": 5_480_000, "d1_quiet_ms": 5_482_000}}
        p1 = {"evaluable": True, "end_ms": 964_000}
        result = cap.c1_timing(tl, p1, judge.VALUES)
        self.assertEqual(result["missing"], [])
        self.assertEqual(result["issues"], ["C1a: refusal shorter than the minimum",
                                            "C1a: D1 already drained before refusal",
                                            "C1b: quiet point after deadline"])

    def test_refusal_first_and_deadline_edges(self):
        stage = {"refusal_start_ms": 0, "d1_done_ms": 100_000, "refusal_end_ms": 600_000,
                 "d1_quiet_ms": 3_100_000}
        p1 = {"evaluable": True, "end_ms": 1_500_000}
        result = cap.c1_timing({"4": stage}, p1, judge.VALUES)
        self.assertEqual(result["issues"], [])
        self.assertTrue(result["diagnostic_only"])
        stage["d1_quiet_ms"] = 1_599_999
        del stage["refusal_end_ms"]
        result = cap.c1_timing({"4": stage}, {"evaluable": False}, judge.VALUES)
        self.assertEqual(result["missing"], ["refusal_end_ms", "P1.end_ms"])
        self.assertEqual(result["issues"], ["C1b: quiet point before chain time"])


class Gate(unittest.TestCase):
    """R8: T13 includes the 60 s and the 15 s; no further margin."""

    def g(self, window_s, last_ack_gap_s=900, p2=None, stages=None, trend=True, gap_s=0):
        p1 = {"evaluable": True, "window_s": window_s, "end_ms": 10_000_000, "last_ack_ms": 10_000_000
              - last_ack_gap_s * 1000}
        p2 = p2 or {"evaluable": True, "drain_rate_records_per_s": 50.0, "first_reclaim_after_first_delete_s": 1220,
                    "records_expected": 238_221}
        p3 = {"evaluable": True, "churn_trend": {"holds": trend}}
        tl, t = {}, 0
        for st, d in (stages or {"1": 100, "2": 100, "3": 3300, "4": 9000, "5": 7000, "6": 5600, "7": 9000}).items():
            tl[st] = {"start_ms": t * 1000, "end_ms": (t + d) * 1000}
            t += d + gap_s
        tl["6"]["completed"] = True
        return cap.gate({"P1": p1, "P2": p2, "P3": p3}, tl, cap_cfg())

    def test_13_and_14(self):
        self.assertEqual(self.g(1125)["13"]["result"], "PASS")
        self.assertEqual(self.g(1125)["13"]["t13_s"], 1200)
        self.assertEqual(self.g(1125.001)["13"]["result"], "FAIL")
        self.assertEqual(self.g(900, last_ack_gap_s=2925)["14"]["result"], "PASS")
        self.assertEqual(self.g(900, last_ack_gap_s=2926)["14"]["result"], "FAIL")
        g = cap.gate({"P1": {"evaluable": False, "problems": ["x"]}, "P2": {}, "P3": {}}, {}, cap_cfg())
        self.assertEqual((g["13"]["result"], g["14"]["result"], g["11"]["result"], g["churn"]["result"]),
                         ("NOT EVALUABLE",) * 4)

    def test_11(self):
        g = self.g(900)["11"]
        self.assertEqual(g["result"], "PASS", g)
        self.assertEqual(g["stages_s"]["5"], 7075)
        self.assertAlmostEqual(g["stage5_reading_a_s"], 1220 + 238_221 / 50 + 780)
        # Stage 5 within its 9,000 s only with the 75 s.
        self.assertEqual(self.g(900, stages={"1": 100, "2": 100, "3": 3300, "4": 9000, "5": 8926, "6": 5600,
                                             "7": 9000})["11"]["result"], "FAIL")
        slow = {"evaluable": True, "drain_rate_records_per_s": 30.0, "first_reclaim_after_first_delete_s": 1220,
                "records_expected": 238_221}
        self.assertEqual(self.g(900, p2=slow)["11"]["result"], "FAIL")
        self.assertEqual(self.g(900, stages={"1": 100, "2": 100, "3": 9000, "4": 12000, "5": 8000, "6": 6000,
                                             "7": 14400})["11"]["result"], "FAIL")  # above 15 h

    def test_11_each_stage_and_the_run(self):
        # A stage over its maximum, stage 5 and the run within theirs.
        g = self.g(900, stages={"1": 100, "2": 100, "3": 3300, "4": 12_001, "5": 7000, "6": 5600, "7": 9000})["11"]
        self.assertEqual((g["result"], g["over"]), ("FAIL", ["4"]))
        # Every stage within its maximum, the run above 15 h (time between
        # the stages counts).
        at_max = {"1": 1800, "2": 1800, "3": 9000, "4": 11_925, "5": 8925, "6": 6000, "7": 14_400}
        self.assertEqual(self.g(900, stages=at_max)["11"]["result"], "PASS")
        g = self.g(900, stages=at_max, gap_s=200)["11"]
        self.assertEqual((g["result"], g["over"]), ("FAIL", []))
        self.assertGreater(g["run_s"], g["run_limit_s"])

    def test_the_churn(self):
        self.assertEqual(self.g(900)["churn"]["result"], "PASS")
        self.assertEqual(self.g(900, trend=False)["churn"]["result"], "FAIL")


# -- the run ID, the configuration, the approval and the ledger -------------------


class Kind(unittest.TestCase):
    def test_the_run_id_and_kind(self):
        self.assertEqual((c3.label(CAP_ID), c3.kind(CAP_ID), c3.third(CAP_ID)), ("cap1", "cap", "cap1"))
        self.assertEqual(c3.ceilings_name(CAP_ID), "r110-c3-s")
        self.assertEqual((c3.label(CAP2_ID), c3.kind(CAP2_ID)), ("cap2", "cap"))
        for bad in ("r110-c3-cap3-20270101T000000Z", "r110-c3-cap-20270101T000000Z", "r110-c3-c1-20270101T000000Z"):
            self.assertIsNone(c3.label(bad), bad)
        cfg = driver.validate(cap_cfg())
        self.assertEqual(c3.run_max_s(cfg), 15 * 3600)
        self.assertEqual(cfg["limits"]["max_live"], 2 * cfg["settings"]["l0"])
        self.assertEqual([s["stage"] for s in driver.stages(cfg)], [s["stage"] for s in driver.stages(
            driver.validate(t3.s_cfg()))])
        self.assertEqual(driver.stages(cfg)[3]["steps"][1]["kind"], "put-until-refused")

    def test_s_values_and_no_m_settings(self):
        cfg = cap_cfg()
        cfg["settings"]["l0"] += 1
        with self.assertRaisesRegex(driver.ConfigError, "l0"):
            driver.validate(cfg)
        cfg = cap_cfg()
        cfg["settings"]["m_fill1"] = 9_999
        with self.assertRaisesRegex(driver.ConfigError, "not in the plan"):
            driver.validate(cfg)
        cfg = cap_cfg()
        cfg["settings"].pop("churn_window_s")
        with self.assertRaisesRegex(driver.ConfigError, "churn_window_s"):
            driver.validate(cfg)

    def test_never_judged_and_never_s_state(self):
        with self.assertRaisesRegex(ValueError, "never judged"):
            judge.judge([], [], {"kind": "cap"})
        with self.assertRaisesRegex(c3.Underived, "R_b only from a Complete M"):
            c3.derive_r_b(driver.validate(cap_cfg()), {}, [], {"outcome": c3.COMPLETE, "kind": "cap"})

    def test_the_leader_families_are_sampled_in_cap_and_s(self):
        for cfg in (cap_cfg(), t3.s_cfg()):
            cfg = driver.validate(cfg)
            t = {x["name"]: x for x in remote.SshCluster(cfg, runner=lambda *a, **k: (0, "", "")).sampler_config()[
                "targets"]}
            self.assertTrue(set(remote.LEADER_FAMILIES) <= set(t["controller"]["families"]), cfg["run_id"])
        # Every value the analysis requires of the controller is sampled.
        need = {k for k in cap.REQUIRED_CONTROLLER if "{" not in k}
        self.assertTrue(need <= set(t["controller"]["families"]), need - set(t["controller"]["families"]))
        self.assertTrue(set(cap.REQUIRED_NODE) <= set(t["node0"]["families"]))

    def test_the_new_families_are_the_products(self):
        src = os.path.join(td.HERE, "..", "..", "..", "crates", "controller", "src", "metrics.rs")
        with open(src) as f:
            text = f.read()
        for name in remote.LEADER_FAMILIES:
            self.assertIn(f'"{name}"', text)


class CapLedger(unittest.TestCase):
    """§7 as amended (§15 "CAP1"): CAP1 after a Complete M, before any S, in
    the slot it takes; S1 only after a Complete CAP1 and with the gate's
    record met (``campaign.check_gate``); no S2 or S3."""

    setUp, tearDown, cfg, head, slot, approval, claim, record, finish, gate_extra, cap2_done = (
        t3.Ledger.setUp, t3.Ledger.tearDown, t3.Ledger.cfg, t3.Ledger.head, t3.Ledger.slot, t3.Ledger.approval,
        t3.Ledger.claim, t3.Ledger.record, t3.Ledger.finish, t3.Ledger.gate_extra, t3.Ledger.cap2_done)

    def cap_claim(self, cfg, command="run", **extra):
        return self.claim(cfg, command, **dict({"kind": "cap", "judged": False}, **extra))

    def test_m1_incomplete_m2_cap1_then_s1_and_nothing_else(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.INCOMPLETE)
        with self.assertRaisesRegex(c3.Refused, "CAP1 needs a Complete M"):
            self.cap_claim(self.cfg("cap1"))
        m2 = self.cfg("m2")
        self.claim(m2)
        self.finish(m2, c3.COMPLETE)
        with self.assertRaisesRegex(c3.Refused, "a Complete CAP2"):
            self.claim(self.cfg("s1"))
        cap1 = self.cfg("cap1")
        self.assertEqual(self.cap_claim(cap1, "preflight")["slot"], 3)
        self.assertEqual(self.cap_claim(cap1)["slot"], 3)
        with self.assertRaisesRegex(c3.Refused, "a Complete CAP2"):
            self.claim(self.cfg("s1"))
        self.finish(cap1, c3.INCOMPLETE)
        with self.assertRaisesRegex(c3.Refused, "a Complete CAP2"):
            self.claim(self.cfg("s1"))
        cap2 = self.cfg("cap2")
        self.assertEqual(self.cap_claim(cap2, "preflight")["slot"], 4)
        self.assertEqual(self.cap_claim(cap2)["slot"], 4)
        self.finish(cap2, c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 5)
        self.finish(s1, judge.FAILED)
        for lb in ("s2", "s3"):
            with self.assertRaisesRegex(c3.Refused, "the campaign's 5 runs are used|the campaign's 4 runs are "
                                                    "used|no s"):
                self.claim(self.cfg(lb))

    def test_after_a_complete_m1_cap1_then_s1_and_no_rerun(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        cap1 = self.cfg("cap1")
        self.assertEqual(self.cap_claim(cap1)["slot"], 2)
        with self.assertRaisesRegex(c3.Refused, "no M after CAP1"):
            self.claim(self.cfg("m2"))
        # A CAP1 closed without a result is Incomplete: never S1 after it,
        # and no CAP2 outside the revision's slot 4.
        self.assertEqual(c3.close(cap1)["outcome"], c3.INCOMPLETE)
        with self.assertRaisesRegex(c3.Refused, "a Complete CAP2"):
            self.claim(self.cfg("s1"))
        with self.assertRaisesRegex(c3.Refused, "takes slot 4, not slot 3"):
            self.cap_claim(self.cfg("cap2"))
        with self.assertRaisesRegex(c3.Refused, "no s2: CAP1 took S2's slot"):
            self.claim(self.cfg("s2"))
        with self.assertRaisesRegex(c3.Refused, "no s3"):
            self.claim(self.cfg("s3"))

    def test_cap1_never_twice(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        cap1 = self.cfg("cap1")
        self.cap_claim(cap1)
        self.finish(cap1, c3.COMPLETE)
        with self.assertRaisesRegex(c3.Refused, "took its slot"):
            self.cap_claim(self.cfg("cap1", day=2))
        with self.assertRaisesRegex(c3.Refused, "never repeated"):
            self.cap_claim(cap1)

    def test_no_cap1_after_an_s_in_a_ledger_of_the_earlier_rule(self):
        # A second layer: under today's rule S1 needs CAP1, so an S before
        # CAP1 is only in a ledger written under the rule before it.
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        entries = c3.read(self.path)[0] + [{"event": "contact", "run_id": "r110-c3-s1-20270101T000000Z",
                                            "command": "run", "evidence_dir": None}]
        with self.assertRaisesRegex(c3.Refused, "no CAP1 after an S run"):
            c3.check_slot(entries, "r110-c3-cap1-20270101T000000Z", "run")

    def test_s1_needs_the_gates_record_met_and_naming_the_ledgers_runs(self):
        self.cap2_done(c3.COMPLETE)
        cap1 = self.cfg("cap1")
        s1 = self.cfg("s1")
        good = self.gate_extra(s1)
        cases = [
            (self.gate_extra(s1, verdict="NOT MET"), "not met"),
            (self.gate_extra(s1, rows=[{"n": str(i), "result": "PASS"} for i in range(1, 15)]), "not met"),
            (self.gate_extra(s1, rows=[{"n": str(i), "result": "PASS" if i != 8 else "NOT EVALUABLE"}
                                       for i in range(1, 16)]), "not met"),
            (self.gate_extra(s1, cap_result_sha256="e" * 64), "cap_result_sha256 is not"),
            (self.gate_extra(s1, m_result_sha256="e" * 64), "m_result_sha256 is not"),
            (self.gate_extra(s1, s1_run_id="r110-c3-s1-20270102T000000Z"), "s1_run_id is not"),
            (self.gate_extra(s1, s1_config_sha256="e" * 64), "s1_config_sha256 is not"),
            (dict(good, cap_result_sha256="e" * 64), "not CAP2's result"),
            (dict(good, gate_record_sha256="e" * 64), "differs from the approved one"),
            (dict(good, gate_record="/nowhere/gate.json"), "not read"),
        ]
        for extra, want in cases:
            with self.subTest(want=want), self.assertRaisesRegex(c3.Refused, want):
                self.claim(s1, **extra)
        for k in c3.GATE_FIELDS:
            bad = dict(good)
            bad.pop(k)
            with self.assertRaisesRegex(c3.Refused, "S1's approval names"):
                c3.check_approval(self.approval(s1, **bad), s1, self.tools)
        with self.assertRaisesRegex(c3.Refused, "S1's approval fields only"):
            c3.check_approval(self.approval(cap1, kind="cap", judged=False, gate_record="/x"), cap1, self.tools)
        self.assertEqual(self.claim(s1, **good)["slot"], 5)

    def test_caps_approval_is_its_own(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        cap1 = self.cfg("cap1")
        for extra in ({}, {"kind": "cap"}, {"judged": False}, {"kind": "s", "judged": False},
                      {"kind": "cap", "judged": True}):
            a = self.approval(cap1, **extra)
            with self.assertRaisesRegex(c3.Refused, "judged: false"):
                c3.check_approval(a, cap1, self.tools)
        c3.check_approval(self.approval(cap1, kind="cap", judged=False), cap1, self.tools)
        for extra in ({"kind": "cap"}, {"judged": False}):
            with self.assertRaisesRegex(c3.Refused, "never an M's or an S's"):
                c3.check_approval(self.approval(self.cfg("s1"), **extra), self.cfg("s1"), self.tools)
        self.cap_claim(cap1)
        self.finish(cap1, c3.COMPLETE)
        self.assertEqual(c3.verdict(c3.read(self.path)[0], cap1["run_id"]), c3.COMPLETE)


# -- S's and CAP's stage paths through the real driver (a simulated cluster) -------


class SimCluster(td.FakeCluster):
    """The driver's cluster over the chain's model on the virtual clock: the
    steps advance the clock at the bucket's rate and record their ledger
    lines; every 15 s of virtual time is one sampler round. S's whole path:
    the fill to its refusal (after ``fill_s``), the hold, D1's chain, stage
    5's probes and deletes and C3a's window, the churn's 600 s windows, the
    verification, the manifests and the scrub, the collection."""

    # The fill's refusal as H ends it (CAP1's evidence: admission 3 from
    # 37 s before stage 5 until 1,388 s into it): stage 5's deletes free no
    # room until their records are reclaimed, so the state stays 3 until the
    # first reclaim pass that reclaims them, then 2 for a minute, then 0.
    THROTTLED_S = 60

    def __init__(self, cfg, clock, fill_s=2400):
        super().__init__(cfg, clock)
        self.chain = Chain(clock.monotonic())
        self.led = Ledger()
        self.next_round = clock.monotonic()
        self.fill_s = fill_s
        self.p_keys = []
        self.probe = dict(td.FakeCluster.probe)
        self.sent = {}
        self.release_base = self.release_at = None
        self.churn_fault = None

    def nodes(self):
        return list(NODES)

    def targets(self):
        return (["gateway0", "controller", "controller-log", "host", "fdb-data", "fdb-trace"] + list(NODES)
                + [f"{n}-dir" for n in NODES] + [f"proc-{p}" for p in PROCS])

    def _tick(self):
        now = self.clock.monotonic()
        while self.next_round <= now:
            t = self.next_round
            ms = self.clock.wall_ms() - int((now - t) * 1000)
            adm = self.admission
            if self.release_at is None and self.release_base is not None \
                    and self.chain.state(t)["reclaimed"] > self.release_base:
                self.release_at = t
            if self.release_at is not None and t >= self.release_at:
                adm = 2 if t < self.release_at + self.THROTTLED_S else 0
            self._samples += metrics_round(self.chain, t, ms, admission=adm)
            self.next_round += 15

    def _advance(self, s):
        end = self.clock.monotonic() + s
        while self.clock.monotonic() < end:
            self.clock.advance(min(15, end - self.clock.monotonic()))
            self._tick()

    def samples(self):
        self._tick()
        return list(self._samples)

    def _deletes(self, keys, stage, rate=19.8):
        t0 = self.clock.monotonic()
        for i, k in enumerate(keys):
            t = t0 + i / rate
            self.chain.delete(t)
            self.led.op_(stage, "op", "DELETE", k, self.clock.wall_ms() + int((t - t0) * 1000))
        self._advance(len(keys) / rate + 1)
        return {"ok": True, "counts": {"op-DELETE-ack": len(keys)}}

    def run_step(self, step, deadline, check=None):
        self.steps.append(step)
        self._tick()
        st, k = step.get("stage"), step["kind"]
        if k == "put":
            self._advance(len(step["keys"]) / 19.8)
            return {"ok": True, "counts": {"op-PUT-ack": len(step["keys"])}}
        if k == "delete":
            if st == "5" and self.release_base is None:
                self.release_base = self.chain.state(self.clock.monotonic())["reclaimed"]
            return self._deletes(step["keys"], st)
        if k == "put-until-refused":
            start = self.clock.wall_ms()
            self._advance(self.fill_s)
            self.p_keys = [f"p{i:06d}" for i in range(step["max_new"] // 2)]
            self.admission = 3
            counts = {"op-PUT-ack": len(self.p_keys)}
            if getattr(self, "model_stage4_ledger", False):
                for i, key in enumerate(self.p_keys):
                    self.led.op_(st, "op", "PUT", key, start + i * 100)
                for i in range(2):
                    key = f"p{len(self.p_keys) + i:06d}"
                    self.led.op_(st, "op", "PUT", key, self.clock.wall_ms() - 50 + i * 30_000, "refused")
                counts["op-PUT-refused"] = 2
            self._advance(30)
            return {"refusal_reached": True, "counts": counts}
        if k == "churn":
            start, n = self.clock.wall_ms(), int(step["seconds"] * step["rate"])
            t0 = self.clock.monotonic()
            # A churn short in one 600 s window only (400 of its 3,000 not
            # sent: the overall floor held, the window's not).
            skip = range(3000, 3400) if self.churn_fault == "window" else ()
            for i in range(n):
                if i in skip:
                    continue
                self.led.op_(st, "op", "PUT", f"c{i:06d}", start + i * 200)
                self.led.op_(st, "op", "DELETE", f"c{i:06d}", start + i * 200 + 100)
                self.chain.delete(t0 + i * 0.2 + 0.1)
            self._advance(step["seconds"])
            if self.churn_fault == "early":
                return {"iterations": n // 2, "end_reason": "error", "seconds": step["seconds"] / 2,
                        "planned_seconds": step["seconds"], "start_wall_ms": start,
                        "end_wall_ms": self.clock.wall_ms(), "monotonic_s": step["seconds"] / 2}
            return {"iterations": n, "end_reason": "schedule-done", "seconds": float(step["seconds"]),
                    "planned_seconds": step["seconds"], "start_wall_ms": start, "end_wall_ms": self.clock.wall_ms(),
                    "monotonic_s": float(step["seconds"])}
        if k == "verify":
            self._advance(60)
            return {"complete": True, "violations": [], "keys": 10}
        self._advance(1)
        return {"ok": True}

    def send_step(self, step):
        self.steps.append(step)
        self.sent[len(self.steps)] = (step, self.clock.wall_ms())
        return len(self.steps)

    def step_done(self, n):
        step, t0 = self.sent.get(n, ({}, None))
        if step.get("kind") == "hold":
            self.hold_ticks = math.ceil((self.clock.wall_ms() - t0) / (1000 * step["interval"]))
            if getattr(self, "model_stage4_ledger", False):
                for tick in range(self.hold_ticks):
                    due = t0 + int(tick * step["interval"] * 1000)
                    self.led.op_("4", "op", "PUT", f"{step['prefix']}{tick:06d}", due, "refused")
                if self.hold_ticks:
                    intent, outcome = self.led.records[-2:]
                    outcome["wall_ms"] = min(outcome["wall_ms"], self.clock.wall_ms())
                    outcome["seconds"] = (outcome["wall_ms"] - intent["wall_ms"]) / 1000
        if step.get("kind") == "probe" and not step.get("_done"):
            step["_done"] = True
            t = t0
            while t <= self.clock.wall_ms():
                self.led.op_("5", "probe", "PUT", f"q{t}", t)
                t += 10_000

    def wait_step(self, n, deadline):
        if self.sent[n][0]["kind"] == "hold":
            return {"attempts": self.hold_ticks, "counts": {"op-PUT-refused": self.hold_ticks}}
        return {"attempts": 1, "counts": {}}

    def stage4_keys(self):
        return list(self.p_keys)

    def ledger_records(self):
        return list(self.led.records)

    def service_exe_hashes(self):
        return dict({n: self.cfg["binary"]["sha256"] for n in list(NODES) + ["controller", "gateway0"]},
                    fdb="f" * 64)

    def binary_end_hash(self):
        return {"sha256": self.cfg["binary"]["sha256"], "ok": True}


class RefusalWindow(unittest.TestCase):
    def window(self, states, duration=1000):
        samples = [{"target": "gateway0", "status": "ok", "started_wall_ms": t - duration,
                    "ended_wall_ms": t, "values": {cap.ADMISSION: {"value": state}}}
                   for t, state in states]
        return cap.refusal_first_window(samples, 15000, 690000, 16000, judge.VALUES)

    def test_no_credit_for_recovery_scrape_or_rejected_scrape_tail(self):
        states = [(t, 3) for t in range(15000, 630001, 15000)]
        self.assertIsNone(self.window(states[:-1]))  # only 599 s bracketed
        self.assertEqual(self.window(states[:-1], duration=0), (15000, 615000))
        states += [(645000, 2), (660000, 3), (675000, 4)]
        self.assertEqual(self.window(states), (15000, 629000))

    def test_gaps_and_disjoint_refusals_cannot_extend_the_window(self):
        states = [(t, 4) for t in range(15000, 690001, 15000)]
        self.assertIsNone(self.window(states[1:]))
        self.assertIsNone(self.window(states[:10] + states[12:]))
        self.assertIsNone(self.window(states[:10] + [(165000, 0)] + states[11:]))

    def test_a_recovery_without_a_read_start_is_not_a_missing_sample(self):
        samples = [{"target": "gateway0", "status": "ok", "started_wall_ms": t - 1000,
                    "ended_wall_ms": t, "values": {cap.ADMISSION: {"value": 3}}}
                   for t in range(15000, 690001, 15000)]

        def window(rows):
            return cap.refusal_first_window(rows, 15000, 690000, 16000, judge.VALUES)

        # A missing family alone leaves a permissible 30 s sampling gap.
        samples[10] = dict(samples[10], status="partial", values={})
        self.assertEqual(window(samples), (15000, 689000))
        samples[10]["values"] = {cap.ADMISSION: {"value": 0}}
        samples[10].pop("started_wall_ms")
        self.assertIsNone(window(samples))

    def test_ambiguous_final_scrapes_cannot_certify_a_long_refusal(self):
        rows = [{"target": "gateway0", "status": "ok", "started_wall_ms": t - 1000,
                 "ended_wall_ms": t, "values": {cap.ADMISSION: {"value": 3}}}
                for t in range(15000, 630001, 15000)]
        recovery = dict(rows[-1], ended_wall_ms=645000, values={cap.ADMISSION: {"value": 2}})
        for change in (dict(started_wall_ms=629999), dict(started_wall_ms=630000, ended_wall_ms=630000),
                       dict(started_wall_ms=float("nan")), dict(ended_wall_ms=float("inf"))):
            with self.subTest(change=change):
                self.assertIsNone(cap.refusal_first_window(rows + [recovery | change], 15000, 690000,
                                                           16000, judge.VALUES))
        rows[-1]["started_wall_ms"] = float("nan")
        self.assertIsNone(cap.refusal_first_window(rows, 15000, 690000, 16000, judge.VALUES))

    def test_malformed_gateway_read_is_not_a_gap_or_a_recovery(self):
        rows = [{"target": "gateway0", "status": "ok", "started_wall_ms": t - 1000,
                 "ended_wall_ms": t, "values": {cap.ADMISSION: {"value": 3}}}
                for t in range(15000, 645001, 15000)]
        # Even the prefix is already long enough. A boolean must not act
        # as recovery, nor a broken values container as a missing family.
        for change in ({"values": {cap.ADMISSION: {"value": False}}},
                       {"values": []}, {"values": None}, {"target": None}):
            with self.subTest(change=change):
                self.assertIsNone(cap.refusal_first_window(rows[:-1] + [rows[-1] | change],
                                                           15000, 690000, 16000, judge.VALUES))


class RefusalFirst(td.EngineBase):
    """D13 candidate order, never a campaign configuration."""

    def setUp(self):
        super().setUp()
        cfg = cap_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        cfg = driver.validate(cfg)
        cfg["settings"].update(l0=600, d1=150, stage4_max_new=600, l1=300)
        cfg["limits"]["max_live"] = 1200
        self.c = SimCluster(cfg, self.clock, fill_s=5455)
        self.c.model_stage4_ledger = True
        ev = driver.Evidence(os.path.join(self.dir, "evidence"), cfg["run_id"])
        self.engine = driver.Run(cfg, self.c, ev, self.clock)
        self.stage = driver.stages(cfg)[3]

    def rehearse(self, expected):
        self.assertEqual(self.engine.stage(self.stage, self.engine.rehearse_refusal_first), expected)
        return self.engine.tl["4"]

    def criteria(self):
        self.c._advance(60)  # coverage for the counters after quiet
        return [fn(self.c.samples(), self.c.ledger_records(), self.engine.tl, judge.VALUES, NODES)["outcome"]
                for fn in (judge.c1a, judge.c1b)]

    def test_slow_fill_precedes_d1_and_both_windows_observe_the_drain(self):
        tl = self.rehearse(True)
        self.assertEqual([s["kind"] for s in self.c.steps], ["put-until-refused", "delete", "hold"])
        self.assertEqual(self.c.steps[0]["max_new"], 595)
        self.assertLess(tl["refusal_start_ms"], tl["d1_start_ms"])
        window = cap.refusal_first_window(self.c.samples(), tl["refusal_start_ms"], tl["refusal_end_ms"],
                                         tl["d1_start_ms"], judge.VALUES)
        self.assertIsNotNone(window)
        self.assertLessEqual(window[1], tl["refusal_end_ms"])
        self.assertEqual(tl["d1_done_ms"], cap._deletes(self.c.led.records, {"4"})[-1])
        self.assertLessEqual(tl["d1_quiet_ms"] - tl["d1_done_ms"], 3_000_000)
        self.assertEqual(self.criteria(), [judge.PASSED, judge.PASSED])

    def test_recovery_during_deletes_is_not_joined_to_a_later_refusal(self):
        original = self.c._deletes

        def recover(keys, stage):
            self.c.admission = 0
            result = original(keys, stage, rate=4)
            self.c.admission = 3
            self.c._advance(30)
            return result

        self.c._deletes = recover
        tl = self.rehearse(False)
        self.assertLess(tl["refusal_end_ms"], tl["d1_done_ms"])
        self.assertIsNone(cap.refusal_first_window(self.c.samples(), tl["refusal_start_ms"], tl["refusal_end_ms"],
                                                    tl["d1_start_ms"], judge.VALUES))
        self.assertNotIn("hold", [s["kind"] for s in self.c.steps])
        self.assertEqual(self.criteria(), [judge.INCONCLUSIVE, judge.PASSED])

    def recover_after_minimum(self, tail_ms):
        samples = self.c.samples

        def bounded():
            rows = samples()
            start = self.engine.tl["4"].get("refusal_start_ms")
            if start is not None:
                last = start + judge.VALUES["c1a_min_refusal_s"] * 1000
                for row in rows:
                    if row["target"] != "gateway0":
                        continue
                    if row["ended_wall_ms"] == last:
                        row["started_wall_ms"] = last - tail_ms
                    elif row["ended_wall_ms"] > last:
                        row["values"][cap.ADMISSION]["value"] = 2
            return rows

        self.c.samples = bounded

    def test_complete_hold_at_minimum_bracket_still_needs_attribution(self):
        self.recover_after_minimum(0)
        tl = self.rehearse(True)
        self.assertEqual(tl["refusal_end_ms"] - tl["refusal_start_ms"], 615_000)
        self.assertEqual(self.criteria(), [judge.INCONCLUSIVE, judge.PASSED])

    def test_complete_hold_and_quiet_cannot_credit_a_scrape_tail(self):
        self.recover_after_minimum(1)
        tl = self.rehearse(False)
        self.assertEqual(tl["refusal_end_ms"] - tl["refusal_start_ms"], 615_000)
        self.assertEqual(tl["hold_live_limit"], 0)
        self.assertIn("d1_quiet_ms", tl)
        self.assertEqual(self.criteria(), [judge.INCONCLUSIVE, judge.PASSED])

    def test_gap_is_not_continuous_refusal(self):
        samples = self.c.samples
        self.c.samples = lambda: [s for s in samples() if s["target"] != "gateway0"
                                  or not 5600 <= (s["ended_wall_ms"] - self.engine.tl["4"]["start_ms"]) / 1000 < 5670]
        tl = self.rehearse(False)
        self.assertTrue(tl["admission_gap"])
        self.assertNotIn("d1_quiet_ms", tl)

    def test_quiet_requires_post_chain_reads_on_every_target(self):
        floor = 1_500_000
        rows = [{"target": target, "status": "partial", "started_wall_ms": floor,
                 "ended_wall_ms": floor + 1, "values": {key: {"value": 0}}}
                for target, key in [(cap.CONTROLLER, "arca_controller_gc_backlog"),
                                    *((n, cap.PENDING) for n in NODES)]]
        now = floor + 15_001
        self.assertTrue(driver.rehearsal_quiet(rows, NODES, floor, now, 15_000))
        self.assertFalse(driver.rehearsal_quiet(rows, NODES, floor, now + 1, 15_000))
        for row in rows:
            for change in (dict(started_wall_ms=floor - 1), dict(started_wall_ms=None),
                           dict(ended_wall_ms=now + 1), dict(started_wall_ms=floor + 2)):
                with self.subTest(target=row["target"], change=change), patch.dict(row, change):
                    self.assertFalse(driver.rehearsal_quiet(rows, NODES, floor, now, 15_000))
            busy = dict(row, ended_wall_ms=now, values={next(iter(row["values"])): {"value": 1}})
            self.assertFalse(driver.rehearsal_quiet([busy, *rows], NODES, floor, now, 15_000))
            self.assertFalse(driver.rehearsal_quiet([*rows, row], NODES, floor, now, 15_000))

    def test_quiet_waits_for_a_new_node_read_after_the_chain_floor(self):
        samples = self.c.samples

        def delayed():
            rows = samples()
            done = self.engine.tl["4"].get("d1_done_ms")
            if done is not None:
                floor = done + driver.CHAIN_S * 1000
                for row in rows:
                    if row["target"] == NODES[0] and floor <= row["ended_wall_ms"] < floor + 15_000:
                        row["started_wall_ms"] = floor - 1
            return rows

        self.c.samples = delayed
        tl = self.rehearse(True)
        self.assertGreaterEqual(tl["d1_quiet_ms"] - tl["d1_done_ms"], driver.CHAIN_S * 1000 + 15_000)
        self.assertEqual(self.criteria()[1], judge.PASSED)

    def test_no_quiet_point_past_the_deadline(self):
        self.c.chain.retention = 3000
        tl = self.rehearse(False)
        self.assertNotIn("d1_quiet_ms", tl)
        self.assertEqual(self.criteria()[1], judge.FAILED)

    def test_hold_counts_cannot_hide_a_missing_ledger_tick(self):
        done = self.c.step_done

        def omit_last(n):
            done(n)
            self.c.led.records = self.c.led.records[:-2]

        self.c.step_done = omit_last
        tl = self.rehearse(False)
        self.assertIn("d1_quiet_ms", tl)
        self.assertIsNone(tl["hold_live_limit"])
        self.assertEqual(self.criteria()[0], judge.INCONCLUSIVE)

    def test_hold_attempt_cannot_reuse_a_fill_operation_id(self):
        done = self.c.step_done

        def reuse_id(n):
            done(n)
            for row in self.c.led.records[-2:]:
                row["op_id"] = self.c.led.records[0]["op_id"]

        self.c.step_done = reuse_id
        self.assertIsNone(self.rehearse(False)["hold_live_limit"])

    def test_the_ledger_before_the_hold_must_stay_as_read(self):
        done = self.c.step_done

        def rewrite_first(n):
            done(n)
            self.c.led.records[0]["wall_ms"] += 1

        self.c.step_done = rewrite_first
        self.assertIsNone(self.rehearse(False)["hold_live_limit"])

    def test_last_hold_outcome_must_be_observed_by_result_collection(self):
        ledger = Ledger()
        ledger.op_("4", "op", "PUT", "h000000", 100)
        result = {"attempts": 1, "counts": {"op-PUT-ack": 1}}
        self.assertTrue(driver.rehearsal_hold_complete(ledger.records, result, 100, 120, 150))
        self.assertFalse(driver.rehearsal_hold_complete(ledger.records, result, 100, 120, 149))

    def test_lost_hold_result_prevents_success(self):
        self.c.wait_step = lambda n, deadline: None
        tl = self.rehearse(False)
        self.assertIsNone(tl["hold_live_limit"])
        self.assertEqual(self.criteria(), [judge.INCONCLUSIVE, judge.PASSED])

    def test_a_skipped_hold_tick_is_inconclusive(self):
        self.c.wait_step = lambda n, deadline: {"attempts": 100, "counts": {"hold-live-limit": 1}}
        self.assertEqual(self.rehearse(False)["hold_live_limit"], 1)
        self.assertEqual(self.criteria()[0], judge.INCONCLUSIVE)

    def test_one_reported_attempt_cannot_cover_a_long_hold(self):
        self.c.wait_step = lambda n, deadline: {"attempts": 1, "seconds": 1, "counts": {"op-PUT-refused": 1}}
        tl = self.rehearse(False)
        self.assertIn("d1_quiet_ms", tl)
        self.assertIsNone(tl["hold_live_limit"])
        self.assertEqual(self.criteria(), [judge.INCONCLUSIVE, judge.PASSED])

    def test_hold_schedule_boundary_and_incomplete_outcomes(self):
        check = driver.rehearsal_hold_limit
        good = {"attempts": 2, "counts": {"op-PUT-refused": 1, "op-PUT-ack": 1}}
        self.assertEqual(check(good, 2000, 1), 0)
        self.assertIsNone(check(good, 2001, 1))
        for result in ({"attempts": 2}, good | {"error": "stopped"}, good | {"attempts": True},
                       good | {"counts": {"op-PUT-refused": 1}},
                       good | {"counts": {"op-PUT-refused": 1, "op-PUT-not-sent": 1}},
                       good | {"counts": {"op-PUT-unknown": 2}}):
            with self.subTest(result=result):
                self.assertIsNone(check(result, 2000, 1))

    def test_refusal_flag_without_fill_ledger_cannot_start_d1(self):
        self.c.ledger_records = lambda: []
        self.rehearse(False)
        self.assertEqual([s["kind"] for s in self.c.steps], ["put-until-refused"])

    def test_fill_refusal_span_restarts_after_the_last_ack(self):
        step = dict(prefix="p", max_new=4, refused_for=30)
        result = dict(refusal_reached=True, counts={"op-PUT-ack": 1, "op-PUT-refused": 3})
        ledger = Ledger()
        for i, t in enumerate((0, 5000, 6000, 36000)):
            ledger.op_("4", "op", "PUT", f"p{i:06d}", t, "ack" if i == 1 else "refused")

        def check():
            return driver.rehearsal_fill_complete(ledger.records, step, result, 0, 36050)

        self.assertTrue(check())
        for obj, change in ((ledger.records[-1], dict(wall_ms=36049)),
                            (ledger.records[3], dict(wall_ms=6050)),
                            (ledger.records[3], dict(wall_ms=7000)),
                            (ledger.records[0], dict(key="p000004")),
                            (ledger.records[-1], dict(result="ack")),
                            (step, dict(max_new=3)), (result, dict(headroom_reached=True)),
                            (result["counts"], {"op-PUT-ack": True})):
            with self.subTest(change=change), patch.dict(obj, change):
                self.assertFalse(check())

    def test_no_d1_without_room_to_fill(self):
        self.engine.cfg["limits"]["max_live"] = 605
        self.rehearse(False)
        self.assertFalse(self.c.steps)

    def test_same_tick_refusal_is_not_a_pre_delete_baseline(self):
        self.c.fill_s = 5460  # align the end of the fill with a sample
        samples = self.c.samples
        self.c.samples = lambda: [s for s in samples() if s["target"] != "gateway0"
                                  or s["ended_wall_ms"] >= self.engine.tl["4"]["start_ms"] + 5_490_000]
        tl = self.rehearse(False)
        self.assertEqual(tl["refusal_start_ms"], tl["d1_start_ms"])
        self.assertEqual([s["kind"] for s in self.c.steps], ["put-until-refused"])

    def test_missing_delete_ack_cannot_start_a_hold(self):
        self.c.ledger_records = lambda: (self.c.led.records[:-1] if self.c.steps[-1]["kind"] == "delete"
                                         else self.c.led.records)
        self.assertNotIn("d1_done_ms", self.rehearse(False))
        self.assertNotIn("hold", [s["kind"] for s in self.c.steps])

    def test_duplicate_delete_intent_cannot_borrow_an_ack(self):
        self.c.ledger_records = lambda: ([*self.c.led.records, self.c.led.records[-2]]
                                         if self.c.steps[-1]["kind"] == "delete" else self.c.led.records)
        self.assertNotIn("d1_done_ms", self.rehearse(False))
        self.assertNotIn("hold", [s["kind"] for s in self.c.steps])

    def test_d1_window_pairs_concurrent_intents_before_using_the_last_ack(self):
        ledger = Ledger()
        ledger.op_("4", "op", "PUT", "fill", 10, "refused")
        ledger.op_("4", "op", "DELETE", "a", 100)
        ledger.op_("4", "op", "DELETE", "b", 120)
        fill, refused, a, ack_a, b, ack_b = ledger.records
        ack_a["wall_ms"] = 190
        rows = [fill, refused, a, b, ack_b, ack_a]

        def window(records):
            return driver.rehearsal_d1_window(records, ["b", "a"], 100, 190)

        self.assertEqual(window(rows), (100, 190))
        for bad in ([a, ack_a, ack_b, b], [*rows, ack_b], [*rows, dict(b, op_id=99)],
                    [*rows, dict(ack_b, result="refused")], [*rows, dict(b, attempt=2)]):
            self.assertIsNone(window(bad))
        for row, change in ((ack_b, dict(wall_ms=119)), (ack_b, dict(wall_ms=191)),
                            (ack_b, dict(wall_ms=None)), (b, dict(kind="probe")), (b, dict(key="a")),
                            (ack_b, dict(attempt=2)), (ack_b, dict(result="unknown")),
                            (ack_b, dict(attempt=True)), (b, dict(op_id=[]))):
            with self.subTest(change=change), patch.dict(row, change):
                self.assertIsNone(window(rows))

    def test_no_credit_if_reclaim_could_start_before_the_final_ack(self):
        deletes = self.c._deletes
        self.c._deletes = lambda keys, stage: deletes(keys, stage, rate=0.1)
        self.assertTrue(self.rehearse(False)["early_reclaim_possible"])

    def delay_final_ack(self, elapsed_ms):
        deletes = self.c._deletes

        def delayed(keys, stage):
            first = self.clock.wall_ms()
            result = deletes(keys, stage)
            last = self.c.led.records[-1]
            last["wall_ms"] = first + elapsed_ms
            last["seconds"] = (last["wall_ms"] - self.c.led.records[-2]["wall_ms"]) / 1000
            self.c._advance((last["wall_ms"] - self.clock.wall_ms()) / 1000 + 1)
            return result

        self.c._deletes = delayed

    def test_clock_margin_and_skew_can_put_first_reclaim_at_last_ack(self):
        # GC grace + retention - skew - clock margin = 600 + 600 - 60 - 1.
        self.delay_final_ack(1_139_000)
        tl = self.rehearse(False)
        self.assertTrue(tl["early_reclaim_possible"])
        self.assertNotIn("hold", [s["kind"] for s in self.c.steps])

    def test_last_ack_just_before_earliest_reclaim_can_start_hold(self):
        self.delay_final_ack(1_138_999)
        tl = self.rehearse(True)
        self.assertNotIn("early_reclaim_possible", tl)
        self.assertIn("hold", [s["kind"] for s in self.c.steps])


class LiveRefusalFirst(td.EngineBase):
    """The live refusal-first stage 4 (``Run.s4_refusal_first``,
    docs/verification/r110-refusal-first-p1.md) on the same model; no
    campaign takes it yet."""

    def setUp(self):
        super().setUp()
        cfg = cap_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        cfg = driver.validate(cfg)
        cfg["settings"].update(l0=600, d1=150, stage4_max_new=600, l1=300)
        cfg["limits"]["max_live"] = 1200
        self.c = SimCluster(cfg, self.clock, fill_s=5455)
        self.c.model_stage4_ledger = True
        ev = driver.Evidence(os.path.join(self.dir, "evidence"), cfg["run_id"])
        self.engine = driver.Run(cfg, self.c, ev, self.clock)
        self.stage = driver.stages(cfg)[3]

    def run4(self, expected):
        self.assertEqual(self.engine.stage(self.stage, self.engine.s4_refusal_first), expected)
        return self.engine.tl["4"]

    def test_fill_then_d1_under_the_refusal_then_the_hold_and_quiet(self):
        tl = self.run4(True)
        self.assertEqual(tl["order"], cap.REFUSAL_FIRST)
        self.assertEqual([s["kind"] for s in self.c.steps], ["put-until-refused", "delete", "hold"])
        self.assertEqual(self.c.steps[0]["max_new"], 595)
        n, first, _, ack = cap._deletes(self.c.led.records, {"4"})
        self.assertEqual((tl["d1_first_ms"], tl["d1_done_ms"]), (first, ack))
        self.assertLess(tl["refusal_start_ms"], tl["d1_first_ms"])
        self.assertEqual((tl["refusal_start_ms"], tl["fill_refusals_ended"]),
                         cap.refusal_onset(self.c.samples(), tl["fill_start_ms"], first))
        self.assertEqual(tl["fill_refusals_ended"], 0)
        self.assertEqual(tl["d1_acknowledged"], tl["d1_planned"])
        self.assertIsNotNone(cap.refusal_first_window(self.c.samples(), tl["refusal_start_ms"],
                                                      tl["refusal_end_ms"], first, judge.VALUES))
        self.assertTrue(ack + driver.CHAIN_S * 1000 <= tl["d1_quiet_ms"] <= ack + 3_000_000)
        self.assertFalse(tl["early_reclaim_possible"])
        self.assertEqual(tl["hold_live_limit"], 0)

    def test_recovery_during_the_deletes_sends_no_hold_and_keeps_its_end(self):
        original = self.c._deletes

        def recover(keys, stage):
            self.c.admission = 0
            result = original(keys, stage, rate=4)
            self.c.admission = 3
            self.c._advance(30)
            return result

        self.c._deletes = recover
        tl = self.run4(True)
        self.assertEqual(tl["refusal_ended_by"], "natural recovery")
        self.assertLess(tl["refusal_end_ms"], tl["d1_done_ms"])
        self.assertNotIn("hold", [s["kind"] for s in self.c.steps])
        self.assertIsNone(cap.refusal_first_window(self.c.samples(), tl["refusal_start_ms"], tl["refusal_end_ms"],
                                                    tl["d1_first_ms"], judge.VALUES))

    def test_a_missed_admission_sample_ends_the_hold_not_the_stage(self):
        samples = self.c.samples
        self.c.samples = lambda: [s for s in samples() if s["target"] != "gateway0"
                                  or not 5600 <= (s["ended_wall_ms"] - self.engine.tl["4"]["start_ms"]) / 1000 < 5670]
        tl = self.run4(True)
        self.assertTrue(tl["admission_gap"])
        self.assertEqual(tl["refusal_ended_by"], "admission gap")
        self.assertIn("d1_quiet_ms", tl)
        self.assertIsNone(cap.refusal_first_window(self.c.samples(), tl["refusal_start_ms"], tl["refusal_end_ms"],
                                                    tl["d1_first_ms"], judge.VALUES))

    def test_a_short_refusal_early_in_the_fill_is_counted_not_its_start(self):
        samples = self.c.samples

        def brief():
            rows = samples()
            t0 = self.engine.tl["4"].get("fill_start_ms")
            for row in rows:
                if t0 is not None and row["target"] == "gateway0" \
                        and t0 + 600_000 <= row["ended_wall_ms"] <= t0 + 630_000:
                    row["values"][cap.ADMISSION]["value"] = 3
            return rows

        self.c.samples = brief
        tl = self.run4(True)
        self.assertEqual(tl["fill_refusals_ended"], 1)
        self.assertGreater(tl["refusal_start_ms"], tl["fill_start_ms"] + 630_000)
        self.assertIn("hold", [s["kind"] for s in self.c.steps])
        self.assertIsNotNone(cap.refusal_first_window(self.c.samples(), tl["refusal_start_ms"],
                                                      tl["refusal_end_ms"], tl["d1_first_ms"], judge.VALUES))

    def test_skipped_hold_ticks_are_recorded(self):
        self.c.wait_step = lambda n, deadline: {"attempts": 100, "counts": {"hold-live-limit": 2}}
        self.assertEqual(self.run4(True)["hold_live_limit"], 2)

    def test_the_hold_ledger_must_show_every_tick(self):
        tl = self.run4(True)
        self.assertTrue(tl["hold_ledger_complete"])
        records = self.c.led.records
        holds = [r for r in records if r.get("stage") == "4" and str(r.get("key")).startswith("h")]
        intents = [r for r in holds if r["type"] == "intent"]
        result = {"attempts": len(intents), "counts": {}}
        for r in records:
            if r.get("type") == "outcome" and any(r["op_id"] == i["op_id"] for i in intents):
                k = f"op-PUT-{r['result']}"
                result["counts"][k] = result["counts"].get(k, 0) + 1
        sent = intents[0]["wall_ms"]

        def check(recs=records, res=result):
            return driver.hold_ledger_complete(recs, res, sent)

        self.assertTrue(check())
        fill_op = next(r["op_id"] for r in records if r.get("type") == "intent" and r.get("key", "").startswith("p"))
        for change in (dict(attempt=2), dict(key="h999999"), dict(op_id=fill_op), dict(wall_ms=sent + 5000)):
            with self.subTest(change=change), patch.dict(intents[1], change):
                self.assertFalse(check())
        self.assertFalse(check(res=dict(result, attempts=len(intents) + 1)))
        self.assertFalse(check(res=dict(result, counts=dict(result["counts"], **{"hold-live-limit": 1}))))
        self.assertFalse(check(res=dict(result, counts={"op-PUT-unknown": len(intents)})))
        self.assertFalse(driver.hold_ledger_complete(records, result, sent + 1))
        lost = [r for r in records if not (r.get("type") == "outcome" and r["op_id"] == intents[-1]["op_id"])]
        self.assertFalse(check(recs=lost))

    def test_a_hold_ledger_missing_a_tick_leaves_the_count_unknown(self):
        done = self.c.step_done

        def omit_last(n):
            done(n)
            self.c.led.records = self.c.led.records[:-2]

        self.c.step_done = omit_last
        tl = self.run4(True)
        self.assertFalse(tl["hold_ledger_complete"])
        self.assertIsNone(tl["hold_live_limit"])

    def test_only_a_configuration_naming_the_order_dispatches_it(self):
        self.assertEqual(self.engine.bodies()["4"], self.engine.s4)
        self.engine.cfg["stage4_order"] = cap.REFUSAL_FIRST
        self.assertEqual(self.engine.bodies()["4"], self.engine.s4_refusal_first)

    def test_a_late_quiet_point_is_never_recorded(self):
        self.c.chain.retention = 3000
        tl = self.run4(False)
        self.assertNotIn("d1_quiet_ms", tl)
        self.assertEqual(tl["refusal_ended_by"], "stage end")

    def test_a_lost_hold_result_is_unknown(self):
        self.c.wait_step = lambda n, deadline: None
        tl = self.run4(True)
        self.assertIsNone(tl["hold_live_limit"])

    def test_a_slow_d1_is_recorded_not_stopped(self):
        deletes = self.c._deletes
        self.c._deletes = lambda keys, stage: deletes(keys, stage, rate=0.1)
        tl = self.run4(True)
        self.assertTrue(tl["early_reclaim_possible"])
        self.assertIn("d1_quiet_ms", tl)
        self.assertIn("hold", [s["kind"] for s in self.c.steps])

    def test_no_campaign_takes_the_order(self):
        x = copy.deepcopy(cap_cfg())
        x["stage4_order"] = cap.REFUSAL_FIRST
        with self.assertRaisesRegex(driver.ConfigError, "stage4_order"):
            driver.validate(x)


class StagePaths(td.EngineBase):
    """Every stage path of S (the fill to its refusal, the hold, D1's chain,
    stage 5's probes, deletes, settle and C3a's loop, the churn's T8
    windows, stage 7's verification, manifests and scrub, the collection)
    and of CAP, through ``driver.Run`` at a small scale (S1's settings with
    smaller counts; the churn at its plan, 5,400 s at 5 + 5/s). A local
    test of the tools, never a host measurement."""

    SMALL = {"l0": 600, "d1": 150, "stage4_max_new": 600, "l1": 300}

    def run_kind(self, cfg, cluster=None):
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        cfg = driver.validate(cfg)
        cfg["settings"].update(self.SMALL)
        c = (cluster or SimCluster)(cfg, self.clock)
        c.tools_transferred = {"verified": True}
        ev = driver.Evidence(os.path.join(self.dir, "evidence"), cfg["run_id"])
        res = driver.Run(cfg, c, ev, self.clock, poll_s=15).execute()
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        return res, tl, c, ev

    def common_path(self, res, tl, c):
        self.assertIsNone(res["stop"], res["stop"])
        for st in "1234567":
            self.assertIn("end_ms", tl[st], st)
        kinds = [s["kind"] for s in c.steps]
        for k in ("create-bucket", "put", "start-probe", "delete", "put-until-refused", "hold", "probe", "churn",
                  "verify", "finish"):
            self.assertIn(k, kinds)
        s4, s5, s6, s7 = tl["4"], tl["5"], tl["6"], tl["7"]
        self.assertIsNotNone(s4["refusal_start_ms"])
        self.assertEqual(s4["refusal_ended_by"], "D1's chain over")
        self.assertIn("d1_quiet_ms", s4)
        self.assertEqual((s5["c3a"], s5["probe_keys_deleted"]), (judge.PASSED, len(
            [r for r in c.led.records if r["type"] == "intent" and r["kind"] == "probe"])))
        self.assertIn("c2_judge_ms", s5)
        # Stage 5's volume: stage 4's keys and the baseline's share.
        dels5 = [s for s in c.steps if s["kind"] == "delete" and s.get("stage") == "5"][0]
        st = self.SMALL
        self.assertEqual(len(dels5["keys"]), st["stage4_max_new"] // 2 + st["l0"] - st["l1"] - st["d1"])
        self.assertTrue(s6["completed"])
        self.assertTrue(s6["churn"]["windows"]["established"], s6["churn"]["windows"])
        self.assertEqual(s6["churn"]["windows"]["floors"]["windows"], 9)
        self.assertIsNotNone(s7["settled_ms"])
        self.assertEqual((s7["manifest_findings"], s7["scrub_findings"]), (0, 0))
        self.assertIn(("collect_evidence", None), c.stop_calls)
        self.assertTrue(tl["host_evidence"]["complete"])

    def test_s_runs_every_stage_and_is_judged(self):
        res, tl, c, ev = self.run_kind(t3.s_cfg())
        self.common_path(res, tl, c)
        self.assertEqual(tl["kind"], "s")
        self.assertIn("criteria", res)
        out = {x["criterion"]: x["outcome"] for x in res["criteria"]}
        self.assertEqual((out["C1b"], out["C3a"]), (judge.PASSED, judge.PASSED))
        self.assertNotIn("capacity", res)

    def test_cap_runs_s_stages_and_measures_every_phase(self):
        res, tl, c, ev = self.run_kind(cap_cfg())
        self.common_path(res, tl, c)
        self.assertEqual((tl["kind"], res["kind"], res["judged"]), ("cap", "cap", False))
        self.assertNotIn("criteria", res)
        self.assertEqual(res["outcome"], c3.COMPLETE, (res["missing"], res["findings"]))
        a = res["capacity"]
        for name, n in (("P1", 150), ("P2", 450), ("P3", 27_000 + tl["5"]["probe_keys_deleted"])):
            self.assertTrue(a[name]["evaluable"], (name, a[name]["problems"]))
            self.assertEqual(a[name]["deletes"], n, name)
            self.assertEqual(a[name]["records"], 3 * n, name)
        # P1 ended before stage 4's refusal; the churn kept pace.
        self.assertLess(a["P1"]["end_ms"], tl["4"]["refusal_start_ms"])
        # S's order as H runs it (CAP1's transition, §15 "2026-12-07, after
        # CAP1: corrected rules, CAP2 (slot 4) and S1 (slot 5)"): stage 4's
        # designed refusal is still in force at P2's base and after its first
        # delete, and ends inside P2's window.
        adm = [(x["ended_wall_ms"], x["values"]["arca_gateway_admission_state"]["value"])
               for x in c.samples() if x["target"] == "gateway0"]
        p2 = a["P2"]
        self.assertLess(tl["4"]["refusal_start_ms"], p2["first_request_ms"])
        self.assertTrue(all(v >= 3 for t, v in adm if tl["4"]["refusal_start_ms"] <= t <= p2["base_ms"]))
        inside = [v for t, v in adm if p2["first_request_ms"] <= t <= p2["end_ms"]]
        self.assertGreaterEqual(inside[0], 3)
        self.assertLess(inside[-1], 3)
        self.assertTrue(a["P3"]["churn_trend"]["holds"], a["P3"]["churn_trend"])
        g = res["gate"]
        self.assertEqual((g["13"]["result"], g["14"]["result"], g["churn"]["result"]), ("PASS",) * 3)
        self.assertIn(g["11"]["result"], ("PASS", "FAIL"))
        # The same analysis offline, from the saved evidence.
        ev.save("ledger.json", c.ledger_records())
        ev.save("config.json", {"config": c.cfg})
        rep = cap.report(ev.dir)
        self.assertTrue(rep["c1_timing"]["diagnostic_only"])
        self.assertEqual(json.loads(json.dumps(rep["gate"])), json.loads(json.dumps(g)))
        self.assertEqual(tl["m9"]["manifest_complete"], True)
        # r110-l's only (L-T9): this campaign's M9 unchanged.
        self.assertNotIn("collection", tl["m9"])

    def test_a_timed_campaigns_cap_records_its_collection(self):
        # L-T9: r110-l's CAP (here this campaign's, its rules otherwise
        # this one's) records its collection's time and bytes in M9.
        clock = self.clock

        class Timed(SimCluster):
            def collect_evidence(self, dest, meta=None, **kw):
                man = super().collect_evidence(dest, meta, **kw)
                t0 = clock.wall_ms()
                clock.advance(90)
                return dict(man, started_wall_ms=t0, ended_wall_ms=clock.wall_ms(), files=[
                    {"path": "run/logs/gateway0.log", "class": "log", "size": 300, "saved_bytes": 300},
                    {"path": "run/x", "link": "y"},
                    {"path": "run/old.log", "class": "log", "size": 50, "saved_bytes": 50, "host": "gone"}])
        with patch.object(c3, "TIMED_COLLECTION", (c3.campaign_of(CAP_ID),)):
            res, tl, c, ev = self.run_kind(cap_cfg(), cluster=Timed)
        self.assertEqual({k: tl["m9"]["collection"][k] for k in ("attempt", "complete", "seconds", "bytes")},
                         {"attempt": 1, "complete": True, "seconds": 90.0, "bytes": 300})

    def test_a_refusal_before_d1_drained_leaves_cap_incomplete(self):
        cfg = cap_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        cfg = driver.validate(cfg)
        cfg["settings"].update(self.SMALL)
        c = SimCluster(cfg, self.clock, fill_s=300)
        c.tools_transferred = {"verified": True}
        ev = driver.Evidence(os.path.join(self.dir, "evidence-r"), cfg["run_id"])
        res = driver.Run(cfg, c, ev, self.clock, poll_s=15).execute()
        self.assertEqual(res["outcome"], c3.INCOMPLETE)
        self.assertFalse(res["capacity"]["P1"]["evaluable"])
        self.assertEqual(res["gate"]["13"]["result"], "NOT EVALUABLE")
        self.assertTrue(any(m.startswith("P1: not evaluable") for m in res["missing"]), res["missing"])

    def test_a_churn_short_or_ended_early_leaves_cap_incomplete(self):
        # Under the carried refusal (P2 evaluable), the churn's own rules
        # still hold: a window below its floor, or a churn ended early.
        for fault in ("window", "early"):
            with self.subTest(fault=fault):
                cfg = cap_cfg()
                cfg["local_dir"] = self.cfg["local_dir"]
                cfg["fdb_memory"] = "3GiB"
                cfg = driver.validate(cfg)
                cfg["settings"].update(self.SMALL)
                c = SimCluster(cfg, self.clock)
                c.churn_fault = fault
                c.tools_transferred = {"verified": True}
                ev = driver.Evidence(os.path.join(self.dir, f"evidence-{fault}"), cfg["run_id"])
                res = driver.Run(cfg, c, ev, self.clock, poll_s=15).execute()
                tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
                self.assertEqual(res["outcome"], c3.INCOMPLETE)
                self.assertFalse(tl["6"]["completed"])
                if fault == "window":
                    w = tl["6"]["churn"]["windows"]
                    self.assertFalse(w["established"], w)
                self.assertTrue(any("the churn not established" in m for m in res["missing"]), res["missing"])
                self.assertTrue(res["capacity"]["P2"]["evaluable"], res["capacity"]["P2"]["problems"])
                self.assertNotEqual(res["gate"]["churn"]["result"], "PASS")

    def test_a_stopped_cap_is_incomplete_never_passed(self):
        cfg = cap_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        cfg = driver.validate(cfg)
        c = td.FakeCluster(cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.stop_at_stage, c.stop_reason = "4", "disk-free"
        ev = driver.Evidence(os.path.join(self.dir, "evidence-s"), cfg["run_id"])
        res = driver.Run(cfg, c, ev, self.clock, poll_s=15).execute()
        self.assertEqual(res["outcome"], c3.INCOMPLETE)
        self.assertNotEqual(res["outcome"], judge.PASSED)
        self.assertIn("stopped: disk-free", res["missing"])



class JudgeCap(unittest.TestCase):
    """CAP1's outcome (``cap.judge_cap``): a run Complete on the simulated
    cluster, then each finding or missing part on its own."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        clock = common.FakeClock()
        cfg = cap_cfg()
        cfg["local_dir"] = os.path.join(cls.tmp.name, "op")
        cfg["fdb_memory"] = "3GiB"
        cfg = driver.validate(cfg)
        cfg["settings"].update(StagePaths.SMALL)
        c = SimCluster(cfg, clock)
        c.tools_transferred = {"verified": True}
        ev = driver.Evidence(os.path.join(cls.tmp.name, "ev"), cfg["run_id"])
        res = driver.Run(cfg, c, ev, clock, poll_s=15).execute()
        assert res["outcome"] == c3.COMPLETE, res["missing"]
        cls.cfg, cls.records = cfg, c.ledger_records()
        cls.samples = common.read_json(os.path.join(ev.dir, "samples.json"))
        cls.tl = common.read_json(os.path.join(ev.dir, "timeline.json"))

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def judge(self, samples=None, tl=None, stop=None, records=None):
        return cap.judge_cap(copy.deepcopy(self.samples) if samples is None else samples,
                             self.records if records is None else records,
                             copy.deepcopy(self.tl) if tl is None else tl, stop, self.cfg, NODES)

    def set_value(self, target, key, value, at=None):
        s = copy.deepcopy(self.samples)
        for x in s:
            if x["target"] == target and (at is None or x is [y for y in s if y["target"] == target][at]):
                x["values"][key] = {"value": value, "unit": "count"}
        return s

    def incomplete(self, res, where, text):
        self.assertEqual(res["outcome"], c3.INCOMPLETE)
        self.assertTrue(any(text in x for x in res[where]), (text, res[where]))

    def test_complete(self):
        res = self.judge()
        self.assertEqual((res["outcome"], res["findings"], res["missing"]), (c3.COMPLETE, [], []))

    def test_each_finding(self):
        self.incomplete(self.judge(self.set_value("controller", "arca_controller_gc_skipped_referenced_total", 1,
                                                  at=-1)), "findings", "gc_skipped_referenced_total")
        self.incomplete(self.judge(self.set_value("node2", "arca_node_reclaim_damaged", 1, at=-1)), "findings",
                        "node2 arca_node_reclaim_damaged")
        mid = len([x for x in self.samples if x["target"] == "node1"]) // 2
        self.incomplete(self.judge(self.set_value("node1", "arca_node_write_ownership_strict", 0, at=mid)),
                        "findings", "node1 arca_node_write_ownership_strict not 1")
        tl = copy.deepcopy(self.tl)
        tl["7"]["verify"]["violations"] = [{"key": "b00001"}]
        self.incomplete(self.judge(tl=tl), "findings", "1 keys differ from every candidate")
        tl = copy.deepcopy(self.tl)
        tl["7"]["scrub_by_class"] = [0, 1, 0, 0, 0, 0, 0, 0]
        self.incomplete(self.judge(tl=tl), "findings", "scrub findings [0, 1")
        tl = copy.deepcopy(self.tl)
        tl["7"]["manifest_findings"] = 2
        self.incomplete(self.judge(tl=tl), "findings", "manifest findings 2")
        res = self.judge(stop={"reason": "protection-violation", "stage": "6"})
        self.assertEqual(common.reason_class("protection-violation"), "integrity")
        self.incomplete(res, "findings", "an integrity stop: protection-violation")

    def test_each_missing_part(self):
        tl = copy.deepcopy(self.tl)
        tl["7"]["verify"]["complete"] = False
        self.incomplete(self.judge(tl=tl), "missing", "stage 7's verification not complete")
        tl = copy.deepcopy(self.tl)
        tl["7"]["scrub_findings"] = None
        self.incomplete(self.judge(tl=tl), "missing", "the scrub incomplete")
        tl = copy.deepcopy(self.tl)
        tl["6"]["completed"] = False
        self.incomplete(self.judge(tl=tl), "missing", "the churn not established")
        tl = copy.deepcopy(self.tl)
        tl["binary_end"] = {"sha256": "e" * 64}
        self.incomplete(self.judge(tl=tl), "missing", "the binary file at the run's end is not the approved one")
        tl = copy.deepcopy(self.tl)
        tl["baseline_probe"]["observed"]["state"] = "failed"
        self.incomplete(self.judge(tl=tl), "missing", "the baseline probe failed")
        res = cap.judge_cap(None, self.records, copy.deepcopy(self.tl), None, self.cfg, NODES)
        self.incomplete(res, "missing", "the samples or the ledger not read")

    def test_a_stop_is_incomplete(self):
        res = self.judge(stop={"reason": "disk-free", "stage": "7"})
        self.assertEqual(common.reason_class("disk-free"), "resource")
        self.assertEqual((res["outcome"], res["findings"]), (c3.INCOMPLETE, []))
        self.assertEqual([x for x in res["missing"] if not x.startswith("stopped")], [])


if __name__ == "__main__":
    unittest.main()
