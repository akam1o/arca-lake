"""The fifth campaign, r110-c5 (docs/verification/r110-c5-plan.md): its run
IDs, its own ledger, configurations and approvals; its own M on the
candidate; CAP runs under the cohort accounting revision (and only they);
five slots: M1, M2 only after an M1 not Complete, CAP1 after a Complete M,
CAP2 only after a CAP1 not Complete, S1 after a Complete CAP with the gate
met; the gate from the campaign's own M and CAP; what every run samples;
M's points on a quiet GC snapshot. Local tests only, never a host
measurement."""

import copy
import hashlib
import json
import os
import shutil
import tempfile
import unittest
from unittest import mock

from r110 import accounting, campaign as c3, common, driver, evidence, gate, judge, ledger as ledger_mod, remote
from r110.tests import test_c3 as t3
from r110.tests import test_driver as td
from r110.tests import test_gate as tg

NOW = "2027-01-01T00:00:00+00:00"
R_B = 106_000


def c5_id(lb, day=1):
    return f"r110-c5-{lb}-2027010{day}T000000Z"


class Base(unittest.TestCase):
    # The campaign under test (r110-c6's tests reuse this base).
    CAMP, RECORD = c3.CAMPAIGN5, c3.C5_RECORD

    def run_id(self, lb, day=1):
        return f"{self.CAMP}-{lb}-2027010{day}T000000Z"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        top = os.path.join(self.tmp.name, self.CAMP)
        self.root = os.path.join(top, "evidence")
        os.makedirs(self.root)
        self.path = os.path.join(top, "attempts.jsonl")
        c3.init(self.path, NOW, self.CAMP)
        self.tools = evidence.tools_sha256()["tree"]

    def raw(self, lb, day=1):
        rid = self.run_id(lb, day)
        cfg = t3.m_cfg(rid) if lb.startswith("m") else t3.s_cfg(rid, r_b=R_B)
        cfg.update(campaign=self.CAMP, attempt_ledger=self.path, evidence_root=self.root)
        if c3.accounted_run(rid):
            cfg["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
        if c3.stage4_order(rid):
            cfg["stage4_order"] = c3.stage4_order(rid)
        if c3.closure_run(rid):
            cfg["cohort_closure"] = copy.deepcopy(c3.CLOSURE_REVISION)
        return cfg

    def cfg(self, lb, day=1):
        return driver.validate(self.raw(lb, day))

    def entries(self):
        return c3.read(self.path, campaign=self.CAMP)[0]

    def head(self):
        return c3.anchor(c3.read(self.path, campaign=self.CAMP)[1])

    def by(self):
        return {r["label"]: k for k, r in c3.runs(self.entries()).items()}

    def approval(self, cfg, **extra):
        rs = c3.runs(self.entries())
        lb = c3.label(cfg["run_id"])
        a = {"campaign": self.CAMP, "campaign_record": self.RECORD, "campaign_run": lb,
             **t3.binary_approval(cfg), "tools_sha256": self.tools, "plan_commit": t3.PLAN_COMMIT,
             "shard_bytes_per_object": cfg["judgement"]["shard_bytes_per_object"], "ledger_anchor": self.head(),
             "campaign_slot": rs[cfg["run_id"]]["slot"] if cfg["run_id"] in rs else len(rs) + 1}
        if c3.kind(cfg["run_id"]) == c3.CAP:
            a.update(kind=c3.CAP, judged=False)
        if c3.accounted_run(cfg["run_id"]):
            a["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
        if c3.closure_run(cfg["run_id"]):
            a["cohort_closure"] = copy.deepcopy(c3.CLOSURE_REVISION)
        prev = c3.PREVIOUS5.get(lb)
        if prev:
            a["rerun"] = self.rerun(self.by().get(prev) or self.run_id(prev))
        a.update(extra)
        return {k: v for k, v in a.items() if v is not None}

    def rerun(self, previous_run_id):
        r = {"previous_run_id": previous_run_id, "cause": "c", "change": "x", "hypothesis": "h"}
        d = os.path.join(self.root, previous_run_id)
        # Only beside a run of the ledger (a directory of no run refuses).
        if os.path.isdir(d):
            common.atomic_write_json(os.path.join(d, "rerun-record.json"), r)
        return r

    def gate_extra(self, cfg):
        last = {e["run_id"]: e for e in self.entries() if e["event"] == "verdict"}
        by = self.by()
        done = [by[x] for x in ("cap1", "cap2") if x in by and last.get(by[x], {}).get("outcome") == c3.COMPLETE]
        cap = (done[-1] if self.CAMP == c3.CAMPAIGN6 else done[0]) if done else None
        m = by.get("m2") or by.get("m1")
        ident = os.path.join(self.tmp.name, "identity.json")
        with open(ident, "w") as f:
            json.dump({"kind": gate.IDENTITY_KIND, "record": "r", "runs": {}}, f)
        rec = {"rows": [{"n": n, "result": "PASS"} for n in [str(i) for i in range(1, 16)] + ["B1", "B2", "B3", "CAP"]],
               "verdict": "MET", "s1_run_id": cfg["run_id"], "s1_config_sha256": "c" * 64, "cap_run_id": cap,
               "cap_result_sha256": last.get(cap, {}).get("result_sha256"), "m_run_id": m,
               "m_result_sha256": last.get(m, {}).get("result_sha256"),
               "capacity_identity": {"path": ident, "sha256": hashlib.sha256(open(ident, "rb").read()).hexdigest()}}
        raw = json.dumps(rec).encode()
        p = os.path.join(self.tmp.name, f"gate-{hashlib.sha256(raw).hexdigest()}.json")
        with open(p, "wb") as f:
            f.write(raw)
        return {"cap_result_sha256": last.get(cap, {}).get("result_sha256") or t3.ZERO, "gate_record": p,
                "gate_record_sha256": hashlib.sha256(raw).hexdigest(), "config_sha256": "c" * 64}, rec

    def claim(self, cfg, command="run", **extra):
        rec = None
        if c3.label(cfg["run_id"]) == "s1" and "gate_record" not in extra:
            g, rec = self.gate_extra(cfg)
            extra = dict(g, **extra)
        a = self.approval(cfg, **extra)
        c3.check_approval(a, cfg, self.tools)
        seen = []

        def again(*x, **k):
            seen.append(x[:2] + (k.get("cap_run_id"),))
            return dict(rec) if rec else {}
        with mock.patch.object(gate, "evaluate_cfg", again), \
                mock.patch.object(c3, "m_r_b", lambda d, sha: getattr(self, "m_r_b", R_B)):
            out = c3.claim(cfg, command, a, self.tools, t3.ZERO, NOW, self.root)
        self.recomputed = seen
        return out

    def finish(self, cfg, outcome):
        d = os.path.join(self.root, cfg["run_id"])
        os.makedirs(d, exist_ok=True)
        common.atomic_write_json(os.path.join(d, "result.json"), {"outcome": outcome})
        c3.record_verdict(cfg, outcome, os.path.join(d, "result.json"))

    def done(self, lb, outcome, day=1):
        cfg = self.cfg(lb, day)
        self.claim(cfg)
        if outcome is not None:
            self.finish(cfg, outcome)
        return cfg

    def refused(self, cfg, text, command="run", **kw):
        with self.assertRaisesRegex(c3.Refused, text):
            self.claim(cfg, command, **kw)


class RunIds(unittest.TestCase):
    def test_run_ids_and_kinds(self):
        for lb, k in (("m1", "m"), ("m2", "m"), ("cap1", c3.CAP), ("cap2", c3.CAP), ("s1", "s")):
            self.assertEqual((c3.label(c5_id(lb)), c3.campaign_of(c5_id(lb)), c3.kind(c5_id(lb))),
                             (lb, c3.CAMPAIGN5, k))
            self.assertTrue(c3.third(c5_id(lb)))
        for lb in ("s2", "s3", "cap3", "m3"):
            self.assertIsNone(c3.label(c5_id(lb)))
        self.assertIn(c3.CAMPAIGN5, judge.AMENDED[1:])
        self.assertEqual((c3.C5_MAX_RUNS, c3.campaign_record(c3.CAMPAIGN5)), (5, c3.C5_RECORD))


class Configuration(Base):
    def bad(self, lb, change, text):
        cfg = self.raw(lb)
        change(cfg)
        with self.assertRaisesRegex(driver.ConfigError, text):
            driver.validate(cfg)

    def test_every_run_validates(self):
        for lb in ("m1", "m2", "cap1", "cap2", "s1"):
            with self.subTest(lb=lb):
                self.assertEqual(self.cfg(lb)["campaign"], c3.CAMPAIGN5)

    def test_cohort_accounting_on_caps_only_exactly(self):
        for lb in ("cap1", "cap2"):
            self.bad(lb, lambda c: c.pop("cohort_accounting"), "cohort_accounting")
            self.bad(lb, lambda c: c.update(cohort_accounting=dict(c3.ACCT_REVISION, phases=["P1"])),
                     "cohort_accounting")
        for lb in ("m1", "m2", "s1"):
            self.bad(lb, lambda c: c.update(cohort_accounting=copy.deepcopy(c3.ACCT_REVISION)),
                     "CAP runs only")
        # r110-c3 and r110-c4 stay closed to it.
        for rid in ("r110-c3-cap2-20270101T000000Z", "r110-c4-cap2-20270101T000000Z"):
            x = t3.s_cfg(rid)
            x["cohort_accounting"] = copy.deepcopy(c3.ACCT_REVISION)
            with self.subTest(rid=rid), self.assertRaisesRegex(driver.ConfigError, "cohort_accounting"):
                driver.validate(x)

    def test_other_campaigns_fields_refused(self):
        self.bad("cap1", lambda c: c.update(campaign_revision=copy.deepcopy(c3.REVISION)), "campaign_revision")
        self.bad("s1", lambda c: c.update(inherited_m={"run_id": "x"}), "inherited_m")
        self.bad("m1", lambda c: c.update(campaign=c3.CAMPAIGN4), "campaign: 'r110-c5'")


class Approval(Base):
    def test_the_fields(self):
        cap1 = self.cfg("cap1")
        good = self.approval(cap1)
        c3.check_approval(good, cap1, self.tools)
        cases = [
            ({k: v for k, v in good.items() if k != "campaign_record"}, "campaign_record"),
            (dict(good, campaign_record=c3.C4_RECORD), "campaign_record"),
            ({k: v for k, v in good.items() if k != "cohort_accounting"}, "cohort_accounting"),
            (dict(good, campaign_revision=copy.deepcopy(c3.REVISION)), "campaign_revision"),
            (dict(good, campaign_slot=6), r"campaign_slot: the slot \(1 to 5\)"),
            (dict(good, campaign=c3.CAMPAIGN4), "not for run cap1 of the r110-c5"),
        ]
        for a, text in cases:
            with self.subTest(text=text), self.assertRaisesRegex(c3.Refused, text):
                c3.check_approval(a, cap1, self.tools)
        m1 = self.cfg("m1")
        for v in (copy.deepcopy(c3.ACCT_REVISION), None):
            with self.subTest(v=v), self.assertRaisesRegex(c3.Refused, "cohort_accounting"):
                c3.check_approval(dict(self.approval(m1), cohort_accounting=v), m1, self.tools)

    def test_reruns_name_the_campaigns_previous_run(self):
        for lb, prev in (("m2", "m1"), ("cap2", "cap1")):
            cfg = self.cfg(lb)
            a = self.approval(cfg)
            c3.check_approval(a, cfg, self.tools)
            with self.subTest(lb=lb), self.assertRaisesRegex(c3.Refused, "rerun"):
                c3.check_approval({k: v for k, v in a.items() if k != "rerun"}, cfg, self.tools)
            other = dict(a, rerun=dict(a["rerun"], previous_run_id=f"r110-c4-{prev}-20270101T000000Z"))
            with self.subTest(lb=lb, other=True), self.assertRaisesRegex(c3.Refused, "previous_run_id"):
                c3.check_approval(other, cfg, self.tools)


class Slots(Base):
    def test_the_shortest_path(self):
        m1 = self.done("m1", c3.COMPLETE)
        self.refused(self.cfg("m2"), "m2 only after an M1 recorded as not Complete")
        self.refused(self.cfg("cap2"), "CAP2 only after a CAP1")
        self.refused(self.cfg("s1"), "S1 only after a Complete CAP")
        cap1 = self.done("cap1", c3.COMPLETE)
        self.refused(self.cfg("cap2"), "no CAP after a Complete CAP")
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 3)
        self.assertEqual(self.recomputed, [(os.path.join(self.root, m1["run_id"]),
                                            os.path.join(self.root, cap1["run_id"]), cap1["run_id"])])

    def test_the_longest_path_uses_five_slots(self):
        self.done("m1", c3.INCOMPLETE)
        self.refused(self.cfg("cap1"), "CAP1 needs a Complete M")
        self.done("m2", c3.COMPLETE)
        self.done("cap1", c3.INCOMPLETE)
        self.refused(self.cfg("s1"), "S1 only after a Complete CAP")
        self.refused(self.cfg("m1", day=2), "took its slot")
        cap2 = self.done("cap2", c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 5)
        self.assertEqual(self.recomputed[0][1:], (os.path.join(self.root, cap2["run_id"]), cap2["run_id"]))
        for lb in ("m1", "cap1", "cap2", "s1"):
            with self.assertRaisesRegex(c3.Refused, "took its slot|5 runs are used"):
                c3.check_slot(self.entries(), c5_id(lb, day=2), "run")

    def test_m_after_m2_not_complete_ends_before_any_cap(self):
        self.done("m1", c3.INCOMPLETE)
        self.done("m2", c3.INCOMPLETE)
        self.refused(self.cfg("cap1"), "CAP1 needs a Complete M")
        self.refused(self.cfg("s1"), "S1 needs a Complete M")

    def test_no_m_after_a_cap_and_no_cap_after_s(self):
        self.done("m1", c3.COMPLETE)
        self.done("cap1", c3.COMPLETE)
        self.refused(self.cfg("m2"), "m2 only after|no M after")
        self.done("s1", judge.PASSED)
        self.refused(self.cfg("cap2"), "no CAP after")

    def test_no_m_after_a_cap_even_with_m1_recorded_again(self):
        # The ledger takes a second verdict line (the last one counts): an
        # M1 recorded again as not Complete after a CAP still takes no M2.
        m1 = self.done("m1", c3.COMPLETE)
        self.done("cap1", c3.INCOMPLETE)
        self.finish(m1, c3.INCOMPLETE)
        self.refused(self.cfg("m2"), "no M after a CAP")

    def test_a_cap2_after_a_cap1_not_complete_and_an_s1_without_its_gate(self):
        self.done("m1", c3.COMPLETE)
        self.done("cap1", c3.INCOMPLETE)
        self.done("cap2", c3.INCOMPLETE)
        self.refused(self.cfg("s1"), "S1 only after a Complete CAP")

    def test_the_gate_check_itself_takes_a_complete_m(self):
        # check_gate reads the campaign's M again, whatever the slot rules
        # let through before it.
        self.done("m1", c3.INCOMPLETE)
        s1 = self.cfg("s1")
        g, _ = self.gate_extra(s1)
        with self.assertRaisesRegex(c3.Refused, "the gate takes a Complete M of the campaign"):
            c3.check_gate(self.entries(), self.approval(s1, **g), s1["run_id"], s1)

    def test_s1_refused_without_the_gate_met(self):
        self.done("m1", c3.COMPLETE)
        self.done("cap1", c3.COMPLETE)
        s1 = self.cfg("s1")
        g, rec = self.gate_extra(s1)
        rec["verdict"] = "NOT MET"
        raw = json.dumps(rec).encode()
        with open(g["gate_record"], "wb") as f:
            f.write(raw)
        g["gate_record_sha256"] = hashlib.sha256(raw).hexdigest()
        self.refused(s1, "not met", **g)


class Sampling(Base):
    def test_every_run_samples_what_the_bound_reads(self):
        for lb in ("m1", "cap1", "s1"):
            cfg = self.cfg(lb)
            t = {x["name"]: x for x in remote.SshCluster(cfg, runner=lambda *a, **k: (0, "", "")).sampler_config()[
                "targets"]}
            with self.subTest(lb=lb):
                self.assertTrue(set(accounting.CONTROLLER_FAMILIES) <= set(t["controller"]["families"]))
                self.assertTrue(set(accounting.GATEWAY_FAMILIES) <= set(t["gateway0"]["families"]))
                self.assertTrue(set(remote.LEADER_FAMILIES) <= set(t["controller"]["families"]))
                self.assertTrue(any(n.startswith("proc-") for n in t))


class MPoints(Base):
    """r110-c5's M points need a fresh, quiet GC snapshot."""

    def run_obj(self, lb="m1"):
        r = driver.Run(self.cfg(lb), None, None)
        r.host_ms = lambda: 1_000_000
        r._why = []
        return r

    def sample(self, leader=1, **snap):
        v = {"started": 999.4, "finished": 999.5, "retired": 0, "pending": 0, "truncated": 0}
        v.update(snap)
        vals = {accounting.SNAP[k]: {"value": x} for k, x in v.items()}
        vals["arca_controller_leader"] = {"value": leader}
        return [{"target": "controller", "status": "ok", "ended_wall_ms": 999_900, "values": vals}]

    def test_quiet_and_fresh(self):
        r = self.run_obj()
        self.assertTrue(r._snapshot_quiet(self.sample(), 990_000))
        self.assertEqual(r._snapshot_at["started"], 999.4)
        # A read that began before the wait (finished after it), a follower's
        # zeros, or generations outstanding: not quiet.
        for bad in ({"retired": 1}, {"pending": 2}, {"truncated": 1}, {"started": 980.0},
                    {"started": 989.9, "finished": 999.5}, {"leader": 0}):
            with self.subTest(bad=bad):
                self.assertFalse(r._snapshot_quiet(self.sample(**bad), 990_000))
        self.assertFalse(r._snapshot_quiet([], 990_000))
        # A newer sample without the snapshot's families: the older one with
        # them all is read, never a mix.
        newer = {"target": "controller", "status": "ok", "ended_wall_ms": 999_950,
                 "values": {accounting.SNAP["retired"]: {"value": 0}}}
        self.assertFalse(r._snapshot_quiet(self.sample(retired=3) + [newer], 990_000))
        self.assertTrue(r._snapshot_quiet(self.sample() + [newer], 990_000))
        # Older than two intervals: stale.
        r.host_ms = lambda: 999_900 + 2 * r.iv_ms + 1
        self.assertFalse(r._snapshot_quiet(self.sample(), 990_000))

    def test_other_campaigns_have_no_such_condition(self):
        r = driver.Run(driver.validate(t3.m_cfg()), None, None)
        self.assertTrue(r._snapshot_quiet([], 0))


class C5MFake(t3.MFake):
    """An r110-c5 M run's cluster: the controller's GC snapshot, by the
    leader, shows a retired generation for 300 s after every step sent."""

    QUIET_AFTER_MS = 300_000

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.step_ms = []

    def run_step(self, step, deadline, check=None):
        self.step_ms.append(self.clock.wall_ms())
        return super().run_step(step, deadline, check)

    def sample(self):
        super().sample()
        t = self.clock.wall_ms()
        dirty = bool(self.step_ms) and t - self.step_ms[-1] < self.QUIET_AFTER_MS
        ctl = [x for x in self._samples if x["target"] == "controller"][-1]
        v = {"started": t / 1000 - 0.05, "finished": t / 1000, "retired": int(dirty), "pending": 0, "truncated": 0}
        ctl["values"].update({accounting.SNAP[k]: {"value": x, "unit": "count"} for k, x in v.items()})
        ctl["values"]["arca_controller_leader"] = {"value": 1, "unit": "count"}


class C5MRun(td.EngineBase):
    def setUp(self):
        super().setUp()
        cfg = t3.m_cfg(c5_id("m1"))
        cfg.update(campaign=c3.CAMPAIGN5, local_dir=self.cfg["local_dir"], fdb_memory="3GiB")
        self.cfg = driver.validate(cfg)

    def go(self, cluster):
        ev = driver.Evidence(os.path.join(self.dir, "evidence"), self.cfg["run_id"])
        return driver.Run(self.cfg, cluster, ev, self.clock, poll_s=15).execute(), ev

    def test_each_point_waits_for_a_quiet_snapshot_read_after_its_writes(self):
        c = C5MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        res, ev = self.go(c)
        self.assertEqual(res["outcome"], judge.M_COMPLETE, (res["missing"], res["findings"]))
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        self.assertEqual([p["label"] for p in tl["m_points"]], ["0", "1", "2"])
        for p in tl["m_points"]:
            last = max(x for x in c.step_ms if x < p["ms"])
            self.assertGreaterEqual(p["ms"], last + C5MFake.QUIET_AFTER_MS, p)
            self.assertEqual((p["gc_snapshot"]["retired"], p["gc_snapshot"]["pending"]), (0, 0), p)

    def test_a_snapshot_never_quiet_stops_m_incomplete_and_says_why(self):
        c = C5MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.QUIET_AFTER_MS = 10 ** 12
        res, ev = self.go(c)
        self.assertEqual(res["stop"]["reason"], "stage-exit")
        self.assertTrue(any("controller GC snapshot" in x for x in res["stop"]["blocking"]), res["stop"])
        self.assertNotEqual(res["outcome"], judge.M_COMPLETE)


class Scale(Base):
    """A CAP of r110-c5 at S's values from the campaign's own M."""

    def test_a_cap_at_another_r_b_is_refused(self):
        self.done("m1", c3.COMPLETE)
        self.m_r_b = 105_000
        self.refused(self.cfg("cap1"), "settings.r_b: 105000, derived from")
        self.m_r_b = R_B
        self.assertEqual(self.claim(self.cfg("cap1"))["slot"], 2)

class Gate(tg.GateBase):
    """The gate after r110-c5's own M and its CAP under the revision."""

    def rename(self, d, rid, change=None):
        new = os.path.join(self.root, rid)
        shutil.copytree(d, new)
        old = os.path.basename(d)
        shutil.copy(os.path.join(self.root, f"{old}.preflight.json"), os.path.join(self.root, f"{rid}.preflight.json"))
        saved = common.read_json(os.path.join(new, "config.json"))
        saved["config"]["run_id"] = rid
        saved["config"]["campaign"] = c3.CAMPAIGN5
        saved["config"].pop("campaign_revision", None)
        if change:
            change(saved["config"])
        common.atomic_write_json(os.path.join(new, "config.json"), saved)
        return new

    def setUp(self):
        super().setUp()
        self.m5 = self.rename(self.m, c5_id("m1"))
        self.k5 = self.rename(self.k, c5_id("cap1"),
                              lambda c: c.update(cohort_accounting=copy.deepcopy(c3.ACCT_REVISION)))
        s1 = copy.deepcopy(self.s1)
        s1.pop("campaign_revision")
        s1.update(run_id=c5_id("s1"), campaign=c3.CAMPAIGN5)
        self.s1_5 = os.path.join(self.t.name, "s1-c5.json")
        with open(self.s1_5, "w") as f:
            json.dump(s1, f)

    def test_the_record_names_the_campaign_and_reads_the_smoke_ledgers(self):
        rec = gate.evaluate(self.m5, self.k5, self.s1_5, self.ident)
        self.assertEqual((rec["campaign"], rec["campaign_record"], rec["m_run_id"], rec["cap_run_id"]),
                         (c3.CAMPAIGN5, c3.C5_RECORD, c5_id("m1"), c5_id("cap1")))
        cap_row = self.rows(rec)["CAP"]
        # No smoke ledgers and no snapshot in this evidence: not evaluable.
        self.assertEqual(cap_row["result"], gate.FAIL)
        self.assertTrue(any("ledger not read" in x for x in cap_row["inputs"]["problems"]["P1"]),
                        cap_row["inputs"]["problems"]["P1"])
        self.assertEqual(rec["verdict"], gate.NOT_MET)
        # With the smoke loads' ledgers saved with the host's evidence, the
        # gate reads them (what is missing is then the snapshot).
        for name in accounting.SMOKE_LOADS:
            d = os.path.join(self.k5, "private", "host", "run", name)
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, "ledger.jsonl"), "w") as f:
                f.write(ledger_mod._line({"type": "intent", "op_id": 1, "attempt": 1, "key": "s", "op": "PUT",
                                          "stage": "smoke", "kind": "op", "wall_ms": 1}))
        rec = gate.evaluate(self.m5, self.k5, self.s1_5, self.ident)
        p1 = self.rows(rec)["CAP"]["inputs"]["problems"]["P1"]
        self.assertFalse(any("ledger not read" in x for x in p1), p1)
        self.assertTrue(any("no GC snapshot" in x for x in p1), p1)

    def test_a_cap_at_another_scale_fails_row_4(self):
        rec = gate.evaluate(self.m5, self.k5, self.s1_5, self.ident)
        self.assertEqual(self.rows(rec)["4"]["result"], gate.PASS)
        for change in (lambda s: s.update(r_b=s["r_b"] - 1000), lambda s: s.update(r_b=s["r_b"] + 1)):
            k = self.rename(self.k, c5_id("cap2"), lambda c: (c.update(
                cohort_accounting=copy.deepcopy(c3.ACCT_REVISION)), change(c["settings"])))
            rec = gate.evaluate(self.m5, k, self.s1_5, self.ident)
            self.assertEqual(self.rows(rec)["4"]["result"], gate.FAIL)
            shutil.rmtree(k)
            os.remove(os.path.join(self.root, f"{c5_id('cap2')}.preflight.json"))

    def test_m_r_b_reads_the_recorded_evidence(self):
        m = gate.Run(self.m5)
        want = c3.derive_r_b(m.cfg, m.tl, m.samples, m.result)["r_b"]
        self.assertEqual(c3.m_r_b(self.m5, m.result_sha256), want)
        with self.assertRaisesRegex(c3.Refused, "not the one the attempt ledger recorded"):
            c3.m_r_b(self.m5, "0" * 64)
        with self.assertRaisesRegex(c3.Refused, "evidence not read"):
            c3.m_r_b(os.path.join(self.t.name, "none"), "0" * 64)

    def test_refused_inputs(self):
        k = self.rename(self.k, c5_id("cap2"))
        with self.assertRaisesRegex(ValueError, "cohort accounting"):
            gate.evaluate(self.m5, k, self.s1_5, self.ident)
        with self.assertRaisesRegex(ValueError, "own M"):
            gate.evaluate(self.m, self.k5, self.s1_5, self.ident)
        with self.assertRaisesRegex(ValueError, "M, CAP2 and S1"):
            gate.evaluate(self.m5, self.k, self.s1_5, self.ident)


if __name__ == "__main__":
    unittest.main()
