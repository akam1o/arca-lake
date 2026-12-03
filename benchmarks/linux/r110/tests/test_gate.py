"""The gate after M and CAP1 (``gate.py``; r110-next-plan.md §15 "CAP1"):
one record of the 15 conditions and the budget's rows from M's evidence,
CAP1's evidence and S1's configuration; the larger of CAP1's measurement
and M's extrapolation; unknowns never met. Local tests only, never a host
measurement: M's evidence from the M fake, CAP1's from the simulated
cluster (``test_cap.SimCluster``)."""

import copy
import json
import math
import os
import shutil
import tempfile
import unittest
from unittest import mock

from r110 import campaign as c3, cap, common, driver, gate
from r110.tests import test_c3 as t3
from r110.tests import test_cap as tc
from r110.tests import test_driver as td


def _preflight(root, cfg, free_data=60 << 30, free_root=100 << 30, mem=6 << 30, ev_free=500 << 30):
    checks = {f"host {h}": {"free_data": free_data, "total_data": 100 << 30, "free_root": free_root,
                            "total_root": 127 << 30, "mem_available": mem} for h in cfg["hosts"]}
    checks["local_space"] = {"evidence": {"free": ev_free, "floor": 200 << 30, "ok": True}}
    common.atomic_write_json(os.path.join(root, f"{cfg['run_id']}.preflight.json"),
                             {"run_id": cfg["run_id"], "checks": checks})


def _spread(records, stage, op, kind, rate=19.8):
    """M's fake answers every step at one instant: its requests spread at
    the bucket's rate, as a run's are (M4's rates)."""
    xs = [r for r in records if r.get("type") == "intent" and r.get("stage") == stage and r.get("op") == op
          and r.get("kind") == kind]
    if len(xs) == 1:
        extra = dict(xs[0], op_id=max(r["op_id"] for r in records) + 1)
        records.append(extra)
        xs.append(extra)
    t0 = xs[0]["wall_ms"]
    for i, r in enumerate(xs):
        r["wall_ms"] = t0 + int(i * 1000 / rate)


class GateBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        root = cls.root0 = os.path.join(cls.tmp.name, "evidence")
        os.makedirs(root)
        clock = common.FakeClock()
        # M: the M fake's Complete run.
        mcfg = t3.m_cfg()
        mcfg["local_dir"] = os.path.join(cls.tmp.name, "op")
        mcfg["fdb_memory"] = "3GiB"
        mcfg = driver.validate(mcfg)
        c = t3.MFake(mcfg, clock)
        c.tools_transferred = {"verified": True}
        ev = driver.Evidence(root, mcfg["run_id"])
        res = driver.Run(mcfg, c, ev, clock, poll_s=15).execute()
        assert res["outcome"] == c3.COMPLETE, res
        recs = c.ledger_records()
        for args in (("3", "PUT", "op"), ("5", "DELETE", "op"), ("7", "GET", "verify")):
            _spread(recs, *args)
        ev.save("ledger.json", recs)
        ev.save("config.json", {"config": mcfg})
        os.makedirs(os.path.join(ev.dir, "private", "host", "run", "logs"))
        with open(os.path.join(ev.dir, "private", "host", "run", "logs", "gateway0.log"), "w") as f:
            f.write("x" * 1000)
        _preflight(root, mcfg)
        cls.m_id = mcfg["run_id"]
        # CAP1: S's stages on the simulated cluster (small counts).
        kcfg = tc.cap_cfg()
        kcfg["local_dir"] = os.path.join(cls.tmp.name, "op")
        kcfg["fdb_memory"] = "3GiB"
        kcfg = driver.validate(kcfg)
        kcfg["settings"].update(tc.StagePaths.SMALL)
        k = tc.SimCluster(kcfg, clock)
        k.tools_transferred = {"verified": True}
        ev = driver.Evidence(root, kcfg["run_id"])
        res = driver.Run(kcfg, k, ev, clock, poll_s=15).execute()
        assert res["outcome"] == c3.COMPLETE, res["missing"]
        ev.save("ledger.json", k.ledger_records())
        ev.save("config.json", {"config": kcfg})
        _preflight(root, kcfg)
        cls.k_id = kcfg["run_id"]
        # S1's configuration (S's values from the same R_b).
        s1 = driver.validate(t3.s_cfg())
        cls.s1 = s1

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.root = os.path.join(self.t.name, "evidence")
        shutil.copytree(self.root0, self.root)
        self.m, self.k = os.path.join(self.root, self.m_id), os.path.join(self.root, self.k_id)
        self.s1_path = os.path.join(self.t.name, "s1.json")
        with open(self.s1_path, "w") as f:
            json.dump(self.s1, f)
        # R_b and its derivation: campaign.derive_r_b's (tested in test_c3_rb),
        # here at S1's R_b.
        derived = {"r_b": self.s1["settings"]["r_b"], "s_values": c3.s_values(self.s1["settings"]["r_b"]),
                   "nodes": {n: {"2": {"records": 20_000}} for n in ("node0", "node1")}}
        p = mock.patch.object(c3, "derive_r_b", lambda *a, **k: copy.deepcopy(derived))
        p.start()
        self.addCleanup(p.stop)

    def tearDown(self):
        self.t.cleanup()

    def rows(self, rec):
        return {r["n"]: r for r in rec["rows"]}

    def good_p2(self):
        """CAP1's P2 at S's own rate (the simulated cluster's small cohort
        drains at a few records per second, which S's volume cannot)."""
        real = cap.analyse

        def analyse(*a, **k):
            out = real(*a, **k)
            out["P2"].update(drain_rate_records_per_s=60.0, first_reclaim_after_first_delete_s=1290.0)
            return out
        return mock.patch.object(gate.cap, "analyse", analyse)

    def edit(self, d, target, key, value):
        p = os.path.join(d, "samples.json")
        s = common.read_json(p)
        for x in s:
            if x.get("target") == target and key in x.get("values", {}):
                x["values"][key]["value"] = value
        common.atomic_write_json(p, s)


class Record(GateBase):
    def test_every_condition_with_its_inputs_and_an_unknown_never_met(self):
        rec = gate.evaluate(self.m, self.k, self.s1_path)
        r = self.rows(rec)
        self.assertEqual(sorted(r), sorted([str(i) for i in range(1, 16)] + ["B1", "B2", "B3", "CAP1"]))
        for n in [str(i) for i in range(1, 11)] + ["12", "13", "14", "15", "B1", "B2", "B3", "CAP1"]:
            self.assertEqual(r[n]["result"], gate.PASS, (n, r[n]))
        # The small cohort's P2 rate at S's 238,221 records: stage 5 over its
        # maximum (reading A only makes the check stricter).
        self.assertEqual(r["11"]["result"], gate.FAIL)
        self.assertGreater(r["11"]["inputs"]["m_extrapolation"]["5"], c3.STAGE_MAX_S["5"])
        self.assertEqual(rec["verdict"], gate.NOT_MET)
        self.assertEqual((rec["m_run_id"], rec["cap_run_id"], rec["s1_run_id"]),
                         (self.m_id, self.k_id, self.s1["run_id"]))
        self.assertEqual(rec["cap_result_sha256"], gate._sha_file(os.path.join(self.k, "result.json")))
        self.assertEqual(rec["m_result_sha256"], gate._sha_file(os.path.join(self.m, "result.json")))
        self.assertEqual(rec["s1_config_sha256"], gate._sha_file(self.s1_path))

    def test_met_and_written_once(self):
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path)
        self.assertEqual(rec["verdict"], gate.MET, {r["n"]: r["result"] for r in rec["rows"]})
        p = os.path.join(self.t.name, "gate.json")
        sha = gate.write(rec, p)
        self.assertEqual(sha, gate._sha_file(p))
        with self.assertRaises(FileExistsError):
            gate.write(rec, p)

    def test_the_larger_of_cap1_and_m_governs(self):
        with self.good_p2():
            base = self.rows(gate.evaluate(self.m, self.k, self.s1_path))["6"]
            # CAP1's FoundationDB larger: its value governs, above S1's cap.
            self.edit(self.k, "fdb-data", "allocated_bytes", 4 << 30)
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))
        self.assertEqual(base["result"], gate.PASS)
        self.assertGreater(r["6"]["inputs"]["cap1_measured"], r["6"]["inputs"]["m_extrapolation"])
        self.assertEqual(r["6"]["value"], math.ceil(1.5 * r["6"]["inputs"]["cap1_measured"]))
        self.assertEqual(r["6"]["result"], gate.FAIL)
        # M's memory larger: M's extrapolation governs.
        self.edit(self.m, "proc-node0", "rss_bytes", 2 << 30)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))
        self.assertEqual(r["10"]["value"], r["10"]["inputs"]["m_extrapolation"])
        self.assertEqual(r["10"]["result"], gate.FAIL)

    def test_an_input_not_known_is_not_met(self):
        os.remove(os.path.join(self.root, f"{self.k_id}.preflight.json"))
        p = os.path.join(self.k, "samples.json")
        common.atomic_write_json(p, [x for x in common.read_json(p) if x.get("target") != "proc-load"])
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path)
        r = self.rows(rec)
        self.assertEqual((r["8"]["result"], r["9"]["result"], r["10"]["result"]), (gate.UNKNOWN,) * 3)
        self.assertEqual(rec["verdict"], gate.NOT_MET)

    def test_the_free_floors_and_the_roots(self):
        cfg = common.read_json(os.path.join(self.k, "config.json"))["config"]
        _preflight(self.root, cfg, free_data=10 << 30)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))
        self.assertEqual(r["8"]["result"], gate.FAIL)
        _preflight(self.root, cfg, free_root=12 << 30)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))
        self.assertEqual((r["8"]["result"], r["9"]["result"]), (gate.PASS, gate.FAIL))

    def test_an_incomplete_cap1_or_m_is_not_met(self):
        res = common.read_json(os.path.join(self.k, "result.json"))
        common.atomic_write_json(os.path.join(self.k, "result.json"), dict(res, outcome=c3.INCOMPLETE))
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path)
        self.assertEqual((self.rows(rec)["CAP1"]["result"], rec["verdict"]), (gate.FAIL, gate.NOT_MET))
        res = common.read_json(os.path.join(self.m, "result.json"))
        common.atomic_write_json(os.path.join(self.m, "result.json"), dict(res, outcome=c3.INCOMPLETE))
        self.assertEqual(self.rows(gate.evaluate(self.m, self.k, self.s1_path))["1"]["result"], gate.FAIL)

    def test_the_command_line(self):
        out = os.path.join(self.t.name, "g.json")
        with self.good_p2(), mock.patch("sys.stdout"):
            self.assertEqual(gate.main([self.m, self.k, self.s1_path, out]), 0)
        self.assertEqual(common.read_json(out)["verdict"], gate.MET)
        with mock.patch("sys.stdout"), mock.patch("sys.stderr"):
            self.assertEqual(gate.main([self.m]), 2)


if __name__ == "__main__":
    unittest.main()
