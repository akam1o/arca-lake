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


def _manifest(d, complete=True):
    """The collection's manifest (evidence.collect's shape): the host's
    run files with their sizes."""
    files = [{"path": "run/logs/gateway0.log", "size": 1000}, {"path": "run/load/ledger.jsonl", "size": 5000},
             {"path": "run/samples.jsonl", "size": 3000}, {"path": "fdb/trace.xml", "size": 700}]
    os.makedirs(os.path.join(d, "private"), exist_ok=True)
    common.atomic_write_json(os.path.join(d, "private", "manifest.json"),
                             {"complete": complete, "attempt": 1, "files": files})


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
        _manifest(ev.dir)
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
        _manifest(ev.dir)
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
        # Each stage the larger of M's and CAP1's.
        for st, v in r["11"]["value"]["stages_s"].items():
            self.assertEqual(v, max(r["11"]["inputs"]["m_extrapolation"][st], r["11"]["inputs"]["cap1_measured"][st]))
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
        r11 = self.rows(rec)["11"]
        m_total = sum(r11["inputs"]["m_extrapolation"].values()) + gate.TRANSITIONS_S
        k_total = gate.Run(self.k).span_h() * 3600 + 2 * 75
        self.assertEqual(r11["value"]["total_s"], max(m_total, k_total))
        # A record missing a row (all the others passing) is never met.
        m, k = gate.Run(self.m), gate.Run(self.k)
        part = gate._record(m, k, "0" * 64, self.s1, [r for r in rec["rows"] if r["n"] != "B2"])
        self.assertEqual(part["verdict"], gate.NOT_MET)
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
        self.assertEqual(r["10"]["value"], r["10"]["inputs"]["m_extrapolation"] + gate.UNSAMPLED_ALLOWANCE)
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

    def test_s1s_own_foundationdb_cap(self):
        s1 = json.loads(open(self.s1_path).read())
        s1["stop_rules"]["fdb_dir_cap_bytes"] = 1 << 20
        with open(self.s1_path, "w") as f:
            json.dump(s1, f)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))["6"]
        self.assertLess(r["value"], c3.FDB_DIR_CAP_MAX)
        self.assertEqual(r["result"], gate.FAIL)

    def test_the_churn_needs_ms_too(self):
        p = os.path.join(self.m, "timeline.json")
        tl = common.read_json(p)
        tl["6"]["churn"]["done"] = False
        common.atomic_write_json(p, tl)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))["15"]
        self.assertEqual(r["result"], gate.FAIL)

    def test_an_incomplete_cap1_or_m_is_not_met(self):
        res = common.read_json(os.path.join(self.k, "result.json"))
        common.atomic_write_json(os.path.join(self.k, "result.json"), dict(res, outcome=c3.INCOMPLETE))
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path)
        self.assertEqual((self.rows(rec)["CAP1"]["result"], rec["verdict"]), (gate.FAIL, gate.NOT_MET))
        res = common.read_json(os.path.join(self.m, "result.json"))
        common.atomic_write_json(os.path.join(self.m, "result.json"), dict(res, outcome=c3.INCOMPLETE))
        self.assertEqual(self.rows(gate.evaluate(self.m, self.k, self.s1_path))["1"]["result"], gate.FAIL)

    def claim_check(self, rec_raw, approve_sha=None):
        """``campaign.check_gate`` against a ledger naming this M and CAP1
        (their evidence directories and recorded result digests)."""
        entries = []
        for rid, d in ((self.m_id, self.m), (self.k_id, self.k)):
            entries += [{"event": "contact", "run_id": rid, "command": "run", "evidence_dir": d},
                        {"event": "verdict", "run_id": rid, "outcome": c3.COMPLETE,
                         "result_sha256": gate._sha_file(os.path.join(d, "result.json"))}]
        p = os.path.join(self.t.name, f"gate-{len(os.listdir(self.t.name))}.json")
        with open(p, "wb") as f:
            f.write(rec_raw)
        a = {"cap_result_sha256": gate._sha_file(os.path.join(self.k, "result.json")), "gate_record": p,
             "gate_record_sha256": approve_sha or gate._sha_file(p),
             "config_sha256": gate._sha_file(self.s1_path)}
        cfg = driver.validate(json.loads(open(self.s1_path).read()))
        c3.check_gate(entries, a, self.s1["run_id"], cfg)

    def test_the_claim_computes_the_gate_again(self):
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path)
            raw = (json.dumps(rec, indent=1, sort_keys=True, default=str) + "\n").encode()
            self.claim_check(raw)  # consistent: passes
            # An edited record approved under its new sha256: a budget row's
            # value changed, still PASS and MET.
            for n, change in (("B1", {"value": 1}), ("CAP1", {"value": "edited"}), ("10", {"limit": 1 << 40})):
                bad = json.loads(raw)
                for r in bad["rows"]:
                    if r["n"] == n:
                        r.update(change)
                with self.subTest(row=n), self.assertRaisesRegex(c3.Refused, "computed again"):
                    self.claim_check((json.dumps(bad) + "\n").encode())
        # A record made NOT MET, edited to MET: refused at the recomputation.
        nm = gate.evaluate(self.m, self.k, self.s1_path)
        self.assertEqual(nm["verdict"], gate.NOT_MET)
        for r in nm["rows"]:
            r["result"] = gate.PASS
        nm["verdict"] = gate.MET
        with self.assertRaisesRegex(c3.Refused, "computed again"):
            self.claim_check((json.dumps(nm, default=str) + "\n").encode())
        # The evidence changed since the record (CAP1's samples): refused.
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path)
        self.edit(self.k, "fdb-data", "allocated_bytes", 4 << 30)
        with self.good_p2(), self.assertRaisesRegex(c3.Refused, "computed again"):
            self.claim_check((json.dumps(rec, default=str) + "\n").encode())

    def test_sizes_are_the_collections_not_the_directorys(self):
        with self.good_p2():
            before = self.rows(gate.evaluate(self.m, self.k, self.s1_path))
            # A file added to an evidence directory later (a report, a later
            # read): no row changes.
            for d in (self.m, self.k):
                with open(os.path.join(d, "later-report.json"), "wb") as f:
                    f.write(b"x" * (64 << 20))
            after = self.rows(gate.evaluate(self.m, self.k, self.s1_path))
        self.assertEqual(json.dumps(before, sort_keys=True, default=str), json.dumps(after, sort_keys=True,
                                                                                    default=str))
        self.assertAlmostEqual(after["B3"]["inputs"]["cap1_measured"],
                               9000 * 15 / gate.Run(self.k).span_h())
        self.assertEqual(after["B3"]["value"], max(after["B3"]["inputs"]["cap1_measured"],
                                                   after["B3"]["inputs"]["m_extrapolation"]))
        # An incomplete collection: its sizes are not known.
        _manifest(self.k, complete=False)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))
        self.assertEqual((r["B3"]["result"], r["8"]["result"]), (gate.UNKNOWN, gate.UNKNOWN))

    def test_the_unsampled_processes_allowance(self):
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))["10"]
        self.assertEqual(r["value"], max(r["inputs"]["m_extrapolation"], r["inputs"]["cap1_measured"]) + (256 << 20))

    def test_the_command_line(self):
        out = os.path.join(self.t.name, "g.json")
        with self.good_p2(), mock.patch("sys.stdout"):
            self.assertEqual(gate.main([self.m, self.k, self.s1_path, out]), 0)
        self.assertEqual(common.read_json(out)["verdict"], gate.MET)
        with mock.patch("sys.stdout"), mock.patch("sys.stderr"):
            self.assertEqual(gate.main([self.m]), 2)
            for d in (self.m, self.k):
                self.assertEqual(gate.main([self.m, self.k, self.s1_path, os.path.join(d, "gate.json")]), 2)
                self.assertFalse(os.path.exists(os.path.join(d, "gate.json")))



class Rows(GateBase):
    """Each row's own comparison, on the evidence that passes but for it."""

    def gate(self, **patches):
        with self.good_p2():
            return self.rows(gate.evaluate(self.m, self.k, self.s1_path))

    def json_edit(self, path, f):
        x = common.read_json(path)
        f(x)
        common.atomic_write_json(path, x)

    def s1_edit(self, f):
        s1 = json.loads(open(self.s1_path).read())
        f(s1)
        with open(self.s1_path, "w") as fh:
            json.dump(s1, fh)

    def test_1_to_5_are_ms(self):
        self.json_edit(os.path.join(self.m, "result.json"), lambda r: r["measurements"]["M7"].update(measured=False))
        self.assertEqual(self.gate()["1"]["result"], gate.FAIL)

    def test_2_and_3_r_b(self):
        with mock.patch.object(c3, "derive_r_b", mock.Mock(side_effect=c3.Underived("no"))):
            r = self.gate()
        self.assertEqual((r["2"]["result"], r["3"]["result"], r["4"]["result"]), (gate.FAIL, gate.UNKNOWN,
                                                                                   gate.UNKNOWN))
        out = {"r_b": 70_000, "nodes": {"node0": {"2": {"records": 20_000}}}}
        with mock.patch.object(c3, "derive_r_b", lambda *a, **k: out):
            r = self.gate()
        self.assertEqual((r["2"]["result"], r["3"]["result"], r["4"]["result"]), (gate.PASS, gate.FAIL,
                                                                                   gate.UNKNOWN))
        self.assertEqual(r["6"]["result"], gate.UNKNOWN)

    def test_4_s_values(self):
        self.s1_edit(lambda c: c["settings"].update(l0=c["settings"]["l0"] - 1))
        self.assertEqual(self.gate()["4"]["result"], gate.FAIL)

    def test_5_c2s_unit(self):
        self.json_edit(os.path.join(self.m, "result.json"),
                       lambda r: r["measurements"]["M1"]["shard_bytes"].update(within_1pct=False))
        self.assertEqual(self.gate()["5"]["result"], gate.FAIL)

    def test_7_the_rows_and_the_use(self):
        self.edit(self.k, "fdb-data", "allocated_bytes", 4 << 30)
        r = self.gate()["7"]
        self.assertGreater(r["value"]["rows"], r["limit"]["rows"])
        self.assertLessEqual(r["value"]["projected_use"], r["limit"]["s1_cap"])
        self.assertEqual(r["result"], gate.FAIL)

    def test_7_the_use_above_s1s_cap(self):
        self.s1_edit(lambda c: c["stop_rules"].update(max_test_dir_bytes=1 << 30))
        r = self.gate()["7"]
        self.assertLessEqual(r["value"]["rows"], r["limit"]["rows"])
        self.assertEqual(r["result"], gate.FAIL)

    def test_8_the_evidence_floor(self):
        cfg = common.read_json(os.path.join(self.k, "config.json"))["config"]
        _preflight(self.root, cfg, ev_free=(200 << 30) + 1000)
        r = self.gate()["8"]
        self.assertGreaterEqual(r["value"]["host_b_free"], r["limit"]["host_b_need"])
        self.assertEqual(r["result"], gate.FAIL)

    def test_10_the_limit_and_its_inputs(self):
        cfg = common.read_json(os.path.join(self.k, "config.json"))["config"]
        _preflight(self.root, cfg, mem=(2 << 30) + (100 << 20))
        r = self.gate()["10"]
        self.assertGreater(r["value"], r["limit"])
        self.assertEqual(r["result"], gate.FAIL)
        _preflight(self.root, cfg)
        p = os.path.join(self.k, "samples.json")
        common.atomic_write_json(p, [x for x in common.read_json(p) if x.get("target") != "host"])
        r = self.gate()["10"]
        self.assertEqual((r["result"], r["limit"]), (gate.UNKNOWN, None))

    def test_11_a_stage_the_total_and_the_reclaim(self):
        self.json_edit(os.path.join(self.m, "timeline.json"),
                       lambda t: t["2"].update(end_ms=t["2"]["start_ms"] + 1801 * 1000))
        r = self.gate()["11"]
        self.assertLessEqual(r["value"]["total_s"], r["limit"]["total_s"])
        self.assertEqual(r["result"], gate.FAIL)

    def test_11_the_total(self):
        self.json_edit(os.path.join(self.k, "timeline.json"),
                       lambda t: t["1"].update(start_ms=t["1"]["start_ms"] - 15 * 3600 * 1000,
                                               end_ms=t["1"]["end_ms"] - 15 * 3600 * 1000))
        r = self.gate()["11"]
        self.assertTrue(all(v <= r["limit"]["stages_s"][s] for s, v in r["value"]["stages_s"].items()))
        self.assertEqual(r["result"], gate.FAIL)

    def test_11_the_total_by_ms_extrapolation(self):
        # Every stage within its maximum by M's rates, their sum above 15 h:
        # stage 2 at its 1,800 s, the fill at 7.25/s, the deletes at 11.85/s,
        # stage 7 near its 240 min by the scrub (CAP1's own run short).
        recs = common.read_json(os.path.join(self.m, "ledger.json"))
        _spread(recs, "3", "PUT", "op", rate=7.25)
        _spread(recs, "5", "DELETE", "op", rate=11.85)
        common.atomic_write_json(os.path.join(self.m, "ledger.json"), recs)
        self.json_edit(os.path.join(self.m, "timeline.json"),
                       lambda t: t["2"].update(end_ms=t["2"]["start_ms"] + 1_800_000))
        m = gate.Run(self.m)
        ss = self.s1["settings"]
        ver = ss["l1"] + ss["d1"] + ss["stage4_max_new"] + (ss["l0"] - ss["l1"] - ss["d1"]) + 27_000
        scrub = (14_300 - 1500 - 60 - ver / m.rate("7", "GET", "verify")) * 20_000 / ss["r_b"]
        self.json_edit(os.path.join(self.m, "result.json"),
                       lambda r: r["measurements"]["M6"].update(manifests_s=0, scrub_s=scrub))
        r = self.gate()["11"]
        self.assertTrue(all(v <= r["limit"]["stages_s"][s] for s, v in r["value"]["stages_s"].items()),
                        r["value"]["stages_s"])
        self.assertEqual(r["inputs"]["cap_gate_11"]["result"], gate.PASS)
        self.assertGreater(r["value"]["total_s"], r["limit"]["total_s"])
        self.assertEqual(r["result"], gate.FAIL)

    def test_11_the_reclaims_own(self):
        real = cap.gate

        def failing(*a, **k):
            out = real(*a, **k)
            out["11"] = dict(out["11"], result=gate.FAIL)
            return out
        with mock.patch.object(gate.cap, "gate", failing):
            r = self.gate()["11"]
        self.assertLessEqual(r["value"]["total_s"], r["limit"]["total_s"])
        self.assertEqual(r["result"], gate.FAIL)

    def test_12_stage_7(self):
        self.json_edit(os.path.join(self.m, "result.json"), lambda r: r["measurements"]["M6"].update(scrub_s=3000))
        r = self.gate()["12"]
        self.assertGreater(r["value"], r["limit"])
        self.assertEqual(r["result"], gate.FAIL)

    def test_b1_b2_b3(self):
        self.s1_edit(lambda c: c["limits"].update(max_attempts=100_000, max_body_bytes=1 << 20))
        r = self.gate()
        self.assertEqual((r["B1"]["result"], r["B2"]["result"]), (gate.FAIL, gate.FAIL))
        files = [{"path": "run/samples.jsonl", "size": 3 << 30}]
        common.atomic_write_json(os.path.join(self.k, "private", "manifest.json"), {"complete": True,
                                                                                    "files": files})
        r = self.gate()["B3"]
        self.assertGreater(r["value"], r["limit"])
        self.assertEqual(r["result"], gate.FAIL)

    def test_cap1s_row(self):
        res = os.path.join(self.k, "result.json")
        base = common.read_json(res)
        for change in ({"kind": "s"}, {"judged": True}):
            common.atomic_write_json(res, dict(base, **change))
            self.assertEqual(self.gate()["CAP1"]["result"], gate.FAIL, change)
        common.atomic_write_json(res, base)
        real = cap.analyse

        def p1_not(*a, **k):
            out = real(*a, **k)
            out["P1"]["evaluable"] = False
            return out
        with mock.patch.object(gate.cap, "analyse", p1_not):
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path))
        self.assertEqual(r["CAP1"]["result"], gate.FAIL)


if __name__ == "__main__":
    unittest.main()
