"""The gate after M and CAP2 (``gate.py``; r110-next-plan.md §15 "CAP1", §15 "after CAP1: corrected rules"):
one record of the 15 conditions and the budget's rows from M's evidence,
CAP2's evidence and S1's configuration; the larger of CAP2's measurement
and M's extrapolation; unknowns never met. Local tests only, never a host
measurement: M's evidence from the M fake, CAP2's from the simulated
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


# The machines (``/etc/machine-id``): the three hosts, and the laptop that
# was M's operator; each file system a device of its machine.
MID = {"HOST_A": "a" * 32, "HOST_B": "b" * 32, "HOST_C": "c" * 32}
OP_DEV, ROOT_DEV, DATA_DEV = 2049, 2049, 2065
LAPTOP_FLOOR = 200 << 30  # 20 % of a 1 TB disk
C_TOTAL = 120 << 30  # HOST_C's root: floor max(10 GiB, 24 GiB) = 24 GiB
C_FLOOR = 24 << 30


def _preflight(root, cfg, free_data=60 << 30, free_root=100 << 30, mem=6 << 30, ev_free=None, identity=True,
               local=None, hosts=None):
    """A preflight record: the tools' after fix B (``identity``: each value's
    machine and device, the operator on HOST_C) or before it (M's: no
    identity, the operator the laptop)."""
    roles = {v: k for k, v in cfg["host_roles"].items()}
    checks = {}
    for h in cfg["hosts"]:
        x = {"free_data": free_data, "total_data": 100 << 30, "free_root": free_root, "total_root": 127 << 30,
             "mem_available": mem}
        if identity:
            x.update(machine_id=MID[roles[h]], root_dev=ROOT_DEV, data_dev=DATA_DEV,
                     data_path=cfg["remote"]["data_mount"], at_ms=1_800_000_000_000)
            if roles[h] == "HOST_C":
                x.update(free_root=free_root if ev_free is None else ev_free, total_root=C_TOTAL)
        x.update((hosts or {}).get(roles[h], {}))
        checks[f"host {h}"] = x
    if identity:
        free = 90 << 30 if ev_free is None else ev_free
        checks["local_space"] = {n: {"free": free, "floor": C_FLOOR, "total": C_TOTAL, "ok": True, "path": p,
                                     "measured": p, "at_ms": 1_800_000_000_000, "machine_id": MID["HOST_C"],
                                     "device": OP_DEV, "mount": "/"}
                                 for n, p in (("evidence", cfg["evidence_root"]), ("local_dir", cfg["local_dir"]))}
    else:
        free = 500 << 30 if ev_free is None else ev_free
        checks["local_space"] = {n: {"free": free, "floor": LAPTOP_FLOOR, "ok": True}
                                 for n in ("evidence", "local_dir")}
    for n, x in (local or {}).items():
        checks["local_space"][n].update(x)
    common.atomic_write_json(os.path.join(root, f"{cfg['run_id']}.preflight.json"),
                             {"run_id": cfg["run_id"], "at": "2027-01-01T00:00:00+00:00", "checks": checks})


def _identity(path, m_dir, readings=None, **runs):
    """The capacity identity mapping for M's preflight (labels only)."""
    m_id = os.path.basename(m_dir)
    pf = os.path.join(os.path.dirname(m_dir), f"{m_id}.preflight.json")
    entry = lambda n: {"host": "the operator's laptop (operator until 2026-12-04)",  # noqa: E731
                       "filesystem": gate.NOT_RECORDED, "purpose": f"M's {n}",
                       "source": "§15 \"Operator moved to HOST_C\" item 1; M's configuration"}
    doc = {"kind": gate.IDENTITY_KIND, "record": "test", "runs": {m_id: {
        "preflight_sha256": gate._sha_file(pf),
        "readings": readings if readings is not None else {f"local_space.{n}": entry(n)
                                                           for n in ("evidence", "local_dir")}}}}
    doc["runs"].update(runs)
    with open(path, "w") as f:
        json.dump(doc, f)
    return path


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
        _preflight(root, mcfg, identity=False)
        cls.m_id = mcfg["run_id"]
        # CAP2: S's stages on the simulated cluster (small counts).
        kcfg = tc.cap_cfg(tc.CAP2_ID)
        kcfg["local_dir"] = os.path.join(cls.tmp.name, "op")
        kcfg["fdb_memory"] = "3GiB"
        kcfg["campaign_revision"] = copy.deepcopy(c3.REVISION)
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
        # S1's configuration (S's values from the same R_b), writing where
        # CAP2 wrote (the operator's paths, the hosts, the data mount).
        s1 = t3.s_cfg()
        for x in ("evidence_root", "local_dir", "attempt_ledger", "hosts", "host_roles", "load_host"):
            s1[x] = copy.deepcopy(kcfg.get(x))
        s1["remote"]["data_mount"] = kcfg["remote"]["data_mount"]
        s1["campaign_revision"] = copy.deepcopy(c3.REVISION)
        cls.s1 = driver.validate(s1)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.root = os.path.join(self.t.name, "evidence")
        shutil.copytree(self.root0, self.root)
        self.m, self.k = os.path.join(self.root, self.m_id), os.path.join(self.root, self.k_id)
        self.ident = _identity(os.path.join(self.t.name, "identity.json"), self.m)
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
        """CAP2's P2 at S's own rate (the simulated cluster's small cohort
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
        rec = gate.evaluate(self.m, self.k, self.s1_path, self.ident)
        r = self.rows(rec)
        self.assertEqual(sorted(r), sorted([str(i) for i in range(1, 16)] + ["B1", "B2", "B3", "CAP"]))
        for n in [str(i) for i in range(1, 11)] + ["12", "13", "14", "15", "B1", "B2", "B3", "CAP"]:
            self.assertEqual(r[n]["result"], gate.PASS, (n, r[n]))
        # The small cohort's P2 rate at S's 238,221 records: stage 5 over its
        # maximum (reading A only makes the check stricter).
        self.assertEqual(r["11"]["result"], gate.FAIL)
        self.assertGreater(r["11"]["inputs"]["m_extrapolation"]["5"], c3.STAGE_MAX_S["5"])
        # Each stage the larger of M's and CAP2's.
        for st, v in r["11"]["value"]["stages_s"].items():
            self.assertEqual(v, max(r["11"]["inputs"]["m_extrapolation"][st], r["11"]["inputs"]["cap_measured"][st]))
        self.assertEqual(rec["verdict"], gate.NOT_MET)
        self.assertEqual((rec["m_run_id"], rec["cap_run_id"], rec["s1_run_id"]),
                         (self.m_id, self.k_id, self.s1["run_id"]))
        self.assertEqual(rec["cap_result_sha256"], gate._sha_file(os.path.join(self.k, "result.json")))
        self.assertEqual(rec["m_result_sha256"], gate._sha_file(os.path.join(self.m, "result.json")))
        self.assertEqual(rec["s1_config_sha256"], gate._sha_file(self.s1_path))

    def test_met_and_written_once(self):
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path, self.ident)
        self.assertEqual(rec["verdict"], gate.MET, {r["n"]: r["result"] for r in rec["rows"]})
        r11 = self.rows(rec)["11"]
        m_total = sum(r11["inputs"]["m_extrapolation"].values()) + gate.TRANSITIONS_S
        k_total = gate.Run(self.k).span_h() * 3600 + 2 * 75
        self.assertEqual(r11["value"]["total_s"], max(m_total, k_total))
        # A record missing a row (all the others passing) is never met.
        m, k = gate.Run(self.m), gate.Run(self.k)
        part = gate._record(m, k, "0" * 64, self.s1, rec["capacity_identity"], [r for r in rec["rows"] if r["n"] != "B2"])
        self.assertEqual(part["verdict"], gate.NOT_MET)
        p = os.path.join(self.t.name, "gate.json")
        sha = gate.write(rec, p)
        self.assertEqual(sha, gate._sha_file(p))
        with self.assertRaises(FileExistsError):
            gate.write(rec, p)

    def test_the_larger_of_cap2_and_m_governs(self):
        with self.good_p2():
            base = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["6"]
            # CAP2's FoundationDB larger: its value governs, above S1's cap.
            self.edit(self.k, "fdb-data", "allocated_bytes", 4 << 30)
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))
        self.assertEqual(base["result"], gate.PASS)
        self.assertGreater(r["6"]["inputs"]["cap_measured"], r["6"]["inputs"]["m_extrapolation"])
        self.assertEqual(r["6"]["value"], math.ceil(1.5 * r["6"]["inputs"]["cap_measured"]))
        self.assertEqual(r["6"]["result"], gate.FAIL)
        # M's memory larger: M's extrapolation governs.
        self.edit(self.m, "proc-node0", "rss_bytes", 2 << 30)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))
        self.assertEqual(r["10"]["value"], r["10"]["inputs"]["m_extrapolation"] + gate.UNSAMPLED_ALLOWANCE)
        self.assertEqual(r["10"]["result"], gate.FAIL)

    def test_an_input_not_known_is_not_met(self):
        os.remove(os.path.join(self.root, f"{self.k_id}.preflight.json"))
        p = os.path.join(self.k, "samples.json")
        common.atomic_write_json(p, [x for x in common.read_json(p) if x.get("target") != "proc-load"])
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path, self.ident)
        r = self.rows(rec)
        self.assertEqual((r["8"]["result"], r["9"]["result"], r["10"]["result"]), (gate.UNKNOWN,) * 3)
        self.assertEqual(rec["verdict"], gate.NOT_MET)

    def test_the_free_floors_and_the_roots(self):
        cfg = common.read_json(os.path.join(self.k, "config.json"))["config"]
        _preflight(self.root, cfg, free_data=10 << 30)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))
        self.assertEqual(r["8"]["result"], gate.FAIL)
        _preflight(self.root, cfg, free_root=12 << 30)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))
        self.assertEqual((r["8"]["result"], r["9"]["result"]), (gate.PASS, gate.FAIL))

    def test_9_the_same_machines_asserted_or_recorded(self):
        mc = common.read_json(os.path.join(self.m, "config.json"))["config"]
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["9"]
        roles = self.s1["host_roles"]
        for role in ("HOST_A", "HOST_B"):
            x = r["inputs"]["same_machines"][roles[role]]
            # M2's preflight records no machine ID: the plan's assertion.
            self.assertEqual(x["machine_ids"], {self.m_id: None, self.k_id: MID[role]})
            self.assertEqual(x["basis"], "asserted by the plan, not recorded in every preflight")
        self.assertEqual(r["result"], gate.PASS)
        # Both recorded and equal: recorded; different: not known.
        for mid, want, basis in ((MID["HOST_B"], gate.PASS, "recorded in both preflights"),
                                 ("e" * 32, gate.UNKNOWN, "contradictory: two machine IDs")):
            with self.subTest(mid=mid):
                _preflight(self.root, mc, identity=False, hosts={"HOST_B": {"machine_id": mid}})
                _identity(self.ident, self.m)
                with self.good_p2():
                    r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["9"]
                self.assertEqual((r["result"], r["inputs"]["same_machines"][roles["HOST_B"]]["basis"]), (want, basis))

    def test_9_cap2s_machines_recorded_and_distinct(self):
        kc = common.read_json(os.path.join(self.k, "config.json"))["config"]
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["9"]
        self.assertEqual((r["result"], r["inputs"]["cap_machines"]["result"]), (gate.PASS, gate.PASS))
        # CAP2's HOST_A without a machine ID, or HOST_A and HOST_B (or
        # HOST_C) one machine: not known, whatever the roots' free space.
        for hosts in ({"HOST_A": {"machine_id": None}}, {"HOST_A": {"machine_id": MID["HOST_B"]}},
                      {"HOST_B": {"machine_id": MID["HOST_C"]}}):
            with self.subTest(hosts=hosts):
                _preflight(self.root, kc, hosts=hosts)
                with self.good_p2():
                    r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["9"]
                self.assertEqual((r["result"], r["inputs"]["cap_machines"]["result"]), (gate.UNKNOWN, gate.FAIL))

    def test_s1s_own_foundationdb_cap(self):
        s1 = json.loads(open(self.s1_path).read())
        s1["stop_rules"]["fdb_dir_cap_bytes"] = 1 << 20
        with open(self.s1_path, "w") as f:
            json.dump(s1, f)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["6"]
        self.assertLess(r["value"], c3.FDB_DIR_CAP_MAX)
        self.assertEqual(r["result"], gate.FAIL)

    def test_the_churn_needs_ms_too(self):
        p = os.path.join(self.m, "timeline.json")
        tl = common.read_json(p)
        tl["6"]["churn"]["done"] = False
        common.atomic_write_json(p, tl)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["15"]
        self.assertEqual(r["result"], gate.FAIL)

    def test_an_incomplete_cap2_or_m_is_not_met(self):
        res = common.read_json(os.path.join(self.k, "result.json"))
        common.atomic_write_json(os.path.join(self.k, "result.json"), dict(res, outcome=c3.INCOMPLETE))
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path, self.ident)
        self.assertEqual((self.rows(rec)["CAP"]["result"], rec["verdict"]), (gate.FAIL, gate.NOT_MET))
        res = common.read_json(os.path.join(self.m, "result.json"))
        common.atomic_write_json(os.path.join(self.m, "result.json"), dict(res, outcome=c3.INCOMPLETE))
        self.assertEqual(self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["1"]["result"], gate.FAIL)

    def claim_check(self, rec_raw, approve_sha=None):
        """``campaign.check_gate`` against a ledger naming this M and CAP2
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
            rec = gate.evaluate(self.m, self.k, self.s1_path, self.ident)
            raw = (json.dumps(rec, indent=1, sort_keys=True, default=str) + "\n").encode()
            self.claim_check(raw)  # consistent: passes
            # An edited record approved under its new sha256: a budget row's
            # value changed, still PASS and MET.
            for n, change in (("B1", {"value": 1}), ("CAP", {"value": "edited"}), ("10", {"limit": 1 << 40}),
                              ("8", {"value": {"m_fitness": "PASS", "cap_fitness": "PASS", "s1_headroom": "PASS",
                                               "edited": True}})):
                bad = json.loads(raw)
                for r in bad["rows"]:
                    if r["n"] == n:
                        r.update(change)
                with self.subTest(row=n), self.assertRaisesRegex(c3.Refused, "computed again"):
                    self.claim_check((json.dumps(bad) + "\n").encode())
        # A record made NOT MET, edited to MET: refused at the recomputation.
        nm = gate.evaluate(self.m, self.k, self.s1_path, self.ident)
        self.assertEqual(nm["verdict"], gate.NOT_MET)
        for r in nm["rows"]:
            r["result"] = gate.PASS
        nm["verdict"] = gate.MET
        with self.assertRaisesRegex(c3.Refused, "computed again"):
            self.claim_check((json.dumps(nm, default=str) + "\n").encode())
        # The evidence changed since the record (CAP2's samples): refused.
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k, self.s1_path, self.ident)
        self.edit(self.k, "fdb-data", "allocated_bytes", 4 << 30)
        with self.good_p2(), self.assertRaisesRegex(c3.Refused, "computed again"):
            self.claim_check((json.dumps(rec, default=str) + "\n").encode())

    def test_sizes_are_the_collections_not_the_directorys(self):
        with self.good_p2():
            before = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))
            # A file added to an evidence directory later (a report, a later
            # read): no row changes.
            for d in (self.m, self.k):
                with open(os.path.join(d, "later-report.json"), "wb") as f:
                    f.write(b"x" * (64 << 20))
            after = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))
        self.assertEqual(json.dumps(before, sort_keys=True, default=str), json.dumps(after, sort_keys=True,
                                                                                    default=str))
        self.assertAlmostEqual(after["B3"]["inputs"]["cap_measured"],
                               9000 * 15 / gate.Run(self.k).span_h())
        self.assertEqual(after["B3"]["value"], max(after["B3"]["inputs"]["cap_measured"],
                                                   after["B3"]["inputs"]["m_extrapolation"]))
        # An incomplete collection: its sizes are not known.
        _manifest(self.k, complete=False)
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))
        self.assertEqual((r["B3"]["result"], r["8"]["result"]), (gate.UNKNOWN, gate.UNKNOWN))

    def test_the_unsampled_processes_allowance(self):
        with self.good_p2():
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["10"]
        self.assertEqual(r["value"], max(r["inputs"]["m_extrapolation"], r["inputs"]["cap_measured"]) + (256 << 20))

    def test_the_command_line(self):
        out = os.path.join(self.t.name, "g.json")
        with self.good_p2(), mock.patch("sys.stdout"):
            self.assertEqual(gate.main([self.m, self.k, self.s1_path, self.ident, out]), 0)
        self.assertEqual(common.read_json(out)["verdict"], gate.MET)
        with mock.patch("sys.stdout"), mock.patch("sys.stderr"):
            self.assertEqual(gate.main([self.m]), 2)
            for d in (self.m, self.k):
                self.assertEqual(gate.main([self.m, self.k, self.s1_path, self.ident, os.path.join(d, "gate.json")]),
                                 2)
                self.assertFalse(os.path.exists(os.path.join(d, "gate.json")))



class Rows(GateBase):
    """Each row's own comparison, on the evidence that passes but for it."""

    def gate(self, **patches):
        with self.good_p2():
            return self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))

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
        _preflight(self.root, cfg, ev_free=C_FLOOR - 1)
        r = self.gate()["8"]
        self.assertEqual(r["inputs"]["s1_headroom"]["host_b_data"]["result"], gate.PASS)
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
        # stage 7 near its 240 min by the scrub (CAP2's own run short).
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

    def test_cap2s_row(self):
        res = os.path.join(self.k, "result.json")
        base = common.read_json(res)
        for change in ({"kind": "s"}, {"judged": True}):
            common.atomic_write_json(res, dict(base, **change))
            self.assertEqual(self.gate()["CAP"]["result"], gate.FAIL, change)
        common.atomic_write_json(res, base)
        real = cap.analyse

        def p1_not(*a, **k):
            out = real(*a, **k)
            out["P1"]["evaluable"] = False
            return out
        with mock.patch.object(gate.cap, "analyse", p1_not):
            r = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))
        self.assertEqual(r["CAP"]["result"], gate.FAIL)


class Floors(GateBase):
    """Row 8 (§15 "after CAP1: corrected rules", fix B): every free space
    against its own machine's and file system's floor; a past run on its
    own machines; S1's headroom only where S1 writes."""

    def r8(self):
        with self.good_p2():
            return self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["8"]

    def kcfg(self):
        return common.read_json(os.path.join(self.k, "config.json"))["config"]

    def mcfg(self):
        return common.read_json(os.path.join(self.m, "config.json"))["config"]

    def parts(self, r):
        return {x: r["inputs"][x]["result"] for x in ("m_fitness", "cap_fitness", "s1_headroom")}

    def reserve(self):
        """What CAP2 and S1 add to HOST_C's evidence file system after CAP2's
        preflight: CAP2's evidence (twice its collection), S1's (twice B3)."""
        with self.good_p2():
            ev = self.rows(gate.evaluate(self.m, self.k, self.s1_path, self.ident))["B3"]["value"]
        return gate.Run(self.k).operator_bytes, 2 * math.ceil(ev)

    def test_each_machine_against_its_own_floor(self):
        r = self.r8()
        self.assertEqual((r["result"], self.parts(r)), (gate.PASS, dict.fromkeys(self.parts(r), gate.PASS)))
        # The laptop just above its own 200 GiB floor, HOST_C (30 GiB free)
        # far below the laptop's floor but above its own: each machine meets
        # its own floor. The rule of CAP1's gate (the smaller free space
        # against the larger floor across both preflights) fails this.
        own, s1 = self.reserve()
        _preflight(self.root, self.mcfg(), identity=False, ev_free=LAPTOP_FLOOR + (1 << 30))
        _identity(self.ident, self.m)
        _preflight(self.root, self.kcfg(), ev_free=30 << 30)
        r = self.r8()
        self.assertEqual(r["result"], gate.PASS, r["inputs"])
        self.assertLess(30 << 30, LAPTOP_FLOOR)
        ops = r["inputs"]["s1_headroom"]["operator"]
        self.assertEqual([c["floor"] for c in ops], [C_FLOOR])
        self.assertEqual(r["inputs"]["m_fitness"]["operator"][0]["floor"], LAPTOP_FLOOR)
        # S1 reserves nothing on the laptop: no reading of M's is in S1's.
        self.assertEqual({x["run"] for c in ops for x in c["readings"]}, {self.k_id})

    def test_host_c_misses_its_own_floor(self):
        _preflight(self.root, self.kcfg(), ev_free=C_FLOOR - 1)
        r = self.r8()
        self.assertEqual((self.parts(r)["cap_fitness"], self.parts(r)["s1_headroom"], r["result"]),
                         (gate.FAIL, gate.FAIL, gate.FAIL))
        self.assertEqual(self.parts(r)["m_fitness"], gate.PASS)

    def test_host_c_misses_the_future_reservation(self):
        own, s1 = self.reserve()
        self.assertGreater(own, 0)
        self.assertGreater(s1, 0)
        for extra, want in ((0, gate.PASS), (-1, gate.FAIL)):
            with self.subTest(extra=extra):
                _preflight(self.root, self.kcfg(), ev_free=C_FLOOR + own + s1 + extra)
                r = self.r8()
                self.assertEqual(self.parts(r)["cap_fitness"], gate.PASS)
                self.assertEqual((self.parts(r)["s1_headroom"], r["result"]), (want, want))
                c = r["inputs"]["s1_headroom"]["operator"][0]
                self.assertEqual(c["added_after"], {"cap2_evidence": own, "s1_evidence": s1})

    def test_one_host_two_file_systems(self):
        # local_dir on its own 50 GiB file system of HOST_C: its floor its
        # own (10 GiB), nothing of the evidence added to it.
        own, s1 = self.reserve()
        other = {"local_dir": {"device": OP_DEV + 1, "mount": "/srv", "total": 50 << 30, "floor": 10 << 30,
                               "free": 10 << 30}}
        _preflight(self.root, self.kcfg(), local=other)
        r = self.r8()
        self.assertEqual(r["result"], gate.PASS, r["inputs"])
        ops = {c["readings"][0]["name"]: c for c in r["inputs"]["s1_headroom"]["operator"] if "name" in
               c["readings"][0]}
        self.assertEqual(ops["local_dir"]["added_after"], {"cap2_evidence": 0, "s1_evidence": 0})
        self.assertEqual(ops["evidence"]["added_after"], {"cap2_evidence": own, "s1_evidence": s1})
        other["local_dir"]["free"] = (10 << 30) - 1
        _preflight(self.root, self.kcfg(), local=other)
        self.assertEqual(self.parts(self.r8())["s1_headroom"], gate.FAIL)
        # HOST_C's root apart from both: checked against its own floor.
        _preflight(self.root, self.kcfg(), hosts={"HOST_C": {"root_dev": OP_DEV + 7, "free_root": (24 << 30) - 1}})
        r = self.r8()
        self.assertEqual(self.parts(r)["s1_headroom"], gate.FAIL)
        c = next(c for c in r["inputs"]["s1_headroom"]["operator"] if c["readings"][0].get("purpose") == "HOST_C's root")
        # No floor recorded for it: S1's guard floor applied, and named so
        # (never shown as 0).
        self.assertEqual((c["floor"], c["floor_from"], c["floor_inputs"]["recorded"]), (C_FLOOR, ["s1_guard"], None))
        self.assertEqual(c["added_after"], {"cap2_evidence": 0, "s1_evidence": 0})
        _preflight(self.root, self.kcfg(), hosts={"HOST_C": {"root_dev": OP_DEV + 7, "free_root": 24 << 30}})
        self.assertEqual(self.parts(self.r8())["s1_headroom"], gate.PASS)

    def test_one_path_on_two_machines(self):
        # The same path string on the laptop (M) and on HOST_C (CAP2).
        r = self.r8()
        mp = r["inputs"]["m_fitness"]["operator"][0]["readings"][0]
        kp = r["inputs"]["cap_fitness"]["operator"][0]["readings"][0]
        self.assertEqual(mp["path"], kp["path"])
        self.assertNotEqual(mp["host"], kp["host"])
        # The laptop below its own floor: M's fitness fails, S1's headroom
        # (HOST_C's) is unaffected.
        _preflight(self.root, self.mcfg(), identity=False, ev_free=LAPTOP_FLOOR - 1)
        _identity(self.ident, self.m)
        r = self.r8()
        self.assertEqual(self.parts(r), {"m_fitness": gate.FAIL, "cap_fitness": gate.PASS,
                                         "s1_headroom": gate.PASS})
        # CAP2's operator readings not shown to be HOST_C's: not known.
        _preflight(self.root, self.mcfg(), identity=False)
        _identity(self.ident, self.m)
        _preflight(self.root, self.kcfg(), local={n: {"machine_id": "d" * 32} for n in ("evidence", "local_dir")})
        self.assertEqual(self.parts(self.r8())["s1_headroom"], gate.UNKNOWN)

    def test_several_paths_on_one_file_system(self):
        own, s1 = self.reserve()
        # Both paths on one device: its free counted once (never summed),
        # what is added to it once.
        _preflight(self.root, self.kcfg(), ev_free=C_FLOOR + own + s1 - 1)
        r = self.r8()
        ops = r["inputs"]["s1_headroom"]["operator"]
        self.assertEqual((len(ops), len(ops[0]["readings"])), (1, 2))
        self.assertEqual(ops[0]["free"], C_FLOOR + own + s1 - 1)
        self.assertEqual(self.parts(r)["s1_headroom"], gate.FAIL)
        # One device read with two sizes: contradictory, not known.
        _preflight(self.root, self.kcfg(), local={"local_dir": {"total": C_TOTAL + 4096}})
        r = self.r8()
        self.assertEqual((self.parts(r)["s1_headroom"], self.parts(r)["cap_fitness"]), (gate.UNKNOWN, gate.UNKNOWN))

    def test_an_unknown_never_passes(self):
        kc, mc = self.kcfg(), self.mcfg()
        cases = [
            ("no mapping", lambda: os.remove(self.ident), "m_fitness"),
            ("the mapping of another preflight", lambda: (_preflight(self.root, mc, identity=False, ev_free=499 << 30)),
             "m_fitness"),
            ("a mapping entry missing", lambda: _identity(self.ident, self.m, readings={}), "m_fitness"),
            ("a mapping naming CAP2", lambda: _identity(self.ident, self.m, **{self.k_id: {
                "preflight_sha256": gate._sha_file(os.path.join(self.root, f"{self.k_id}.preflight.json")),
                "readings": {}}}), "cap_fitness"),
            ("a free not a count of bytes", lambda: _preflight(self.root, kc, local={"evidence": {"free": 1.5e11}}),
             "s1_headroom"),
            ("a NaN free", lambda: _preflight(self.root, kc, local={"evidence": {"free": float("nan")}}),
             "s1_headroom"),
            ("a bool free", lambda: _preflight(self.root, kc, local={"evidence": {"free": True}}), "s1_headroom"),
            ("a negative free", lambda: _preflight(self.root, kc, local={"evidence": {"free": -1}}), "s1_headroom"),
            ("CAP2 without its identity", lambda: _preflight(self.root, kc, local={"evidence": {"machine_id": None}}),
             "s1_headroom"),
            ("HOST_B's device not recorded", lambda: _preflight(self.root, kc, hosts={"HOST_B": {"data_dev": None}}),
             "s1_headroom"),
            ("HOST_B's free not known", lambda: _preflight(self.root, kc, free_data=None), "s1_headroom"),
            ("no CAP2 preflight", lambda: os.remove(os.path.join(self.root, f"{self.k_id}.preflight.json")),
             "s1_headroom"),
            ("CAP2's run directories not sampled", lambda: self.drop_dirs(), "s1_headroom"),
            ("S1 writing elsewhere", lambda: self.s1_to("/elsewhere/evidence"), "s1_headroom"),
            ("S1's local dir under another parent", lambda: self.s1_local("/elsewhere/op-s1"), "s1_headroom"),
            ("S1's local dir relative", lambda: self.s1_local("op-s1"), "s1_headroom"),
            # CAP2's directory existing at its preflight, a separate mount.
            ("CAP2's local dir a mount of its own", lambda: (
                self.s1_local(os.path.join(os.path.dirname(self.kcfg()["local_dir"]), "op-s1")),
                _preflight(self.root, kc, local={"local_dir": {"mount": self.kcfg()["local_dir"]}})), "s1_headroom"),
            ("CAP2's reading of another path", lambda: (
                self.s1_local(os.path.join(os.path.dirname(self.kcfg()["local_dir"]), "op-s1")),
                _preflight(self.root, kc, local={"local_dir": {"path": "/other"}})), "s1_headroom"),
        ]
        for what, f, part in cases:
            with self.subTest(what):
                self.tearDown()
                self.setUp()
                f()
                r = self.r8()
                self.assertEqual((self.parts(r)[part], r["result"]), (gate.UNKNOWN, gate.UNKNOWN), r["inputs"])

    def drop_dirs(self):
        p = os.path.join(self.k, "samples.json")
        common.atomic_write_json(p, [x for x in common.read_json(p) if x.get("target") != "node2-dir"])

    def s1_local(self, path):
        s1 = json.loads(open(self.s1_path).read())
        s1["local_dir"] = path
        with open(self.s1_path, "w") as f:
            json.dump(s1, f)

    def test_s1s_own_local_dir_beside_cap2s(self):
        # Each run creates its own local dir: S1's beside CAP2's, on the file
        # system CAP2's preflight read for its own.
        own, s1 = self.reserve()
        _preflight(self.root, self.kcfg(), ev_free=C_FLOOR + own + s1)
        base = self.r8()
        self.s1_local(os.path.join(os.path.dirname(self.kcfg()["local_dir"]), "op-s1"))
        r = self.r8()
        self.assertEqual((self.parts(r)["s1_headroom"], r["result"]), (gate.PASS, gate.PASS), r["inputs"])
        self.assertEqual(r["inputs"]["s1_headroom"], base["inputs"]["s1_headroom"])
        # The same directory written otherwise: normalised alike.
        parent = os.path.dirname(self.kcfg()["local_dir"])
        for p in (parent + "//op-s1", parent + "/op-s1/", self.kcfg()["local_dir"] + "/"):
            with self.subTest(p=p):
                self.s1_local(p)
                self.assertEqual(self.parts(self.r8())["s1_headroom"], gate.PASS)
        # Both relative: never taken (siblings by their text only).
        self.assertFalse(gate._local_dir_read("op/b", "op/a", [{"name": "local_dir", "path": "op/a",
                                                                "filesystem": {"mount": "/"}}]))
        self.assertFalse(gate._local_dir_read("op/a", "op/a", []))

    def s1_to(self, root):
        s1 = json.loads(open(self.s1_path).read())
        s1["evidence_root"] = root
        with open(self.s1_path, "w") as f:
            json.dump(s1, f)

    def test_floors_are_never_lowered(self):
        own, s1 = self.reserve()
        # A recorded floor below the guard's: the guard's (24 GiB) holds.
        _preflight(self.root, self.kcfg(), ev_free=C_FLOOR + own + s1 - 1,
                   local={n: {"floor": 1} for n in ("evidence", "local_dir")})
        r = self.r8()
        self.assertEqual(r["inputs"]["s1_headroom"]["operator"][0]["floor"], C_FLOOR)
        self.assertEqual(self.parts(r)["s1_headroom"], gate.FAIL)
        # S1's guard asking more (30 %): S1's floor.
        s1c = json.loads(open(self.s1_path).read())
        s1c["stop_rules"]["guard"]["min_free_pct"] = 30
        with open(self.s1_path, "w") as f:
            json.dump(s1c, f)
        _preflight(self.root, self.kcfg(), ev_free=C_FLOOR + own + s1)
        r = self.r8()
        self.assertEqual(r["inputs"]["s1_headroom"]["operator"][0]["floor"], math.ceil(C_TOTAL * 30 / 100))
        self.assertEqual(self.parts(r)["s1_headroom"], gate.FAIL)

    def test_host_bs_headroom_counts_what_cap2_left(self):
        r = self.r8()
        hb = r["inputs"]["s1_headroom"]["host_b_data"]
        kept = hb["added_after"]["cap2_run_directories_kept"]
        k = gate.Run(self.k)
        self.assertEqual(kept, sum(k.ix.series(x, "allocated_bytes")[-1][1] for x in
                                   [f"node{i}-dir" for i in range(4)] + ["fdb-data", "fdb-trace"]) + k.run_bytes)
        need = hb["need"]
        s1c = json.loads(open(self.s1_path).read())
        self.assertEqual(need, s1c["stop_rules"]["max_test_dir_bytes"] + (20 << 30))
        for free, want in ((need + kept, gate.PASS), (need + kept - 1, gate.FAIL)):
            with self.subTest(free=free):
                _preflight(self.root, self.kcfg(), free_data=free)
                r = self.r8()
                self.assertEqual(self.parts(r)["s1_headroom"], want)
                # CAP2's own fitness (its cap above its floor) holds either way.
                self.assertEqual(self.parts(r)["cap_fitness"], gate.PASS)
        # M's data mount only for M's fitness, never S1's headroom.
        _preflight(self.root, self.kcfg())
        _preflight(self.root, self.mcfg(), identity=False, free_data=1 << 30)
        _identity(self.ident, self.m)
        r = self.r8()
        self.assertEqual(self.parts(r), {"m_fitness": gate.FAIL, "cap_fitness": gate.PASS,
                                         "s1_headroom": gate.PASS})

    def test_the_m_run_is_an_m(self):
        # A CAP's or an S's evidence passed as M: refused.
        with self.assertRaisesRegex(ValueError, "M, CAP2 and S1"):
            gate.evaluate(self.k, self.k, self.s1_path, self.ident)
        p = os.path.join(self.m, "config.json")
        saved = common.read_json(p)
        saved["config"]["run_id"] = "r110-c3-s1-20270101T000000Z"
        common.atomic_write_json(p, saved)
        with self.assertRaisesRegex(ValueError, "M, CAP2 and S1"):
            gate.evaluate(self.m, self.k, self.s1_path, self.ident)

    def test_the_cap_run_is_cap2_never_cap1(self):
        p = os.path.join(self.k, "config.json")
        saved = common.read_json(p)
        saved["config"]["run_id"] = tc.CAP_ID
        common.atomic_write_json(p, saved)
        with self.assertRaisesRegex(ValueError, "M, CAP2 and S1"):
            gate.evaluate(self.m, self.k, self.s1_path, self.ident)
        with mock.patch("sys.stdout"), mock.patch("sys.stderr"):
            self.assertEqual(gate.main([self.m, self.k, self.s1_path, self.ident,
                                        os.path.join(self.t.name, "g.json")]), 2)


if __name__ == "__main__":
    unittest.main()
