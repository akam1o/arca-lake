"""The third campaign (docs/verification/r110-next-plan.md, T1, T2, T6, T7):
its run IDs, the attempt ledger shared by M and S, M's verdict, the
values from the approved configuration and their formulas, the tools'
sha256 named by the approval and checked on what is copied. Nothing here
connects to a host."""

import contextlib
import copy
import hashlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from r110 import budget, campaign as c3, candidate, common, driver, evidence, gate, judge, remote
from r110.tests import fakes
from r110.tests import test_driver as td
from r110.tests import test_load as tl_

HERE = td.HERE
EXAMPLE_M = os.path.join(HERE, "example-c3-m1.json")
ZERO = "0" * 64
PLAN_COMMIT = "1" * 40


def m_cfg(run_id="r110-c3-m1-20270101T000000Z"):
    with open(EXAMPLE_M) as f:
        cfg = json.load(f)
    cfg["run_id"] = run_id
    return cfg


def binary_approval(cfg):
    """The approval's binary fields for the configuration's binary (candidate
    H, the example's; or a published archive)."""
    b = cfg["binary"]
    if b.get("kind") == candidate.KIND:
        return {"candidate": "H", "binary": {k: b.get(k) for k in ("kind", "commit", "sha256", "record_sha256")}}
    return {"candidate": "final", "archive_sha256": b["archive_sha256"]}


def s_cfg(run_id="r110-c3-s1-20270101T000000Z", r_b=106_000):
    cfg = m_cfg(run_id)
    s = cfg["settings"]
    for k in c3.M_SETTINGS:
        s.pop(k)
    s.update(r_b=r_b, churn_seconds=5400, churn_window_s=600, **{k: v for k, v in c3.s_values(r_b, c3.campaign_of(run_id)).items()
                                                                  if k != "max_live"})
    return cfg


class Formulas(unittest.TestCase):
    def test_c2s_unit(self):
        # §12.1: run 3's value (check of the rule) and the 1 KiB object's.
        self.assertEqual(judge.shard_bytes_per_object(262_144, 2, 1, 64), judge.VALUES["shard_bytes_per_object"])
        self.assertEqual(judge.shard_bytes_per_object(1024, 2, 1, 64), 1536)
        # One byte more: ceil(1025 / 2) = 513 -> 9 x 64 = 576 per shard.
        self.assertEqual(judge.shard_bytes_per_object(1025, 2, 1, 64), 1728)
        self.assertEqual(judge.shard_bytes_per_object(1023, 2, 1, 64), 1536)
        # Replicated (the CLI's 64 KiB small threshold) would be 3,072: not it.
        self.assertNotEqual(judge.shard_bytes_per_object(1024, 2, 1, 64), 3 * 1024)
        for bad in ((0, 2, 1, 64), (1024, 0, 1, 64), (1024.0, 2, 1, 64), (True, 2, 1, 64), (1024, 2, -1, 64)):
            self.assertIsNone(judge.shard_bytes_per_object(*bad), bad)

    def test_s_values_from_r_b(self):
        self.assertEqual(c3.s_values(106_000), {"l0": 63_600, "d1": 15_900, "stage4_max_new": 63_600, "l1": 31_800,
                                                "max_live": 127_200})
        # Rounded down, in exact arithmetic (0.15 x 74,001 = 11,100.15).
        self.assertEqual(c3.s_values(74_001)["d1"], 11_100)
        self.assertEqual(c3.s_values(74_003)["l0"], 44_401)  # 44,401.8

    def test_r_b_outside_the_band_or_above_a_ceiling_is_refused_never_clamped(self):
        for r_b in (73_999, 115_001, 0, -1):
            with self.assertRaises(ValueError):
                c3.s_values(r_b)
        # The band's top gives d1 17,250 and l1 34,500, above their ceilings:
        # refused, not clamped to 17,000 and 34,000.
        with self.assertRaisesRegex(ValueError, "ceiling"):
            c3.s_values(115_000)
        with self.assertRaisesRegex(ValueError, "l1"):
            c3.s_values(113_337)  # l1 34,001
        self.assertEqual(c3.s_values(113_336)["l1"], 34_000)
        self.assertEqual(c3.s_values(113_336)["d1"], 17_000)
        for bad in (106_000.0, True, "106000", None):
            with self.assertRaises(ValueError):
                c3.s_values(bad)

    def test_churn_floors(self):
        self.assertEqual(c3.churn_floors(5400, 5), (24_300, 2_700, 9))
        self.assertEqual(c3.churn_floors(600, 5), (2_700, 2_700, 1))
        self.assertEqual(c3.churn_floors(5400, 1.0), (4_860, 540, 9))
        self.assertIsNone(c3.churn_floors(5000, 5))  # not whole windows
        self.assertIsNone(c3.churn_floors(5400, 0))
        self.assertIsNone(c3.churn_floors(float("nan"), 5))

    def test_ms_work_is_within_its_limits(self):
        """§6.2: 2 x 10^4 objects (distinct keys), M1's last point at 2 x
        10^4 live, 10^4 deletes; the churn's PUTs write again deleted keys."""
        s = c3.M_SETTINGS
        churn = s["churn_seconds"] * c3.SETTINGS["churn_rate"]
        self.assertEqual(s["m_fill1"] + 1 + s["m_fill2"], c3.M_MAX_OBJECTS)
        self.assertEqual(churn + s["m_delete"], c3.M_MAX_DELETES)
        self.assertLessEqual(churn, s["m_delete"])


class Configuration(unittest.TestCase):
    def refused(self, cfg, change, text=None):
        cfg = copy.deepcopy(cfg)
        change(cfg)
        if text:
            with self.assertRaisesRegex(driver.ConfigError, text):
                driver.validate(cfg)
        else:
            with self.assertRaises(driver.ConfigError):
                driver.validate(cfg)

    def test_the_examples_validate(self):
        driver.validate(m_cfg())
        driver.validate(s_cfg())
        # The 0.2.0 example still validates as before.
        with open(td.EXAMPLE) as f:
            driver.validate(json.load(f))

    def test_run_ids(self):
        for rid in ("r110-c3-m1-20270101T000000Z", "r110-c3-m2-20270101T000000Z"):
            driver.validate(m_cfg(rid))
        for rid in ("r110-c3-s1-20270101T000000Z", "r110-c3-s3-20270101T000000Z"):
            driver.validate(s_cfg(rid))
        for rid in ("r110-c3-m3-20270101T000000Z", "r110-c3-s4-20270101T000000Z", "r110-c3-s0-20270101T000000Z",
                    "r110-c3-x1-20270101T000000Z", "r110-c3-m1-20271301T000000Z", "r110-c3-m1",
                    "r110-c2-m1-20270101T000000Z"):
            self.refused(m_cfg(), lambda c, r=rid: c.update(run_id=r))
        self.assertIsNone(c3.label("r110-c3-m1-20270132T000000Z"))
        self.assertEqual(c3.label("r110-c3-s2-20270101T000000Z"), "s2")
        # An M configuration is not an S one, nor the reverse.
        self.refused(m_cfg(), lambda c: c.update(run_id="r110-c3-s1-20270101T000000Z"))
        self.refused(s_cfg(), lambda c: c.update(run_id="r110-c3-m1-20270101T000000Z"))

    def test_the_layout_and_object_are_pinned(self):
        for k, v in (("k", 3), ("m", 2), ("small_threshold", 65536), ("chunk_bytes", 512 << 10),
                     ("object_size", 256 << 10), ("churn_rate", 1.0), ("allotment_bytes", 768 << 20),
                     ("object_size", 1024.5), ("object_size", 1024.0), ("k", 2.0), ("small_threshold", False),
                     ("churn_rate", 5.0)):
            self.refused(m_cfg(), lambda c, k=k, v=v: c["settings"].update({k: v}), k)
        self.refused(m_cfg(), lambda c: c["settings"].pop("small_threshold"))
        self.refused(m_cfg(), lambda c: c.update(campaign="0.2.0"))
        self.refused(m_cfg(), lambda c: c["settings"].update(extra=1), "not in the plan")

    def test_s_values_only_by_their_formula(self):
        for k in ("l0", "d1", "stage4_max_new", "l1"):
            for d in (-1, 1):
                self.refused(s_cfg(), lambda c, k=k, d=d: c["settings"].update({k: c["settings"][k] + d}), k)
        self.refused(s_cfg(), lambda c: c["settings"].update(r_b=106_000.0))
        self.refused(s_cfg(), lambda c: c["settings"].update(churn_seconds=5000))
        self.refused(s_cfg(), lambda c: c["settings"].pop("r_b"))
        # A configuration whose R_b puts a value above its ceiling.
        cfg = s_cfg(r_b=113_336)
        driver.validate(cfg)
        cfg["settings"].update(r_b=113_400, l0=68_040, d1=17_010, stage4_max_new=68_040, l1=34_020)
        with self.assertRaisesRegex(driver.ConfigError, "ceiling"):
            driver.validate(cfg)

    def test_ms_values(self):
        for k in c3.M_SETTINGS:
            self.refused(m_cfg(), lambda c, k=k: c["settings"].update({k: c["settings"][k] + 1}), k)
            self.refused(m_cfg(), lambda c, k=k: c["settings"].update({k: float(c["settings"][k])}), k)

    def test_s_needs_the_churn_windows(self):
        self.refused(s_cfg(), lambda c: c["settings"].pop("churn_window_s"), "churn_window_s")
        self.refused(s_cfg(), lambda c: c["settings"].update(churn_window_s=900), "churn_window_s")
        self.refused(s_cfg(), lambda c: c["settings"].update(churn_window_s=600.0), "churn_window_s")
        self.refused(s_cfg(), lambda c: c["settings"].update(l0=63_600.0), "l0")

    def test_the_attempt_ledger_path(self):
        for bad in (None, "attempts.jsonl", "/x/../y/attempts.jsonl", "/x/a b.jsonl"):
            self.refused(m_cfg(), lambda c, b=bad: c.update(attempt_ledger=b), "attempt_ledger")

    def test_limits_from_the_campaign_never_the_020_ones(self):
        cfg = driver.validate(s_cfg())
        self.assertEqual(cfg["limits"]["max_attempts"], 500_000)  # above 0.2.0's 70,000: S's
        self.assertEqual(cfg["limits"]["max_body_bytes"], 1 << 30)
        self.assertEqual(cfg["limits"]["run_seconds"], 15 * 3600)
        cfg = driver.validate(m_cfg())
        self.assertEqual((cfg["limits"]["max_attempts"], cfg["limits"]["max_body_bytes"],
                          cfg["limits"]["max_live"], cfg["limits"]["run_seconds"]), (70_000, 256 << 20, 20_000, 4 * 3600))
        self.refused(s_cfg(), lambda c: c["limits"].update(max_attempts=500_001))
        self.refused(s_cfg(), lambda c: c["limits"].update(max_body_bytes=(1 << 30) + 1))
        self.refused(s_cfg(), lambda c: c["limits"].update(max_live=127_201), "2 x L0")
        self.refused(s_cfg(), lambda c: c["limits"].update(rate_per_s=21))
        self.refused(s_cfg(), lambda c: c["limits"].update(run_seconds=15 * 3600 + 1))
        self.refused(m_cfg(), lambda c: c["limits"].update(max_attempts=70_001))
        self.refused(m_cfg(), lambda c: c["limits"].update(max_body_bytes=(256 << 20) + 1))
        self.refused(m_cfg(), lambda c: c["limits"].update(max_live=20_001))
        self.refused(m_cfg(), lambda c: c["limits"].update(run_seconds=4 * 3600 + 1))
        self.refused(m_cfg(), lambda c: c["limits"].update(max_attempts=float("nan")))
        # Tighter is allowed.
        cfg = s_cfg()
        cfg["limits"].update(max_live=100_000, max_attempts=400_000)
        driver.validate(cfg)

    def test_stage_maxima_and_the_run_time(self):
        cfg = driver.validate(s_cfg())
        self.assertEqual([st["max_s"] for st in driver.stages(cfg)], [1800, 1800, 9000, 12000, 9000, 6000, 14400])
        self.assertEqual(driver.run_max_s(cfg), 15 * 3600)
        self.assertEqual(driver.run_max_s(driver.validate(m_cfg())), 4 * 3600)
        self.refused(s_cfg(), lambda c: c["stage_max_s"].update({"7": 14401}))
        self.refused(s_cfg(), lambda c: c["stage_max_s"].update({"8": 1}))
        cfg = s_cfg()
        cfg["stage_max_s"] = {"3": 3600}  # only down
        self.assertEqual(driver.stages(driver.validate(cfg))[2]["max_s"], 3600)

    def test_shard_bytes_stated_in_the_configuration(self):
        self.refused(m_cfg(), lambda c: c["judgement"].pop("shard_bytes_per_object"), "shard_bytes")
        self.refused(m_cfg(), lambda c: c["judgement"].update(shard_bytes_per_object=3072))
        self.refused(m_cfg(), lambda c: c["judgement"].update(shard_bytes_per_object=393_216))
        self.refused(m_cfg(), lambda c: c["judgement"].update(c3b_ack_fraction=0.9))

    def test_test_directory_cap(self):
        self.refused(m_cfg(), lambda c: c["stop_rules"].update(fdb_dir_cap_bytes=(6 << 30) + 1))
        self.refused(m_cfg(), lambda c: c["stop_rules"].pop("fdb_dir_cap_bytes"))
        self.refused(m_cfg(), lambda c: c["stop_rules"].update(max_test_dir_bytes=(12 << 30) + 1))
        cfg = m_cfg()
        cfg["stop_rules"].update(fdb_dir_cap_bytes=2 << 30, max_test_dir_bytes=8 << 30)
        driver.validate(cfg)
        cfg["stop_rules"]["max_test_dir_bytes"] = (8 << 30) + 1
        with self.assertRaises(driver.ConfigError):
            driver.validate(cfg)

    def test_smoke_shares_at_the_object_size(self):
        cfg = driver.validate(s_cfg())
        a = driver.allocation(cfg)
        self.assertEqual(a["main"]["max_attempts"], 500_000 - 1_020)
        self.assertEqual(a["main"]["max_body_bytes"], (1 << 30) - 1_020 * 1024)
        self.assertEqual(a["smoke-hb"]["max_body_bytes"], 400 * 1024)
        m = driver.allocation(driver.validate(m_cfg()))
        self.assertEqual(m["main"]["max_body_bytes"], (256 << 20) - 1_020 * 1024)
        # 0.2.0 unchanged.
        with open(td.EXAMPLE) as f:
            old = driver.validate(json.load(f))
        self.assertEqual(driver.allocation(old)["main"]["max_attempts"], 70_000 - 1_020)


class HostTools(unittest.TestCase):
    """The host-side tools take the campaign's ceilings, never more."""

    def test_load_limits_against_the_campaign(self):
        from r110 import load
        with self.assertRaises(SystemExit):
            load.main(["run", "--run-dir", "/nonexistent", "--endpoint", "http://x:1",
                       "--limits", json.dumps({"max_attempts": 500_000})])
        with self.assertRaises(SystemExit):
            load.main(["run", "--run-dir", "/nonexistent", "--endpoint", "http://x:1", "--campaign", "r110-c3-m",
                       "--limits", json.dumps({"max_attempts": 70_001})])
        with mock.patch.object(load, "run", lambda args: json.loads(args.limits)) as _:
            try:
                got = load.main(["run", "--run-dir", "/x", "--endpoint", "http://x:1", "--campaign", "r110-c3-s",
                                 "--limits", json.dumps({"max_attempts": 500_000})])
            except SystemExit:
                got = "refused"
        self.assertEqual(got, dict(budget.CEILINGS["r110-c3-s"], max_attempts=500_000))

    def test_guard_and_sentinel_run_time_by_campaign(self):
        from r110 import guard
        base = ["--run-dir", "/x", "--heartbeat", "/x/h", "--data-dir", "/x", "--min-free-gib", "10",
                "--min-free-pct", "20"]
        with mock.patch.object(guard.Guard, "__init__", lambda *a, **k: None), \
                mock.patch.object(guard.Guard, "run", lambda self, cmd: 0):
            with self.assertRaises(SystemExit):
                guard.main(["run", *base, "--max-seconds", str(15 * 3600), "--", "true"])
            try:
                rc = guard.main(["run", *base, "--campaign", "r110-c3-s", "--max-seconds", str(15 * 3600 + 600), "--",
                                 "true"])
            except SystemExit:
                rc = "refused"
            self.assertEqual(rc, 0)
            with self.assertRaises(SystemExit):
                guard.main(["run", *base, "--campaign", "r110-c3-m", "--max-seconds", str(15 * 3600), "--", "true"])
        sent = ["sentinel", *base, "--services", "/x/s", "--heartbeat-id", "r", "--alarms", "/x/a", "--stop-file",
                "/x/stop"]
        with mock.patch.object(guard.Sentinel, "__init__", lambda *a, **k: None), \
                mock.patch.object(guard.Sentinel, "run", lambda self: 0):
            try:
                rc = guard.main(sent + ["--campaign", "r110-c3-s", "--max-seconds", str(15 * 3600 + 3600)])
            except SystemExit:
                rc = "refused"
            self.assertEqual(rc, 0)
            with self.assertRaises(SystemExit):
                guard.main(sent + ["--max-seconds", str(15 * 3600)])

    def test_the_cluster_uses_the_pinned_layout_and_the_campaigns_limits(self):
        cfg = driver.validate(s_cfg())
        cfg["fdb_memory"] = "3GiB"
        cmds = []

        def runner(target, command, stdin=None, timeout=120):
            cmds.append(command)
            return 0, "", ""

        c = remote.SshCluster(cfg, runner=runner)
        with mock.patch.object(c, "start", lambda name, command: cmds.append(" ".join(map(str, command)))):
            c.cluster_services()
            c.start_load()
            c.start_sentinel()
        text = "\n".join(cmds)
        self.assertIn("--k 2 --m 1 --chunk-bytes 1048576 --small-threshold 0", text)
        self.assertIn("--small-threshold 0 --failure-domain node", text)
        self.assertIn("--campaign r110-c3-s", text)
        self.assertIn('"max_attempts": 498980', text)
        self.assertIn(f"--max-seconds {15 * 3600 + 3600}", text)
        # A 0.2.0 configuration's commands carry no campaign.
        with open(td.EXAMPLE) as f:
            old = driver.validate(json.load(f))
        old["fdb_memory"] = "3GiB"
        cmds.clear()
        c = remote.SshCluster(old, runner=runner)
        with mock.patch.object(c, "start", lambda name, command: cmds.append(" ".join(map(str, command)))):
            c.start_load()
        self.assertNotIn("--campaign", "\n".join(cmds))


class Ledger(unittest.TestCase):
    """§7: one attempt ledger for M and S at the configuration's path, at
    most four runs, each approval anchored to its head."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = os.path.join(self.tmp.name, "evidence")
        os.makedirs(self.root)
        self.path = os.path.join(self.tmp.name, "ledger", "attempts.jsonl")
        os.makedirs(os.path.dirname(self.path))
        self.tools = evidence.tools_sha256()["tree"]
        c3.init(self.path, "2027-01-01T00:00:00+00:00")

    def tearDown(self):
        self.tmp.cleanup()

    def cfg(self, lb, day=1):
        rid = f"r110-c3-{lb}-2027010{day}T000000Z"
        cfg = m_cfg(rid) if lb[0] == "m" else s_cfg(rid)
        cfg["attempt_ledger"] = self.path
        cfg["evidence_root"] = self.root
        if lb in c3.REVISION["slots"]:
            # CAP2 and S1 only under the revision (§15 "after CAP1:
            # corrected rules").
            cfg["campaign_revision"] = copy.deepcopy(c3.REVISION)
        return driver.validate(cfg)

    def head(self):
        return c3.anchor(c3.read(self.path)[1])

    def slot(self, cfg):
        rs = c3.runs(c3.read(self.path)[0])
        return rs[cfg["run_id"]]["slot"] if cfg["run_id"] in rs else len(rs) + 1

    def approval(self, cfg, **extra):
        a = {"campaign": c3.CAMPAIGN, "campaign_run": c3.label(cfg["run_id"]), **binary_approval(cfg),
             "tools_sha256": self.tools, "plan_commit": PLAN_COMMIT,
             "shard_bytes_per_object": 1536, "ledger_anchor": self.head(), "campaign_slot": min(4, self.slot(cfg))}
        if "campaign_revision" in cfg:
            a.update(campaign_revision=copy.deepcopy(c3.REVISION),
                     campaign_slot=c3.REVISION["slots"][c3.label(cfg["run_id"])])
        a.update(extra)
        return a

    def gate_extra(self, cfg, **change):
        """S1's approval fields (§15 "CAP1"): a record of the gate after M and
        CAP1 as ``gate.py`` writes it, met, naming the ledger's runs."""
        entries = c3.read(self.path)[0]
        by = {r["label"]: k for k, r in c3.runs(entries).items()}
        last = {e["run_id"]: e for e in entries if e["event"] == "verdict"}
        m, cap1 = by.get("m2") or by.get("m1"), by.get("cap2")
        ident = os.path.join(self.tmp.name, "capacity-identity.json")
        with open(ident, "w") as f:
            json.dump({"kind": "r110-c3 capacity identity", "record": "r", "runs": {}}, f)
        rec = {"rows": [{"n": n, "result": "PASS"} for n in [str(i) for i in range(1, 16)] + ["B1", "B2", "B3",
                                                                                           "CAP"]],
               "verdict": "MET", "s1_run_id": cfg["run_id"], "s1_config_sha256": "c" * 64, "cap_run_id": cap1,
               "cap_result_sha256": last.get(cap1, {}).get("result_sha256"), "m_run_id": m,
               "m_result_sha256": last.get(m, {}).get("result_sha256"),
               "capacity_identity": {"path": ident, "sha256": hashlib.sha256(Path(ident).read_bytes()).hexdigest()}}
        rec.update(change)
        raw = json.dumps(rec).encode()
        p = os.path.join(self.tmp.name, f"gate-{hashlib.sha256(raw).hexdigest()}.json")
        with open(p, "wb") as f:
            f.write(raw)
        return {"cap_result_sha256": last.get(cap1, {}).get("result_sha256") or ZERO, "gate_record": p,
                "gate_record_sha256": hashlib.sha256(raw).hexdigest(), "config_sha256": "c" * 64}

    def claim(self, cfg, command="run", tools=None, root=None, **extra):
        if c3.kind(cfg["run_id"]) == c3.CAP:
            # CAP1's approval is its own (§15 "CAP1").
            extra = dict({"kind": c3.CAP, "judged": False}, **extra)
        if c3.label(cfg["run_id"]) == "s1" and "gate_record" not in extra:
            extra = dict(self.gate_extra(cfg), **extra)
        a = self.approval(cfg, **dict({"tools_sha256": tools or self.tools}, **extra))
        lb = c3.label(cfg["run_id"])
        if lb in c3.PREVIOUS and "rerun" not in extra:
            prev = c3.runs(c3.read(self.path)[0])
            pid = next((k for k, v in prev.items() if v["label"] == c3.PREVIOUS[lb]),
                       f"r110-c3-{c3.PREVIOUS[lb]}-20270101T000000Z")
            a["rerun"] = self.record(pid)
        c3.check_approval(a, cfg, tools or self.tools)
        # The gate computed again at the claim (check_gate): here, from the
        # record these tests write (test_gate recomputes it from evidence).
        rec = None
        try:
            with open(a.get("gate_record") or "", "rb") as f:
                rec = json.loads(f.read())
        except (OSError, ValueError):
            pass
        with mock.patch.object(gate, "evaluate_cfg", lambda *x, **k: rec if isinstance(rec, dict) else {}):
            return c3.claim(cfg, command, a, tools or self.tools, ZERO, "2027-01-01T00:00:00+00:00",
                            root or self.root)

    def record(self, rid):
        rr = {"previous_run_id": rid, "cause": "c", "change": "none", "hypothesis": "h"}
        if rid in c3.runs(c3.read(self.path)[0]):
            d = os.path.join(self.root, rid)
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, "rerun-record.json"), "w") as f:
                json.dump(rr, f)
        return rr

    def finish(self, cfg, outcome):
        """The run's evidence and its verdict, as the driver leaves them."""
        d = os.path.join(self.root, cfg["run_id"])
        os.makedirs(d, exist_ok=True)
        common.atomic_write_json(os.path.join(d, "result.json"), {"outcome": outcome})
        c3.record_verdict(cfg, outcome, os.path.join(d, "result.json"))

    def refused(self, cfg, command="run", text=None, **kw):
        with self.assertRaisesRegex(c3.Refused, text or ""):
            self.claim(cfg, command, **kw)

    def test_m_complete_then_cap1_and_no_s1_outside_the_revisions_slots(self):
        m1 = self.cfg("m1")
        self.assertEqual(self.claim(m1, "preflight")["slot"], 1)
        self.assertEqual(self.claim(m1, "preflight")["slot"], 1)  # its preflight again: the same slot
        self.assertEqual(self.claim(m1, "run")["slot"], 1)
        self.refused(self.cfg("s1"), text="Complete M")  # no verdict yet
        self.refused(self.cfg("cap1"), text="Complete M")
        self.finish(m1, c3.COMPLETE)
        self.refused(self.cfg("m2"), text="no second M")
        self.refused(self.cfg("s1"), text="a Complete CAP2")
        cap1 = self.cfg("cap1")
        self.assertEqual(self.claim(cap1, "preflight")["slot"], 2)
        self.refused(self.cfg("s3"), text="no s3")
        self.claim(cap1, "run")
        self.refused(self.cfg("s1"), text="a Complete CAP2")
        self.finish(cap1, c3.COMPLETE)
        # §15 "after CAP1: corrected rules": S1 only after a Complete CAP2 in
        # slot 5, CAP2 only after a CAP1 not Complete in slot 4.
        self.refused(self.cfg("s1"), text="a Complete CAP2")
        self.refused(self.cfg("cap2"), text="not Complete")
        self.refused(self.cfg("s2"), text="no s2: CAP1 took S2's slot")
        self.refused(self.cfg("s3"), text="no s3")
        self.assertEqual(len(c3.runs(c3.read(self.path)[0])), 2)

    def test_m1_incomplete_m2_takes_s3s_slot(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.INCOMPLETE)
        self.refused(self.cfg("s1"), text="Complete M")
        m2 = self.cfg("m2")
        self.assertEqual(self.claim(m2)["slot"], 2)
        self.finish(m2, c3.COMPLETE)
        cap1 = self.cfg("cap1")
        self.assertEqual(self.claim(cap1)["slot"], 3)
        self.finish(cap1, c3.INCOMPLETE)
        self.refused(self.cfg("s1"), text="a Complete CAP2")
        cap2 = self.cfg("cap2")
        self.assertEqual(self.claim(cap2)["slot"], 4)
        self.finish(cap2, c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 5)
        self.finish(s1, judge.INCONCLUSIVE)
        self.refused(self.cfg("s2"), text="runs are used|no s2")
        self.refused(self.cfg("s3"), text="runs are used|no s3")

    def test_m2_after_an_incomplete_m2_leaves_no_s(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.INCOMPLETE)
        m2 = self.cfg("m2")
        self.claim(m2)
        self.finish(m2, c3.INCOMPLETE)
        self.refused(self.cfg("s1"), text="Complete M")
        self.refused(self.cfg("m2", day=2), text="took its slot")

    def test_a_failed_preflight_consumes_the_slot_and_a_new_time_adds_none(self):
        m1 = self.cfg("m1")
        self.claim(m1, "preflight")  # failed: nothing more
        self.refused(self.cfg("m1", day=2), "preflight", text="took its slot")
        self.refused(self.cfg("m1", day=3), "run", text="took its slot")
        # Without a verdict (the preflight failed) M1 is not Complete: M2 is
        # allowed, by giving up S3.
        self.assertEqual(self.claim(self.cfg("m2"))["slot"], 2)

    def test_a_run_is_never_repeated_and_no_preflight_after_it(self):
        m1 = self.cfg("m1")
        self.claim(m1, "run")
        self.refused(m1, "run", text="never repeated")
        self.refused(m1, "preflight", text="never repeated")

    def test_a_new_session_or_a_new_evidence_root_reads_the_same_ledger(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        entries, _ = c3.read(self.path)
        self.assertEqual([e["event"] for e in entries], ["init", "contact", "verdict"])
        self.assertEqual(c3.verdict(entries, m1["run_id"]), c3.COMPLETE)
        # Another evidence root: the slots are the ledger's, not the root's.
        other = os.path.join(self.tmp.name, "evidence-2")
        os.makedirs(other)
        self.refused(self.cfg("m1", day=2), root=other, text="took its slot")
        self.refused(self.cfg("m2"), root=other, text="no second M")

    def test_m1_must_come_first(self):
        self.refused(self.cfg("s1"), text="Complete M")
        self.refused(self.cfg("m2"), text="follows m1")
        self.refused(self.cfg("cap1"), text="Complete M")
        self.refused(self.cfg("s2"), text="no s2")

    def test_a_missing_ledger_refuses_and_init_is_once(self):
        m1 = self.cfg("m1")
        a = self.approval(m1)
        os.remove(self.path)
        with self.assertRaisesRegex(c3.Refused, "no attempt ledger"):
            c3.claim(m1, "preflight", a, self.tools, ZERO, "t", self.root)
        with self.assertRaisesRegex(c3.Refused, "created once"):
            c3.init(self.path, "2027-01-02T00:00:00+00:00")  # its sidecar is still there
        import shutil
        shutil.rmtree(c3.heads_dir(self.path))
        a = c3.init(self.path, "2027-01-02T00:00:00+00:00")
        self.assertEqual(a, self.head())
        with self.assertRaisesRegex(c3.Refused, "created once"):
            c3.init(self.path, "2027-01-02T00:00:00+00:00")
        # The ledger itself is never overwritten, its sidecar gone or not.
        raw = Path(self.path).read_bytes()
        shutil.rmtree(c3.heads_dir(self.path))
        with self.assertRaisesRegex(c3.Refused, "created once"):
            c3.init(self.path, "2027-01-02T00:00:00+00:00")
        self.assertEqual(Path(self.path).read_bytes(), raw)
        self.assertEqual(a, {"seq": 1, "sha256": c3._sha(raw)})
        with self.assertRaisesRegex(c3.Refused, "not a directory"):
            c3.init(os.path.join(self.tmp.name, "nowhere", "x.jsonl"), "t")

    def test_a_re_created_or_truncated_ledger_does_not_match_the_approval(self):
        m1 = self.cfg("m1")
        self.claim(m1, "preflight")
        a = self.approval(m1)  # names the head after m1's preflight
        raw = Path(self.path).read_bytes()
        lines = raw.splitlines(keepends=True)
        # Truncated (its last line removed): its sidecar says so.
        with open(self.path, "wb") as f:
            f.write(b"".join(lines[:-1]))
        with self.assertRaisesRegex(c3.Refused, "sidecar"):
            c3.claim(m1, "run", a, self.tools, ZERO, "t", self.root)
        # A ledger re-created over the old sidecar: refused by init.
        os.remove(self.path)
        with self.assertRaisesRegex(c3.Refused, "created once"):
            c3.init(self.path, "2027-01-01T00:00:00+00:00")
        # Both removed and re-created (the residual of §15: not detectable
        # here): another init line, the approval's anchor is not in it.
        import shutil
        shutil.rmtree(c3.heads_dir(self.path))
        c3.init(self.path, "2027-01-01T00:00:00+00:00")
        with self.assertRaisesRegex(c3.Refused, "anchor"):
            c3.claim(m1, "run", a, self.tools, ZERO, "t", self.root)
        # ... and grown to the anchor's length: its line differs.
        self.claim(m1, "preflight")
        with self.assertRaisesRegex(c3.Refused, "anchor"):
            c3.claim(m1, "run", a, self.tools, ZERO, "t", self.root)

    def test_the_review_probe_truncate_and_claim_again(self):
        """Re-review of #101: M1 approved at init, claimed, its verdict
        recorded, the ledger cut back to its init line, M1 claimed again
        with the same approval and another evidence root: refused."""
        m1 = self.cfg("m1")
        a = self.approval(m1)
        c3.claim(m1, "run", a, self.tools, ZERO, "t", self.root)
        self.finish(m1, c3.INCOMPLETE)
        lines = Path(self.path).read_bytes().splitlines(keepends=True)
        with open(self.path, "wb") as f:
            f.write(lines[0])
        other = os.path.join(self.tmp.name, "evidence-2")
        os.makedirs(other)
        with self.assertRaisesRegex(c3.Refused, "sidecar"):
            c3.claim(m1, "run", a, self.tools, ZERO, "t", other)
        # Some sidecars removed: one of a cut line left still refuses (all of
        # them removed with the lines is the residual of §15).
        import shutil
        keep = os.path.join(self.tmp.name, "keep")
        os.makedirs(keep)
        for n in os.listdir(c3.heads_dir(self.path)):
            if n != "00000001" and n != "00000002":
                shutil.move(os.path.join(c3.heads_dir(self.path), n), keep)
        with self.assertRaises(c3.Refused):
            c3.claim(m1, "run", a, self.tools, ZERO, "t", other)

    def test_an_edited_line_or_a_lost_sidecar_refuses(self):
        m1 = self.cfg("m1")
        self.claim(m1, "preflight")
        side = os.path.join(c3.heads_dir(self.path), "00000002")
        rec = common.read_json(side)
        with open(side, "w") as f:
            json.dump(dict(rec, sha256="1" * 64), f)
        self.refused(m1, "run", text="differs from its sidecar")
        with open(side, "w") as f:
            json.dump(rec, f)
        os.remove(side)
        self.refused(m1, "run", text="sidecar")
        with open(side, "w") as f:
            json.dump(rec, f)
        open(os.path.join(c3.heads_dir(self.path), "00000009"), "w").close()
        self.refused(m1, "run", text="sidecar")

    def test_a_later_contact_after_another_runs_line(self):
        """M1 preflighted (not Complete), M2 claimed: M1's run with an
        approval anchored before M2's line is refused."""
        m1 = self.cfg("m1")
        self.claim(m1, "preflight")
        a = self.approval(m1)
        self.claim(self.cfg("m2"))
        with self.assertRaisesRegex(c3.Refused, "other runs|own last line"):
            c3.claim(m1, "run", a, self.tools, ZERO, "t", self.root)

    def crash_after_the_sidecar(self, cfg, command="preflight"):
        """A claim that ends after its line's sidecar, before the line."""
        real = c3.os.open

        def fail(path, *a, **k):
            if path == self.path and a and a[0] & os.O_APPEND:
                raise OSError("crash")
            return real(path, *a, **k)
        with mock.patch.object(c3.os, "open", fail):
            with self.assertRaisesRegex(OSError, "crash"):
                self.claim(cfg, command)

    def test_an_orphan_sidecar_wedges_and_its_repair_clears_it(self):
        m1 = self.cfg("m1")
        self.claim(m1, "preflight")
        before = Path(self.path).read_bytes()
        self.crash_after_the_sidecar(m1, "run")
        self.refused(m1, "run", text="sidecar")  # wedged, fail closed
        rec = c3.repair_orphan_sidecar(m1)
        self.assertEqual(rec["removed"], "00000003")
        self.assertEqual(rec["ledger_head"], self.head())
        self.assertEqual(Path(self.path).read_bytes(), before)  # no line changed
        # The failed claim spent nothing: the run is claimed as before.
        self.assertEqual(self.claim(m1, "run")["slot"], 1)
        with self.assertRaisesRegex(c3.Refused, "no repair"):
            c3.repair_orphan_sidecar(m1)  # nothing to repair

    def test_the_repair_refuses_anything_else(self):
        m1 = self.cfg("m1")
        self.claim(m1, "preflight")
        d = c3.heads_dir(self.path)
        two = common.read_json(os.path.join(d, "00000002"))
        cases = (("00000004", dict(two, seq=4, sha256="1" * 64)),  # not the line after the last
                 ("00000003", dict(two, seq=3)),  # a line the ledger holds
                 ("00000003", dict(two, seq=9, sha256="1" * 64)))  # another number inside
        for name, rec in cases:
            with open(os.path.join(d, name), "w") as f:
                json.dump(rec, f)
            with self.assertRaisesRegex(c3.Refused, "no repair"):
                c3.repair_orphan_sidecar(m1)
            os.remove(os.path.join(d, name))
        # Two sidecars beyond the end: no repair, none removed.
        for n in (3, 4):
            with open(os.path.join(d, f"{n:08d}"), "w") as f:
                json.dump(dict(two, seq=n, sha256=str(n) * 64), f)
        with self.assertRaisesRegex(c3.Refused, "no repair"):
            c3.repair_orphan_sidecar(m1)
        self.assertEqual(sorted(os.listdir(d))[-2:], ["00000003", "00000004"])
        for n in (3, 4):
            os.remove(os.path.join(d, f"{n:08d}"))
        # A line whose sidecar differs: no repair, even with a true orphan.
        with open(os.path.join(d, "00000003"), "w") as f:
            json.dump(dict(two, seq=3, sha256="1" * 64), f)
        with open(os.path.join(d, "00000002"), "w") as f:
            json.dump(dict(two, sha256="2" * 64), f)
        with self.assertRaisesRegex(c3.Refused, "no repair"):
            c3.repair_orphan_sidecar(m1)
        self.assertTrue(os.path.exists(os.path.join(d, "00000003")))
        # A torn ledger: no repair.
        with open(os.path.join(d, "00000002"), "w") as f:
            json.dump(two, f)
        with open(self.path, "ab") as f:
            f.write(b'{"torn"')
        with self.assertRaisesRegex(c3.Refused, "torn"):
            c3.repair_orphan_sidecar(m1)

    def test_the_approvals_slot(self):
        m1 = self.cfg("m1")
        with self.assertRaisesRegex(c3.Refused, "campaign_slot"):
            self.claim(m1, "preflight", campaign_slot=2)
        self.assertEqual(self.claim(m1, "preflight")["slot"], 1)

    def test_an_anchor_followed_by_another_runs_lines_is_stale(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        a = self.approval(self.cfg("cap1"), kind="cap", judged=False)  # approved before m1's verdict
        self.finish(m1, c3.COMPLETE)
        with self.assertRaisesRegex(c3.Refused, "not the approval's anchor"):
            c3.claim(self.cfg("cap1"), "run", a, self.tools, ZERO, "t", self.root)
        for bad in (None, {"seq": 0, "sha256": ZERO}, {"seq": 2, "sha256": "1" * 64}, {"seq": 99, "sha256": ZERO},
                    {"seq": True, "sha256": ZERO}):
            with self.assertRaises(c3.Refused):
                c3.claim(self.cfg("cap1"), "run", dict(a, ledger_anchor=bad), self.tools, ZERO, "t", self.root)

    def test_a_broken_or_torn_ledger_refuses_everything(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        raw = Path(self.path).read_bytes()
        with open(self.path, "wb") as f:
            f.write(raw[:-1])  # torn
        self.refused(self.cfg("m2"), text="torn")
        lines = raw.splitlines(keepends=True)
        e = json.loads(lines[1])
        e["slot"] = 0
        with open(self.path, "wb") as f:
            f.write(lines[0] + (json.dumps(e) + "\n").encode() + json.dumps(
                {"event": "contact", "run_id": "r110-c3-m2-20270101T000000Z", "seq": 3, "prev": ZERO}).encode() + b"\n")
        self.refused(self.cfg("m2", day=2), text="chain")
        with open(self.path, "wb") as f:
            f.write(b"not json\n")
        self.refused(self.cfg("m2"), text="parse")
        with open(self.path, "wb") as f:
            f.write(lines[1])  # no init line
        self.refused(self.cfg("m2"), text="chain|init")

    def test_evidence_without_its_ledger_line_refuses_everything(self):
        os.makedirs(os.path.join(self.root, "r110-c3-m1-20270101T000000Z"))
        self.refused(self.cfg("m1", day=2), text="not in the attempt ledger")
        os.rmdir(os.path.join(self.root, "r110-c3-m1-20270101T000000Z"))
        open(os.path.join(self.root, "r110-c3-m1-20270101T000000Z.preflight.json"), "w").close()
        self.refused(self.cfg("m1", day=2), text="not in the attempt ledger")

    def test_a_changed_result_is_not_complete(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        p = os.path.join(self.root, m1["run_id"], "result.json")
        common.atomic_write_json(p, {"outcome": c3.COMPLETE, "edited": True})
        self.refused(self.cfg("s1"), text="Complete M")
        os.remove(p)
        self.refused(self.cfg("s1"), text="Complete M")

    def test_a_verdict_is_only_for_a_run_in_the_ledger(self):
        m1 = self.cfg("m1")
        d = os.path.join(self.root, "x")
        os.makedirs(d)
        common.atomic_write_json(os.path.join(d, "result.json"), {"outcome": c3.COMPLETE})
        with self.assertRaises(c3.Refused):
            c3.record_verdict(m1, c3.COMPLETE, os.path.join(d, "result.json"))

    def cap1_done(self, outcome):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        cap1 = self.cfg("cap1")
        self.claim(cap1)
        if outcome is not None:
            self.finish(cap1, outcome)
        return cap1

    def cap2_done(self, outcome):
        """The campaign's own path to CAP2 (§15 "after CAP1: corrected
        rules"): M1 Incomplete, M2 Complete, CAP1 Incomplete, CAP2 claimed
        (and its verdict, unless None)."""
        for lb, out in (("m1", c3.INCOMPLETE), ("m2", c3.COMPLETE), ("cap1", c3.INCOMPLETE)):
            cfg = self.cfg(lb)
            self.claim(cfg)
            self.finish(cfg, out)
        cap2 = self.cfg("cap2")
        self.assertEqual(self.claim(cap2)["slot"], 4)
        if outcome is not None:
            self.finish(cap2, outcome)
        return cap2

    def test_s1_ends_the_s_runs_whatever_its_outcome(self):
        self.cap2_done(c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 5)
        self.finish(s1, judge.PASSED)
        self.refused(self.cfg("s2"), text="no s2|runs are used")
        self.refused(self.cfg("m2", day=2), text="took its slot")
        self.refused(self.cfg("cap2", day=2), text="took its slot")

    def test_s1_only_after_a_complete_cap2(self):
        cap2 = self.cap2_done(None)  # the driver ended before its verdict
        self.refused(self.cfg("s1"), text="a Complete CAP2")
        # Closed with no result: Incomplete (never Complete), and S1 is not
        # run on an Incomplete CAP2.
        rec = c3.close(cap2)
        self.assertEqual((rec["outcome"], rec["result_sha256"]), (c3.INCOMPLETE, None))
        with self.assertRaisesRegex(c3.Refused, "recorded already"):
            c3.close(cap2)
        self.refused(self.cfg("s1"), text="a Complete CAP2")
        for outcome in (c3.INCOMPLETE, c3.NOT_RUN):
            with self.subTest(outcome=outcome):
                self.tearDown()
                self.setUp()
                self.cap2_done(outcome)
                self.refused(self.cfg("s1"), text="a Complete CAP2")
        # Complete, then its result.json changed: no longer Complete.
        self.tearDown()
        self.setUp()
        cap2 = self.cap2_done(c3.COMPLETE)
        common.atomic_write_json(os.path.join(self.root, cap2["run_id"], "result.json"),
                                 {"outcome": c3.COMPLETE, "edited": True})
        self.refused(self.cfg("s1"), text="a Complete CAP2")

    def test_close_never_takes_a_result_the_driver_did_not_record(self):
        cap2 = self.cap2_done(None)
        d = os.path.join(self.root, cap2["run_id"])
        os.makedirs(d, exist_ok=True)
        for outcome in (c3.COMPLETE, c3.INCOMPLETE):
            common.atomic_write_json(os.path.join(d, "result.json"), {"outcome": outcome})
            with self.assertRaisesRegex(c3.Refused, "not trusted"):
                c3.close(cap2)
        # The campaign holds (fail closed) until a §15 repair.
        self.refused(self.cfg("s1"), text="a Complete CAP2")

    def test_a_closed_run_whose_result_appears_is_not_known(self):
        cap2 = self.cap2_done(None)
        c3.close(cap2)
        d = os.path.join(self.root, cap2["run_id"])
        os.makedirs(d, exist_ok=True)
        common.atomic_write_json(os.path.join(d, "result.json"), {"outcome": c3.COMPLETE})
        self.refused(self.cfg("s1"), text="a Complete CAP2")
        # Not known, never the closed outcome (check_slot only compares it
        # with Complete, so the slot decision alone would not tell).
        self.assertIsNone(c3.verdict(c3.read(self.path)[0], cap2["run_id"]))

    def test_no_m_after_an_s(self):
        """m1 Complete, CAP1 and an S1 of the earlier rule (a ledger written
        before the revision), then m1's result changed (not Complete any
        more): no M after an S all the same."""
        self.cap1_done(c3.COMPLETE)
        m1 = self.cfg("m1")
        os.remove(os.path.join(self.root, m1["run_id"], "result.json"))
        entries = c3.read(self.path)[0] + [{"event": "contact", "run_id": "r110-c3-s1-20270101T000000Z",
                                            "command": "preflight", "evidence_dir": None}]
        with self.assertRaisesRegex(c3.Refused, "no M after an S"):
            c3.check_slot(entries, "r110-c3-m2-20270101T000000Z", "run")

    def test_pinned_tools_and_archive_across_runs(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        other = "f" * 64
        self.refused(self.cfg("cap1"), tools=other, text="another tools")
        self.assertEqual(self.claim(self.cfg("cap1"), tools=other,
                                    pin_changes=[{"item": "tools", "from": self.tools,
                                                  "record": "§15 2027-01-02: tools changed"}])["slot"], 2)

    def test_reruns_need_the_previous_runs_record(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.INCOMPLETE)
        rr = {"previous_run_id": m1["run_id"], "cause": "c", "change": "none", "hypothesis": "h"}
        self.refused(self.cfg("m2"), rerun=rr, text="rerun record")  # not in m1's evidence
        with open(os.path.join(self.root, m1["run_id"], "rerun-record.json"), "w") as f:
            json.dump(dict(rr, cause="other"), f)
        self.refused(self.cfg("m2"), rerun=rr, text="differs")
        with open(os.path.join(self.root, m1["run_id"], "rerun-record.json"), "w") as f:
            json.dump(rr, f)
        with self.assertRaises(c3.Refused):
            self.claim(self.cfg("m2"), rerun=dict(rr, previous_run_id="r110-c3-s1-20270101T000000Z"))
        with self.assertRaises(c3.Refused):
            self.claim(self.cfg("m2"), rerun=dict(rr, hypothesis=" "))
        self.assertEqual(self.claim(self.cfg("m2"), rerun=rr)["slot"], 2)

    def test_the_contact_is_durable_and_locked_before_it_returns(self):
        """The line is synced (file and directory) under the ledger's
        exclusive lock before claim returns (the caller then contacts a
        host)."""
        calls = []
        real_fsync, real_dir, real_flock = os.fsync, common.fsync_dir, c3.fcntl.flock
        with mock.patch.object(c3.os, "fsync", lambda fd: calls.append("fsync") or real_fsync(fd)), \
                mock.patch.object(c3.common, "fsync_dir", lambda d: calls.append("fsync_dir") or real_dir(d)), \
                mock.patch.object(c3.fcntl, "flock",
                                  lambda fd, op: calls.append(("flock", op)) or real_flock(fd, op)):
            self.claim(self.cfg("m1"), "preflight")
        # The sidecar (file, directory), then the line (file, directory);
        # fsync_dir syncs with an fsync of its own.
        self.assertEqual(calls, [("flock", c3.fcntl.LOCK_EX), "fsync", "fsync_dir", "fsync", "fsync", "fsync_dir",
                                 "fsync"])

    def test_the_approvals_fields(self):
        cfg = self.cfg("m1")
        c3.check_approval(self.approval(cfg), cfg, self.tools)
        for change, text in (({"campaign": "0.2.0"}, "not for run"), ({"campaign_run": "m2"}, "not for run"),
                             ({"campaign_run": 1}, "not for run"), ({"archive_sha256": "1" * 64}, "archive"),
                             ({"candidate": "interim"}, "candidate"), ({"binary": None}, "binary"), ({"tools_sha256": "1" * 64}, "tools_sha256"),
                             ({"tools_sha256": None}, "tools_sha256"), ({"plan_commit": "x"}, "plan_commit"),
                             ({"shard_bytes_per_object": 3072}, "shard"), ({"ledger_anchor": None}, "ledger_anchor"),
                             ({"ledger_anchor": {"seq": 1}}, "ledger_anchor"),
                             ({"campaign_slot": None}, "campaign_slot"), ({"campaign_slot": 0}, "campaign_slot"),
                             ({"campaign_slot": "1"}, "campaign_slot"), ({"campaign_slot": 5}, "campaign_slot"),
                             ({"pin_changes": [{"item": "compiler", "from": ZERO, "record": "r"}]}, "pin_changes")):
            with self.assertRaisesRegex(c3.Refused, text):
                c3.check_approval(self.approval(cfg, **change), cfg, self.tools)


class Driver(td.Base):
    """The driver's commands for the third campaign (no host contacted)."""

    def setUp(self):
        super().setUp()
        self.cfg = m_cfg()
        self.cfg["local_dir"] = os.path.join(self.dir, "operator")
        self.cfg["fdb_memory"] = "3GiB"
        self.root = os.path.join(self.dir, "evidence")
        os.makedirs(self.root)
        os.makedirs(os.path.join(self.dir, "ledger"))
        self.cfg["attempt_ledger"] = os.path.join(self.dir, "ledger", "attempts.jsonl")
        self.cfg["evidence_root"] = self.root
        self.tools = evidence.tools_sha256()["tree"]

    def init(self):
        # Not under NoContact: init makes the ledger's sidecar directory.
        p, _ = self.write(self.cfg)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(driver.main(["init-ledger", p], now=td.NOW), 0)

    def approval(self, sha, scope=("run",), **extra):
        a = {"campaign": c3.CAMPAIGN, "campaign_run": "m1", **binary_approval(self.cfg), "archive_sha256": None,
             "tools_sha256": self.tools, "plan_commit": PLAN_COMMIT, "shard_bytes_per_object": 1536,
             "ledger_anchor": c3.anchor(c3.read(self.cfg["attempt_ledger"])[1]), "campaign_slot": 1}
        a.update(extra)
        return super().approval(sha, scope, **a)

    def test_the_repair_command(self):
        self.init()
        p, _ = self.write(self.cfg)
        d = c3.heads_dir(self.cfg["attempt_ledger"])
        with open(os.path.join(d, "00000002"), "w") as f:
            json.dump({"seq": 2, "sha256": "1" * 64}, f)
        out = io.StringIO()
        with td.NoContact(), contextlib.redirect_stdout(out):
            self.assertEqual(driver.main(["repair-orphan-sidecar", p], now=td.NOW), 0)
        self.assertEqual(json.loads(out.getvalue())["removed"], "00000002")
        with td.NoContact(), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(driver.main(["repair-orphan-sidecar", p], now=td.NOW), 2)

    def test_the_evidence_root_is_the_configurations(self):
        self.init()
        p, sha = self.write(self.cfg)
        other = os.path.join(self.dir, "evidence-2")
        made = []
        with td.NoContact(), contextlib.redirect_stderr(io.StringIO()):
            try:
                rc = driver.main(["preflight", p, "--execute", "--approval", self.approval(sha, ("preflight",)),
                                  "--evidence", other], now=td.NOW, cluster_factory=lambda c: made.append(c))
            except Exception as e:  # noqa: BLE001 - a run that went on is the failure asserted below
                rc = f"went on: {e!r}"
        self.assertEqual((rc, made), (2, []))
        self.assertEqual([e["event"] for e in c3.read(self.cfg["attempt_ledger"])[0]], ["init"])

    def invoke(self, argv, factory=None):
        made = []

        def f(cfg):
            c = (factory or td.FakeCluster)(cfg)
            made.append(c)
            return c
        with td.NoContact():
            rc = driver.main(argv + ["--evidence", self.root], now=td.NOW, cluster_factory=f)
        return rc, made

    def test_no_ledger_no_contact_and_init_once(self):
        p, sha = self.write(self.cfg)
        a = os.path.join(self.dir, "a.json")
        with open(a, "w") as f:
            json.dump({"config_sha256": sha}, f)
        self.assertEqual(self.invoke(["preflight", p, "--execute", "--approval", a]), (2, []))
        self.init()
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(driver.main(["init-ledger", p], now=td.NOW), 2)  # never twice

    def test_the_preflight_takes_the_slot_before_its_first_contact(self):
        self.init()
        p, sha = self.write(self.cfg)
        seen = []
        path = self.cfg["attempt_ledger"]

        class Cluster(td.FakeCluster):
            def preflight(self):
                # The contact is in the ledger before any host is asked.
                seen.append([e["event"] for e in c3.read(path)[0]])
                return {"space": {"ok": False}}

        rc, made = self.invoke(["preflight", p, "--execute", "--approval", self.approval(sha, ("preflight",))],
                               Cluster)
        self.assertEqual((rc, seen), (0, [["init", "contact"]]))
        self.assertEqual(made[0].tools_pin["tree"], self.tools)
        # A second M1 with a new time: refused, nothing contacted.
        cfg = copy.deepcopy(self.cfg)
        cfg["run_id"] = "r110-c3-m1-20270101T010000Z"
        p, sha = self.write(cfg, "run2.json")
        self.assertEqual(self.invoke(["preflight", p, "--execute", "--approval", self.approval(sha, ("preflight",))]),
                         (2, []))

    def test_a_refused_approval_takes_no_slot(self):
        self.init()
        p, sha = self.write(self.cfg)
        for bad in ({"tools_sha256": "1" * 64}, {"candidate": "interim"}, {"ledger_anchor": None}):
            self.assertEqual(self.invoke(["preflight", p, "--execute",
                                          "--approval", self.approval(sha, ("preflight",), **bad)]), (2, []))
        self.assertEqual([e["event"] for e in c3.read(self.cfg["attempt_ledger"])[0]], ["init"])

    def test_check_prints_the_tools_sha256(self):
        p, _ = self.write(self.cfg)
        out = io.StringIO()
        with td.NoContact(), contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(driver.main(["check", p]), 0)
        self.assertEqual(json.loads(out.getvalue())["tools_sha256"], self.tools)

    def test_collect_only_for_a_run_the_ledger_knows(self):
        self.init()
        p, sha = self.write(self.cfg)
        self.assertEqual(self.invoke(["collect", p, "--execute", "--approval", self.approval(sha, ("collect",))]),
                         (2, []))

    def test_a_run_records_its_verdict(self):
        self.init()
        p, sha = self.write(self.cfg)
        rec = {"run_id": self.cfg["run_id"], "checks": {f"host {h}": {"boot_id": "b"} for h in self.cfg["hosts"]}}
        with open(driver.preflight_record_path(self.root, self.cfg), "w") as f:
            json.dump(rec, f)
        # The preflight record is evidence of a contact: the ledger must know it.
        self.assertEqual(self.invoke(["run", p, "--execute", "--approval", self.approval(sha)]), (2, []))
        os.remove(driver.preflight_record_path(self.root, self.cfg))
        self.assertEqual(self.invoke(["preflight", p, "--execute", "--approval",
                                      self.approval(sha, ("preflight",))])[0], 0)
        with open(driver.preflight_record_path(self.root, self.cfg), "w") as f:
            json.dump(rec, f)

        class Stub:
            def __init__(self, cfg, cluster, ev, collect=None):
                self.ev = ev

            def execute(self):
                res = {"outcome": c3.COMPLETE}
                self.ev.save("result.json", res)
                return res

        with mock.patch.object(driver, "Run", Stub):
            # Not under NoContact: the run's evidence directory is made.
            self.assertEqual(driver.main(["run", p, "--execute", "--approval", self.approval(sha), "--evidence",
                                          self.root], now=td.NOW, cluster_factory=td.FakeCluster), 0)
        entries, shas = c3.read(self.cfg["attempt_ledger"])
        self.assertEqual([e["event"] for e in entries], ["init", "contact", "contact", "verdict"])
        # The head the run's own claim wrote, kept with its evidence.
        head = os.path.join(self.root, self.cfg["run_id"], "ledger-head.json")
        self.assertTrue(os.path.exists(head), "the run's evidence holds no ledger head")
        self.assertEqual(common.read_json(head), {"seq": 3, "sha256": shas[2]})
        self.assertEqual(c3.verdict(entries, self.cfg["run_id"]), c3.COMPLETE)


class ToolsCopy(unittest.TestCase):
    """T6: the files copied are the approved tree's, read back on the host."""

    def cluster(self, there=None):
        cfg = driver.validate(m_cfg())
        cmds = []
        tools = evidence.tools_sha256()

        def runner(target, command, stdin=None, timeout=120):
            cmds.append(command)
            if command.startswith("cd ") and "sha256sum" in command:
                got = dict(tools["files"], **(there or {}))
                return 0, "".join(f"{got[f]}  {f}\n" for f in remote.TOOLS_FILES), ""
            return 0, "", ""

        c = remote.SshCluster(cfg, runner=runner)
        c.tools_pin = tools
        return c, cmds, tools

    def test_verified_against_the_pin_and_on_the_host(self):
        c, cmds, tools = self.cluster()
        c.copy_tools()
        self.assertTrue(c.tools_transferred["verified"])
        self.assertEqual(c.tools_transferred["tree"], tools["tree"])
        self.assertEqual(set(c.tools_transferred["on_host"]), set(remote.TOOLS_FILES))

    def test_a_file_changed_since_the_approval_is_not_sent(self):
        c, cmds, tools = self.cluster()
        c.tools_pin = dict(tools, files=dict(tools["files"], **{"load.py": "1" * 64}))
        with self.assertRaisesRegex(remote.RemoteError, "load.py"):
            c.copy_tools()
        self.assertFalse(any("/r110/load.py" in x for x in cmds))
        self.assertFalse(c.tools_transferred["verified"])

    def test_a_file_differing_on_the_host_fails(self):
        c, cmds, tools = self.cluster(there={"guard.py": "2" * 64})
        with self.assertRaisesRegex(remote.RemoteError, "differ"):
            c.copy_tools()
        self.assertFalse(c.tools_transferred["verified"])

    def test_the_tree_is_every_tool_file(self):
        t = evidence.tools_sha256()
        here = os.path.dirname(os.path.abspath(evidence.__file__))
        self.assertEqual(sorted(t["files"]), sorted(n for n in os.listdir(here) if n.endswith(".py")))
        self.assertTrue(set(remote.TOOLS_FILES) <= set(t["files"]))
        tree = hashlib.sha256("".join(f"{s}  {n}\n" for n, s in sorted(t["files"].items())).encode()).hexdigest()
        self.assertEqual(t["tree"], tree)


class ChurnKeys(tl_.Base):
    """M's churn writes again given keys, in order (no new object)."""

    churn = tl_.ChurnEnd.churn

    def test_the_given_keys_in_order(self):
        keys = [f"b{i:05d}" for i in range(10)]
        ld, out = self.churn(fakes.ok, {"max_live": 100}, seconds=10, rate=1, keys=keys, min_live=0)
        self.assertEqual(out["end_reason"], "schedule-done")
        from r110 import ledger as ledger_mod
        recs, _ = ledger_mod.read(ld.ledger.path)
        self.assertEqual([r["key"] for r in recs if r.get("type") == "intent" and r["op"] == "PUT"], keys)

    def test_never_past_its_keys(self):
        with self.assertRaisesRegex(ValueError, "keys are used"):
            self.churn(fakes.ok, {"max_live": 100}, seconds=10, rate=1, keys=["a", "b"], min_live=0)


class UnwindowedS(unittest.TestCase):
    """An S timeline of the third campaign without T8's windows is never
    Passed (the review of #101)."""

    def test_never_passed_without_the_windows(self):
        ok = lambda name: (lambda *a, **k: judge.verdict(name, judge.PASSED))  # noqa: E731
        names = {"c1a": "C1a", "c1b": "C1b", "c2": "C2", "c3a": "C3a", "c3b": "C3b", "c4": "C4"}
        with contextlib.ExitStack() as st:
            for f, n in names.items():
                st.enter_context(mock.patch.object(judge, f, ok(n)))
            st.enter_context(mock.patch.object(judge, "c5", lambda tl: judge.verdict("C5", judge.PASSED)))
            tl = {"campaign": c3.CAMPAIGN, "kind": "s"}
            self.assertEqual(judge.judge([], [], tl)["outcome"], judge.INCONCLUSIVE)
            tl["churn_windows_required"] = True
            self.assertEqual(judge.judge([], [], tl)["outcome"], judge.PASSED)
            self.assertEqual(judge.judge([], [], {"campaign": "0.2.0"})["outcome"], judge.PASSED)


class MFake(td.FakeCluster):
    """An M run's cluster: every target the measurements need, sampled each
    poll; a ledger made from the steps."""

    def __init__(self, cfg, clock=None, drop=(), drop_from=None):
        super().__init__(cfg, clock)
        self.drop = set(drop)
        # Targets dropped only once a step of this stage was sent (None:
        # from the start).
        self.drop_from = drop_from
        self.objects = 0
        self.records = []
        self.op = 0
        # Service records written so far, as on a host: every service the
        # cluster starts; the main load's (``load``) once it starts (stage
        # 3, its guard writes it). A process target without its record
        # reads as an error, as the sampler's does.
        self.service_records = {"fdb", "controller", "gateway0", "sampler"} | set(self.nodes())

    def start_load(self, sub=None, **kw):
        if sub is None:
            self.service_records.add("load")

    def ready_targets(self):
        return [t for t in self.targets() if not t.startswith("proc-") or t[len("proc-"):] in self.service_records]

    def targets(self):
        n = self.nodes()
        return (["gateway0", "controller", "host", "fdb-data", "fdb-trace"] + [f"{x}-dir" for x in n]
                + [f"proc-{p}" for p in judge.M_PROCESSES + tuple(n)])

    def sample(self):
        super().sample()
        t = self.clock.wall_ms()
        mk = lambda target, vals: {"target": target, "status": "ok", "ended_wall_ms": t,  # noqa: E731
                                   "started_wall_ms": t,
                                   "values": {k: {"value": v, "unit": "count"} for k, v in vals.items()}}
        # A scrape reads the state of the moment before (``lagging``): the
        # sampler's round runs apart from the writes, as on a host.
        shown = getattr(self, "_shown", self.objects) if getattr(self, "lagging", False) else self.objects
        self._shown = self.objects
        for x in self._samples[-len(self.nodes()):]:
            x["values"].update({k: {"value": 768 * shown, "unit": "bytes"} for k in judge.M1_KEYS})
            # The product's labelled series (the unlabelled name is never
            # exported: the rehearsal's finding).
            x["values"]['arca_node_index_entries{kind="live"}'] = {"value": self.objects, "unit": "count"}
            x["values"]['arca_node_index_entries{kind="dead_tracked"}'] = {"value": 0, "unit": "count"}
        ctl = [x for x in self._samples if x["target"] == "controller"][-1]
        ctl["values"]['arca_controller_pass_last_seconds{task="gc"}'] = {"value": 1.0, "unit": "seconds"}
        late = self.drop_from is not None and not any(
            str(x.get("stage", "")) >= self.drop_from for x in self.steps)
        for tg in self.targets():
            if tg in self.drop and not late:
                continue
            if tg.startswith("proc-") and tg[len("proc-"):] not in self.service_records:
                self._samples.append(dict(mk(tg, {}), status="error", values={},
                                          error=f"no record: services/{tg[len('proc-'):]}.json"))
            elif tg.startswith("proc-"):
                self._samples.append(mk(tg, {"rss_bytes": 1 << 20, "cpu_seconds": 1.0}))
            elif tg in ("host",):
                self._samples.append(mk(tg, {"mem_available_bytes": 4 << 30}))
            elif tg.endswith("-dir") or tg.startswith("fdb-"):
                self._samples.append(mk(tg, {"apparent_bytes": 1, "allocated_bytes": 4096}))

    def _rec(self, stage, kind, op, key, result="ack"):
        self.op += 1
        t = self.clock.wall_ms()
        self.records += [{"type": "intent", "op_id": self.op, "attempt": 1, "key": key, "op": op, "stage": stage,
                          "kind": kind, "wall_ms": t},
                         {"type": "outcome", "op_id": self.op, "attempt": 1, "result": result, "wall_ms": t,
                          "seconds": 0.01}]

    def run_step(self, step, deadline, check=None):
        r = super().run_step(step, deadline, check)
        if r is None:
            return r
        st = step.get("stage")
        if step["kind"] == "put":
            for k in step["keys"]:
                self._rec(st, "op", "PUT", k)
            self.objects += len(step["keys"])
        elif step["kind"] == "delete":
            for k in step["keys"]:
                self._rec(st, "op", "DELETE", k)
            r = {"ok": True, "counts": {"op-DELETE-ack": len(step["keys"])}}
        elif step["kind"] == "churn":
            self._rec(st, "op", "PUT", step["keys"][0])
            self._rec(st, "op", "DELETE", "b00000")
        elif step["kind"] == "verify":
            self._rec(st, "verify", "GET", "b00001", "found")
        return r

    def ledger_records(self):
        return list(self.records)

    def service_exe_hashes(self):
        return dict({n: self.cfg["binary"]["sha256"] for n in self.nodes() + ["controller", "gateway0"]},
                    fdb="f" * 64)

    def binary_end_hash(self):
        return {"sha256": self.cfg["binary"]["sha256"], "ok": True}

    def collect_evidence(self, dest, meta=None, **kw):
        man = super().collect_evidence(dest, meta, **kw)
        man["files"] = [{"path": "run/load/ledger.jsonl", "size": 1000}, {"path": "run/samples.jsonl", "size": 5000}]
        return man


class MRun(td.EngineBase):
    def setUp(self):
        super().setUp()
        cfg = m_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        self.cfg = driver.validate(cfg)

    def go(self, cluster):
        self.n = getattr(self, "n", 0) + 1
        ev = driver.Evidence(os.path.join(self.dir, f"evidence-{self.n}"), self.cfg["run_id"])
        res = driver.Run(self.cfg, cluster, ev, self.clock, poll_s=15).execute()
        return res, ev

    def run_m(self, **kw):
        c = MFake(self.cfg, self.clock, **kw)
        c.tools_transferred = {"verified": True}
        res, ev = self.go(c)
        return res, ev, c

    def test_a_wait_that_runs_out_names_what_blocked_it(self):
        # §15 "Rehearsal of M's stages": point 0 never came and the stop did
        # not say why; now the stage's wait names what blocked it.
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        step = c.run_step

        def backlog_after_the_bucket(st, deadline, check=None):
            r = step(st, deadline, check)
            if st.get("kind") == "create-bucket":
                c.backlog = 3  # a GC backlog that never drains
            return r
        c.run_step = backlog_after_the_bucket
        res, ev = self.go(c)
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        w = tl["3"]["wait_timeouts"]
        self.assertEqual(len(w), 1)
        self.assertIn("controller arca_controller_gc_backlog: 3", w[0]["blocking"])
        self.assertEqual(res["stop"]["reason"], "stage-exit")
        self.assertIn("controller arca_controller_gc_backlog: 3", res["stop"]["blocking"])
        with open(os.path.join(ev.dir, "events.jsonl")) as f:
            events = [json.loads(x) for x in f]
        self.assertTrue(any(e["event"] == "wait timeout" and e["stage"] == "3"
                            and "controller arca_controller_gc_backlog: 3" in e["blocking"] for e in events))

    def test_a_load_step_without_a_result_names_what_the_load_was_on(self):
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        put = c.run_step

        def stuck(step, deadline, check=None):
            if step.get("kind") == "put" and step.get("stage") == "4":
                c.steps.append(step)
                return None
            return put(step, deadline, check)
        c.run_step = stuck
        c.load_status = lambda: {"steps": [{"n": 1}, {"n": 2}], "exit": None}
        res, ev = self.go(c)
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        self.assertEqual(tl["4"]["wait_timeouts"][0]["blocking"],
                         ["load step put: no result; the load still running (steps ended: [1, 2])"])
        self.assertEqual(res["stop"]["blocking"], tl["4"]["wait_timeouts"][0]["blocking"])

    def test_an_unread_target_stops_the_run_before_any_load(self):
        # §15 "Rehearsal of M's stages": an unreadable sampler target stops
        # the run within TARGETS_WAIT_S of the cluster's start, before the
        # smoke's loads, as a tooling stop; no load stage started: Not run.
        res, ev, c = self.run_m(drop=("fdb-trace",))
        self.assertEqual(res["stop"]["reason"], "sampler-targets")
        self.assertEqual(res["stop"]["stage"], "2")
        self.assertIn("target fdb-trace: never sampled", res["stop"]["blocking"])
        self.assertEqual(res["outcome"], judge.NOT_RUN)
        self.assertEqual(c.steps, [])
        self.assertNotIn("smoke", common.read_json(os.path.join(ev.dir, "timeline.json"))["2"])
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        w = tl["2"]["wait_timeouts"][0]
        self.assertLessEqual(w["at_ms"] - tl["2"]["start_ms"], driver.TARGETS_WAIT_S * 1000 + 15_000)
        self.assertEqual(common.reason_class("sampler-targets"), "limit")

    def test_s_runs_check_the_targets_before_any_load_too(self):
        cfg = s_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        cfg = driver.validate(cfg)
        c = td.FakeCluster(cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.drop_gateway = True
        ev = driver.Evidence(os.path.join(self.dir, "evidence-s"), cfg["run_id"])
        res = driver.Run(cfg, c, ev, self.clock, poll_s=15).execute()
        self.assertEqual(res["stop"]["reason"], "sampler-targets")
        self.assertIn("target gateway0: never sampled", res["stop"]["blocking"])
        self.assertEqual(c.steps, [])
        self.assertNotEqual(res["outcome"], judge.PASSED)

    def test_a_protection_counter_before_any_load_is_never_not_run(self):
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.unproven = 1
        res, _ = self.go(c)
        self.assertEqual(res["stop"]["reason"], "protection-violation")
        self.assertEqual(res["outcome"], judge.M_INCOMPLETE)

    def test_each_condition_names_its_blocking_values(self):
        c = MFake(self.cfg, self.clock)
        ev = driver.Evidence(os.path.join(self.dir, "evidence-x"), self.cfg["run_id"])
        r = driver.Run(self.cfg, c, ev, self.clock, poll_s=15)
        c.backlog, c.pending, c.admission = 3, 0, 0
        s = c.samples()
        self.assertFalse(r._quiet(s))
        self.assertIn("controller arca_controller_gc_backlog: 3", r._why)
        r._why = []
        c.backlog, c.pending = 0, 2
        s = c.samples()
        self.assertFalse(r._quiet(s))
        self.assertIn("node0 arca_node_reclaim_pending_records: 2", r._why)
        r._why = []
        c.pending, c.admission = 0, 2
        self.assertFalse(r._admission(c.samples(), 0))
        self.assertTrue(any(w.startswith("gateway admission state [2]") for w in r._why), r._why)
        r._why = []
        self.assertFalse(r._settled([]))
        self.assertIn("node0: compaction counters moving or not sampled twice", r._why)
        r._why = []
        self.assertFalse(r._all_nodes([], "arca_node_write_ownership_strict", lambda v: v == 1))
        self.assertIn("node1 arca_node_write_ownership_strict: not sampled fresh", r._why)

    def test_each_point_reads_a_sample_taken_after_its_writes(self):
        # The audit of rehearsal r110-rh-m-20261202T161703Z: point 1 was
        # taken on a sample from before the fill's end. With scrapes that
        # lag the writes, every point's sample still shows its objects.
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.lagging = True
        res, ev = self.go(c)
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        samples = common.read_json(os.path.join(ev.dir, "samples.json"))
        key = 'arca_node_capacity_bytes{kind="live"}'
        for p in tl["m_points"]:
            v = judge.at_or_before(judge.series(samples, "node0", key), p["ms"], judge.VALUES["interval_s"] * 1000)
            self.assertEqual(v, 768 * p["live"], p)

    def test_point_0_waits_for_the_smokes_reclaim(self):
        # §15 "R_b derivation fixed": the empty point is quiet, so no record
        # of the smoke leaves a node between M's points.
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.pending, seen, sample = 5, {}, c.sample

        def slow_reclaim():
            # The smoke's reclaim ends 300 s into stage 3 (well after any
            # other condition of point 0 holds).
            if any(s.get("stage") == "3" for s in c.steps):
                seen.setdefault("from", c.clock.wall_ms())
                if c.clock.wall_ms() >= seen["from"] + 300_000 and c.pending:
                    c.pending, seen["cleared"] = 0, c.clock.wall_ms()
            sample()
        c.sample = slow_reclaim
        res, ev = self.go(c)
        self.assertEqual(res["outcome"], judge.M_COMPLETE, (res["missing"], res["findings"]))
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        self.assertGreaterEqual(tl["m_points"][0]["ms"], seen["cleared"])

    def test_point_2_waits_for_a_compaction_to_be_counted(self):
        # §15 "R_b derivation fixed": no point is read in the middle of a
        # compaction (its counters still moving between two samples).
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        seen, sample = {"copied": 0, "polls": 0}, c.sample

        def compacting():
            sample()
            if any(s.get("stage") == "4" for s in c.steps):
                seen["polls"] += 1
                if seen["polls"] <= 4:
                    seen["copied"] += 512
                    seen["last"] = c.clock.wall_ms()
                x = [x for x in c._samples if x["target"] == "node0"][-1]
                x["values"]["arca_node_compaction_copied_bytes_total"] = {"value": seen["copied"], "unit": "bytes"}
        c.sample = compacting
        res, ev = self.go(c)
        self.assertEqual(res["outcome"], judge.M_COMPLETE, (res["missing"], res["findings"]))
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        self.assertGreater(tl["m_points"][2]["ms"], seen["last"])

    def test_every_measurement_made_is_complete_never_passed(self):
        res, ev, c = self.run_m()
        self.assertEqual(res["outcome"], judge.M_COMPLETE, (res["missing"], res["findings"]))
        self.assertNotIn(judge.PASSED, json.dumps(res["outcome"]))
        self.assertNotIn("criteria", res)
        self.assertEqual(set(res["measurements"]), {f"M{i}" for i in range(1, 10)})
        self.assertTrue(res["measurements"]["M1"]["shard_bytes"]["within_1pct"])
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        self.assertEqual([p["label"] for p in tl["m_points"]], ["0", "1", "2"])
        # §6.1's points: 0, 10^4 and 2 x 10^4 live objects.
        self.assertEqual([p["live"] for p in tl["m_points"]], [0, 10_000, 20_000])
        self.assertEqual((tl["campaign"], tl["kind"]), (c3.CAMPAIGN, "m"))
        kinds = [(s["kind"], s.get("stage")) for s in c.steps]
        # Every new key's PUT before any delete; the churn after the bulk deletes.
        first_delete = kinds.index(("delete", "5"))
        self.assertTrue(all(k != "delete" for k, _ in kinds[:first_delete]))
        self.assertLess(first_delete, kinds.index(("churn", "6")))
        churn = [s for s in c.steps if s["kind"] == "churn"][0]
        self.assertEqual((churn["seconds"], churn["rate"]), (600, 5))
        dels = [s for s in c.steps if s["kind"] == "delete"]
        # The churn's PUTs write again keys the bulk deletes removed: 2 x 10^4
        # distinct keys in all.
        self.assertTrue(set(churn["keys"]) <= set(dels[0]["keys"]))
        self.assertEqual(len(churn["keys"]), 3_000)
        puts = {k for s in c.steps if s["kind"] == "put" for k in s["keys"]} | set(churn["keys"])
        self.assertEqual(len(puts), 20_000)
        dels = [s for s in c.steps if s["kind"] == "delete"]
        self.assertEqual(len(dels[0]["keys"]), 7_000)
        self.assertNotIn(driver.BASE_KEY, dels[0]["keys"])

    def test_a_missing_measurement_is_incomplete_and_named(self):
        for drop, name in (("proc-load", "M3"), ("fdb-data", "M7"), ("node1-dir", "M8"), ("host", "M3")):
            res, _, _ = self.run_m(drop=(drop,), drop_from="3")
            self.assertEqual(res["outcome"], judge.M_INCOMPLETE, drop)
            self.assertFalse(res["measurements"][name]["measured"], drop)
            self.assertTrue(any(drop in x for x in res["missing"]), res["missing"])

    def test_a_stop_is_incomplete(self):
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.stop_at_stage, c.stop_reason = "6", "memory"
        res, _ = self.go(c)
        self.assertEqual(res["outcome"], judge.M_INCOMPLETE)
        self.assertTrue(any("stopped" in x for x in res["missing"]))

    def test_tools_not_verified_end_the_run_before_any_load(self):
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": False}
        res, _ = self.go(c)
        self.assertEqual(c.steps, [])
        self.assertEqual(res["outcome"], judge.NOT_RUN)

    def test_a_finding_is_incomplete(self):
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.unproven = 1
        res, _ = self.go(c)
        self.assertEqual(res["outcome"], judge.M_INCOMPLETE)

    def test_lost_evidence_is_incomplete(self):
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.incomplete = True
        res, _ = self.go(c)
        self.assertEqual(res["outcome"], judge.M_INCOMPLETE)
        self.assertFalse(res["measurements"]["M9"]["measured"])

    def test_no_samples_or_ledger_is_never_complete(self):
        tl = {"3": {"start_ms": 0, "end_ms": 1}, "m_points": []}
        for s, r in ((None, []), ([], None), (None, None)):
            self.assertEqual(judge.judge_m(s, r, tl)["outcome"], judge.M_INCOMPLETE)
        self.assertEqual(judge.judge_m([], [], {})["outcome"], judge.NOT_RUN)

    def test_an_s_run_is_judged_by_the_criteria(self):
        cfg = s_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        self.cfg = driver.validate(cfg)
        c = td.FakeCluster(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.stop_at_stage, c.stop_reason = "4", "disk-free"
        res, ev = self.go(c)
        self.assertIn("criteria", res)
        self.assertEqual(res["campaign"], c3.CAMPAIGN)
        churn = [st for st in driver.stages(self.cfg) if st["stage"] == "6"][0]["steps"][0]
        self.assertEqual((churn["seconds"], churn["rate"], churn["min_live"]), (5400, 5, 31_800))


if __name__ == "__main__":
    unittest.main()
