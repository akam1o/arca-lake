"""The third campaign (docs/verification/r110-next-plan.md, T1, T2, T6, T7):
its run IDs, the attempt ledger shared by M and S, M's verdict, the
values from the approved configuration and their formulas, the tools'
sha256 named by the approval and checked on what is copied. Nothing here
connects to a host."""

import copy
import hashlib
import json
import os
import tempfile
import unittest
from unittest import mock

from r110 import budget, campaign as c3, common, driver, evidence, judge, remote
from r110.tests import test_driver as td

HERE = td.HERE
EXAMPLE_M = os.path.join(HERE, "example-c3-m1.json")
ZERO = "0" * 64
PLAN_COMMIT = "1" * 40


def m_cfg(run_id="r110-c3-m1-20270101T000000Z"):
    with open(EXAMPLE_M) as f:
        cfg = json.load(f)
    cfg["run_id"] = run_id
    return cfg


def s_cfg(run_id="r110-c3-s1-20270101T000000Z", r_b=106_000):
    cfg = m_cfg(run_id)
    s = cfg["settings"]
    for k in c3.M_SETTINGS:
        s.pop(k)
    s.update(r_b=r_b, churn_seconds=5400, **{k: v for k, v in c3.s_values(r_b).items() if k != "max_live"})
    return cfg


def label_known(root, rid):
    return rid in c3.runs(c3.read(root)[0])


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
        s = c3.M_SETTINGS
        churn = s["churn_seconds"] * c3.SETTINGS["churn_rate"]
        self.assertEqual(s["m_fill1"] + 1 + s["m_fill2"] + churn, c3.M_MAX_OBJECTS)
        self.assertEqual(churn + s["m_delete"], c3.M_MAX_DELETES)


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
                     ("object_size", 1024.5)):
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
            got = load.main(["run", "--run-dir", "/x", "--endpoint", "http://x:1", "--campaign", "r110-c3-s",
                             "--limits", json.dumps({"max_attempts": 500_000})])
        self.assertEqual(got, dict(budget.CEILINGS["r110-c3-s"], max_attempts=500_000))

    def test_guard_and_sentinel_run_time_by_campaign(self):
        from r110 import guard
        base = ["--run-dir", "/x", "--heartbeat", "/x/h", "--data-dir", "/x", "--min-free-gib", "10",
                "--min-free-pct", "20"]
        with self.assertRaises(SystemExit):
            guard.main(["run", *base, "--max-seconds", str(15 * 3600), "--", "true"])
        with mock.patch.object(guard.Guard, "__init__", lambda *a, **k: None), \
                mock.patch.object(guard.Guard, "run", lambda self, cmd: 0):
            self.assertEqual(guard.main(["run", *base, "--campaign", "r110-c3-s", "--max-seconds",
                                         str(15 * 3600 + 600), "--", "true"]), 0)
            with self.assertRaises(SystemExit):
                guard.main(["run", *base, "--campaign", "r110-c3-m", "--max-seconds", str(15 * 3600), "--", "true"])
        sent = ["sentinel", *base, "--services", "/x/s", "--heartbeat-id", "r", "--alarms", "/x/a", "--stop-file",
                "/x/stop"]
        with mock.patch.object(guard.Sentinel, "__init__", lambda *a, **k: None), \
                mock.patch.object(guard.Sentinel, "run", lambda self: 0):
            self.assertEqual(guard.main(sent + ["--campaign", "r110-c3-s", "--max-seconds",
                                                str(15 * 3600 + 3600)]), 0)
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
    """§7: one attempt ledger for M and S, at most four runs."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.tools = evidence.tools_sha256()["tree"]

    def tearDown(self):
        self.tmp.cleanup()

    def cfg(self, lb, day=1):
        rid = f"r110-c3-{lb}-2027010{day}T000000Z"
        return driver.validate(m_cfg(rid) if lb[0] == "m" else s_cfg(rid))

    def approval(self, cfg, **extra):
        a = {"campaign": c3.CAMPAIGN, "campaign_run": c3.label(cfg["run_id"]), "archive_sha256": ZERO,
             "candidate": "final", "tools_sha256": self.tools, "plan_commit": PLAN_COMMIT,
             "shard_bytes_per_object": 1536}
        a.update(extra)
        return a

    def claim(self, cfg, command="run", tools=None, **extra):
        a = self.approval(cfg, **dict({"tools_sha256": tools or self.tools}, **extra))
        lb = c3.label(cfg["run_id"])
        if lb in c3.PREVIOUS and "rerun" not in extra:
            prev = c3.runs(c3.read(self.root)[0])
            pid = next((k for k, v in prev.items() if v["label"] == c3.PREVIOUS[lb]),
                       f"r110-c3-{c3.PREVIOUS[lb]}-20270101T000000Z")
            a["rerun"] = self.record(pid)
        c3.check_approval(a, cfg, tools or self.tools)
        return c3.claim(self.root, cfg, command, a, tools or self.tools, ZERO, "2027-01-01T00:00:00+00:00")

    def record(self, rid):
        rr = {"previous_run_id": rid, "cause": "c", "change": "none", "hypothesis": "h"}
        d = os.path.join(self.root, rid)
        if label_known(self.root, rid):
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, "rerun-record.json"), "w") as f:
                json.dump(rr, f)
        return rr

    def finish(self, cfg, outcome):
        """The run's evidence and its verdict, as the driver leaves them."""
        d = os.path.join(self.root, cfg["run_id"])
        os.makedirs(d, exist_ok=True)
        common.atomic_write_json(os.path.join(d, "result.json"), {"outcome": outcome})
        c3.record_verdict(self.root, cfg["run_id"], outcome, os.path.join(d, "result.json"))

    def refused(self, cfg, command="run", text=None, **kw):
        with self.assertRaisesRegex(c3.Refused, text or ""):
            self.claim(cfg, command, **kw)

    def test_m_complete_then_s1_s2_s3_and_no_fifth(self):
        m1 = self.cfg("m1")
        self.assertEqual(self.claim(m1, "preflight")["slot"], 1)
        self.assertEqual(self.claim(m1, "preflight")["slot"], 1)  # its preflight again: the same slot
        self.assertEqual(self.claim(m1, "run")["slot"], 1)
        self.refused(self.cfg("s1"), text="Complete M")  # no verdict yet
        self.finish(m1, c3.COMPLETE)
        self.refused(self.cfg("m2"), text="no second M")
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1, "preflight")["slot"], 2)
        self.refused(self.cfg("s3"), text="follows s2")
        self.finish(s1, judge.INCONCLUSIVE)
        s2 = self.cfg("s2")
        self.assertEqual(self.claim(s2)["slot"], 3)
        self.finish(s2, judge.FAILED)
        s3 = self.cfg("s3")
        self.assertEqual(self.claim(s3)["slot"], 4)
        self.assertEqual(len(c3.runs(c3.read(self.root)[0])), 4)

    def test_m1_incomplete_m2_takes_s3s_slot(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.INCOMPLETE)
        self.refused(self.cfg("s1"), text="Complete M")
        m2 = self.cfg("m2")
        self.assertEqual(self.claim(m2)["slot"], 2)
        self.finish(m2, c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 3)
        self.finish(s1, judge.INCONCLUSIVE)
        self.assertEqual(self.claim(self.cfg("s2"))["slot"], 4)
        self.refused(self.cfg("s3"), text="runs are used|S3's slot")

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

    def test_a_new_session_reads_the_same_ledger(self):
        """No state but the file: a restart (a new process) sees every slot."""
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        entries, _ = c3.read(self.root)
        self.assertEqual([e["event"] for e in entries], ["contact", "verdict"])
        self.assertEqual(c3.verdict(self.root, entries, m1["run_id"]), c3.COMPLETE)

    def test_m1_must_come_first(self):
        self.refused(self.cfg("s1"), text="Complete M")
        self.refused(self.cfg("m2"), text="follows m1")
        self.refused(self.cfg("s2"), text="follows s1")

    def test_a_broken_or_torn_ledger_refuses_everything(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        path = os.path.join(self.root, c3.ATTEMPTS)
        raw = open(path, "rb").read()
        with open(path, "wb") as f:
            f.write(raw[:-1])  # torn
        self.refused(self.cfg("m2"), text="torn")
        e = json.loads(raw)
        e["slot"] = 0
        with open(path, "w") as f:
            f.write(json.dumps(e) + "\n")
        with open(path, "a") as f:
            f.write(json.dumps({"event": "contact", "run_id": "r110-c3-m2-20270101T000000Z", "seq": 2,
                                "prev": ZERO}) + "\n")
        self.refused(self.cfg("m2", day=2), text="chain")
        with open(path, "wb") as f:
            f.write(b"not json\n")
        self.refused(self.cfg("m2"), text="parse")

    def test_evidence_without_its_ledger_line_refuses_everything(self):
        os.makedirs(os.path.join(self.root, "r110-c3-m1-20270101T000000Z"))
        self.refused(self.cfg("m1", day=2), text="not in the attempt ledger")
        # A deleted ledger with a preflight record left.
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
            c3.record_verdict(self.root, m1["run_id"], c3.COMPLETE, os.path.join(d, "result.json"))

    def test_pinned_tools_and_archive_across_runs(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        other = "f" * 64
        self.refused(self.cfg("s1"), tools=other, text="another tools")
        self.assertEqual(self.claim(self.cfg("s1"), tools=other,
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

    def test_the_approvals_fields(self):
        cfg = self.cfg("m1")
        c3.check_approval(self.approval(cfg), cfg, self.tools)
        for change, text in (({"campaign": "0.2.0"}, "not for run"), ({"campaign_run": "m2"}, "not for run"),
                             ({"campaign_run": 1}, "not for run"), ({"archive_sha256": "1" * 64}, "archive"),
                             ({"candidate": "interim"}, "final"), ({"tools_sha256": "1" * 64}, "tools_sha256"),
                             ({"tools_sha256": None}, "tools_sha256"), ({"plan_commit": "x"}, "plan_commit"),
                             ({"shard_bytes_per_object": 3072}, "shard"),
                             ({"pin_changes": [{"item": "binary", "from": ZERO, "record": "r"}]}, "pin_changes")):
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
        self.tools = evidence.tools_sha256()["tree"]

    def approval(self, sha, scope=("run",), **extra):
        a = {"campaign": c3.CAMPAIGN, "campaign_run": "m1", "candidate": "final", "archive_sha256": ZERO,
             "tools_sha256": self.tools, "plan_commit": PLAN_COMMIT, "shard_bytes_per_object": 1536,
             "campaign_": None}
        a.update(extra)
        a.pop("campaign_")
        return super().approval(sha, scope, **a)

    def invoke(self, argv, factory=None):
        made = []

        def f(cfg):
            c = (factory or td.FakeCluster)(cfg)
            made.append(c)
            return c
        with td.NoContact():
            rc = driver.main(argv + ["--evidence", self.root], now=td.NOW, cluster_factory=f)
        return rc, made

    def test_the_preflight_takes_the_slot_before_its_first_contact(self):
        p, sha = self.write(self.cfg)
        seen = []
        root = self.root

        class Cluster(td.FakeCluster):
            def preflight(self):
                # The contact is in the ledger before any host is asked.
                seen.append([e["event"] for e in c3.read(root)[0]])
                return {"space": {"ok": False}}

        rc, made = self.invoke(["preflight", p, "--execute", "--approval", self.approval(sha, ("preflight",))],
                               Cluster)
        self.assertEqual((rc, seen), (0, [["contact"]]))
        self.assertEqual(made[0].tools_pin["tree"], self.tools)
        # A second M1 with a new time: refused, nothing contacted.
        cfg = copy.deepcopy(self.cfg)
        cfg["run_id"] = "r110-c3-m1-20270101T010000Z"
        p, sha = self.write(cfg, "run2.json")
        self.assertEqual(self.invoke(["preflight", p, "--execute", "--approval", self.approval(sha, ("preflight",))]),
                         (2, []))

    def test_a_refused_approval_takes_no_slot(self):
        p, sha = self.write(self.cfg)
        for bad in ({"tools_sha256": "1" * 64}, {"candidate": "interim"}):
            self.assertEqual(self.invoke(["preflight", p, "--execute",
                                          "--approval", self.approval(sha, ("preflight",), **bad)]), (2, []))
        self.assertFalse(os.path.exists(os.path.join(self.root, c3.ATTEMPTS)))

    def test_check_prints_the_tools_sha256(self):
        p, _ = self.write(self.cfg)
        import contextlib
        import io
        out = io.StringIO()
        with td.NoContact(), contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(driver.main(["check", p]), 0)
        self.assertEqual(json.loads(out.getvalue())["tools_sha256"], self.tools)

    def test_collect_only_for_a_run_the_ledger_knows(self):
        p, sha = self.write(self.cfg)
        self.assertEqual(self.invoke(["collect", p, "--execute", "--approval", self.approval(sha, ("collect",))]),
                         (2, []))

    def test_a_run_records_its_verdict(self):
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
        entries, _ = c3.read(self.root)
        self.assertEqual([e["event"] for e in entries], ["contact", "contact", "verdict"])
        self.assertEqual(c3.verdict(self.root, entries, self.cfg["run_id"]), c3.COMPLETE)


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


class MFake(td.FakeCluster):
    """An M run's cluster: every target the measurements need, sampled each
    poll; a ledger made from the steps."""

    def __init__(self, cfg, clock=None, drop=()):
        super().__init__(cfg, clock)
        self.drop = set(drop)
        self.objects = 0
        self.records = []
        self.op = 0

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
        for x in self._samples[-len(self.nodes()):]:
            x["values"].update({k: {"value": 768 * self.objects, "unit": "bytes"} for k in judge.M1_KEYS})
            x["values"]["arca_node_index_entries"] = {"value": self.objects, "unit": "count"}
        ctl = [x for x in self._samples if x["target"] == "controller"][-1]
        ctl["values"]['arca_controller_pass_last_seconds{task="gc"}'] = {"value": 1.0, "unit": "seconds"}
        for tg in self.targets():
            if tg in self.drop:
                continue
            if tg.startswith("proc-"):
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
            self._rec(st, "op", "PUT", "c000000")
            self._rec(st, "op", "DELETE", "b00000")
        elif step["kind"] == "verify":
            self._rec(st, "verify", "GET", "b00001", "found")
        return r

    def ledger_records(self):
        return list(self.records)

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

    def test_every_measurement_made_is_complete_never_passed(self):
        res, ev, c = self.run_m()
        self.assertEqual(res["outcome"], judge.M_COMPLETE, (res["missing"], res["findings"]))
        self.assertNotIn(judge.PASSED, json.dumps(res["outcome"]))
        self.assertNotIn("criteria", res)
        self.assertEqual(set(res["measurements"]), {f"M{i}" for i in range(1, 10)})
        self.assertTrue(res["measurements"]["M1"]["shard_bytes"]["within_1pct"])
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        self.assertEqual([p["label"] for p in tl["m_points"]], ["0", "1", "2"])
        self.assertEqual([p["live"] for p in tl["m_points"]], [0, 10_000, 17_000])
        self.assertEqual((tl["campaign"], tl["kind"]), (c3.CAMPAIGN, "m"))
        kinds = [(s["kind"], s.get("stage")) for s in c.steps]
        self.assertIn(("churn", "5"), kinds)
        churn = [s for s in c.steps if s["kind"] == "churn"][0]
        self.assertEqual((churn["seconds"], churn["rate"]), (600, 5))
        dels = [s for s in c.steps if s["kind"] == "delete"]
        self.assertEqual(len(dels[0]["keys"]), 7_000)
        self.assertNotIn(driver.BASE_KEY, dels[0]["keys"])

    def test_a_missing_measurement_is_incomplete_and_named(self):
        for drop, name in (("proc-load", "M3"), ("fdb-data", "M7"), ("node1-dir", "M8"), ("host", "M3")):
            res, _, _ = self.run_m(drop=(drop,))
            self.assertEqual(res["outcome"], judge.M_INCOMPLETE, drop)
            self.assertFalse(res["measurements"][name]["measured"], drop)
            self.assertTrue(any(drop in x for x in res["missing"]), res["missing"])

    def test_a_stop_is_incomplete(self):
        c = MFake(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.stop_at_stage, c.stop_reason = "5", "memory"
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
