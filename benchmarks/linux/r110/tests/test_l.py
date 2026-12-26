"""R-110's 10^6-object step L, campaign r110-l (docs/verification/r110-l-plan.md,
L-T1): its run IDs (LM1, LM2, LCAP1, L1), its ledger and approvals, four
slots and no LCAP2, its place in the campaign-keyed rules (refusal-first,
D1 = 3/80 of R_b, the cohort accounting and closure on LCAP1 and L1,
r110-c7's observation and collection minimums); its values (L-T6: the 8 GiB
allotment, the fractions' band and ceilings, LM's work, the budget's limits,
the stage and run maxima, the test directories, the private FoundationDB's
memory, cache and traces, the steps' rates, D19's hours and the planned
attempts); its judgement values (L-T13: the 8 GiB allotment at S's
absolute limits). Local tests only, never a host measurement."""

import copy
import datetime

import io
import json
import os
import tempfile
import unittest
from unittest import mock

from r110 import budget, cap, campaign as c3, driver, gate, judge
from r110.tests import test_c3 as t3
from r110.tests import test_c5 as t5
from r110.tests import test_c7 as t7

NAMES = (("lm1", "m1", "m"), ("lm2", "m2", "m"), ("lcap1", "cap1", c3.CAP), ("l1", "s1", "s"))
# The planning R_b at 8 GiB (r110-l-plan.md §3).
R_B = 1_023_400
GIB = 1 << 30


def to_l(cfg):
    """An r110-c3 example configuration at r110-l's values (L-T6)."""
    cfg = copy.deepcopy(cfg)
    s, rid = cfg["settings"], cfg["run_id"]
    s["allotment_bytes"] = 8 * GIB
    if c3.kind(rid) == "m":
        s.update(c3.SCALE_L["m_settings"])
    else:
        s.update(r_b=R_B, **{k: v for k, v in c3.s_values(R_B, c3.CAMPAIGN_L).items() if k != "max_live"})
        cfg["fdb_max_logs"] = "4GiB"
    cfg.update(fdb_memory="3GiB", fdb_cache_memory="1GiB")
    cfg["stop_rules"]["max_test_dir_bytes"] = 46 * GIB
    cfg["judgement"].update(judge.L_JUDGEMENT)
    cfg["binary"] = dict(c3.L_BINARY, features=["fdb"])
    cfg["remote"]["archive_path"] = "/home/ubuntu/r110-dev/r110-l-bin/arca-lake-0.4.0.tar.gz"
    return cfg


def l_id(name, day=1):
    return f"r110-l-{name}-2027010{day}T000000Z"


class Base(t5.Base):
    CAMP, RECORD = c3.CAMPAIGN_L, c3.L_RECORD

    def run_id(self, lb, day=1):
        return l_id({k: n for n, k, _ in NAMES}[lb], day)

    def raw(self, lb, day=1):
        with mock.patch.object(t5, "R_B", R_B):
            return to_l(super().raw(lb, day))

    def cfg(self, lb, day=1):
        # As written (``why`` validates it).
        return self.raw(lb, day)

    def why(self, cfg):
        """The first refusal of ``cfg``, or None when it validates."""
        try:
            driver.validate(cfg)
        except driver.ConfigError as e:
            return str(e)
        return None

    def approval(self, cfg, **extra):
        return dict(super().approval(cfg, **extra), **({"campaign_run": c3.run_name(cfg["run_id"])}
                                                       if "campaign_run" not in extra else {}))


class RunIds(unittest.TestCase):
    def test_run_ids_kinds_and_rules(self):
        for name, lb, k in NAMES:
            rid = l_id(name)
            self.assertEqual((c3.run_name(rid), c3.label(rid), c3.campaign_of(rid), c3.kind(rid)),
                             (name, lb, c3.CAMPAIGN_L, k))
            self.assertEqual(c3.accounted_run(rid), k != "m")
            self.assertEqual(c3.stage4_order(rid), None if k == "m" else cap.REFUSAL_FIRST)
            self.assertEqual(c3.closure_run(rid), k != "m")
            self.assertTrue(c3.observed_run(rid))
            self.assertEqual(c3.collection_minimum(rid), (256 << 20, 3 << 30) if k == "m" else (2 << 30, 10 << 30))
            self.assertEqual(c3.evidence_min_free(rid), 32 << 30)
        for name in ("lcap2", "lm3", "l2", "m1", "cap1", "s1", "lcap"):
            self.assertIsNone(c3.label(l_id(name)), name)
            self.assertIsNone(c3.run_name(l_id(name)), name)
        self.assertIsNone(c3.label("r110-l-lm1-20271301T000000Z"))
        self.assertIn(c3.CAMPAIGN_L, judge.AMENDED)
        self.assertIn(c3.CAMPAIGN_L, c3.OWN_M)
        self.assertIn(c3.CAMPAIGN_L, c3.OBSERVED)
        self.assertNotIn(c3.CAMPAIGN_L, c3.C6_RULES)
        self.assertEqual((c3.L_MAX_RUNS, c3.campaign_record(c3.CAMPAIGN_L)), (4, "2026-12-25, L approved"))
        # The other campaigns' names are their labels.
        self.assertEqual(c3.run_name(t7.c7_id("cap2")), "cap2")
        self.assertIsNone(c3.run_name("x"))

    def test_d1_is_three_eightieths(self):
        self.assertEqual(c3.s_values(R_B, c3.CAMPAIGN_L),
                         {"l0": 614_040, "d1": 38_377, "stage4_max_new": 614_040, "l1": 307_020, "max_live": 1_228_080})
        self.assertEqual(c3.s_values(105_876, c3.CAMPAIGN7)["d1"], 7_940)

    def test_the_band_and_the_ceilings_at_l(self):
        self.assertEqual(c3.SCALE_L["s_ceilings"], {"l0": 660_000, "d1": 41_250, "stage4_max_new": 660_000,
                                                    "l1": 330_000})
        self.assertEqual((c3.SCALE_L["r_b_band"], c3.SCALE_L["live_ceiling"]), ((850_000, 1_100_000), 1_320_000))
        self.assertEqual(c3.s_values(1_100_000, c3.CAMPAIGN_L),
                         {"l0": 660_000, "d1": 41_250, "stage4_max_new": 660_000, "l1": 330_000, "max_live": 1_320_000})
        self.assertEqual(c3.s_values(850_000, c3.CAMPAIGN_L)["l0"], 510_000)
        for r_b in (849_999, 1_100_001, 105_876):
            with self.subTest(r_b=r_b), self.assertRaisesRegex(ValueError, "outside"):
                c3.s_values(r_b, c3.CAMPAIGN_L)
        with self.assertRaisesRegex(ValueError, "outside"):
            c3.s_values(R_B, c3.CAMPAIGN7)
        with mock.patch.dict(c3.SCALE_L, s_ceilings=dict(c3.SCALE_L["s_ceilings"], l1=329_999)), \
                self.assertRaisesRegex(ValueError, "ceiling"):
            c3.s_values(1_100_000, c3.CAMPAIGN_L)
        with mock.patch.dict(c3.SCALE_L, live_ceiling=1_319_999), self.assertRaisesRegex(ValueError, "live set"):
            c3.s_values(1_100_000, c3.CAMPAIGN_L)


class Ledger(unittest.TestCase):
    def test_its_own_ledger(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "attempts.jsonl")
            c3.init(p, t5.NOW, c3.CAMPAIGN_L)
            self.assertEqual(len(c3.read(p, campaign=c3.CAMPAIGN_L)[0]), 1)
            with self.assertRaises(c3.Refused):
                c3.read(p, campaign=c3.CAMPAIGN7)


class Configured(Base):
    """L-T13: every run of r110-l validates with its judgement values (the
    8 GiB allotment at S's absolute limits, D11), and none without them."""

    def test_every_run_validates(self):
        for _, lb, _k in NAMES:
            with self.subTest(lb=lb):
                self.assertIsNone(self.why(self.raw(lb)))
                cfg = driver.validate(self.raw(lb))
                self.assertEqual({k: cfg["judgement"][k] for k in judge.L_JUDGEMENT}, judge.L_JUDGEMENT)
                self.assertEqual(judge.limits_basis(c3.judgement_values(cfg)), 1 << 30)
        self.assertEqual(judge.L_JUDGEMENT, {"allotment_bytes": 8 * GIB, "limits_basis_bytes": GIB})
        # The judgement's allotment is the settings' (L-T6).
        self.assertEqual(judge.L_JUDGEMENT["allotment_bytes"], c3.SCALE_L["settings"]["allotment_bytes"])

    def test_the_judgement_values_stated_and_the_plans(self):
        self.c7 = t7.Base("run")
        self.c7.setUp()
        self.addCleanup(self.c7.tmp.cleanup)
        for _, lb, _k in NAMES:
            for name, change in (("no allotment", lambda j: j.pop("allotment_bytes")),
                                 ("no basis", lambda j: j.pop("limits_basis_bytes")),
                                 ("S's allotment", lambda j: j.update(allotment_bytes=GIB)),
                                 ("the basis at 8 GiB", lambda j: j.update(limits_basis_bytes=8 * GIB)),
                                 ("the basis at 768 MiB", lambda j: j.update(limits_basis_bytes=768 << 20)),
                                 ("C4 looser", lambda j: j.update(c4_range_fraction=0.8)),
                                 ("C2 looser", lambda j: j.update(c2_reclaimable_max_fraction=0.8))):
                with self.subTest(lb=lb, change=name):
                    cfg = self.raw(lb)
                    change(cfg["judgement"])
                    self.assertRegex(self.why(cfg) or "", "judgement")
        # Another campaign's: S's allotment only, no basis.
        for make in (t3.s_cfg, t3.m_cfg, lambda: t7.Base.raw(self.c7, "s1")):
            raw = make()
            self.assertIsNone(self.why(copy.deepcopy(raw)))
            raw["judgement"].update(judge.L_JUDGEMENT)
            self.assertRegex(self.why(copy.deepcopy(raw)) or "", "judgement value allotment_bytes")
            raw["judgement"].pop("allotment_bytes")
            self.assertRegex(self.why(raw) or "", "judgement value limits_basis_bytes")

    def test_d20s_binary_only(self):
        self.assertEqual(c3.L_BINARY["archive_sha256"][:8], "8677a633")
        for _, lb, _k in NAMES:
            for name in ("commit", "sha256", "archive_sha256"):
                with self.subTest(lb=lb, name=name):
                    cfg = self.raw(lb)
                    cfg["binary"][name] = "1" * len(cfg["binary"][name])
                    self.assertRegex(self.why(cfg) or "", f"binary.{name}")
            with self.subTest(lb=lb, name="the unpublished candidate"):
                # The earlier campaigns' candidate H, with its build record.
                cfg = self.raw(lb)
                cfg["binary"] = {"kind": "unpublished-candidate", "commit": "0" * 40, "features": ["fdb"],
                                 "sha256": "0" * 64, "record_sha256": "0" * 64}
                del cfg["remote"]["archive_path"]
                self.assertRegex(self.why(cfg) or "", "binary.kind")

    def test_no_command_reaches_a_host_unapproved(self):
        # check is offline; every other command is refused before any host:
        # those that take an approval at it, the others by their own rules
        # (build-candidate: D20's published archive is no candidate to build).
        def factory(cfg):
            raise AssertionError("a cluster for an r110-l run")
        for _, lb, k in NAMES:
            p = os.path.join(self.tmp.name, f"{lb}.json")
            with open(p, "w") as f:
                json.dump(self.raw(lb), f)
            caps = ["--log-cap", "256M", "--log-total-cap", "3G"] if k == "m" else \
                ["--log-cap", "2G", "--log-total-cap", "10G"]
            for command in ("check", "preflight", "run", "collect", "teardown", "init-ledger", "close",
                            "repair-orphan-sidecar", "build-candidate", "rejudge"):
                with self.subTest(lb=lb, command=command), \
                        mock.patch("sys.stderr", new_callable=io.StringIO) as err, \
                        mock.patch("sys.stdout", new_callable=io.StringIO):
                    rc = driver.main([command, p, "--approval", os.path.join(self.tmp.name, "none.json"),
                                      "--execute", "--evidence", self.raw(lb)["evidence_root"], *caps],
                                     now=datetime.datetime(2027, 1, 1, 7, 0, tzinfo=datetime.timezone.utc),
                                     cluster_factory=factory)
                    self.assertEqual(rc, 0 if command == "check" else 2, err.getvalue())
                    reason = {"preflight": "approval unreadable", "run": "approval unreadable",
                              "collect": "approval unreadable", "teardown": "approval unreadable",
                              "init-ledger": "the attempt ledger is created once",
                              "close": "no run contact in the attempt ledger",
                              "repair-orphan-sidecar": "no repair", "build-candidate": "unpublished candidate",
                              "rejudge": "r110-c6's CAP runs only"}.get(command)
                    if reason:
                        self.assertIn(reason, err.getvalue())

    def test_never_s_gate(self):
        with self.assertRaisesRegex(ValueError, "evaluate_l"):
            gate.evaluate_cfg("/nonexistent-m", "/nonexistent-cap", {"run_id": l_id("l1")}, "0" * 64, "/x")


class JudgedAtSsBytes(unittest.TestCase):
    """L-T13 (D11): at the 8 GiB allotment C4 and C2 keep S's absolute
    limits (C4 10.7 MB/h and 107 MB per node; C2's reclaimable within
    max(2 segments, 10 % of allocated up to 1 GiB)), never their fractions
    of 8 GiB (85.9 MB/h, 859 MB) or of a node's allocated bytes."""

    L = dict(judge.VALUES, **judge.L_JUDGEMENT)
    MB = 1_000_000

    def c4(self, v, retained):
        from r110.tests import test_c3_churn as tc
        t1 = tc.S + 5_400_000
        sm = tc.samples(tc.S, t1)
        for i, t in enumerate(range(t1 - 3_600_000, t1 + 1, 15_000)):
            sm.append({"target": "node0", "status": "ok", "ended_wall_ms": t, "values": {
                "arca_node_reclaim_retained_bytes": {"value": retained(i, (t - (t1 - 3_600_000)) / 3_600_000)},
                'arca_node_capacity_bytes{kind="allocated"}': {"value": 6 * GIB}}})
        return judge.c4(sm, tc.full().records, tc.timeline(), v, ("node0",))

    def test_c4_at_s_bytes(self):
        base = 4 * GIB
        for name, retained, want in (
                ("flat", lambda i, h: base, judge.PASSED),
                ("5 MB/h", lambda i, h: base + int(5 * self.MB * h), judge.PASSED),
                ("20 MB/h, under 8 GiB's 85.9", lambda i, h: base + int(20 * self.MB * h), judge.FAILED),
                ("a 150 MB rise and fall, under 8 GiB's 859", lambda i, h: base + (150 * self.MB if i == 120 else 0),
                 judge.FAILED)):
            with self.subTest(name):
                r = self.c4(self.L, retained)
                self.assertEqual(r["outcome"], want, r["reasons"])
                self.assertEqual(self.c4(judge.VALUES, retained)["outcome"], want)

    def c2(self, v, allocated, reclaimable):
        from r110.tests import test_driver as tdr
        S, R, tl = tdr.C2().build()
        for x in S:
            vals = x["values"]
            if 'arca_node_capacity_bytes{kind="allocated"}' in vals:
                vals['arca_node_capacity_bytes{kind="allocated"}']["value"] = allocated
                vals['arca_node_capacity_bytes{kind="reclaimable"}']["value"] = reclaimable
        return judge.c2(S, R, tl, v, ["node0", "node1"])

    def test_c2_at_s_bytes(self):
        seg2 = 2 * judge.VALUES["segment_bytes"]
        for allocated, reclaimable, s_want, l_want in (
                (4 * GIB, seg2, judge.PASSED, judge.PASSED),
                (4 * GIB, seg2 + 1, judge.PASSED, judge.FAILED),
                (4 * GIB, 400 * self.MB, judge.PASSED, judge.FAILED),
                (4 * GIB, 430 * self.MB, judge.FAILED, judge.FAILED),
                (GIB // 2, seg2 + 1, judge.FAILED, judge.FAILED)):
            with self.subTest(allocated=allocated, reclaimable=reclaimable):
                # S's limit unchanged: 10 % of the node's allocated bytes.
                self.assertEqual(self.c2(judge.VALUES, allocated, reclaimable)["outcome"], s_want)
                self.assertEqual(self.c2(self.L, allocated, reclaimable)["outcome"], l_want)

    def test_any_other_combination_refused(self):
        for over in ({"allotment_bytes": 8 * GIB}, {"limits_basis_bytes": GIB},
                     {"allotment_bytes": 8 * GIB, "limits_basis_bytes": 8 * GIB},
                     {"allotment_bytes": 768 << 20}):
            v = dict(judge.VALUES, **over)
            with self.subTest(over=over):
                for f in (lambda: judge.limits_basis(v), lambda: judge.judge([], [], {}, values=over),
                          lambda: judge.judge_m([], [], {}, values=over),
                          lambda: self.c4(v, lambda i, h: 4 * GIB), lambda: self.c2(v, 4 * GIB, 0)):
                    with self.assertRaisesRegex(ValueError, "L-T13"):
                        f()
        self.assertEqual(judge.limits_basis(judge.VALUES), GIB)
        self.assertEqual(judge.limits_basis(self.L), GIB)


class Values(Base):
    """L-T6: each of L's values refused when it is not the plan's."""

    def refused(self, lb, change, text):
        cfg = self.raw(lb)
        change(cfg)
        why = self.why(cfg)
        self.assertIsNotNone(why, text)
        self.assertRegex(why or "", text)

    def test_the_allotment_is_8_gib(self):
        for lb in ("m1", "cap1", "s1"):
            with self.subTest(lb=lb):
                self.refused(lb, lambda c: c["settings"].update(allotment_bytes=GIB), "allotment_bytes")
        self.assertEqual(c3.run_settings(c3.CAMPAIGN_L)["allotment_bytes"], 8 * GIB)
        self.assertEqual(c3.run_settings(c3.CAMPAIGN7)["allotment_bytes"], GIB)

    def test_lms_work(self):
        self.assertEqual(c3.SCALE_L["m_settings"], {"m_fill1": 99_999, "m_fill2": 100_000, "m_delete": 70_000,
                                                     "churn_seconds": 600})
        for name, v in (("m_fill1", 9_999), ("m_fill2", 100_001), ("m_delete", 7_000), ("churn_seconds", 1200)):
            with self.subTest(name=name):
                self.refused("m1", lambda c: c["settings"].update({name: v}), name)
        with mock.patch.dict(c3.SCALE_L, m_max=(199_999, 100_000, 200_000)):
            self.refused("m1", lambda c: None, "199999 objects")
        with mock.patch.dict(c3.SCALE_L, m_max=(200_000, 72_999, 200_000)):
            self.refused("m1", lambda c: None, "72999 deletes")
        self.refused("m1", lambda c: c["limits"].update(max_live=200_001), "max_live")

    def test_ls_values_from_r_b(self):
        for lb in ("cap1", "s1"):
            with self.subTest(lb=lb):
                self.refused(lb, lambda c: c["settings"].update(d1=c["settings"]["d1"] + 1), "d1")
                self.refused(lb, lambda c: c["settings"].update(r_b=105_876), "outside")
                self.refused(lb, lambda c: c["limits"].update(max_live=1_228_081), "max_live")

    def test_the_budgets_limits(self):
        self.assertEqual(c3.ceilings_name(l_id("lm1")), "r110-l-m")
        for name in ("lcap1", "l1"):
            self.assertEqual(c3.ceilings_name(l_id(name)), "r110-l-s")
        m, s = budget.CEILINGS["r110-l-m"], budget.CEILINGS["r110-l-s"]
        self.assertEqual(s, {"rate_per_s": 100.0, "burst": 25, "concurrency": 32, "max_attempts": 3_900_000,
                             "max_body_bytes": 2 * GIB, "max_live": 1_320_000, "run_seconds": 20 * 3600})
        self.assertEqual(m, {"rate_per_s": 100.0, "burst": 25, "concurrency": 32, "max_attempts": 600_000,
                             "max_body_bytes": GIB, "max_live": 200_000, "run_seconds": 6 * 3600})
        cfg = driver.limit_ceilings(self.raw("s1"))
        self.assertEqual(cfg, s)
        for lb, ceil in (("m1", m), ("s1", s)):
            for name, v in ceil.items():
                with self.subTest(lb=lb, name=name):
                    self.refused(lb, lambda c: c["limits"].update({name: v * 2}), f"limit {name}")
        # The other campaigns keep r110-c3's.
        self.assertEqual(c3.ceilings_name(t7.c7_id("s1")), "r110-c3-s")

    def test_the_stage_and_run_maxima(self):
        want = {"1": 1800, "2": 1800, "3": 10800, "4": 19800, "5": 18000, "6": 6000, "7": 23400}
        self.assertEqual(c3.plan_stage_max_s(l_id("l1")), want)
        self.assertEqual(c3.plan_stage_max_s(t7.c7_id("s1")), c3.STAGE_MAX_S)
        for st, v in want.items():
            with self.subTest(stage=st):
                self.refused("s1", lambda c: c["stage_max_s"].update({st: v + 1}), f"stage {st} maximum")
        ok = self.raw("s1")
        ok["stage_max_s"]["3"] = 10_800
        self.assertIsNone(self.why(ok))
        self.assertEqual([c3.run_max_s(self.raw(lb)) for lb in ("m1", "cap1", "s1")], [6 * 3600, 20 * 3600, 20 * 3600])
        self.assertEqual(driver.stage_max(self.raw("s1"), "7"), 23400)

    def test_the_test_directories(self):
        for lb in ("m1", "s1"):
            with self.subTest(lb=lb):
                self.refused(lb, lambda c: c["stop_rules"].update(max_test_dir_bytes=46 * GIB + 1),
                             "8 GiB")
                ok = self.raw(lb)
                ok["stop_rules"]["max_test_dir_bytes"] = 46 * GIB
                self.assertIsNone(self.why(ok))

    def test_the_foundationdbs_memory_cache_and_traces(self):
        for lb in ("m1", "s1"):
            with self.subTest(lb=lb):
                self.refused(lb, lambda c: c.update(fdb_memory="4GiB"), "fdb_memory")
                self.refused(lb, lambda c: c.pop("fdb_cache_memory"), "fdb_cache_memory")
        for v in (None, "1GiB", "7GiB", "4 GiB", 4 << 30):
            with self.subTest(v=v):
                self.refused("cap1", lambda c: c.update(fdb_max_logs=v), "fdb_max_logs")
        for v in ("2GiB", "6GiB", "3000MiB"):
            ok = self.raw("s1")
            ok["fdb_max_logs"] = v
            self.assertIsNone(self.why(ok), v)
            self.assertEqual(c3.fdb_max_logs(ok), v)
        self.refused("m1", lambda c: c.update(fdb_max_logs="4GiB"), "LCAP1's and L1's only")
        # Never above the FoundationDB directory's own cap.
        def small_cap(c):
            c["stop_rules"].update(fdb_dir_cap_bytes=3 * GIB, max_test_dir_bytes=43 * GIB)
            c["fdb_max_logs"] = "4GiB"
        self.refused("s1", small_cap, "directory's cap")
        ok = self.raw("s1")
        ok["stop_rules"].update(fdb_dir_cap_bytes=4 * GIB, max_test_dir_bytes=44 * GIB)
        ok["fdb_max_logs"] = "4GiB"
        self.assertIsNone(self.why(ok))
        self.assertEqual(c3.fdb_max_logs(self.raw("m1")), "2GiB")
        self.assertEqual(c3.fdb_max_logs({"run_id": t7.c7_id("s1")}), "2GiB")
        from r110 import remote
        for lb, want in (("m1", "2GiB"), ("s1", "4GiB")):
            c = remote.SshCluster(self.raw(lb), runner=lambda *a: (0, "", ""))
            self.assertEqual(c.fdb_trace_args(), ["--maxlogssize", want])

    def test_the_steps_rates(self):
        st = {x["stage"]: x["steps"] for x in driver.stages(self.raw("s1"))}
        self.assertEqual([x.get("rate") for x in st["3"]], [None, 100, None])
        self.assertEqual([x.get("rate") for x in st["4"]], [100, 50, None])
        self.assertEqual(st["5"][1]["rate"], 100)
        m = {x["stage"]: x["steps"] for x in driver.stages(self.raw("m1"))}
        self.assertEqual([m["3"][1]["rate"], m["4"][0]["rate"], m["5"][0]["rate"]], [100, 100, 100])
        c7 = {x["stage"]: x["steps"] for x in driver.stages(t3.s_cfg(t7.c7_id("s1"), r_b=106_000))}
        self.assertEqual([c7["3"][1]["rate"], c7["4"][0]["rate"], c7["4"][1]["rate"], c7["5"][1]["rate"]],
                         [20, 20, 10, 20])
        for name in ("d1", "drain", "m"):
            self.assertEqual(c3.step_rate(self.raw("s1"), name), 100)
            self.assertEqual(c3.step_rate({"run_id": t7.c7_id("s1")}, name), 20)

    def bare_run(self, lb, sent):
        """A ``driver.Run`` of ``lb`` with nothing but its steps: every step it
        runs recorded in ``sent`` and acknowledged, C2's and C3a's waits and
        the judge stubbed."""
        class Clock:
            t = 0.0

            def monotonic(self):
                return self.t

            def wall_ms(self):
                return int(self.t * 1000)

            def sleep(self, x):
                self.t += x

        class C:
            def send_step(self, step):
                return 1

            def step_done(self, n):
                pass

            def wait_step(self, n, deadline):
                return {"counts": {}}

            def stage4_keys(self):
                return ["p000000"]

            def samples(self):
                return []

            def ledger_records(self):
                return [{"type": "intent", "op_id": 1, "attempt": 1, "op": "PUT", "stage": "5", "kind": "probe",
                         "key": "q000000", "wall_ms": 1},
                        {"type": "outcome", "op_id": 1, "attempt": 1, "result": "ack", "wall_ms": 2}]

            def gateways(self):
                return ["gateway0"]

        r = object.__new__(driver.Run)
        r.cfg, r.c, r.clock, r.poll_s, r.offset_ms = self.raw(lb), C(), Clock(), 1.0, 0
        r.tl = {"5": {}}
        r.run_step = lambda step, deadline: sent.append(step) or {"counts": {"op-DELETE-ack": len(step["keys"])}}
        r._stopped = lambda stage: False
        r.wait = lambda stage, deadline, cond: False
        r._admission = lambda samples, n: True
        return r

    def test_the_steps_sent_at_ls_rates(self):
        """The deletes the driver builds when it runs them (LM's, stage 5's and
        its tail's), not only the stages' descriptions."""
        sent = []
        self.bare_run("m1", sent).m5({"steps": []}, 10 ** 9)
        sent_s = []
        run = self.bare_run("s1", sent_s)
        with mock.patch.object(judge, "c3a", lambda *a, **k: {"outcome": judge.PASSED}):
            self.assertTrue(run.s5({"steps": [{"kind": "probe"}, {}]}, 10 ** 9))
        self.assertEqual([(x["stage"], x["rate"]) for x in sent], [("5", 100)])
        self.assertEqual([(x["stage"], x["rate"]) for x in sent_s], [("5", 100), ("5-tail", 100)])
        self.assertEqual(sent_s[1]["keys"], ["q000000"])

    def test_the_guard_keeps_its_floor(self):
        from r110 import guard
        for name in ("r110-l-m", "r110-l-s"):
            base = ["--run-dir", "/x", "--heartbeat", "/x/h", "--data-dir", "/x", "--campaign", name,
                    "--max-seconds", str(budget.CEILINGS[name]["run_seconds"])]
            with mock.patch.object(guard.Guard, "__init__", lambda *a, **k: None), \
                    mock.patch.object(guard.Guard, "run", lambda self, cmd: 0), \
                    mock.patch("sys.stderr", new_callable=io.StringIO):
                for extra in (["--min-free-gib", "9", "--min-free-pct", "20"], ["--min-free-gib", "10",
                                                                                "--min-free-pct", "19"]):
                    with self.subTest(name=name, extra=extra), self.assertRaises(SystemExit):
                        guard.main(["run", *base, *extra, "--", "true"])
                self.assertEqual(guard.main(["run", *base, "--min-free-gib", "10", "--min-free-pct", "20", "--",
                                             "true"]), 0)

    def test_the_planned_attempts(self):
        self.assertEqual(c3.planned_attempts(self.raw("s1")), 3_477_600)
        self.assertEqual(c3.planned_attempts(self.raw("cap1")), 3_477_600)
        self.assertEqual(c3.planned_attempts(self.raw("m1")), 484_340)
        # At the band's top it still fits the 3.9 x 10^6 (about 4.4 % for
        # retries, r110-l-design.md §5.2).
        top = self.raw("s1")
        top["settings"].update(r_b=1_100_000, **{k: v for k, v in c3.s_values(1_100_000, c3.CAMPAIGN_L).items()
                                                if k != "max_live"})
        self.assertIsNone(self.why(top))
        self.assertLess(c3.planned_attempts(top), 3_900_000 / 1.04)
        self.refused("s1", lambda c: c["limits"].update(max_attempts=3_477_599), "planned attempts 3477600")
        ok = self.raw("s1")
        ok["limits"]["max_attempts"] = 3_477_600
        self.assertIsNone(self.why(ok))
        self.refused("m1", lambda c: c["limits"].update(max_attempts=484_339), "planned attempts 484340")


class StartHours(Base):
    """D19: r110-l's runs start between 06:45Z and 08:30Z."""

    def at(self, h, m, s=0):
        return datetime.datetime(2027, 1, 1, h, m, s, tzinfo=datetime.timezone.utc)

    def test_the_window(self):
        rid = l_id("l1")
        for t, ok in (((6, 44, 59), False), ((6, 45), True), ((8, 30), True), ((8, 30, 1), False),
                      ((0, 0), False), ((23, 59, 59), False), ((7, 30), True)):
            with self.subTest(t=t):
                self.assertEqual(c3.start_problem(rid, self.at(*t)) is None, ok)
        self.assertIn("D19", c3.start_problem(rid, self.at(5, 0)))
        self.assertIsNotNone(c3.start_problem(rid, self.at(8, 30).replace(microsecond=1)))
        # The whole run, its drain and its collection end by 06:30Z the next day.
        full = 20 * 3600 + 1800 + 5400
        self.assertIsNone(c3.start_problem(rid, self.at(8, 30), full))
        self.assertIn("may end after", c3.start_problem(rid, self.at(8, 30), full + 1))
        self.assertIn("may end after", c3.start_problem(rid, self.at(7, 0), full + 3 * 3600))
        jst = datetime.timezone(datetime.timedelta(hours=9))
        self.assertIsNone(c3.start_problem(rid, datetime.datetime(2027, 1, 1, 16, 0, tzinfo=jst)))
        for other in (t7.c7_id("s1"), "r110-c3-s1-20270101T000000Z"):
            self.assertIsNone(c3.start_problem(other, self.at(3, 0)))

    def test_the_driver_refuses_a_run_outside_it(self):
        p = os.path.join(self.tmp.name, "l1.json")
        with open(p, "w") as f:
            json.dump(self.raw("s1"), f)

        def factory(cfg):
            raise AssertionError("a cluster outside D19's hours")
        # The collection's deadline at its maximum still ends a 20 h run
        # started at 08:30Z inside D19's hours; a longer one is refused.
        for when, why, more in ((self.at(5, 0), "D19", []), (self.at(7, 0), None, []),
                                (self.at(8, 30), None, ["--collect-deadline", "5400"]),
                                (self.at(8, 0), "--collect-deadline of at most 5400 s",
                                 ["--collect-deadline", "5401"])):
            for command in ("run", "preflight"):
                with self.subTest(when=when, command=command), mock.patch("sys.stderr", new_callable=io.StringIO) as err:
                    rc = driver.main([command, p, "--approval", os.path.join(self.tmp.name, "none.json"),
                                      "--execute", "--evidence", self.root, "--log-cap", "2G",
                                      "--log-total-cap", "10G", *more], now=when, cluster_factory=factory)
                    self.assertEqual(rc, 2)
                    for x in ("D19", "--collect-deadline"):
                        self.assertEqual(x in err.getvalue(), command == "run" and why is not None and x in why,
                                         err.getvalue())
        # The window is asked for the whole run: its maximum, the drain and
        # the collection's deadline (at the deadline's maximum no start in
        # the hours can pass 06:30Z, so only the duration given shows it).
        real, seen = c3.start_problem, []

        def start_problem(rid, now, duration_s=0):
            seen.append(duration_s)
            return real(rid, now, duration_s)
        for more, deadline in (([], 5400), (["--collect-deadline", "600"], 600)):
            seen.clear()
            with self.subTest(deadline=deadline), mock.patch.object(c3, "start_problem", start_problem), \
                    mock.patch("sys.stderr", new_callable=io.StringIO):
                driver.main(["run", p, "--approval", os.path.join(self.tmp.name, "none.json"), "--execute",
                             "--evidence", self.root, "--log-cap", "2G", "--log-total-cap", "10G", *more],
                            now=self.at(7, 0), cluster_factory=factory)
                self.assertEqual(seen, [20 * 3600 + driver.DRAIN_OBSERVE_S + deadline])


class Reached(Exception):
    pass


class Collection(Base):
    """L-T9: the collection's limits and deadline at L's scale."""

    def main(self, cfg, command, *args, validate=None):
        p = os.path.join(self.tmp.name, "cfg.json")
        with open(p, "w") as f:
            json.dump(cfg, f)
        def factory(cfg):
            raise Reached
        with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            try:
                rc = driver.main([command, p, "--approval", os.path.join(self.tmp.name, "none.json"), "--execute",
                                  "--evidence", cfg["evidence_root"], *args],
                                 now=datetime.datetime(2027, 1, 1, 7, 0, tzinfo=datetime.timezone.utc),
                                 cluster_factory=factory)
            except Reached:
                rc = None
        return rc, err.getvalue()

    def test_the_log_limits(self):
        # MiB: LM r110-c7's, LCAP1 and L1 L's.
        for lb, (cap_m, total_m) in (("m1", (256, 3072)), ("cap1", (2048, 10240)), ("s1", (2048, 10240))):
            cfg = self.raw(lb)
            for command in ("run", "collect", "teardown"):
                for caps, refused in (((cap_m, total_m), False), ((cap_m - 1, total_m), True),
                                      ((cap_m, total_m - 1), True)):
                    with self.subTest(lb=lb, command=command, caps=caps):
                        rc, err = self.main(cfg, command, "--log-cap", f"{caps[0]}M", "--log-total-cap",
                                            f"{caps[1]}M")
                        self.assertEqual("needs --log-cap of at least" in err, refused, err)
                        if refused:
                            self.assertEqual(rc, 2)
                            self.assertIn(f"at least {cap_m}M and --log-total-cap of at least {total_m}M", err)

    def test_the_deadline(self):
        for lb in ("m1", "cap1", "s1"):
            cfg = self.raw(lb)
            caps = ("256M", "3G") if lb == "m1" else ("2G", "10G")
            for command in ("run", "collect", "teardown"):
                for deadline, refused in ((None, False), ("5400", False), ("60", False), ("5400.5", True),
                                          ("10800", True)):
                    with self.subTest(lb=lb, command=command, deadline=deadline):
                        more = ["--collect-deadline", deadline] if deadline else []
                        rc, err = self.main(cfg, command, "--log-cap", caps[0], "--log-total-cap", caps[1], *more)
                        self.assertEqual("--collect-deadline of at most 5400 s" in err, refused, err)
                        if refused:
                            self.assertEqual(rc, 2)
        # Another campaign's deadline is its own: past this check, to its
        # approval.
        c7 = t7.Base("run")
        c7.setUp()
        self.addCleanup(c7.tmp.cleanup)
        rc, err = self.main(c7.raw("cap1"), "collect", "--log-cap", "256M", "--log-total-cap", "3G",
                            "--collect-deadline", "10800")
        self.assertNotIn("--collect-deadline", err)
        self.assertIn("approval unreadable", err)

    def test_collection_time(self):
        man = {"attempt": 1, "complete": True, "started_wall_ms": 1_000, "ended_wall_ms": 61_000,
               "files": [{"path": "a", "saved_bytes": 10}, {"path": "b", "saved_bytes": 5},
                         {"path": "c", "link": "x"}, {"path": "d", "saved_bytes": 7, "host": "gone"}]}
        self.assertEqual(driver.collection_time(man), {"attempt": 1, "complete": True, "started_wall_ms": 1_000,
                                                       "ended_wall_ms": 61_000, "seconds": 60.0, "bytes": 15})
        for change, key in (({"ended_wall_ms": 500}, "seconds"), ({"started_wall_ms": None}, "seconds"),
                            ({"ended_wall_ms": 61_000.5}, "seconds"),
                            ({"files": [{"path": "a", "saved_bytes": None}]}, "bytes"),
                            ({"files": [{"path": "a"}]}, "bytes")):
            with self.subTest(change):
                self.assertIsNone(driver.collection_time(dict(man, **change))[key])
        self.assertEqual(driver.collection_time(dict(man, complete=False))["complete"], False)
        self.assertEqual(driver.collection_time(None), {"attempt": None, "complete": False, "seconds": None,
                                                        "bytes": None})
        self.assertEqual(c3.TIMED_COLLECTION, (c3.CAMPAIGN_L,))
        self.assertEqual((c3.MIN_LOG_CAP_L, c3.MIN_LOG_TOTAL_L, c3.COLLECT_MAX_L), (2 << 30, 10 << 30, 5400))
        # The deadline's maximum is the collection row 11 takes in D19's window.
        self.assertEqual(c3.COLLECT_MAX_L, c3.COLLECT_S7)


class GcLimits(unittest.TestCase):
    """L-T10 (r110-l-design.md §5.5): H's GC snapshot and backlog gauge at
    L's queue sizes. The snapshot counts each range up to 10,000 (truncated
    above it; at L a steady delete rate before a base holds about 60,000):
    the cohort accounting takes no truncated snapshot and a base an older
    one or none (``test_accounting.SnapshotCap``), the M points none
    (``driver._snapshot_quiet``). The gauge counts up to 200,000 (exact
    below it, a lower bound at it; H exports no sign of its truncation):
    the tools read it only against 0, which the cap leaves exact (each
    site's test at 200,000 in its own module; a value printed at the cap,
    in a CAP base's or C2's reasons, is at least that; the backlog's bytes,
    capped alike, are only sampled). A product change of either, or another
    read of the gauge, needs this reviewed again; the pin below counts the
    family's literal name only (a read through a constant is not seen)."""

    ROOT = os.path.join(os.path.dirname(__file__), "..", "..", "..", "..")
    TOOLS = os.path.join(os.path.dirname(__file__), "..")

    def src(self, path):
        p = os.path.join(self.ROOT, path)
        if not os.path.exists(p):
            self.skipTest(f"{path} not in this checkout")
        with open(p, encoding="utf-8") as f:
            return f.read()

    def test_hs_caps(self):
        s = self.src("crates/controller/src/process.rs")
        for line in ("const GC_BACKLOG_CAP: usize = 200_000;", "const GC_SNAPSHOT_CAP: usize = 10_000;",
                     "const GC_SNAPSHOT_CHECK: usize = 256;",
                     "arca_lake_metadata::ops::gc::backlog_bytes(meta, GC_BACKLOG_CAP)",
                     "arca_lake_metadata::ops::gc::queue_counts(meta, GC_SNAPSHOT_CAP, GC_SNAPSHOT_CHECK)",
                     ".store(b.entries as u64, Ordering::Relaxed);"):
            self.assertIn(line, s)
        g = self.src("crates/metadata/src/ops/gc.rs")
        for line in ("retired: retired.len().min(cap),", "pending: pending.min(cap),",
                     "truncated: retired.len() > cap || pending > cap,",
                     "for (k, _) in retired.iter().take(check.min(cap)) {", "while out.entries < cap {"):
            self.assertIn(line, g)
        self.assertIn("truncated: q.truncated,", self.src("crates/controller/src/metrics.rs"))

    def test_the_gauge_read_only_against_zero(self):
        reads = {}
        for name in sorted(os.listdir(self.TOOLS)):
            if name.endswith(".py"):
                with open(os.path.join(self.TOOLS, name), encoding="utf-8") as f:
                    n = f.read().count('"arca_controller_gc_backlog"')
                if n:
                    reads[name] = n
        # Each: the families sampled or required, or a test against 0.
        self.assertEqual(reads, {"campaign.py": 1, "cap.py": 2, "driver.py": 2, "judge.py": 3, "remote.py": 1})
        tests = {"campaign.py": ['value("controller", "arca_controller_gc_backlog", p) != 0:'],
                 "cap.py": ["    if backlog != 0 or any(p != 0 for p in base_pending.values()):"],
                 "driver.py": ['        g = self._fresh(s, "controller", "arca_controller_gc_backlog")\n'
                               '        if g != 0:'],
                 "judge.py": ["    if gc != 0 or any(p != 0 for p in pend.values()):"] * 2 + ["    if gc0 > 0:"]}
        for name, lines in tests.items():
            with open(os.path.join(self.TOOLS, name), encoding="utf-8") as f:
                s = f.read()
            for line in set(lines):
                self.assertEqual(s.count(line), lines.count(line), (name, line))


class Approval(Base):
    def test_its_own_record_name_and_slots(self):
        cfg = self.cfg("m1")
        good = self.approval(cfg)
        self.assertEqual(good["campaign_run"], "lm1")
        c3.check_approval(good, cfg, self.tools)
        for bad, text in ((dict(good, campaign_run="m1"), "not for run lm1 of the r110-l campaign"),
                          (dict(good, campaign=c3.CAMPAIGN7), "not for run lm1"),
                          (dict(good, campaign_record=c3.C7_RECORD), "campaign_record"),
                          (dict(good, campaign_slot=5), r"campaign_slot: the slot \(1 to 4\)")):
            with self.subTest(bad=text), self.assertRaisesRegex(c3.Refused, text):
                c3.check_approval(bad, cfg, self.tools)
        c3.check_approval(dict(good, campaign_slot=4), cfg, self.tools)

    def test_lcap1_names_the_accounting_and_the_closure(self):
        cfg = self.cfg("cap1")
        good = self.approval(cfg, pre_lcap1_record="/x", pre_lcap1_record_sha256="0" * 64)
        self.assertEqual((good["campaign_run"], good["kind"]), ("lcap1", c3.CAP))
        c3.check_approval(good, cfg, self.tools)
        for field in ("cohort_accounting", "cohort_closure"):
            with self.subTest(field=field), self.assertRaisesRegex(c3.Refused, field):
                c3.check_approval({k: v for k, v in good.items() if k != field}, cfg, self.tools)


class Slots(Base):
    def test_lm1_then_lm2_only_after_an_lm1_not_complete(self):
        self.assertEqual(self.claim(self.cfg("m1"))["slot"], 1)
        self.finish(self.cfg("m1"), c3.INCOMPLETE)
        self.assertEqual(self.claim(self.cfg("m2"))["slot"], 2)
        self.assertEqual(self.by(), {"m1": l_id("lm1"), "m2": l_id("lm2")})

    def test_lm2_refused_after_a_complete_lm1(self):
        self.done("m1", c3.COMPLETE)
        self.refused(self.cfg("m2"), "m2 only after an M1 recorded as not Complete")

    def test_lcap1_on_its_check_and_l1_on_its_gate(self):
        self.done("m1", c3.COMPLETE)
        # LCAP1 on the check before it (test_l_gate), here its record unread.
        self.refused(self.cfg("cap1"), "the check before LCAP1: its record not read",
                     pre_lcap1_record="/nonexistent/pre.json", pre_lcap1_record_sha256="0" * 64)
        # L1 even where its slot were free: its gate takes a Complete LCAP1.
        with mock.patch.object(c3, "check_slot", lambda entries, rid, command, revised=False: 2):
            self.refused(self.cfg("s1"), "Complete LCAP1", gate_record="/x", gate_record_sha256="0" * 64,
                         cap_result_sha256="0" * 64)
        self.assertEqual(list(self.by()), ["m1"])

    def test_four_runs_at_most(self):
        with mock.patch.object(c3, "C5_MAX_RUNS", 1):
            self.done("m1", c3.INCOMPLETE)
            # r110-l's own maximum, not r110-c5's.
            self.assertEqual(self.claim(self.cfg("m2"))["slot"], 2)
        self.finish(self.cfg("m2"), c3.COMPLETE)
        with mock.patch.object(c3, "L_MAX_RUNS", 2), self.assertRaisesRegex(c3.Refused, "2 runs are used"):
            c3.check_slot(self.entries(), l_id("lcap1"), "run")

if __name__ == "__main__":
    unittest.main()
