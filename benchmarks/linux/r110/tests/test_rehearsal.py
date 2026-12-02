"""A rehearsal of M's stages at the host-smoke scale (r110-next-plan.md §15
"Rehearsal of M's stages", §13.1): its own ID (``r110-rh-m-<UTC>``), M's
stages with its own fixed counts, limits and waits, and never the attempt
ledger. A rehearsal can neither take nor skip a slot, nor write the
campaign's ledger; a run of the campaign can never take a rehearsal's
values or limits. Nothing here connects to a host."""

import contextlib
import datetime
import hashlib
import io
import json
import os
import tempfile
import unittest

from r110 import budget, campaign as c3, common, driver, evidence, judge
from r110.tests import test_c3 as t3

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXAMPLE_RH = os.path.join(HERE, "example-rh-m.json")
RID = "r110-rh-m-20270101T000000Z"


def smoke_ledger(path, run_id=RID, entry=7, attempt="1/3", result="", extra=()):
    rows = ["# host smoke ledger", "", "| # | when (UTC) | scenario | attempt | scope | HTTP attempts | objects | result |",
            "|---|---|---|---|---|---|---|---|"]
    rows += [f"| {i} | 2027-01-01 | earlier scenario | 1/3 | x | 0 | 0 | passed |" for i in range(1, entry)]
    rows += list(extra)
    rows.append(f"| {entry} | 2027-01-01 (recorded before start) | rehearsal of M's stages, {run_id} | {attempt} | own "
                f"area | <= 2000 | <= 500 | {result} |")
    with open(path, "w") as f:
        f.write("\n".join(rows) + "\n")


def rh_cfg(run_id=RID, smoke_ledger="/tmp/r110-rh-smoke-ledger.md"):
    """The example, naming the repository's example campaign configuration
    (its paths under /var/lib/r110-c3, /tmp/r110-c3-… and /mnt/data/r110-…)."""
    with open(EXAMPLE_RH) as f:
        cfg = json.load(f)
    cfg["run_id"] = run_id
    cfg["campaign_config"] = t3.EXAMPLE_M
    cfg["smoke_ledger"] = smoke_ledger
    return cfg


def rh_approval(cfg, tools, **kw):
    a = {"rehearsal": True, "smoke_ledger_entry": 7, "tools_sha256": tools,
         "binary": {k: cfg["binary"].get(k) for k in ("kind", "commit", "sha256", "record_sha256")}}
    a.update(kw)
    return a


class Ids(unittest.TestCase):
    def test_a_rehearsal_has_no_label_and_runs_ms_stages(self):
        self.assertTrue(c3.rehearsal(RID))
        self.assertIsNone(c3.label(RID))
        self.assertEqual((c3.kind(RID), c3.third(RID), c3.ceilings_name(RID)), ("m", "rh-m", "r110-rh-m"))
        for bad in ("r110-rh-m-20271301T000000Z", "r110-rh-s-20270101T000000Z", "r110-rh-m1-20270101T000000Z",
                    "r110-c3-rh-20270101T000000Z", "x" + RID):
            self.assertFalse(c3.rehearsal(bad), bad)
        # A campaign ID is never a rehearsal's.
        for lb in ("m1", "m2", "s1", "s2", "s3"):
            rid = f"r110-c3-{lb}-20270101T000000Z"
            self.assertFalse(c3.rehearsal(rid))
            self.assertEqual(c3.third(rid), lb)

    def test_the_stages_are_ms_with_the_rehearsals_counts(self):
        rh, m = driver.validate(rh_cfg()), driver.validate(t3.m_cfg())
        shape = lambda cfg: [(s["stage"], s["name"], [st["kind"] for st in s["steps"]]) for s in driver.stages(cfg)]  # noqa: E731
        self.assertEqual(shape(rh), shape(m))
        st = {s["stage"]: s for s in driver.stages(rh)}
        self.assertEqual(len(st["3"]["steps"][1]["keys"]), 99)
        self.assertEqual(len(st["4"]["steps"][0]["keys"]), 100)
        self.assertEqual(st["6"]["steps"][0]["seconds"], 60)
        self.assertEqual(sum(s["max_s"] for s in driver.stages(rh)), sum(c3.REHEARSAL_STAGE_MAX_S.values()))


class Values(unittest.TestCase):
    def test_the_example_is_valid_and_within_the_smoke_envelope(self):
        cfg = driver.validate(rh_cfg())
        lim = cfg["limits"]
        self.assertEqual(budget.CEILINGS["r110-rh-m"], dict(rate_per_s=20.0, burst=5, concurrency=4, max_attempts=2000,
                                                          max_body_bytes=128 << 20, max_live=500, run_seconds=1800))
        self.assertLessEqual(lim["max_attempts"], 2000)
        self.assertLessEqual(lim["max_body_bytes"], 128 << 20)
        self.assertLessEqual(lim["max_live"], 500)
        self.assertLessEqual(lim["run_seconds"], 1800)
        self.assertEqual(driver.run_max_s(cfg), 1800)
        # The smoke's shares fit, with something left for the main load.
        alloc = c3.allocation(cfg)
        self.assertEqual(sum(v["max_attempts"] for v in alloc.values()), 2000)
        self.assertGreater(alloc["main"]["max_attempts"], 800)

    def refused(self, cfg, text):
        with self.assertRaisesRegex(driver.ConfigError, text):
            driver.validate(cfg)

    def test_a_rehearsal_takes_only_its_own_values(self):
        for edit, text in (
                (lambda c: c.update(campaign="r110-c3"), "campaign"),
                (lambda c: c.update(attempt_ledger="/var/lib/r110-c3/attempts.jsonl"), "attempt_ledger"),
                (lambda c: c.pop("rehearsal_times"), "rehearsal_times"),
                (lambda c: c["rehearsal_times"].update(chain_s=60), "rehearsal_times"),
                (lambda c: c["settings"].update(m_fill2=1000), "m_fill2"),
                (lambda c: c["settings"].update(reclaim_retention_secs=600), "reclaim_retention_secs"),
                (lambda c: c["limits"].update(max_attempts=2001), "max_attempts"),
                (lambda c: c["limits"].update(max_live=501), "max_live"),
                (lambda c: c["limits"].update(run_seconds=1801), "run_seconds"),
                (lambda c: c["stage_max_s"].update({"3": 601}), "stage 3"),
                (lambda c: c["remote"].update(run_dir="/mnt/data/r110-c3-m2-20270101T000000Z/run"), "own area"),
                (lambda c: c["stop_rules"]["guard"].update(min_free_pct=10), "min_free_pct")):
            cfg = rh_cfg()
            edit(cfg)
            self.refused(cfg, text)

    def test_a_run_of_the_campaign_never_takes_a_rehearsals_values(self):
        for edit, text in (
                (lambda c: c.update(rehearsal_times=dict(c3.REHEARSAL_TIMES)), "rehearsal_times"),
                (lambda c: c["settings"].update(reclaim_retention_secs=60), "reclaim_retention_secs"),
                (lambda c: c["settings"].update(m_fill1=99, m_fill2=100, m_delete=60, churn_seconds=60,
                                                churn_rate=1), "m_fill1|churn_rate"),
                (lambda c: c.update(campaign="r110-rh"), "campaign"),
                (lambda c: c["stage_max_s"].update({"9": 1}), "stages 1 to 7")):
            cfg = t3.m_cfg()
            edit(cfg)
            self.refused(cfg, text)
        # A rehearsal's configuration under a campaign ID: refused.
        cfg = rh_cfg("r110-c3-m2-20270101T000000Z")
        self.refused(cfg, "campaign|rehearsal_times")
        # And the campaign's limits and waits are never the rehearsal's.
        self.assertEqual(c3.ceilings_name("r110-c3-m2-20270101T000000Z"), "r110-c3-m")
        for cfg in (driver.validate(t3.m_cfg()), driver.validate(t3.s_cfg())):
            self.assertIsNone(c3.times(cfg))


class EvidenceRoot(unittest.TestCase):
    """A rehearsal's evidence root is never the campaign's, nor inside or
    around it; a campaign run's never a rehearsal's."""

    def test_the_roots_stay_apart(self):
        with tempfile.TemporaryDirectory() as d:
            camp = os.path.join(d, "r110-c3")
            os.makedirs(os.path.join(camp, "evidence"))
            with open(os.path.join(camp, "attempts.jsonl"), "w") as f:
                f.write("x\n")
            ok = os.path.join(d, "r110-rh-evidence")
            self.assertIsNone(c3.rehearsal_root_problem(ok))  # a sibling of the campaign's
            for bad, text in ((os.path.join(camp, "evidence"), "r110-rh"),
                              (os.path.join(camp, "r110-rh-evidence"), "inside the campaign"),
                              (os.path.join(camp, "evidence", "r110-rh-x"), "inside the campaign"),
                              ("relative/r110-rh", "absolute")):
                self.assertRegex(c3.rehearsal_root_problem(bad) or "", text, bad)
            # Above a ledger (a directory holding attempts.jsonl): refused.
            other = os.path.join(d, "other")
            os.makedirs(os.path.join(other, "attempts.jsonl.heads"))
            self.assertRegex(c3.rehearsal_root_problem(os.path.join(other, "r110-rh-ev")) or "", "attempt ledger")
            # Around the campaign's (it holds its evidence or ledger): refused.
            around = os.path.join(d, "r110-rh-around")
            os.makedirs(os.path.join(around, "x", "r110-c3-m1-20270101T000000Z"))
            self.assertRegex(c3.rehearsal_root_problem(around) or "", "campaign's attempt ledger or evidence")
            cfg = rh_cfg()
            cfg["evidence_root"] = os.path.join(camp, "evidence")
            with self.assertRaisesRegex(driver.ConfigError, "evidence_root"):
                driver.validate(cfg)
        # A campaign run with a rehearsal's root or ledger: refused.
        for name, v in (("evidence_root", "/var/lib/r110-rh-evidence"),
                        ("attempt_ledger", "/var/lib/r110-rh-evidence/attempts.jsonl")):
            cfg = t3.m_cfg()
            cfg[name] = v
            with self.assertRaisesRegex(driver.ConfigError, name):
                driver.validate(cfg)


class SmokeLedger(unittest.TestCase):
    """§13.1: the approval's entry is a row of the host-smoke ledger, this
    rehearsal's, at most attempt 3/3, without a result before the start."""

    def test_the_entry_is_checked_against_the_file(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "ledger.md")
            smoke_ledger(p)
            c3.check_smoke_ledger(p, 7, RID)
            smoke_ledger(p, result="pending")
            c3.check_smoke_ledger(p, 7, RID)
            for kw, entry, text in (({}, 8, "no such row"), ({"run_id": "r110-rh-m-20270102T000000Z"}, 7, "scenario"),
                                    ({"attempt": "4/3"}, 7, "attempt"), ({"attempt": "1"}, 7, "attempt"),
                                    ({"result": "passed"}, 7, "result already"),
                                    ({"extra": [f"| {i} | x | rehearsal of M's stages, r110-rh-m-2027010{i}T000000Z | "
                                                "1/3 | x | 0 | 0 | done |" for i in (1, 2, 3)]}, 7, "more than 3")):
                smoke_ledger(p, **kw)
                with self.assertRaisesRegex(c3.Refused, text, msg=kw):
                    c3.check_smoke_ledger(p, entry, RID)
            with self.assertRaisesRegex(c3.Refused, "unreadable"):
                c3.check_smoke_ledger(os.path.join(d, "none.md"), 7, RID)


class Disjoint(unittest.TestCase):
    """A rehearsal names the campaign's configuration and stays apart from
    its evidence root, attempt ledger, operator directory and run paths."""

    def test_overlaps_with_the_named_campaign_are_refused(self):
        with tempfile.TemporaryDirectory() as d:
            camp = t3.m_cfg()
            camp.update(evidence_root=os.path.join(d, "c", "ev"), attempt_ledger=os.path.join(d, "c", "attempts.jsonl"),
                        local_dir=os.path.join(d, "c", "op"))
            cp = os.path.join(d, "camp.json")
            with open(cp, "w") as f:
                json.dump(camp, f)
            def cfg(**kw):
                c = rh_cfg()
                c.update(campaign_config=cp, evidence_root=os.path.join(d, "r110-rh-ev"),
                         local_dir=os.path.join(d, "rh-op"), smoke_ledger=os.path.join(d, "smoke.md"))
                c.update(kw)
                return c
            self.assertIsNone(c3.rehearsal_paths_problem(cfg()))
            driver.validate(cfg())
            for kw, text in (({"evidence_root": os.path.join(d, "c", "ev", "r110-rh-x")}, "overlap"),
                             ({"local_dir": os.path.join(d, "c")}, "overlap"),
                             ({"local_dir": os.path.join(d, "c", "op")}, "overlap"),
                             ({"smoke_ledger": os.path.join(d, "c", "smoke.md")}, "overlap"),
                             ({"campaign_config": os.path.join(d, "none.json")}, "unreadable"),
                             ({"campaign_config": "relative.json"}, "absolute"),
                             ({"smoke_ledger": "smoke.md"}, "absolute")):
                self.assertRegex(c3.rehearsal_paths_problem(cfg(**kw)) or "", text, kw)
                with self.assertRaises(driver.ConfigError, msg=kw):
                    driver.validate(cfg(**kw))
            # Remote: the run's directories and the binary's, against the
            # campaign run's.
            for k, v in (("run_dir", camp["remote"]["run_dir"] + "/x"),
                         ("fdb_data", os.path.dirname(camp["remote"]["run_dir"])),
                         ("binary_path", os.path.join(os.path.dirname(camp["remote"]["binary_path"]), "arca-lake-0"
                                                      + "0" * 39))):
                c = cfg()
                c["remote"] = dict(c["remote"], **{k: v})
                self.assertRegex(c3.rehearsal_paths_problem(c) or "", "remote .* overlap", k)
            # A configuration that is not a campaign run's: refused.
            with open(cp, "w") as f:
                json.dump(rh_cfg(), f)
            self.assertRegex(c3.rehearsal_paths_problem(cfg()) or "", "a run of the campaign")
        # A campaign run never names these.
        for name in ("campaign_config", "smoke_ledger"):
            c = t3.m_cfg()
            c[name] = "/x/y"
            with self.assertRaisesRegex(driver.ConfigError, name):
                driver.validate(c)


class Ledger(unittest.TestCase):
    """A rehearsal never takes, skips or writes a slot."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = os.path.join(self.tmp.name, "evidence")
        os.makedirs(self.root)
        os.makedirs(os.path.join(self.tmp.name, "c3"))
        self.ledger = os.path.join(self.tmp.name, "c3", "attempts.jsonl")
        self.rh_root = os.path.join(self.tmp.name, "r110-rh-evidence")
        c3.init(self.ledger, "2027-01-01T00:00:00+00:00")
        self.tools = evidence.tools_sha256()["tree"]

    def tearDown(self):
        self.tmp.cleanup()

    def snapshot(self):
        out = {}
        for d, _, files in os.walk(self.tmp.name):
            for f in files:
                p = os.path.join(d, f)
                if not p.startswith((self.root, self.rh_root)):
                    with open(p, "rb") as fh:
                        out[p] = fh.read()
        return out

    def test_no_claim_and_no_verdict_line_for_a_rehearsal(self):
        cfg = driver.validate(rh_cfg())
        cfg = dict(cfg, attempt_ledger=self.ledger)  # as if someone tried
        before = self.snapshot()
        with self.assertRaisesRegex(c3.Refused, "no slot"):
            c3.claim(cfg, "run", rh_approval(cfg, self.tools), self.tools, "a" * 64, "2027-01-01T00:00:00+00:00",
                     self.root)
        with open(os.path.join(self.tmp.name, "result.json"), "w") as f:
            json.dump({"outcome": c3.COMPLETE}, f)
        with self.assertRaisesRegex(c3.Refused, "no verdict"):
            c3.record_verdict(cfg, c3.COMPLETE, os.path.join(self.tmp.name, "result.json"))
        os.remove(os.path.join(self.tmp.name, "result.json"))
        self.assertEqual(self.snapshot(), before)
        # A rehearsal's evidence beside the campaign's never counts as a run.
        os.makedirs(os.path.join(self.root, RID))
        with open(os.path.join(self.root, RID + ".preflight.json"), "w") as f:
            f.write("{}")
        entries, _ = c3.read(self.ledger, self.root)
        self.assertEqual(c3.runs(entries), {})
        self.assertEqual(c3.check_slot(entries, "r110-c3-m1-20270101T000000Z", "preflight"), 1)

    def test_the_ledger_commands_refuse_a_rehearsal(self):
        p = os.path.join(self.tmp.name, "rh.json")
        cfg = rh_cfg()
        cfg["evidence_root"] = self.rh_root
        with open(p, "w") as f:
            json.dump(cfg, f)
        before = self.snapshot()
        for cmd in ("init-ledger", "close", "repair-orphan-sidecar", "build-candidate"):
            with contextlib.redirect_stderr(io.StringIO()) as err:
                rc = driver.main([cmd, p] + (["--execute"] if cmd == "build-candidate" else []))
            self.assertEqual(rc, 2, (cmd, err.getvalue()))
        self.assertEqual(self.snapshot(), before)

    def test_a_rehearsals_preflight_never_touches_the_ledger(self):
        sl = os.path.join(self.tmp.name, "smoke-ledger.md")
        smoke_ledger(sl)
        cfg = rh_cfg(smoke_ledger=sl)
        cfg["evidence_root"] = self.rh_root
        cfg["fdb_memory"] = "3GiB"
        cfg["local_dir"] = os.path.join(self.tmp.name, "operator")
        p = os.path.join(self.tmp.name, "rh.json")
        with open(p, "w") as f:
            json.dump(cfg, f)
        with open(p, "rb") as f:
            sha = hashlib.sha256(f.read()).hexdigest()
        ap = os.path.join(self.tmp.name, "approval.json")
        a = rh_approval(cfg, self.tools, config_sha256=sha, scope=["preflight", "run", "collect", "teardown"],
                        window_start="2027-01-01T00:00:00+00:00", window_end="2027-01-01T08:00:00+00:00",
                        approved_by="test")
        with open(ap, "w") as f:
            json.dump(a, f)
        calls = []

        class Cluster:
            def __init__(self, cfg):
                pass

            def preflight(self):
                calls.append("preflight")
                return {"space": {"ok": True}}

        now = datetime.datetime.fromisoformat("2027-01-01T01:00:00+00:00")
        before = self.snapshot()
        with contextlib.redirect_stdout(io.StringIO()):
            rc = driver.main(["preflight", p, "--approval", ap, "--execute"], now=now, cluster_factory=Cluster)
        self.assertEqual((rc, calls), (0, ["preflight"]))
        self.assertTrue(os.path.exists(os.path.join(self.rh_root, RID + ".preflight.json")))
        self.assertEqual(self.snapshot(), before)
        # A campaign run's fields in a rehearsal's approval: refused before
        # any contact.
        for extra in ({"campaign_slot": 1}, {"ledger_anchor": {"seq": 1, "sha256": "0" * 64}},
                      {"campaign": "r110-c3"}, {"rehearsal": False}, {"smoke_ledger_entry": 0},
                      {"tools_sha256": "e" * 64}, {"smoke_ledger_entry": 99}):
            with open(ap, "w") as f:
                json.dump(dict(a, **extra), f)
            with contextlib.redirect_stderr(io.StringIO()) as err:
                rc = driver.main(["preflight", p, "--approval", ap, "--execute"], now=now, cluster_factory=Cluster)
            self.assertEqual(rc, 2, extra)
            self.assertIn("not approved", err.getvalue())
        self.assertEqual(calls, ["preflight"])

    def test_a_rehearsals_approval_never_approves_a_campaign_run(self):
        cfg = driver.validate(t3.m_cfg())
        a = rh_approval(cfg, self.tools)
        with self.assertRaises(c3.Refused):
            c3.check_approval(a, cfg, self.tools)
        with self.assertRaisesRegex(c3.Refused, "not a rehearsal"):
            c3.check_rehearsal_approval(a, cfg, self.tools)
        # A campaign approval carrying "rehearsal": refused.
        full = dict(t3.binary_approval(cfg), campaign=c3.CAMPAIGN, campaign_run="m1", tools_sha256=self.tools,
                    plan_commit="1" * 40, shard_bytes_per_object=1536, ledger_anchor={"seq": 1, "sha256": "0" * 64},
                    campaign_slot=1)
        c3.check_approval(full, cfg, self.tools)
        with self.assertRaisesRegex(c3.Refused, "rehearsal"):
            c3.check_approval(dict(full, rehearsal=True), cfg, self.tools)


class Engine(t3.MRun):
    """M's engine on a rehearsal: its waits, its flag, no ledger."""

    def setUp(self):
        super().setUp()
        cfg = rh_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        self.cfg = driver.validate(cfg)

    def test_the_rehearsal_runs_ms_stages_with_its_waits(self):
        res, ev, c = self.run_m()
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        self.assertTrue(tl["rehearsal"])
        self.assertEqual([p["live"] for p in tl["m_points"]], [0, 100, 200])
        # The chain's wait is the rehearsal's (180 s), not the plan's 1,500 s.
        self.assertGreaterEqual(tl["6"]["quiet_ms"] - tl["6"]["deletes_done_ms"], 180_000)
        self.assertLess(tl["6"]["quiet_ms"] - tl["6"]["deletes_done_ms"], judge.VALUES["d1_chain_s"] * 1000)
        self.assertEqual(tl["7"]["settle_after_ms"] - (tl["6"]["end_ms"] or tl["7"]["start_ms"]), 60_000)
        # Never judged as an M: its own outcome, kind and campaign.
        self.assertEqual((res["outcome"], res["kind"], res["campaign"]), (judge.REHEARSAL, "rehearsal", "r110-rh"))
        self.assertEqual((tl["kind"], tl["campaign"]), ("rehearsal", "r110-rh"))
        self.assertFalse(os.path.exists(os.path.join(ev.dir, "ledger-head.json")))
        # The same checks ran as in M: the services' binary hashed, the
        # nodes strict before the first write.
        self.assertIn("binary_exe", tl)
        self.assertTrue(tl["3"]["write_ownership_strict"])
        # R_b is never derived from it.
        cfg = dict(self.cfg)
        with self.assertRaisesRegex(c3.Underived, "not a run of the"):
            c3.derive_r_b(cfg, tl, [], dict(res, outcome=c3.COMPLETE, kind="m"))
        with self.assertRaisesRegex(c3.Underived, "not a run of the"):
            c3.derive_r_b(dict(cfg, run_id="r110-c3-m2-20270101T000000Z"), tl, [], dict(res, outcome=c3.COMPLETE,
                                                                                       kind="m"))
        ev.save("config.json", {"config": self.cfg, "config_sha256": "c" * 64})
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(driver.main(["derive-s", ev.dir]), 1)
        self.assertIn("not a run of the", err.getvalue())

    # The campaign's M tests do not apply to a rehearsal's counts.
    test_every_measurement_made_is_complete_never_passed = None
    test_point_0_waits_for_the_smokes_reclaim = None
    test_point_2_waits_for_a_compaction_to_be_counted = None


def _drop_inherited():
    for name in dir(t3.MRun):
        if name.startswith("test_") and name not in Engine.__dict__:
            setattr(Engine, name, None)


_drop_inherited()


if __name__ == "__main__":
    unittest.main()
