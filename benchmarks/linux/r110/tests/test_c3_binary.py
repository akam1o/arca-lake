"""The third campaign's target binary, candidate H (r110-next-plan.md §3,
§15): an unpublished build of a main commit with its build record, pinned
by sha256 in the configuration and the approval, read again on the host at
the preflight; the same binary for M and S; named "candidate H
(unpublished)" in the evidence, never the published 0.2.1. Also E1-E4's
counters sampled as evidence, and the approval window's guards the
campaign relies on. Nothing here connects to a host."""

import contextlib
import copy
import datetime
import io
import json
import os
import tempfile
import unittest
from unittest import mock

from r110 import campaign as c3, candidate, common, driver, evidence, remote
from r110.tests import test_c3 as t3
from r110.tests import test_driver as td

SHA = "a" * 40
BSHA = "b" * 64


def h_cfg(run_id="r110-c3-m1-20270101T000000Z", **binary):
    cfg = t3.m_cfg(run_id) if "-m" in run_id else t3.s_cfg(run_id)
    cfg["binary"].update(commit=SHA, sha256=BSHA, **binary)
    cfg["remote"]["binary_path"] = f"/mnt/data/r110-bin/arca-lake-{SHA}"
    cfg["remote"]["build_record_path"] = f"/mnt/data/r110-bin/arca-lake-{SHA}.build-record.json"
    return cfg


FACTS = {"binary_sha256": BSHA, "version": "arca-lake 0.2.1", "rustc": "rustc 1.99.1\nhost: x86_64-unknown-linux-gnu",
         "cargo": "cargo 1.99.1", "cargo_lock_sha256": "c" * 64, "target": "x86_64-unknown-linux-gnu",
         "glibc_max": "2.34", "ldd": ["libc.so.6 => /lib/libc.so.6"],
         "rustup_active_toolchain": "1.99.1-x86_64-unknown-linux-gnu (overridden by rust-toolchain.toml)",
         "toolchain_file_sha256": "d" * 64}
CLEAN = {"cargo_configs": [], "existing": [], "campaign_dirs": [], "campaign_procs": []}


class Builder:
    """The load host for ``candidate.build``: answers the facts script and
    records what is written."""

    def __init__(self, facts=None, fail=None, pre=None, again=None):
        self.cmds, self.written, self.facts, self.fail = [], {}, dict(facts or FACTS), fail
        self.precheck_args = []
        self.pre = [dict(CLEAN, **(pre or {})), dict(CLEAN, **(again or {}))]

    def __call__(self, cmd, stdin, timeout):
        self.cmds.append(cmd)
        if self.fail and self.fail in cmd:
            return 1, "", "boom"
        if stdin == candidate.FACTS:
            return 0, json.dumps(self.facts) + "\n", ""
        if stdin and stdin.endswith(candidate.PRECHECK):
            self.precheck_args.append(json.loads(stdin.split("\n", 1)[0][len("ARGS = "):]))
            return 0, json.dumps(self.pre.pop(0) if len(self.pre) > 1 else self.pre[0]) + "\n", ""
        if cmd.startswith("cat > "):
            self.written[cmd.split()[2]] = stdin
        return 0, "", ""


def build(cfg, host=None):
    host = host or Builder()
    rec, rsha = candidate.build(cfg, host, "/repo", now="2027-01-01T00:00:00Z", archive=lambda sha, d: None,
                                main=lambda sha: "m" * 40, watchdogs=lambda: [])
    return rec, rsha, host


class Record(unittest.TestCase):
    def test_the_build_writes_every_field_and_pins_its_bytes(self):
        cfg = h_cfg()
        rec, rsha, host = build(cfg)
        self.assertEqual(set(candidate.FIELDS) - set(rec), set())
        self.assertEqual((rec["kind"], rec["published"], rec["source_sha"], rec["features"], rec["command"]),
                         (candidate.KIND, False, SHA, ["fdb"], candidate.COMMAND))
        self.assertIn("not the published 0.2.1", rec["note"])
        self.assertEqual(rec["built_on"], "HOST_B")
        # Both prechecks look for the configuration's own campaign.
        self.assertEqual([a[-1] for a in host.precheck_args], [c3.CAMPAIGN] * 2)
        c5 = h_cfg("r110-c5-m1-20270101T000000Z")
        c5["campaign"] = c3.CAMPAIGN5
        self.assertEqual([a[-1] for a in build(c5)[2].precheck_args], [c3.CAMPAIGN5] * 2)
        raw = host.written[cfg["remote"]["build_record_path"] + ".new"]
        self.assertEqual(rsha, candidate.record_sha256(raw.encode()))
        self.assertEqual(json.loads(raw), rec)
        # Built as the verification builds are: CARGO_INCREMENTAL=0, the
        # pinned toolchain's cargo, --locked, the target directory removed.
        text = "\n".join(host.cmds)
        self.assertIn("CARGO_INCREMENTAL=0", text)
        self.assertIn("cargo build --release --locked -p arca-lake --features fdb", text)
        self.assertTrue(any(c.startswith("rm -rf -- ") and c.endswith("/target") for c in host.cmds))
        self.assertNotIn("package.sh", text)

    def test_a_failed_step_records_nothing(self):
        cfg = h_cfg()
        for step in ("cargo build", "cp ", "rm -rf -- "):
            host = Builder(fail=step)
            with self.assertRaises(RuntimeError):
                build(cfg, host)
            self.assertEqual(host.written, {}, step)

    def test_the_record_is_checked_field_by_field(self):
        cfg = h_cfg()
        rec, _, _ = build(cfg)
        self.assertEqual(candidate.check_record(rec, cfg["binary"]), [])
        for change, word in (({"kind": "rehearsal-build"}, "kind"), ({"published": True}, "published"),
                             ({"published": None}, "published"), ({"source_sha": "c" * 40}, "source_sha"),
                             ({"binary_sha256": "d" * 64}, "binary_sha256"), ({"features": ["fdb", "x"]}, "features"),
                             ({"command": "package.sh"}, "command"), ({"note": "0.2.1"}, "note")):
            problems = candidate.check_record(dict(rec, **change), cfg["binary"])
            self.assertTrue(any(word in p for p in problems), (change, problems))
        for k in candidate.FIELDS:
            r = dict(rec)
            r.pop(k)
            self.assertTrue(candidate.check_record(r, cfg["binary"]), k)
        self.assertTrue(candidate.check_record(None, cfg["binary"]))

    def test_a_record_naming_another_binary_from_the_build_is_refused(self):
        cfg = h_cfg()
        with self.assertRaises(RuntimeError):
            build(dict(cfg, binary=dict(cfg["binary"], commit="short")))


class Configuration(unittest.TestCase):
    def refused(self, cfg, text):
        with self.assertRaisesRegex(driver.ConfigError, text):
            driver.validate(cfg)

    def test_candidate_h_needs_its_record_and_no_archive(self):
        driver.validate(h_cfg())
        driver.validate(h_cfg("r110-c3-s1-20270101T000000Z"))
        cfg = h_cfg()
        cfg["binary"].pop("record_sha256")
        self.refused(cfg, "record_sha256")
        cfg = h_cfg()
        cfg["remote"].pop("build_record_path")
        self.refused(cfg, "build_record_path")
        self.refused(h_cfg(archive_sha256="0" * 64), "archive_sha256")
        for kind in (None, "release", "unpublished"):
            cfg = h_cfg()
            cfg["binary"]["kind"] = kind
            self.refused(cfg, "binary.kind")

    def test_a_published_archive_as_before(self):
        cfg = h_cfg(kind=candidate.PUBLISHED_KIND, archive_sha256="0" * 64)
        cfg["binary"].pop("record_sha256")
        cfg["remote"]["archive_path"] = "/mnt/data/r110-bin/arca-lake.tar.gz"
        driver.validate(cfg)
        cfg["binary"].pop("archive_sha256")
        self.refused(cfg, "archive_sha256")


class Approval(unittest.TestCase):
    def setUp(self):
        self.cfg = driver.validate(h_cfg())
        self.a = dict(t3.binary_approval(self.cfg), campaign=c3.CAMPAIGN, campaign_run="m1",
                      tools_sha256="t" * 64, plan_commit="1" * 40, shard_bytes_per_object=1536,
                      ledger_anchor={"seq": 1, "sha256": "0" * 64}, campaign_slot=1)

    def test_the_approval_names_the_same_binary_and_record(self):
        c3.check_approval(self.a, self.cfg, "t" * 64)
        for k in ("kind", "commit", "sha256", "record_sha256"):
            a = copy.deepcopy(self.a)
            a["binary"][k] = "x"
            with self.assertRaisesRegex(c3.Refused, "binary"):
                c3.check_approval(a, self.cfg, "t" * 64)
        for change in ({"candidate": "final"}, {"candidate": None}, {"archive_sha256": "0" * 64}, {"binary": None}):
            with self.assertRaises(c3.Refused, msg=change):
                c3.check_approval(dict(self.a, **change), self.cfg, "t" * 64)


class SameBinary(t3.Ledger):
    """M and S run the same binary (commit, sha256, record), unless the
    approval names the §15 change (the attempt budget kept)."""

    def test_cap1_on_another_binary_is_refused(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.COMPLETE)
        s1 = self.cfg("cap1")
        for k, v in (("sha256", "e" * 64), ("commit", "e" * 40), ("record_sha256", "e" * 64)):
            other = copy.deepcopy(s1)
            other["binary"][k] = v
            with self.assertRaisesRegex(c3.Refused, "another binary"):
                self.claim(other)
        other = copy.deepcopy(s1)
        other["binary"]["sha256"] = "e" * 64
        ok = self.claim(other, pin_changes=[{"item": "binary", "from": c3.binary_pin(m1["binary"]),
                                             "record": "§15 2027-01-02: candidate H rebuilt"}])
        self.assertEqual(ok["slot"], 2)  # the same budget: no slot added

    def test_the_contact_names_the_binary(self):
        e = self.claim(self.cfg("m1"), "preflight")
        self.assertEqual(e["binary_pin"], c3.binary_pin(self.cfg("m1")["binary"]))
        self.assertIn("candidate H (unpublished)", e["binary_label"])


class Preflight(td.Base):
    def cluster(self, record_raw, rc=0):
        cfg = driver.validate(h_cfg())
        cfg["binary"]["record_sha256"] = candidate.record_sha256(record_raw.encode())
        cfg["local_dir"] = os.path.join(self.dir, "operator")

        def runner(target, command, stdin=None, timeout=None):
            if command.startswith("cat ") and command.endswith("build-record.json"):
                return rc, record_raw, "" if rc == 0 else "No such file"
            return 0, "", ""
        return remote.SshCluster(cfg, runner=runner), cfg

    def good(self):
        cfg = h_cfg()
        rec, _, host = build(cfg)
        return host.written[cfg["remote"]["build_record_path"] + ".new"]

    def test_the_record_is_read_again_on_the_host(self):
        raw = self.good()
        c, cfg = self.cluster(raw)
        r = c._build_record()
        self.assertTrue(r["ok"], r)
        self.assertIn("candidate H (unpublished)", r["label"])
        self.assertIn("build_record", c.required_checks())
        self.assertNotIn("archive", c.required_checks())

    def test_missing_changed_or_another_records_are_refused(self):
        raw = self.good()
        c, cfg = self.cluster(raw, rc=1)
        self.assertFalse(c._build_record()["ok"])  # missing
        c, cfg = self.cluster(raw)
        cfg["binary"]["record_sha256"] = "f" * 64  # sha mismatch
        self.assertFalse(c._build_record()["ok"])
        for change in ({"published": True}, {"kind": "rehearsal-build"}, {"binary_sha256": "d" * 64}):
            rec = dict(json.loads(raw), **change)
            c, _ = self.cluster(json.dumps(rec))  # its own sha pinned: the content refuses
            r = c._build_record()
            self.assertFalse(r["ok"], change)
        c, _ = self.cluster("not json")
        self.assertFalse(c._build_record()["ok"])

    def test_the_hosts_binary_is_compared_too(self):
        c, cfg = self.cluster(self.good())
        self.assertIn("binary", c.required_checks())


class Labels(td.EngineBase):
    def setUp(self):
        super().setUp()
        cfg = h_cfg()
        cfg["local_dir"] = self.cfg["local_dir"]
        cfg["fdb_memory"] = "3GiB"
        self.cfg = driver.validate(cfg)

    def test_the_timeline_result_and_evidence_name_candidate_h(self):
        c = td.FakeCluster(self.cfg, self.clock)
        c.tools_transferred = {"verified": True}
        c.stop_at_stage, c.stop_reason = "3", "disk-free"
        res, ev = self.go(c)
        tl = common.read_json(os.path.join(ev.dir, "timeline.json"))
        for b in (tl["binary"], res["binary"]):
            self.assertTrue(b["label"].startswith("candidate H (unpublished)"), b)
            self.assertIn("not the published 0.2.1", b["label"])
            self.assertEqual((b["kind"], b["commit"], b["sha256"]), (candidate.KIND, SHA, BSHA))
        meta = {}
        cl = remote.SshCluster(self.cfg, runner=lambda *a, **k: (0, "", ""))
        with mock.patch.object(evidence, "collect", lambda call, roots, dest, rid, meta=None, **kw: meta):
            meta = cl.collect_evidence(self.dir)
        self.assertTrue(meta["binary_label"].startswith("candidate H (unpublished)"))
        self.assertEqual(meta["binary_kind"], candidate.KIND)
        man = {"run_id": "r", "attempt": 1, "complete": True, "files": [], "errors": [], "missing": [],
               "excluded": [], "tools": {"tree": "t"}, "meta": meta}
        self.assertIn("candidate H (unpublished)", evidence.public_summary(man)["binary_label"])


class BuildCommand(td.Base):
    def test_only_for_candidate_h_and_with_execute(self):
        p, _ = self.write(self.cfg)  # a 0.2.0 configuration
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(driver.main(["build-candidate", p, "--execute"]), 2)
        cfg = h_cfg()
        cfg["local_dir"] = os.path.join(self.dir, "operator")
        p, _ = self.write(cfg, "h.json")
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(driver.main(["build-candidate", p]), 2)  # no --execute

    def test_the_command_prints_the_record_and_its_sha256(self):
        cfg = h_cfg()
        cfg["local_dir"] = os.path.join(self.dir, "operator")
        p, _ = self.write(cfg, "h.json")
        host = Builder()

        class Cl:
            def __init__(self, cfg):
                self.runner = lambda target, cmd, stdin, timeout: host(cmd, stdin, timeout)

        out = io.StringIO()
        with mock.patch.object(candidate, "subprocess") as sp, contextlib.redirect_stdout(out), \
                mock.patch.object(candidate, "local_watchdogs", lambda: []), \
                mock.patch.object(candidate, "on_main", lambda repo, sha: "m" * 40):
            sp.run.return_value = mock.Mock(returncode=0)
            self.assertEqual(driver.main(["build-candidate", p, "--execute"], cluster_factory=Cl), 0)
        res = json.loads(out.getvalue())
        self.assertEqual(res["record"]["kind"], candidate.KIND)
        self.assertEqual(res["record_sha256"],
                         candidate.record_sha256(host.written[cfg["remote"]["build_record_path"] + ".new"].encode()))
        self.assertIn(SHA, sp.run.call_args[0][0])  # git archive of the full commit


class FenceEvidence(td.Base):
    def test_e1_to_e4_counters_are_sampled_for_the_campaign_only(self):
        cfg = driver.validate(h_cfg())
        t = {x["name"]: x for x in remote.SshCluster(cfg, runner=lambda *a, **k: (0, "", "")).sampler_config()["targets"]}
        for name, fams in (("node0", "node"), ("controller", "controller"), ("gateway0", "gateway")):
            self.assertTrue(set(remote.FENCE_FAMILIES[fams]) <= set(t[name]["families"]), name)
        self.assertIn("arca_node_delete_fence_refusals_total", t["node3"]["families"])
        old = driver.validate(copy.deepcopy(self.cfg))
        t = {x["name"]: x for x in remote.SshCluster(old, runner=lambda *a, **k: (0, "", "")).sampler_config()["targets"]}
        self.assertFalse(set(remote.FENCE_FAMILIES["node"]) & set(t["node0"]["families"]))

    def test_no_criterion_reads_them(self):
        from r110 import judge
        import inspect
        src = inspect.getsource(judge)
        for fams in remote.FENCE_FAMILIES.values():
            for f in fams:
                self.assertNotIn(f, src)


class Window(td.Base):
    """The approval window's guards (the review of the mutation survivors):
    at most 24 h, and the command must end inside it."""

    def plain(self, start, end):
        p, sha = self.write(self.cfg)
        a = os.path.join(self.dir, "a.json")
        with open(a, "w") as f:
            json.dump({"config_sha256": sha, "scope": ["run"], "window_start": start, "window_end": end,
                       "approved_by": "x"}, f)
        return a, sha

    def test_at_most_24_hours(self):
        now = td.NOW
        a, sha = self.plain("2027-01-01T00:00:00+00:00", "2027-01-02T00:00:00+00:00")
        driver.check_approval(a, sha, "run", now)
        a, sha = self.plain("2027-01-01T00:00:00+00:00", "2027-01-02T00:00:01+00:00")
        with self.assertRaisesRegex(driver.NotApproved, "within 24 h"):
            driver.check_approval(a, sha, "run", now)

    def test_the_command_must_end_inside_it(self):
        a, sha = self.plain("2027-01-01T11:00:00+00:00", "2027-01-01T20:00:00+00:00")
        driver.check_approval(a, sha, "run", td.NOW, 8 * 3600)
        with self.assertRaisesRegex(driver.NotApproved, "after the approved window"):
            driver.check_approval(a, sha, "run", td.NOW, 8 * 3600 + 1)

    def test_a_third_campaign_run_counts_its_drain_and_collection(self):
        """S: 15 h, its 30 min drain and its 30 min collection must fit."""
        tmp = tempfile.mkdtemp(dir=self.dir)
        cfg = h_cfg("r110-c3-s1-20270101T000000Z")
        cfg.update(local_dir=os.path.join(tmp, "operator"), fdb_memory="3GiB",
                   attempt_ledger=os.path.join(tmp, "attempts.jsonl"), evidence_root=os.path.join(tmp, "ev"))
        p, sha = self.write(cfg, "s.json")
        seen = []

        def go(end):
            a = os.path.join(self.dir, "w.json")
            with open(a, "w") as f:
                json.dump(dict(t3.binary_approval(cfg), config_sha256=sha, scope=["run"],
                               window_start="2027-01-01T11:00:00+00:00", window_end=end, approved_by="x",
                               campaign=c3.CAMPAIGN, campaign_run="s1", tools_sha256=evidence.tools_sha256()["tree"],
                               plan_commit="1" * 40, shard_bytes_per_object=1536, campaign_slot=2,
                               ledger_anchor={"seq": 1, "sha256": "0" * 64}, cap_result_sha256="0" * 64,
                               gate_record="/nowhere/gate.json", gate_record_sha256="0" * 64,
                               rerun={"previous_run_id": "r110-c3-m1-20270101T000000Z", "cause": "c",
                                      "change": "c", "hypothesis": "h"}), f)
            err = io.StringIO()
            with td.NoContact(), contextlib.redirect_stderr(err):
                rc = driver.main(["run", p, "--execute", "--approval", a], now=td.NOW,
                                 cluster_factory=lambda c: seen.append(c))
            return rc, err.getvalue()
        # 12:00 + 15 h + 30 min drain = 03:30; + 30 min collection = 04:00.
        rc, err = go("2027-01-02T03:59:59+00:00")
        self.assertIn("after the approved window", err)
        rc, err = go("2027-01-02T04:00:00+00:00")
        self.assertNotIn("after the approved window", err)  # refused later (no ledger), not by the window
        self.assertIn("not approved", err)
        self.assertEqual(seen, [])


class LimitGuard(unittest.TestCase):
    """campaign.validate's own limit check, without the driver's second
    layer (budget.allocate)."""

    def test_a_limit_above_the_campaigns_is_refused_here(self):
        errors = []

        def error(text):
            errors.append(text)
            raise driver.ConfigError(text)
        for k, v in (("max_attempts", 70_001), ("max_body_bytes", (256 << 20) + 1), ("rate_per_s", 20.5),
                     ("run_seconds", 4 * 3600 + 1)):
            cfg = h_cfg()
            cfg["limits"] = {k: v}
            with self.assertRaisesRegex(driver.ConfigError, f"limit {k}"):
                c3.validate(cfg, error)
        cfg = h_cfg()
        cfg["limits"] = {"max_attempts": 70_000}
        c3.validate(cfg, error)


if __name__ == "__main__":
    unittest.main()


class BuildGuards(unittest.TestCase):
    """The review of #104: no build while a run may be under way, never over
    an existing binary, no cargo configuration, no inherited environment,
    a commit of main."""

    def refused(self, text, cfg=None, host=None, **kw):
        cfg = cfg or h_cfg()
        kw = dict({"main": lambda sha: "m" * 40, "watchdogs": lambda: []}, **kw)
        host = host or Builder()
        with self.assertRaisesRegex(RuntimeError, text):
            candidate.build(cfg, host, "/repo", archive=lambda sha, d: None, **kw)
        # Nothing was built, installed or recorded.
        self.assertFalse(any("cargo build" in c for c in host.cmds))
        self.assertEqual(host.written, {})

    def test_never_over_an_existing_binary_or_record(self):
        cfg = h_cfg()
        for f in (cfg["remote"]["binary_path"], cfg["remote"]["build_record_path"]):
            self.refused("never replaced in place", host=Builder(pre={"existing": [f]}))
        cfg["remote"]["binary_path"] = "/mnt/data/r110-bin/arca-lake"
        self.refused("named by the commit", cfg=cfg)

    def test_not_while_the_campaign_is_live_on_the_host(self):
        self.refused("live on the host", host=Builder(pre={"campaign_dirs": ["/mnt/data/r110-c3-m1-x"]}))
        self.refused("live on the host", host=Builder(pre={"campaign_procs": [[42, "fdbserver ... r110-c3-m1"]]}))

    def test_not_while_a_watchdog_runs_here(self):
        self.refused("watchdog", watchdogs=lambda: ["123 python3 -I -c ... from r110.watchdog import main"])

    def test_not_while_the_ledger_shows_a_run_under_way(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = h_cfg()
            cfg["attempt_ledger"] = os.path.join(tmp, "attempts.jsonl")
            c3.init(cfg["attempt_ledger"], "t")
            self.assertIsNone(candidate.ledger_busy(cfg))
            entries, shas = c3.read(cfg["attempt_ledger"])
            c3._append(cfg["attempt_ledger"], entries, shas, {"event": "contact", "run_id": cfg["run_id"],
                                                              "command": "preflight"})
            self.assertIsNone(candidate.ledger_busy(cfg))  # a preflight is not a run under way
            entries, shas = c3.read(cfg["attempt_ledger"])
            c3._append(cfg["attempt_ledger"], entries, shas, {"event": "contact", "run_id": cfg["run_id"],
                                                              "command": "run"})
            self.refused("no verdict", cfg=cfg)
            entries, shas = c3.read(cfg["attempt_ledger"])
            c3._append(cfg["attempt_ledger"], entries, shas, {"event": "verdict", "run_id": cfg["run_id"],
                                                              "outcome": c3.INCOMPLETE, "result_sha256": None})
            self.assertIsNone(candidate.ledger_busy(cfg))

    def test_no_cargo_configuration(self):
        self.refused("cargo configuration", host=Builder(pre={"cargo_configs": [["/home/u/.cargo/config.toml", "e"]]}))
        # The source's own .cargo, found after the copy.
        self.refused("cargo configuration", host=Builder(again={"cargo_configs": [["/b/src/.cargo/config.toml", "e"]]}))

    def test_a_commit_of_main_only(self):
        def not_main(sha):
            raise RuntimeError(f"{sha} is not origin/main")
        self.refused("not origin/main", main=not_main)

    def test_the_environment_is_the_builds_own(self):
        rec, _, host = build(h_cfg())
        b = [c for c in host.cmds if "cargo build" in c][0]
        self.assertIn("env -i ", b)
        for k in candidate.BUILD_ENV:
            self.assertIn(f"{k}=", b)
        self.assertEqual((rec["build_env"], rec["cargo_configs"], rec["main_at_build"]),
                         (list(candidate.BUILD_ENV), [], "m" * 40))
        self.assertTrue(rec["rustup_active_toolchain"] and rec["toolchain_file_sha256"])
        # Installed by a hard link of a new file: never over an existing one.
        install = [c for c in host.cmds if "target/release/arca-lake" in c][0]
        self.assertIn(" ln ", f" {install} ")
        self.assertNotIn("mv ", install)

    def test_the_record_refuses_a_configured_build(self):
        rec, _, _ = build(h_cfg())
        b = h_cfg()["binary"]
        self.assertTrue(candidate.check_record(dict(rec, cargo_configs=[["/x", "e"]]), b))
        self.assertTrue(candidate.check_record(dict(rec, build_env=["HOME", "PATH", "RUSTFLAGS"]), b))

    def test_on_main_reads_git(self):
        import subprocess
        with tempfile.TemporaryDirectory() as repo:
            def git(*a):
                return subprocess.run(["git", "-C", repo, *a], capture_output=True, text=True, check=True).stdout.strip()
            git("init", "-q")
            git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "a")
            first = git("rev-parse", "HEAD")
            git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "b")
            main = git("rev-parse", "HEAD")
            git("update-ref", "refs/remotes/origin/main", main)
            self.assertEqual(candidate.on_main(repo, first), main)
            self.assertEqual(candidate.on_main(repo, main), main)
            git("checkout", "-q", "-b", "side", first)
            git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "c")
            with self.assertRaisesRegex(RuntimeError, "not origin/main"):
                candidate.on_main(repo, git("rev-parse", "HEAD"))

    def test_the_binary_path_is_the_commits(self):
        cfg = h_cfg()
        cfg["remote"]["binary_path"] = "/mnt/data/r110-bin/arca-lake"
        with self.assertRaisesRegex(driver.ConfigError, "arca-lake-<commit>"):
            driver.validate(cfg)


class BinaryAtRun(unittest.TestCase):
    """The binary each service ran (``/proc/<pid>/exe`` at stage 3's start)
    and the file at the run's end: a difference, or not read, is never
    Passed (or Complete)."""

    EXPECTED = {"arca-lake": ["node0", "controller", "gateway0"], "other": ["fdb"]}

    def tl(self, exe=None, end=None, expected=None):
        return {"campaign": c3.CAMPAIGN, "kind": "s", "3": {"start_ms": 0}, "binary": {"sha256": BSHA},
                "binary_exe": ({"node0": BSHA, "controller": BSHA, "gateway0": BSHA, "fdb": "f" * 64}
                               if exe is None else exe),
                "binary_exe_expected": self.EXPECTED if expected is None else expected,
                "binary_end": {"sha256": BSHA, "ok": True} if end is None else end}

    def test_the_reasons(self):
        from r110 import judge
        self.assertIsNone(judge.binary_unverified(self.tl()))
        full = self.tl()["binary_exe"]
        for tl in (self.tl(exe={}), self.tl(exe={"error": "x"}), self.tl(exe=dict(full, node0="e" * 64)),
                   self.tl(exe=dict(full, node0=None)), self.tl(end={"sha256": "e" * 64}), self.tl(end={"error": "x"}),
                   # A service missing from the hashes (the review of #104), the
                   # private FoundationDB's included; the expected list missing.
                   self.tl(exe={k: v for k, v in full.items() if k != "gateway0"}),
                   self.tl(exe={k: v for k, v in full.items() if k != "fdb"}),
                   self.tl(expected={}), self.tl(expected={"arca-lake": ["node0"]})):
            self.assertTrue(judge.binary_unverified(tl), tl)
        # fdbserver's own hash is evidence, not compared with arca-lake's.
        self.assertIsNone(judge.binary_unverified(self.tl(exe=dict(full, fdb="9" * 64))))
        old = self.tl(exe={"node0": "e" * 64})
        old["campaign"] = "0.2.0"
        self.assertIsNone(judge.binary_unverified(old))

    def test_never_passed_nor_complete(self):
        from r110 import judge
        ok = lambda name: (lambda *a, **k: judge.verdict(name, judge.PASSED))  # noqa: E731
        with contextlib.ExitStack() as st:
            for f, n in {"c1a": "C1a", "c1b": "C1b", "c2": "C2", "c3a": "C3a", "c3b": "C3b", "c4": "C4"}.items():
                st.enter_context(mock.patch.object(judge, f, ok(n)))
            st.enter_context(mock.patch.object(judge, "c5", lambda tl: judge.verdict("C5", judge.PASSED)))
            st.enter_context(mock.patch.object(judge, "_run_span", lambda tl: None))  # no protection samples here
            tl = dict(self.tl(), churn_windows_required=True)
            self.assertEqual(judge.judge([], [], tl)["outcome"], judge.PASSED)
            tl["binary_end"] = {"sha256": "e" * 64}
            res = judge.judge([], [], tl)
            self.assertEqual(res["outcome"], judge.INCONCLUSIVE)
            self.assertIn("binary", res["binary_unverified"])
        m = judge.judge_m([], [], dict(self.tl(exe=dict(self.tl()["binary_exe"], node0="e" * 64)), kind="m"))
        self.assertTrue(any(x.startswith("binary") for x in m["missing"]))

    def test_the_exe_script_reads_the_recorded_process(self):
        import subprocess
        import sys
        if not os.path.isdir("/proc/self"):
            self.skipTest("Linux /proc only (CI)")
        from r110 import proc
        with tempfile.TemporaryDirectory() as d:
            p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
            try:
                import time
                time.sleep(0.3)
                ident = proc.identity(p.pid)
                for name, rec in (("node0", ident), ("gateway0", dict(ident, start="1")), ("fdb", ident)):
                    with open(os.path.join(d, name + ".json"), "w") as f:
                        json.dump(rec, f)
                r = subprocess.run([sys.executable, "-I", "-", d], input=remote.EXE_HASHES, capture_output=True,
                                   text=True, timeout=60)
                got = json.loads(r.stdout.strip().splitlines()[-1])
            finally:
                p.kill()
                p.wait()
        import hashlib
        want = hashlib.sha256(open(os.path.realpath(f"/proc/self/exe"), "rb").read()).hexdigest()
        # Another start time: None; fdb read too (its hash recorded as evidence).
        self.assertEqual(got, {"node0": want, "gateway0": None, "fdb": want})


class PrecheckOnTheHost(unittest.TestCase):
    """The review of #104: PRECHECK run for real, as the build runs it over
    ssh (``sh -c "python3 -I -"``, the script and its paths on stdin), never
    takes itself or its shell for a process of the campaign, and finds a
    process whose command line names the binary's path. Linux /proc only
    (run on HOST_B and in CI)."""

    def test_it_does_not_match_itself_and_finds_a_campaign_process(self):
        import subprocess
        import sys
        import time
        if not os.path.isdir("/proc/self"):
            self.skipTest("Linux /proc only")
        with tempfile.TemporaryDirectory() as tmp:
            binary = os.path.join(tmp, "bin", f"arca-lake-{SHA}")
            paths = (os.path.join(tmp, "build"), binary, binary + ".build-record.json", os.path.join(tmp, "run"),
                     os.path.join(tmp, "fdb"), tmp)

            def run(shell_args=""):
                r = subprocess.run(["sh", "-c", f"{sys.executable} -I - {shell_args}"],
                                   input=candidate.precheck(*paths, "r110-c5"), capture_output=True, text=True, timeout=60)
                self.assertEqual(r.returncode, 0, r.stderr)
                return json.loads(r.stdout.strip().splitlines()[-1])
            clean = run()
            self.assertEqual(clean["campaign_procs"], [], clean)
            # Even with the paths on its own command line (and its shell's), it
            # does not match itself.
            self.assertEqual(run(" ".join(paths))["campaign_procs"], [])
            sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)", binary])
            try:
                time.sleep(0.3)
                found = run()["campaign_procs"]
            finally:
                sleeper.kill()
                sleeper.wait()
            self.assertIn(sleeper.pid, [p for p, _ in found])
            # Another campaign's live process (its path names it) too.
            other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)",
                                      "/mnt/x/r110-c4-cap1-20270101T000000Z/run"])
            try:
                time.sleep(0.3)
                found = run()["campaign_procs"]
            finally:
                other.kill()
                other.wait()
            # (only this test's children counted: a host may run others)
            self.assertIn(other.pid, [p for p, _ in found])
            # r110-l's too (its run IDs name no ``c<n>``).
            other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)",
                                      "/mnt/x/r110-l-lm1-20270101T000000Z/run"])
            try:
                time.sleep(0.3)
                found = run()["campaign_procs"]
            finally:
                other.kill()
                other.wait()
            self.assertIn(other.pid, [p for p, _ in found])

    def test_the_configured_campaigns_run_directories_only(self):
        import subprocess
        import sys
        if not os.path.isdir("/proc/self"):
            self.skipTest("Linux /proc only")
        with tempfile.TemporaryDirectory() as mount:
            # A closed campaign's kept directories (its binary, a run kept for
            # its evidence): not a run of r110-c5.
            for n in ("r110-c3-bin", "r110-c3-cap2-20261208T160651Z", "lost+found"):
                os.mkdir(os.path.join(mount, n))
            paths = (os.path.join(mount, "build"), "/x", "/y", os.path.join(mount, "run"), os.path.join(mount, "fdb"),
                     mount, "r110-c5")

            def dirs():
                r = subprocess.run([sys.executable, "-I", "-"], input=candidate.precheck(*paths), capture_output=True,
                                   text=True, timeout=60)
                self.assertEqual(r.returncode, 0, r.stderr)
                return json.loads(r.stdout.strip().splitlines()[-1])["campaign_dirs"]
            self.assertEqual(dirs(), [])
            os.mkdir(os.path.join(mount, "r110-c5-m1-20270101T000000Z"))
            self.assertEqual(dirs(), [os.path.join(mount, "r110-c5-m1-20270101T000000Z")])
            os.mkdir(os.path.join(mount, "fdb"))
            self.assertEqual(len(dirs()), 2)

    def test_another_cargo_home_is_refused(self):
        import subprocess
        import sys
        with tempfile.TemporaryDirectory() as tmp:
            if not os.path.isdir("/proc/self"):
                self.skipTest("Linux /proc only")
            env = dict(os.environ, CARGO_HOME=os.path.join(tmp, "elsewhere"))
            r = subprocess.run([sys.executable, "-I", "-"], input=candidate.precheck(tmp, "/x", "/y", "/r", "/f", tmp, "r110-c5"),
                               capture_output=True, text=True, timeout=60, env=env)
            got = json.loads(r.stdout.strip().splitlines()[-1])
            self.assertTrue(any(str(c[0]).startswith("CARGO_HOME=") for c in got["cargo_configs"]), got)
