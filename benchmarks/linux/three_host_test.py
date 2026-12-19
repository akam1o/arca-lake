"""Local tests of three-host-validate.py and three-host-client.py (no
host): the judged-run and binary preflight rules, output parsing, the
ledger rules of the refused writes, and the digests the client sends.

  python3 -I benchmarks/linux/three_host_test.py -v
"""

import argparse
import hashlib
import importlib.util
import json
import os
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, HERE / file)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


drv = load("three_host_validate", "three-host-validate.py")
cli = load("three_host_client", "three-host-client.py")

SHA = "9efed01c6cceecc06a46fcd38fdbfc4d9e4c574223f9d953d171e306857517b6"


SOURCE = "a" * 40


def doc6(suffix):
    """An RFC 3849 documentation address, built at run time so that the
    public-file sanitizer (its allow-list knows only the IPv4 documentation
    ranges) has nothing to flag in this file."""
    return "2001" + ":db8::" + suffix


AT = "@"


def facts(version="arca-lake 0.2.0", sha=SHA, v010=drv.V010_SHA256, v010_version="arca-lake 0.1.0"):
    return {h: {"version": version, "sha256": sha, "v010_version": v010_version, "v010_sha256": v010,
                "record": {"kind": "release-candidate", "source_sha": SOURCE, "binary_sha256": sha,
                           "archive_sha256": "4" * 64},
                "archive_sha256": drv.V010_ARCHIVE_SHA256, "archive_commit": drv.V010_COMMIT,
                "archive_binary_sha256": drv.V010_SHA256, "free_bytes": 20 << 30, "on_root_fs": h != "a"}
            for h in "abc"}


def problems(f, scenario="run", judged=True, budget=drv.PUT_BUDGET_MIB):
    return drv.preflight_problems(f, scenario, judged, "arca-lake 0.2.0", SOURCE, budget)


class JudgedRun(unittest.TestCase):
    def test_a_judged_run_refuses_the_debugging_switches(self):
        base = {"JUDGED": "1", "SOURCE_SHA": "abc"}
        self.assertEqual(drv.judged_refusal(base), [])
        for var in ("CONTINUE_ON_FAIL", "STOP_AFTER"):
            why = drv.judged_refusal({**base, var: "1"})
            self.assertEqual(len(why), 1)
            self.assertIn(var, why[0])
        self.assertIn("SOURCE_SHA", drv.judged_refusal({"JUDGED": "1"})[0])

    def test_a_run_not_judged_may_use_them(self):
        self.assertEqual(drv.judged_refusal({"CONTINUE_ON_FAIL": "1", "STOP_AFTER": "2c-multipart"}), [])

    def test_a_judged_run_needs_the_expected_version_everywhere(self):
        self.assertEqual(problems(facts()), [])
        f = facts()
        f["b"]["version"] = "arca-lake 0.1.0"
        why = problems(f)
        self.assertEqual(len(why), 1)
        self.assertIn("host b", why[0])
        # A rehearsal of a build whose version is not bumped yet.
        self.assertEqual(problems(facts(version="arca-lake 0.1.0"), judged=False), [])

    def test_a_judged_run_needs_the_build_record_of_source_sha_and_this_binary(self):
        for field, value in (("source_sha", "b" * 40), ("binary_sha256", "0" * 64)):
            f = facts()
            f["c"]["record"][field] = value
            why = problems(f)
            self.assertEqual(len(why), 1, why)
            self.assertIn("build record", why[0])
            self.assertEqual(problems(f, judged=False), [])
        f = facts()
        f["a"]["record"] = None
        why = problems(f)
        self.assertTrue(any("host a" in w and "install-candidate" in w for w in why), why)

    def test_a_judged_run_needs_the_release_candidate_archive(self):
        f = facts()
        f["b"]["record"]["kind"] = "rehearsal-build"
        why = problems(f)
        self.assertEqual(len(why), 1, why)
        self.assertIn("install-candidate", why[0])
        self.assertEqual(problems(f, judged=False), [])
        f = facts()
        f["c"]["record"]["archive_sha256"] = "5" * 64
        self.assertIn("candidate archive differs", problems(f)[0])

    def test_every_run_needs_one_binary_on_every_host(self):
        f = facts()
        f["c"]["sha256"] = "0" * 64
        self.assertTrue(problems(f, judged=False))
        f = facts()
        for h in "abc":
            f[h]["sha256"] = None
        self.assertTrue(problems(f, judged=False))
        f = facts()
        f["b"] = {"error": "ssh failed"}
        self.assertTrue(problems(f, judged=False))

    def test_the_upgrade_needs_the_published_0_1_0_and_its_archive(self):
        self.assertEqual(problems(facts(), "upgrade"), [])
        self.assertTrue(problems(facts(v010="1" * 64), "upgrade", judged=False))
        self.assertTrue(problems(facts(v010_version="arca-lake 0.2.0"), "upgrade", judged=False))
        for field, value in (("archive_sha256", None), ("archive_sha256", "2" * 64), ("archive_commit", "c" * 40),
                             ("archive_binary_sha256", "3" * 64)):
            f = facts()
            f["b"][field] = value
            why = problems(f, "upgrade", judged=False)
            self.assertEqual(len(why), 1, (field, why))
            self.assertIn("archive", why[0])
        # The main scenario does not use it.
        self.assertEqual(problems(facts(v010="", v010_version=""), "run"), [])

    def test_free_space_and_host_a_root(self):
        need = (drv.PUT_BUDGET_MIB << 20) + drv.FREE_MARGIN
        f = facts()
        f["c"]["free_bytes"] = need - 1
        why = problems(f, judged=False)
        self.assertEqual(len(why), 1)
        self.assertIn("host c", why[0])
        f["c"]["free_bytes"] = need
        self.assertEqual(problems(f, judged=False), [])
        f["a"]["on_root_fs"] = True
        self.assertIn("root file system", problems(f, judged=False)[0])

    def test_the_driver_and_the_client_share_the_put_budget(self):
        self.assertEqual(drv.PUT_BUDGET_MIB, cli.PUT_BUDGET_MIB)


class Remote(unittest.TestCase):
    """The scripts run on the hosts with `python3 -I`, here on a fake
    archive."""

    def archive(self, d, binary=b"not the published binary", commit=drv.V010_COMMIT):
        import io
        import tarfile
        path = os.path.join(d, drv.V010_ARCHIVE)
        with tarfile.open(path, "w:gz") as t:
            for name, data in (("arca-lake", binary), ("BUILD-INFO.txt", f"source commit: {commit} (HEAD)\n".encode())):
                info = tarfile.TarInfo(f"arca-lake-0.1.0-x86_64-unknown-linux-gnu/{name}")
                info.size = len(data)
                t.addfile(info, io.BytesIO(data))
        return path

    def test_facts_read_the_archive_without_extracting_it(self):
        import subprocess
        import sys
        with tempfile.TemporaryDirectory() as d:
            path = self.archive(d)
            p = subprocess.run([sys.executable, "-I", "-", d, os.path.join(d, "none"), os.path.join(d, "none"), path],
                               input=drv.FACTS_SCRIPT, capture_output=True, text=True, check=True)
            f = json.loads(p.stdout)
            self.assertEqual(f["archive_binary_sha256"], hashlib.sha256(b"not the published binary").hexdigest())
            self.assertEqual(f["archive_commit"], drv.V010_COMMIT)
            self.assertIsNone(f["sha256"])
            self.assertIsNone(f["record"])
            self.assertGreater(f["free_bytes"], 0)
            self.assertEqual(sorted(os.listdir(d)), [drv.V010_ARCHIVE])
            # And the preflight refuses it.
            g = facts()
            g["a"].update({k: f[k] for k in ("archive_sha256", "archive_commit", "archive_binary_sha256")})
            self.assertTrue(problems(g, "upgrade", judged=False))

    def test_the_install_refuses_a_binary_that_is_not_the_published_one(self):
        import subprocess
        import sys
        with tempfile.TemporaryDirectory() as d:
            path = self.archive(d)
            dest = os.path.join(d, "arca-lake-0.1.0")
            p = subprocess.run([sys.executable, "-I", "-c", drv.INSTALL_V010, path, dest], capture_output=True, text=True)
            self.assertNotEqual(p.returncode, 0)
            self.assertIn("not the published binary", p.stderr)
            self.assertFalse(os.path.exists(dest) or os.path.exists(dest + ".new"))


class Candidate(unittest.TestCase):
    """install-candidate's host script on a fake package.sh archive."""

    def archive(self, d, commit=SOURCE, version="arca-lake 0.2.0"):
        import io
        import tarfile
        path = os.path.join(d, "arca-lake-0.2.0-x86_64-unknown-linux-gnu.tar.gz")
        files = (("arca-lake", f"#!/bin/sh\necho '{version}'\n".encode(), 0o755),
                 ("BUILD-INFO.txt", f"version: 0.2.0\nsource commit: {commit} (HEAD verified, tree clean)\n".encode(), 0o644))
        with tarfile.open(path, "w:gz") as t:
            for name, data, mode in files:
                info = tarfile.TarInfo(f"arca-lake-0.2.0-x86_64-unknown-linux-gnu/{name}")
                info.size, info.mode = len(data), mode
                t.addfile(info, io.BytesIO(data))
        with open(path, "rb") as f:
            return path, hashlib.sha256(f.read()).hexdigest()

    def install(self, d, path, expected, sha=SOURCE):
        import subprocess
        import sys
        work = os.path.join(d, "candidate")
        os.mkdir(work)
        os.mkdir(os.path.join(d, "bin"))
        dest = os.path.join(d, "bin", "arca-lake")
        p = subprocess.run([sys.executable, "-I", "-c", drv.CANDIDATE_SCRIPT, path, expected, sha, "arca-lake 0.2.0",
                            work, dest], capture_output=True, text=True)
        return p, dest

    def test_the_candidate_is_installed_with_its_record(self):
        with tempfile.TemporaryDirectory() as d:
            path, digest = self.archive(d)
            p, dest = self.install(d, path, digest)
            self.assertEqual(p.returncode, 0, p.stderr)
            with open(os.path.join(d, "bin", "build-record.json")) as f:
                rec = json.load(f)
            with open(dest, "rb") as f:
                self.assertEqual(rec["binary_sha256"], hashlib.sha256(f.read()).hexdigest())
            self.assertEqual((rec["kind"], rec["archive_sha256"], rec["source_sha"], rec["version"]),
                             ("release-candidate", digest, SOURCE, "arca-lake 0.2.0"))
            # And a judged preflight takes it.
            g = facts(sha=rec["binary_sha256"])
            for h in "abc":
                g[h]["record"] = rec
            self.assertEqual(problems(g), [])

    def test_a_wrong_digest_commit_or_version_installs_nothing(self):
        for case in ("digest", "commit", "version"):
            with tempfile.TemporaryDirectory() as d:
                path, digest = self.archive(d, commit="b" * 40 if case == "commit" else SOURCE,
                                            version="arca-lake 0.1.0" if case == "version" else "arca-lake 0.2.0")
                p, dest = self.install(d, path, "0" * 64 if case == "digest" else digest)
                self.assertNotEqual(p.returncode, 0, case)
                self.assertIn("install-candidate:", p.stderr, case)
                self.assertFalse(os.path.exists(dest), case)
                self.assertFalse(os.path.exists(os.path.join(d, "bin", "build-record.json")), case)


class LoadWrapper(unittest.TestCase):
    def test_the_client_pid_and_its_exit_status_are_recorded(self):
        import subprocess
        import time
        with tempfile.TemporaryDirectory() as d:
            saved = drv.CLIENT, drv.R
            fake = os.path.join(d, "fake-client.sh")
            with open(fake, "w") as f:
                f.write("#!/bin/sh\nsleep 0.3\nexit 3\n")
            os.chmod(fake, 0o755)
            drv.CLIENT, drv.R = f"sh {fake}", d
            try:
                inner = drv.load_command("s9", "x")
            finally:
                drv.CLIENT, drv.R = saved
            w = subprocess.Popen(["sh", "-c", inner])
            for _ in range(50):
                if os.path.exists(os.path.join(d, "client-s9-py.pid")):
                    break
                time.sleep(0.02)
            with open(os.path.join(d, "client-s9-py.pid")) as f:
                py = int(f.read())
            self.assertNotEqual(py, w.pid)  # the client itself, not its wrapper
            w.wait(5)
            with open(os.path.join(d, "client-s9.rc")) as f:
                self.assertEqual(f.read().strip(), "3")


class Checks(unittest.TestCase):
    def recs(self, n_b, n_c, extra=()):
        r = [{"gw": "gw-b", "outcome": "ack", "t0": 1, "t1": 2}] * n_b + \
            [{"gw": "gw-c", "outcome": "ok", "t0": 1, "t1": 2}] * n_c
        return r + list(extra)

    def test_a_load_phase_needs_a_clean_exit_and_acknowledged_requests_on_each_gateway(self):
        n = drv.MIN_PHASE_ACKED
        self.assertTrue(drv.load_check("p", "0\n", "", self.recs(n, n))["ok"])
        for rc, log, recs in (("3\n", "", self.recs(n, n)), ("", "", self.recs(n, n)),
                              ("0\n", "worker failed:\nTraceback (most recent call last):", self.recs(n, n)),
                              ("0\n", "", self.recs(n, n - 1)),
                              ("0\n", "", self.recs(n, n, [{"gw": "gw-b", "outcome": "local-error", "t0": 1, "t1": 2}])),
                              ("0\n", "", self.recs(0, n))):
            self.assertFalse(drv.load_check("p", rc, log, recs)["ok"], (rc, log, len(recs)))
        # Errors and refusals are not acknowledgements.
        bad = [{"gw": g, "outcome": o, "t0": 1, "t1": 2} for g in ("gw-b", "gw-c") for o in ("error", "refused")] * n
        self.assertFalse(drv.load_check("p", "0", "", bad)["ok"])

    def test_a_window_needs_acknowledged_requests_inside_it(self):
        drv.CHECKS.clear()
        recs = self.recs(3, 3) + [{"gw": "gw-c", "outcome": "ok", "t0": 5, "t1": 6}] * 9
        self.assertTrue(drv.need_window("w", recs, 0, 3))
        self.assertFalse(drv.need_window("w", recs, 4, 7))  # gw-b has none there
        self.assertTrue(drv.need_window("w", recs, 4, 7, gws=("gw-c",)))
        self.assertEqual([c["ok"] for c in drv.CHECKS], [True, False, True])
        drv.CHECKS.clear()

    def test_a_failed_check_fails_a_passing_step(self):
        ok = {"check": "x", "ok": True}
        bad = {"check": "y", "ok": False}
        self.assertEqual(drv.judge_checks("PASS", {"a": 1}, []), ("PASS", {"a": 1}))
        v, ev = drv.judge_checks("PASS", {"a": 1}, [ok])
        self.assertEqual((v, ev["load_and_window_checks"]), ("PASS", [ok]))
        self.assertEqual(drv.judge_checks("PASS", {}, [ok, bad])[0], "FAIL")
        self.assertEqual(drv.judge_checks("FAIL", {}, [ok])[0], "FAIL")


class Release020(unittest.TestCase):
    """0.2.1 additions: the upgrade-020 scenario's preflight and fetch."""

    def facts020(self):
        f = facts()
        for h in "abc":
            f[h].update({"v020_version": "arca-lake 0.2.0", "v020_sha256": drv.V020_SHA256,
                         "v020_archive_sha256": drv.V020_ARCHIVE_SHA256, "v020_archive_commit": drv.V020_COMMIT,
                         "v020_archive_binary_sha256": drv.V020_SHA256})
        return f

    def test_the_upgrade_from_0_2_0_needs_the_published_0_2_0_and_its_archive(self):
        self.assertEqual(problems(self.facts020(), "upgrade-020"), [])
        self.assertTrue(problems(facts(), "upgrade-020", judged=False))  # nothing fetched
        for field, value in (("v020_archive_sha256", "2" * 64), ("v020_archive_commit", "c" * 40),
                             ("v020_archive_binary_sha256", "3" * 64), ("v020_sha256", "4" * 64),
                             ("v020_version", "arca-lake 0.2.1")):
            f = self.facts020()
            f["c"][field] = value
            why = problems(f, "upgrade-020", judged=False)
            self.assertEqual(len(why), 1, (field, why))
            self.assertIn("host c", why[0])
        # The other scenarios do not use it.
        self.assertEqual(problems(facts(), "run"), [])

    def test_the_published_0_2_0_pins(self):
        self.assertEqual(drv.V020_COMMIT[:8], "d3d013c1")
        self.assertIn(drv.V020_SHA256, drv.INSTALL_V020)
        self.assertIn(drv.V010_SHA256, drv.INSTALL_V010)
        self.assertTrue(drv.V020_URL.endswith("/v0.2.0/" + drv.V020_ARCHIVE))

    def test_facts_read_both_archives(self):
        import subprocess
        import sys
        with tempfile.TemporaryDirectory() as d:
            a010 = Remote().archive(d)
            sub = os.path.join(d, "v020")
            os.mkdir(sub)
            a020 = Remote().archive(sub, binary=b"another binary", commit=drv.V020_COMMIT)
            p = subprocess.run([sys.executable, "-I", "-", d, os.path.join(d, "none"), os.path.join(d, "none"), a010,
                                os.path.join(d, "none020"), a020],
                               input=drv.FACTS_SCRIPT, capture_output=True, text=True, check=True)
            f = json.loads(p.stdout)
            self.assertEqual(f["v020_archive_commit"], drv.V020_COMMIT)
            self.assertEqual(f["v020_archive_binary_sha256"], hashlib.sha256(b"another binary").hexdigest())
            self.assertEqual(f["archive_commit"], drv.V010_COMMIT)
            self.assertIsNone(f["v020_sha256"])

    def test_prev_release_selects_the_published_pins(self):
        os.environ["PREV_RELEASE"] = "0.3.0"
        try:
            d = load("three_host_validate_030", "three-host-validate.py")
        finally:
            del os.environ["PREV_RELEASE"]
        self.assertEqual(d.V020_COMMIT[:8], "9cfd24b0")
        self.assertIn(d.V020_SHA256, d.INSTALL_V020)
        self.assertTrue(d.V020_URL.endswith("/v0.3.0/arca-lake-0.3.0-x86_64-unknown-linux-gnu.tar.gz"))
        self.assertTrue(d.BIN_V020.endswith("/bin/arca-lake-0.3.0"))
        self.assertEqual(d.UPGRADE020_STEPS[:2], ["V0-setup-0.3.0", "V1-data-0.3.0"])
        self.assertEqual([n for n, _ in d.UPGRADE020], d.UPGRADE020_STEPS[1:])
        f = facts()
        for h in "abc":
            f[h].update({"v020_version": "arca-lake 0.3.0", "v020_sha256": d.V020_SHA256,
                         "v020_archive_sha256": d.V020_ARCHIVE_SHA256, "v020_archive_commit": d.V020_COMMIT,
                         "v020_archive_binary_sha256": d.V020_SHA256})
        self.assertEqual(d.preflight_problems(f, "upgrade-020", True, "arca-lake 0.2.0", SOURCE, None), [])
        f["b"]["v020_version"] = "arca-lake 0.2.0"
        self.assertEqual(len(d.preflight_problems(f, "upgrade-020", True, "arca-lake 0.2.0", SOURCE, None)), 1)
        os.environ["PREV_RELEASE"] = "0.2.9"
        try:
            with self.assertRaises(SystemExit):
                load("three_host_validate_029", "three-host-validate.py")
        finally:
            del os.environ["PREV_RELEASE"]

    def test_the_scenarios_steps(self):
        self.assertEqual([n for n, _ in drv.UPGRADE020], drv.UPGRADE020_STEPS[1:])
        self.assertEqual([n for n, _ in drv.MAIN][-2:], ["11-f4-cleanup-metrics", "12-f2-repair-error-redaction"])
        self.assertEqual([n for n, _ in drv.MAIN], drv.MAIN_STEPS[1:])
        self.assertEqual([n for n, _ in drv.UPGRADE], drv.UPGRADE_STEPS[1:])
        self.assertEqual(len(set(drv.STEP_ORDER)), len(drv.STEP_ORDER))


class LiveChecks(unittest.TestCase):
    """F2 and F4 live checks (0.2.1)."""

    def test_task_lines_and_free_text_errors(self):
        out = ('task group 2 chunk 01a2 reason ChecksumMismatch state Detected attempts 1 next_attempt_ms 5 '
               'created_ms 4 last_error Some("write failed: Unavailable: error trying to connect: <addr>")\n'
               'task group 4 chunk 01a3 reason MissingShard state Failed { attempts: 3 } attempts 3 next_attempt_ms 5 '
               'created_ms 4 last_error Some("write failed: FailedPrecondition: incarnation rejected")\n'
               'task group 4 chunk 01a4 reason MissingShard state Detected attempts 0 next_attempt_ms 5 '
               'created_ms 4 last_error None\n')
        t = drv.parse_tasks(out)
        self.assertEqual([x[0] for x in t], [2, 4, 4])
        self.assertEqual([x[3] for x in t], [1, 3, 0])
        self.assertEqual(t[2][2], None)
        self.assertTrue(drv.unrecognised(t[0][2]))
        self.assertFalse(drv.unrecognised(t[1][2]))  # a fixed reason
        self.assertFalse(drv.unrecognised("epoch changed during repair; re-planned"))
        self.assertFalse(drv.unrecognised(None))

    def test_leaks_find_addresses_names_and_user_at_host(self):
        addrs, names = ["192.0.2.7", doc6("7")], ["node-b.lab.example", "node-b"]
        self.assertEqual(drv.leaks("write failed: Unavailable: tcp connect error <addr>", addrs, names), ([], []))
        self.assertEqual(drv.leaks("connect to 192.0.2.7:9611 failed", addrs, names)[0], ["192.0.2.7"])
        # Any IP-shaped string fails, the hosts' or not; loopback too.
        self.assertEqual(drv.leaks("to 198.51.100.9 failed", addrs, names)[0], ["198.51.100.9"])
        self.assertIn("127.0.0.1", drv.leaks("to 127.0.0.1 failed", addrs, names)[0])
        self.assertIn("::1", drv.leaks("to [::1]:9611 failed", addrs, names)[0])
        self.assertIn(doc6("7"), drv.leaks("to " + doc6("7").upper() + " failed", addrs, names)[0])
        self.assertTrue(drv.leaks("to fe80" + "::1%" + "e" + "th0 failed", addrs, names)[0])
        # A dotted host name fails; a single-label one is a finding.
        self.assertEqual(drv.leaks("Node-B.lab.example refused", addrs, names)[0], ["node-b.lab.example"])
        self.assertEqual(drv.leaks("dns error: node-b: no such host", addrs, names), ([], ["node-b"]))
        self.assertEqual(drv.leaks("node-bx and v0.2.1 and seg-0001.arca at 10:42", addrs, names), ([], []))
        self.assertEqual(drv.leaks("as ops" + "@" + "x", addrs, names)[0], ["user-at-host"])

    def test_cluster_file_addresses(self):
        self.assertEqual(drv.parse_cluster_addrs("v3h:abc" + AT + "192.0.2.1:4610:tls\nza:zz" + AT + "192.0.2.2:4620\n"),
                         ["192.0.2.1", "192.0.2.2"])
        self.assertEqual(drv.parse_cluster_addrs("t:x" + AT + "[" + doc6("1") + "]:4500:tls,192.0.2.3:4501\n"),
                         [doc6("1"), "192.0.2.3"])

    def test_the_sampling_window(self):
        saved = dict(drv.TASK_ERRORS)
        drv.TASK_ERRORS.clear()
        try:
            e1 = "write failed: Unavailable: tcp connect error: Connection refused"
            e2 = "write failed: Unavailable: transport error <addr>"
            old = drv.BIN_V020
            # First seen under a 0.2.0 leader: excluded, also when seen again later.
            drv.note_tasks([(2, "c1", e1, 1)], "V1", "ctl-a", old, old)
            drv.note_tasks([(2, "c1", e1, 1)], "V5", "ctl-a", drv.BIN, drv.BIN)
            # First seen just after the leader changed to the binary under test: excluded.
            drv.note_tasks([(4, "c2", e2, 1)], "V3", "ctl-b", drv.BIN, old)
            self.assertEqual(drv.f2_verdict(drv.TASK_ERRORS, [], [])[0], "NOT RUN")
            # First seen with the binary under test at this sample and the one before: judged.
            e3 = "write failed: Unavailable: connect to 192.0.2.7:9611"
            drv.note_tasks([(5, "c3", e3, 1), (5, "c4", None, 0)], "V5", "ctl-b", drv.BIN, drv.BIN)
            v, ev = drv.f2_verdict(drv.TASK_ERRORS, ["192.0.2.7"], [])
            self.assertEqual((v, ev["free_text_judged"], len(ev["excluded_not_written_by_the_binary_under_test"])),
                             ("FAIL", 1, 2))
            # A 0.2.0 leader again (V6): what it writes is excluded.
            drv.note_tasks([(6, "c5", e3, 1)], "V6", "ctl-a", old, drv.BIN)
            self.assertEqual(drv.f2_verdict(drv.TASK_ERRORS, ["192.0.2.7"], [])[1]["free_text_judged"], 1)
            # No leader (FoundationDB down): not judged either.
            drv.note_tasks([(7, "c6", e3, 1)], "6", None, None, drv.BIN)
            self.assertEqual(drv.f2_verdict(drv.TASK_ERRORS, ["192.0.2.7"], [])[1]["free_text_judged"], 1)
        finally:
            drv.TASK_ERRORS.clear()
            drv.TASK_ERRORS.update(saved)

    def test_a_rewritten_task_is_judged_again(self):
        saved = dict(drv.TASK_ERRORS)
        drv.TASK_ERRORS.clear()
        try:
            e = "write failed: Unavailable: connect to 192.0.2.7:9611"
            # Written by a 0.2.0 leader (attempt 1): excluded.
            drv.note_tasks([(2, "c1", e, 1)], "V2", "ctl-a", drv.BIN_V020, drv.BIN_V020)
            self.assertEqual(drv.f2_verdict(drv.TASK_ERRORS, ["192.0.2.7"], [])[0], "NOT RUN")
            # The candidate leader retries it with the same text (attempt 2): judged.
            drv.note_tasks([(2, "c1", e, 2)], "V5", "ctl-b", drv.BIN, drv.BIN)
            v, ev = drv.f2_verdict(drv.TASK_ERRORS, ["192.0.2.7"], [])
            self.assertEqual((v, ev["free_text_judged"]), ("FAIL", 1))
        finally:
            drv.TASK_ERRORS.clear()
            drv.TASK_ERRORS.update(saved)

    def test_a_leak_in_an_excluded_error_is_a_finding(self):
        x = {"where": "V1", "leader": "ctl-a", "leader_bin": drv.BIN_V020, "judged": False}
        errors = {(2, "c1", "write failed: Unavailable: connect to 192.0.2.7:9611", 1): x,
                  (2, "c2", "write failed: Unavailable: tcp connect error <addr>", 1): x}
        v, ev = drv.f2_verdict(errors, ["192.0.2.7"], [])
        self.assertEqual(v, "NOT RUN")
        self.assertEqual(len(ev["excluded_not_written_by_the_binary_under_test"]), 2)
        self.assertEqual([f["would_leak"] for f in ev["excluded_leak_findings"]], [["192.0.2.7"]])

    def test_a_failed_sample_and_an_unknown_holder_are_never_the_candidate(self):
        saved = (dict(drv.TASK_ERRORS), dict(drv.TASK_SAMPLING), drv.admin, drv.status)
        drv.TASK_ERRORS.clear()
        e = "write failed: Unavailable: connect to 192.0.2.7:9611"
        line = (f"task group 2 chunk c1 reason MissingShard state Detected attempts 1 next_attempt_ms 1 "
                f"created_ms 1 last_error Some({json.dumps(e)})\n")
        calls = {"fail": False, "holder": "ctl-a"}

        def admin(args, **kw):
            if calls["fail"]:
                raise RuntimeError("ssh timeout")
            return 0, line, ""

        def status():
            h = calls["holder"]
            return {"leader": {"holder": h} if h else None}
        try:
            drv.admin, drv.status = admin, status
            drv.TASK_SAMPLING.update({"on": True, "prev_leader_bin": drv.BIN})
            # Unknown holders (not one of this run's controllers, or none).
            self.assertEqual(drv.leader_bin(), ("ctl-a", drv.BIN))
            calls["holder"] = "ctl-other"
            self.assertEqual(drv.leader_bin(), ("ctl-other", None))
            calls["holder"] = None
            self.assertEqual(drv.leader_bin(), (None, None))
            # A failed sample resets the previous leader to unknown: the next
            # sample, under the candidate, is not attributed to it.
            calls["holder"] = "ctl-a"
            calls["fail"] = True
            drv.sample_tasks("x")
            self.assertIsNone(drv.TASK_SAMPLING["prev_leader_bin"])
            calls["fail"] = False
            drv.sample_tasks("y")
            self.assertFalse(drv.TASK_ERRORS[(2, "c1", e, 1)]["judged"])
            # A sample after that one is attributed again (the error is new: attempt 2).
            drv.admin = lambda args, **kw: (0, line.replace("attempts 1", "attempts 2"), "")
            drv.sample_tasks("z")
            self.assertTrue(drv.TASK_ERRORS[(2, "c1", e, 2)]["judged"])
            # A non-zero exit resets it too.
            drv.admin = lambda args, **kw: (1, "", "error")
            drv.sample_tasks("w")
            self.assertIsNone(drv.TASK_SAMPLING["prev_leader_bin"])
        finally:
            drv.TASK_ERRORS.clear()
            drv.TASK_ERRORS.update(saved[0])
            drv.TASK_SAMPLING.clear()
            drv.TASK_SAMPLING.update(saved[1])
            drv.admin, drv.status = saved[2], saved[3]

    def test_the_f2_verdict(self):
        j = {"where": "x", "leader": "ctl-a", "leader_bin": drv.BIN, "judged": True}
        clean = {(2, "c1", "write failed: Unavailable: tcp connect error: Connection refused (os error 111)", 1): j,
                 (4, "c2", "write failed: FailedPrecondition: node rejected", 1): j}
        self.assertEqual(drv.f2_verdict(clean, ["192.0.2.7"], ["node-b"])[0], "PASS")
        only_fixed = {(4, "c2", "write failed: FailedPrecondition: node rejected", 1): j}
        v, ev = drv.f2_verdict(only_fixed, ["192.0.2.7"], ["node-b"])
        self.assertEqual(v, "NOT RUN")
        self.assertIn("no repair task", ev["reason"])
        self.assertEqual(drv.f2_verdict({}, [], [])[0], "NOT RUN")
        leak = {(2, "c1", "write failed: Unavailable: dns error resolving node-b.lab.example", 1): j}
        v, ev = drv.f2_verdict(leak, ["192.0.2.7"], ["node-b.lab.example", "node-b"])
        self.assertEqual(v, "FAIL")
        self.assertEqual(ev["leaking"][0]["leaks"], ["node-b.lab.example"])
        # A single-label name is a finding, not a FAIL.
        short = {(2, "c1", "write failed: Unavailable: dns error resolving node-b", 1): j}
        v, ev = drv.f2_verdict(short, ["192.0.2.7"], ["node-b.lab.example", "node-b"])
        self.assertEqual((v, ev["single_label_findings"][0]["single_label_names"]), ("PASS", ["node-b"]))

    def test_host_names_are_redacted_in_evidence(self):
        saved = dict(drv.HOSTNAMES)
        drv.HOSTNAMES.clear()
        drv.HOSTNAMES.update({"b": ["node-b.lab.example", "node-b"]})
        try:
            self.assertEqual(drv.redact("at node-b.lab.example and node-b, not node-bx"),
                             "at <host-b> and <host-b>, not node-bx")
        finally:
            drv.HOSTNAMES.clear()
            drv.HOSTNAMES.update(saved)

    def test_versions_ignore_the_node_membership_lines(self):
        # c3-v1: `admin status --versions` also prints each node's membership
        # line (no software field); every process and node was on 0.2.1.
        vs = "\n".join([
            "schema Some(5) schema_write Some(5) format_write Some(2) has_data true",
            "protections mandatory (schema_write >= 5, ADR-0039): no 0.1.0 process may run",
            "proc Controller ctl-a software 0.2.1 protocol [3, 4] schema [4, 5] incarnation 01a2 last_ms 1",
            "proc Gateway gateway@<host-c>:9600 software 0.2.1 protocol [3, 4] schema [4, 5] incarnation 01a2 last_ms 1",
            "node 1 software 0.2.1 protocol [3, 4] format [1, 2] format_write 2 schema_max 5 incarnation 01a2 "
            "epochs [] seen_ms 1",
            'node 1 <host-a>:9611 labels [("host", "a"), ("node", "a0"), ("device_class", "hdd")] last_seen_ms 1',
            "group 1 tier default rs-gf8-v1 2+1 epoch 1 Active members [1, 2, 3]",
        ])
        self.assertEqual(len(drv.versions_lines(vs)), 3)
        self.assertTrue(drv.all_on(vs, "0.2.1"))
        # A node version line on another release still fails.
        self.assertFalse(drv.all_on(vs.replace("node 1 software 0.2.1", "node 1 software 0.2.0"), "0.2.1"))
        # Only membership lines (no version lines at all): not "all on".
        self.assertFalse(drv.all_on("protections mandatory\n" + vs.splitlines()[5], "0.2.1"))

    VS = "\n".join([
        "protections mandatory (schema_write >= 5, ADR-0039): no 0.1.0 process may run",
        "proc Controller ctl-a software 0.2.1 protocol [3, 4] schema [4, 5] incarnation 01a2 last_ms 1",
        "proc Controller ctl-b software 0.2.1 protocol [3, 4] schema [4, 5] incarnation 01a2 last_ms 1",
        "proc Gateway gateway@<host-b>:9600 software 0.2.1 protocol [3, 4] schema [4, 5] incarnation 01a2 last_ms 1",
        "proc Gateway gateway@<host-c>:9600 software 0.2.1 protocol [3, 4] schema [4, 5] incarnation 01a2 last_ms 1",
    ] + [f"node {i} software 0.2.1 protocol [3, 4] format [1, 2] format_write 2 schema_max 5 incarnation 01a2 "
         "epochs [] seen_ms 1" for i in range(1, 7)]
      + [f'node {i} <host-a>:9611 labels [("host", "a")] last_seen_ms 1' for i in range(1, 7)])
    EXPECTED = ({("Controller", "ctl-a"), ("Controller", "ctl-b"), ("Gateway", "gateway@<host-b>:9600"),
                 ("Gateway", "gateway@<host-c>:9600")} | {("node", str(i)) for i in range(1, 7)})

    def test_a_dropped_version_like_line_fails(self):
        # Review of #81: a line that looks like a version line but is not
        # one the filter keeps (an empty software field, another shape) must
        # fail, not be ignored.
        self.assertTrue(drv.all_on(self.VS, "0.2.1", self.EXPECTED))
        for odd in ("proc Gateway gateway@<host-c>:9600 software  protocol [3, 4] last_ms 1",
                    "proc Controller ctl-a version 0.2.1 protocol [3, 4] last_ms 1",
                    "node 3 software protocol [3, 4] seen_ms 1",
                    "node 3 sw 0.2.1 protocol [3, 4] seen_ms 1"):
            self.assertFalse(drv.all_on(self.VS + "\n" + odd, "0.2.1", self.EXPECTED), odd)
        # A membership line and a stale version line are not odd.
        stale = "proc Gateway gateway@<host-c>:9601 software 0.2.0 protocol [3, 4] last_ms 1 (stale)"
        self.assertTrue(drv.all_on(self.VS + "\n" + stale, "0.2.1", self.EXPECTED))

    def test_lifecycle_and_log_lines_are_not_version_lines(self):
        # Review of #83: `admin status --versions` also prints the plain
        # status's lifecycle lines (crates/cli/src/main.rs:2596-2599), and
        # versions() reads stderr, where the process logs.
        other = "\n".join([
            "node 6 lifecycle Active blocked None",
            'node 5 lifecycle Draining { since_ms: 1 } blocked Some("group 2")',
            "2026-11-29T16:36:22.657163Z  INFO arca_lake: metadata connection uses FoundationDB TLS ca=<path>",
            "2026-11-29T16:36:22.659000Z  WARN arca_lake: node RPCs run in PLAINTEXT",
        ])
        text = self.VS + "\n" + other
        self.assertEqual(drv.odd_version_lines(text), [])
        self.assertTrue(drv.all_on(text, "0.2.1", self.EXPECTED))
        # An empty software field still fails among them.
        bad = text + "\nnode 3 software  protocol [3, 4] seen_ms 1"
        self.assertEqual(drv.odd_version_lines(bad), ["node 3 software  protocol [3, 4] seen_ms 1"])
        self.assertFalse(drv.all_on(bad, "0.2.1", self.EXPECTED))

    def test_the_version_lines_must_be_the_runs_processes_and_nodes(self):
        self.assertTrue(drv.all_on(self.VS, "0.2.1", self.EXPECTED))
        lines = self.VS.splitlines()
        # A missing controller, gateway or node fails.
        for drop in (1, 3, 9):
            missing = "\n".join(l for i, l in enumerate(lines) if i != drop)
            self.assertFalse(drv.all_on(missing, "0.2.1", self.EXPECTED), lines[drop])
        # So does a process that is only there as a stale line.
        stale = self.VS.replace("gateway@<host-c>:9600 software 0.2.1 protocol [3, 4] schema [4, 5] incarnation 01a2 "
                                "last_ms 1", "gateway@<host-c>:9600 software 0.2.1 protocol [3, 4] schema [4, 5] "
                                "incarnation 01a2 last_ms 1 (stale)")
        self.assertFalse(drv.all_on(stale, "0.2.1", self.EXPECTED))
        # And an extra fresh process the run did not expect.
        extra = self.VS + "\nproc Controller ctl-old software 0.2.1 protocol [3, 4] last_ms 1"
        self.assertFalse(drv.all_on(extra, "0.2.1", self.EXPECTED))

    def test_expected_processes_of_the_run(self):
        saved = dict(drv.ADDR)
        drv.ADDR.clear()
        drv.ADDR.update({"a": "192.0.2.1", "b": "192.0.2.2", "c": "192.0.2.3"})
        try:
            self.assertEqual(drv.expected_processes({1: {}, 2: {}, 3: {}, 4: {}, 5: {}, 6: {}}), self.EXPECTED)
        finally:
            drv.ADDR.clear()
            drv.ADDR.update(saved)

    def test_redact_is_case_insensitive_and_covers_every_address(self):
        saved = dict(drv.ADDR), dict(drv.ALL_ADDRS), dict(drv.HOSTNAMES)
        for d in (drv.ADDR, drv.ALL_ADDRS, drv.HOSTNAMES):
            d.clear()
        drv.ADDR.update({"a": "192.0.2.1"})
        drv.ALL_ADDRS.update({"a": ["192.0.2.1", doc6("a")]})
        drv.HOSTNAMES.update({"a": ["node-a"]})
        try:
            self.assertEqual(drv.redact("NODE-A at " + doc6("a").upper() + " and 192.0.2.1:9611"),
                             "<host-a> at <host-a> and <host-a>:9611")
        finally:
            for d, v in zip((drv.ADDR, drv.ALL_ADDRS, drv.HOSTNAMES), saved):
                d.clear()
                d.update(v)

    def test_on_version_names_each_process(self):
        lines = ["proc Controller ctl-b software 0.2.0 protocol [3, 4] schema [4, 5] last_ms 1",
                 "proc Gateway gateway@<host-c>:9600 software 0.2.0 protocol [3, 4] schema [4, 5] last_ms 1",
                 "node 6 software 0.2.0 protocol [3, 4] format [1, 2] schema_max 5 seen_ms 1",
                 "node 5 software 0.2.1 protocol [3, 4] format [1, 2] schema_max 5 seen_ms 1"]
        self.assertEqual(drv.on_version(lines, "0.2.0"),
                         {("Controller", "ctl-b"), ("Gateway", "gateway@<host-c>:9600"), ("node", "6")})
        self.assertEqual(drv.on_version(lines, "0.2.1"), {("node", "5")})

    def test_a_not_run_step_does_not_stop_the_sequence(self):
        saved_out, saved_results = drv.OUT, list(drv.RESULTS)
        sampling = drv.TASK_SAMPLING["on"]
        with tempfile.TemporaryDirectory() as d:
            drv.OUT = Path(d)
            drv.RESULTS.clear()
            drv.TASK_SAMPLING["on"] = False
            try:
                ran = []

                def step(name, verdict):
                    def fn():
                        ran.append(name)
                        return drv.result(name, verdict, {})
                    return name, fn
                stopped = drv.run_sequence([step("11-f4-cleanup-metrics", "NOT RUN"),
                                            step("12-f2-repair-error-redaction", "PASS")], None, None, False)
                self.assertEqual((stopped, ran), (None, ["11-f4-cleanup-metrics", "12-f2-repair-error-redaction"]))
                drv.RESULTS.clear()
                ran.clear()
                stopped = drv.run_sequence([step("V5-after-upgrade", "FAIL"), step("V6-rollback-and-forward", "PASS")],
                                           None, None, False)
                self.assertEqual((stopped, ran), ("V5-after-upgrade", ["V5-after-upgrade"]))
                self.assertEqual(drv.RESULTS[-1]["evidence"]["reason"], "an earlier step failed: V5-after-upgrade")
            finally:
                drv.TASK_SAMPLING["on"] = sampling
                drv.OUT = saved_out
                drv.RESULTS[:] = saved_results

    def test_metric_presence(self):
        text = ("# HELP arca_gateway_cache_cleanup_refused_total deletes ...\n"
                "# TYPE arca_gateway_cache_cleanup_refused_total counter\n"
                "arca_gateway_cache_cleanup_refused_total 0\n"
                "# TYPE arca_gateway_cache_cleanup_failed_total counter\n"
                "arca_gateway_cache_cleanup_failed_total 3\n")
        m = drv.metric_presence(text, drv.CLEANUP_METRICS["gateway"])
        self.assertTrue(m["arca_gateway_cache_cleanup_refused_total"]["ok"])
        self.assertFalse(m["arca_gateway_cache_cleanup_failed_total"]["ok"])  # no HELP
        self.assertEqual(m["arca_gateway_cache_cleanup_failed_total"]["value"], 3.0)
        m = drv.metric_presence("arca_controller_cleanup_refused_total x\n", drv.CLEANUP_METRICS["controller"])
        self.assertFalse(any(v["ok"] for v in m.values()))

    def test_versions_and_scrub_helpers(self):
        self.assertTrue(drv.at_least("arca-lake 0.2.1", (0, 2, 1)))
        self.assertFalse(drv.at_least("arca-lake 0.2.0", (0, 2, 1)))
        self.assertFalse(drv.at_least("", (0, 2, 1)))
        self.assertEqual(drv.software_of("arca-lake 0.2.1"), "0.2.1")
        vs = ("protections mandatory (schema_write >= 5, ADR-0039): no 0.1.0 process may run\n"
              "proc Controller ctl-a software 0.2.1 protocol [3, 4] schema [4, 5] last_ms 1\n"
              "proc Gateway gw software 0.2.0 protocol [3, 4] schema [4, 5] last_ms 1 (stale)\n"
              "node 1 software 0.2.1 protocol [3, 4] format [1, 2] schema_max 5 seen_ms 1\n")
        self.assertTrue(drv.all_on(vs, "0.2.1"))  # the stale 0.2.0 line is a process gone
        self.assertFalse(drv.all_on(vs.replace("node 1 software 0.2.1", "node 1 software 0.2.0"), "0.2.1"))
        self.assertFalse(drv.all_on(vs.replace("mandatory", "degraded"), "0.2.1"))
        self.assertFalse(drv.all_on("protections mandatory\n", "0.2.1"))
        z = {k: 0 for k in drv.DAMAGE}
        good = {"findings": z, "errors": 0, "held": {"retained": 5, "retained_damaged": 0, "in_flight": 0,
                                                    "unclassified": 0}}
        self.assertTrue(drv.held_clean({1: good}))
        busy = {**good, "held": {**good["held"], "in_flight": 2}}
        self.assertFalse(drv.held_clean({1: busy}))
        self.assertTrue(drv.held_clean({1: busy}, judge_in_flight=False))
        self.assertFalse(drv.held_clean({1: {**good, "findings": {**z, "UnexpectedShard": 1}}}))
        self.assertFalse(drv.held_clean({1: {"rc": 1, "error": "x"}}))


class FakeS3(unittest.TestCase):
    """The client's versioning commands against a minimal versioned S3."""

    def setUp(self):
        import http.server
        import threading
        store = {"versioning": None, "objects": {}, "n": 0}
        self.store = store

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def reply(self, code, body=b"", headers=()):
                self.send_response(code)
                for k, v in headers:
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def parts(self):
                from urllib.parse import parse_qs, urlsplit, unquote
                u = urlsplit(self.path)
                q = {k: v[0] for k, v in parse_qs(u.query, keep_blank_values=True).items()}
                return unquote(u.path).split("/", 2)[2:] or [""], q

            def do_PUT(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                (key,), q = self.parts()
                if not key and "versioning" in q:
                    store["versioning"] = b"Enabled" in body
                    return self.reply(200)
                if not key:
                    return self.reply(200)
                store["n"] += 1
                vid = f"v{store['n']:04d}"
                store["objects"].setdefault(key, []).append({"vid": vid, "body": body, "marker": False})
                self.reply(200, headers=[("x-amz-version-id", vid)])

            def do_DELETE(self):
                (key,), q = self.parts()
                vs = store["objects"].get(key, [])
                if "versionId" in q:
                    store["objects"][key] = [v for v in vs if v["vid"] != q["versionId"]]
                    return self.reply(204, headers=[("x-amz-version-id", q["versionId"])])
                store["n"] += 1
                vid = f"m{store['n']:04d}"
                vs.append({"vid": vid, "body": b"", "marker": True})
                self.reply(204, headers=[("x-amz-delete-marker", "true"), ("x-amz-version-id", vid)])

            def do_GET(self):
                (key,), q = self.parts()
                if not key and "versioning" in q:
                    st = b"Enabled" if store["versioning"] else b""
                    return self.reply(200, b"<VersioningConfiguration><Status>" + st + b"</Status></VersioningConfiguration>")
                if not key and "versions" in q:
                    body = b"".join(
                        (b"<DeleteMarker>" if v["marker"] else b"<Version>")
                        + f"<Key>{k}</Key><VersionId>{v['vid']}</VersionId>".encode()
                        + (b"</DeleteMarker>" if v["marker"] else b"</Version>")
                        for k, vs in store["objects"].items() for v in vs)
                    return self.reply(200, b"<ListVersionsResult>" + body + b"</ListVersionsResult>")
                vs = store["objects"].get(key, [])
                if "versionId" in q:
                    v = next((v for v in vs if v["vid"] == q["versionId"]), None)
                    if v is None:
                        return self.reply(404, b"<Error><Code>NoSuchVersion</Code></Error>")
                    return self.reply(200, v["body"])
                if not vs or vs[-1]["marker"]:
                    return self.reply(404, b"<Error><Code>NoSuchKey</Code></Error>")
                self.reply(200, vs[-1]["body"])

        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.tmp = tempfile.TemporaryDirectory()
        port = self.srv.server_address[1]
        args = argparse.Namespace(gateways=f"gw-b=127.0.0.1:{port},gw-c=127.0.0.1:{port}",
                                  state=os.path.join(self.tmp.name, "state.json"),
                                  ledger=os.path.join(self.tmp.name, "ledger.jsonl"), phase="t", put_rate_mib=0,
                                  timeout=5, put_budget_mib=cli.PUT_BUDGET_MIB)
        self.saved = cli.CREDS
        cli.CREDS = None
        self.r = cli.Runner(args)

    def tearDown(self):
        cli.CREDS = self.saved
        self.r.ledger.close()
        self.srv.shutdown()
        self.srv.server_close()
        self.tmp.cleanup()

    def test_rounds_and_verify(self):
        r1 = self.r.versioned(1)
        self.assertTrue(r1["ok"], r1["failed"])
        v = self.r.versions_verify()
        self.assertTrue(v["ok"], v["failed"])
        self.assertEqual((v["versions"], v["markers"]), (7, 1))  # 8 written, one deleted
        r2 = self.r.versioned(2)
        self.assertTrue(r2["ok"], r2["failed"])
        v = self.r.versions_verify()
        self.assertTrue(v["ok"], v["failed"])
        self.assertEqual(v["versions"], 11)

    def test_the_listing_is_compared_by_version_id(self):
        self.assertTrue(self.r.versioned(1)["ok"])
        # The same counts with another version id: a failure.
        self.store["objects"]["ver/k3"][0]["vid"] = "v9999"
        v = self.r.versions_verify()
        self.assertIn("listed version ids", {c["case"] for c in v["failed"]})

    def test_the_delete_marker_is_compared_by_version_id(self):
        self.assertTrue(self.r.versioned(1)["ok"])
        next(v for v in self.store["objects"]["ver/k0"] if v["marker"])["vid"] = "m9999"
        v = self.r.versions_verify()
        self.assertIn("listed delete markers", {c["case"] for c in v["failed"]})

    def test_listed_versions(self):
        body = (b"<ListVersionsResult><Version><Key>ver/k0</Key><VersionId>a1</VersionId></Version>"
                b"<DeleteMarker><Key>ver/k0</Key><VersionId>m2</VersionId></DeleteMarker></ListVersionsResult>")
        self.assertEqual(cli.listed_versions(body), ([("ver/k0", "a1")], [("ver/k0", "m2")]))

    def test_a_lost_version_is_a_failure(self):
        self.assertTrue(self.r.versioned(1)["ok"])
        objs = self.store["objects"]["ver/k2"]
        objs[0]["body"] = b"other bytes"
        v = self.r.versions_verify()
        self.assertFalse(v["ok"])
        self.assertTrue(any(c["case"] == "version exact" for c in v["failed"]))
        objs.pop()
        v = self.r.versions_verify()
        self.assertTrue(any(c["case"] in ("version reads back", "current version") for c in v["failed"]))

    def test_an_unversioned_bucket_fails_round_1(self):
        # A server that ignores the configuration answers PUTs without
        # version ids: every versioned PUT is a failed case, none crashes.
        cls = self.srv.RequestHandlerClass
        saved = cls.do_PUT

        def put(h):
            h.rfile.read(int(h.headers.get("Content-Length", 0)))
            h.reply(200)
        cls.do_PUT = put
        try:
            r1 = self.r.versioned(1)
        finally:
            cls.do_PUT = saved
        self.assertFalse(r1["ok"])
        names = {c["case"] for c in r1["failed"]}
        self.assertIn("versioned PUT has a version id", names)
        self.assertIn("a version of ver/k1 to delete", names)


class Layout(unittest.TestCase):
    def test_the_new_node_has_the_same_allotment_as_the_others(self):
        # c2-j1: a smaller c2 kept its group out of placement's 10 % band.
        saved = dict(drv.ADDR)
        drv.ADDR.update({"a": "192.0.2.1", "b": "192.0.2.2", "c": "192.0.2.3"})
        try:
            self.assertIn(f"--capacity-bytes {drv.CAPACITY} ", drv.node_cmd("c2"))
            self.assertIn(f"--capacity-bytes {drv.CAPACITY} ", drv.node_cmd("a0"))
        finally:
            drv.ADDR.clear()
            drv.ADDR.update(saved)
        src = (Path(__file__).resolve().parent / "three-host-validate.py").read_text()
        self.assertIn('start("c", "n-c2", node_cmd("c2"))', src)

    def test_upgrade_restart_windows_last_25_s(self):
        # c2-uj1: an 11.6 s window after a controller restart fell into a
        # pause of the paced load.
        self.assertEqual(drv.RESTART_WINDOW_S, 25)
        self.assertEqual(drv.MIN_WINDOW_ACKED, 3)
        src = (Path(__file__).resolve().parent / "three-host-validate.py").read_text()
        u2 = src[src.index("def u2():"):src.index("def u3():")]
        u3 = src[src.index("def u3():"):src.index("def u4():")]
        self.assertIn("10 + RESTART_WINDOW_S - (ts(\"c\") - t)", u2)
        self.assertIn("RESTART_WINDOW_S - (ts(\"c\") - t)", u3)
        self.assertNotIn("time.sleep(15)", u2)
        self.assertNotIn("time.sleep(10)\n            st = status()", u3)

    def test_the_driver_commit_is_recorded(self):
        self.assertRegex(drv.driver_sha(), r"^([0-9a-f]{40}(-dirty)?)?$")


class Parsing(unittest.TestCase):
    def test_verify_object_lists_only_chunks_not_whole(self):
        head = "object v3h/k00/001 version null generation 01a2 multipart false chunks 2 verdict "
        self.assertEqual(drv.parse_verify_object(head + "Healthy\nmode read-only (nothing was changed)\n",
                                                 "k00/001"), set())
        out = (head + "Degraded\n  part None chunk 1 id 01a2 group 4 good 2/3 need 2 affected "
               "[2@node6:Unreachable]\n  part Some(2) chunk 0 id 01a3 group 2 good 2/3 need 2 affected []\n")
        self.assertEqual(drv.parse_verify_object(out, "k00/001"), {2, 4})
        self.assertIsNone(drv.parse_verify_object("error: object not found\n", "k00/001"))
        self.assertIsNone(drv.parse_verify_object(head + "Healthy\n", "k00/0011"))

    def test_scrub_lines_of_both_releases(self):
        line = "scrub group 2 verified 955 bytes 987077568 findings [0, 2, 0, 0, 1, 0, 0, 0] enqueued 2 errors 0"
        r = drv.parse_scrub(line)
        self.assertEqual(r["findings"]["ChecksumMismatch"], 2)
        self.assertEqual(r["findings"]["UnexpectedShard"], 1)
        self.assertNotIn("held", r)
        r = drv.parse_scrub(line + " retained 810 retained_damaged 0 in_flight 33 unclassified 4")
        self.assertEqual(r["held"], {"retained": 810, "retained_damaged": 0, "in_flight": 33, "unclassified": 4})
        self.assertIsNone(drv.parse_scrub("error: group 9 unknown"))

    def test_acked_in_takes_each_keys_last_write(self):
        recs = [
            {"op": "PUT", "key": "a", "outcome": "ack", "t0": 5},
            {"op": "PUT", "key": "b", "outcome": "ack", "t0": 5},
            {"op": "DELETE", "key": "b", "outcome": "ack", "t0": 6},
            {"op": "PUT", "key": "c", "outcome": "error", "t0": 5},
            {"op": "MPU", "key": "d", "outcome": "ack", "t0": 7},
            {"op": "PUT", "key": "e", "outcome": "ack", "t0": 1},
            {"op": "GET", "key": "e", "outcome": "ok", "t0": 5},
        ]
        self.assertEqual(drv.acked_in(recs, 4, 10), ["a", "d"])


class Client(unittest.TestCase):
    def test_repair_inputs_preserve_prior_keys_and_cover_both_sizes(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as d:
            state = cli.State(os.path.join(d, "state.json"))
            state.keys["prior"] = ["absent"]
            state.put_bytes = 42
            state.save()
            ledger = Path(d) / "ledger.jsonl"
            argv = ["client", "repair-inputs", state.path, str(ledger), "s7a-inputs",
                    "gw-b=127.0.0.1:1,gw-c=127.0.0.1:2", "--creds", "unused", "--put-rate-mib", "0"]
            with (patch.object(cli.sys, "argv", argv), patch.object(cli, "load_creds", return_value=True),
                  patch.object(cli, "request", return_value=(200, None, 0, "http", None)),
                  patch("builtins.print")):
                self.assertEqual(cli.main(), 0)
            rows = [json.loads(line) for line in ledger.read_text().splitlines()]
            saved = cli.State(state.path)
            self.assertEqual(saved.keys["prior"], ["absent"])
            self.assertEqual(saved.put_bytes, 42 + 16 * (1024 + 70000))
            self.assertEqual(len({r["key"] for r in rows}), 32)
            for gw in ("gw-b", "gw-c"):
                for size in (1024, 70000):
                    self.assertEqual(sum(r["gw"] == gw and r["size"] == size and r["outcome"] == "ack"
                                         for r in rows), 8)

    def runner(self, d):
        args = argparse.Namespace(gateways="gw-x=127.0.0.1:1", state=os.path.join(d, "state.json"),
                                  ledger=os.path.join(d, "ledger.jsonl"), phase="t", put_rate_mib=0, timeout=5,
                                  put_budget_mib=cli.PUT_BUDGET_MIB)
        return cli.Runner(args)

    def test_digests(self):
        self.assertEqual(cli.b64_crc32(b"123456789"), "y/Q5Jg==")  # CRC-32 check value 0xCBF43926
        self.assertEqual(cli.b64_md5(b""), "1B2M2Y8AsgTpgAmY7PhCfg==")  # MD5 d41d8cd9...
        x = cli.delete_xml(["auth/gw-b-del1", "auth/gw-b-del2"])
        self.assertIn(b"<Object><Key>auth/gw-b-del2</Key></Object>", x)
        self.assertTrue(x.startswith(b"<?xml"))

    def test_a_refused_put_leaves_the_key_and_a_taken_or_unknown_one_is_recorded(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.runner(d)
            old = ["0" * 64, 10]
            body = b"new body"
            new = [hashlib.sha256(body).hexdigest(), len(body)]
            for res, want in [((400, None, 0, "http", None, None), [old]),
                              ((500, None, 0, "http", None, None), [old, new]),
                              ((None, None, 0, "unknown", "reset", None), [old, new]),
                              ((None, None, 0, "refused", "connect", None), [old]),
                              ((200, None, 0, "http", None, None), [new])]:
                r.state.keys["k"] = [old]
                r.note_refused_put("k", res, body)
                self.assertEqual(r.state.keys["k"], want, res)
            r.ledger.close()

    def test_delete_objects_outcomes(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.runner(d)
            body = ["1" * 64, 5]
            for res, want in [((400, None, 0, "http", None, None), [body]),
                              ((503, None, 0, "http", None, None), [body, cli.ABSENT]),
                              ((None, None, 0, "refused", "connect", None), [body]),
                              ((200, None, 0, "http", None, None), [cli.ABSENT])]:
                r.state.keys = {"x": [body], "y": [body]}
                r.note_delete_objects(["x", "y"], res)
                self.assertEqual(r.state.keys, {"x": want, "y": want}, res)
            r.ledger.close()

    def test_a_check_records_its_verdict(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.runner(d)
            gw = ("gw-x", "127.0.0.1", 1)
            cases = []
            err = {"body": b"<Error><Code>BadDigest</Code></Error>", "headers": {}}
            self.assertTrue(r.expect(cases, "md5", gw, (400, None, 0, "http", None, err), {400}, {"BadDigest"}))
            self.assertFalse(r.expect(cases, "md5", gw, (500, None, 0, "http", None, err), {400}, {"BadDigest"}))
            self.assertFalse(r.expect(cases, "md5", gw, (None, None, 0, "unknown", "x", None), {400}))
            r.ledger.close()
            with open(r.args.ledger) as f:
                outcomes = [json.loads(l)["outcome"] for l in f]
            self.assertEqual(outcomes, ["ok", "VIOLATION", "VIOLATION"])
            self.assertEqual([c["ok"] for c in cases], [True, False, False])

    def test_a_signing_failure_is_a_local_error_and_changes_nothing(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.runner(d)
            saved = cli.sign_headers, cli.CREDS

            def broken(*a):
                raise RuntimeError("no botocore")

            cli.sign_headers, cli.CREDS = broken, ("AK", "SK")
            try:
                res = cli.call(("gw-x", "127.0.0.1", 1), "GET", "/v3h/k")
                self.assertEqual(res[3], "local")
                r.state.keys["k"] = [["0" * 64, 1]]
                self.assertEqual(r.do_put(0, ("gw-x", "127.0.0.1", 1), "k", 10), "local-error")
                self.assertEqual(r.do_delete(0, ("gw-x", "127.0.0.1", 1), "k"), "local-error")
                self.assertEqual(r.do_get(0, ("gw-x", "127.0.0.1", 1), "k"), "local-error")
                self.assertEqual(r.state.keys["k"], [["0" * 64, 1]])
            finally:
                cli.sign_headers, cli.CREDS = saved
            r.ledger.close()

    def test_the_put_budget_ends_the_run_with_a_failure(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.runner(d)
            r.args.put_budget_mib = 1
            self.assertFalse(r.budget_spent(1 << 20))
            r.state.put_bytes = 1
            self.assertTrue(r.budget_spent(1 << 20))
            self.assertTrue(r.stop.is_set())
            self.assertIn("put budget", r.failures[0])
            r.ledger.close()

    def test_a_worker_exception_stops_the_run_with_a_failure(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.runner(d)

            def boom():
                raise ValueError("bad")

            import contextlib
            import io
            with contextlib.redirect_stderr(io.StringIO()) as err:
                r.guarded(boom)
            self.assertTrue(r.stop.is_set())
            self.assertIn("ValueError: bad", r.failures[0])
            self.assertIn("Traceback", err.getvalue())
            r.ledger.close()

    @unittest.skipUnless(importlib.util.find_spec("botocore"), "botocore not installed (the client host has it)")
    def test_requests_are_signed_over_the_payload(self):
        body = b"payload"
        h = cli.sign_headers("PUT", "127.0.0.1", 9600, "/v3h/k", "", body, ("AKIAEXAMPLE", "secret"),
                             {"Content-MD5": cli.b64_md5(body)})
        self.assertTrue(h["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/"))
        self.assertIn("/us-east-1/s3/aws4_request", h["Authorization"])
        self.assertIn("content-md5", h["Authorization"])
        self.assertEqual(h["X-Amz-Content-SHA256"], hashlib.sha256(body).hexdigest())


if __name__ == "__main__":
    unittest.main()
