"""The seventh campaign, r110-c7 (docs/verification/r110-c7-plan.md, D16a,
D17a, D18a): r110-c6's runs and rules, the closure on every CAP and S run,
the test's FoundationDB traces kept for the whole run, and every host's
disks and CPU sampled each second (``hostio``), read by no criterion.
Local tests only, never a host measurement."""

import copy
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from r110 import campaign as c3, cap, driver, hostio, judge, remote
from r110.tests import test_c3 as t3
from r110.tests import test_c5 as t5
from r110.tests import test_c6 as t6
from r110.tests import test_driver as td

R_B = t5.R_B


def c7_id(lb, day=1):
    return f"r110-c7-{lb}-2027010{day}T000000Z"


class Base(t5.Base):
    CAMP, RECORD = c3.CAMPAIGN7, c3.C7_RECORD

    def claim(self, cfg, command="run", **extra):
        with mock.patch.object(c3, "check_c6_cap2", lambda entries: None):
            return super().claim(cfg, command, **extra)


class RunIds(unittest.TestCase):
    def test_run_ids_kinds_and_rules(self):
        for lb, k in (("m1", "m"), ("m2", "m"), ("cap1", c3.CAP), ("cap2", c3.CAP), ("s1", "s")):
            rid = c7_id(lb)
            self.assertEqual((c3.label(rid), c3.campaign_of(rid), c3.kind(rid)), (lb, c3.CAMPAIGN7, k))
            self.assertEqual(c3.accounted_run(rid), k != "m")
            self.assertEqual(c3.stage4_order(rid), None if k == "m" else cap.REFUSAL_FIRST)
            # The closure on every CAP and S run (none ran before it).
            self.assertEqual(c3.closure_run(rid), k != "m")
            self.assertTrue(c3.observed_run(rid))
        for lb in ("s2", "cap3", "m3"):
            self.assertIsNone(c3.label(c7_id(lb)))
        self.assertIn(c3.CAMPAIGN7, judge.AMENDED)
        self.assertIn(c3.CAMPAIGN7, c3.OWN_M)
        self.assertEqual(c3.C6_RULES, (c3.CAMPAIGN6, c3.CAMPAIGN7))
        self.assertEqual(c3.campaign_record(c3.CAMPAIGN7), c3.C7_RECORD)
        # r110-c6's runs keep their rules and observe nothing.
        self.assertEqual([lb for lb in ("m1", "cap1", "cap2", "s1") if c3.closure_run(t6.c6_id(lb))], ["cap2", "s1"])
        self.assertFalse(any(c3.observed_run(t6.c6_id(lb)) for lb in ("m1", "cap1", "s1")))

    def test_d1_is_three_fortieths(self):
        self.assertEqual(c3.s_values(105_876, c3.CAMPAIGN7), c3.s_values(105_876, c3.CAMPAIGN6))
        self.assertEqual(c3.s_values(105_876, c3.CAMPAIGN7)["d1"], 7_940)

    def test_the_collection_limits(self):
        self.assertEqual(c3.collection_minimum(t6.c6_id("s1")), (256 << 20, 512 << 20))
        self.assertIsNone(c3.collection_minimum(t6.c6_id("cap1")))
        for lb in ("cap1", "cap2", "s1"):
            self.assertEqual(c3.collection_minimum(c7_id(lb)), (256 << 20, 3 << 30))
        self.assertIsNone(c3.collection_minimum(c7_id("m1")))


class Configuration(Base):
    def bad(self, lb, change, text):
        cfg = self.raw(lb)
        change(cfg)
        with self.assertRaisesRegex(driver.ConfigError, text):
            driver.validate(cfg)

    def test_every_run_validates_at_its_values(self):
        for lb in ("m1", "m2", "cap1", "cap2", "s1"):
            with self.subTest(lb=lb):
                cfg = self.cfg(lb)
                self.assertEqual(cfg["campaign"], c3.CAMPAIGN7)
                if not lb.startswith("m"):
                    self.assertEqual(cfg["settings"]["d1"], c3.s_values(R_B, c3.CAMPAIGN7)["d1"])
                    self.assertEqual(cfg["stage4_order"], cap.REFUSAL_FIRST)
                    self.assertEqual(cfg["cohort_closure"], c3.CLOSURE_REVISION)

    def test_the_closure_on_every_cap_and_s(self):
        for lb in ("cap1", "cap2", "s1"):
            self.bad(lb, lambda c: c.pop("cohort_closure"), "cohort_closure")
        for lb in ("m1", "m2"):
            self.bad(lb, lambda c: c.update(cohort_closure=copy.deepcopy(c3.CLOSURE_REVISION)), "cohort_closure")

    def test_another_campaigns_name_refused(self):
        self.bad("m1", lambda c: c.update(campaign=c3.CAMPAIGN6), "campaign: 'r110-c7'")


class Approval(Base):
    def test_its_own_record(self):
        cfg = self.cfg("cap1")
        good = self.approval(cfg)
        c3.check_approval(good, cfg, self.tools)
        self.assertIn("cohort_closure", good)
        with self.assertRaisesRegex(c3.Refused, "campaign_record"):
            c3.check_approval(dict(good, campaign_record=c3.C6_RECORD), cfg, self.tools)
        with self.assertRaisesRegex(c3.Refused, "cohort_closure"):
            c3.check_approval({k: v for k, v in good.items() if k != "cohort_closure"}, cfg, self.tools)


class Slots(Base):
    def test_cap2_after_a_complete_cap1_and_s1_takes_the_last_cap(self):
        self.done("m1", c3.COMPLETE)
        self.done("cap1", c3.COMPLETE)
        seen = []
        with mock.patch.object(c3, "check_c6_cap2", lambda entries: seen.append(1) or (_ for _ in ()).throw(
                c3.Refused("row 13a passed"))), \
                mock.patch.object(c3, "m_r_b", lambda d, sha: R_B), self.assertRaisesRegex(c3.Refused, "13a"):
            cfg = self.cfg("cap2")
            c3.claim(cfg, "run", self.approval(cfg), self.tools, t3.ZERO, t5.NOW, self.root)
        self.assertTrue(seen)
        cap2 = self.done("cap2", c3.COMPLETE)
        self.assertEqual(self.claim(self.cfg("s1"))["slot"], 4)
        self.assertEqual(self.recomputed[0][1:], (os.path.join(self.root, cap2["run_id"]), cap2["run_id"]))


class CollectionLimits(Base):
    def test_cap_and_s_need_room_for_the_traces(self):
        for lb in ("cap1", "s1"):
            cfg = dict(self.cfg(lb), fdb_memory="3GiB", fdb_cache_memory="1GiB")
            p = os.path.join(self.tmp.name, f"{lb}.json")
            with open(p, "w") as f:
                json.dump(cfg, f)
            for argv, refused in (([], True), (["--log-cap", "256M", "--log-total-cap", "512M"], True),
                                  (["--log-cap", "256M", "--log-total-cap", "2G"], True),
                                  (["--log-cap", "256M", "--log-total-cap", "3G"], False)):
                for command in ("run", "collect", "teardown"):
                    with self.subTest(lb=lb, argv=argv, command=command), \
                            mock.patch("sys.stderr", new_callable=io.StringIO) as err:
                        rc = driver.main([command, p, "--approval", os.path.join(self.tmp.name, "none.json"),
                                          "--execute", "--evidence", self.root] + argv)
                        self.assertEqual(rc, 2)
                        self.assertEqual("--log-total-cap of at least 3072M" in err.getvalue(), refused,
                                         err.getvalue())


class FdbTraces(Base):
    def cluster(self, rid):
        cfg = dict(self.cfg("s1"), run_id=rid, fdb_memory="3GiB")
        cmds = []

        def runner(target, command, stdin=None, timeout=120):
            cmds.append(command)
            return 0, "1\n", ""
        c = remote.SshCluster(cfg, runner=runner)
        return c, cmds

    def fdb_command(self, rid):
        c, cmds = self.cluster(rid)
        started = {}
        with mock.patch.object(c, "start", lambda name, command: started.setdefault(name, command)), \
                mock.patch.object(c, "start_sampler", lambda: None):
            c.cluster_services()
        return started["fdb"], c

    def test_the_trace_limit_on_the_command_line_and_in_the_identity(self):
        cmd, c = self.fdb_command(c7_id("s1"))
        self.assertEqual(cmd[cmd.index("--maxlogssize") + 1], "2GiB")
        expect = next(t for t in c.measurement_targets() if t["name"] == "proc-fdb")["expect"]
        self.assertEqual(expect[-2:], ["--maxlogssize", "2GiB"])
        self.assertIn("fdb_maxlogssize", c.required_checks())
        cmd, c = self.fdb_command(t6.c6_id("s1"))
        self.assertNotIn("--maxlogssize", cmd)
        self.assertNotIn("fdb_maxlogssize", c.required_checks())
        self.assertNotIn("--maxlogssize",
                         next(t for t in c.measurement_targets() if t["name"] == "proc-fdb")["expect"])

    def test_the_preflight_reads_the_option(self):
        for out, ok in (("1\n", True), ("0\n", False), ("", False)):
            cfg = dict(self.cfg("s1"), run_id=c7_id("s1"), fdb_memory="3GiB")

            def runner(target, command, stdin=None, timeout=120, out=out):
                if "--maxlogssize" in command:
                    return 0, out, ""
                if command.startswith("df -B1 --output=avail"):
                    return 0, f"{100 << 30}\n{100 << 30}\n", ""
                return 0, "", ""
            c = remote.SshCluster(cfg, runner=runner)
            with mock.patch.object(c, "_retained", lambda: {"ok": True}), \
                    mock.patch.object(c, "_local_space", lambda: {"ok": True}), \
                    mock.patch.object(c, "_system_fdb_detected", lambda h: {"ok": True}), \
                    mock.patch.object(c, "_space_c3", lambda d, r: {"ok": True}), \
                    mock.patch.object(c, "clock_offset_ms", lambda h=None: 0):
                res = c.preflight()
            with self.subTest(out=out):
                self.assertEqual(res["fdb_maxlogssize"]["ok"], ok)


def rec(n, t_ms, ios, ms, inflight=0, ticks=None, cpu=None):
    """One hostio line: disk ``sda`` with ``ios`` completed writes taking
    ``ms`` ms in total, ``inflight`` in progress."""
    f = [0] * 17
    f[4], f[7], f[8] = ios, ms, inflight
    f[9] = ticks if ticks is not None else ms
    return {"run_id": "r", "n": n, "wall_ms": t_ms, "mono_ms": t_ms, "disks": {"sda": f},
            "cpu": cpu or [n * 100, 0, 0, n * 300, 0, 0, 0, 0, 0, 0]}


def series(spec, t0=1_000_000):
    """Lines from ``[(seconds, ios per s, ms per I/O, in flight)]``."""
    out, ios, ms, n = [rec(0, t0, 0, 0)], 0, 0, 0
    for secs, per_s, each, inflight in spec:
        for _ in range(secs):
            n += 1
            ios += per_s
            ms += int(per_s * each) if per_s else 1000
            out.append(rec(n, t0 + n * 1000, ios, ms, inflight, ticks=ms))
    return out


class Intervals(unittest.TestCase):
    def test_a_stall_of_five_seconds_or_more_is_an_interval(self):
        rows = hostio.seconds(series([(100, 100, 0.5, 0), (8, 100, 50, 0), (100, 100, 0.5, 0)]))["sda"]
        med, iv = hostio.intervals(rows)
        self.assertEqual(med, 0.5)
        self.assertEqual(len(iv), 1)
        self.assertEqual((iv[0]["start_ms"], iv[0]["end_ms"], iv[0]["max_await_ms"]), (1_100_000, 1_108_000, 50.0))

    def test_shorter_or_milder_is_not(self):
        for spec in ([(100, 100, 0.5, 0), (4, 100, 50, 0), (100, 100, 0.5, 0)],
                     [(100, 100, 0.5, 0), (20, 100, 4.9, 0), (100, 100, 0.5, 0)]):
            with self.subTest(spec=spec):
                self.assertEqual(hostio.intervals(hostio.seconds(series(spec))["sda"])[1], [])

    def test_slow_seconds_close_together_are_one_interval(self):
        spec = [(100, 100, 0.5, 0), (3, 100, 50, 0), (2, 100, 0.5, 0), (3, 100, 50, 0), (100, 100, 0.5, 0)]
        iv = hostio.intervals(hostio.seconds(series(spec))["sda"])[1]
        self.assertEqual([(x["start_ms"], x["end_ms"]) for x in iv], [(1_100_000, 1_108_000)])
        spec = [(100, 100, 0.5, 0), (3, 100, 50, 0), (3, 100, 0.5, 0), (3, 100, 50, 0), (100, 100, 0.5, 0)]
        self.assertEqual(hostio.intervals(hostio.seconds(series(spec))["sda"])[1], [])

    def test_in_flight_with_nothing_completed_is_slow(self):
        iv = hostio.intervals(hostio.seconds(series([(100, 100, 0.5, 0), (6, 0, 0, 3), (100, 100, 0.5, 0)]))["sda"])[1]
        self.assertEqual(len(iv), 1)
        self.assertEqual(iv[0]["stuck_seconds"], 6)
        # Idle (nothing in flight) is not.
        self.assertEqual(hostio.intervals(hostio.seconds(
            series([(100, 100, 0.5, 0), (6, 0, 0, 0), (100, 100, 0.5, 0)]))["sda"])[1], [])

    def test_iowait_and_steal_from_proc_stat(self):
        a = rec(0, 0, 0, 0, cpu=[0] * 10)
        b = rec(1, 1000, 10, 10, cpu=[10, 0, 10, 50, 20, 0, 0, 10, 0, 0])
        (row,) = hostio.seconds([a, b])["sda"]
        self.assertEqual((row[6], row[7]), (20.0, 10.0))


class Observations(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        os.makedirs(os.path.join(self.tmp.name, "hostio"))
        for host, stall in (("host1", True), ("host2", True), ("host3", False)):
            spec = [(100, 100, 0.5, 0)] + ([(10, 100, 40, 0)] if stall else []) + [(100, 100, 0.5, 0)]
            with open(hostio.path(self.tmp.name, host), "w") as f:
                for r in series(spec):
                    f.write(json.dumps(r) + "\n")
                f.write('{"torn')

    def gw(self, t, state):
        return {"target": "gateway0", "started_wall_ms": t, "values": {"arca_gateway_admission_state": {"value": state}}}

    def test_per_host_and_stage_6s_samples_above_warning(self):
        tl = {"6": {"start_ms": 1_050_000, "end_ms": 1_200_000}}
        samples = [self.gw(1_105_000, 2), self.gw(1_150_000, 1), self.gw(1_300_000, 3), self.gw(1_040_000, 2)]
        out = hostio.observations(self.tmp.name, ["host1", "host2", "host3"], samples, tl)
        self.assertIs(out["read_by_criteria"], False)
        self.assertEqual(out["hosts"]["host1"]["unparsed_lines"], 1)
        self.assertEqual(len(out["hosts"]["host1"]["disks"]["sda"]["intervals"]), 1)
        self.assertEqual(out["hosts"]["host3"]["disks"]["sda"]["intervals"], [])
        (above,) = out["stage6_above_warning"]
        self.assertEqual((above["at_ms"], above["state"]), (1_105_000, 2))
        self.assertEqual(above["nearest"]["host1"]["distance_ms"], 0)
        self.assertIsNone(above["nearest"]["host3"])

    def test_a_missing_file_is_named(self):
        out = hostio.observations(self.tmp.name, ["host1", "hostX"], [], {})
        self.assertEqual(out["hosts"]["hostX"], {"error": "no hostio file"})
        self.assertEqual(out["stage6_above_warning"], [])


class Script(unittest.TestCase):
    def run_script(self, *args, **kw):
        return subprocess.run([sys.executable, "-I", "-", *map(str, args)], input=hostio.SCRIPT, text=True,
                              capture_output=True, timeout=30, **kw)

    def test_it_samples_and_ends_by_itself(self):
        r = self.run_script("r110-c7-s1-x", 0.2, 1.1, 1 << 20)
        lines = [json.loads(x) for x in r.stdout.splitlines()]
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertGreaterEqual(len(lines), 4)
        self.assertEqual([x["n"] for x in lines], list(range(len(lines))))
        self.assertTrue(all(x["run_id"] == "r110-c7-s1-x" for x in lines))
        if sys.platform.startswith("linux"):
            self.assertTrue(lines[0]["disks"])
            self.assertGreaterEqual(len(lines[0]["cpu"]), 8)
        else:
            self.assertIn("error", lines[0])

    def test_its_output_is_bounded(self):
        r = self.run_script("r", 0.01, 20, 500)
        self.assertLessEqual(len(r.stdout), 500 + max(len(x) + 1 for x in r.stdout.splitlines()))

    def test_it_ends_when_its_output_breaks(self):
        p = subprocess.Popen([sys.executable, "-I", "-", "r", "0.1", "60", str(1 << 20)], stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        p.stdin.write(hostio.SCRIPT)
        p.stdin.close()
        p.stdout.readline()
        p.stdout.close()
        self.assertIsNotNone(p.wait(10))


class FakeProc:
    def __init__(self, argv, **kw):
        self.argv, self.kw = argv, kw
        self.stdin = io.BytesIO()
        self.stdin.close = lambda: setattr(self, "closed", self.stdin.getvalue())
        self.pid, self.rc, self.terminated = 1234, None, False
        kw["stdout"].write(b'{"wall_ms": 1}\n')

    def poll(self):
        return self.rc

    def terminate(self):
        self.terminated, self.rc = True, -15

    def wait(self, t=None):
        return self.rc

    def kill(self):
        self.rc = -9


class Sessions(unittest.TestCase):
    def test_one_session_per_host_stopped_by_its_handle(self):
        with tempfile.TemporaryDirectory() as d:
            made = []
            cfg = {"run_id": c7_id("s1"), "hosts": {"host1": "u@a", "host2": "u@b", "host3": "u@c"}}
            h = hostio.HostIo(cfg, d, 3600, popen=lambda argv, **kw: made.append(FakeProc(argv, **kw)) or made[-1])
            out = h.start()
            self.assertEqual(sorted(out), ["host1", "host2", "host3"])
            self.assertTrue(all(v["started"] for v in out.values()))
            for p, target in zip(made, ("u@a", "u@b", "u@c")):
                self.assertEqual(p.argv[:-2], hostio.SSH)
                self.assertEqual(p.argv[-2], target)
                self.assertTrue(p.argv[-1].startswith(f"python3 -I - {c3.CAMPAIGN7}-s1-"))
                self.assertEqual(p.closed, hostio.SCRIPT.encode())
            made[1].rc = 255
            res = h.stop()
            self.assertEqual([p.terminated for p in made], [True, False, True])
            self.assertTrue(res["host2"]["ended_before_stop"])
            self.assertEqual(res["host2"]["returncode"], 255)
            self.assertEqual(res["host1"]["lines"], 1)

    def test_a_session_that_does_not_start_is_recorded(self):
        with tempfile.TemporaryDirectory() as d:
            cfg = {"run_id": "r", "hosts": {"host1": "u@a"}}

            def fail(argv, **kw):
                raise OSError("no ssh")
            out = hostio.HostIo(cfg, d, 60, popen=fail).start()
            self.assertEqual(out["host1"]["started"], False)
            self.assertIn("no ssh", out["host1"]["error"])


class FakeHostIo:
    instances = []

    def __init__(self, cfg, dest, max_seconds):
        self.cfg, self.dest, self.max_seconds, self.stopped = cfg, dest, max_seconds, False
        FakeHostIo.instances.append(self)

    def start(self):
        return {"host1": {"started": True}}

    def stop(self):
        self.stopped = True
        return {"host1": {"returncode": -15}}


class Driver(td.EngineBase):
    def engine(self, run_id):
        cfg = dict(self.cfg, run_id=run_id)
        e = driver.Run(cfg, td.FakeCluster(self.cfg, self.clock),
                       driver.Evidence(os.path.join(self.dir, "e"), run_id), self.clock)
        e.hostio_factory = FakeHostIo
        return e

    def test_only_r110_c7_observes(self):
        FakeHostIo.instances = []
        self.engine(t6.c6_id("s1")).start_hostio()
        self.assertEqual(FakeHostIo.instances, [])
        e = self.engine(c7_id("s1"))
        e.start_hostio()
        (h,) = FakeHostIo.instances
        self.assertEqual(h.dest, e.ev.dir)
        self.assertGreater(h.max_seconds, e.run_max)
        self.assertEqual(e.tl["hostio"], {"start": {"host1": {"started": True}}})

    def test_a_factory_that_fails_is_recorded(self):
        e = self.engine(c7_id("s1"))
        e.hostio_factory = lambda *a: (_ for _ in ()).throw(RuntimeError("boom"))
        e.start_hostio()
        self.assertIsNone(e.hostio)
        self.assertIn("boom", e.tl["hostio"]["error"])

    def test_stopped_before_the_evidence_and_the_outcome_unchanged(self):
        plain = driver.Run(self.cfg, td.FakeCluster(self.cfg, self.clock),
                           driver.Evidence(os.path.join(self.dir, "p"), self.cfg["run_id"]), self.clock)
        plain.stage(driver.stages(self.cfg)[6], plain.s7)
        plain.finish()
        e = driver.Run(self.cfg, td.FakeCluster(self.cfg, self.clock),
                       driver.Evidence(os.path.join(self.dir, "o"), self.cfg["run_id"]), self.clock)
        e.hostio = FakeHostIo(self.cfg, e.ev.dir, 1)
        e.tl["hostio"] = {"start": {}}
        e.stage(driver.stages(self.cfg)[6], e.s7)
        with mock.patch.object(hostio, "observations", lambda *a: {"read_by_criteria": False, "seen": a[3]}):
            e.finish()
        self.assertTrue(e.hostio.stopped)
        self.assertEqual(e.result["observations"]["seen"]["hostio"]["stop"], {"host1": {"returncode": -15}})
        with open(os.path.join(e.ev.dir, "timeline.json")) as f:
            self.assertEqual(json.load(f)["hostio"]["stop"], {"host1": {"returncode": -15}})
        self.assertEqual(e.result["outcome"], plain.result["outcome"])
        self.assertEqual(e.result.get("criteria"), plain.result.get("criteria"))
        with mock.patch.object(hostio, "observations", lambda *a: 1 / 0):
            e2 = driver.Run(self.cfg, td.FakeCluster(self.cfg, self.clock),
                            driver.Evidence(os.path.join(self.dir, "q"), self.cfg["run_id"]), self.clock)
            e2.hostio = FakeHostIo(self.cfg, e2.ev.dir, 1)
            e2.tl["hostio"] = {}
            e2.stage(driver.stages(self.cfg)[6], e2.s7)
            e2.finish()
        self.assertIn("ZeroDivisionError", e2.result["observations"]["error"])
        self.assertEqual(e2.result["outcome"], plain.result["outcome"])


if __name__ == "__main__":
    unittest.main()
