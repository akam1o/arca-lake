"""The third campaign's host measurements and floors (r110-next-plan.md §9,
§10; T3, T4, T5): per-process samples by identity, the host's memory, the
private FoundationDB's directories; max(10 GiB, 20 %) on every file system
the run writes (guard, sentinel, watchdog, preflight); 7 % (stop) and 10 %
(preflight) on the root of a host with a system FoundationDB. Nothing here
connects to a host: /proc is a tree of the test's own."""

import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from r110 import common, driver, guard, remote, sampler, watchdog
from r110.tests import test_c3 as t3
from r110.tests import test_driver as td
from r110.tests import test_guard as tg

GIB = 1 << 30


class FakeProc:
    """A /proc tree: one process, its stat, cmdline and status."""

    def __init__(self, root):
        self.root = root

    def put(self, pid, start, cmd, rss_kb=2048, utime=150, stime=50, threads=3):
        d = os.path.join(self.root, str(pid))
        os.makedirs(d, exist_ok=True)
        # Fields after ')': state(3) ... utime(14) stime(15) ... starttime(22).
        rest = ["S"] + ["0"] * 10 + [str(utime), str(stime)] + ["0"] * 6 + [str(start)] + ["0"] * 5
        with open(os.path.join(d, "stat"), "w") as f:
            f.write(f"{pid} (a b) c) " + " ".join(rest) + "\n")
        with open(os.path.join(d, "cmdline"), "wb") as f:
            f.write(b"\0".join(x.encode() for x in cmd) + b"\0")
        with open(os.path.join(d, "status"), "w") as f:
            f.write(f"Name:\tx\nVmRSS:\t{rss_kb} kB\nThreads:\t{threads}\n")

    def gone(self, pid):
        import shutil
        shutil.rmtree(os.path.join(self.root, str(pid)))


class Processes(unittest.TestCase):
    """T3: a process sampled only while it is the recorded one."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.proc = FakeProc(os.path.join(self.tmp.name, "proc"))
        self.rec = os.path.join(self.tmp.name, "node0.json")
        with open(self.rec, "w") as f:
            json.dump({"pid": 4242, "start": "777", "cwd": "/r", "pgid": 4242, "argv": ["env", "X=1", "/b"]}, f)
        self.t = {"name": "proc-node0", "kind": "proc", "record": self.rec,
                  "expect": ["/b/arca-lake", "storage-node", "--listen", "127.0.0.1:9310"]}
        self.cmd = ["/b/arca-lake", "storage-node", "--listen", "127.0.0.1:9310", "--dir", "/r/d0"]

    def tearDown(self):
        self.tmp.cleanup()

    def sampler(self, targets=None):
        return sampler.Sampler({"run_id": "r", "targets": targets or [self.t]}, os.path.join(self.tmp.name, "s"),
                               proc_root=self.proc.root)

    def test_the_recorded_process_is_sampled(self):
        self.proc.put(4242, 777, self.cmd)
        r = self.sampler().one(self.t)
        self.assertEqual(r["status"], "ok", r)
        tick = os.sysconf("SC_CLK_TCK")
        self.assertEqual(r["values"]["rss_bytes"]["value"], 2048 * 1024)
        self.assertEqual(r["values"]["cpu_seconds"]["value"], 200 / tick)
        self.assertEqual(r["values"]["threads"]["value"], 3)

    def test_another_process_on_the_pid_is_never_sampled(self):
        self.proc.put(4242, 778, self.cmd)  # the pid reused: another start time
        r = self.sampler().one(self.t)
        self.assertEqual((r["status"], r["values"]), ("error", {}))
        self.assertIn("start time", r["error"])

    def test_another_command_line_is_never_sampled(self):
        self.proc.put(4242, 777, ["/b/arca-lake", "storage-node", "--listen", "127.0.0.1:9311"])
        r = self.sampler().one(self.t)
        self.assertEqual((r["status"], r["values"]), ("error", {}))
        # Out of order is not the expected command line either.
        self.proc.put(4242, 777, ["storage-node", "/b/arca-lake", "--listen", "127.0.0.1:9310"])
        self.assertEqual(self.sampler().one(self.t)["status"], "error")

    def test_the_command_line_is_kept_once_seen(self):
        s = self.sampler()
        # Before its exec (the env wrapper): not yet the service.
        self.proc.put(4242, 777, ["env", "X=1", "/b/arca-lake"])
        self.assertEqual(s.one(self.t)["status"], "error")
        self.proc.put(4242, 777, self.cmd)
        self.assertEqual(s.one(self.t)["status"], "ok")
        self.proc.put(4242, 777, self.cmd + ["--more"])  # same pid and start, another command line
        r = s.one(self.t)
        self.assertEqual((r["status"], r["values"]), ("error", {}))
        self.assertIn("changed", r["error"])

    def test_a_process_gone_or_no_record_gives_no_value(self):
        self.proc.put(4242, 777, self.cmd)
        self.proc.gone(4242)
        r = self.sampler().one(self.t)
        self.assertEqual((r["status"], r["values"]), ("error", {}))
        os.remove(self.rec)
        r = self.sampler().one(self.t)
        self.assertEqual((r["status"], r["values"]), ("error", {}))
        self.assertIn("no record", r["error"])
        with open(self.rec, "w") as f:
            json.dump({"pid": True, "start": "777"}, f)
        self.assertEqual(self.sampler().one(self.t)["status"], "error")

    def test_the_hosts_memory(self):
        os.makedirs(self.proc.root, exist_ok=True)
        with open(os.path.join(self.proc.root, "meminfo"), "w") as f:
            f.write("MemTotal:  8000 kB\nMemAvailable:  6000 kB\n")
        r = self.sampler([{"name": "host", "kind": "host"}]).one({"name": "host", "kind": "host"})
        self.assertEqual((r["values"]["mem_available_bytes"]["value"], r["values"]["mem_total_bytes"]["value"]),
                         (6000 * 1024, 8000 * 1024))
        os.remove(os.path.join(self.proc.root, "meminfo"))
        self.assertEqual(self.sampler().one({"name": "host", "kind": "host"})["status"], "error")


class Targets(td.Base):
    def test_every_process_the_host_and_the_foundationdb_directories(self):
        cfg = driver.validate(t3.s_cfg())
        c = remote.SshCluster(cfg, runner=lambda *a, **k: (0, "", ""))
        t = {x["name"]: x for x in c.sampler_config()["targets"]}
        procs = {n for n in t if n.startswith("proc-")}
        self.assertEqual(procs, {"proc-fdb", "proc-controller", "proc-gateway0", "proc-load", "proc-sampler",
                                 "proc-node0", "proc-node1", "proc-node2", "proc-node3"})
        r = cfg["remote"]
        self.assertEqual(t["proc-node2"]["record"], f"{r['run_dir']}/services/node2.json")
        self.assertEqual(t["proc-node2"]["expect"], [r["binary_path"], "storage-node", "--listen", "127.0.0.1:9312"])
        self.assertEqual(t["proc-load"]["record"], f"{r['run_dir']}/services/load.json")
        self.assertEqual((t["fdb-data"]["path"], t["fdb-trace"]["path"]), (f"{r['fdb_data']}/d", f"{r['fdb_data']}/l"))
        self.assertEqual(t["host"]["kind"], "host")
        # The judge's M3 and M7 names are these.
        from r110 import judge
        self.assertTrue({f"proc-{p}" for p in judge.M_PROCESSES} <= procs)
        self.assertTrue(set(judge.M_FDB_TARGETS) <= set(t))
        # A 0.2.0 configuration samples as before.
        c = remote.SshCluster(driver.validate(copy.deepcopy(self.cfg)), runner=lambda *a, **k: (0, "", ""))
        self.assertFalse(any(x["kind"] in ("proc", "host") for x in c.sampler_config()["targets"]))

    def test_the_expected_command_lines_are_the_started_ones(self):
        """The words each proc target expects are in the command the setup
        starts (after env and sh -c exec)."""
        cfg = driver.validate(t3.m_cfg())
        cfg["fdb_memory"] = "3GiB"
        started = {}
        c = remote.SshCluster(cfg, runner=lambda *a, **k: (0, "", ""))
        with mock.patch.object(c, "start", lambda name, command: started.setdefault(name, command)):
            c.cluster_services()
            c.start_load()
        for name, cmd in started.items():
            if cmd[:2] == ["sh", "-c"]:
                cmd = cmd[2].split()[1:]  # "exec python3 ..." as exec'd
            while cmd and (cmd[0] == "env" or "=" in cmd[0]):
                cmd = cmd[1:]
            key = {"guard": "load"}.get(name, name)
            t = {x["name"]: x for x in c.sampler_config()["targets"]}[f"proc-{key}"]
            if key == "load":
                # The guard's command carries the load's after "--".
                cmd = cmd[cmd.index("--") + 1:]
                cmd = " ".join(cmd).split("exec ", 1)[1].split()
            self.assertTrue(sampler._in_order(t["expect"], [w.strip("'") for w in cmd]), (name, t["expect"], cmd))


class Floors(unittest.TestCase):
    def test_the_floor(self):
        self.assertEqual(common.free_floor(32 * GIB, 10, 20), 10 * GIB)  # 20 % is 6.4 GiB
        self.assertEqual(common.free_floor(100 * GIB, 10, 20), 20 * GIB)
        self.assertEqual(common.free_floor(101, 0, 7), 8)  # 7.07 rounded up
        self.assertEqual(common.free_floor(100 * GIB, 3, 0), 3 * GIB)  # 0.2.0: GiB only

    def args(self, gib, pct):
        return mock.Mock(data_dir="/d", min_free_gib=gib, min_free_pct=pct)

    def test_guard_and_sentinel_stop_below_max_10_gib_20_pct(self):
        total = lambda _p: 100 * GIB  # noqa: E731
        a = self.args(10, 20)
        self.assertTrue(guard.low_on_space(a, lambda _p: 20 * GIB - 1, total))
        self.assertFalse(guard.low_on_space(a, lambda _p: 20 * GIB, total))
        small = lambda _p: 32 * GIB  # noqa: E731
        self.assertTrue(guard.low_on_space(a, lambda _p: 10 * GIB - 1, small))
        self.assertFalse(guard.low_on_space(a, lambda _p: 10 * GIB, small))
        # 0.2.0 (no per cent): 3 GiB as before, the size never read.
        self.assertFalse(guard.low_on_space(mock.Mock(data_dir="/d", min_free_gib=3, min_free_pct=0),
                                            lambda _p: 3 * GIB, None))

    def test_the_sentinel_stops_on_the_per_cent_floor(self):
        args = mock.Mock(data_dir="/d", min_free_gib=10, min_free_pct=20, alarms="/nonexistent",
                         heartbeat="/nonexistent/h", heartbeat_id="r", heartbeat_timeout=120, max_seconds=100)
        s = guard.Sentinel(args, common.FakeClock(), checks={"free": lambda _p: 15 * GIB,
                                                              "total": lambda _p: 100 * GIB,
                                                              "mem": lambda: 8 * GIB})
        s.hb.check = lambda: None
        self.assertEqual(s.breach()[0], "disk-free")

    def test_the_host_tools_refuse_a_looser_floor_for_the_campaign(self):
        base = ["--run-dir", "/x", "--heartbeat", "/x/h", "--data-dir", "/x", "--campaign", "r110-c3-s"]
        with mock.patch.object(guard.Guard, "__init__", lambda *a, **k: None), \
                mock.patch.object(guard.Guard, "run", lambda self, cmd: 0):
            # Refused at the arguments (a guard that would start returns 0).
            for extra in (["--min-free-gib", "10"], ["--min-free-gib", "9", "--min-free-pct", "20"],
                          ["--min-free-gib", "10", "--min-free-pct", "19"],
                          ["--min-free-gib", "10", "--min-free-pct", "101"]):
                with self.assertRaises(SystemExit, msg=extra):
                    guard.main(["run", *base, *extra, "--", "true"])
            self.assertEqual(guard.main(["run", *base, "--min-free-gib", "10", "--min-free-pct", "20", "--",
                                         "true"]), 0)


class WatchdogFloors(unittest.TestCase):
    """T4 and T5 in the watchdog's rounds."""

    wd, stops = tg.Watchdogs.wd, tg.Watchdogs.stops

    def tearDown(self):
        self.tmp.cleanup()

    def setUp(self):
        tg.Watchdogs.setUp(self)
        for t in ("t1", "t2", "t3"):
            self.hosts.readings[t].update(total_root=100 * GIB, total_data=100 * GIB)
        self.cfg["limits"].update(data_min_free_gib=10, data_min_free_pct=20, root_min_free_pct_system_fdb=7)
        self.hosts.readings["t2"]["free_data"] = 30 * GIB

    def test_healthy(self):
        self.assertEqual(self.wd().run(max_rounds=2), 0)

    def test_the_load_hosts_data_mount_below_20_pct(self):
        self.hosts.readings["t2"]["free_data"] = 20 * GIB - 1
        self.assertEqual(self.wd().run(max_rounds=2), 2)
        self.assertEqual(self.stops(), ["disk-free"])

    def test_the_data_floor_is_off_for_020(self):
        self.hosts.readings["t2"]["free_data"] = 5 * GIB
        cfg = dict(self.cfg, limits={"max_test_dir_bytes": 8 * GIB})
        self.assertEqual(watchdog.Watchdog(cfg, self.hosts, common.FakeClock()).run(max_rounds=2), 0)

    def test_a_system_fdb_root_below_7_pct(self):
        self.hosts.readings["t1"]["free_root"] = 7 * GIB - 1
        self.assertEqual(self.wd().run(max_rounds=2), 2)
        self.assertEqual(self.stops(), ["disk-free"])

    def test_7_pct_only_on_the_system_fdb_hosts(self):
        self.hosts.readings["t2"]["free_root"] = 5 * GIB  # no system FoundationDB on t2 here
        self.assertEqual(self.wd().run(max_rounds=2), 0)

    def test_a_missing_size_is_a_monitor_failure(self):
        self.hosts.readings["t1"]["total_root"] = None
        self.assertEqual(self.wd().run(max_rounds=2), 2)
        self.assertEqual(self.stops(), ["monitor-failed"])

    def test_the_operators_file_systems(self):
        w = self.wd(local_paths=["/ev"])
        w.statvfs = lambda p: mock.Mock(f_bavail=19, f_blocks=100, f_frsize=GIB, f_bsize=GIB)
        self.assertEqual(w.run(max_rounds=2), 2)
        self.assertEqual(self.stops(), ["disk-free"])
        self.tearDown()
        self.setUp()
        w = self.wd(local_paths=["/ev"])
        w.statvfs = lambda p: mock.Mock(f_bavail=20, f_blocks=100, f_frsize=GIB, f_bsize=GIB)
        self.assertEqual(w.run(max_rounds=2), 0)

        def fail(p):
            raise OSError("gone")
        self.tearDown()
        self.setUp()
        w = self.wd(local_paths=["/ev"])
        w.statvfs = fail
        self.assertEqual(w.run(max_rounds=2), 2)
        self.assertEqual(self.stops(), ["monitor-failed"])
        with self.assertRaises(ValueError):
            watchdog.Watchdog(dict(self.cfg, limits={}, local_paths=["/ev"]), self.hosts, common.FakeClock())


class Preflight(td.Base):
    HOST = td.Commands.HOST

    def cluster(self, free_root, data_avail, data_total, cfg=None, evidence=True):
        cfg = driver.validate(copy.deepcopy(cfg or t3.s_cfg()))
        cfg["local_dir"] = os.path.join(self.dir, "operator")
        out = json.dumps({"cpus": 4, "mem_available": 6 << 30, "load1": 0.5, "free_root": free_root,
                          "total_root": 100 * GIB, "free_data": None, "boot_id": "b", "swaps": []})
        rec = td.Recorder([("MemAvailable", out + "\n"), ("--output=size", f"{data_total}\n"),
                           ("df -B1", f"{data_avail}\n{50 * GIB}\n")] + self.HOST)
        c = remote.SshCluster(cfg, runner=rec)
        if evidence:
            c.evidence_root = self.dir
        return c, cfg

    def test_the_data_mount_keeps_the_cap_above_its_floor(self):
        cap = 12 * GIB
        c, _ = self.cluster(20 * GIB, cap + 10 * GIB, 32 * GIB)
        self.assertTrue(c.preflight()["space"]["ok"])
        c, _ = self.cluster(20 * GIB, cap + 10 * GIB - 1, 32 * GIB)
        self.assertFalse(c.preflight()["space"]["ok"])
        c, _ = self.cluster(20 * GIB, cap + 20 * GIB - 1, 100 * GIB)  # 20 % of 100 GiB
        self.assertFalse(c.preflight()["space"]["ok"])

    def test_a_system_fdb_root_needs_10_pct(self):
        c, cfg = self.cluster(10 * GIB, 30 * GIB, 32 * GIB)
        res = c.preflight()
        self.assertTrue(all(res[f"host {h}"]["ok"] for h in cfg["hosts"]))
        c, cfg = self.cluster(10 * GIB - 1, 30 * GIB, 32 * GIB)
        res = c.preflight()
        self.assertEqual({h: res[f"host {h}"]["ok"] for h in cfg["hosts"]},
                         {h: h not in cfg["system_fdb_hosts"] for h in cfg["hosts"]})

    def test_the_operators_file_systems(self):
        c, _ = self.cluster(20 * GIB, 30 * GIB, 32 * GIB)
        with mock.patch.object(remote.os, "statvfs", lambda p: mock.Mock(f_bavail=25, f_blocks=100, f_frsize=GIB)):
            self.assertTrue(c.preflight()["local_space"]["ok"])
        with mock.patch.object(remote.os, "statvfs", lambda p: mock.Mock(f_bavail=19, f_blocks=100, f_frsize=GIB)):
            self.assertFalse(c.preflight()["local_space"]["ok"])
        # The evidence root needs 20 GiB even on a small file system.
        with mock.patch.object(remote.os, "statvfs", lambda p: mock.Mock(f_bavail=19, f_blocks=40, f_frsize=GIB)):
            r = c.preflight()["local_space"]
        self.assertEqual((r["local_dir"]["ok"], r["evidence"]["ok"]), (True, False))
        # r110-l's 32 GiB (L-T9); every other campaign's 20 GiB.
        for rid, least in (("r110-l-lcap1-20270101T000000Z", 32), (c.cfg["run_id"], 20)):
            c.cfg = dict(c.cfg, run_id=rid)
            for avail in (least - 1, least):
                with self.subTest(rid=rid, avail=avail), mock.patch.object(
                        remote.os, "statvfs", lambda p, a=avail: mock.Mock(f_bavail=a, f_blocks=40, f_frsize=GIB)):
                    r = c._local_space()
                self.assertEqual((r["local_dir"]["ok"], r["evidence"]["ok"], r["evidence"]["floor"]),
                                 (True, avail == least, least * GIB))
        c, _ = self.cluster(20 * GIB, 30 * GIB, 32 * GIB, evidence=False)
        self.assertFalse(c.preflight()["local_space"]["ok"])
        self.assertIn("local_space", c.required_checks())

    def test_each_operator_value_names_its_machine_and_file_system(self):
        # §15 "after CAP1: corrected rules" (fix B): a path string never
        # names a file system; each reading carries the machine, the device
        # and its mount, its size and the time read.
        c, cfg = self.cluster(20 * GIB, 30 * GIB, 32 * GIB)
        r = c.preflight()["local_space"]
        for name, path in (("local_dir", cfg["local_dir"]), ("evidence", self.dir)):
            x = r[name]
            self.assertEqual((x["path"], x["device"]), (path, os.stat(x["measured"]).st_dev), name)
            self.assertTrue(x["measured"] == path or path.startswith(x["measured"].rstrip("/") + "/"), x)
            self.assertTrue(x["measured"].startswith(x["mount"].rstrip("/") + "/") or x["measured"] == x["mount"])
            self.assertEqual(os.stat(x["mount"]).st_dev, x["device"])
            parent = os.path.dirname(x["mount"])
            self.assertTrue(x["mount"] == "/" or os.stat(parent).st_dev != x["device"], x)
            self.assertIsInstance(x["total"], int)
            self.assertIsInstance(x["at_ms"], int)
            self.assertIn("machine_id", x)
        mid = remote.fs_identity("/")["machine_id"]
        if os.path.exists("/etc/machine-id"):
            self.assertEqual(mid, open("/etc/machine-id").read().strip())
        else:
            self.assertIsNone(mid)  # never a guess: the gate reads it as not known
        self.assertEqual(remote.fs_identity("/")["mount"], "/")

    def test_the_mount_is_the_highest_directory_on_the_device(self):
        # A device map of its own (on macOS a temporary directory and / have
        # one st_dev, so the real tree cannot show it).
        devs = {"/": 1, "/srv": 1, "/srv/data": 2, "/srv/data/arca": 2, "/srv/data/arca/ev": 2}
        with mock.patch.object(remote.os, "stat", lambda p: mock.Mock(st_dev=devs[p])):
            self.assertEqual(remote.fs_identity("/srv/data/arca/ev")["mount"], "/srv/data")
            self.assertEqual(remote.fs_identity("/srv/data")["mount"], "/srv/data")
            self.assertEqual(remote.fs_identity("/srv")["mount"], "/")

    @unittest.skipUnless(os.path.exists("/proc/meminfo"), "the host check reads /proc (Linux)")
    def test_the_host_check_names_its_machine_and_devices(self):
        out = subprocess.run([sys.executable, "-I", "-", self.dir], input=remote.HOST_CHECK, capture_output=True,
                             text=True, check=True).stdout
        r = json.loads(out.strip().splitlines()[-1])
        self.assertEqual((r["root_dev"], r["data_dev"], r["data_path"]), (os.stat("/").st_dev,
                                                                          os.stat(self.dir).st_dev, self.dir))
        self.assertIsInstance(r["at_ms"], int)
        self.assertIn("machine_id", r)

    def test_the_watchdog_and_the_host_tools_get_the_floors(self):
        c, cfg = self.cluster(20 * GIB, 30 * GIB, 32 * GIB)
        self.assertEqual(c._watchdog_floors(), {"data_min_free_gib": 10.0, "data_min_free_pct": 20.0,
                                                "root_min_free_pct_system_fdb": 7})
        self.assertIn("--min-free-pct", [str(x) for x in c._campaign_args("guard")])
        self.assertIn("--min-free-pct", [str(x) for x in c._campaign_args("sentinel")])
        self.assertNotIn("--min-free-pct", [str(x) for x in c._campaign_args("load")])


class Configuration(unittest.TestCase):
    def refused(self, change):
        cfg = t3.m_cfg()
        change(cfg)
        with self.assertRaises(driver.ConfigError):
            driver.validate(cfg)

    def test_floors_never_looser(self):
        self.refused(lambda c: c["stop_rules"]["guard"].update(min_free_gib=3.0))
        self.refused(lambda c: c["stop_rules"]["guard"].update(min_free_pct=19))
        self.refused(lambda c: c["stop_rules"]["guard"].pop("min_free_pct"))
        self.refused(lambda c: c["stop_rules"].update(root_min_free_pct_system_fdb=6))
        self.refused(lambda c: c["stop_rules"].update(preflight_root_min_free_pct_system_fdb=9))
        self.refused(lambda c: c["stop_rules"].update(root_min_free_pct_system_fdb=12))  # above the preflight's
        cfg = t3.m_cfg()
        cfg["stop_rules"]["guard"].update(min_free_gib=12, min_free_pct=25)
        driver.validate(cfg)


if __name__ == "__main__":
    unittest.main()


class SystemFdbHosts(td.Base):
    """Review of #102: the root floors of the hosts with a system
    FoundationDB never dropped by a configuration that leaves one out."""

    def test_the_configuration_names_host_a_and_host_b(self):
        driver.validate(t3.m_cfg())
        for change in (lambda c: c.update(system_fdb_hosts=["host2"]), lambda c: c.update(system_fdb_hosts=["host1"]),
                       lambda c: c.pop("host_roles"), lambda c: c["host_roles"].update(HOST_B="host3"),
                       lambda c: c["host_roles"].update(HOST_C="host1"),
                       lambda c: c.update(load_host="host1")):
            cfg = t3.m_cfg()
            change(cfg)
            with self.assertRaises(driver.ConfigError):
                driver.validate(cfg)

    def tree(self, cluster_file=False, procs=()):
        root = tempfile.mkdtemp(dir=self.dir)
        os.makedirs(os.path.join(root, "proc"))
        if cluster_file:
            os.makedirs(os.path.join(root, "etc/foundationdb"))
            open(os.path.join(root, "etc/foundationdb/fdb.cluster"), "w").close()
        for pid, cmd in procs:
            os.makedirs(os.path.join(root, "proc", str(pid)))
            with open(os.path.join(root, "proc", str(pid), "cmdline"), "wb") as f:
                f.write(b"\0".join(w.encode() for w in cmd) + b"\0")
        return root

    def detect(self, root):
        import subprocess
        import sys
        r = subprocess.run([sys.executable, "-I", "-", root], input=remote.SYSTEM_FDB, capture_output=True, text=True,
                           timeout=30)
        return r.returncode, r.stdout

    def test_the_detection_reads_files_and_processes(self):
        rc, out = self.detect(self.tree())
        self.assertEqual((rc, json.loads(out)["found"]), (0, False))
        rc, out = self.detect(self.tree(cluster_file=True))
        self.assertTrue(json.loads(out)["found"])
        rc, out = self.detect(self.tree(procs=[(10, ["/usr/lib/foundationdb/fdbmonitor", "--conffile", "x"])]))
        self.assertEqual(json.loads(out)["evidence"], ["fdbmonitor 10"])
        rc, out = self.detect(self.tree(procs=[(11, ["/usr/sbin/fdbserver", "--cluster-file",
                                                     "/etc/foundationdb/fdb.cluster"])]))
        self.assertTrue(json.loads(out)["found"])
        # The option and its value in one word.
        rc, out = self.detect(self.tree(procs=[(13, ["/usr/sbin/fdbserver",
                                                     "--cluster-file=/etc/foundationdb/fdb.cluster"])]))
        self.assertEqual(json.loads(out)["evidence"], ["fdbserver 13"])
        # A private FoundationDB (a test's own cluster file) is not the system's.
        rc, out = self.detect(self.tree(procs=[(12, ["fdbserver", "-C", "/mnt/data/run/fdb.cluster"])]))
        self.assertFalse(json.loads(out)["found"])

    def test_an_unreadable_configuration_directory_is_not_determined(self):
        root = self.tree(cluster_file=True)
        d = os.path.join(root, "etc/foundationdb")
        os.chmod(d, 0)
        try:
            if os.access(d, os.X_OK):
                self.skipTest("running with permissions that ignore the mode")
            rc, out = self.detect(root)
        finally:
            os.chmod(d, 0o755)
        self.assertEqual(rc, 1)
        self.assertNotIn("found", json.loads(out))

    def preflight(self, answers):
        cfg = driver.validate(t3.m_cfg())
        cfg["local_dir"] = os.path.join(self.dir, "operator")
        runs = iter(answers)

        def runner(target, command, stdin=None, timeout=None):
            if stdin == remote.SYSTEM_FDB:
                return next(runs)
            return 0, "", ""
        c = remote.SshCluster(cfg, runner=runner)
        return {h: c._system_fdb_detected(h) for h in cfg["hosts"]}

    def test_detection_must_agree_with_the_configuration(self):
        yes, no = (0, '{"found": true}\n', ""), (0, '{"found": false}\n', "")
        res = self.preflight([yes, yes, no])
        self.assertTrue(all(r["ok"] for r in res.values()), res)
        # host3 has one the configuration does not name: refused.
        res = self.preflight([yes, yes, yes])
        self.assertEqual([r["ok"] for r in res.values()], [True, True, False])
        # host1 listed but none found: refused too.
        self.assertFalse(self.preflight([no, yes, no])["host1"]["ok"])
        # Not determined: refused.
        for bad in ((1, '{"error": "denied"}\n', ""), (0, "", ""), (0, '{"found": "yes"}\n', "")):
            self.assertFalse(self.preflight([bad, yes, no])["host1"]["ok"], bad)
        cfg = driver.validate(t3.m_cfg())
        c = remote.SshCluster(cfg, runner=lambda *a, **k: (0, "", ""))
        self.assertTrue({f"system_fdb_detected {h}" for h in cfg["hosts"]} <= set(c.required_checks()))


class RelativeEvidenceRoot(td.Base):
    def test_a_relative_missing_path_ends(self):
        cfg = driver.validate(t3.m_cfg())
        cfg["local_dir"] = os.path.join(self.dir, "operator")
        c = remote.SshCluster(cfg, runner=lambda *a, **k: (0, "", ""))
        c.evidence_root = "no/such/relative/dir"
        import threading
        out = {}
        t = threading.Thread(target=lambda: out.setdefault("r", c._local_space()), daemon=True)
        t.start()
        t.join(10)
        self.assertFalse(t.is_alive(), "the walk up never ended")
        self.assertIn("evidence", out["r"])
