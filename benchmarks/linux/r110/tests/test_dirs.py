"""Every directory a process of the run writes to, or the sampler reads, is
made before that process starts (r110-next-plan.md §15 "Rehearsal of M's
stages": the private FoundationDB's trace directory was never made, the
sampler's ``fdb-trace`` target failed every round and M's point 0 never
came). The directories are derived from the real ``remote.SshCluster``
builders (each started command line and the sampler's configuration), and
the host commands are replayed in order: a directory counts as made once a
``mkdir -p`` names it or a directory below it. Nothing connects to a host."""

import os
import shlex
import tempfile
import unittest
from unittest import mock

from r110 import common, driver, remote
from r110.tests import test_argv as ta
from r110.tests import test_driver as td

DIR_OPTS = {"--run-dir", "--services", "--alarms", "--record-dir", "--data-dir", "--dir", "-d", "-L"}
PARENT_OPTS = {"--heartbeat", "--stop-file", "--out", "--config", "-C", "--cluster-file"}
SHELL = {"&&", "||", ";", "|", ">", "2>&1"}


def replay(cfg):
    """``(made, needs)``: the directories made, in order, and for each
    started service the directories it needs, each with the set made
    before it started."""
    calls = []

    def runner(target, command, stdin=None, timeout=120):
        calls.append((command, stdin))
        return 0, "", ""
    c = remote.SshCluster(cfg, runner=runner)
    with mock.patch.object(remote.subprocess, "Popen"):
        c.setup()
    for sub, hb in ta.SUBS:
        c.start_load(sub, heartbeat=hb, remaining_s=600)
    made, needs = {cfg["remote"]["data_mount"]}, []
    for command, stdin in calls:
        words = shlex.split(command)
        if stdin == remote.START:
            _tools, name, cwd, *cmd = words[3:]
            needs.append((name, set(made), [cwd, f"{cwd}/logs", f"{cwd}/services"] + required(cmd)))
            continue
        for i, w in enumerate(words):
            if w == "mkdir" and words[i + 1:i + 2] == ["-p"]:
                for d in words[i + 2:]:
                    if d in SHELL:
                        break
                    while d not in made and d != "/":
                        made.add(d)
                        d = os.path.dirname(d)
    return c, made, needs


def required(cmd):
    """The directories a started command line needs (its own options; a
    guard's load after ``--`` too)."""
    cmd = ta.unwrap(cmd)
    out = []
    if "--" in cmd:
        i = cmd.index("--")
        out += required(cmd[i + 1:])
        cmd = cmd[:i]
    for o, v in zip(cmd, cmd[1:]):
        if o in DIR_OPTS:
            out.append(v)
        elif o in PARENT_OPTS:
            out.append(os.path.dirname(v))
    return out


def unrecognised(cmd, roots):
    """Words of a started command line naming a path under ``roots`` (the
    run's and FoundationDB's directories) that are not the value of an
    option this test knows (``DIR_OPTS``, ``PARENT_OPTS``): a new option
    writing there (say ``--trace-dir``) cannot escape the check."""
    cmd = ta.unwrap(cmd)
    out = []
    if "--" in cmd:
        i = cmd.index("--")
        out += unrecognised(cmd[i + 1:], roots)
        cmd = cmd[:i]
    for i, w in enumerate(cmd):
        value = w.split("=", 1)[1] if w.startswith("-") and "=" in w else w
        if not any(value == r or value.startswith(r + "/") for r in roots):
            continue
        if "=" in w or i == 0 or cmd[i - 1] not in DIR_OPTS | PARENT_OPTS:
            out.append((cmd[i - 1] if i else None, w))
    return out


class Directories(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfgs = ta.configs(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_every_directory_is_made_before_its_process_starts(self):
        for name, cfg in self.cfgs.items():
            if name == "0.2.0":
                continue
            c, made, needs = replay(cfg)
            seen = {n for n, _, _ in needs}
            self.assertTrue({"fdb", "node0", "controller", "gateway0", "sampler", "sentinel", "guard-smoke-hb"} <= seen)
            for svc, before, dirs in needs:
                for d in dirs:
                    with self.subTest(config=name, service=svc, directory=d):
                        self.assertIn(d, before)
            # The sampler's directory targets and its logs' directories, made
            # before the sampler starts.
            before = [b for n, b, _ in needs if n == "sampler"][0]
            for t in c.sampler_config()["targets"]:
                want = t["path"] if t["kind"] == "dir" else os.path.dirname(t["path"]) if t["kind"] == "log" else None
                if want:
                    with self.subTest(config=name, target=t["name"]):
                        self.assertIn(want, before)

    def test_no_path_under_the_run_escapes_the_check(self):
        for name, cfg in self.cfgs.items():
            if name == "0.2.0":
                continue
            calls = []
            c = remote.SshCluster(cfg, runner=lambda t, cmd, stdin=None, timeout=120: (calls.append((cmd, stdin))
                                                                                      or (0, "", "")))
            with mock.patch.object(remote.subprocess, "Popen"):
                c.setup()
            for sub, hb in ta.SUBS:
                c.start_load(sub, heartbeat=hb, remaining_s=600)
            roots = [c.run_dir, c.fdb_data]
            for command, stdin in calls:
                if stdin == remote.START:
                    _tools, svc, _cwd, *cmd = shlex.split(command)[3:]
                    with self.subTest(config=name, service=svc):
                        self.assertEqual(unrecognised(cmd, roots), [])
        # A new option writing under the run is caught.
        self.assertEqual(unrecognised(["fdbserver", "--trace-dir", "/r/run/t"], ["/r/run"]),
                         [("--trace-dir", "/r/run/t")])
        self.assertEqual(unrecognised(["x", "--log=/r/run/l"], ["/r/run"]), [("x", "--log=/r/run/l")])
        self.assertEqual(unrecognised(["x", "-L", "/r/run/l"], ["/r/run"]), [])

    def test_the_fdb_trace_directory_by_name(self):
        # The rehearsal's stop (§15 "Rehearsal of M's stages"), by name.
        c, made, _ = replay(self.cfgs["m"])
        self.assertIn(f"{c.fdb_data}/l", made)
        self.assertIn(f"{c.fdb_data}/l", c.run_dirs())


class RealNames(td.FakeCluster):
    """The real cluster's sampler targets and started services (an
    ``SshCluster`` set up against no host), read as a host would: a process
    target whose service record no process has written yet, or a target
    named ``missing``, reads as an error."""

    def __init__(self, cfg, clock, missing=()):
        cfg = dict(cfg, local_dir=tempfile.mkdtemp() + "/operator")  # its watchdog's own
        super().__init__(cfg, clock)
        self.real = remote.SshCluster(cfg, runner=lambda *a, **k: (0, "", ""))
        with mock.patch.object(remote.subprocess, "Popen"):
            self.real.setup()
        self.missing = set(missing)
        self.tools_transferred = {"verified": True}

    def nodes(self):
        return self.real.nodes()

    def targets(self):
        return self.real.targets()

    def ready_targets(self):
        return self.real.ready_targets()

    def samples(self):
        super().samples()
        t = self.clock.wall_ms()
        written = set(self.real.started_names)
        for x in self.real.sampler_config()["targets"]:
            rec = os.path.basename(x.get("record", ""))[:-len(".json")]
            bad = x["name"] in self.missing or (x["kind"] == "proc" and rec not in written)
            self._samples.append({"target": x["name"], "status": "error" if bad else "ok", "ended_wall_ms": t,
                                  "started_wall_ms": t, "values": {} if bad else {"v": {"value": 1}},
                                  **({"error": "not readable"} if bad else {})})
        return list(self._samples)


class StageTwo(unittest.TestCase):
    """The stage-2 check with the real target names: it passes before the
    main load exists (its process target has no record yet) and fails for a
    target that is genuinely unreadable."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.clock = common.FakeClock()

    def tearDown(self):
        self.tmp.cleanup()

    def run_stage2(self, cfg, **kw):
        c = RealNames(cfg, self.clock, **kw)
        ev = driver.Evidence(os.path.join(self.tmp.name, f"ev-{len(os.listdir(self.tmp.name))}"), cfg["run_id"])
        engine = driver.Run(cfg, c, ev, self.clock, poll_s=15)
        ok = engine.stage(driver.stages(cfg)[1], engine.s2)
        return ok, engine, c

    def test_the_real_targets_before_and_after_the_main_load(self):
        for name, cfg in ta.configs(self.tmp.name).items():
            if name == "0.2.0":
                continue
            c = RealNames(cfg, self.clock)
            ready, every = c.ready_targets(), c.targets()
            self.assertEqual(sorted(set(every) - set(ready)), ["proc-load"], name)
            c.real.start_load(remaining_s=600)
            self.assertEqual(c.ready_targets(), every, name)

    def test_stage_two_passes_before_the_load_and_stops_on_a_missing_target(self):
        cfg = ta.configs(self.tmp.name)["m"]
        ok, engine, c = self.run_stage2(cfg)
        self.assertTrue(ok, engine.stop)
        self.assertNotIn("proc-load", engine.tl["2"]["targets_checked"])
        self.assertIn("proc-fdb", engine.tl["2"]["targets_checked"])
        for missing in ("fdb-trace", "proc-sampler", "node2-dir"):
            ok, engine, c = self.run_stage2(cfg, missing=(missing,))
            self.assertFalse(ok, missing)
            self.assertEqual(engine.stop["reason"], "sampler-targets")
            self.assertIn(f"target {missing}: error not readable", engine.stop["blocking"])


# Not replayed here (recorded in §15 "Rehearsal attempt 1 and the setup and waits it led to"): the
# watchdog's files on the operator's machine (its directory made by
# start_watchdog with os.makedirs) and the evidence's staging (made by the
# driver and evidence.collect before they write), both local.


class SmokeWaits(unittest.TestCase):
    """The smoke's waits for its sub-runs' loads name the one that did not
    exit (every wait that runs out says what blocked it)."""

    def test_a_sub_run_that_does_not_exit_is_named(self):
        cfg = ta.configs(tempfile.mkdtemp())["m"]
        c = remote.SshCluster(cfg, runner=lambda *a, **k: (0, '{"steps": [{"n": 1}, {"n": 2}]}', ""))
        t = [0]
        with mock.patch.object(remote.time, "monotonic", lambda: t.__setitem__(0, t[0] + 50) or t[0]), \
                mock.patch.object(remote.time, "sleep", lambda s: None):
            self.assertIsNone(c._wait_exit("/mnt/data/x/run/smoke-hb", 120))
        self.assertEqual(c.smoke_waits, ["smoke-hb: its load did not exit in 120 s (steps ended: [1, 2])"])
        c2 = remote.SshCluster(cfg, runner=lambda *a, **k: (0, '{"exit": "done"}', ""))
        self.assertEqual(c2._wait_exit("/mnt/data/x/run/smoke-hb", 120), {"exit": "done"})
        self.assertFalse(getattr(c2, "smoke_waits", None))


if __name__ == "__main__":
    unittest.main()
