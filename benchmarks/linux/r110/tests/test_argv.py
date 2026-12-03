"""Every command line the run's path starts, parsed by its program's own
parser (r110-next-plan.md §15 "M1 Not run: tool bug"): the services
(FoundationDB, nodes, controller, gateway), the admin commands, the sampler,
the sentinel, each guard and its load (the main run's and the smoke's three
sub-runs) and the watchdog, built by ``remote.SshCluster`` for a 0.2.0, an
M, an S, a CAP and a rehearsal configuration. The tools' commands are parsed by their ``main``
(the program's real argparse and its checks after it, nothing run); the
product's are written to ``argv-arca-lake.tsv``, which the product's own
test parses with its real command-line parser
(``crates/cli/src/main.rs``, ``r110_command_lines``). A flag one side has
and the other lacks fails here or there. Nothing connects to a host.

Regenerate the product's file after a deliberate change, from
``benchmarks/linux``: ``python3 -I -c "import runpy, sys; sys.path.insert(0,
'.'); sys.argv[1:] = ['--write']; runpy.run_module('r110.tests.test_argv',
run_name='__main__')"``."""

import json
import os
import re
import shlex
import sys
import tempfile
import unittest
from unittest import mock

from r110 import driver, guard, load, remote, sampler, watchdog
from r110.tests import test_c3 as t3
from r110.tests import test_driver as td

GOLDEN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "argv-arca-lake.tsv")
BIN = "arca-lake"
SUBS = ((None, True), ("smoke-hb", False), ("smoke-limit", True), ("smoke-ops", True))


def configs(tmp):
    with open(td.EXAMPLE) as f:
        old = json.load(f)
    out = {}
    from r110.tests import test_cap as tcap, test_rehearsal as trh
    for name, cfg in (("0.2.0", old), ("m", t3.m_cfg()), ("s", t3.s_cfg()), ("cap", tcap.cap_cfg()),
                      ("rh", trh.rh_cfg())):
        cfg = driver.validate(cfg)
        cfg["fdb_memory"] = "3GiB"
        cfg["local_dir"] = os.path.join(tmp, name, "operator")
        out[name] = cfg
    return out


def capture(cfg):
    """``(services, ssh, watchdog)``: each started service's name and
    command, every other host command, the watchdog's argv."""
    calls = []

    def runner(target, command, stdin=None, timeout=120):
        calls.append((command, stdin))
        # One group for stage 7's scrub to walk.
        return 0, ("group 1 k 2 m 1\n" if " status 2>&1" in command else ""), ""
    c = remote.SshCluster(cfg, runner=runner)
    c.cluster_services()
    c.start_sentinel()
    for sub, hb in SUBS:
        c.start_load(sub, heartbeat=hb, remaining_s=600)
    with mock.patch.object(remote.subprocess, "Popen") as popen:
        c.start_watchdog()
    # Stage 7's manifests and scrub.
    c.integrity("verify-manifests")
    c.integrity("scrub")
    services, ssh = [], []
    for command, stdin in calls:
        words = shlex.split(command)
        if stdin == remote.START:
            assert words[:3] == ["python3", "-I", "-"], words[:3]
            _tools, name, _cwd, *cmd = words[3:]
            services.append((name, cmd))
        else:
            ssh.append(words)
    return c, services, ssh, popen.call_args[0][0]


def unwrap(cmd):
    """What runs after ``sh -c 'exec …'`` and ``env A=1 …``: the process's
    own command line (what ``/proc/<pid>/cmdline`` shows)."""
    if cmd[:2] == ["sh", "-c"]:
        inner = shlex.split(cmd[2])
        assert inner[0] == "exec" and len(cmd) == 3, cmd
        cmd = inner[1:]
    if cmd[:1] == ["env"]:
        i = 1
        while "=" in cmd[i]:
            i += 1
        cmd = cmd[i:]
    return cmd


def tool_module(cmd):
    """``(module, args)`` of ``python3 -I -c '…from r110.<module> import
    main…' args``, else None."""
    if cmd[:3] != ["python3", "-I", "-c"]:
        return None
    m = re.search(r"from r110\.(\w+) import main", cmd[3])
    assert m, cmd[3]
    return m.group(1), cmd[4:]


def parse_tool(module, args, sampler_cfg=None):
    """The tool's own ``main`` on ``args``: its argparse and its checks;
    its work replaced by a recorder. Returns what it would have run with."""
    got = {}

    def keep(name):
        def f(*a, **k):
            got[name] = (a, k)
            return 0
        return f
    if module == "load":
        with mock.patch.object(load, "run", keep("load")):
            assert load.main(args) == 0
    elif module == "guard":
        # The guard's and the sentinel's objects read the host's run
        # directory when made: replaced after the parse and its checks.
        with mock.patch.object(guard, "Guard") as g, mock.patch.object(guard, "Sentinel") as sn:
            g.return_value.run.return_value = sn.return_value.run.return_value = 0
            assert guard.main(args) == 0
        if g.return_value.run.called:
            got["guard"] = g.return_value.run.call_args
        if sn.return_value.run.called:
            got["sentinel"] = sn.return_value.run.call_args
    elif module == "sampler":
        with mock.patch.object(sampler.common, "read_json", lambda p: sampler_cfg), \
                mock.patch.object(sampler.Sampler, "run", keep("sampler")):
            assert sampler.main(args) == 0
    elif module == "watchdog":
        with mock.patch.object(watchdog.Watchdog, "run", keep("watchdog")):
            assert watchdog.main(args) == 0
    else:
        raise AssertionError(f"no parser known for r110.{module}")
    return got


def product_lines(cfgs):
    """The product's command lines of every configuration, ``arca-lake``
    for the binary's path, one tab-separated line each, in order."""
    out = []
    for name in sorted(cfgs):
        cfg = cfgs[name]
        c, services, ssh, _ = capture(cfg)
        for _svc, cmd in services:
            cmd = unwrap(cmd)
            if cmd[:1] == [cfg["remote"]["binary_path"]]:
                out.append([BIN] + cmd[1:])
        for words in ssh:
            if words[:1] == ["env"] and cfg["remote"]["binary_path"] in words:
                cmd = unwrap(words)
                # The shell's redirections and pipes are not the program's.
                cut = [i for i, w in enumerate(cmd) if w in ("2>&1", "|", ">", "&&", ";")]
                out.append([BIN] + cmd[1:cut[0] if cut else len(cmd)])
    return ["\t".join(x) for x in out]


class CommandLines(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfgs = configs(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_every_tool_command_parses_with_its_own_parser(self):
        for name, cfg in self.cfgs.items():
            c, services, _ssh, wd = capture(cfg)
            names = [n for n, _ in services]
            # Every service the run starts is here.
            for want in ("fdb", "node0", "node3", "controller", "gateway0", "sampler", "sentinel", "guard",
                         "guard-smoke-hb", "guard-smoke-limit", "guard-smoke-ops"):
                self.assertIn(want, names, name)
            seen = set()
            for svc, cmd in services:
                t = tool_module(unwrap(cmd))
                if t is None:
                    continue
                module, args = t
                with self.subTest(config=name, service=svc):
                    got = parse_tool(module, args, c.sampler_config())
                    seen.add(svc)
                    if module == "guard" and args[:1] == ["run"]:
                        # The guard's load: after "--", parsed by the load's.
                        cmd_after = got["guard"][0][-1]
                        lt = tool_module(unwrap(cmd_after))
                        self.assertEqual(lt[0], "load")
                        parse_tool(*lt)
                        seen.add(svc + "/load")
            self.assertEqual(seen, {"sampler", "sentinel", "guard", "guard/load"} | {
                f"guard-{s}" for s, _ in SUBS if s} | {f"guard-{s}/load" for s, _ in SUBS if s}, name)
            # The watchdog: this machine's interpreter running r110.watchdog.
            self.assertEqual(wd[:2], [sys.executable, "-I"])
            parse_tool(*tool_module(["python3"] + wd[1:]))

    def test_the_load_never_gets_a_guard_option(self):
        # The cause of M1's stop (§15 "M1 Not run: tool bug"), by name.
        for name, cfg in self.cfgs.items():
            _c, services, _s, _w = capture(cfg)
            for svc, cmd in services:
                if svc.startswith("guard"):
                    inner = unwrap(cmd)
                    load_cmd = unwrap(inner[inner.index("--") + 1:])
                    self.assertNotIn("--min-free-pct", load_cmd, (name, svc))
                    if name != "0.2.0":
                        self.assertIn("--min-free-pct", inner[:inner.index("--")], (name, svc))

    def test_the_samplers_process_targets_match_what_runs(self):
        # T3's per-process samples find their process by its command line.
        for name in ("m", "s", "cap", "rh"):
            c, services, _s, _w = capture(self.cfgs[name])
            run = {svc: unwrap(cmd) for svc, cmd in services}
            # The main load runs under its guard: its command follows "--".
            g = run["guard"]
            run["load"] = unwrap(g[g.index("--") + 1:])
            for t in c.sampler_config()["targets"]:
                if t["kind"] != "proc":
                    continue
                svc = os.path.basename(t["record"])[:-len(".json")]
                with self.subTest(config=name, target=t["name"]):
                    self.assertIn(svc, run)
                    self.assertTrue(sampler._in_order(t["expect"], run[svc]), (t["expect"], run[svc][:8]))

    def test_the_products_command_lines_are_the_ones_its_test_parses(self):
        with open(GOLDEN) as f:
            golden = f.read().splitlines()
        self.assertEqual(product_lines(self.cfgs), golden,
                         "the product's command lines changed: regenerate argv-arca-lake.tsv (see the module's "
                         "docstring); crates/cli's r110_command_lines test then parses them")
        # Every subcommand the run uses is there.
        subs = {line.split("\t")[1] for line in golden}
        self.assertEqual(subs, {"storage-node", "admin", "controller", "gateway"})
        admin = {line.split("\t")[4] for line in golden if line.split("\t")[1] == "admin"}
        self.assertEqual(admin, {"init", "register-node", "create-groups", "integrity", "status"})

    def test_fdbserver_options_are_the_ones_the_preflight_checks(self):
        # fdbserver is not built here: its options are those of the
        # FoundationDB release on the hosts (7.3); the preflight checks
        # --memory, the run's rehearsal (§15) starts it for real.
        for name, cfg in self.cfgs.items():
            _c, services, _s, _w = capture(cfg)
            cmd = dict(services)["fdb"]
            flags = [w for w in cmd if w.startswith("-")]
            self.assertEqual(cmd[0], "fdbserver")
            self.assertTrue(set(flags) <= {"-p", "-C", "-d", "-L", "--memory", "--cache-memory"}, flags)


if __name__ == "__main__":
    if sys.argv[1:] == ["--write"]:
        with tempfile.TemporaryDirectory() as d:
            lines = product_lines(configs(d))
        with open(GOLDEN, "w") as f:
            f.write("\n".join(lines) + "\n")
        print(f"{len(lines)} command lines written to {GOLDEN}")
    else:
        unittest.main()
