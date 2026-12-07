"""tests/mutate.py itself, on a small package of its own: each mutant runs
the source it names (never a bytecode cache of another mutant or of the
tree), outcomes that are not a test seeing the change are never "killed",
and an interrupted run leaves the tree as it was."""
import contextlib
import errno
import hashlib
import io
import importlib.util
import os
import py_compile
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from importlib import _bootstrap_external
from unittest import mock

from r110.tests import mutate

HERE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

MOD = "LIMIT = 10\n\n\ndef ok(x):\n    return x <= LIMIT\n"
TEST = """import unittest
from pkg import mod


class T(unittest.TestCase):
    def test_limit(self):
        self.assertTrue(mod.ok(10))
        self.assertFalse(mod.ok(11))
"""
# Two mutants of the same length (the file keeps its size): the first
# changes nothing observable, the second lets 11 pass.
SAME = ("an equivalent rewrite", "pkg/mod.py", "x <= LIMIT", "LIMIT >= x", "test_mod")
LOOSE = ("the limit raised", "pkg/mod.py", "x <= LIMIT", "x <= 99999", "test_mod")
POISON = MOD.replace("x <= LIMIT", "x <= LIMIT + 1")  # 11 passes
PINNED = 1_800_000_000  # one mtime for every write: two writes in the same second


def legacy(entries, cwd, pin=None, flags=(), interrupt_at=None):
    """The loop of tests/mutate.py before this change (in place, the tests
    run from the tree), its paths and package as arguments."""
    out = {}
    for name, path, old, new, module in entries:
        src = open(os.path.join(cwd, path)).read()
        assert src.count(old) == 1, (name, src.count(old))
        open(os.path.join(cwd, path), "w").write(src.replace(old, new))
        if pin is not None:
            os.utime(os.path.join(cwd, path), (pin, pin))
        try:
            r = subprocess.run([sys.executable, "-I", *flags, "-W", "ignore", "-c",
                                "import sys, unittest; sys.path.insert(0, '.'); "
                                f"unittest.main(module='pkg.tests.{module}', argv=['m'])"],
                               cwd=cwd, capture_output=True, text=True, timeout=600)
            last = [x for x in r.stderr.splitlines() if x.startswith(("OK", "FAILED"))]
            out[name] = last[-1] if last else f"KILLED rc {r.returncode}"
        finally:
            open(os.path.join(cwd, path), "w").write(src)
    return out


def digest(root):
    h = hashlib.sha256()
    for d, dirs, files in os.walk(root):
        dirs.sort()
        for n in sorted(files):
            p = os.path.join(d, n)
            with open(p, "rb") as f:
                h.update(p.encode() + b"\0" + f.read())
    return h.hexdigest()


class Harness(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.dir = os.path.realpath(t.name)
        self.root = os.path.join(self.dir, "tree")
        self.tmp = os.path.join(self.dir, "tmp")
        os.makedirs(self.tmp)
        self.write("pkg/__init__.py", "")
        self.write("pkg/tests/__init__.py", "")
        self.write("pkg/mod.py", MOD)
        self.write("pkg/tests/test_mod.py", TEST)
        self.tree = {"root": self.root, "fresh": ["pkg"], "shared": [], "workdir": ".", "package": "pkg.tests"}

    def write(self, rel, text):
        p = os.path.join(self.root, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w") as f:
            f.write(text)

    def run_new(self, entries, **kw):
        lines = []
        res = mutate.run(entries, tree=self.tree, out=lines.append, tmp=self.tmp, **kw)
        self.assertEqual(os.listdir(self.tmp), [], "temporary trees left behind")
        return {r["name"]: r for r in res}, lines

    def mutated_sha(self, entry):
        return hashlib.sha256(MOD.replace(entry[2], entry[3]).encode()).hexdigest()

    # -- the stale cache -------------------------------------------------

    def test_the_old_loop_runs_the_previous_mutant_from_its_cache(self):
        # The reproduction: two same-size mutants written in the same
        # second; the second is judged on the first one's bytecode.
        alone = legacy([LOOSE], self.root, pin=PINNED)
        self.assertTrue(alone[LOOSE[0]].startswith("FAILED"), alone)
        for d in ("pkg/__pycache__",):
            for n in os.listdir(os.path.join(self.root, d)):
                os.unlink(os.path.join(self.root, d, n))
        both = legacy([SAME, LOOSE], self.root, pin=PINNED)
        self.assertEqual(both, {SAME[0]: "OK", LOOSE[0]: "OK"}, "the mix-up did not reproduce")

    def test_each_mutant_runs_its_own_source(self):
        before = digest(self.root)
        pin = lambda d, root, target: os.utime(target, (PINNED, PINNED))  # noqa: E731
        res, _ = self.run_new([SAME, LOOSE], prepare=pin, jobs=2)
        self.assertEqual(res[SAME[0]]["outcome"], "survived")
        self.assertEqual(res[LOOSE[0]]["outcome"], "killed")
        for e in (SAME, LOOSE):
            self.assertEqual(res[e[0]]["sha256"], self.mutated_sha(e))
        self.assertEqual(digest(self.root), before, "the tree was written")

    def test_a_cache_in_the_tree_is_never_read(self):
        # A hash-based pyc that is never checked against its source, beside
        # the unchanged source: -B alone still loads it.
        with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as f:
            f.write(POISON)
        self.addCleanup(os.unlink, f.name)
        cfile = importlib.util.cache_from_source(os.path.join(self.root, "pkg/mod.py"))
        py_compile.compile(f.name, cfile=cfile, invalidation_mode=py_compile.PycInvalidationMode.UNCHECKED_HASH)
        noop = ("no change", "pkg/mod.py", "LIMIT = 10", "LIMIT = 10", "test_mod")
        self.assertTrue(legacy([noop], self.root, flags=("-B",))["no change"].startswith("FAILED"),
                        "the planted cache was not read (-B alone)")
        before = digest(self.root)
        res, lines = self.run_new([LOOSE, SAME])
        self.assertIn("control test_mod: survived (1 ran, 0 skipped)", lines)
        self.assertEqual((res[LOOSE[0]]["outcome"], res[SAME[0]]["outcome"]), ("killed", "survived"))
        self.assertEqual(digest(self.root), before)

    def test_a_load_from_a_cache_is_caught_by_the_digest(self):
        # Even a cache the harness did not plant (here: in its own prefix,
        # valid by mtime and size, of the unmutated code) is seen: the
        # mutated file was not compiled from its source.
        def plant(d, root, target):
            code = compile(MOD, os.path.realpath(target), "exec")
            st = os.stat(target)
            data = _bootstrap_external._code_to_timestamp_pyc(code, int(st.st_mtime), st.st_size)
            old = sys.pycache_prefix
            sys.pycache_prefix = os.path.join(d, "pyc")
            try:
                cfile = importlib.util.cache_from_source(os.path.realpath(target))
            finally:
                sys.pycache_prefix = old
            os.makedirs(os.path.dirname(cfile), exist_ok=True)
            with open(cfile, "wb") as f:
                f.write(data)
        res, _ = self.run_new([LOOSE], prepare=plant)
        self.assertEqual(res[LOOSE[0]]["outcome"], "error")
        self.assertIn("without compiling their source", res[LOOSE[0]]["detail"])

    # -- outcomes that are not a kill ------------------------------------

    def test_broken_mutants_are_not_killed(self):
        entries = [("syntax", "pkg/mod.py", "LIMIT = 10", "LIMIT = 10)", "test_mod"),
                   ("a name", "pkg/mod.py", "x <= LIMIT", "x <= LIMlT", "test_mod"),
                   ("an import", "pkg/mod.py", "LIMIT = 10\n", "import not_a_module_r110\nLIMIT = 10\n", "test_mod")]
        res, _ = self.run_new(entries)
        self.assertEqual({k: v["outcome"] for k, v in res.items()},
                         {"syntax": "broken mutant", "a name": "broken mutant", "an import": "broken mutant"})

    def test_a_missing_dependency_is_an_error(self):
        self.write("pkg/tests/test_dep.py", "import not_installed_r110\n" + TEST)
        res, lines = self.run_new([LOOSE[:4] + ("test_dep",)])
        self.assertEqual(res[LOOSE[0]]["outcome"], "error")
        self.assertTrue(any(x.startswith("control test_dep: error") for x in lines), lines)

    def test_an_environment_error_is_not_a_kill(self):
        self.write("pkg/tests/test_crash.py", TEST.replace("        self.assertTrue(mod.ok(10))\n",
                                                           "        if mod.ok(11):\n"
                                                           "            raise OSError('unrelated')\n"))
        res, _ = self.run_new([LOOSE[:4] + ("test_crash",)])
        self.assertEqual(res[LOOSE[0]]["outcome"], "error")
        self.assertIn("environment errors only", res[LOOSE[0]]["detail"])

    def test_a_test_erring_on_the_mutants_result_kills(self):
        # A record the mutant left out, read by the test: a KeyError there.
        self.write("pkg/tests/test_key.py", TEST.replace("        self.assertFalse(mod.ok(11))\n",
                                                         "        {False: 1}[mod.ok(11)]\n"))
        res, _ = self.run_new([SAME[:4] + ("test_key",), LOOSE[:4] + ("test_key",)])
        self.assertEqual((res[SAME[0]]["outcome"], res[LOOSE[0]]["outcome"]), ("survived", "killed"))
        self.assertIn("KeyError", res[LOOSE[0]]["detail"])

    def test_a_run_ended_through_the_mutated_code_kills(self):
        # The test interrupts the code; the protection was its handler.
        self.write("pkg/mod.py", MOD + "\n\ndef guarded(f):\n    try:\n        f()\n"
                   "    except KeyboardInterrupt:\n        return 'stopped'\n")
        self.write("pkg/tests/test_int.py", TEST + "\n    def test_interrupt(self):\n"
                   "        def f():\n            raise KeyboardInterrupt\n"
                   "        self.assertEqual(mod.guarded(f), 'stopped')\n")
        res, _ = self.run_new([("no handler", "pkg/mod.py", "    except KeyboardInterrupt:\n        return 'stopped'\n",
                                "    finally:\n        pass\n", "test_int")])
        self.assertEqual(res["no handler"]["outcome"], "killed")
        self.assertIn("KeyboardInterrupt raised through the mutated code", res["no handler"]["detail"])

    def test_a_mutant_run_by_the_tests_own_processes_is_proven(self):
        # The test imports the module only in a child process.
        self.write("pkg/tests/test_child.py", "import subprocess, sys, unittest\n\n\nclass T(unittest.TestCase):\n"
                   "    def test_limit(self):\n        r = subprocess.run([sys.executable, '-I', '-c', "
                   "\"import sys; sys.path.insert(0, '.'); from pkg import mod; sys.exit(mod.ok(11))\"])\n"
                   "        self.assertEqual(r.returncode, 0)\n")
        res, _ = self.run_new([SAME[:4] + ("test_child",), LOOSE[:4] + ("test_child",)])
        self.assertEqual((res[SAME[0]]["outcome"], res[LOOSE[0]]["outcome"]), ("survived", "killed"))
        self.assertIn("the tests' own processes", res[LOOSE[0]]["detail"])
        # Without bytecode written by the child, nothing proves its source.
        self.write("pkg/tests/test_child.py", open(os.path.join(self.root, "pkg/tests/test_child.py")).read()
                   .replace("'-I', '-c'", "'-I', '-B', '-c'"))
        res, _ = self.run_new([LOOSE[:4] + ("test_child",)])
        self.assertEqual(res[LOOSE[0]]["outcome"], "error")

    def test_a_dead_test_process_kills_only_when_declared(self):
        self.write("pkg/tests/test_die.py", "import os, signal\n" + TEST.replace(
            "        self.assertFalse(mod.ok(11))\n", "        if mod.ok(11):\n            os.kill(os.getpid(), signal.SIGKILL)\n"))
        entry = LOOSE[:4] + ("test_die",)
        res, _ = self.run_new([entry])
        self.assertEqual(res[LOOSE[0]]["outcome"], "error")
        with mock.patch.dict(mutate.DIED_DETECTS, {LOOSE[0]: "the code signals its own process"}):
            res, _ = self.run_new([entry])
        self.assertEqual(res[LOOSE[0]]["outcome"], "killed")

    def test_a_test_failing_without_a_mutant_does_not_kill(self):
        self.write("pkg/tests/test_flaky.py", TEST + "\n    def test_always(self):\n        self.fail('no')\n")
        res, lines = self.run_new([SAME[:4] + ("test_flaky",), LOOSE[:4] + ("test_flaky",)])
        self.assertTrue(any(x.startswith("control test_flaky: baseline") for x in lines), lines)
        self.assertEqual((res[SAME[0]]["outcome"], res[LOOSE[0]]["outcome"]), ("survived", "killed"))

    def test_a_failing_subtest_kills(self):
        self.write("pkg/tests/test_sub.py", TEST.replace("        self.assertFalse(mod.ok(11))\n",
                                                         "        for x in (11, 12):\n"
                                                         "            with self.subTest(x=x):\n"
                                                         "                self.assertFalse(mod.ok(x))\n"))
        res, _ = self.run_new([SAME[:4] + ("test_sub",), LOOSE[:4] + ("test_sub",)])
        self.assertEqual((res[SAME[0]]["outcome"], res[LOOSE[0]]["outcome"]), ("survived", "killed"))
        self.assertIn("2 failed", res[LOOSE[0]]["detail"])

    def test_a_timeout_kills_only_when_declared(self):
        self.write("pkg/tests/test_slow.py", "import time\n" + TEST.replace(
            "        self.assertFalse(mod.ok(11))\n", "        while mod.ok(11):\n            time.sleep(1)\n"))
        entry = LOOSE[:4] + ("test_slow",)
        res, _ = self.run_new([entry], timeout=3)
        self.assertEqual(res[LOOSE[0]]["outcome"], "timeout")
        with mock.patch.dict(mutate.TIMEOUT_DETECTS, {LOOSE[0]: "the loop waits for a refusal"}):
            res, _ = self.run_new([entry], timeout=3)
        self.assertEqual(res[LOOSE[0]]["outcome"], "killed")
        self.assertIn("declared: the loop waits for a refusal", res[LOOSE[0]]["detail"])

    def test_a_file_the_tests_do_not_import_is_an_error(self):
        self.write("pkg/other.py", MOD)
        res, _ = self.run_new([("elsewhere", "pkg/other.py", "x <= LIMIT", "x <= 99999", "test_mod")])
        self.assertEqual(res["elsewhere"]["outcome"], "error")
        self.assertIn("not imported", res["elsewhere"]["detail"])

    def test_a_name_ending_like_the_mutated_file_is_not_it(self):
        # A NameError in test_mod.py is not one in mod.py.
        self.write("pkg/tests/test_mod.py", TEST.replace("        self.assertFalse(mod.ok(11))\n",
                                                         "        if mod.ok(11):\n            undefined_r110\n"))
        res, _ = self.run_new([LOOSE])
        self.assertEqual(res[LOOSE[0]]["outcome"], "error")
        self.assertIn("NameError outside the mutated file", res[LOOSE[0]]["detail"])

    def test_an_oserror_through_the_mutated_code_kills_unless_a_resource(self):
        def raising(code):
            return ("raises", "pkg/mod.py", "    return x <= LIMIT\n",
                    f"    if x == 11:\n        raise OSError({code}, 'x')\n    return x <= LIMIT\n", "test_mod")
        res, _ = self.run_new([raising(errno.EMFILE)])
        self.assertEqual(res["raises"]["outcome"], "error")
        res, _ = self.run_new([raising(errno.ENOENT)])
        self.assertEqual(res["raises"]["outcome"], "killed")

    # -- flaky kills and the exit status ---------------------------------

    def flaky_module(self, name):
        """A test that passes in the control, then fails every later run
        (a test that fails whatever the code)."""
        ctl, bad = os.path.join(self.dir, name + ".ctl"), os.path.join(self.dir, name + ".bad")
        self.write(f"pkg/tests/{name}.py", "import os, unittest\nfrom pkg import mod  # noqa: F401\n\n\n"
                   "class T(unittest.TestCase):\n"
                   "    def test_flaky(self):\n"
                   f"        if not os.path.exists({ctl!r}):\n            open({ctl!r}, 'w').close()\n"
                   "        else:\n            self.fail('fails whatever the code')\n")
        return name

    def test_a_kill_by_a_test_failing_unmutated_is_flaky(self):
        res, _ = self.run_new([SAME[:4] + (self.flaky_module("test_fl"),)])
        self.assertEqual(res[SAME[0]]["outcome"], "flaky")
        self.assertEqual(res[SAME[0]]["flaky_tests"], ["pkg.tests.test_fl.T.test_flaky"])
        # Beside a killing test that passes unmutated: killed, the flaky
        # test named.
        self.write("pkg/tests/test_both.py", TEST + "\n\n" + open(os.path.join(self.root, "pkg/tests/test_fl.py"))
                   .read().replace("import os, unittest\nfrom pkg import mod  # noqa: F401", "import os")
                   .replace("class T(", "class F(")
                   .replace(".ctl", ".ctl2"))
        res, _ = self.run_new([LOOSE[:4] + ("test_both",)])
        self.assertEqual(res[LOOSE[0]]["outcome"], "killed")
        self.assertEqual(res[LOOSE[0]]["flaky_tests"], ["pkg.tests.test_both.F.test_flaky"])
        self.assertIn("1 of 2 killing tests pass unmutated", res[LOOSE[0]]["detail"])

    def main(self, entries, *flags):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = mutate.main(["--tmp", self.tmp, *flags], entries=entries, tree=self.tree)
        return rc, out.getvalue()

    def test_anything_but_killed_fails_the_run_unless_accepted(self):
        self.assertEqual(self.main([LOOSE])[0], 0)
        self.assertEqual(self.main([SAME])[0], 1)
        broken = ("syntax", "pkg/mod.py", "LIMIT = 10", "LIMIT = 10)", "test_mod")
        self.assertEqual(self.main([LOOSE, broken])[0], 1)
        self.assertEqual(self.main([LOOSE, broken], "--accept-broken")[0], 0)
        with mock.patch.dict(mutate.LINUX_ONLY, {LOOSE[0]: "a test"}), mock.patch.object(mutate, "ON_LINUX", False):
            rc, out = self.main([LOOSE])
            self.assertEqual(rc, 1)
            self.assertIn("not accepted: ['not run here']", out)
            self.assertEqual(self.main([LOOSE], "--accept-not-run-here")[0], 0)
        self.write("pkg/tests/test_ex.py", TEST + "\n    def test_always(self):\n        self.fail('no')\n")
        rc, out = self.main([LOOSE[:4] + ("test_ex",)])
        self.assertEqual(rc, 1)
        self.assertIn("excluded (failing without a mutant): 1 test(s): ['pkg.tests.test_ex.T.test_always']", out)
        self.assertEqual(self.main([LOOSE[:4] + ("test_ex",)], "--accept-excluded-tests")[0], 0)
        rc, out = self.main([SAME[:4] + (self.flaky_module("test_fl3"),)])
        self.assertEqual(rc, 1)
        self.assertIn("flaky (a killing test failing unmutated too): 1 test(s)", out)

    # -- processes -------------------------------------------------------

    def test_no_test_process_starts_once_stopping(self):
        mutate.STOPPING.set()
        self.addCleanup(mutate.STOPPING.clear)
        d = os.path.join(self.dir, "x")
        os.makedirs(d)
        with mock.patch.object(mutate.subprocess, "Popen") as popen, self.assertRaises(mutate.Stopped):
            mutate.execute(self.tree, self.root, d, "test_mod", os.path.join(self.root, "pkg/mod.py"), 10)
        popen.assert_not_called()

    def test_a_timeout_leaves_no_process_of_its_own_session(self):
        pids = os.path.join(self.dir, "pids")
        self.write("pkg/tests/test_spawn.py", "import subprocess, sys, time\n" + TEST.replace(
            "        self.assertFalse(mod.ok(11))\n",
            "        if mod.ok(11):\n"
            "            s = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'], "
            "start_new_session=True)\n"
            f"            open({pids!r}, 'w').write(str(s.pid))\n"
            "            time.sleep(120)\n"))
        with mock.patch.dict(mutate.TIMEOUT_DETECTS, {LOOSE[0]: "waits"}):
            res, _ = self.run_new([LOOSE[:4] + ("test_spawn",)], timeout=5)
        self.assertEqual(res[LOOSE[0]]["outcome"], "killed")
        with open(pids) as f:
            sleeper = int(f.read())
        self.addCleanup(lambda: self.gone(sleeper, 0) or os.kill(sleeper, signal.SIGKILL))
        self.assertTrue(self.gone(sleeper), "a process of its own session outlived its test")

    # -- interruption ----------------------------------------------------

    def blocking(self):
        flag = os.path.join(self.dir, "started")
        # It also starts a process in a session of its own (out of the test
        # process's group): the run's marker finds it.
        self.write("pkg/tests/test_block.py", f"import os, subprocess, sys, time\nfrom pkg import mod\nimport unittest\n\n\n"
                   f"class T(unittest.TestCase):\n    def test_wait(self):\n        if mod.ok(11):\n"
                   f"            s = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'], "
                   f"start_new_session=True)\n"
                   f"            with open({flag!r}, 'a') as f:\n                f.write(f'{{os.getpid()}} {{s.pid}}\\n')\n"
                   f"            time.sleep(120)\n")
        return flag, LOOSE[:4] + ("test_block",)

    def start(self, code, flag):
        """The harness started; returns it and the test process of the
        mutant once it waits (the control's never does)."""
        p = subprocess.Popen([sys.executable, "-I", "-c", "import sys; sys.path.insert(0, '.'); " + code], cwd=HERE,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(lambda: p.poll() is None and (p.kill(), p.wait()))
        end = time.monotonic() + 60
        while time.monotonic() < end:
            if os.path.exists(flag):
                with open(flag) as f:
                    pids = [x for x in f.read().split("\n") if x]
                if pids:
                    test, sleeper = map(int, pids[0].split())
                    self.addCleanup(lambda: self.gone(sleeper, 0) or os.kill(sleeper, signal.SIGKILL))
                    return p, test, sleeper
            time.sleep(0.05)
        self.fail("the blocking test never started")

    def gone(self, pid, wait=10):
        end = time.monotonic() + wait
        while time.monotonic() < end:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
            time.sleep(0.05)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        return False

    def interrupted(self, sig):
        flag, entry = self.blocking()
        before = digest(self.root)
        code = (f"from r110.tests import mutate; "
                f"sys.exit(mutate.main(['--tmp', {self.tmp!r}, '--timeout', '300'], entries=[{entry!r}], "
                f"tree={self.tree!r}))")
        p, child, sleeper = self.start(code, flag)
        os.kill(p.pid, sig)
        if sig != signal.SIGKILL:
            # A second one during the cleanup is ignored.
            time.sleep(0.05)
            p.poll() is None and os.kill(p.pid, sig)
        rc = p.wait(30)
        if sig == signal.SIGKILL:
            os.kill(child, signal.SIGKILL)
        else:
            self.assertEqual(rc, 130)
            self.assertTrue(self.gone(child), "the test process outlived the harness")
            self.assertTrue(self.gone(sleeper), "a process of its own session outlived the harness")
            self.assertEqual(os.listdir(self.tmp), [])
        self.assertEqual(digest(self.root), before, "the tree changed")

    def test_sigint_leaves_the_tree(self):
        self.interrupted(signal.SIGINT)

    def test_sigterm_leaves_the_tree(self):
        self.interrupted(signal.SIGTERM)

    def test_sigkill_leaves_the_tree(self):
        self.interrupted(signal.SIGKILL)

    def test_the_old_loop_killed_leaves_a_mutant(self):
        flag, entry = self.blocking()
        p, child, _sleeper = self.start(f"from r110.tests import test_mutate; test_mutate.legacy([{entry!r}], "
                                        f"{self.root!r})", flag)
        p.kill()
        p.wait()
        os.kill(child, signal.SIGKILL)
        with open(os.path.join(self.root, "pkg/mod.py")) as f:
            self.assertEqual(f.read(), MOD.replace(LOOSE[2], LOOSE[3]), "the old loop restored the file")


class Entries(unittest.TestCase):
    """Every entry still names text its file holds exactly once, so an edit
    to the tools cannot silently stop an entry from mutating anything (a
    full run reports it as an error, but CI runs only the Linux-only
    entries)."""

    def test_each_original_occurs_once_and_names_are_unique(self):
        seen, stale = set(), []
        for e in mutate.muts:
            name, path, old = e[0], e[1], e[2]
            self.assertNotIn(name, seen, f"duplicate entry name {name!r}")
            seen.add(name)
            with open(os.path.join(HERE, path), encoding="utf-8") as f:
                n = f.read().count(old)
            if n != 1:
                stale.append(f"{name}: the original text found {n} times in {path}")
        self.assertEqual(stale, [])


if __name__ == "__main__":
    unittest.main()
