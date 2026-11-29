"""Local tests of the release packaging (no build, no host): the CHANGELOG
check, package.sh's refusals before the build (with a fake cargo), and
that pack.sh gives the same archive bytes for the same files staged in
different directories, orders, times, modes and umasks.

  python3 -I deploy/release/release_test.py -v

The package.sh tests need Linux x86_64 (as package.sh does), the pack.sh
tests Linux with GNU tar; they are skipped elsewhere.
"""

import gzip
import importlib.util
import os
import platform
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent

spec = importlib.util.spec_from_file_location("changelog_check", HERE / "changelog_check.py")
cc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cc)

PREAMBLE = """\
# Changelog

0.2.1 is a maintenance release of 0.2 (experimental, a pre-release).
0.2.0, the second experimental release, was published on 2026-11-29.

"""
ENTRY_021 = """\
## [0.2.1] - 2026-12-10

Maintenance release, for evaluation and development.

### Fixed

- Something.

"""
ENTRY_020 = """\
## [0.2.0] - 2026-11-29

Second experimental release.
"""
GOOD = PREAMBLE + ENTRY_021 + ENTRY_020


def gnu_linux(x86_64=False):
    if platform.system() != "Linux" or (x86_64 and platform.machine() != "x86_64"):
        return False
    out = subprocess.run(["tar", "--version"], capture_output=True, text=True)
    return "GNU tar" in out.stdout


class ChangelogCheck(unittest.TestCase):
    def check(self, text, version="0.2.1"):
        return cc.problems(text, version)

    def test_a_dated_entry_is_accepted(self):
        self.assertEqual(self.check(GOOD), [])

    def test_an_empty_unreleased_section_above_is_accepted(self):
        text = PREAMBLE + "## [Unreleased]\n\n" + ENTRY_021 + ENTRY_020
        self.assertEqual(self.check(text), [])

    def test_a_tbd_date_is_refused(self):
        found = self.check(GOOD.replace("## [0.2.1] - 2026-12-10", "## [0.2.1] - TBD"))
        self.assertEqual(len(found), 1, found)
        self.assertIn("dated 'TBD'", found[0])

    def test_no_date_is_refused(self):
        found = self.check(GOOD.replace("## [0.2.1] - 2026-12-10", "## [0.2.1]"))
        self.assertTrue(any("not an ISO date" in p for p in found), found)

    def test_a_date_that_is_not_iso_is_refused(self):
        for date in ("10.12.2026", "2026-12-10 (planned)", "unreleased (candidate)", "2026-13-01", "2026-02-30"):
            with self.subTest(date=date):
                found = self.check(GOOD.replace("2026-12-10", date))
                self.assertTrue(found, date)

    def test_a_missing_entry_is_refused(self):
        found = self.check(PREAMBLE + ENTRY_020)
        self.assertEqual(found, ["no CHANGELOG entry for 0.2.1 (newest entry: 0.2.0)"])

    def test_an_entry_below_a_newer_one_is_refused(self):
        found = self.check(GOOD, version="0.2.0")
        self.assertEqual(found, ["the newest CHANGELOG entry is 0.2.1, not 0.2.0"])

    def test_in_preparation_in_the_text_above_is_refused(self):
        text = GOOD.replace("(experimental, a pre-release)", "(in preparation; to be marked pre-release)")
        found = self.check(text)
        self.assertTrue(found and all("text above the first heading" in p for p in found), found)
        self.assertIn("'in preparation'", found[0])

    def test_preparation_wording_in_the_entry_is_refused(self):
        for words in ("In preparation.", "Unreleased.", "Not yet published.", "Date TBD."):
            with self.subTest(words=words):
                found = self.check(GOOD.replace("Maintenance release, for", words + " Maintenance release, for"))
                self.assertEqual(len(found), 1, found)
                self.assertIn("the 0.2.1 entry says", found[0])

    def test_wording_in_an_older_entry_is_not_this_releases(self):
        text = PREAMBLE + ENTRY_021 + "## [0.1.0] - 2026-11-23\n\nThe date was TBD until publication.\n"
        self.assertEqual(self.check(text), [])

    def test_the_0_1_0_and_0_2_0_candidates_would_have_been_refused(self):
        v010 = ("# Changelog\n\n0.1.0 is the first experimental release (candidate; not yet published).\n\n"
                "## [Unreleased]\n\n## [0.1.0] - unreleased (candidate)\n\nThe date is set at publication.\n")
        v020 = ("# Changelog\n\n0.2.0 is the second experimental release (in preparation; to be marked\n"
                "pre-release).\n\n## [0.2.0] - TBD\n\nSecond experimental release.\n")
        self.assertTrue(cc.problems(v010, "0.1.0"))
        self.assertTrue(cc.problems(v020, "0.2.0"))

    def test_the_command_only_reads_the_file(self):
        with tempfile.TemporaryDirectory() as t:
            for text, code in ((GOOD, 0), (GOOD.replace("2026-12-10", "TBD"), 1)):
                p = Path(t) / "CHANGELOG.md"
                p.write_text(text)
                os.utime(p, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
                before = (p.read_bytes(), p.stat().st_mtime_ns, sorted(os.listdir(t)))
                r = subprocess.run(["python3", "-I", str(HERE / "changelog_check.py"), str(p), "0.2.1"],
                                   capture_output=True, text=True)
                self.assertEqual(r.returncode, code, r.stderr)
                self.assertEqual((p.read_bytes(), p.stat().st_mtime_ns, sorted(os.listdir(t))), before)


FAKE_CARGO = """\
#!/bin/sh
case "$1" in
  metadata) echo '{"packages": [{"name": "arca-lake", "version": "0.2.1"}]}' ;;
  tree) echo 'arca-lake v0.2.1'; echo 'arca-lake feature "fdb"' ;;
  build) touch "$FAKE_BUILD_MARK"; exit 99 ;;
  *) exit 98 ;;
esac
"""


@unittest.skipUnless(gnu_linux(x86_64=True), "package.sh runs on Linux x86_64 only")
class PackageRefusals(unittest.TestCase):
    """package.sh up to the build, in a throwaway git checkout with a fake
    cargo: a refusal stops it before `cargo build`; an accepted checkout
    reaches the (fake) build, which exits 99."""

    def setUp(self):
        self.t = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.t)
        self.repo = self.t / "src"
        (self.repo / "deploy/release").mkdir(parents=True)
        for f in ("package.sh", "changelog_check.py", "pack.sh"):
            shutil.copy2(HERE / f, self.repo / "deploy/release" / f)
        (self.repo / ".gitignore").write_text("/target/\n")
        self.home = self.t / "home"
        (self.home / ".cargo").mkdir(parents=True)
        self.bin = self.t / "bin"
        self.bin.mkdir()
        (self.bin / "cargo").write_text(FAKE_CARGO)
        (self.bin / "cargo").chmod(0o755)
        self.mark = self.t / "build-reached"

    def run_package(self, changelog, sha_length=40, **env):
        (self.repo / "CHANGELOG.md").write_text(changelog)
        git = ["git", "-C", str(self.repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid"]
        subprocess.run(git + ["init", "-q"], check=True)
        subprocess.run(git + ["add", "-A"], check=True)
        subprocess.run(git + ["commit", "-q", "-m", "t"], check=True)
        self.sha = subprocess.run(git + ["rev-parse", "HEAD"], check=True, capture_output=True,
                                  text=True).stdout.strip()
        e = {"PATH": f"{self.bin}:/usr/bin:/bin", "HOME": str(self.home), "SOURCE_SHA": self.sha[:sha_length],
             "FAKE_BUILD_MARK": str(self.mark), "LANG": "C"}
        e.update(env)
        return subprocess.run(["bash", str(self.repo / "deploy/release/package.sh"), str(self.t / "out")],
                              cwd=self.repo, env=e, capture_output=True, text=True, timeout=60)

    def assertRefused(self, r, message):
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn(message, r.stderr)
        self.assertFalse(self.mark.exists(), "cargo build was reached")
        self.assertFalse((self.t / "out").exists(), "the output directory was written")

    def test_a_dated_entry_reaches_the_build(self):
        r = self.run_package(GOOD)
        self.assertEqual(r.returncode, 99, r.stdout + r.stderr)
        self.assertTrue(self.mark.exists())

    def test_a_tbd_entry_is_refused_before_the_build(self):
        self.assertRefused(self.run_package(GOOD.replace("2026-12-10", "TBD")), "dated 'TBD'")

    def test_a_missing_entry_is_refused_before_the_build(self):
        self.assertRefused(self.run_package(PREAMBLE + ENTRY_020), "no CHANGELOG entry for 0.2.1")

    def test_in_preparation_is_refused_before_the_build(self):
        text = GOOD.replace("(experimental, a pre-release)", "(in preparation)")
        self.assertRefused(self.run_package(text), "'in preparation'")

    def test_a_short_commit_id_is_refused(self):
        r = self.run_package(GOOD, sha_length=12)
        self.assertRefused(r, "not a full commit id")

    def test_a_compiler_wrapper_is_refused(self):
        self.assertRefused(self.run_package(GOOD, RUSTC_WRAPPER="sccache"), "RUSTC_WRAPPER is set")

    def test_extra_rustflags_are_refused(self):
        self.assertRefused(self.run_package(GOOD, RUSTFLAGS="-D warnings"), "RUSTFLAGS is set")

    def test_a_profile_override_is_refused(self):
        self.assertRefused(self.run_package(GOOD, CARGO_PROFILE_RELEASE_LTO="false"), "CARGO_PROFILE_")

    def test_a_used_target_directory_is_refused(self):
        target = self.t / "target"
        (target / "release").mkdir(parents=True)
        self.assertRefused(self.run_package(GOOD, CARGO_TARGET_DIR=str(target)), "is not empty")

    def test_a_cargo_configuration_file_is_refused(self):
        (self.home / ".cargo/config.toml").write_text("[build]\nrustc-wrapper = \"sccache\"\n")
        self.assertRefused(self.run_package(GOOD), "cargo configuration")


@unittest.skipUnless(gnu_linux(), "pack.sh needs GNU tar (Linux)")
class PackIsReproducible(unittest.TestCase):
    NAME = "arca-lake-0.2.1-x86_64-unknown-linux-gnu"
    FILES = {"arca-lake": b"\x7fELF dummy binary\n" * 100, "BUILD-INFO.txt": b"arca-lake 0.2.1\n",
             "CHANGELOG.md": GOOD.encode(), "LICENSE": b"license\n", "NOTICE": b"notice\n",
             "README.md": b"readme\n", "THIRD-PARTY-LICENSES.txt": b"third party\n"}
    MTIME = "2026-12-10T09:30:00+09:00"

    def stage(self, parent, order, file_mode, exe_mode, dir_mode, times):
        d = parent / self.NAME
        d.mkdir(parents=True)
        for i, name in enumerate(order):
            (d / name).write_bytes(self.FILES[name])
            (d / name).chmod(exe_mode if name == "arca-lake" else file_mode)
            os.utime(d / name, (times + i, times + i))
        d.chmod(dir_mode)
        return d

    def pack(self, d, out, umask):
        subprocess.run(["bash", str(HERE / "pack.sh"), str(d), self.MTIME, str(out)], check=True,
                       preexec_fn=lambda: os.umask(umask), cwd=d.parent, timeout=60)
        return out.read_bytes()

    def test_two_packagings_of_the_same_files_are_byte_identical(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            a, b = Path(a), Path(b) / "another" / "work" / "directory"
            names = sorted(self.FILES)
            d1 = self.stage(a, names, 0o644, 0o755, 0o755, 1_600_000_000)
            d2 = self.stage(b, list(reversed(names)), 0o600, 0o700, 0o775, 1_800_000_000)
            one = self.pack(d1, a / "one.tar.gz", 0o022)
            two = self.pack(d2, b / "two.tar.gz", 0o077)
            self.assertEqual(one, two)

            raw = (a / "one.tar.gz").read_bytes()
            self.assertEqual(raw[3], 0, "gzip header has flags (a file name)")
            self.assertEqual(raw[4:8], b"\0\0\0\0", "gzip header has a time")
            epoch = int(subprocess.run(["date", "-d", self.MTIME, "+%s"], check=True, capture_output=True,
                                       text=True).stdout)
            with tarfile.open(a / "one.tar.gz") as tf:
                members = tf.getmembers()
            self.assertEqual([m.name for m in members], [self.NAME] + [f"{self.NAME}/{n}" for n in names])
            for m in members:
                want = 0o755 if m.isdir() or m.name.endswith("/arca-lake") else 0o644
                self.assertEqual((oct(m.mode), m.uid, m.gid, m.uname, m.gname, m.mtime),
                                 (oct(want), 0, 0, "", "", epoch), m.name)
            self.assertEqual(gzip.decompress(raw)[:len(self.NAME)].decode(), self.NAME)

    def test_anything_but_regular_files_is_refused(self):
        for kind in ("subdir", "symlink"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as t:
                d = self.stage(Path(t), sorted(self.FILES), 0o644, 0o755, 0o755, 1_600_000_000)
                if kind == "subdir":
                    (d / "sub").mkdir()
                else:
                    (d / "link").symlink_to("README.md")
                r = subprocess.run(["bash", str(HERE / "pack.sh"), str(d), self.MTIME, str(Path(t) / "x.tar.gz")],
                                   capture_output=True, text=True, timeout=60)
                self.assertEqual(r.returncode, 1, r.stderr)
                self.assertIn("other than regular files", r.stderr)


if __name__ == "__main__":
    unittest.main()
