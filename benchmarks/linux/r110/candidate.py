"""The third campaign's unpublished candidate binary (candidate H): its
build on the load host and its build record (r110-next-plan.md §3, §15).

Candidate H is a reviewed, CI-green commit of main, built as the
verification builds are (``hardening-b.py build``): ``git archive`` of the
full commit onto the load host, ``cargo build --release --locked -p
arca-lake --features fdb`` with ``CARGO_INCREMENTAL=0`` and the repository's
pinned toolchain (``rust-toolchain.toml``), the binary copied next to its
build record and the target directory removed. It is **not** a release:
``deploy/release/package.sh`` is not used (its release checks stay as they
are), the binary's ``--version`` prints the version of the workspace, and
the record says ``published: false``. M and S run the same binary.

The record (JSON, next to the binary on the host): ``kind``
(``unpublished-candidate``), ``source_sha``, ``binary_sha256``,
``version`` (``--version``), ``command``, ``features``, ``rustc`` (``rustc
-vV``), ``cargo`` (``cargo -V``), ``cargo_lock_sha256``, ``target``,
``built_on`` (the host's role), ``built_at``, ``glibc_max`` (the highest
``GLIBC_`` symbol version the binary needs), ``ldd`` (its libraries),
``published`` (false) and ``note``. The configuration pins the record's
sha256; the preflight reads the record and the binary on the host again
and refuses any difference (``check_record``).
"""

import hashlib
import json
import os
import re
import shlex
import subprocess
import time

KIND = "unpublished-candidate"
PUBLISHED_KIND = "published-archive"
KINDS = (PUBLISHED_KIND, KIND)
COMMAND = "cargo build --release --locked -p arca-lake --features fdb"
FEATURES = ["fdb"]
NOTE = "candidate H: an unpublished build of a main commit; not the published 0.2.1 (whatever --version prints)"
LABEL = "candidate H (unpublished)"
FIELDS = ("kind", "source_sha", "binary_sha256", "version", "command", "features", "rustc", "cargo",
          "cargo_lock_sha256", "target", "built_on", "built_at", "glibc_max", "ldd", "published", "note",
          "main_at_build", "rustup_active_toolchain", "toolchain_file_sha256", "cargo_configs", "build_env")
# The build's whole environment (``env -i``): nothing of the host's shell
# (RUSTFLAGS, RUSTC_WRAPPER, RUSTUP_TOOLCHAIN, CARGO_BUILD_*, CARGO_PROFILE_*,
# CARGO_TARGET_*, CC, CFLAGS and the rest) reaches cargo.
BUILD_ENV = ("HOME", "PATH", "CARGO_INCREMENTAL", "CARGO_TARGET_DIR")
Q = shlex.quote


def label(binary):
    """How evidence and results name the binary under test."""
    if binary.get("kind") == KIND:
        return f"{LABEL}, commit {binary.get('commit', '')[:12]}; not the published 0.2.1"
    return f"published archive {str(binary.get('archive_sha256', ''))[:12]}"


def record_sha256(raw):
    return hashlib.sha256(raw).hexdigest()


def check_record(rec, binary):
    """The problems of a build record against the configuration's
    ``binary`` (an empty list: it is the approved one)."""
    if not isinstance(rec, dict):
        return ["the build record is not a JSON object"]
    out = [f"{k} missing" for k in FIELDS if k not in rec]
    if rec.get("kind") != KIND:
        out.append(f"kind {rec.get('kind')!r}, not {KIND!r}")
    if rec.get("published") is not False:
        out.append(f"published {rec.get('published')!r}: candidate H is unpublished (false)")
    for k, want in (("source_sha", binary.get("commit")), ("binary_sha256", binary.get("sha256")),
                    ("command", COMMAND), ("features", FEATURES)):
        if rec.get(k) != want:
            out.append(f"{k} {rec.get(k)!r}, not {want!r}")
    if "not the published" not in str(rec.get("note", "")):
        out.append("note: must say it is not the published release")
    if rec.get("cargo_configs") != []:
        out.append(f"cargo_configs {rec.get('cargo_configs')!r}: a build under a cargo configuration")
    if rec.get("build_env") != list(BUILD_ENV):
        out.append(f"build_env {rec.get('build_env')!r}, not {list(BUILD_ENV)!r}")
    return out


# Run on the load host (``python3 -I - BINARY SRC``): what the record needs
# that only the host can read. One JSON line.
FACTS = r'''
import hashlib, json, os, re, subprocess, sys
b, src = sys.argv[1], sys.argv[2]
env = dict(os.environ, PATH=os.path.expanduser("~/.cargo/bin") + ":" + os.environ.get("PATH", ""))
def run(*cmd, cwd=None):
    return subprocess.run(list(cmd), capture_output=True, text=True, check=True, cwd=cwd, env=env).stdout.strip()
data = open(b, "rb").read()
vers = set(re.findall(rb"GLIBC_([0-9]+(?:\.[0-9]+)*)", data))
glibc = max(vers, key=lambda v: tuple(int(x) for x in v.split(b"."))).decode() if vers else None
rustc = run("rustc", "-vV", cwd=src)
print(json.dumps({"binary_sha256": hashlib.sha256(data).hexdigest(), "version": run(b, "--version"),
                  "rustc": rustc, "cargo": run("cargo", "-V", cwd=src),
                  "cargo_lock_sha256": hashlib.sha256(open(os.path.join(src, "Cargo.lock"), "rb").read()).hexdigest(),
                  "target": next((l.split(":", 1)[1].strip() for l in rustc.splitlines() if l.startswith("host:")), None),
                  "glibc_max": glibc, "ldd": [l.strip() for l in run("ldd", b).splitlines()],
                  "rustup_active_toolchain": run("rustup", "show", "active-toolchain", cwd=src),
                  "toolchain_file_sha256": hashlib.sha256(open(os.path.join(src, "rust-toolchain.toml"),
                                                              "rb").read()).hexdigest()}))
'''


# Run on the load host before the build (``python3 -I -``, the script and
# its paths on stdin: ``precheck``): what would make the build unsafe or
# not reproducible. One JSON line. The paths never appear on a command
# line, and the script's own process and its ancestors (the ssh session's
# shell) are never taken for a process of the campaign.
PRECHECK = r"""
import glob, hashlib, json, os, re, sys
d, binary, record, run_dir, fdb_data, mount, campaign = ARGS
out = {"cargo_configs": [], "existing": [], "campaign_dirs": [], "campaign_procs": []}
home = os.path.expanduser("~")
default_home = os.path.join(home, ".cargo")
set_home = os.environ.get("CARGO_HOME")
if set_home and os.path.abspath(set_home) != default_home:
    # The build (env -i) uses ~/.cargo: another home here is refused.
    out["cargo_configs"].append(["CARGO_HOME=" + set_home, None])
# Cargo reads its configuration from its home and from ".cargo" in the
# build's directory (the source, once copied) and every parent of it.
dirs = [default_home]
p = os.path.abspath(os.path.join(d, "src"))
while True:
    dirs.append(os.path.join(p, ".cargo"))
    if p == os.path.dirname(p):
        break
    p = os.path.dirname(p)
for c in dirs:
    for n in ("config", "config.toml"):
        f = os.path.join(c, n)
        if os.path.isfile(f):
            out["cargo_configs"].append([f, hashlib.sha256(open(f, "rb").read()).hexdigest()])
out["existing"] = [f for f in (binary, record) if os.path.lexists(f)]
# The configured campaign's run directories on the mount (an earlier,
# closed campaign's kept directories are not a run of this one), and this
# run's own paths.
out["campaign_dirs"] = sorted(set(glob.glob(os.path.join(mount, campaign + "-*")) + [x for x in (run_dir, fdb_data)
                                                                                    if os.path.lexists(x)]))
def parent(pid):
    try:
        return int(open("/proc/%d/stat" % pid).read().rsplit(")", 1)[1].split()[1])
    except (OSError, ValueError, IndexError):
        return 0
mine, pid = set(), os.getpid()
while pid > 1 and pid not in mine:
    mine.add(pid)
    pid = parent(pid)
for pid in os.listdir("/proc"):
    if not pid.isdigit() or int(pid) in mine:
        continue
    try:
        argv = [w.decode(errors="replace") for w in open("/proc/%s/cmdline" % pid, "rb").read().split(b"\0") if w]
    except OSError:
        continue
    text = " ".join(argv)
    # A live process of any campaign (its paths name it), or of this run;
    # a build under a campaign's directory (``r110-c5-bin/build-...``) too,
    # so a build left running refuses another; r110-l's (``r110-l-...``) too.
    if argv and (re.search(r"r110-(c[0-9]+|l)-", text) or run_dir in text or fdb_data in text or binary in text):
        out["campaign_procs"].append([int(pid), text[:200]])
print(json.dumps(out))
"""


def precheck(*paths):
    """PRECHECK with its arguments, for stdin (build dir, binary, record,
    run directory, FoundationDB directory, data mount, the configuration's
    campaign)."""
    return f"ARGS = {json.dumps(list(paths))}\n" + PRECHECK


def ledger_busy(cfg):
    """Why the attempt ledger says a run is under way (its last contact is
    a run's, with no verdict after it), or None. A ledger not created yet
    holds no run."""
    from . import campaign as c3
    path = cfg.get("attempt_ledger")
    if not path or not os.path.exists(path):
        return None
    entries, _ = c3.read(path, campaign=c3.campaign_of(cfg.get("run_id")) or c3.CAMPAIGN)
    last = entries[-1]
    if last.get("event") == "contact" and last.get("command") == "run":
        return f"the attempt ledger's last line is {last['run_id']}'s run contact with no verdict"
    return None


def local_watchdogs():
    """The operator's live R-110 watchdogs (their command lines)."""
    try:
        out = subprocess.run(["ps", "-eo", "pid=,args="], capture_output=True, text=True, timeout=30).stdout
    except (OSError, subprocess.SubprocessError) as e:
        raise RuntimeError(f"the operator's processes cannot be listed: {e}") from None
    return [ln.strip() for ln in out.splitlines() if "from r110.watchdog import main" in ln]


def on_main(repo, sha):
    """origin/main's commit, if ``sha`` is it or one of its ancestors; else
    ``RuntimeError`` (candidate H is a reviewed commit of main)."""
    main = subprocess.run(["git", "-C", repo, "rev-parse", "origin/main"], capture_output=True, text=True)
    if main.returncode != 0:
        raise RuntimeError("origin/main cannot be read")
    r = subprocess.run(["git", "-C", repo, "merge-base", "--is-ancestor", sha, "origin/main"])
    if r.returncode != 0:
        raise RuntimeError(f"{sha} is not origin/main ({main.stdout.strip()}) nor one of its ancestors")
    return main.stdout.strip()


def build(cfg, ssh, repo, built_on="HOST_B", now=None, archive=None, main=None, watchdogs=None):
    """Build the configuration's ``binary.commit`` on the load host into
    ``remote.binary_path`` (a new path: refused if it exists) with its record
    at ``remote.build_record_path``, and return ``(record, its bytes'
    sha256)``. Refused while a run of the campaign may be under way (the
    attempt ledger, a watchdog here, a campaign directory or process on the
    host), for a commit not on origin/main, or under a cargo configuration.
    ``ssh(command, stdin=None, timeout=...)`` runs on the load host (``rc,
    out, err``); ``archive``, ``main`` and ``watchdogs`` replace the local
    git and process reads (tests). Raises ``RuntimeError``; nothing is
    installed or recorded then."""
    sha = cfg["binary"]["commit"]
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise RuntimeError("binary.commit: a full commit id")
    r = cfg["remote"]
    binary, record_path = r["binary_path"], r["build_record_path"]
    if os.path.basename(binary) != f"arca-lake-{sha}":
        raise RuntimeError(f"remote.binary_path: a new path named by the commit (arca-lake-{sha})")
    busy = ledger_busy(cfg)
    if busy:
        raise RuntimeError(busy)
    wd = watchdogs() if watchdogs else local_watchdogs()
    if wd:
        raise RuntimeError(f"a watchdog is live here: {wd[0][:200]}")
    main_sha = main(sha) if main else on_main(repo, sha)
    from . import campaign as c3
    camp = c3.campaign_of(cfg["run_id"]) or c3.CAMPAIGN
    d = f"{os.path.dirname(binary)}/build-{sha[:12]}"

    def run(cmd, timeout=600, stdin=None):
        rc, out, err = ssh(cmd, stdin, timeout)
        if rc != 0:
            raise RuntimeError(f"{cmd.split()[0]}: rc {rc}: {err.strip()[-300:]}")
        return out

    pre = json.loads(run("python3 -I -", stdin=precheck(d, binary, record_path, r["run_dir"], r["fdb_data"],
                                                     r["data_mount"], camp)).strip().splitlines()[-1])
    if pre["existing"]:
        raise RuntimeError(f"{pre['existing']} exist: a binary is never replaced in place (a rebuild needs a new "
                           "path and a §15 pin change)")
    if pre["campaign_dirs"] or pre["campaign_procs"]:
        raise RuntimeError(f"the campaign is live on the host: {pre['campaign_dirs'][:3]} {pre['campaign_procs'][:3]}")
    if pre["cargo_configs"]:
        raise RuntimeError(f"a cargo configuration would apply: {pre['cargo_configs']}")
    run(f"rm -rf -- {Q(d)} && mkdir -p {Q(d)}/src {Q(os.path.dirname(binary))}")
    if archive is not None:
        archive(sha, d)
    else:
        p = subprocess.run(f"git -C {Q(repo)} archive --format=tar {sha} | ssh -o BatchMode=yes "
                           f"{Q(cfg['hosts'][cfg['load_host']])} {Q('tar -xf - -C ' + Q(d + '/src'))}",
                           shell=True, timeout=600)
        if p.returncode != 0:
            raise RuntimeError("the source copy failed")
    again = json.loads(run("python3 -I -", stdin=precheck(d, binary, record_path, r["run_dir"], r["fdb_data"],
                                                       r["data_mount"], camp)).strip().splitlines()[-1])
    if again["cargo_configs"]:  # the copied source's own .cargo, if any
        raise RuntimeError(f"a cargo configuration would apply: {again['cargo_configs']}")
    # The whole environment (BUILD_ENV), nothing inherited.
    run(f"cd {Q(d)}/src && env -i HOME=\"$HOME\" PATH=\"$HOME/.cargo/bin:/usr/bin:/bin\" CARGO_INCREMENTAL=0 "
        f"CARGO_TARGET_DIR={Q(d)}/target timeout 5400 nice {COMMAND} > {Q(d)}/build.log 2>&1", timeout=5500)
    # A new path only: never over an existing file.
    run(f"cp {Q(d)}/target/release/arca-lake {Q(binary)}.new && ln {Q(binary)}.new {Q(binary)} && "
        f"rm -- {Q(binary)}.new")
    facts = json.loads(run(f"cd {Q(d)}/src && env -i HOME=\"$HOME\" PATH=\"$HOME/.cargo/bin:/usr/bin:/bin\" "
                           f"python3 -I - {Q(binary)} {Q(d)}/src", stdin=FACTS).strip().splitlines()[-1])
    run(f"rm -rf -- {Q(d)}/target")
    rec = {"kind": KIND, "source_sha": sha, "command": COMMAND, "features": FEATURES, "built_on": built_on,
           "built_at": now or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "published": False,
           "note": NOTE, "main_at_build": main_sha, "cargo_configs": [], "build_env": list(BUILD_ENV), **facts}
    raw = (json.dumps(rec, indent=1, sort_keys=True) + "\n").encode()
    run(f"cat > {Q(record_path)}.new && ln {Q(record_path)}.new {Q(record_path)} && rm -- {Q(record_path)}.new",
        stdin=raw.decode())
    problems = check_record(rec, dict(cfg["binary"], sha256=rec["binary_sha256"]))
    if problems:
        raise RuntimeError(f"the record does not hold: {problems}")
    return rec, record_sha256(raw)
