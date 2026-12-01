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
          "cargo_lock_sha256", "target", "built_on", "built_at", "glibc_max", "ldd", "published", "note")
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
                  "glibc_max": glibc, "ldd": [l.strip() for l in run("ldd", b).splitlines()]}))
'''


def build(cfg, ssh, repo, built_on="HOST_B", now=None, archive=None):
    """Build the configuration's ``binary.commit`` on the load host into
    ``remote.binary_path``, write its record at ``remote.build_record_path``
    and return ``(record, its bytes' sha256)``. ``ssh(command, stdin=None,
    timeout=...)`` runs on the load host (``rc, out, err``); ``archive``
    (tests) replaces the local ``git archive`` and its copy. Raises
    ``RuntimeError`` on any failure (nothing is recorded then)."""
    sha = cfg["binary"]["commit"]
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise RuntimeError("binary.commit: a full commit id")
    r = cfg["remote"]
    binary, record_path = r["binary_path"], r["build_record_path"]
    d = f"{os.path.dirname(binary)}/build-{sha[:12]}"

    def run(cmd, timeout=600, stdin=None):
        rc, out, err = ssh(cmd, stdin, timeout)
        if rc != 0:
            raise RuntimeError(f"{cmd.split()[0]}: rc {rc}: {err.strip()[-300:]}")
        return out

    run(f"rm -rf -- {Q(d)} && mkdir -p {Q(d)}/src {Q(os.path.dirname(binary))}")
    if archive is not None:
        archive(sha, d)
    else:
        p = subprocess.run(f"git -C {Q(repo)} archive --format=tar {sha} | ssh -o BatchMode=yes "
                           f"{Q(cfg['hosts'][cfg['load_host']])} {Q('tar -xf - -C ' + Q(d + '/src'))}",
                           shell=True, timeout=600)
        if p.returncode != 0:
            raise RuntimeError("the source copy failed")
    run(f"cd {Q(d)}/src && export PATH=$HOME/.cargo/bin:$PATH CARGO_INCREMENTAL=0 && "
        f"CARGO_TARGET_DIR={Q(d)}/target timeout 5400 nice {COMMAND} > {Q(d)}/build.log 2>&1", timeout=5500)
    run(f"cp {Q(d)}/target/release/arca-lake {Q(binary)}.new && mv {Q(binary)}.new {Q(binary)}")
    facts = json.loads(run(f"python3 -I - {Q(binary)} {Q(d)}/src", stdin=FACTS).strip().splitlines()[-1])
    run(f"rm -rf -- {Q(d)}/target")
    rec = {"kind": KIND, "source_sha": sha, "command": COMMAND, "features": FEATURES, "built_on": built_on,
           "built_at": now or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "published": False,
           "note": NOTE, **facts}
    raw = (json.dumps(rec, indent=1, sort_keys=True) + "\n").encode()
    run(f"cat > {Q(record_path)}.new && mv {Q(record_path)}.new {Q(record_path)}", stdin=raw.decode())
    problems = check_record(rec, dict(cfg["binary"], sha256=rec["binary_sha256"]))
    if problems:
        raise RuntimeError(f"the record does not hold: {problems}")
    return rec, record_sha256(raw)
