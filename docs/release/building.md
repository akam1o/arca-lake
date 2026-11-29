# Building a release archive

The Linux x86_64 binary archive of a release is built by
[`deploy/release/package.sh`](../../deploy/release/package.sh) from a
clean checkout of the release commit, on a Linux x86_64 host with the
pinned toolchain (`rust-toolchain.toml`: Rust 1.99.1 exactly since 0.2.0,
which was built with it; install it first with
`rustup toolchain install 1.99.1`) and the FoundationDB 7.3 client
package (`foundationdb-clients`, for `libfdb_c` and its headers):

```sh
git checkout <release commit>
SOURCE_SHA=$(git rev-parse HEAD) deploy/release/package.sh <out-dir>
```

The script:

- refuses, before the build, when `CHANGELOG.md` has no entry for the
  version in the Cargo metadata (matched exactly), when that entry is not
  the newest one, when its date is not an ISO date (`YYYY-MM-DD`; `TBD`
  is refused) or is before the previous entry's, when an
  `## [Unreleased]` section above it has content (it would ship in the
  archive next to the release: move it into the entry or out), or when
  the entry or the text above the first heading words the release as in
  preparation (`in preparation`, `unreleased`, `not yet published`,
  `TBD`, ..., also wrapped over lines; headings in code blocks do not
  end the entry):
  [`changelog_check.py`](../../deploy/release/changelog_check.py), which
  only reads the file (the archive's `CHANGELOG.md` is the checkout's);
- refuses, before the build, anything outside the sources that would
  change the binary: `RUSTFLAGS` (and its cargo forms,
  `CARGO_TARGET_*_RUSTFLAGS`), a compiler wrapper (`RUSTC_WRAPPER`, e.g.
  sccache), `RUSTC`, `RUSTUP_TOOLCHAIN`, a rustup directory override
  (`rustup show active-toolchain` must name the checkout's
  `rust-toolchain.toml`), `CARGO_PROFILE_*`, `CARGO_INCREMENTAL` other
  than 0, C compiler settings (`CC`, `CXX`, `AR`, `CFLAGS`, `CXXFLAGS`,
  their `_<target>`, `TARGET_` and `HOST_` forms), a linker
  (`CARGO_TARGET_*_LINKER`), a cargo configuration file
  (`.cargo/config[.toml]` in the checkout or a parent directory, or in
  the cargo home), and a target directory that is not empty;
- refuses a build in which `fault-injection` or `version-bump` is
  enabled, then builds exactly
  `cargo build --release --locked -p arca-lake --features fdb --target x86_64-unknown-linux-gnu`;
- writes `THIRD-PARTY-LICENSES.txt` with
  [`third_party_licenses.py`](../../deploy/release/third_party_licenses.py):
  every crate linked into the binary (normal dependencies, no proc
  macros) with its SPDX expression and licence files, and fails if one is
  outside `deny.toml`'s allow list;
- refuses to build when `SOURCE_SHA` is not a full commit id, `HEAD` is
  not `SOURCE_SHA` or the checkout has local changes;
- remaps build paths (the cargo home as `/cargo`, the checkout as
  `/arca-lake`, the target directory as `/target`; `--remap-path-prefix`
  for Rust, `-ffile-prefix-map` in `CFLAGS` for C code built by build
  scripts; both apply the last matching prefix, so the target directory
  comes last and is `/target` whether it is inside the checkout or not)
  and refuses an archive whose binary still names a build-host
  path;
- records `BUILD-INFO.txt`: source commit, target, features, command,
  `Cargo.lock` and binary sha256, the highest glibc symbol version the
  binary needs, its dynamic libraries, the build host's OS, toolchain, C
  compiler and linker (first line of `cc --version` and `ld --version`);
- packs `arca-lake`, `LICENSE`, `NOTICE`, `THIRD-PARTY-LICENSES.txt`,
  `README.md`, `CHANGELOG.md` and `BUILD-INFO.txt` into
  `arca-lake-<version>-x86_64-unknown-linux-gnu.tar.gz` with
  [`pack.sh`](../../deploy/release/pack.sh) (sorted by name, owner and
  group 0 without names, every time the commit time, modes 0755 for the
  directory and the binary and 0644 for the rest whatever the umask, GNU
  tar format, gzip without name or time) and writes its `.sha256`. A
  copy of the sources without git history needs `SOURCE_DATE`, the
  commit time in UTC (`YYYY-MM-DDTHH:MM:SSZ`).

The checkout's path is taken resolved (`pwd -P`), as cargo and rustup
see it, so a checkout reached through a symbolic link is remapped and
checked like any other. A future CI job that builds the archive must
unset the workflow-wide `RUSTFLAGS` (`-D warnings` in `ci.yml`) and any
`CARGO_PROFILE_*` or `CARGO_INCREMENTAL` the workflow sets, or the
script refuses to build.

[`release_test.py`](../../deploy/release/release_test.py) (CI, job
"licenses, secrets, DCO, links") tests the changelog check, the script's
refusals before the build (with a fake cargo) and that two packagings of
the same files staged in different directories, orders, times, modes and
umasks give the same archive bytes.

The release profile keeps line tables (`debug = 1` in `Cargo.toml`, for
backtraces and profiling), so the binary is large (about 160 MB).
The binary depends on the host's glibc (at least the version
`BUILD-INFO.txt` names) and on `libfdb_c.so` from FoundationDB 7.3; neither
is bundled. The source archive of a release is the tag's
`git archive`.

Before publication, the archive is extracted on a host other than the
build host and `arca-lake --version` and the
[quick start](../guide/quick-start.md) are run from it.

## Release candidate: the dated changelog

The archive carries the candidate commit's `CHANGELOG.md` and `README.md`,
so their release wording is fixed when the candidate is built (0.2.0's
archive still said "TBD" and "in preparation"; the dated entry landed on
main after the tag). For each release:

1. Fix the planned release date before the candidate build. The candidate
   commit carries the `CHANGELOG.md` entry `## [X.Y.Z] - YYYY-MM-DD` with
   that date, and the changelog and the release notes in publish-ready
   wording: what the release is and contains (for example "the third
   experimental release, a pre-release"), not "in preparation", "TBD" or
   "candidate" for the release itself. `package.sh` refuses an undated or "in preparation"
   entry.
2. The date is the planned release date, not the publication state: the
   candidate does not say "published" or name the tag as made. The
   publication state (tag, release URL, published date if it differs)
   and the results that need the candidate itself (archive and binary
   digests, the reproducibility check, the validation runs, the
   download-and-compare after publication) land after the tag, in the
   readiness tracker and the release notes on main. They are not in the
   archive, and the candidate is not rebuilt to include them: a rebuild
   for its own verification records would need new verification, without
   end.
3. If the planned date moves, decide explicitly and record the decision
   in the readiness tracker: either build a new candidate with the new
   date (and run its verification again: the earlier candidate's results
   are not its evidence), or keep the candidate and its date, publish
   later, and say in the release notes that the archive's changelog names
   the planned date.

## Reproducibility: two builds

Before a candidate is tested, it is built twice, and the two archives are
compared byte for byte:

- both from clean git checkouts of the full candidate SHA (`SOURCE_SHA`
  the 40-character commit id, which the script requires;
  `BUILD-INFO.txt` reads "HEAD verified, tree clean" in both), with the
  pinned toolchain (`rust-toolchain.toml`; the same `rustc -vV` in both
  `BUILD-INFO.txt`) and `Cargo.lock` (`--locked`);
- the same target and features (`x86_64-unknown-linux-gnu`,
  `--features fdb`, no test features: the script fixes both);
- in different absolute work directories, with the same layout: the
  target directory is the default `target/` inside each checkout (no
  `CARGO_TARGET_DIR`), and the cargo home the default `~/.cargo`. Other
  layouts are remapped alike, but one layout keeps the comparison simple;
- fresh target directories: no compiled artefact is reused, and no
  compiler cache (sccache or another `RUSTC_WRAPPER`) is used (the script
  refuses both; record it in the tracker). The shared
  crate download cache (`$CARGO_HOME/registry`) may be reused: it holds
  sources, checked against `Cargo.lock`;
- preferably on different hosts, running the same OS release with the
  same C compiler and linker (`BUILD-INFO.txt` names them; tar and gzip
  come from the OS too);
- compare the two archives' sha256, and the sha256 of the binary
  extracted from each (a fresh directory each). Both pairs must be equal;
  record the digests, hosts, directories and toolchain in the readiness
  tracker as Passed.

A mismatch is investigated (for example with `diffoscope` on the two
archives or binaries) and its cause fixed in the sources or the script,
then both builds are made again; a difference is never normalised away
(stripping, rewriting or re-packing an archive after the build). A
mismatch not fixed before the candidate is judged is recorded as Failed.
