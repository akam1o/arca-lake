#!/usr/bin/env bash
# Build the Linux x86_64 binary archive of a release from a clean checkout
# of the release commit, on a Linux x86_64 host (docs/release/building.md).
#
#   SOURCE_SHA=<commit> deploy/release/package.sh <out-dir>
#
# The binary is built exactly as `cargo build --release --locked -p
# arca-lake --features fdb` (no fault-injection, no version-bump). Writes
# into <out-dir>:
#   arca-lake-<version>-x86_64-unknown-linux-gnu.tar.gz    the archive
#   arca-lake-<version>-x86_64-unknown-linux-gnu.tar.gz.sha256
#   BUILD-INFO.txt (also inside the archive)
# The archive holds arca-lake, LICENSE, NOTICE, THIRD-PARTY-LICENSES.txt,
# README.md, CHANGELOG.md and BUILD-INFO.txt under one directory; file
# order, owners, modes and times are fixed (times from the commit;
# deploy/release/pack.sh). Refuses before the build when CHANGELOG.md's
# entry for the version is missing, undated or worded as in preparation
# (deploy/release/changelog_check.py), and when anything outside the
# sources would change the build: a compiler wrapper (sccache, ...), extra
# compiler flags, a toolchain or profile override, a cargo configuration
# file, a target directory that is not empty.
set -euo pipefail

OUT="${1:?output directory}"
: "${SOURCE_SHA:?commit the sources are from}"
TARGET=x86_64-unknown-linux-gnu
FEATURES=fdb
# The resolved path: the one cargo and rustup see (getcwd), so that the
# remapping and the toolchain check match a checkout reached by a link.
ROOT="$(cd "$(dirname "$0")/../.." && pwd -P)"
cd "$ROOT"

[ "$(uname -s)-$(uname -m)" = Linux-x86_64 ] || { echo "build on Linux x86_64" >&2; exit 2; }
# BUILD-INFO names the commit as given: the full id, so that two builds of
# one commit name it alike.
[[ "$SOURCE_SHA" =~ ^[0-9a-f]{40}$ ]] || { echo "SOURCE_SHA is not a full commit id" >&2; exit 1; }
# The sources are the commit named, unmodified (BUILD-INFO says so). A copy
# without git history (SOURCE_DATE set) is taken as given, and recorded so.
if git rev-parse --git-dir >/dev/null 2>&1; then
  [ "$(git rev-parse HEAD)" = "$(git rev-parse "$SOURCE_SHA^{commit}")" ] ||
    { echo "HEAD is not $SOURCE_SHA" >&2; exit 1; }
  [ -z "$(git status --porcelain --untracked-files=normal)" ] ||
    { echo "the checkout has local changes" >&2; exit 1; }
  SOURCE_CHECK="HEAD verified, tree clean"
else
  SOURCE_CHECK="not verified (no git history: a copy of the sources)"
  [[ "${SOURCE_DATE:-}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(Z|\+00:00)$ ]] ||
    { echo "no git history: set SOURCE_DATE to the commit time in UTC (YYYY-MM-DDTHH:MM:SSZ)" >&2; exit 1; }
fi
VERSION="$(cargo metadata --locked --no-deps --format-version 1 |
  python3 -I -c 'import json,sys; print(next(p["version"] for p in json.load(sys.stdin)["packages"] if p["name"] == "arca-lake"))')"
NAME="arca-lake-$VERSION-$TARGET"
python3 -I deploy/release/changelog_check.py CHANGELOG.md "$VERSION"

# Nothing but the sources, Cargo.lock and rust-toolchain.toml decides the
# binary, so that a second build in another directory or on another host
# gives the same bytes.
# The names come from python: the cc crate's CC_<target> may hold a "-",
# which no shell variable can.
SET="$(python3 -I -c '
import os, re
fixed = r"RUSTFLAGS|CARGO_ENCODED_RUSTFLAGS|CARGO_BUILD_RUSTFLAGS|RUSTC|RUSTC_WRAPPER|RUSTC_WORKSPACE_WRAPPER" \
    r"|CARGO_BUILD_RUSTC|CARGO_BUILD_RUSTC_WRAPPER|CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER|CARGO_BUILD_TARGET_DIR" \
    r"|RUSTUP_TOOLCHAIN|CRATE_CC_NO_DEFAULTS|LIBRARY_PATH"
c = r"(CC|CXX|AR|CFLAGS|CXXFLAGS|ARFLAGS)([_-].*)?|(TARGET|HOST)_(CC|CXX|AR|CFLAGS|CXXFLAGS|ARFLAGS)"
cargo = r"CARGO_PROFILE_.*|CARGO_TARGET_.*_(LINKER|RUSTFLAGS)"
pat = re.compile(f"({fixed}|{c}|{cargo})")
names = [n for n in os.environ if pat.fullmatch(n) and os.environ[n] != ""]
names += [n for n in ("CARGO_INCREMENTAL",) if os.environ.get(n, "0") != "0"]
print(" ".join(sorted(names)))')"
[ -z "$SET" ] || { echo "set in the environment: $SET; unset for a release build" >&2; exit 1; }
# The toolchain is the one rust-toolchain.toml pins, not a rustup override.
ACTIVE="$(rustup show active-toolchain 2>&1)" || { echo "rustup show active-toolchain failed: $ACTIVE" >&2; exit 1; }
grep -qF "(overridden by '$ROOT/rust-toolchain.toml')" <<<"$ACTIVE" ||
  { echo "the active toolchain is not chosen by rust-toolchain.toml: $ACTIVE" >&2; exit 1; }

# The features the binary is built with: none of the test-only ones (the
# tree is read first, so that a failure of cargo tree stops the script).
TREE="$(cargo tree --locked -p arca-lake --features "$FEATURES" --target "$TARGET" -e features --prefix none)"
if grep -E 'feature "(fault-injection|version-bump)"' <<<"$TREE" >/dev/null; then
  echo "a test-only feature is enabled in the release build" >&2; exit 1
fi

# Build paths (the checkout, the cargo home, the target directory with its
# generated sources) are remapped, so that the line tables and panic
# locations name no directory of the build host: rustc's for Rust, the C
# compiler's for C code built by build scripts (ring's, through cc).
CARGO_HOME_DIR="${CARGO_HOME:-$HOME/.cargo}"
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
mkdir -p "$TARGET_DIR"
TARGET_DIR="$(cd "$TARGET_DIR" && pwd)"
[ -z "$(ls -A "$TARGET_DIR")" ] ||
  { echo "the target directory $TARGET_DIR is not empty: use a fresh one" >&2; exit 1; }
# Cargo reads configuration from .cargo/ in the checkout and every parent
# directory, and from the cargo home.
d="$ROOT"
while :; do
  for f in "$d/.cargo/config" "$d/.cargo/config.toml"; do
    [ ! -e "$f" ] || { echo "cargo configuration $f would apply to the build" >&2; exit 1; }
  done
  [ "$d" != / ] || break
  d="$(dirname "$d")"
done
for f in "$CARGO_HOME_DIR/config" "$CARGO_HOME_DIR/config.toml"; do
  [ ! -e "$f" ] || { echo "cargo configuration $f would apply to the build" >&2; exit 1; }
done
# rustc and the C compiler apply the last matching prefix: the target
# directory comes last, so that a target directory inside the checkout
# (the default) is /target as one outside it is.
REMAP="--remap-path-prefix=$CARGO_HOME_DIR=/cargo --remap-path-prefix=$ROOT=/arca-lake --remap-path-prefix=$TARGET_DIR=/target"
CREMAP="-ffile-prefix-map=$CARGO_HOME_DIR=/cargo -ffile-prefix-map=$ROOT=/arca-lake -ffile-prefix-map=$TARGET_DIR=/target"
RUSTFLAGS="$REMAP" CFLAGS="$CREMAP" \
  cargo build --release --locked -p arca-lake --features "$FEATURES" --target "$TARGET"
BIN="$TARGET_DIR/$TARGET/release/arca-lake"

mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
D="$STAGE/$NAME"
mkdir -p "$D"
install -m 0755 "$BIN" "$D/arca-lake"
install -m 0644 LICENSE NOTICE README.md CHANGELOG.md "$D/"
python3 -I deploy/release/third_party_licenses.py "$D/THIRD-PARTY-LICENSES.txt" --target "$TARGET" --features "$FEATURES"
chmod 0644 "$D/THIRD-PARTY-LICENSES.txt"

GLIBC="$(objdump -T "$D/arca-lake" | { grep -o 'GLIBC_[0-9.]*' || true; } | sort -uV | tail -1)"
# grep -c reads to the end (no early exit to break the pipe under pipefail).
HITS="$(strings "$D/arca-lake" | grep -cF -e "$ROOT" -e "$CARGO_HOME_DIR" -e "$HOME" || true)"
if [ "${HITS:-0}" -gt 0 ]; then
  echo "the binary still names a build-host path ($HITS strings)" >&2; exit 1
fi
{
  echo "arca-lake $VERSION"
  echo "source commit: $SOURCE_SHA ($SOURCE_CHECK)"
  echo "target: $TARGET"
  echo "features: $FEATURES (default features of every crate; no fault-injection, no version-bump)"
  echo "command: cargo build --release --locked -p arca-lake --features $FEATURES --target $TARGET"
  echo "build environment: no compiler wrapper, no other compiler or linker setting, no toolchain or profile override, no cargo configuration file, a fresh target directory"
  echo "C compiler: $(cc --version | sed -n 1p)"
  echo "linker: $(ld --version | sed -n 1p)"
  echo "path remapping: the cargo home as /cargo, the checkout as /arca-lake, the target directory as /target, in this order, the last match applying (RUSTFLAGS --remap-path-prefix, CFLAGS -ffile-prefix-map)"
  echo "Cargo.lock sha256: $(sha256sum Cargo.lock | cut -d' ' -f1)"
  echo "binary sha256: $(sha256sum "$D/arca-lake" | cut -d' ' -f1)"
  echo "highest glibc symbol version: ${GLIBC:-unknown}"
  echo "dynamic libraries (NEEDED):"
  objdump -p "$D/arca-lake" | awk '/NEEDED/ {print "  " $2}'
  echo "runtime dependency: FoundationDB 7.3 client library (libfdb_c.so), not included"
  echo "build host: $(. /etc/os-release && echo "$PRETTY_NAME")"
  echo "toolchain:"
  rustc -vV | sed 's/^/  /'
  cargo -V | sed 's/^/  /'
} > "$D/BUILD-INFO.txt"
chmod 0644 "$D/BUILD-INFO.txt"
cp "$D/BUILD-INFO.txt" "$OUT/BUILD-INFO.txt"

if [ "$SOURCE_CHECK" = "HEAD verified, tree clean" ]; then
  MTIME="$(git log -1 --format=%cI "$SOURCE_SHA")"
else
  MTIME="$SOURCE_DATE"
fi
deploy/release/pack.sh "$D" "$MTIME" "$OUT/$NAME.tar.gz"
(cd "$OUT" && sha256sum "$NAME.tar.gz" > "$NAME.tar.gz.sha256")
cat "$OUT/$NAME.tar.gz.sha256"
