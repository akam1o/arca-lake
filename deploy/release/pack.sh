#!/usr/bin/env bash
# Pack a staged release directory into a .tar.gz whose bytes depend only on
# the directory's name, its files' names, contents and executable bits, and
# MTIME (docs/release/building.md):
#
#   deploy/release/pack.sh <dir> <mtime, ISO 8601> <out.tar.gz>
#
# Members sorted by name, owner and group 0 without names, every time
# MTIME, modes 0755 (the directory, executables) or 0644 (whatever the
# umask or the staging left), GNU format; gzip without name or time. Needs
# GNU tar and GNU date.
set -euo pipefail

SRC="${1:?directory to pack}"
MTIME="${2:?time of every member (ISO 8601)}"
OUT="${3:?output .tar.gz}"
SRC="$(cd "$SRC" && pwd)"
tar --version 2>/dev/null | grep -q 'GNU tar' || { echo "pack.sh needs GNU tar" >&2; exit 2; }
# Regular files directly under the directory only: links, devices and
# subdirectories would bring their own metadata.
if [ -n "$(find "$SRC" -mindepth 1 ! -type f -print -quit)" ]; then
  echo "pack.sh: $SRC holds something other than regular files" >&2; exit 1
fi
EPOCH="$(date -d "$MTIME" +%s)"
LC_ALL=C tar --sort=name --mtime="@$EPOCH" --owner=0 --group=0 --numeric-owner \
  --mode=u=rwX,go=rX --format=gnu -C "$(dirname "$SRC")" -cf - "$(basename "$SRC")" |
  gzip -n -9 > "$OUT"
