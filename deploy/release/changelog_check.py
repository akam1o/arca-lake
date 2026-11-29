#!/usr/bin/env python3
"""Check that CHANGELOG.md names a release as published-ready before it is
packaged (docs/release/building.md).

    python3 -I deploy/release/changelog_check.py CHANGELOG.md VERSION

VERSION is the version being packaged (the `arca-lake` package's version
in the Cargo metadata). Refuses (exit 1) when:

- the newest release heading (`## [X.Y.Z] - DATE`) is not VERSION, or
  VERSION has no entry;
- its date is not an ISO calendar date (`YYYY-MM-DD`), e.g. `TBD`, or is
  earlier than the previous entry's date;
- an `## [Unreleased]` section above it has content (it would be in the
  archive next to the release, but describes changes the release may not
  contain: move them into the entry or out before packaging);
- the entry or the text above the first heading says the release is in
  preparation (`in preparation`, `unreleased`, `TBD`, ...), also when
  the words are wrapped over lines.

Headings inside fenced code blocks are text, not sections.
The file is only read.
"""

import datetime
import re
import sys

HEADING = re.compile(r"^## \[(?P<version>[^\]]+)\](?: - (?P<date>.*))?\s*$")
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})")
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
PREPARATION = re.compile(
    r"\b(in preparation|unreleased|not yet (published|released)|to be (published|released|marked)"
    r"|work in progress|TBD)\b",
    re.IGNORECASE,
)


def _sections(lines):
    """(line, version or None, date) of every `## ` heading outside fenced
    code blocks; version None for a heading that is not `## [...]`."""
    out, fence = [], None
    for i, line in enumerate(lines):
        m = FENCE.match(line)
        if m:
            mark = m.group(1)
            if fence is None:
                fence = mark
            elif mark[0] == fence[0] and len(mark) >= len(fence) and not line.strip()[len(mark):].strip():
                fence = None
            continue
        if fence is not None:
            continue
        m = HEADING.match(line)
        if m:
            out.append((i, m.group("version"), (m.group("date") or "").strip()))
        elif line.startswith("## "):
            out.append((i, None, ""))
    return out


def _date(text):
    if not ISO_DATE.match(text):
        return None
    try:
        return datetime.date.fromisoformat(text)
    except ValueError:
        return None


def problems(text, version):
    lines = text.splitlines()
    sections = _sections(lines)

    def body(k):
        """The lines of section k, its heading excluded."""
        end = sections[k + 1][0] if k + 1 < len(sections) else len(lines)
        return lines[sections[k][0] + 1:end]

    releases = [k for k, s in enumerate(sections) if s[1] is not None and s[1].lower() != "unreleased"]
    entry = [k for k in releases if sections[k][1] == version]
    if not entry:
        newest = sections[releases[0]][1] if releases else "none"
        return [f"no CHANGELOG entry for {version} (newest entry: {newest})"]
    if len(entry) > 1:
        return [f"{len(entry)} CHANGELOG entries for {version}"]
    out = []
    k = entry[0]
    if releases[0] != k:
        out.append(f"the newest CHANGELOG entry is {sections[releases[0]][1]}, not {version}")
    date = sections[k][2]
    day = _date(date)
    if day is None:
        out.append(f"the {version} entry is dated {date or 'nothing'!r}, not an ISO date (YYYY-MM-DD)")
    else:
        older = [r for r in releases if r > k]
        if older:
            prev = sections[older[0]]
            prev_day = _date(prev[2])
            if prev_day is not None and day < prev_day:
                out.append(f"the {version} entry's date {date} is before the {prev[1]} entry's {prev[2]}")
    for j, s in enumerate(sections[:k]):
        if s[1] is not None and s[1].lower() == "unreleased" and any(line.strip() for line in body(j)):
            out.append(f"the [Unreleased] section above the {version} entry has content (line {s[0] + 1})")
    preamble = lines[:sections[0][0]] if sections else lines
    for where, part in (("the text above the first heading", preamble), (f"the {version} entry", body(k))):
        for m in PREPARATION.finditer(" ".join(" ".join(part).split())):
            out.append(f"{where} says {m.group(0)!r}")
    return out


def main(argv):
    if len(argv) != 3:
        print("usage: changelog_check.py CHANGELOG.md VERSION", file=sys.stderr)
        return 2
    path, version = argv[1], argv[2]
    with open(path, encoding="utf-8") as f:
        text = f.read()
    found = problems(text, version)
    for p in found:
        print(f"{path}: {p}", file=sys.stderr)
    if found:
        print(f"refusing to package {version}: see the release candidate steps in docs/release/building.md",
              file=sys.stderr)
        return 1
    print(f"{path}: the {version} entry is dated and worded for publication", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
