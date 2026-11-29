#!/usr/bin/env python3
"""Check that CHANGELOG.md names a release as published-ready before it is
packaged (docs/release/building.md).

    python3 -I deploy/release/changelog_check.py CHANGELOG.md VERSION

VERSION is the version being packaged (the `arca-lake` package's version
in the Cargo metadata). Refuses (exit 1) when:

- the newest release heading (`## [X.Y.Z] - DATE`, an `## [Unreleased]`
  heading above it is skipped) is not VERSION, or VERSION has no entry;
- its date is not an ISO calendar date (`YYYY-MM-DD`), e.g. `TBD`;
- the entry or the text above the first heading says the release is in
  preparation (`in preparation`, `unreleased`, `TBD`, ...).

The file is only read.
"""

import datetime
import re
import sys

HEADING = re.compile(r"^## \[(?P<version>[^\]]+)\](?: - (?P<date>.*))?\s*$")
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
PREPARATION = re.compile(
    r"\b(in preparation|unreleased|not yet (published|released)|to be (published|released|marked)"
    r"|work in progress|TBD)\b",
    re.IGNORECASE,
)


def problems(text, version):
    lines = text.splitlines()
    sections = []
    for i, line in enumerate(lines):
        m = HEADING.match(line)
        if m:
            sections.append((i, m.group("version"), (m.group("date") or "").strip()))
        elif line.startswith("## "):
            sections.append((i, None, ""))
    releases = [s for s in sections if s[1] is not None and s[1].lower() != "unreleased"]
    entry = [s for s in releases if s[1] == version]
    if not entry:
        newest = releases[0][1] if releases else "none"
        return [f"no CHANGELOG entry for {version} (newest entry: {newest})"]
    if len(entry) > 1:
        return [f"{len(entry)} CHANGELOG entries for {version}"]
    out = []
    if releases[0][1] != version:
        out.append(f"the newest CHANGELOG entry is {releases[0][1]}, not {version}")
    start, _, date = entry[0]
    if not ISO_DATE.match(date):
        out.append(f"the {version} entry is dated {date or 'nothing'!r}, not an ISO date (YYYY-MM-DD)")
    else:
        try:
            datetime.date.fromisoformat(date)
        except ValueError:
            out.append(f"the {version} entry's date {date!r} is not a calendar date")
    end = next((s[0] for s in sections if s[0] > start), len(lines))
    preamble_end = sections[0][0] if sections else len(lines)
    for where, first, last in (("the text above the first heading", 0, preamble_end),
                               (f"the {version} entry", start + 1, end)):
        for n in range(first, last):
            m = PREPARATION.search(lines[n])
            if m:
                out.append(f"{where} says {m.group(0)!r} (line {n + 1})")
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
        print(f"refusing to package {version}: date the CHANGELOG entry and word it for publication",
              file=sys.stderr)
        return 1
    print(f"{path}: the {version} entry is dated and worded for publication", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
