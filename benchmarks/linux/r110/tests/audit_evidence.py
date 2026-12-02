"""Offline audit of a run's evidence against the tools' readers (test-only;
never a campaign verdict): M's measurements extracted by ``judge.judge_m``
from the real samples and ledger, as if the run were an M (a rehearsal's
flags removed from a copy of its timeline), and every metric name the
judge, ``campaign.derive_r_b`` and the driver read, found or not in the
real samples. Run from ``benchmarks/linux``:

    python3 -I r110/tests/audit_evidence.py <evidence directory>

The names come from the code (``code_keys``), so a new reader is audited
without editing this file. Every line it prints starts with ``PREFIX``; its
numbers set nothing (never a source of a plan value, never a measurement of
the campaign)."""

import json
import os
import re
import sys

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(HERE))

from r110 import campaign as c3, judge, ledger as ledger_mod  # noqa: E402

READERS = ("judge.py", "campaign.py", "driver.py")
# Read only in a campaign or a run that has them (not a gap of M's output):
# the earlier campaigns' and the S runs' families are read by the same
# modules but never sampled on an M's cluster.
# A name, with its labels when written out (``'name{kind="live"}'``); an
# f-string's ``{{...}}`` labels are left to the constants below.
NAME = re.compile(r"""(?:'(arca_[a-z0-9_]+(?:\{[^'{}]*\})?)')|(?:"(arca_[a-z0-9_]+)(?=[\\"{]))""")


def code_keys():
    """``{name: [file, ...]}``: every metric name or family the readers
    name in their source."""
    out = {}
    for f in READERS:
        with open(os.path.join(HERE, f)) as fh:
            src = fh.read()
        for m in NAME.finditer(src):
            k = m.group(1) or m.group(2)
            out.setdefault(k, []).append(f)
    for k in c3.WRITTEN_KEYS + c3.COMPACTION_KEYS + (c3.SEGMENTS_KEY,) + judge.M1_KEYS + judge.M2_KEYS:
        out.setdefault(k, []).append("(constant)")
    # arca_node_capacity_bytes{kind=...} built in f-strings: the kinds the
    # readers pass (judge: k("live"); campaign.derive_r_b: cap(n, "total", p)
    # and its loop over ("inflight", "quarantined")).
    for f in ("judge.py", "campaign.py"):
        with open(os.path.join(HERE, f)) as fh:
            src = fh.read()
        kinds = set(re.findall(r'\b(?:k|cap)\((?:n, )?"([a-z_]+)"', src))
        kinds |= {x for t in re.findall(r'for kind in \(([^)]*)\)', src) for x in re.findall(r'"([a-z_]+)"', t)}
        for kind in kinds:
            out.setdefault(f'arca_node_capacity_bytes{{kind="{kind}"}}', []).append(f)
    return out


def sampled_keys(samples):
    keys = set()
    for x in samples:
        if x.get("status") in ("ok", "partial"):
            keys.update(x.get("values", {}))
    return keys


def found(name, keys):
    """``exact`` when sampled under this very name, ``family`` when only
    labelled series of it are (``name{...}``: right for a reader of the
    family, wrong for one of the exact key), else None."""
    if name in keys:
        return "exact"
    return "family" if any(k.startswith(name + "{") for k in keys) else None


def audit(evidence_dir):
    with open(os.path.join(evidence_dir, "samples.json")) as f:
        samples = json.load(f)
    with open(os.path.join(evidence_dir, "timeline.json")) as f:
        tl = json.load(f)
    records, _torn = ledger_mod.read(os.path.join(evidence_dir, "private", "host", "run", "load", "ledger.jsonl"))
    as_m = {k: v for k, v in tl.items() if k != "rehearsal"}
    as_m.update(campaign=c3.CAMPAIGN, kind="m")
    with open(os.path.join(evidence_dir, "config.json")) as f:
        cfg = json.load(f)["config"]
    nodes = tuple(f"node{i}" for i in range(cfg["settings"]["nodes"]))
    targets = tuple(sorted({x["target"] for x in samples}))
    res = judge.judge_m(samples, records, as_m, None, cfg["judgement"], nodes, ("gateway0",), targets)
    keys = sampled_keys(samples)
    later = dict(as_m, m_points=[dict(p, ms=next_round(samples, p["ms"], nodes)) for p in as_m.get("m_points", [])])
    return res, {k: (found(k, keys), files) for k, files in sorted(code_keys().items())}, \
        derive(cfg, as_m, samples, res), derive(cfg, later, samples, res), product_rule(cfg, samples, nodes)


def product_rule(cfg, samples, nodes):
    """Every node sample against the product's rule that ``derive_r_b``
    checks at M's points (independent of the points): live bytes whole
    records of one shard's payload, and the reserved metric equal to the
    reserve plus the delete reserve of those records; and, between a
    node's consecutive samples, the segments' change equal to the bytes
    written less the sources compacted. Returns counts and the first few
    mismatches."""
    s = cfg["settings"]
    payload = cfg["judgement"]["shard_bytes_per_object"] // (s["k"] + s["m"])
    fixed = c3.node_reserve(s["allotment_bytes"], s["segment_max_bytes"])
    cap = lambda kind: f'arca_node_capacity_bytes{{kind="{kind}"}}'  # noqa: E731
    out = {"samples": 0, "reserved_exact": 0, "segments_pairs": 0, "segments_exact": 0, "mismatches": []}
    for n in nodes:
        prev = None
        for x in samples:
            if x.get("target") != n or x.get("status") not in ("ok", "partial"):
                continue
            v = {k: y["value"] for k, y in x["values"].items()}
            need = [cap("live"), cap("reserved"), c3.SEGMENTS_KEY] + list(c3.WRITTEN_KEYS) + list(c3.COMPACTION_KEYS)
            if any(k not in v for k in need):
                continue
            out["samples"] += 1
            rec, rest = divmod(int(v[cap("live")]), payload)
            want = fixed + (rec + c3.DELETE_SLACK_RECORDS) * c3.TOMBSTONE_BYTES
            if rest == 0 and int(v[cap("reserved")]) == want:
                out["reserved_exact"] += 1
            elif len(out["mismatches"]) < 5:
                out["mismatches"].append(f"{n} at {x['ended_wall_ms']}: live {v[cap('live')]}, reserved "
                                         f"{v[cap('reserved')]}, the rule's {want}")
            if prev is not None:
                out["segments_pairs"] += 1
                dw = sum(v[k] - prev[k] for k in c3.WRITTEN_KEYS)
                dc = v[c3.COMPACTION_KEYS[1]] - prev[c3.COMPACTION_KEYS[1]] + v[c3.COMPACTION_KEYS[2]] \
                    - prev[c3.COMPACTION_KEYS[2]]
                if v[c3.SEGMENTS_KEY] - prev[c3.SEGMENTS_KEY] == dw - dc:
                    out["segments_exact"] += 1
                elif len(out["mismatches"]) < 5:
                    out["mismatches"].append(f"{n} at {x['ended_wall_ms']}: segments changed by "
                                             f"{v[c3.SEGMENTS_KEY] - prev[c3.SEGMENTS_KEY]}, written less compacted "
                                             f"{dw - dc}")
            prev = v
    return out


def next_round(samples, t, nodes):
    """The end of the first round after ``t`` in which every node and the
    controller were read in a sample started after ``t``: where a point
    waiting for a sample taken after its writes (``_sampled_after``) puts
    its time (no write happens between, the cluster being quiet)."""
    ends = []
    for n in list(nodes) + ["controller"]:
        e = [x["ended_wall_ms"] for x in samples if x.get("target") == n and x.get("status") in ("ok", "partial")
             and x.get("started_wall_ms", x["ended_wall_ms"]) > t]
        if not e:
            return t
        ends.append(min(e))
    return max(ends)


def derive(cfg, tl, samples, res):
    """``campaign.derive_r_b`` on this evidence as if it were a Complete
    M's (audit only: the run ID and outcome replaced in copies; the band
    and ceilings left out, a rehearsal's counts being far from M's): every
    check of the derivation (records whole, the reserved metric equal to
    the product's rule, the segments' change adding up, linearity) on real
    samples. Returns its output or the reason it refused."""
    cfg = dict(cfg, run_id="r110-c3-m1-20000101T000000Z", campaign=c3.CAMPAIGN)
    real = c3.s_values
    c3.s_values = lambda r_b: {"not computed": "audit"}
    try:
        return c3.derive_r_b(cfg, tl, samples, dict(res, outcome=c3.COMPLETE, kind="m"))
    except ValueError as e:
        return {"refused": str(e)}
    finally:
        c3.s_values = real


PREFIX = "AUDIT ONLY - NOT A VERDICT, NOT AN M: "


def main(argv):
    lines = report(argv[1])
    print("\n".join(PREFIX + line for line in lines))
    return 0


def report(evidence_dir):
    """The audit's lines (each printed with ``PREFIX``; no outcome is ever
    printed bare)."""
    out = []
    print = out.append  # noqa: A001 - every line is collected, then prefixed
    res, keys, rb, rb_later, rule = audit(evidence_dir)
    print(f"would-be judgement of M's measurements on this evidence: {res['outcome']}")
    for name, m in sorted(res["measurements"].items()):
        print(f"  {name}: {'measured' if m['measured'] else 'MISSING ' + '; '.join(m['missing'][:3])}")
    print(f"  missing: {res['missing']}")
    print("metric names read by the tools -> found in the real samples:")
    for k, (ok, files) in keys.items():
        print(f"  {ok or 'NOT FOUND':9} {k}  ({', '.join(sorted(set(files)))})")
    print(f"the product's rule on every node sample: {json.dumps(rule)}")
    for title, r in (("at the points the run recorded", rb),
                     ("at each point's next sampling round (where _sampled_after puts it)", rb_later)):
        print(f"would-be derive_r_b on this evidence, {title} (band and ceilings not applied):")
        print("  " + json.dumps({k: r.get(k) for k in ("refused", "node", "r_b", "c_r", "c_r_bytes", "headroom_0",
                                                        "needed", "records", "headroom", "compaction_freed",
                                                        "linearity", "busiest") if k in r}))
    return out


if __name__ == "__main__":
    sys.exit(main(sys.argv))
