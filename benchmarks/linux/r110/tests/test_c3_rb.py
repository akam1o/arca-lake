"""R_b from M (r110-next-plan.md §4.2, §6.1, §15 "R_b derivation fixed"):
the busiest node's headroom (available less the metric's reserved) at M's
points, c_r from the empty and 2 x 10^4 points, the 10^4 point within 5 %
of that line, R_b the records held when a write is first refused, then the
band and ceilings. The fixtures follow the product's admission at H
(capacity.rs, service.rs), whose constants are read back from its source
here. Nothing here connects to a host."""

import contextlib
import fractions
import io
import json
import os
import re
import tempfile
import unittest

from r110 import campaign as c3, driver, evidence
from r110.tests import test_c3 as t3

GIB, MIB, KIB = 1 << 30, 1 << 20, 1 << 10
SEG = 64 * MIB
PAYLOAD = 512
MS = {"0": 1_000_000, "1": 2_000_000, "2": 3_000_000}
LIVE = {"0": 0, "1": 10_000, "2": 20_000}
NODES = ("node0", "node1", "node2", "node3")
ROOT = os.path.join(os.path.dirname(__file__), "..", "..", "..", "..")


class Node:
    """One storage node as the product admits client writes at H: the
    allotment caps the store's files (service.rs:385-387); a write of a
    ``payload``-byte shard needs payload + tombstone + 8 KiB and is refused
    when it would leave less than the reserve and the delete reserve
    (capacity.rs:223-228); every record takes one ``record_bytes`` slot in
    the active segment, which rolls over (a new 4 KiB header) once it
    reaches ``seg_max`` (store.rs:956-962; ``None``: never). A compaction
    writes the source's live records and a header to a new segment, rolls
    the active one over, removes the source (store.rs:1975-2045) and
    counts reclaimed = source - payload copied (compactor.rs:153-159)."""

    def __init__(self, allot=GIB, side=0, record_bytes=4096, fs_free=28 * GIB, seg_max=None):
        self.allot, self.side, self.record_bytes, self.fs_free = allot, side, record_bytes, fs_free
        self.seg_max = seg_max
        self.segs = {0: {"file": 4096, "live": 0, "dead": 0}}
        self.active = 0
        self.records = 0
        self.reserve = min(max(2 * SEG + 64 * MIB, allot // 50), allot // 4)
        self.written = {"data_records": 0, "tombstone": 0, "rollover": 0, "compaction": 0}
        self.reclaimed = self.copied = self.compactions = 0

    def segments(self):
        return sum(x["file"] for x in self.segs.values())

    def available(self):
        return min(self.fs_free, max(self.allot - (self.segments() + self.side), 0))

    def reserved(self):
        return self.reserve + (self.records + 1024) * 4096

    def rollover(self):
        self.active = max(self.segs) + 1
        self.segs[self.active] = {"file": 4096, "live": 0, "dead": 0}
        self.written["rollover"] += 4096

    def append(self, kind, nbytes):
        if self.seg_max is not None and self.segs[self.active]["file"] >= self.seg_max:
            self.rollover()
        self.segs[self.active]["file"] += nbytes
        self.written[kind] += nbytes

    def write(self, payload=PAYLOAD):
        needed = payload + 4096 + (8 << 10)
        available, floor = self.available(), self.reserved()
        if max(available - needed, 0) < floor or available < needed:
            return False
        self.append("data_records", self.record_bytes)
        self.segs[self.active]["live"] += 1
        self.records += 1
        return True

    def reclaim(self, n):
        """``n`` retired records reclaimed (the oldest): no longer in the
        index, a tombstone written for each."""
        for x in sorted(self.segs):
            k = min(n, self.segs[x]["live"])
            self.segs[x]["live"] -= k
            self.segs[x]["dead"] += k
            n -= k
            self.records -= k
        assert n == 0

    def tombstones(self, n):
        for _ in range(n):
            self.append("tombstone", 4096)

    def compact(self):
        """The oldest sealed segment holding dead records (its tombstones'
        records are in it: none kept)."""
        sid = min(x for x in self.segs if x != self.active and self.segs[x]["dead"])
        src = self.segs.pop(sid)
        out = 4096 + src["live"] * self.record_bytes
        self.written["compaction"] += out
        self.copied += src["live"] * PAYLOAD
        self.reclaimed += src["file"] - src["live"] * PAYLOAD
        self.compactions += 1
        new = max(self.segs) + 1
        self.segs[new] = {"file": out, "live": src["live"], "dead": 0}
        self.rollover()
        return src["file"] - out

    def metrics(self):
        k = lambda kind: f'arca_node_capacity_bytes{{kind="{kind}"}}'  # noqa: E731
        m = {k("total"): self.allot, k("available"): self.available(), k("reserved"): self.reserved(),
             k("live"): self.records * PAYLOAD, k("inflight"): 0, k("quarantined"): 0,
             "arca_node_reclaim_pending_records": 0, "arca_node_compactions_total": self.compactions,
             'arca_node_device_usage_bytes{kind="segments"}': self.segments(),
             "arca_node_compaction_reclaimed_bytes_total": self.reclaimed,
             "arca_node_compaction_copied_bytes_total": self.copied}
        m.update({f'arca_node_written_bytes_total{{kind="{x}"}}': v for x, v in self.written.items()})
        return {key: {"value": v} for key, v in m.items()}


def share(n, objects):
    """Two 2+1 groups over four nodes (run 3's layout): node0 and node1 hold
    a record of every object, node2 and node3 one of half of them."""
    return objects if n in ("node0", "node1") else objects // 2


def evidence_for(smoke=300, side=0, record_bytes=None, skip=(), live=None, extra=None, objects=None, edit=None,
                 allot=GIB, seg_max=None, deleted=0, compact_before=None):
    """M's timeline, samples and result from four simulated nodes: ``smoke``
    objects left before point 0 and ``deleted`` more written, deleted and
    reclaimed, then the fills; a compaction on each node holding dead
    records just before point ``compact_before``; ``extra[(node, point)]``
    bytes taken from that node's available, ``edit(node, point, metrics)``
    changes a point's sample, ``skip`` leaves a point's samples out. Each
    point has two samples per node, 15 s apart."""
    nodes = {n: Node(allot=allot, side=side, record_bytes=(record_bytes or {}).get(n, 4096), seg_max=seg_max)
             for n in NODES}
    for n, node in nodes.items():
        for _ in range(share(n, smoke) + share(n, deleted)):
            assert node.write()
        node.reclaim(share(n, deleted))
        node.tombstones(share(n, deleted))
    objects = dict(LIVE, **(objects or {}))
    tl = {"m_points": [{"label": p, "ms": MS[p], "live": (live or LIVE)[p]} for p in ("0", "1", "2")]}
    samples = []
    for p in ("0", "1", "2"):
        for n, node in nodes.items():
            while node.records < share(n, smoke) + share(n, objects[p]):
                assert node.write()
            if compact_before == p and any(x != node.active and node.segs[x]["dead"] for x in node.segs):
                node.compact()
            if (n, p) in skip:
                continue
            m = node.metrics()
            m['arca_node_capacity_bytes{kind="available"}']["value"] -= (extra or {}).get((n, p), 0)
            samples.append({"target": n, "status": "ok", "ended_wall_ms": MS[p] - 15_500,
                            "values": json.loads(json.dumps(m))})
            if edit:
                edit(n, p, m)
            samples.append({"target": n, "status": "ok", "ended_wall_ms": MS[p] - 500, "values": m})
        samples.append({"target": "controller", "status": "ok", "ended_wall_ms": MS[p] - 500,
                        "values": {"arca_controller_gc_backlog": {"value": 0}}})
    return tl, samples, {"outcome": c3.COMPLETE, "kind": "m"}, nodes


def refused_at(node):
    """Writes until the first refusal: the records the node then holds."""
    while node.write():
        pass
    return node.records


class Derivation(unittest.TestCase):
    def setUp(self):
        self.cfg = driver.validate(t3.m_cfg())

    def derive(self, **kw):
        return c3.derive_r_b(self.cfg, *evidence_for(**kw)[:3])

    def test_the_value_is_the_products_first_refusal(self):
        tl, samples, res, nodes = evidence_for()
        r = c3.derive_r_b(self.cfg, tl, samples, res)
        # 1 GiB less the 192 MiB reserve, the 4 MiB slack, the first
        # header and 12,800 bytes needed, at 8 KiB per record (4 KiB on the
        # device, 4 KiB of delete reserve): about 1.06 x 10^5, as §4.2.
        self.assertEqual((r["needed"], r["reserve_fixed"], r["c_r"]), (12_800, 192 * MIB, "8192/1"))
        self.assertEqual(r["r_b"], (GIB - 196 * MIB - 4096 - 12_800) // 8192 + 1)
        self.assertEqual(r["r_b"], 105_982)
        self.assertEqual(r["r_b"], refused_at(nodes["node0"]))
        self.assertEqual(r["busiest"], ["node0", "node1"])
        self.assertEqual(r["records"], [300, 10_300, 20_300])
        self.assertEqual(r["s_values"], c3.s_values(105_982))
        # Run 3's model (used = total - available) would have said 2.6 x 10^5.
        used0 = GIB - r["nodes"]["node0"]["0"]["available"]
        used2 = GIB - r["nodes"]["node0"]["2"]["available"]
        wrong = (GIB - used0) * 20_000 // (used2 - used0)
        self.assertEqual(wrong // 1000, 261)
        self.assertGreater(wrong, 2 * r["r_b"])

    def test_the_last_record_admitted_at_a_boundary(self):
        # A side file that makes h0 - needed an exact multiple of c_r, and
        # one byte more: the product admits the write at exactly ``needed``.
        tl, samples, res, nodes = evidence_for(smoke=0)
        h0 = c3.derive_r_b(self.cfg, tl, samples, res)["headroom_0"]
        side = (h0 - 12_800) % 8192
        for extra_side, more in ((side, 0), (side + 1, -1), (side - 1, 0)):
            tl, samples, res, nodes = evidence_for(smoke=0, side=extra_side)
            r = c3.derive_r_b(self.cfg, tl, samples, res)
            self.assertEqual(r["r_b"], refused_at(nodes["node0"]), extra_side)
            self.assertEqual((r["headroom_0"] - 12_800) % 8192, (side - extra_side) % 8192)
            if more:
                self.assertEqual(r["r_b"], (h0 - 12_800) // 8192, "one byte less headroom: one record fewer")
        # The derivation rounds down: x + 8191/8192 is x.
        q = fractions.Fraction(8191 + 8192 * 7, 8192)
        self.assertEqual(q.numerator // q.denominator, 7)
        self.assertTrue(c3.admitted(12_800, PAYLOAD))
        self.assertFalse(c3.admitted(12_799, PAYLOAD))

    def test_the_busiest_node_and_its_own_cost(self):
        # node2 costs less per record (it would give a larger R_b): never it.
        r = self.derive(record_bytes={"node2": 512, "node3": 512})
        self.assertEqual((r["node"], r["r_b"]), ("node0", 105_982))
        # A tie at the 2 x 10^4 point: the smaller R_b.
        tl, samples, res, nodes = evidence_for(record_bytes={"node1": 4608})
        r = c3.derive_r_b(self.cfg, tl, samples, res)
        self.assertEqual(r["node"], "node1")
        self.assertEqual(r["r_b"], refused_at(nodes["node1"]))
        self.assertLess(r["r_b"], 105_982)

    def test_linearity_within_5_pct_of_the_fall(self):
        fall = 8192 * 10_000
        for off in (fall * 4 // 100, fall // 20, -(fall // 20)):
            self.derive(extra={("node0", "1"): off, ("node1", "1"): off})
        for off in (fall * 6 // 100, -(fall * 6 // 100)):
            with self.assertRaisesRegex(c3.Underived, "off the line"):
                self.derive(extra={("node0", "1"): off, ("node1", "1"): off})

    def test_a_missing_or_inconsistent_input_is_never_derived(self):
        def setv(key, v, node="node0", point="1"):
            def edit(n, p, m):
                if (n, p) == (node, point):
                    m[key]["value"] = v
            return edit
        cap = lambda kind: f'arca_node_capacity_bytes{{kind="{kind}"}}'  # noqa: E731
        for kw, text in (({"skip": {("node0", "1")}}, "not sampled"), ({"skip": {("node3", "0")}}, "not sampled"),
                         ({"live": {"0": 0, "1": 10_000, "2": 19_999}}, "ledger"),
                         ({"objects": {"2": 20_001}}, "ledger"),
                         ({"edit": setv(cap("total"), GIB - 1)}, "allotment"),
                         ({"edit": setv(cap("reserved"), 1)}, "not the product's"),
                         ({"edit": setv(cap("inflight"), 12_800)}, "inflight"),
                         ({"edit": setv(cap("quarantined"), 4096, "node2", "0")}, "quarantined"),
                         ({"edit": setv("arca_node_reclaim_pending_records", 1, "node3", "0")}, "awaiting reclaim"),
                         ({"edit": setv("arca_node_compaction_copied_bytes_total", 512, "node0", "2")}, "under way"),
                         ({"edit": setv('arca_node_written_bytes_total{kind="compaction"}', 1, "node3", "0")},
                          "under way"),
                         ({"edit": setv(cap("live"), 513, "node0", "0")}, "whole records")):
            with self.assertRaisesRegex(c3.Underived, text, msg=text):
                self.derive(**kw)
        tl, samples, res, _ = evidence_for()
        tl["m_points"] = tl["m_points"][:2]
        with self.assertRaisesRegex(c3.Underived, "points"):
            c3.derive_r_b(self.cfg, tl, samples, res)
        # A sample older than one interval at a point: not that point's.
        tl, samples, res, _ = evidence_for()
        for x in samples:
            if x["target"] == "node0" and x["ended_wall_ms"] == MS["2"] - 500:
                x["ended_wall_ms"] = MS["2"] - 16_000
        with self.assertRaisesRegex(c3.Underived, "not sampled"):
            c3.derive_r_b(self.cfg, tl, samples, res)
        # The controller's GC backlog at a point.
        tl, samples, res, _ = evidence_for()
        samples[-1]["values"]["arca_controller_gc_backlog"]["value"] = 3
        with self.assertRaisesRegex(c3.Underived, "GC backlog"):
            c3.derive_r_b(self.cfg, tl, samples, res)
        # At H's cap (L-T10: at least 200,000, never empty).
        samples[-1]["values"]["arca_controller_gc_backlog"]["value"] = 200_000
        with self.assertRaisesRegex(c3.Underived, "GC backlog"):
            c3.derive_r_b(self.cfg, tl, samples, res)

    def test_the_smokes_objects_before_point_0(self):
        # Records left before point 0 count on the node (the reserve holds
        # them) but not in the ledger's objects: only the increases compare.
        a, b = self.derive(smoke=0), self.derive(smoke=1000)
        self.assertEqual((a["records_0"], b["records_0"]), (0, 1000))
        self.assertEqual(a["r_b"], b["r_b"])

    def test_only_from_a_complete_m(self):
        tl, samples, _, _ = evidence_for()
        for res in ({"outcome": c3.INCOMPLETE, "kind": "m"}, {"outcome": "Passed"}, None,
                    {"outcome": c3.COMPLETE, "kind": "s"}):
            with self.assertRaisesRegex(c3.Underived, "Complete M"):
                c3.derive_r_b(self.cfg, tl, samples, res)

    def test_the_band_and_the_ceilings_refuse_never_clamp(self):
        # 512 bytes on the device per record: 4.6 KiB per record, far above the band.
        with self.assertRaisesRegex(ValueError, "outside"):
            self.derive(record_bytes={"node0": 512, "node1": 512})
        # 8 KiB on the device: 12 KiB per record, about 70,000, below it.
        with self.assertRaisesRegex(ValueError, "outside"):
            self.derive(record_bytes={"node0": 8192, "node1": 8192})
        # In the band, L1 above its ceiling (R_b about 113,400): refused.
        with self.assertRaisesRegex(ValueError, "ceiling"):
            self.derive(record_bytes={"node0": 3560, "node1": 3560})


class Compaction(unittest.TestCase):
    """A compaction between M's points (the busiest node's first segment,
    holding the smoke's reclaimed records and their tombstones, sealed
    between 10^4 and 2 x 10^4): what it freed is added back exactly."""

    def setUp(self):
        self.cfg = driver.validate(t3.m_cfg())

    def test_what_it_freed_is_added_back_exactly(self):
        tl, samples, res, nodes = evidence_for(seg_max=SEG, deleted=100, compact_before="2")
        self.assertEqual(nodes["node0"].compactions, 1)
        r = c3.derive_r_b(self.cfg, tl, samples, res)
        twin = c3.derive_r_b(self.cfg, *evidence_for(seg_max=SEG, deleted=100)[:3])
        # The headroom as if nothing had been compacted, less the rollover the
        # compaction made (a header that stays: a real cost).
        self.assertEqual(r["headroom"], [twin["headroom"][0], twin["headroom"][1], twin["headroom"][2] - 4096])
        n0 = r["nodes"]["node0"]
        freed = n0["2"]["compaction_freed"]
        # 100 dead data records and 100 tombstones (4 KiB each) and the
        # source's header: what the source held beyond its live records.
        self.assertEqual(freed, 200 * 4096)
        self.assertEqual(r["compaction_freed"], [0, 0, freed])
        # The reclaimed counter alone is not it (it is the source less the
        # payload copied, not less the output's padded records).
        d = [b - a for a, b in zip(n0["0"]["compacted"], n0["2"]["compacted"])]
        self.assertNotEqual(d[1], freed)
        self.assertEqual(d[1] + d[2] - d[0], freed)
        # Not added back: a smaller c_r and a larger R_b (the unsafe side).
        h0, h2 = n0["0"]["headroom"], n0["2"]["headroom"]
        raw = fractions.Fraction(h0 - h2, r["records"][2] - r["records"][0])
        q = fractions.Fraction(h0 - 12_800) / raw
        self.assertGreater(r["records"][0] + q.numerator // q.denominator + 1, r["r_b"] + 500)
        self.assertLessEqual(twin["r_b"] - r["r_b"], 5)

    def test_with_rollovers_and_a_compaction_close_to_the_first_refusal(self):
        tl, samples, res, nodes = evidence_for(seg_max=SEG, deleted=100, compact_before="2")
        r = c3.derive_r_b(self.cfg, tl, samples, res)
        # What the compaction freed is not credited (the derivation stays at
        # the empty point's dead bytes): R_b below the first refusal by
        # about those bytes' records, never above it.
        gap = refused_at(nodes["node0"]) - r["r_b"]
        self.assertGreaterEqual(gap, 0)
        self.assertLessEqual(gap, r["compaction_freed"][2] // 8192 + 5)
        # Without a compaction, the later rollovers' headers (one per
        # 64 MiB) are a few records' worth: within 5 records of 10^5.
        for kw in ({"seg_max": SEG}, {"seg_max": SEG, "deleted": 100}):
            tl, samples, res, nodes = evidence_for(**kw)
            r = c3.derive_r_b(self.cfg, tl, samples, res)
            self.assertLessEqual(abs(r["r_b"] - refused_at(nodes["node0"])), 5, kw)

    def test_an_inconsistent_compaction_is_never_derived(self):
        def setv(key, v, node="node0", point="2"):
            def edit(n, p, m):
                if (n, p) == (node, point):
                    m[key]["value"] = v
            return edit
        seg = 'arca_node_device_usage_bytes{kind="segments"}'
        tl, samples, res, nodes = evidence_for(seg_max=SEG, deleted=100, compact_before="2")
        at2 = [x for x in samples if x["target"] == "node0" and x["ended_wall_ms"] == MS["2"] - 500][0]["values"]
        for edit, text in ((setv(seg, at2[seg]["value"] + 4096), "segments changed"),
                           (setv('arca_node_written_bytes_total{kind="data_records"}', 0), "went back")):
            with self.assertRaisesRegex(c3.Underived, text):
                c3.derive_r_b(self.cfg, *evidence_for(seg_max=SEG, deleted=100, compact_before="2", edit=edit)[:3])
        # A compaction between the two samples of a point: under way.
        for key in c3.COMPACTION_KEYS:
            with self.assertRaisesRegex(c3.Underived, "under way"):
                c3.derive_r_b(self.cfg, *evidence_for(edit=setv(key, 1))[:3])
        # Only one sample at a point: not known to be settled.
        tl, samples, res, _ = evidence_for()
        samples = [x for x in samples if not (x["target"] == "node1" and x["ended_wall_ms"] == MS["1"] - 15_500)]
        with self.assertRaisesRegex(c3.Underived, "under way"):
            c3.derive_r_b(self.cfg, tl, samples, res)


class ProductConstants(unittest.TestCase):
    """The admission the derivation follows, read from the product's
    source: a change there fails here until the derivation follows it."""

    def src(self, path):
        p = os.path.join(ROOT, path)
        if not os.path.exists(p):
            self.skipTest(f"{path} not in this checkout")
        with open(p, encoding="utf-8") as f:
            return f.read()

    def test_capacity_rs(self):
        s = self.src("crates/storage-node/src/capacity.rs")
        self.assertEqual(c3.RECORD_OVERHEAD, 8 << 10)
        self.assertIn("pub const RECORD_OVERHEAD: u64 = 8 << 10;", s)
        self.assertIn(f"pub const DELETE_SLACK_RECORDS: u64 = {c3.DELETE_SLACK_RECORDS};", s)
        self.assertRegex(s, r"records\s*\.saturating_add\(DELETE_SLACK_RECORDS\)\s*\.saturating_mul\(tombstone_bytes\)")
        self.assertRegex(s, r"let reserved = \(segment_max\.saturating_mul\(2\) \+ \(64 << 20\)\)\s*"
                            r"\.max\(total / 50\)\s*\.min\(total / 4\);")
        self.assertIn("let needed = payload.saturating_add(RECORD_OVERHEAD);", s)
        self.assertIn("let floor = self.reserve.floor(class).saturating_add(delete_reserve);", s)
        self.assertIn("if available.saturating_sub(needed) < floor || available < needed {", s)
        self.assertEqual(c3.node_reserve(GIB, SEG), 192 * MIB)
        # Its other branches: a quarter of a small device, 2 % of a large one.
        self.assertEqual(c3.node_reserve(512 * MIB, SEG), 128 * MIB)
        self.assertEqual(c3.node_reserve(100 * GIB, SEG), 2 * GIB)

    def test_service_rs(self):
        s = self.src("crates/storage-node/src/service.rs")
        self.assertIn("Some(cap) => (free.min(cap.saturating_sub(used)), total.min(cap)),", s)
        self.assertIn("let used = segment_bytes.saturating_add(self.side_bytes.load(Ordering::Relaxed));", s)
        self.assertIn("available_bytes: space.map_or(0, |s| s.0),", s)
        self.assertIn("reserved_bytes: reserve.reserved.saturating_add(delete),", s)
        self.assertIn("crate::capacity::delete_reserve(s.live + s.quarantined, self.store.tombstone_bytes())", s)
        self.assertRegex(s, r"\.payload_len\s*\.saturating_add\(self\.store\.tombstone_bytes\(\)\),")
        self.assertIn("crate::capacity::Reserve::default_for(total, cfg.store.segment_max_bytes)", s)

    def test_compaction_counters(self):
        c = self.src("crates/storage-node/src/compactor.rs")
        st = self.src("crates/storage/src/store.rs")
        main = self.src("crates/cli/src/main.rs")
        self.assertRegex(c, r"stats\.reclaimed_bytes\.fetch_add\(\s*s\.file_bytes\.saturating_sub\(r\.copied_bytes\),")
        self.assertRegex(c, r"stats\s*\.copied_bytes\s*\.fetch_add\(r\.copied_bytes,")
        self.assertIn("report.copied_bytes += u64::from(p.payload_len);", st)
        self.assertRegex(st, r"self\.written\s*\.compaction\s*\.fetch_add\(o\.end\(\),")
        self.assertRegex(st, r"self\.written\s*\.compaction\s*\.fetch_add\(out\.end\(\) - before,")
        self.assertRegex(st, r"kind\.fetch_add\(end - before,")
        self.assertRegex(st, r"self\.written\s*\.rollover\s*\.fetch_add\(new\.end\(\),")
        for k in ("data_records", "tombstone", "rollover", "compaction"):
            self.assertIn(f'("{k}", b.written.', main)
        self.assertIn('("segments", b.segment_bytes),', main)
        self.assertIn('"arca_node_compaction_copied_bytes_total",', main)
        self.assertIn('"arca_node_compaction_reclaimed_bytes_total",', main)
        remote = self.src("benchmarks/linux/r110/remote.py")
        for fam in ("arca_node_written_bytes_total", "arca_node_compaction_copied_bytes_total",
                    "arca_node_compaction_reclaimed_bytes_total", "arca_node_device_usage_bytes"):
            self.assertIn(f'"{fam}"', remote)

    def test_tombstone_bytes(self):
        store = self.src("crates/storage/src/store.rs")
        fmt = self.src("crates/storage/src/format.rs")
        self.assertIn("record_alignment: 4096,", store)
        self.assertIn("crate::format::RECORD_FIXED_LEN as u64 + 4,", store)
        n = int(re.search(r"pub const RECORD_FIXED_LEN: usize = (\d+);", fmt).group(1))
        self.assertEqual(-(-(n + 4) // 4096) * 4096, c3.TOMBSTONE_BYTES)
        # No reserve or alignment set on the nodes: the defaults hold.
        remote = self.src("benchmarks/linux/r110/remote.py")
        self.assertNotIn("--reserve-bytes", remote)
        self.assertNotIn("--record-alignment", remote)


class Command(unittest.TestCase):
    def write(self, d, cfg, tl, samples, result):
        for name, obj in (("config.json", {"config": cfg, "config_sha256": "c" * 64}), ("timeline.json", tl),
                          ("samples.json", samples), ("result.json", result)):
            with open(os.path.join(d, name), "w") as f:
                json.dump(obj, f)

    def test_derive_s_prints_r_b_and_s(self):
        cfg = driver.validate(t3.m_cfg())
        with tempfile.TemporaryDirectory() as d:
            self.write(d, cfg, *evidence_for()[:3])
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(driver.main(["derive-s", d]), 0)
            got = json.loads(out.getvalue())
            self.assertEqual((got["r_b"], got["s_values"], got["m_config_sha256"]),
                             (105_982, c3.s_values(105_982), "c" * 64))
            self.write(d, cfg, *evidence_for(skip={("node0", "2")})[:3])
            with contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(driver.main(["derive-s", d]), 1)
            self.assertIn("gate after M fails", err.getvalue())


class ToolsAndBinary(unittest.TestCase):
    """The binary's commit (H) and the tools' commit are pinned apart: the
    approval's tools_sha256 is compared with the tools here whatever
    binary.commit names."""

    def test_independent_pins(self):
        cfg = driver.validate(t3.m_cfg())
        cfg["binary"]["commit"] = "6fa65b39c304d3590b50c98665cd78bb2b4060b5"
        cfg["remote"]["binary_path"] = "/mnt/data/r110-bin/arca-lake-6fa65b39c304d3590b50c98665cd78bb2b4060b5"
        tools = evidence.tools_sha256()["tree"]
        a = dict(t3.binary_approval(cfg), campaign=c3.CAMPAIGN, campaign_run="m1", tools_sha256=tools,
                 plan_commit="1" * 40, shard_bytes_per_object=1536, ledger_anchor={"seq": 1, "sha256": "0" * 64},
                 campaign_slot=1)
        c3.check_approval(a, cfg, tools)
        with self.assertRaisesRegex(c3.Refused, "tools_sha256"):
            c3.check_approval(a, cfg, "e" * 64)
        driver.validate(cfg)


if __name__ == "__main__":
    unittest.main()
