"""r110-l's check before LCAP1 (docs/verification/r110-l-plan.md §5, L-T8a;
r110-next-plan.md §15 "2026-12-26, L-T8a"): its rows from LM's evidence
with L's values at LM's R_b and LCAP1's configuration, anything unknown not
met; LCAP1's approval naming its record and the claim computing it again;
the operator's memory the driver records. Local tests only, never a host
measurement: LM's evidence written here, each row's inputs chosen."""

import copy
import hashlib
import json
import math
import os
import shutil
import types
import unittest
from unittest import mock

from r110 import campaign as c3, cap, common, driver, gate
from r110.tests import test_c3 as t3
from r110.tests import test_l as tl

GIB = 1 << 30
T0 = 1_800_000_000_000
NODES = ("node0", "node1", "node2", "node3")
# LM's points (ms from T0) and the stages' requests: 7,000 each at 100/s.
P0, P1, P2 = 2_900_000, 3_100_000, 3_300_000
S3, S4, S5, S7 = 3_000_000, 3_200_000, 4_000_000, 6_000_000
DELETES_DONE, QUIET = 4_070_000, 5_070_000
N, RATE = 7_000, 100
SPAN_H = 5
TRACE_FILE = 10 << 20
# Per-node records at the points, and each process's RSS at them.
RECORDS = (1_000, 51_000, 101_000)
RSS = {"node": (50e6, 80e6, 110e6), "fdb": (100e6, 130e6, 160e6), "controller": (89e6,) * 3,
       "gateway0": (50e6,) * 3, "load": (300e6,) * 3}
MEM = 7_500_000_000


def lm_parts(cfg):
    """LM's evidence as parts, every row of the check passing with them."""
    rid = cfg["run_id"]
    led, op = [], 0

    def reqs(stage, op_name, kind, t, n=N, rate=RATE):
        nonlocal op
        for i in range(n):
            op += 1
            led.append({"type": "intent", "op_id": op, "attempt": 1, "op": op_name, "stage": stage, "kind": kind,
                        "key": f"k{op}", "wall_ms": T0 + t + i * 1000 // rate})
    reqs("3", "PUT", "op", S3)
    reqs("4", "PUT", "op", S4)
    reqs("5", "DELETE", "op", S5)
    reqs("7", "GET", "verify", S7)
    smp = []

    def sample(target, t, **values):
        smp.append({"target": target, "status": "ok", "ended_wall_ms": T0 + t,
                    "values": {k: {"value": v} for k, v in values.items()}})
    for i, t in enumerate((P0, P1, P2)):
        for n in NODES:
            sample(f"proc-{n}", t, rss_bytes=RSS["node"][i])
        for p in ("fdb", "controller", "gateway0", "load"):
            sample(f"proc-{p}", t, rss_bytes=RSS[p][i])
        sample("proc-sampler", t, rss_bytes=32e6)
    sample("host", 1_000, mem_available_bytes=MEM)
    sample("fdb-data", P2, allocated_bytes=218e6)
    sample("fdb-trace", P2, allocated_bytes=300e6)
    meas = {f"M{i}": {"measured": True} for i in range(1, 10)}
    meas["M1"]["shard_bytes"] = {"within_1pct": True, "measured": 1536.0, "expected": 1536}
    meas["M6"].update(manifests_s=100.0, scrub_s=500.0)
    roles = cfg["host_roles"]
    return {
        "config": {"config": cfg},
        "timeline": {"1": {"start_ms": T0}, "2": {"start_ms": T0 + 1_800_000, "end_ms": T0 + 2_400_000},
                     "5": {"deletes_done_ms": T0 + DELETES_DONE}, "6": {"quiet_ms": T0 + QUIET},
                     "7": {"end_ms": T0 + SPAN_H * 3_600_000},
                     "m_points": [{"label": lb, "ms": T0 + t, "live": live}
                                  for lb, t, live in (("0", P0, 0), ("1", P1, 100_000), ("2", P2, 200_000))],
                     "m9": {"ledger_bytes_per_attempt": 200, "samples_bytes_per_round": 20_000, "attempts": 480_000,
                            "manifest_complete": True,
                            "collection": {"attempt": 1, "complete": True, "seconds": 60.0,
                                           "bytes": 100_000_000 + 2 * TRACE_FILE}}},
        "samples": smp, "ledger": led,
        "result": {"outcome": c3.COMPLETE, "kind": "m", "measurements": meas,
                   "operator_memory": {"bytes": 20_000_000}},
        "manifest": {"complete": True, "attempt": 1, "files": [
            {"path": "run/logs/gateway0.log", "class": "log", "size": 100_000_000},
            {"path": "fdb/l/trace.1.xml", "class": "log", "size": TRACE_FILE},
            {"path": "fdb/l/trace.2.xml", "class": "log", "size": TRACE_FILE}]},
        "preflight": {"run_id": rid, "checks": {f"host {roles['HOST_B']}": {"mem_available": MEM}}},
        "hostio": {h: 1_000_000 for h in ("host1", "host2", "host3")},
        "derived": {"r_b": tl.R_B, "nodes": {n: {lb: {"records": RECORDS[i]} for i, lb in enumerate("012")}
                                             for n in NODES}},
    }


def write_lm(root, parts):
    """The parts as LM's evidence directory under ``root`` (and its
    preflight beside it): the directory."""
    cfg = parts["config"]["config"]
    d = os.path.join(root, cfg["run_id"])
    os.makedirs(os.path.join(d, "private"), exist_ok=True)
    shutil.rmtree(os.path.join(d, "hostio"), ignore_errors=True)
    os.makedirs(os.path.join(d, "hostio"))
    for name in ("config", "timeline", "samples", "ledger", "result"):
        common.atomic_write_json(os.path.join(d, f"{name}.json"), parts[name])
    common.atomic_write_json(os.path.join(d, "private", "manifest.json"), parts["manifest"])
    common.atomic_write_json(os.path.join(root, c3.PREFLIGHT_FILE.format(run_id=cfg["run_id"])), parts["preflight"])
    for h, size in (parts["hostio"] or {}).items():
        with open(os.path.join(d, "hostio", f"{h}.jsonl"), "wb") as f:
            f.truncate(size)
    return d


class Base(tl.Base):
    def setUp(self):
        super().setUp()
        self.lm, self.lcap1 = self.raw("m1"), self.raw("cap1")
        self.parts = lm_parts(self.lm)

    def evaluate(self, parts=None, cfg=None):
        parts = parts or self.parts
        d = write_lm(self.root, parts)
        with mock.patch.object(c3, "derive_r_b", lambda *a, **k: copy.deepcopy(parts["derived"])):
            return gate.evaluate_pre(d, cfg or self.lcap1, "c" * 64)

    def rows(self, **kw):
        return {r["n"]: r for r in self.evaluate(**kw)["rows"]}

    def changed(self, fn):
        p = copy.deepcopy(self.parts)
        fn(p)
        return self.rows(parts=p)

    def edit_samples(self, p, target, key, value):
        for x in p["samples"]:
            if x["target"] == target and key in x["values"]:
                x["values"][key]["value"] = value


class Record(Base):
    def test_every_row_passes_and_names_its_runs(self):
        rec = self.evaluate()
        self.assertEqual([r["n"] for r in rec["rows"]], list(gate.PRE_ORDER))
        self.assertEqual({r["n"]: r["result"] for r in rec["rows"] if r["result"] != gate.PASS}, {})
        self.assertEqual(rec["verdict"], gate.MET)
        self.assertEqual((rec["gate"], rec["campaign"], rec["m_run_id"], rec["lcap1_run_id"], rec["lcap1_config_sha256"]),
                         (gate.PRE_LCAP1, c3.CAMPAIGN_L, self.lm["run_id"], self.lcap1["run_id"], "c" * 64))
        with open(os.path.join(self.root, self.lm["run_id"], "result.json"), "rb") as f:
            self.assertEqual(rec["m_result_sha256"], hashlib.sha256(f.read()).hexdigest())

    def test_only_r110_ls_lm_and_lcap1(self):
        d = write_lm(self.root, self.parts)
        for cfg in (self.raw("s1"), self.raw("m1"), dict(self.lcap1, run_id=tl.t7.c7_id("cap1"))):
            with self.subTest(rid=cfg["run_id"]), self.assertRaisesRegex(ValueError, "LCAP1"):
                gate.evaluate_pre(d, cfg, "c" * 64)
        p = copy.deepcopy(self.parts)
        p["config"]["config"] = dict(self.lm, run_id=tl.l_id("lcap1", 2))
        d = write_lm(self.root, p)
        with self.assertRaisesRegex(ValueError, "own LM"):
            gate.evaluate_pre(d, self.lcap1, "c" * 64)

    def test_met_only_with_every_row_passed(self):
        m = types.SimpleNamespace(run_id=self.lm["run_id"], result_sha256="0" * 64)
        rows = [gate.row(n, "c", gate.PASS) for n in gate.PRE_ORDER]
        self.assertEqual(gate._record_pre(m, self.lcap1, "c" * 64, rows)["verdict"], gate.MET)
        self.assertEqual(gate._record_pre(m, self.lcap1, "c" * 64, rows[1:])["verdict"], gate.NOT_MET)
        rows[3]["result"] = gate.UNKNOWN
        self.assertEqual(gate._record_pre(m, self.lcap1, "c" * 64, rows)["verdict"], gate.NOT_MET)

    def test_without_ls_values_every_later_row_unknown(self):
        p = copy.deepcopy(self.parts)
        p["derived"]["r_b"] = 849_999
        rec = self.evaluate(parts=p)
        r = {x["n"]: x["result"] for x in rec["rows"]}
        self.assertEqual(r["3"], gate.FAIL)
        self.assertTrue(all(r[n] == gate.UNKNOWN for n in gate.PRE_ORDER[6:]), r)
        self.assertEqual(rec["verdict"], gate.NOT_MET)

    def test_lm_not_complete_or_lcap1_at_another_r_b(self):
        p = copy.deepcopy(self.parts)
        p["result"]["outcome"] = c3.INCOMPLETE
        self.assertEqual(self.rows(parts=p)["1"]["result"], gate.FAIL)
        p = copy.deepcopy(self.parts)
        p["result"]["measurements"]["M7"]["measured"] = False
        self.assertEqual(self.rows(parts=p)["1"]["result"], gate.FAIL)
        cfg = copy.deepcopy(self.lcap1)
        cfg["settings"]["r_b"] += 1
        self.assertEqual(self.rows(cfg=cfg)["4"]["result"], gate.FAIL)
        cfg = copy.deepcopy(self.lcap1)
        cfg["settings"]["d1"] -= 1
        self.assertEqual(self.rows(cfg=cfg)["4"]["result"], gate.FAIL)


class Rate(Base):
    def recs(self, *spans):
        out, t = [], 0
        for secs, rate in spans:
            for i in range(int(secs * rate)):
                out.append({"type": "intent", "stage": "3", "op": "PUT", "kind": "op", "wall_ms": t + i * 1000 // rate})
            t += secs * 1000
        return out

    def test_the_windows(self):
        w = gate.rate_windows(self.recs((1000, 100)), "3", "PUT")
        self.assertEqual([(x["seconds"], x["attempts"]) for x in w], [(600, 60_000), (399.99, 40_000)])
        self.assertAlmostEqual(w[1]["rate"], 40_000 / 399.99)
        # A slow stretch is seen in its window, not hidden in the average.
        w = gate.rate_windows(self.recs((600, 100), (600, 90), (600, 100)), "3", "PUT")
        self.assertEqual([round(x["rate"]) for x in w], [100, 90, 100])
        # A tail under 60 s is left out; a step of under 60 s has no window.
        w = gate.rate_windows(self.recs((630, 100)), "3", "PUT")
        self.assertEqual(len(w), 1)
        self.assertIsNone(gate.rate_windows(self.recs((50, 100)), "3", "PUT"))
        self.assertIsNone(gate.rate_windows(self.recs((600, 100)), "4", "PUT"))
        # Only the new attempts of the stage's op.
        r = self.recs((600, 100))
        r += [dict(x, kind="retry") for x in r] + [dict(x, op="GET") for x in r]
        self.assertEqual(gate.rate_windows(r, "3", "PUT")[0]["attempts"], 60_000)

    def test_m4_at_95_per_second(self):
        self.assertEqual(self.rows()["M4"]["value"], N / ((N - 1) * 10 / 1000))
        for rate, want in ((96, gate.PASS), (94, gate.FAIL)):
            p = copy.deepcopy(self.parts)
            p["ledger"] = [dict(x, wall_ms=T0 + S5 + (i * 1000) // rate) if x["stage"] == "5" else x
                           for i, x in enumerate(r for r in p["ledger"] if r["stage"] == "5")] + \
                [x for x in p["ledger"] if x["stage"] != "5"]
            with self.subTest(rate=rate):
                self.assertEqual(self.rows(parts=p)["M4"]["result"], want)

    def test_m4_measured_and_every_step_seen(self):
        p = copy.deepcopy(self.parts)
        p["result"]["measurements"]["M4"]["measured"] = False
        self.assertEqual(self.rows(parts=p)["M4"]["result"], gate.UNKNOWN)
        p = copy.deepcopy(self.parts)
        p["ledger"] = [x for x in p["ledger"] if x["stage"] != "4"]
        r = self.rows(parts=p)["M4"]
        self.assertEqual((r["result"], r["inputs"]["windows"]["4 PUT"]), (gate.UNKNOWN, None))


class FoundationDB(Base):
    def test_rows_6_and_t(self):
        r = self.rows()
        sv = c3.s_values(tl.R_B, c3.CAMPAIGN_L)
        distinct = sv["l0"] + 1 + sv["stage4_max_new"] + 5400 * 5
        data, traces = 218e6 * distinct / 200_000, 300e6 * 20 / SPAN_H
        self.assertEqual(r["6"]["value"], -(-1.5 * (data + traces) // 1))
        self.assertEqual(r["6"]["limit"], 6 * GIB)
        self.assertEqual(r["T"]["value"], {"traces": traces, "data_and_limit": data + 4 * GIB})
        self.assertEqual(r["T"]["limit"], {"fdb_max_logs": 4 * GIB, "fdb_dir_cap": 6 * GIB})

    def test_6_against_the_tighter_cap(self):
        cfg = copy.deepcopy(self.lcap1)
        cfg["stop_rules"]["fdb_dir_cap_bytes"] = 3 * GIB
        r = self.rows(cfg=cfg)
        self.assertEqual((r["6"]["result"], r["6"]["limit"], r["T"]["result"]), (gate.FAIL, 3 * GIB, gate.FAIL))

    def test_values_not_known(self):
        for target, v in (("fdb-data", -1), ("fdb-trace", float("nan"))):
            p = copy.deepcopy(self.parts)
            self.edit_samples(p, target, "allocated_bytes", v)
            with self.subTest(target=target):
                r = self.rows(parts=p)
                self.assertEqual((r["6"]["result"], r["T"]["result"]), (gate.UNKNOWN, gate.UNKNOWN))
        p = copy.deepcopy(self.parts)
        p["timeline"]["m9"]["samples_bytes_per_round"] = -5
        self.assertEqual(self.rows(parts=p)["B3"]["result"], gate.UNKNOWN)
        p = copy.deepcopy(self.parts)
        p["timeline"]["7"]["end_ms"] = T0
        with self.assertRaisesRegex(ValueError, "span"):
            self.evaluate(parts=p)

    def test_the_traces_not_kept_or_not_known(self):
        # The traces to 20 h above the limit: rotated away in LCAP1.
        cfg = copy.deepcopy(self.lcap1)
        cfg["fdb_max_logs"] = "1000MiB"
        self.assertEqual(self.rows(cfg=cfg)["T"]["result"], gate.FAIL)
        # The data with the whole limit above the directory's cap.
        cfg = copy.deepcopy(self.lcap1)
        cfg["fdb_max_logs"] = "5GiB"
        self.assertEqual(self.rows(cfg=cfg)["T"]["result"], gate.FAIL)
        # LM's traces at 90 % of its 2GiB: their rate not known.
        for v, want in ((0.9 * 2 * GIB, gate.PASS), (0.9 * 2 * GIB + 1, gate.UNKNOWN)):
            p = copy.deepcopy(self.parts)
            self.edit_samples(p, "fdb-trace", "allocated_bytes", v)
            with self.subTest(v=v):
                r = self.rows(parts=p)
                self.assertEqual(r["6"]["result"] == gate.UNKNOWN, want == gate.UNKNOWN)
                self.assertEqual(r["T"]["result"] == gate.UNKNOWN, want == gate.UNKNOWN)


class Directories(Base):
    def test_rows_7_b3_and_e(self):
        r = self.rows()
        att = c3.planned_attempts(self.lcap1)
        ev = 200 * att + 20_000 * 20 * 3600 / 15 + 100_000_000 * max(20 / SPAN_H, att / 480_000)
        self.assertAlmostEqual(r["B3"]["value"], ev)
        self.assertEqual(r["B3"]["limit"], 8 * GIB)
        self.assertEqual(r["7"]["limit"], {"rows": 46 * GIB, "lcap1_cap": 46 * GIB})
        self.assertEqual(r["7"]["value"]["rows"], 32 * GIB + r["6"]["value"] + 8 * GIB)
        hio = 3_000_000 * (20 * 3600 + 1800) / (SPAN_H * 3600)
        self.assertAlmostEqual(r["E"]["value"], ev + 4 * GIB + hio)
        self.assertEqual(r["E"]["limit"], 16 * GIB)

    def test_each_against_its_limit(self):
        p = copy.deepcopy(self.parts)
        p["timeline"]["m9"]["ledger_bytes_per_attempt"] = 2_500
        r = self.rows(parts=p)
        self.assertEqual((r["B3"]["result"], r["E"]["result"]), (gate.FAIL, gate.PASS))
        p["timeline"]["m9"]["ledger_bytes_per_attempt"] = 4_000
        r = self.rows(parts=p)
        self.assertEqual((r["7"]["result"], r["E"]["result"]), (gate.FAIL, gate.FAIL))
        cfg = copy.deepcopy(self.lcap1)
        cfg["stop_rules"]["max_test_dir_bytes"] = 35 * GIB
        self.assertEqual(self.rows(cfg=cfg)["7"]["result"], gate.FAIL)
        p = copy.deepcopy(self.parts)
        p["hostio"] = {"host1": 3_000_000_000, "host2": 0, "host3": 0}
        self.assertEqual(self.rows(parts=p)["E"]["result"], gate.FAIL)

    def test_unknowns(self):
        p = copy.deepcopy(self.parts)
        p["hostio"] = None
        self.assertEqual(self.rows(parts=p)["E"]["result"], gate.UNKNOWN)
        # One host's file missing: not known, never the others' sum.
        p = copy.deepcopy(self.parts)
        del p["hostio"]["host3"]
        self.assertEqual(self.rows(parts=p)["E"]["result"], gate.UNKNOWN)
        p = copy.deepcopy(self.parts)
        p["manifest"]["complete"] = False
        r = self.rows(parts=p)
        self.assertEqual([r[n]["result"] for n in ("7", "B3", "E", "C")], [gate.UNKNOWN] * 4)


class Collection(Base):
    """Row C (L-T9): LM's collection at L within LCAP1's and L1's limits."""

    def add_logs(self, p, n, size):
        p["manifest"]["files"] += [{"path": f"run/logs/node{i}.log", "class": "log", "size": size} for i in range(n)]

    def test_the_figures(self):
        r = self.rows()["C"]
        att = c3.planned_attempts(self.lcap1)
        k = max(20 / SPAN_H, att / 480_000)
        logs = 4 * GIB
        self.assertEqual(r["result"], gate.PASS)
        self.assertEqual(r["inputs"]["scale"], k)
        self.assertEqual(r["limit"], {"largest_log": 2 * GIB, "logs_total": 10 * GIB, "seconds": 5400})
        nbytes = 100_000_000 * k + logs
        self.assertEqual(r["value"], {"largest_log": 100_000_000 * k, "logs_total": 100_000_000 * k + logs + TRACE_FILE,
                                      "bytes": nbytes, "seconds": 60.0 * nbytes / (100_000_000 + 2 * TRACE_FILE)})
        self.assertEqual(r["inputs"]["lm_sizes"], {"largest": 100_000_000, "logs": 100_000_000,
                                                   "trace_largest": TRACE_FILE, "traces": 2 * TRACE_FILE,
                                                   "all": 100_000_000 + 2 * TRACE_FILE})

    def test_what_counts(self):
        # A record scaled into the bytes, never into the logs; a log outside
        # run/logs/ by its class; a trace file as it is, never scaled.
        p = copy.deepcopy(self.parts)
        p["manifest"]["files"] += [{"path": "run/load/ledger.jsonl", "class": "record", "size": 50_000_000},
                                   {"path": "run/load/load.log", "class": "log", "size": 200_000_000},
                                   {"path": "fdb/l/trace.3.xml", "class": "log", "size": 300_000_000}]
        r = self.rows(parts=p)["C"]
        k = r["inputs"]["scale"]
        self.assertEqual(r["value"]["largest_log"], 200_000_000 * k)
        self.assertEqual(r["value"]["logs_total"], 300_000_000 * k + 4 * GIB + 300_000_000)
        self.assertEqual(r["value"]["bytes"], 350_000_000 * k + 4 * GIB)
        p["manifest"]["files"][-1]["size"] = 2 * GIB + 1
        r = self.rows(parts=p)["C"]
        self.assertEqual((r["result"], r["value"]["largest_log"]), (gate.FAIL, 2 * GIB + 1))

    def test_each_against_its_limit(self):
        # (a) one log above the per-log minimum at L.
        p = copy.deepcopy(self.parts)
        p["manifest"]["files"][0]["size"] = 300_000_000
        r = self.rows(parts=p)["C"]
        self.assertGreater(r["value"]["largest_log"], 2 * GIB)
        self.assertLess(r["value"]["logs_total"], 10 * GIB)
        self.assertEqual(r["result"], gate.FAIL)
        # (b) the logs with the traces' limit above the total's minimum.
        p = copy.deepcopy(self.parts)
        self.add_logs(p, 8, 100_000_000)
        p["timeline"]["m9"]["collection"]["seconds"] = 1.0
        r = self.rows(parts=p)["C"]
        self.assertLess(r["value"]["largest_log"], 2 * GIB)
        self.assertGreater(r["value"]["logs_total"], 10 * GIB)
        self.assertEqual(r["result"], gate.FAIL)
        # (c) the collection past the deadline's maximum at LM's rate.
        p = copy.deepcopy(self.parts)
        p["timeline"]["m9"]["collection"]["seconds"] = 140.0
        r = self.rows(parts=p)["C"]
        self.assertGreater(r["value"]["seconds"], 5400)
        self.assertEqual(r["result"], gate.FAIL)
        # LCAP1's larger trace limit counts in the total and the bytes.
        cfg = copy.deepcopy(self.lcap1)
        cfg["fdb_max_logs"] = "6GiB"
        r = self.rows(cfg=cfg)["C"]
        self.assertEqual(r["value"]["logs_total"], 100_000_000 * r["inputs"]["scale"] + 6 * GIB + TRACE_FILE)

    def test_unknowns(self):
        def c(fn):
            p = copy.deepcopy(self.parts)
            fn(p)
            return self.rows(parts=p)["C"]["result"]
        col = lambda **kw: lambda p: p["timeline"]["m9"]["collection"].update(kw)  # noqa: E731
        for name, fn in (("no collection recorded", lambda p: p["timeline"]["m9"].pop("collection")),
                         ("not a record", lambda p: p["timeline"]["m9"].update(collection=[60.0])),
                         ("not complete", col(complete=False)), ("complete as a string", col(complete="true")),
                         ("a later attempt", col(attempt=2)), ("the attempt a bool", col(attempt=True)),
                         ("no attempt", col(attempt=None)), ("zero seconds", col(seconds=0.0)),
                         ("a size negative", lambda p: p["manifest"]["files"][1].update(size=-1)),
                         ("a size a bool", lambda p: p["manifest"]["files"][0].update(size=True)),
                         ("no seconds", col(seconds=None)), ("negative seconds", col(seconds=-1.0)),
                         ("seconds a bool", col(seconds=True)), ("no bytes", col(bytes=None)),
                         ("zero bytes", col(bytes=0)), ("no attempts", lambda p: p["timeline"]["m9"].pop("attempts")),
                         ("a size missing", lambda p: p["manifest"]["files"][1].pop("size")),
                         ("a link", lambda p: p["manifest"]["files"].append({"path": "run/x", "link": "y"}))):
            with self.subTest(name):
                self.assertEqual(c(fn), gate.UNKNOWN)
        p = copy.deepcopy(self.parts)
        p["timeline"]["m9"]["collection"]["seconds"] = None
        self.assertEqual(self.evaluate(parts=p)["verdict"], gate.NOT_MET)


class Memory(Base):
    def test_the_line(self):
        self.assertEqual(gate._line([(0, 10), (10, 20), (20, 30)], 100), 110)
        # The slope never below 0->1's, from whichever point gives more.
        self.assertEqual(gate._line([(0, 0), (10, 20), (20, 25)], 100), 20 + 2 * 90)
        # Nor below zero.
        self.assertEqual(gate._line([(0, 30), (10, 20), (20, 10)], 100), 20)
        for pts in ([(0, 1), (0, 2), (5, 3)], [(0, 1), (5, 2), (5, 3)], [(0, None), (5, 2), (9, 3)]):
            self.assertIsNone(gate._line(pts, 100))

    def test_row_10(self):
        r = self.rows()["10"]
        sv = c3.s_values(tl.R_B, c3.CAMPAIGN_L)
        node = 110e6 + 600 * (tl.R_B - 101_000)
        fdb = 160e6 + 300 * (sv["max_live"] - 200_000)
        want = 4 * node + fdb + 89e6 + 50e6 + 300e6 + GIB + 32e6 + 256 * 2 ** 20
        self.assertAlmostEqual(r["value"], want)
        self.assertEqual(r["limit"], MEM - 2 * GIB)
        self.assertEqual(r["result"], gate.PASS)
        self.assertEqual(r["inputs"]["processes"]["load"]["target"], c3.planned_attempts(self.lcap1))
        self.assertEqual(r["inputs"]["processes"]["load"]["points"], [0, N, 2 * N])

    def test_each_process_on_its_own_axis(self):
        # The load by attempts: 1 byte per attempt more at each point.
        p = copy.deepcopy(self.parts)
        for x in p["samples"]:
            if x["target"] == "proc-load":
                x["values"]["rss_bytes"]["value"] += {T0 + P1: N, T0 + P2: 2 * N}.get(x["ended_wall_ms"], 0)
        att = c3.planned_attempts(self.lcap1)
        self.assertAlmostEqual(self.rows(parts=p)["10"]["inputs"]["processes"]["load"]["value"], 300e6 + att)
        # A process whose peak is above its line takes its peak.
        p = copy.deepcopy(self.parts)
        p["samples"].append({"target": "proc-controller", "status": "ok", "ended_wall_ms": T0 + 9_000_000,
                             "values": {"rss_bytes": {"value": 900e6}}})
        r = self.rows(parts=p)["10"]
        self.assertEqual(r["inputs"]["processes"]["controller"]["value"], 900e6)
        self.assertEqual(r["result"], gate.FAIL)

    def test_the_smaller_available_memory_and_unknowns(self):
        # The first host sample's, not a later one's.
        p = copy.deepcopy(self.parts)
        p["samples"].append({"target": "host", "status": "ok", "ended_wall_ms": T0 + 9_000_000,
                             "values": {"mem_available_bytes": {"value": MEM + 10 ** 9}}})
        p["preflight"]["checks"]["host host2"]["mem_available"] = MEM + 10 ** 9
        self.assertEqual(self.rows(parts=p)["10"]["limit"], MEM - 2 * GIB)
        # A value not a finite number not below zero: not known.
        for target, v in (("proc-node2", float("nan")), ("proc-sampler", -1), ("host", float("inf"))):
            p = copy.deepcopy(self.parts)
            key = "mem_available_bytes" if target == "host" else "rss_bytes"
            p["samples"].insert(0, {"target": target, "status": "ok", "ended_wall_ms": T0 + 500,
                                    "values": {key: {"value": v}}})
            with self.subTest(target=target):
                self.assertEqual(self.rows(parts=p)["10"]["result"], gate.UNKNOWN)
        p = copy.deepcopy(self.parts)
        p["preflight"]["checks"]["host host2"]["mem_available"] = MEM - 10**9
        self.assertEqual(self.rows(parts=p)["10"]["result"], gate.FAIL)
        p = copy.deepcopy(self.parts)
        del p["preflight"]["checks"]["host host2"]
        self.assertEqual(self.rows(parts=p)["10"]["result"], gate.UNKNOWN)
        p = copy.deepcopy(self.parts)
        p["samples"] = [x for x in p["samples"] if not (x["target"] == "proc-gateway0" and x["ended_wall_ms"] == T0 + P1)]
        self.assertEqual(self.rows(parts=p)["10"]["result"], gate.UNKNOWN)


class Times(Base):
    def test_rows_11_and_12(self):
        r = self.rows()
        sv = c3.s_values(tl.R_B, c3.CAMPAIGN_L)
        L0, D1, S4, L1 = sv["l0"], sv["d1"], sv["stage4_max_new"], sv["l1"]
        rate = N / ((N - 1) * 10 / 1000)
        dels = S4 + (L0 - L1 - D1)
        chain = 3 * 70_000 / 1000
        want = {"1": 1800, "2": 600, "3": L0 / rate + 180, "4": D1 / rate + S4 / 50 + 3600,
                "5": max(3 * dels / chain, dels / rate + 1500) + 780, "6": 5400 + 120,
                "7": 1500 + (L1 + D1 + dels + 27_000) / rate + 600 * tl.R_B / 200_000 + 60}
        got = r["11"]["value"]
        for s in want:
            self.assertAlmostEqual(got["stages_s"][s], want[s], msg=s)
        self.assertAlmostEqual(got["total_s"], sum(want.values()) + 3000)
        self.assertAlmostEqual(got["window_s"], sum(want.values()) + 3000 + 1800 + 5400)
        self.assertEqual(r["11"]["limit"]["window_s"], 22 * 3600)
        self.assertEqual(r["11"]["limit"]["stages_s"], c3.SCALE_L["stage_max_s"])
        self.assertEqual((r["11"]["result"], r["12"]["result"], r["12"]["limit"]), (gate.PASS, gate.PASS, 23_400))
        self.assertEqual(gate.DRAIN_S, driver.DRAIN_OBSERVE_S)

    def test_stage_5_by_lms_chain(self):
        # A slower chain: stage 5's reclaim above its 5 h.
        p = copy.deepcopy(self.parts)
        p["timeline"]["6"]["quiet_ms"] = T0 + DELETES_DONE + 1_500_000
        r = self.rows(parts=p)
        self.assertGreater(r["11"]["value"]["stages_s"]["5"], 18_000)
        self.assertEqual(r["11"]["result"], gate.FAIL)
        p["timeline"]["6"]["quiet_ms"] = T0 + DELETES_DONE
        self.assertEqual(self.rows(parts=p)["11"]["result"], gate.UNKNOWN)

    def test_the_configurations_maxima_and_the_window(self):
        cfg = copy.deepcopy(self.lcap1)
        cfg["limits"] = {"run_seconds": 40_000}
        self.assertEqual(self.rows(cfg=cfg)["11"]["limit"]["total_s"], 40_000)
        cfg = copy.deepcopy(self.lcap1)
        cfg["stage_max_s"] = {"7": 3600}
        r = self.rows(cfg=cfg)
        self.assertEqual((r["11"]["result"], r["12"]["result"]), (gate.FAIL, gate.FAIL))
        # L's total above the run's maximum, D19's window kept.
        with mock.patch.object(c3, "run_max_s", lambda cfg: 40_000):
            r = self.rows()["11"]
        self.assertEqual((r["result"], r["limit"]["total_s"]), (gate.FAIL, 40_000))
        self.assertLess(r["value"]["window_s"], r["limit"]["window_s"])
        # A longer collection (L-T9's) pushes the whole window past D19's
        # 22 h, the run itself within its 20 h.
        whole = self.rows()["11"]["value"]["window_s"]
        for extra, want in ((0, gate.PASS), (1, gate.FAIL)):
            with self.subTest(extra=extra), mock.patch.object(c3, "COLLECT_S7", c3.COLLECT_S7 + 22 * 3600 - whole
                                                              + extra):
                self.assertEqual(self.rows()["11"]["result"], want)


class Operator(Base):
    def test_the_operators_memory_scaled(self):
        r = self.rows()["OP"]
        att = c3.planned_attempts(self.lcap1)
        self.assertEqual(r["inputs"]["scale"], att / (4 * N))
        self.assertAlmostEqual(r["value"], 20e6 * att / (4 * N))
        self.assertEqual((r["limit"], r["result"]), (5 * GIB // 2, gate.PASS))
        p = copy.deepcopy(self.parts)
        p["result"]["operator_memory"]["bytes"] = 22_000_000
        self.assertEqual(self.rows(parts=p)["OP"]["result"], gate.FAIL)
        for om in (None, {"bytes": None}, {"bytes": 1.5}):
            p = copy.deepcopy(self.parts)
            p["result"]["operator_memory"] = om
            with self.subTest(om=om):
                self.assertEqual(self.rows(parts=p)["OP"]["result"], gate.UNKNOWN)

    def test_the_driver_records_it(self):
        import resource
        ru = lambda who: types.SimpleNamespace(ru_maxrss=100 if who == resource.RUSAGE_SELF else 30)  # noqa: E731
        unit = 1 if driver.sys.platform == "darwin" else 1024
        got = driver.operator_memory({"verdict": "stopped", "returncode": 0}, ru)
        self.assertEqual(got["bytes"], 130 * unit)
        self.assertEqual((got["driver_peak_rss_bytes"], got["children_peak_rss_bytes"]), (100 * unit, 30 * unit))
        for w in (None, {"verdict": "not-stopped"}, {"verdict": "not-started"}):
            self.assertIsNone(driver.operator_memory(w, ru)["bytes"], w)
        self.assertGreater(driver.operator_memory({"verdict": "stopped"})["driver_peak_rss_bytes"], 0)

    def test_an_r110_l_runs_result_names_it(self):
        """A run's result.json (here an LM stopped early on the M fake) names
        the operator's memory; another campaign's does not."""
        small = dict(c3.SCALE_L, m_settings=dict(c3.M_SETTINGS), m_max=(20_000, 10_000, 20_000))
        real = c3.validate

        def past_pending(cfg, error):
            real(cfg, lambda t: error(t) if t != c3.L_PENDING else None)
        got = {}
        for name in ("l", "c3"):
            with mock.patch.dict(c3.SCALES, {c3.CAMPAIGN_L: small}), mock.patch.object(c3, "SCALE_L", small), \
                    mock.patch.object(c3, "validate", past_pending):
                raw = tl.to_l(t3.m_cfg(tl.l_id("lm1"))) if name == "l" else t3.m_cfg()
                raw.update(local_dir=os.path.join(self.tmp.name, f"op-{name}"),
                           **({"campaign": c3.CAMPAIGN_L} if name == "l" else {}))
                cfg = driver.validate(raw)
                clock = common.FakeClock()
                c = t3.MFake(cfg, clock)
                c.tools_transferred = {"verified": True}
                ev = driver.Evidence(os.path.join(self.tmp.name, f"ev-{name}"), cfg["run_id"])
                driver.Run(cfg, c, ev, clock, poll_s=15).execute()
                got[name] = common.read_json(os.path.join(ev.dir, "result.json"))
        om = got["l"]["operator_memory"]
        self.assertEqual(om["watchdog"]["verdict"], "stopped")
        self.assertEqual(om["bytes"], om["driver_peak_rss_bytes"] + om["children_peak_rss_bytes"])
        self.assertGreater(om["driver_peak_rss_bytes"], 0)
        self.assertNotIn("operator_memory", got["c3"])


class Claim(Base):
    def lm_done(self, parts=None):
        cfg = self.cfg("m1")
        self.claim(cfg)
        p = copy.deepcopy(parts or self.parts)
        p["config"]["config"] = cfg
        d = write_lm(self.root, p)
        c3.record_verdict(cfg, c3.COMPLETE, os.path.join(d, "result.json"))
        return p

    def record(self, rec):
        raw = json.dumps(rec).encode()
        path = os.path.join(self.tmp.name, f"pre-{hashlib.sha256(raw).hexdigest()}.json")
        with open(path, "wb") as f:
            f.write(raw)
        return {"pre_lcap1_record": path, "pre_lcap1_record_sha256": hashlib.sha256(raw).hexdigest(),
                "config_sha256": "c" * 64}

    def computed(self, p):
        d = os.path.join(self.root, self.by()["m1"])
        with mock.patch.object(c3, "derive_r_b", lambda *a, **k: copy.deepcopy(p["derived"])):
            return gate.evaluate_pre(d, self.lcap1, "c" * 64)

    def claim_lcap1(self, p, **extra):
        cfg = self.lcap1
        a = self.approval(cfg, **extra)
        c3.check_approval(a, cfg, self.tools)
        with mock.patch.object(c3, "derive_r_b", lambda *a, **k: copy.deepcopy(p["derived"])), \
                mock.patch.object(c3, "check_c5_scale", lambda *a: None):
            return c3.claim(cfg, "run", a, self.tools, "a" * 64, "2027-01-01T08:00:00+00:00", self.root)

    def test_lcap1_claimed_on_the_record_computed_again(self):
        p = self.lm_done()
        rec = self.computed(p)
        self.assertEqual(rec["verdict"], gate.MET)
        e = self.claim_lcap1(p, **self.record(rec))
        self.assertEqual((e["label"], e["slot"]), ("cap1", 2))

    def test_refused_unless_met_its_own_and_unchanged(self):
        p = self.lm_done()
        rec = self.computed(p)
        bad = copy.deepcopy(rec)
        bad["rows"][-1]["result"] = gate.FAIL
        bad["verdict"] = gate.NOT_MET
        cases = [(bad, "not met"), (dict(rec, rows=rec["rows"][:-1]), "not met"),
                 (dict(rec, lcap1_run_id=tl.l_id("lcap1", 2)), "lcap1_run_id"),
                 (dict(rec, lcap1_config_sha256="d" * 64), "lcap1_config_sha256"),
                 (dict(rec, m_result_sha256="0" * 64), "m_result_sha256"),
                 (dict(rec, gate="x"), "not met"),
                 (dict(rec, campaign_record="x"), "differs from the check computed again")]
        # A record edited to pass: its value differs from the one computed again.
        edited = copy.deepcopy(rec)
        edited["rows"][0]["value"] = "x"
        cases.append((edited, "differs from the check computed again"))
        for r, text in cases:
            with self.subTest(text=text), self.assertRaisesRegex(c3.Refused, text):
                self.claim_lcap1(p, **self.record(r))
        x = self.record(rec)
        with self.assertRaisesRegex(c3.Refused, "differs from the approved one"):
            self.claim_lcap1(p, **dict(x, pre_lcap1_record_sha256="0" * 64))
        # LM's evidence changed after the record: computed again, not met.
        sp = os.path.join(self.root, self.by()["m1"], "samples.json")
        smp = common.read_json(sp)
        for s in smp:
            if s["target"] == "proc-controller":
                s["values"]["rss_bytes"]["value"] += 1
        common.atomic_write_json(sp, smp)
        with self.assertRaisesRegex(c3.Refused, "differs from the check computed again"):
            self.claim_lcap1(p, **x)
        self.assertEqual(list(self.by()), ["m1"])

    def test_refused_on_the_claims_own_memory(self):
        p = self.lm_done()
        x = self.record(self.computed(p))
        with mock.patch.object(gate, "own_peak_rss", lambda: gate.OPERATOR_MAX + 1), \
                self.assertRaisesRegex(c3.Refused, "operator's memory"):
            self.claim_lcap1(p, **x)
        self.assertEqual(list(self.by()), ["m1"])
        with mock.patch.object(gate, "own_peak_rss", lambda: gate.OPERATOR_MAX):
            self.assertEqual(self.claim_lcap1(p, **x)["label"], "cap1")
        self.assertGreater(gate.own_peak_rss(), 0)

    def test_refused_without_a_complete_lm(self):
        cfg = self.cfg("m1")
        self.claim(cfg)
        self.finish(cfg, c3.INCOMPLETE)
        # The slot's rule refuses first; the check's own as well.
        with self.assertRaisesRegex(c3.Refused, "Complete M"):
            self.claim_lcap1(self.parts, **self.record({}))
        with self.assertRaisesRegex(c3.Refused, "Complete LM"):
            c3.check_pre_lcap1(self.entries(), self.record({}), self.lcap1["run_id"], self.lcap1)

    def test_the_approvals_fields(self):
        cfg = self.lcap1
        good = self.approval(cfg, **self.record({}))
        c3.check_approval(good, cfg, self.tools)
        for drop in c3.PRE_FIELDS:
            with self.subTest(drop=drop), self.assertRaisesRegex(c3.Refused, "pre_lcap1_record"):
                c3.check_approval({k: v for k, v in good.items() if k != drop}, cfg, self.tools)
        with self.assertRaisesRegex(c3.Refused, "pre_lcap1_record"):
            c3.check_approval(dict(good, pre_lcap1_record="rel.json"), cfg, self.tools)
        m = self.raw("m1")
        with self.assertRaisesRegex(c3.Refused, "LCAP1's approval fields only"):
            c3.check_approval(self.approval(m, pre_lcap1_record="/x", pre_lcap1_record_sha256="0" * 64), m,
                              self.tools)
        c7 = tl.t7.Base("run")
        c7.setUp()
        self.addCleanup(c7.tmp.cleanup)
        k = c7.cfg("cap1")
        with self.assertRaisesRegex(c3.Refused, "LCAP1's approval fields only"):
            c3.check_approval(c7.approval(k, pre_lcap1_record="/x", pre_lcap1_record_sha256="0" * 64), k,
                              c7.tools)

    def test_l1_never_claimed_without_a_complete_lcap1(self):
        self.lm_done()
        with mock.patch.object(c3, "check_slot", lambda entries, rid, command, revised=False: 2), \
                self.assertRaisesRegex(c3.Refused, "Complete LCAP1"):
            self.claim(self.raw("s1"), gate_record="/x", gate_record_sha256="0" * 64, cap_result_sha256="0" * 64)


# -- the gate after LCAP1 (L-T8b) ----------------------------------------------

# LCAP1's stages (s): each within L's maxima, the run about 16.4 h.
K_STAGES = {"1": 600, "2": 600, "3": 9000, "4": 15000, "5": 12000, "6": 5600, "7": 16000}


def lcap1_parts(cfg):
    """LCAP1's evidence as parts, every row of the gate after it passing."""
    tl, t = {}, T0
    for st in "1234567":
        tl[st] = {"start_ms": t, "end_ms": t + K_STAGES[st] * 1000}
        t += K_STAGES[st] * 1000
    tl["4"]["order"] = cap.REFUSAL_FIRST
    tl["6"]["completed"] = True
    tl["m9"] = {"collection": {"attempt": 1, "complete": True, "seconds": 2_500.0, "bytes": 6_000_000_000}}
    smp = []

    def sample(target, at, **values):
        smp.append({"target": target, "status": "ok", "ended_wall_ms": T0 + at,
                    "values": {k: {"value": v} for k, v in values.items()}})
    for at in (1_000, 30_000_000):
        sample("host", at, mem_available_bytes=MEM)
        sample("controller", at, up=1)
        for n in NODES:
            sample(f"proc-{n}", at, rss_bytes=600e6)
            sample(f"{n}-dir", at, allocated_bytes=6 * GIB)
        for x, v in (("fdb", 1.2e9), ("load", 250e6), ("controller", 100e6), ("gateway0", 60e6), ("sampler", 32e6)):
            sample(f"proc-{x}", at, rss_bytes=v)
        sample("fdb-data", at, allocated_bytes=500e6)
        sample("fdb-trace", at, allocated_bytes=1.5e9)
    led = [{"type": "intent", "op_id": i, "attempt": 1, "op": "PUT", "stage": "3", "kind": "op", "key": f"b{i}",
            "wall_ms": T0 + 700_000 + i} for i in range(1, 101)]
    return {
        "config": {"config": cfg}, "timeline": tl, "samples": smp, "ledger": led,
        "result": {"outcome": c3.COMPLETE, "kind": c3.CAP, "judged": False, "operator_memory": {"bytes": 1_000_000_000}},
        "manifest": {"complete": True, "attempt": 1, "files": [
            {"path": "run/logs/gateway0.log", "class": "log", "size": 500_000_000},
            {"path": "run/load/ledger.jsonl", "class": "record", "size": 4_000_000_000},
            {"path": "fdb/l/trace.xml", "class": "log", "size": 1_500_000_000}]},
        "preflight": None, "hostio": {h: 20_000_000 for h in ("host1", "host2", "host3")},
    }


def analysis(**over):
    """LCAP1's reclaim phases (``cap.analyse``'s shape, tested in test_cap)."""
    p1 = {"evaluable": True, "problems": [], "window_s": 600, "end_ms": T0 + 20_000_000,
          "last_ack_ms": T0 + 20_000_000 - 1_500_000, "refusal_bracket_s": 1_400, "bracket_passes": [],
          "progress": {"evaluable": True, "found": True, "lower_bound": 15_000, "needed": 11_000}}
    p2 = {"evaluable": True, "problems": [], "drain_rate_records_per_s": 400.0,
          "first_reclaim_after_first_delete_s": 1_300.0, "records_expected": 3 * 640_000}
    p3 = {"evaluable": True, "problems": [], "churn_trend": {"holds": True}}
    out = {"P1": p1, "P2": p2, "P3": p3}
    for k, v in over.items():
        out[k].update(v)
    return out


# HOST_B's data mount at the preflights: room for LCAP1's directories, kept,
# and L1's 46 GiB above its floor.
DATA = {"HOST_B": {"free_data": 120 << 30, "total_data": 140 << 30}}


class After(Base):
    def setUp(self):
        super().setUp()
        self.parts["timeline"]["6"]["churn"] = {"done": True}
        from r110.tests import test_gate as tg
        self.tg = tg
        self.l1 = self.raw("s1")
        self.kparts = lcap1_parts(self.lcap1)
        self.rep = analysis()
        self.ident = os.path.join(self.tmp.name, "identity.json")
        with open(self.ident, "w") as f:
            json.dump({"kind": gate.IDENTITY_KIND, "record": "r", "runs": {}}, f)

    def write(self, parts=None, kparts=None):
        parts, kparts = parts or self.parts, kparts or self.kparts
        m_dir = write_lm(self.root, parts)
        k_dir = write_lm(self.root, dict(kparts, preflight={}))
        for cfg in (parts["config"]["config"], kparts["config"]["config"]):
            self.tg._preflight(self.root, cfg, mem=MEM, ev_free=110 << 30, hosts=DATA)
        return m_dir, k_dir

    def patches(self, parts=None, rep=None):
        parts = parts or self.parts
        rep = rep or self.rep
        return (mock.patch.object(c3, "derive_r_b", lambda *a, **k: copy.deepcopy(parts["derived"])),
                mock.patch.object(gate.cap, "analyse", lambda *a, **k: copy.deepcopy(rep)))

    def evaluate_l(self, parts=None, kparts=None, rep=None, l1=None):
        m_dir, k_dir = self.write(parts, kparts)
        a, b = self.patches(parts, rep)
        with a, b:
            return gate.evaluate_l(m_dir, k_dir, l1 or self.l1, "c" * 64, self.ident)

    def rows_l(self, **kw):
        return {r["n"]: r for r in self.evaluate_l(**kw)["rows"]}

    def changed_k(self, fn):
        k = copy.deepcopy(self.kparts)
        fn(k)
        return self.rows_l(kparts=k)


class AfterRecord(After):
    def test_every_row_passes_and_names_its_runs(self):
        rec = self.evaluate_l()
        self.assertEqual([r["n"] for r in rec["rows"]], list(gate.L_ORDER))
        self.assertEqual({r["n"]: (r["result"], r.get("inputs", {}).get("reason")) for r in rec["rows"]
                          if r["result"] != gate.PASS}, {})
        self.assertEqual(rec["verdict"], gate.MET)
        self.assertEqual((rec["gate"], rec["m_run_id"], rec["cap_run_id"], rec["s1_run_id"], rec["s1_config_sha256"]),
                         (gate.L_GATE, self.lm["run_id"], self.lcap1["run_id"], self.l1["run_id"], "c" * 64))
        with open(os.path.join(self.root, self.lcap1["run_id"], "result.json"), "rb") as f:
            self.assertEqual(rec["cap_result_sha256"], hashlib.sha256(f.read()).hexdigest())

    def test_only_r110_ls_runs(self):
        m_dir, k_dir = self.write()
        a, b = self.patches()
        with a, b:
            for args, text in (((m_dir, k_dir, self.lcap1), "L1"), ((m_dir, m_dir, self.l1), "LCAP1"),
                               ((k_dir, k_dir, self.l1), "own LM")):
                with self.subTest(text=text), self.assertRaisesRegex(ValueError, text):
                    gate.evaluate_l(*args, "c" * 64, self.ident)
            with self.assertRaisesRegex(ValueError, "not"):
                gate.evaluate_l(m_dir, k_dir, self.l1, "c" * 64, self.ident, cap_run_id=tl.l_id("lcap1", 2))
        # evaluate (the command line) dispatches L1 to it; S's gate refuses it.
        p = os.path.join(self.tmp.name, "l1.json")
        with open(p, "w") as f:
            json.dump(self.l1, f)
        a, b = self.patches()
        with a, b:
            self.assertEqual(gate.evaluate(m_dir, k_dir, p, self.ident)["gate"], gate.L_GATE)
        with self.assertRaisesRegex(ValueError, "evaluate_l"):
            gate.evaluate_cfg(m_dir, k_dir, self.l1, "c" * 64, self.ident)
        k = copy.deepcopy(self.kparts)
        k["config"]["config"].pop("cohort_accounting")
        with self.assertRaisesRegex(ValueError, "cohort accounting"):
            self.evaluate_l(kparts=k)

    def test_met_only_with_every_row_passed(self):
        m = types.SimpleNamespace(run_id=self.lm["run_id"], result_sha256="0" * 64)
        rows = [gate.row(n, "c", gate.PASS) for n in gate.L_ORDER]
        self.assertEqual(gate._record_l(m, m, "c" * 64, self.l1, {}, rows)["verdict"], gate.MET)
        self.assertEqual(gate._record_l(m, m, "c" * 64, self.l1, {}, rows[:-1])["verdict"], gate.NOT_MET)

    def test_without_ls_values_and_lcap1_at_another_r_b(self):
        p = copy.deepcopy(self.parts)
        p["derived"]["r_b"] = 849_999
        rec = self.evaluate_l(parts=p)
        r = {x["n"]: x["result"] for x in rec["rows"]}
        self.assertTrue(all(r[n] == gate.UNKNOWN for n in gate.L_ORDER if n not in ("1", "2", "3", "5", "M4")), r)
        self.assertEqual(rec["verdict"], gate.NOT_MET)
        k = copy.deepcopy(self.kparts)
        k["config"]["config"]["settings"]["r_b"] += 1
        self.assertEqual(self.rows_l(kparts=k)["4"]["result"], gate.FAIL)

    def test_lcap1_not_valid(self):
        for fn in (lambda k: k["result"].update(outcome=c3.INCOMPLETE), lambda k: k["result"].update(judged=True),
                   lambda k: k["timeline"]["4"].pop("order"), lambda k: k["config"]["config"].update(stage4_order="x")):
            self.assertEqual(self.changed_k(fn)["CAP"]["result"], gate.FAIL)
        self.assertEqual(self.rows_l(rep=analysis(P3={"evaluable": False}))["CAP"]["result"], gate.FAIL)
        k = copy.deepcopy(self.kparts)
        k["timeline"]["7"]["end_ms"] = k["timeline"]["1"]["start_ms"]
        with self.assertRaisesRegex(ValueError, "span"):
            self.evaluate_l(kparts=k)


class AfterInputs(After):
    def test_a_bad_sample_never_skipped(self):
        """LCAP1's series: one sample not a finite number not below zero, not
        the first, makes the peak not known (never the others' maximum)."""
        for target, key, rows in (("fdb-data", "allocated_bytes", ("6", "T")), ("proc-fdb", "rss_bytes", ("10",)),
                                  ("node2-dir", "allocated_bytes", ("7",)),
                                  ("fdb-trace", "allocated_bytes", ("6", "T"))):
            for v in (float("nan"), -1):
                k = copy.deepcopy(self.kparts)
                k["samples"].append({"target": target, "status": "ok", "ended_wall_ms": T0 + 40_000_000,
                                     "values": {key: {"value": v}}})
                r = self.rows_l(kparts=k)
                with self.subTest(target=target, v=v):
                    self.assertEqual([r[n]["result"] for n in rows], [gate.UNKNOWN] * len(rows))

    def test_a_stage_ending_before_its_start(self):
        def back(k):
            k["timeline"]["3"]["end_ms"] = k["timeline"]["3"]["start_ms"] - 1
        r = self.changed_k(back)
        self.assertEqual((r["11"]["result"], r["12"]["result"]), (gate.UNKNOWN, gate.UNKNOWN))


class AfterRows(After):
    def test_6_and_t_the_larger_of_lm_and_lcap1(self):
        r = self.rows_l()
        k_h = sum(K_STAGES.values()) / 3600
        self.assertAlmostEqual(r["6"]["inputs"]["lcap1"]["traces"], 1.5e9 * 20 / k_h)
        self.assertEqual(r["6"]["inputs"]["lcap1"]["data"], 500e6)
        lm = r["6"]["inputs"]["lm"]
        want = max(lm["data"], 500e6) + max(lm["traces"], 1.5e9 * 20 / k_h)
        self.assertEqual(r["6"]["value"], math.ceil(1.5 * want))
        # LCAP1's traces at 90 % of its own limit: not known.
        k = copy.deepcopy(self.kparts)
        for x in k["samples"]:
            if x["target"] == "fdb-trace":
                x["values"]["allocated_bytes"]["value"] = 0.9 * 4 * GIB + 1
        r = self.rows_l(kparts=k)
        self.assertEqual((r["6"]["result"], r["T"]["result"]), (gate.UNKNOWN, gate.UNKNOWN))
        # LCAP1's data large: the larger taken; row 7's rows above 46 GiB with
        # the projected use within L1's cap.
        k = copy.deepcopy(self.kparts)
        for x in k["samples"]:
            if x["target"] == "fdb-data":
                x["values"]["allocated_bytes"]["value"] = 3 * GIB
        r = self.rows_l(kparts=k)
        self.assertEqual((r["6"]["result"], r["T"]["result"], r["7"]["result"]), (gate.FAIL, gate.FAIL, gate.FAIL))
        self.assertGreater(r["7"]["value"]["rows"], 46 * GIB)
        self.assertLessEqual(r["7"]["value"]["projected_use"], r["7"]["limit"]["l1_cap"])

    def test_7_b3_and_e(self):
        r = self.rows_l()
        k_h = sum(K_STAGES.values()) / 3600
        hio = 60_000_000
        self.assertAlmostEqual(r["E"]["inputs"]["lcap1"], (6_000_000_000 + hio) * 20 / k_h)
        self.assertAlmostEqual(r["B3"]["inputs"]["lcap1"], 4_500_000_000 * 20 / k_h)
        self.assertEqual(r["E"]["value"], max(r["E"]["inputs"]["lm"], r["E"]["inputs"]["lcap1"]))
        self.assertEqual(r["7"]["inputs"]["lcap1_peak_dirs"], 4 * 6 * GIB + 500e6 + 1.5e9)
        self.assertEqual(r["7"]["limit"]["rows"], 46 * GIB)
        # LCAP1's collection larger: B3 and E above their limits.
        k = copy.deepcopy(self.kparts)
        k["manifest"]["files"][1]["size"] = 13_000_000_000
        r = self.rows_l(kparts=k)
        self.assertEqual((r["B3"]["result"], r["E"]["result"]), (gate.FAIL, gate.FAIL))
        # A host's hostio file missing: E not known.
        k = copy.deepcopy(self.kparts)
        del k["hostio"]["host2"]
        self.assertEqual(self.rows_l(kparts=k)["E"]["result"], gate.UNKNOWN)
        # LCAP1's directories at their peak above the allotments: its peak taken.
        def full(k):
            for x in k["samples"]:
                if x["target"].endswith("-dir") and x["target"].startswith("node"):
                    x["values"]["allocated_bytes"]["value"] = 10 * GIB
        r = self.changed_k(full)
        self.assertGreater(r["7"]["value"]["projected_use"], 46 * GIB)
        self.assertEqual(r["7"]["result"], gate.FAIL)
        # The directories at their peak above L1's cap.
        l1 = copy.deepcopy(self.l1)
        l1["stop_rules"]["max_test_dir_bytes"] = 30 * GIB
        self.assertEqual(self.rows_l(l1=l1)["7"]["result"], gate.FAIL)

    def test_8_takes_twice_e_as_l1s_evidence(self):
        r = self.rows_l()
        evc = r["E"]["value"]
        op = r["8"]["inputs"]["s1_headroom"]["operator"]
        self.assertEqual([c["added_after"]["s1_evidence"] for c in op if c["added_after"]["s1_evidence"]],
                         [2 * math.ceil(evc)])
        # The evidence root's floor as L1's preflight asks it (L-T9).
        self.assertEqual([c["floor_inputs"]["evidence_root"] for c in op if c["added_after"]["s1_evidence"]],
                         [32 * GIB])
        k = copy.deepcopy(self.kparts)
        k["hostio"] = {h: 10_000_000_000 for h in ("host1", "host2", "host3")}
        self.assertEqual(self.rows_l(kparts=k)["8"]["result"], gate.FAIL)

    def test_c_the_larger_of_lms_and_lcap1s(self):
        r = self.rows_l()["C"]
        k_h = sum(K_STAGES.values()) / 3600
        ml = 4 * GIB
        nbytes = (6_000_000_000 - 1_500_000_000) * 20 / k_h + ml
        lcap1 = {"largest_log": max(500_000_000 * 20 / k_h, 1_500_000_000),
                 "logs_total": 500_000_000 * 20 / k_h + ml + 1_500_000_000, "bytes": nbytes,
                 "seconds": 2_500.0 * nbytes / 6_000_000_000}
        self.assertEqual(r["inputs"]["lcap1"], lcap1)
        self.assertEqual(r["inputs"]["lm"], self.rows()["C"]["value"])
        self.assertEqual(r["value"], {x: max(r["inputs"]["lm"][x], lcap1[x]) for x in lcap1})
        self.assertEqual(r["result"], gate.PASS)
        # LM's figure the larger: taken.
        p = copy.deepcopy(self.parts)
        p["manifest"]["files"][0]["size"] = 280_000_000
        r = self.rows_l(parts=p)["C"]
        self.assertEqual(r["value"]["largest_log"], r["inputs"]["lm"]["largest_log"])
        self.assertGreater(r["value"]["largest_log"], lcap1["largest_log"])
        # LCAP1's collection slower: its time taken, past the maximum.
        k = copy.deepcopy(self.kparts)
        k["timeline"]["m9"]["collection"]["seconds"] = 3_500.0
        r = self.rows_l(kparts=k)["C"]
        self.assertEqual((r["result"], r["value"]["seconds"]), (gate.FAIL, r["inputs"]["lcap1"]["seconds"]))
        self.assertLess(r["inputs"]["lm"]["seconds"], 5400)
        # L1's trace limit, never LCAP1's.
        l1 = copy.deepcopy(self.l1)
        l1["fdb_max_logs"] = "6GiB"
        r = self.rows_l(l1=l1)["C"]
        self.assertEqual(r["inputs"]["lcap1"]["logs_total"], 500_000_000 * 20 / k_h + 6 * GIB + 1_500_000_000)

    def test_c_unknowns(self):
        for name, fn in (("no collection recorded", lambda k: k["timeline"].pop("m9")),
                         ("not complete", lambda k: k["timeline"]["m9"]["collection"].update(complete=False)),
                         ("its manifest not complete", lambda k: k["manifest"].update(complete=False))):
            with self.subTest(name):
                self.assertEqual(self.changed_k(fn)["C"]["result"], gate.UNKNOWN)
        p = copy.deepcopy(self.parts)
        p["timeline"]["m9"].pop("collection")
        self.assertEqual(self.rows_l(parts=p)["C"]["result"], gate.UNKNOWN)

    def test_9_the_roots(self):
        r = self.rows_l()
        self.assertEqual(r["9"]["result"], gate.PASS)
        m_dir, k_dir = self.write()
        p = os.path.join(self.root, c3.PREFLIGHT_FILE.format(run_id=self.lcap1["run_id"]))
        pf = common.read_json(p)
        pf["checks"]["host host2"]["machine_id"] = "d" * 32
        common.atomic_write_json(p, pf)
        a, b = self.patches()
        with a, b:
            rec = gate.evaluate_l(m_dir, k_dir, self.l1, "c" * 64, self.ident)
        self.assertEqual({x["n"]: x for x in rec["rows"]}["9"]["result"], gate.UNKNOWN)
        pf["checks"]["host host2"].update(machine_id="b" * 32, free_root=1 << 30)
        common.atomic_write_json(p, pf)
        with a, b:
            rec = gate.evaluate_l(m_dir, k_dir, self.l1, "c" * 64, self.ident)
        self.assertEqual({x["n"]: x for x in rec["rows"]}["9"]["result"], gate.FAIL)

    def test_9_lcap1s_roles_two_machines(self):
        m_dir, k_dir = self.write()
        for rid in (self.lm["run_id"], self.lcap1["run_id"]):
            p = os.path.join(self.root, c3.PREFLIGHT_FILE.format(run_id=rid))
            pf = common.read_json(p)
            pf["checks"]["host host1"]["machine_id"] = "b" * 32
            common.atomic_write_json(p, pf)
        a, b = self.patches()
        with a, b:
            rec = gate.evaluate_l(m_dir, k_dir, self.l1, "c" * 64, self.ident)
        r9 = {x["n"]: x for x in rec["rows"]}["9"]
        self.assertTrue(all(v is not None for v in r9["value"].values()), r9)
        self.assertEqual(r9["result"], gate.UNKNOWN)

    def test_10_lcap1s_preflight(self):
        m_dir, k_dir = self.write()
        p = os.path.join(self.root, c3.PREFLIGHT_FILE.format(run_id=self.lcap1["run_id"]))
        pf = common.read_json(p)
        pf["checks"]["host host2"]["mem_available"] = 6e9
        common.atomic_write_json(p, pf)
        a, b = self.patches()
        with a, b:
            rec = gate.evaluate_l(m_dir, k_dir, self.l1, "c" * 64, self.ident)
        r10 = {x["n"]: x for x in rec["rows"]}["10"]
        self.assertEqual((r10["result"], r10["limit"]), (gate.FAIL, 6e9 - 2 * GIB))

    def test_10_lcap1s_peaks(self):
        r = self.rows_l()["10"]
        k_mem = 4 * 600e6 + 1.2e9 + 250e6 + 100e6 + 60e6 + 32e6 + 256 * 2 ** 20
        self.assertEqual(r["inputs"]["lcap1"], k_mem)
        self.assertEqual(r["value"], max(r["inputs"]["lm"], k_mem))

        def big(k):
            for x in k["samples"]:
                if x["target"] == "proc-fdb":
                    x["values"]["rss_bytes"]["value"] = 3e9
        self.assertEqual(self.changed_k(big)["10"]["result"], gate.FAIL)

        def low(k):
            k["samples"][0]["values"]["mem_available_bytes"]["value"] = 6e9
        self.assertEqual(self.changed_k(low)["10"]["result"], gate.FAIL)

    def test_11_stage_5_the_largest_model(self):
        r = self.rows_l()["11"]
        sv = c3.s_values(tl.R_B, c3.CAMPAIGN_L)
        dels = sv["stage4_max_new"] + sv["l0"] - sv["l1"] - sv["d1"]
        a5 = 1_300 + 3 * dels / 400.0 + cap.STAGE5_TAIL_S
        pre = self.rows()["11"]["value"]["stages_s"]
        self.assertEqual(r["inputs"]["lm"]["5"], max(pre["5"], a5))
        self.assertEqual(r["inputs"]["lcap1"]["5"], 12_000 + 75)
        self.assertEqual(r["value"]["stages_s"]["5"], max(pre["5"], a5, 12_075))
        self.assertEqual(r["result"], gate.PASS)
        # LCAP1's P2 slow: reading A above stage 5's 5 h.
        r = self.rows_l(rep=analysis(P2={"drain_rate_records_per_s": 100.0}))["11"]
        self.assertGreater(r["value"]["stages_s"]["5"], 18_000)
        self.assertEqual(r["result"], gate.FAIL)
        self.assertEqual(self.rows_l(rep=analysis(P2={"drain_rate_records_per_s": 0}))["11"]["result"], gate.UNKNOWN)

    def test_11_cap_gates_11_read(self):
        # cap.gate's reading A of LCAP1's own cohort above 5 h, L's model within.
        r = self.rows_l(rep=analysis(P2={"records_expected": 10_000_000}))["11"]
        self.assertEqual(r["inputs"]["cap_gate_11"]["result"], gate.FAIL)
        self.assertLessEqual(r["value"]["stages_s"]["5"], 18_000)
        self.assertEqual(r["result"], gate.FAIL)

    def test_11_lcap1s_stages_and_cap_gates_11(self):
        def slow(k):
            k["timeline"]["7"]["end_ms"] += 8_000_000
        r = self.changed_k(slow)
        self.assertEqual((r["11"]["result"], r["12"]["result"]), (gate.FAIL, gate.FAIL))
        self.assertEqual(r["11"]["inputs"]["cap_gate_11"]["stage5_limit_s"], 18_000)
        self.assertEqual(r["11"]["inputs"]["cap_gate_11"]["run_limit_s"], 20 * 3600)
        l1 = copy.deepcopy(self.l1)
        l1["limits"] = dict(l1.get("limits") or {}, run_seconds=50_000)
        self.assertEqual(self.rows_l(l1=l1)["11"]["result"], gate.FAIL)

    def test_11_each_part_alone(self):
        base = self.rows_l()["11"]
        # L1's stage maximum: LCAP1's own (cap.gate) still passing.
        l1 = copy.deepcopy(self.l1)
        l1["stage_max_s"] = {"3": base["value"]["stages_s"]["3"] - 1}
        r = self.rows_l(l1=l1)["11"]
        self.assertEqual((r["result"], r["inputs"]["cap_gate_11"]["result"]), (gate.FAIL, gate.PASS))
        # D19's window alone.
        whole = base["value"]["window_s"]
        with mock.patch.object(c3, "COLLECT_S7", c3.COLLECT_S7 + 22 * 3600 - whole + 1):
            r = self.rows_l()["11"]
        self.assertLessEqual(r["value"]["total_s"], r["limit"]["total_s"])
        self.assertEqual((r["result"], r["inputs"]["cap_gate_11"]["result"]), (gate.FAIL, gate.PASS))
        # LCAP1's span longer than LM's sum: the total takes it.
        lm_total = sum(base["inputs"]["lm"].values()) + gate.TRANSITIONS_S

        def gap(k):
            for st in "234567":
                for e in ("start_ms", "end_ms"):
                    k["timeline"][st][e] += 9_000_000
        r = self.changed_k(gap)["11"]
        k_total = (sum(K_STAGES.values()) + 9_000) + 150
        self.assertEqual(r["value"]["total_s"], max(lm_total, k_total))
        self.assertGreater(k_total, lm_total)
        l1 = copy.deepcopy(self.l1)
        l1["limits"] = dict(l1.get("limits") or {}, run_seconds=(lm_total + k_total) // 2)
        k = copy.deepcopy(self.kparts)
        gap(k)
        r = self.rows_l(kparts=k, l1=l1)["11"]
        self.assertEqual((r["result"], r["inputs"]["cap_gate_11"]["result"]), (gate.FAIL, gate.PASS))

    def test_13_to_15(self):
        r = self.rows_l(rep=analysis(P1={"window_s": 1_200}))
        self.assertEqual(r["13"]["result"], gate.FAIL)
        r = self.rows_l(rep=analysis(P1={"progress": {"evaluable": True, "found": False, "lower_bound": 9_000,
                                                      "last_inside_lower_bound": 9_000, "needed": 11_000}}))
        self.assertEqual(r["13a"]["result"], gate.FAIL)
        r = self.rows_l(rep=analysis(P1={"last_ack_ms": T0 + 20_000_000 - 3_000_000}))
        self.assertEqual(r["14"]["result"], gate.FAIL)
        r = self.rows_l(rep=analysis(P3={"churn_trend": {"holds": False}}))
        self.assertEqual(r["15"]["result"], gate.FAIL)
        r = self.rows_l(rep=analysis(P3={"churn_trend": {"holds": None, "reason": "r"}}))
        self.assertEqual(r["15"]["result"], gate.UNKNOWN)
        p = copy.deepcopy(self.parts)
        p["timeline"]["6"]["churn"] = {"done": False}
        self.assertEqual(self.rows_l(parts=p)["15"]["result"], gate.FAIL)

    def test_b1_b2_and_op(self):
        r = self.rows_l()
        self.assertEqual((r["B1"]["value"], r["B1"]["limit"]), (c3.planned_attempts(self.l1), 3_900_000))
        sv = c3.s_values(tl.R_B, c3.CAMPAIGN_L)
        puts = sv["l0"] + 1 + sv["stage4_max_new"] + 27_000 + 3_600 + 360 + 1_020
        self.assertEqual((r["B2"]["value"], r["B2"]["limit"]), (puts * 1024, 2 * GIB))
        l1 = copy.deepcopy(self.l1)
        l1["limits"] = dict(l1.get("limits") or {}, max_attempts=3_000_000)
        self.assertEqual(self.rows_l(l1=l1)["B1"]["result"], gate.FAIL)
        l1 = copy.deepcopy(self.l1)
        l1["limits"] = dict(l1.get("limits") or {}, max_body_bytes=puts * 1024 - 1)
        self.assertEqual(self.rows_l(l1=l1)["B2"]["result"], gate.FAIL)
        self.assertEqual(r["OP"]["value"], max(r["OP"]["inputs"]["lm"], 1e9))
        self.assertEqual(self.changed_k(lambda k: k["result"]["operator_memory"].update(bytes=3 * GIB))["OP"]["result"],
                         gate.FAIL)
        self.assertEqual(self.changed_k(lambda k: k["result"].pop("operator_memory"))["OP"]["result"], gate.UNKNOWN)


class CapLimits(unittest.TestCase):
    def test_cap_gates_11_at_ls_limits(self):
        self.assertEqual(cap.limits(tl.l_id("lcap1")), dict(cap.LIMITS, stage5=18_000, run=72_000))
        self.assertIs(cap.limits(tl.t7.c7_id("cap1")), cap.LIMITS)
        self.assertEqual(cap.LIMITS, {"13": 1200, "14": 3000, "stage5": 9000, "run": 15 * 3600})
        tl_ = lcap1_parts({})["timeline"]
        for rid, want in ((tl.l_id("lcap1"), gate.PASS), (tl.t7.c7_id("cap1"), gate.FAIL)):
            cfg = {"run_id": rid}
            with self.subTest(rid=rid):
                self.assertEqual(cap.gate(analysis(), tl_, cfg)["11"]["result"], want)


class ClaimL1(After):
    def lcap1_done(self):
        lm = self.cfg("m1")
        self.claim(lm)
        p = copy.deepcopy(self.parts)
        p["config"]["config"] = lm
        m_dir = write_lm(self.root, p)
        c3.record_verdict(lm, c3.COMPLETE, os.path.join(m_dir, "result.json"))
        a = self.approval(self.lcap1, pre_lcap1_record="/x", pre_lcap1_record_sha256="0" * 64)
        with mock.patch.object(c3, "check_pre_lcap1", lambda *x: None), \
                mock.patch.object(c3, "check_c5_scale", lambda *x: None):
            c3.claim(self.lcap1, "run", a, self.tools, "a" * 64, "2027-01-01T08:00:00+00:00", self.root)
        k = copy.deepcopy(self.kparts)
        k_dir = write_lm(self.root, dict(k, preflight={}))
        for cfg in (lm, self.lcap1):
            self.tg._preflight(self.root, cfg, mem=MEM, ev_free=110 << 30, hosts=DATA)
        c3.record_verdict(self.lcap1, c3.COMPLETE, os.path.join(k_dir, "result.json"))
        self.parts = p
        return m_dir, k_dir

    def computed(self, m_dir, k_dir):
        a, b = self.patches()
        with a, b:
            return gate.evaluate_l(m_dir, k_dir, self.l1, "c" * 64, self.ident)

    def record(self, rec, k_dir):
        raw = json.dumps(rec).encode()
        path = os.path.join(self.tmp.name, f"gate-{hashlib.sha256(raw).hexdigest()}.json")
        with open(path, "wb") as f:
            f.write(raw)
        with open(os.path.join(k_dir, "result.json"), "rb") as f:
            k_sha = hashlib.sha256(f.read()).hexdigest()
        return {"gate_record": path, "gate_record_sha256": hashlib.sha256(raw).hexdigest(), "cap_result_sha256": k_sha,
                "config_sha256": "c" * 64}

    def claim_l1(self, **extra):
        a = self.approval(self.l1, **extra)
        c3.check_approval(a, self.l1, self.tools)
        p, q = self.patches()
        with p, q:
            return c3.claim(self.l1, "run", a, self.tools, "a" * 64, "2027-01-02T07:00:00+00:00", self.root)

    def test_l1_claimed_on_the_gate_computed_again(self):
        m_dir, k_dir = self.lcap1_done()
        rec = self.computed(m_dir, k_dir)
        self.assertEqual(rec["verdict"], gate.MET)
        e = self.claim_l1(**self.record(rec, k_dir))
        self.assertEqual((e["label"], e["slot"]), ("s1", 3))

    def test_refused_unless_met_its_own_and_unchanged(self):
        m_dir, k_dir = self.lcap1_done()
        rec = self.computed(m_dir, k_dir)
        bad = copy.deepcopy(rec)
        bad["rows"][-1]["result"], bad["verdict"] = gate.FAIL, gate.NOT_MET
        edited = copy.deepcopy(rec)
        edited["rows"][0]["value"] = "x"
        cases = [(bad, "not met"), (dict(rec, rows=rec["rows"][:-1]), "not met"), (dict(rec, gate="x"), "not met"),
                 (dict(rec, s1_run_id=tl.l_id("l1", 2)), "s1_run_id"),
                 (dict(rec, s1_config_sha256="d" * 64), "s1_config_sha256"),
                 (dict(rec, m_result_sha256="0" * 64), "m_result_sha256"),
                 (dict(rec, cap_run_id=tl.l_id("lcap1", 2)), "cap_run_id"),
                 (dict(rec, campaign_record="x"), "differs from the gate computed again"),
                 (edited, "differs from the gate computed again"),
                 (dict(rec, capacity_identity={"path": self.ident, "sha256": "0" * 64}), "identity mapping differs")]
        for r, text in cases:
            with self.subTest(text=text), self.assertRaisesRegex(c3.Refused, text):
                self.claim_l1(**self.record(r, k_dir))
        x = self.record(rec, k_dir)
        for change, text in (({"gate_record_sha256": "0" * 64}, "differs from the approved one"),
                             ({"cap_result_sha256": "0" * 64}, "cap_result_sha256")):
            with self.subTest(text=text), self.assertRaisesRegex(c3.Refused, text):
                self.claim_l1(**dict(x, **change))
        # LCAP1's evidence changed after the record: computed again, not met.
        sp = os.path.join(k_dir, "samples.json")
        smp = common.read_json(sp)
        for s in smp:
            if s["target"] == "proc-controller":
                s["values"]["rss_bytes"]["value"] += 1
        common.atomic_write_json(sp, smp)
        with self.assertRaisesRegex(c3.Refused, "differs from the gate computed again"):
            self.claim_l1(**x)
        self.assertEqual(list(self.by()), ["m1", "cap1"])

    def test_the_recomputation_takes_the_mappings_bytes_and_the_ledgers_lcap1(self):
        m_dir, k_dir = self.lcap1_done()
        x = self.record(self.computed(m_dir, k_dir), k_dir)
        seen, real = [], gate.evaluate_l

        def spy(*a, **kw):
            seen.append((a[4:], kw))
            return real(*a, **kw)
        with mock.patch.object(gate, "evaluate_l", spy):
            self.claim_l1(**x)
        with open(self.ident, "rb") as f:
            self.assertEqual(seen, [((self.ident, f.read()), {"cap_run_id": self.lcap1["run_id"]})])

    def test_the_mappings_path_absolute(self):
        m_dir, k_dir = self.lcap1_done()
        rec = self.computed(m_dir, k_dir)
        rec["capacity_identity"] = dict(rec["capacity_identity"], path="identity.json")
        with self.assertRaisesRegex(c3.Refused, "names no capacity identity mapping"):
            self.claim_l1(**self.record(rec, k_dir))

    def test_refused_on_the_claims_own_memory(self):
        m_dir, k_dir = self.lcap1_done()
        x = self.record(self.computed(m_dir, k_dir), k_dir)
        with mock.patch.object(gate, "own_peak_rss", lambda: gate.OPERATOR_MAX + 1), \
                self.assertRaisesRegex(c3.Refused, "operator's memory"):
            self.claim_l1(**x)
        with mock.patch.object(gate, "own_peak_rss", lambda: gate.OPERATOR_MAX):
            self.assertEqual(self.claim_l1(**x)["label"], "s1")

    def test_lcap1_recorded_not_complete(self):
        m_dir, k_dir = self.lcap1_done()
        x = self.record(self.computed(m_dir, k_dir), k_dir)
        k, real = self.lcap1["run_id"], c3.verdict
        a = self.approval(self.l1, **x)
        with mock.patch.object(c3, "verdict", lambda e, r: c3.INCOMPLETE if r == k else real(e, r)), \
                self.assertRaisesRegex(c3.Refused, "Complete LCAP1"):
            c3.check_gate_l(self.entries(), a, self.l1["run_id"], self.l1)

    def test_l1_needs_a_complete_lcap1(self):
        lm = self.cfg("m1")
        self.claim(lm)
        c3.record_verdict(lm, c3.COMPLETE, os.path.join(write_lm(self.root, dict(self.parts, config={"config": lm})),
                                                        "result.json"))
        with mock.patch.object(c3, "check_slot", lambda entries, rid, command, revised=False: 2), \
                self.assertRaisesRegex(c3.Refused, "Complete LCAP1"):
            self.claim_l1(gate_record="/x", gate_record_sha256="0" * 64, cap_result_sha256="0" * 64)


if __name__ == "__main__":
    unittest.main()
