"""r110-l's check before LCAP1 (docs/verification/r110-l-plan.md §5, L-T8a;
r110-next-plan.md §15 "2026-12-26, L-T8a"): its rows from LM's evidence
with L's values at LM's R_b and LCAP1's configuration, anything unknown not
met; LCAP1's approval naming its record and the claim computing it again;
the operator's memory the driver records. Local tests only, never a host
measurement: LM's evidence written here, each row's inputs chosen."""

import copy
import hashlib
import json
import os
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
                            "manifest_complete": True}},
        "samples": smp, "ledger": led,
        "result": {"outcome": c3.COMPLETE, "kind": "m", "measurements": meas,
                   "operator_memory": {"bytes": 20_000_000}},
        "manifest": {"complete": True, "attempt": 1, "files": [{"path": "run/logs/gateway0.log", "size": 100_000_000}]},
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
    os.makedirs(os.path.join(d, "hostio"), exist_ok=True)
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
        self.assertEqual([r[n]["result"] for n in ("7", "B3", "E")], [gate.UNKNOWN] * 3)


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

    def test_l1_still_never_claimed(self):
        self.lm_done()
        with mock.patch.object(c3, "check_slot", lambda entries, rid, command, revised=False: 2), \
                self.assertRaisesRegex(c3.Refused, "L-T8b"):
            self.claim(self.raw("s1"), gate_record="/x", gate_record_sha256="0" * 64, cap_result_sha256="0" * 64)


if __name__ == "__main__":
    unittest.main()
