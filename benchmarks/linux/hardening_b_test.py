"""Local tests of the post-0.2.1 hardening driver (no host): hardening-b.py,
hardening-b-client.py and hardening-proxy.py.

  python3 -I benchmarks/linux/hardening_b_test.py -v
"""

import importlib.util
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SOURCES = HERE.parent.parent / "crates"


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, HERE / file)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


hb = load("hardening_b", "hardening-b.py")
cl = load("hardening_b_client", "hardening-b-client.py")
px = load("hardening_proxy", "hardening-proxy.py")


class Placement(unittest.TestCase):
    # Values computed with a standalone copy of arca_lake_placement::id_salt
    # (crates/placement/src/lib.rs at 34ebcc30), compiled with rustc.
    VECTORS = [("00" * 16, 0), ("ff" * 16, 0),
               ("01a228c81de671708bc76a2ba956433b", 4407938481256638588),
               ("000102030405060708090a0b0c0d0e0f", 10215056129668598477)]

    def test_id_salt_matches_the_rust_function(self):
        for h, v in self.VECTORS:
            self.assertEqual(hb.id_salt(bytes.fromhex(h)), v, h)

    def test_the_target_group_is_the_pool_sorted_by_id(self):
        g = "000102030405060708090a0b0c0d0e0f"  # salt % 2 == 1, % 3 == 2
        self.assertEqual(hb.expected_target(g, [9, 4]), 9)
        self.assertEqual(hb.expected_target(g, [4, 9]), 9)
        self.assertEqual(hb.expected_target(g, [7, 4, 9]), 9)
        self.assertEqual(hb.expected_target("01a228c81de671708bc76a2ba956433b", [9, 4]), 4)
        self.assertEqual(hb.tier_move_index(bytes(16), 0), 0)

    def test_the_per_generation_table(self):
        g1, g2 = "01a228c81de671708bc76a2ba956433b", "000102030405060708090a0b0c0d0e0f"
        gens = {"b2/m0": g2, "b2/s00": g1}
        chunks = {"b2/s00": 1, "b2/m0": 3}
        expected = {k: hb.expected_target(g, [4, 9]) for k, g in gens.items()}
        self.assertEqual(expected, {"b2/s00": 4, "b2/m0": 9})
        rows = hb.generation_table(gens, chunks, expected, {"b2/s00": {0: 4}, "b2/m0": {0: 9, 1: 9, 2: 9}})
        self.assertEqual([r["key"] for r in rows], ["b2/m0", "b2/s00"])
        self.assertTrue(all(r["match"] for r in rows))
        self.assertEqual(rows[0], {"key": "b2/m0", "generation": g2, "chunks": 3, "expected": 9,
                                   "observed": {"0": 9, "1": 9, "2": 9}, "match": True})
        json.dumps(rows)  # stored with the evidence as JSON
        bad = hb.generation_table(gens, chunks, expected, {"b2/s00": {0: 9}, "b2/m0": {0: 9, 2: 9}})
        self.assertEqual([r["match"] for r in bad], [False, False])  # a chunk not observed; another group

    def test_unique_members(self):
        self.assertEqual(hb.unique_members({5: [1, 2, 3], 6: [4, 1, 2]}), {5: 3, 6: 4})
        self.assertEqual(hb.unique_members({5: [1, 2], 6: [1, 2]}), {})


class Envelope(unittest.TestCase):
    def test_free_space_floor(self):
        self.assertEqual(hb.free_floor(32 * hb.GIB), 10 * hb.GIB)
        self.assertEqual(hb.free_floor(119 * hb.GIB), int(0.2 * 119 * hb.GIB))
        self.assertEqual(hb.floor_problems({"b": (32 * hb.GIB, 23 * hb.GIB)}), [])
        self.assertEqual(len(hb.floor_problems({"a": (32 * hb.GIB, 9 * hb.GIB)})), 1)
        self.assertEqual(len(hb.floor_problems({"c": (119 * hb.GIB, 20 * hb.GIB)})), 1)

    def test_limits_stop_the_scenario(self):
        e = hb.Envelope()
        e.check()
        e.attempts = hb.MAX_HTTP_ATTEMPTS + 1
        with self.assertRaises(hb.Abort):
            e.check()
        e = hb.Envelope()
        e.writes = hb.MAX_WRITE_BYTES + 1
        with self.assertRaises(hb.Abort):
            e.check()
        e = hb.Envelope()
        e.t0 -= hb.MAX_SECONDS + 1
        with self.assertRaises(hb.Abort):
            e.check()
        e = hb.Envelope()
        e.stop_reason = "host b: boot id changed"
        with self.assertRaises(hb.Abort):
            e.check()


class Parsing(unittest.TestCase):
    def test_metrics(self):
        text = ("# HELP x y\n# TYPE arca_gateway_cache_cleanup_failed_total counter\n"
                "arca_gateway_cache_cleanup_failed_total 2\n"
                'arca_controller_cache_evicted_total{tier="fast"} 3\n'
                'arca_controller_cache_evicted_total{tier="slow"} 1\n')
        m = hb.parse_metrics(text, ("arca_gateway_cache_cleanup_failed_total", "arca_controller_cache_evicted_total",
                                    "arca_gateway_cache_cleanup_refused_total"))
        self.assertEqual(m, {"arca_gateway_cache_cleanup_failed_total": 2.0, "arca_controller_cache_evicted_total": 4.0,
                             "arca_gateway_cache_cleanup_refused_total": None})

    def test_log_reports(self):
        log = ("2026-11-30T01:00:00Z  INFO arca_lake_controller::process: evict pass tier=fast r=EvictReport { "
               "usage_before: 4194304, usage_after: 1048576, evicted: 3, skipped_pinned: 0, delete_failures: 2, "
               "over_watermark: false }\n"
               "2026-11-30T01:00:05Z  INFO arca_lake_controller::process: reconcile pass deleted=3 unreachable=0\n"
               "2026-11-30T01:00:09Z  INFO arca_lake_controller::process: reconcile pass deleted=1 unreachable=0\n"
               "2026-11-30T01:00:10Z  INFO arca_lake_controller::process: tiering pass r=TieringReport { "
               "examined: 24, promoted_chunks: 0, demoted_chunks: 36, skipped_chunks: 0, errors: 0, last: None, "
               "reached_end: true, policy_changed: false }\n")
        self.assertEqual(hb.evict_reports(log), [(3, 2)])
        self.assertEqual(hb.reconcile_deleted(log), 4)
        self.assertEqual(hb.tiering_reports(log), [(36, 0)])

    def test_verify_object_chunks(self):
        out = ("object hb/b2/m0 version null generation 01a2 multipart false chunks 3 verdict Degraded\n"
               "  part None chunk 0 id 01a2 group 5 good 2/3 need 2 affected [2@node6:Unreachable]\n"
               "  part None chunk 2 id 01a2 group 5 good 2/3 need 2 affected [2@node6:Unreachable]\n")
        self.assertEqual(hb.not_whole_groups(out, "b2/m0", "hb"), {0: 5, 2: 5})
        self.assertIsNone(hb.not_whole_groups("error: not found\n", "b2/m0", "hb"))

    def test_task_lines(self):
        out = ('task group 2 chunk 01a2 reason ChecksumMismatch state Detected attempts 1 next_attempt_ms 5 '
               'created_ms 4 last_error Some("write failed: Internal error: B3M1 upstream <redacted> closed")\n'
               'task group 2 chunk 01a3 reason ChecksumMismatch state Detected attempts 0 next_attempt_ms 5 '
               'created_ms 4 last_error None\n')
        self.assertEqual(hb.parse_task_lines(out),
                         [(2, "01a2", 1, "write failed: Internal error: B3M1 upstream <redacted> closed"),
                          (2, "01a3", 0, None)])


class Counters(unittest.TestCase):
    def s(self, pid, start, value):
        return {"pid": pid, "start": start, "metrics": {"c": value}}

    def test_a_restart_is_never_read_as_no_increment(self):
        self.assertEqual(hb.counter_delta(self.s(10, 5, 1), self.s(10, 5, 3), "c"), 2)
        self.assertIsNone(hb.counter_delta(self.s(10, 5, 1), self.s(11, 9, 0), "c"))
        self.assertIsNone(hb.counter_delta(self.s(10, 5, 1), self.s(10, 6, 1), "c"))  # pid reused
        self.assertIsNone(hb.counter_delta(self.s(10, 5, 1), self.s(10, 5, None), "c"))

    def test_judged_headers(self):
        h = {"etag": '"a"', "content-length": "5", "content-type": "t", "x-amz-meta-b2": "v",
             "last-modified": "x"}
        same = {"status": 200, "headers": dict(h)}
        self.assertFalse(hb.headers_differ(same, {"status": 200, "headers": {**h, "last-modified": "y"}}))
        self.assertTrue(hb.headers_differ(same, {"status": 200, "headers": {**h, "etag": '"b"'}}))
        self.assertTrue(hb.headers_differ(same, {"status": 200, "headers": {k: v for k, v in h.items()
                                                                            if k != "x-amz-meta-b2"}}))
        self.assertTrue(hb.headers_differ(same, {"status": 404, "headers": h}))


class B3Messages(unittest.TestCase):
    def setUp(self):
        self.msgs = hb.b3_messages()
        self.by = {m["id"]: m for m in self.msgs}

    def stored(self, body, code="Internal error"):
        return f"write failed: {code}: {body}"

    def test_each_class_and_the_judge(self):
        self.assertEqual(len(self.msgs), 10)
        self.assertEqual(len({m["text"].split()[0] for m in self.msgs if m["id"] != "M7"}), 9)
        ok = {
            "M1": "B3M1 upstream <redacted> closed the stream",
            "M2": "B3M2 peer <redacted> reset",
            "M3": "B3M3 connect [<redacted>]:9611 refused",
            "M4": "B3M4 peer [<redacted>] refused",
            "M5": "B3M5 denied for <redacted>",
            "M6": "B3M6 denied for <redacted>",
        }
        for i, body in ok.items():
            self.assertEqual(hb.judge_b3_text(self.by[i], self.stored(body))[0], True, i)
            self.assertIs(hb.match_message(self.msgs, self.stored(body)), self.by[i], i)
        # The identifier kept, in any case, fails; so does no <redacted>.
        m1 = self.by["M1"]
        self.assertFalse(hb.judge_b3_text(m1, self.stored(m1["text"]))[0])
        self.assertFalse(hb.judge_b3_text(m1, self.stored(m1["text"].upper().replace("B3M1", "B3M1")))[0])
        self.assertFalse(hb.judge_b3_text(m1, self.stored("B3M1 upstream closed the stream"))[0])
        # Fixed reason, ordinary text, bound, limits.
        self.assertTrue(hb.judge_b3_text(self.by["M7"], self.stored("incarnation rejected", "Some requested entity "
                                                                    "was not found"))[0])
        self.assertIs(hb.match_message(self.msgs, self.stored("incarnation rejected")), self.by["M7"])
        self.assertFalse(hb.judge_b3_text(self.by["M7"], self.stored(self.by["M7"]["text"]))[0])
        self.assertTrue(hb.judge_b3_text(self.by["M8"], self.stored(self.by["M8"]["text"]))[0])
        self.assertFalse(hb.judge_b3_text(self.by["M8"], self.stored("B3M8 segment <redacted> failed"))[0])
        long_ok = "B3M9 " + " ".join(["part1 <redacted> <redacted>"] * 9)
        self.assertTrue(hb.judge_b3_text(self.by["M9"], self.stored(long_ok[:256]))[0])
        self.assertFalse(hb.judge_b3_text(self.by["M9"], self.stored("B3M9 " + "x" * 300))[0])
        self.assertIsNone(hb.judge_b3_text(self.by["M10"], self.stored(self.by["M10"]["text"]))[0])
        self.assertFalse(hb.judge_b3_text(m1, "not a write failure")[0])
        self.assertIsNone(hb.match_message(self.msgs, self.stored("tcp connect error: Connection refused")))

    def test_the_messages_carry_their_classes(self):
        texts = {m["id"]: m["text"] for m in self.msgs}
        self.assertIn(".example", texts["M1"])
        self.assertNotRegex(self.by["M2"]["identifiers"][0], r"\d")
        self.assertRegex(texts["M3"], r"\[[0-9a-f:]+\]:\d+")
        self.assertRegex(texts["M4"], r"\[[a-f:]+\] ")
        self.assertIn("@", texts["M5"])
        self.assertGreater(len(texts["M9"].encode()), 400)
        self.assertEqual(self.by["M7"]["code"], 9)  # FAILED_PRECONDITION
        self.assertTrue(all(m["code"] == 13 for m in self.msgs if m["id"] != "M7"))  # INTERNAL, not retried


class Ledger(unittest.TestCase):
    def test_three_attempts_then_refused(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "sub" / "ledger.json"
            self.assertEqual([hb.ledger_claim(p, "b1", f"r{i}", "t") for i in range(3)], [1, 2, 3])
            self.assertEqual(hb.ledger_claim(p, "b2", "x", "t"), 1)  # per scenario
            with self.assertRaises(hb.Refused):
                hb.ledger_claim(p, "b1", "r3", "t")
            data = json.loads(p.read_text())
            self.assertEqual([r["run_id"] for r in data["b1"]], ["r0", "r1", "r2"])  # the refusal is not recorded


class Processes(unittest.TestCase):
    def test_unknown_processes(self):
        known = hb.parse_pidfiles("10 500\n11 501\nnot a pid\n12\n")
        self.assertEqual(known, {(10, 500), (11, 501)})
        procs = [[10, 500, False, "ours"], [11, 999, False, "pid reused"], [20, 7, True, "driver command"],
                 [21, 8, False, "someone else"]]
        self.assertEqual([p[3] for p in hb.unknown_processes(procs, known)], ["pid reused", "someone else"])
        self.assertEqual(len(hb.unknown_processes(procs, known, marker_ok=False)), 3)

    def test_a_leftover_product_process_is_unknown(self):
        # n-k0 restarted after a failed stop: the pid file names the new
        # process; the old one carries no marker (started with env -u).
        known = hb.parse_pidfiles("30 900\n")
        procs = [[30, 900, False, "arca-lake storage-node (new)"], [17, 400, False, "arca-lake storage-node (old)"],
                 [31, 950, True, "python3 -I - (the driver's listing)"]]
        self.assertEqual([p[0] for p in hb.unknown_processes(procs, known)], [17])

    def test_started_processes_do_not_inherit_the_marker(self):
        with tempfile.TemporaryDirectory() as d:
            run = Path(d) / "run-x"
            (run / "logs").mkdir(parents=True)
            cmd = hb.start_sh(str(run), "n-k0", "sh -c 'echo marker=${%s:-unset} other=$OTHER'" % hb.DRIVER_ENV,
                              env="OTHER=kept", proc=str(Path(d) / "proc"))
            self.assertIn(f"env -u {hb.DRIVER_ENV} ", cmd)
            subprocess.run(["sh", "-c", f"export {hb.DRIVER_ENV}=run-x; {cmd}"], check=True)
            log = run / "logs" / "n-k0.log"
            for _ in range(50):
                if "marker=" in log.read_text():
                    break
                time.sleep(0.1)
            self.assertIn("marker=unset other=kept", log.read_text())
            self.assertRegex((run / "n-k0.pid").read_text(), r"^\d+")

    def test_own_checks_pid_start_time_and_command_line(self):
        with tempfile.TemporaryDirectory() as d:
            proc, run = Path(d) / "proc", Path(d) / "run-x"
            run.mkdir()
            rest = ["S"] + [str(n) for n in range(4, 53)]
            rest[22 - 3] = "777"  # field 22: start time

            def fake(pid, cmd):
                (proc / str(pid)).mkdir(parents=True)
                (proc / str(pid) / "stat").write_text(f"{pid} (arca lake) " + " ".join(rest) + "\n")
                (proc / str(pid) / "cmdline").write_bytes(cmd.encode().replace(b" ", b"\0"))
            fake(41, f"arca-lake storage-node --dir {run}/n-k0")
            fake(42, "something else")
            cases = {"ok": "41 777", "start": "41 778", "cmdline": "42 777", "gone": "43 777", "empty": ""}
            for name, line in cases.items():
                (run / f"{name}.pid").write_text(line + "\n")
            got = {}
            for name in cases:
                p = subprocess.run(["sh", "-c", f"{hb.own_sh(str(run), str(proc))}own {run}/{name}.pid && echo $q"],
                                   capture_output=True, text=True)
                got[name] = (p.returncode, p.stdout.strip())
            self.assertEqual(got["ok"], (0, "41"))
            for name in ("start", "cmdline", "gone", "empty"):
                self.assertNotEqual(got[name][0], 0, name)


class Sequencing(unittest.TestCase):
    """B1 C cases: evict passes at 0 and 150 s, health passes every 60 s,
    all from the leader's start."""

    def slots(self, evict_at=150.0, drift=0.0):
        out = {}
        for k in range(1, 3):
            t = k * (60 + drift)
            out[t] = hb.fault_slot(t, evict_at, 60, t + 1, lead=hb.FAULT_LEAD)
        return out

    def test_the_fault_goes_after_the_last_health_pass_before_the_evict_pass(self):
        self.assertEqual(self.slots(), {60: "wait", 120: "apply"})
        self.assertEqual(list(self.slots(drift=2).values()), ["wait", "apply"])

    def test_the_first_evict_pass_deletes_nothing(self):
        # b1-2 (2026-11-30): the read-backs had refilled the cache to 4
        # copies; on a build with #90 the first pass is a fenced no-op.
        self.assertTrue(hb.first_pass_ok(4, 4, 1.0, True)[0])
        self.assertTrue(hb.first_pass_ok(2, 2, 0.0, True)[0])  # below the watermark, any build
        self.assertTrue(hb.first_pass_ok(3, 4, 1.0, True)[0])  # a population still in flight
        self.assertFalse(hb.first_pass_ok(4, 4, 0.0, True)[0])  # not fenced (a build without #90)
        self.assertFalse(hb.first_pass_ok(4, 4, None, True)[0])  # no such counter
        self.assertFalse(hb.first_pass_ok(4, 1, 1.0, True)[0])  # copies went
        self.assertFalse(hb.first_pass_ok(4, 4, 1.0, False)[0])  # cleanup counters moved
        self.assertFalse(hb.first_pass_ok(None, 4, 1.0, True)[0])

    def test_missed_and_edges(self):
        self.assertEqual(hb.fault_slot(140, 150, 60, 141, lead=20), "missed")  # too close, next health after it
        self.assertEqual(hb.fault_slot(120, 150, 60, 135, lead=20), "missed")  # observed too late
        self.assertEqual(hb.fault_slot(95, 150, 60, 96, lead=20), "missed")  # 155 < 150 + 10, no later slot
        self.assertEqual(hb.fault_slot(100, 150, 60, 101, lead=20), "apply")  # 160 = 150 + 10: admitted
        self.assertEqual(hb.fault_slot(10, 150, 60, 11, lead=20), "wait")

    def test_labeled_metrics(self):
        text = ('# TYPE arca_controller_passes_total counter\n'
                'arca_controller_passes_total{task="evict"} 2\n'
                'arca_controller_passes_total{task="health"} 7\n'
                'arca_controller_pass_running_since_seconds{task="evict"} 0\n')
        self.assertEqual(hb.labeled(text, "arca_controller_passes_total", "task", "health"), 7.0)
        self.assertEqual(hb.labeled(text, "arca_controller_passes_total", "task", "evict"), 2.0)
        self.assertEqual(hb.labeled(text, "arca_controller_pass_running_since_seconds", "task", "evict"), 0.0)
        self.assertIsNone(hb.labeled(text, "arca_controller_passes_total", "task", "gc"))

    def test_fence_status(self):
        out = ("record generation 6 open leader_token 3 changed_ms 9 reason opened by the leader of term 3\n"
               "node 1 generation 6 open\n"
               "nodes 8 at the record's generation and state 8 other 0\n")
        self.assertEqual(hb.parse_fence(out), {"generation": 6, "open": True, "hold": False, "nodes_at": 8,
                                               "nodes_other": 0})
        closed = hb.parse_fence("record generation 7 closed operator_hold leader_token 0 changed_ms 9 reason x\n")
        self.assertEqual((closed["open"], closed["hold"], closed["nodes_at"]), (False, True, None))
        self.assertIsNone(hb.parse_fence("error: unreachable\n"))

    @unittest.skipUnless((SOURCES / "protocol/src/client.rs").is_file(),
                         "needs the repository's crates/ sources (run from a full checkout)")
    def test_refusal_texts_are_the_codes(self):
        # The two refusal paths B1 tells apart, as the code words them.
        client = (SOURCES / "protocol/src/client.rs").read_text()
        node = (SOURCES / "storage-node/src/service.rs").read_text()
        self.assertIn(hb.LOCAL_REFUSAL, client)
        self.assertIn('"' + hb.NODE_REFUSAL + " {}", node)


class Setup(unittest.TestCase):
    def test_both_hosts_get_the_same_cluster_file(self):
        # b1-1 (2026-11-30): HOST_C's was written empty, and its controller
        # and gateway exited with "empty cluster file".
        calls = []
        saved = (hb.ssh, dict(hb.ROOT), dict(hb.ADDR), hb.RUN_ID)
        hb.ssh = lambda h, cmd, timeout=120, check=False, input=None: calls.append((h, cmd, input)) or (0, "", "")
        hb.ROOT.update({"b": "/r/b", "c": "/r/c"})
        hb.ADDR.update({"b": "192.0.2.1", "c": "192.0.2.2"})
        hb.RUN_ID = "b1-2"
        try:
            hb.write_cluster_files()
        finally:
            hb.ssh, root, addr, hb.RUN_ID = saved
            hb.ROOT.clear(), hb.ROOT.update(root), hb.ADDR.clear(), hb.ADDR.update(addr)
        self.assertEqual([c[0] for c in calls], ["b", "c"])
        self.assertTrue(all(c[1].endswith("/run-b1-2/fdb.cluster") for c in calls))
        self.assertEqual(calls[0][2], calls[1][2])
        at = "@"  # put together here: no literal cluster string in a public file
        self.assertEqual(calls[0][2], "hb:b12" + at + "192.0.2.1:4710:tls\n")

    def test_the_bucket_name_is_valid_for_s3(self):
        # b1-1 analysis: "hb" (2 characters) is refused with InvalidBucketName.
        self.assertTrue(hb.valid_bucket(hb.BUCKET))
        self.assertFalse(hb.valid_bucket("hb"))
        self.assertFalse(hb.valid_bucket("Hardening"))
        self.assertFalse(hb.valid_bucket("-ab"))
        self.assertFalse(hb.valid_bucket("a" * 64))
        source = (HERE / "hardening-b.py").read_text()
        self.assertNotIn('"hb"', source)
        self.assertNotIn("--bucket hb ", source)
        self.assertNotIn('"hb"', (HERE / "hardening-b-client.py").read_text())


class BetweenCases(unittest.TestCase):
    @staticmethod
    def ctl(pid, evict, evicted=0.0, refused=0.0):
        return {"pid": pid, "start": 7, "passes": {"evict": evict, "health": 3},
                "metrics": {"arca_controller_cache_evicted_total": evicted,
                            "arca_controller_cleanup_refused_total": refused,
                            "arca_controller_cleanup_failed_total": 0.0}}

    def test_c_controllers_run_no_evict_pass_between_cases(self):
        end = {"ctl-1": self.ctl(10, 2), "ctl-2": self.ctl(11, None)}
        self.assertTrue(hb.quiet_between(end, {"ctl-1": self.ctl(10, 2), "ctl-2": self.ctl(11, None)}, "c")[0])
        ok, why = hb.quiet_between(end, {"ctl-1": self.ctl(10, 3), "ctl-2": self.ctl(11, None)}, "c")
        self.assertFalse(ok)
        self.assertIn("ctl-1 ran an evict pass", why)
        ok, why = hb.quiet_between(end, {"ctl-1": self.ctl(12, 2), "ctl-2": self.ctl(11, None)}, "c")
        self.assertFalse(ok)
        self.assertIn("not the same process", why)

    def test_setup_controllers_pass_but_evict_nothing(self):
        end = {"ctl-1": self.ctl(10, 40), "ctl-2": self.ctl(11, None)}
        self.assertTrue(hb.quiet_between(end, {"ctl-1": self.ctl(10, 47), "ctl-2": self.ctl(11, None)}, "setup")[0])
        ok, why = hb.quiet_between(end, {"ctl-1": self.ctl(10, 47, evicted=1.0), "ctl-2": self.ctl(11, None)},
                                   "setup")
        self.assertFalse(ok)
        self.assertIn("arca_controller_cache_evicted_total", why)
        self.assertFalse(hb.quiet_between(end, {"ctl-1": self.ctl(10, 47, refused=1.0),
                                                "ctl-2": self.ctl(11, None)}, "setup")[0])

    def test_population_outcome(self):
        self.assertEqual(hb.population_outcome({"populated": 4, "rejected": 9}, {"populated": 5, "rejected": 9}),
                         "populated")
        self.assertEqual(hb.population_outcome({"populated": 4, "rejected": 9}, {"populated": 4, "rejected": 10}),
                         "rejected")
        self.assertIsNone(hb.population_outcome({"populated": 4, "rejected": 9}, {"populated": 4, "rejected": 9}))
        self.assertIsNone(hb.population_outcome({"populated": None, "rejected": None}, {}))

    def test_a_new_leader_is_another_lease_holder(self):
        at = "@"  # holder strings are <id>@<instance>; put together here (sanitizer)
        old = f"ctl-1{at}aa"
        live = lambda holder: {"holder": holder.split(at)[0], "holder_full": holder,  # noqa: E731
                               "lease_until_ms": 2_000_000}
        self.assertIsNone(hb.new_leader(old, live(f"ctl-1{at}aa"), 1000))  # the killed one's lease, still live
        self.assertEqual(hb.new_leader(old, live(f"ctl-1{at}bb"), 1000), "ctl-1")  # the restarted ctl-1
        self.assertEqual(hb.new_leader(old, live(f"ctl-2{at}cc"), 1000), "ctl-2")
        self.assertIsNone(hb.new_leader(old, {**live(f"ctl-2{at}cc"), "lease_until_ms": 999_000}, 1000))  # expired
        self.assertIsNone(hb.new_leader(old, None, 1000))
        self.assertEqual(hb.new_leader(None, live(f"ctl-2{at}cc"), 1000), "ctl-2")

    def test_stop_reports_a_sigkill(self):
        # alive() at entry, after the TERM wait, after the KILL
        state = {"alive": [True, True, False], "signals": []}
        saved = (hb.alive, hb.signal, hb.time.sleep)
        hb.alive = lambda h, n: state["alive"].pop(0)
        hb.signal = lambda h, n, sig: state["signals"].append(sig)
        hb.time.sleep = lambda d: None
        try:
            self.assertEqual(hb.stop("b", "ctl-1", secs=0), "KILL")
            state["alive"] = [True, False, False, False]  # entry, the wait loop, two checks
            self.assertEqual(hb.stop("b", "ctl-1", secs=5), "TERM")
            state["alive"] = [False]
            self.assertEqual(hb.stop("b", "ctl-1"), "not running")
        finally:
            hb.alive, hb.signal, hb.time.sleep = saved
        self.assertEqual(state["signals"], ["TERM", "KILL", "TERM"])


class Attribution(unittest.TestCase):
    def test_task_passes(self):
        text = ('arca_controller_passes_total{task="evict"} 2\n'
                'arca_controller_passes_total{task="stripe-repair"} 5\n'
                'arca_controller_pass_last_seconds{task="evict"} 0.1\n')
        self.assertEqual(hb.task_passes(text), {"evict": 2, "stripe-repair": 5})

    def test_a_running_sender_is_named(self):
        text = ('arca_controller_pass_running_since_seconds{task="evict"} 0\n'
                'arca_controller_pass_running_since_seconds{task="reconcile"} 1796035245\n'
                'arca_controller_pass_running_since_seconds{task="gc"} 0\n'
                'arca_controller_pass_running_since_seconds{task="health"} 1796035245\n')
        running = hb.task_running(text)
        self.assertEqual(running["reconcile"], 1796035245)
        self.assertEqual(hb.senders_running(running), ["reconcile"])  # health is not a sender
        self.assertEqual(hb.senders_running({"evict": 5, "gc": 0}), [])
        self.assertEqual(hb.senders_running({}), [])  # never ran: nothing running

    def test_only_an_exact_match_with_a_clean_window_passes(self):
        self.assertTrue(hb.attribute_k0_refusals(3, 3, {"evict": 1, "health": 0})[0])
        self.assertFalse(hb.attribute_k0_refusals(4, 3, {"evict": 1})[0])  # unattributed extra
        self.assertFalse(hb.attribute_k0_refusals(2, 3, {"evict": 1})[0])
        ok, why = hb.attribute_k0_refusals(4, 3, {"evict": 1, "reconcile": 1})
        self.assertFalse(ok)
        self.assertIn("reconcile", why)
        self.assertFalse(hb.attribute_k0_refusals(3, 3, {"evict": 1, "reclaim": 1})[0])  # even when equal
        self.assertFalse(hb.attribute_k0_refusals(None, 3, {"evict": 1})[0])

    def test_quiet_controllers_run_every_sender_at_the_long_interval(self):
        saved = dict(hb.ROOT)
        hb.ROOT.update({"b": "/r/b", "c": "/r/c"})
        try:
            quiet = hb.ctl_cmd("ctl-1", "b1", 0.5, 0.25, hb.C_EVICT, hb.C_HEALTH, quiet=True)
            normal = hb.ctl_cmd("ctl-1", "b1")
        finally:
            hb.ROOT.clear()
            hb.ROOT.update(saved)
        for t in hb.K0_SENDERS:
            self.assertEqual(quiet.count(f"--{t}-interval-secs "), 1, t)
            self.assertIn(f"--{t}-interval-secs {hb.QUIET}", quiet)
        self.assertIn("--evict-interval-secs 150", quiet)
        self.assertIn("--health-interval-secs 60", quiet)
        self.assertEqual(normal.count("--reconcile-interval-secs 30"), 1)
        self.assertNotIn(f"--gc-interval-secs {hb.QUIET}", normal)


class B3Sequencing(unittest.TestCase):
    def setUp(self):
        self.msgs = hb.b3_messages()
        self.by = {m["id"]: m for m in self.msgs}

    def test_a_stored_class_is_no_longer_served(self):
        stored = ["write failed: Internal error: B3M1 upstream <redacted> closed the stream",
                  "write failed: Some requested entity was not found: incarnation rejected",
                  "write failed: Internal error: tcp connect error"]
        left = [m["id"] for m in hb.remaining_messages(self.msgs, stored)]
        self.assertEqual(left, ["M2", "M3", "M4", "M5", "M6", "M8", "M9", "M10"])
        self.assertEqual(hb.remaining_messages(self.msgs, []), self.msgs)

    def test_labels(self):
        pc = {"M1": {"verdict": "PASS"}, "M2": {"verdict": "NOT RUN"}, "M10": {"verdict": "RECORDED"},
              "M9": {"verdict": "PASS"}}
        self.assertEqual(hb.b3_label(pc), ("PASS", "PASS for M1,M9; NOT RUN for M2"))
        pc["M3"] = {"verdict": "FAIL"}
        self.assertEqual(hb.b3_label(pc), ("FAIL", "FAIL for M3; PASS for M1,M9; NOT RUN for M2"))
        self.assertEqual(hb.b3_label({"M1": {"verdict": "NOT RUN"}}), ("NOT RUN", "NOT RUN for M1"))

    def test_checksum_tasks(self):
        out = ("task group 2 chunk 01a2 reason ChecksumMismatch state Detected attempts 0 next_attempt_ms 5 "
               "created_ms 4 last_error None\n"
               "task group 2 chunk 01a3 reason Unreachable state Detected attempts 0 next_attempt_ms 5 "
               "created_ms 4 last_error None\n"
               "task group 2 chunk 01a4 reason ChecksumMismatch state Detected attempts 2 next_attempt_ms 5 "
               "created_ms 4 last_error None\n")
        self.assertEqual(hb.checksum_tasks(out), {"01a2": 0, "01a4": 2})


class Client(unittest.TestCase):
    def test_ops_are_paced_and_counted(self):
        class Fake:
            calls = []

            @staticmethod
            def body_for(seed, size):
                return b"x" * size

            @staticmethod
            def call(gw, method, path, body=None, keep_body=False, headers=None, timeout=60):
                Fake.calls.append((method, path, headers))
                return 200, "ab" * 32, 3, "http", None, {"body": b"", "headers": {"etag": '"e"', "x-amz-meta-b2": "v"}}

        clock = {"t": 0.0}
        slept = []

        def sleep(d):
            slept.append(d)
            clock["t"] += d
        ops = [{"op": "put", "key": "k", "size": 4, "seed": "s", "meta": {"b2": "v"}, "ctype": "t"},
               {"op": "get", "key": "k"}, {"op": "head", "key": "k"}, {"op": "mkbucket", "bucket": "hb"}]
        res, attempts = cl.run_ops(Fake, ("gw", "h", 1), ops, "hb", rate=20, sleep=sleep, clock=lambda: clock["t"])
        self.assertEqual(attempts, 4)
        self.assertEqual([c[0] for c in Fake.calls], ["PUT", "GET", "HEAD", "PUT"])
        self.assertEqual(Fake.calls[0][2], {"x-amz-meta-b2": "v", "Content-Type": "t"})
        self.assertAlmostEqual(sum(slept), 3 * 0.05)
        self.assertEqual(res[2]["headers"], {"etag": '"e"', "x-amz-meta-b2": "v"})
        self.assertIsNone(res[2]["sha"])


class ProxyFrames(unittest.TestCase):
    def test_hpack_integer_and_literal(self):
        self.assertEqual(px.hpack_int(10, 7), b"\x0a")
        self.assertEqual(px.hpack_int(127, 7), b"\x7f\x00")
        self.assertEqual(px.hpack_int(1337, 5), b"\x1f\x9a\x0a")  # RFC 7541 C.1.2
        self.assertEqual(px.hpack_literal("a", "bc"), b"\x00\x01a\x02bc")

    def test_grpc_message_encoding(self):
        self.assertEqual(px.grpc_percent("a b%c"), "a b%25c")
        self.assertEqual(px.grpc_percent("é"), "%C3%A9")

    def test_frames_and_rotation(self):
        state = {"answered": set(), "next": 0, "messages": [{"code": 13, "text": "one"}, {"code": 9, "text": "two"}],
                 "log": []}
        f = px.frame(px.HEADERS, px.END_HEADERS, 1, b"x")
        frames, rest = px.parse_frames(f + b"\x00\x00")
        self.assertEqual((frames, rest), ([(px.HEADERS, px.END_HEADERS, 1, b"x")], b"\x00\x00"))
        out = px.responder_reply(px.HEADERS, px.END_HEADERS, 1, b"", state)
        self.assertEqual(len(out), 2)
        self.assertIn(b"grpc-message\x03one", out[0])
        # A header block without END_HEADERS waits for its CONTINUATION.
        self.assertEqual(px.responder_reply(px.HEADERS, 0, 3, b"", state), [])
        out = px.responder_reply(px.CONTINUATION, px.END_HEADERS, 3, b"", state)
        self.assertIn(b"grpc-status\x019", out[0])
        out = px.responder_reply(px.HEADERS, px.END_HEADERS, 5, b"", state)
        self.assertIn(b"grpc-message\x03one", out[0])
        self.assertEqual(px.responder_reply(px.DATA, 0, 5, b"zz", state), [])
        self.assertEqual(px.responder_reply(px.SETTINGS, 0, 0, b"", state), [px.frame(px.SETTINGS, px.ACK, 0)])
        self.assertEqual(px.responder_reply(px.PING, 0, 0, b"12345678", state),
                         [px.frame(px.PING, px.ACK, 0, b"12345678")])
        self.assertEqual([r["message"] for r in state["log"]], [0, 1, 0])


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def decode_block(block):
    """The header block the proxy writes: static :status and literals."""
    out, i = {}, 0
    while i < len(block):
        b = block[i]
        if b & 0x80:
            out[":status"] = {0x88: "200"}.get(b, "?")
            i += 1
            continue
        i += 1
        n = block[i]; i += 1
        name = block[i:i + n].decode(); i += n
        v = block[i]; i += 1
        out[name] = block[i:i + v].decode(); i += v
    return out


class ProxyLive(unittest.TestCase):
    """The proxy as a process on loopback, plaintext (--plaintext)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = self.tmp.name
        self.ctl = os.path.join(d, "ctl.json")
        self.log = os.path.join(d, "log.jsonl")
        self.target = socket.socket()
        self.target.bind(("127.0.0.1", 0))
        self.target.listen()
        self.port = free_port()
        with open(self.ctl, "w") as f:
            f.write('{"mode": "pass"}')
        self.p = subprocess.Popen([sys.executable, "-I", str(HERE / "hardening-proxy.py"), "--listen",
                                   f"127.0.0.1:{self.port}", "--target",
                                   f"127.0.0.1:{self.target.getsockname()[1]}", "--control", self.ctl, "--log",
                                   self.log, "--plaintext"])
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", self.port), 0.2).close()
                break
            except OSError:
                time.sleep(0.1)
        # The readiness probe was forwarded (pass mode): drop it at the target.
        self.target.settimeout(1)
        try:
            self.target.accept()[0].close()
        except socket.timeout:
            pass
        self.target.settimeout(None)

    def tearDown(self):
        self.p.terminate()
        self.p.wait(5)
        self.target.close()
        self.tmp.cleanup()

    def test_pass_forwards_bytes(self):
        c = socket.create_connection(("127.0.0.1", self.port), 2)
        s, _ = self.target.accept()
        c.sendall(b"ping")
        self.assertEqual(s.recv(4), b"ping")
        s.sendall(b"pong")
        self.assertEqual(c.recv(4), b"pong")
        c.close()
        s.close()

    def test_grpc_error_answers_every_stream_with_the_rotation(self):
        with open(self.ctl + ".new", "w") as f:
            json.dump({"mode": "grpc-error", "messages": [{"code": 13, "text": "B3M1 one"},
                                                          {"code": 9, "text": "incarnation rejected: two"}]}, f)
        os.replace(self.ctl + ".new", self.ctl)
        time.sleep(0.6)
        c = socket.create_connection(("127.0.0.1", self.port), 2)
        c.settimeout(2)
        hdr = px.hpack_literal(":path", "/x")
        c.sendall(px.PREFACE + px.frame(px.SETTINGS, 0, 0)
                  + px.frame(px.HEADERS, px.END_HEADERS | px.END_STREAM, 1, hdr)
                  + px.frame(px.HEADERS, px.END_HEADERS, 3, hdr) + px.frame(px.DATA, 0, 3, b"x" * 100))
        buf, answers = b"", {}
        end = time.time() + 3
        while time.time() < end and len(answers) < 2:
            try:
                buf += c.recv(65536)
            except socket.timeout:
                break
            frames, buf = px.parse_frames(buf)
            for t, fl, st, payload in frames:
                if t == px.HEADERS:
                    answers[st] = decode_block(payload)
        c.close()
        self.assertEqual(answers[1]["grpc-status"], "13")
        self.assertEqual(answers[1]["grpc-message"], "B3M1 one")
        self.assertEqual(answers[3]["grpc-status"], "9")
        self.assertEqual(answers[3][":status"], "200")
        with open(self.log) as f:
            recs = [json.loads(l) for l in f]
        self.assertEqual([(r["message"], r["head"]) for r in recs if "stream" in r],
                         [(0, "B3M1 one"), (1, "incarnation rejected: tw")])


if __name__ == "__main__":
    unittest.main()
