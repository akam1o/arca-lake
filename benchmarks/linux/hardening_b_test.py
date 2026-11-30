"""Local tests of the post-0.2.1 hardening driver (no host): hardening-b.py,
hardening-b-client.py and hardening-proxy.py.

  python3 -I benchmarks/linux/hardening_b_test.py -v
"""

import importlib.util
import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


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
        self.assertEqual([r["message"] for r in recs if "stream" in r], [0, 1])


if __name__ == "__main__":
    unittest.main()
