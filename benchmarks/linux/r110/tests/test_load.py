"""P1: the shared budget, the load and the ledger (plan §6.1, §9 P1).

Local only: a virtual clock, scripted clients and a local fake S3. Small
limits stand for the plan's; nothing here is a capacity-test result.
"""

import argparse
import collections
import json
import os
import tempfile
import threading
import time
import unittest
import zlib
from unittest import mock

from r110 import budget, common, driver, ledger, s3
from r110.load import Load
from r110.tests import fakes


def windows(times, width):
    """The most attempts in any window of ``width`` seconds."""
    times = sorted(times)
    best, j = 0, 0
    for i, t in enumerate(times):
        while times[j] <= t - width:
            j += 1
        best = max(best, i - j + 1)
    return best


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        # A cleanup, not tearDown: cleanups run last to first, so every
        # load's close (which joins its probe thread) runs before the
        # directory it writes in is removed. tearDown would run first.
        self.addCleanup(self.tmp.cleanup)
        self.dir = self.tmp.name

    def load(self, client, limits=None, clock=None, size=1024):
        self.clock = clock or common.FakeClock()
        lim = dict(budget.DEFAULTS, **(limits or {}))
        ld = Load(self.dir, "run-t", ["http://x:1"], lim, self.clock, client.factory, object_size=size)
        self.addCleanup(ld.close)
        return ld


class RefusalPacing(Base):
    def test_worker_sockets_close_before_the_next_step(self):
        clock = common.FakeClock()
        scripted = fakes.Scripted(clock, fakes.slow_down)
        clients = []

        def factory(url):
            client = mock.Mock(request=scripted.factory(url).request)
            clients.append(client)
            return client

        ld = self.load(scripted, clock=clock)
        ld._client_factory = factory
        main = ld._client()
        ld.step({"kind": "put", "stage": "4", "keys": ["a", "b", "c"]})
        self.assertGreater(len(clients), 1)
        for client in clients[1:]:
            client.close.assert_called_once_with()
        main.close.assert_not_called()
        ld.close()
        ld.close()
        main.close.assert_called_once_with()

    def test_rehearsal_checks_actual_hold_step_counts(self):
        clock = common.FakeClock()
        ld = self.load(fakes.Scripted(clock, fakes.slow_down), clock=clock)
        result = ld.step({"stage": "4", "kind": "hold", "prefix": "h", "interval": 1.0, "max_seconds": 10})
        self.assertEqual(result["counts"]["op-PUT-refused"], 10)
        self.assertEqual(driver.rehearsal_hold_limit(result, 10_000, 1), 0)
        self.assertIsNone(driver.rehearsal_hold_limit(result, 11_000, 1))

    def test_instant_refusals_do_not_raise_the_request_rate(self):
        """Every PUT answered 503 at once, for 120 virtual seconds: the
        cluster sees at most burst + rate in any second and the rate on
        average (new requests and retries together)."""
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.slow_down)
        ld = self.load(c, clock=clock)
        ld.step({"kind": "put", "stage": "4", "keys": [f"k{i}" for i in range(100_000)], "max_seconds": 120})
        times = [t for t, *_ in c.sent]
        self.assertGreater(len(times), 100)
        self.assertLessEqual(windows(times, 1.0), 25)
        self.assertLessEqual(windows(times, 10.0), 205)
        span = max(times) - min(times)
        self.assertLessEqual(len(times), 20 * span + 5)
        # Every attempt sent was reserved; a reservation whose wait ended at
        # the step's deadline is counted and never sent (one per worker).
        reserved = ld.budget.snapshot()["attempts"]
        self.assertGreaterEqual(reserved, len(times))
        self.assertLessEqual(reserved - len(times), 4)
        kinds = ld.counts
        self.assertGreater(kinds.get("retry-PUT-refused", 0), 0, kinds)

    def test_a_refused_worker_waits_before_its_next_operation(self):
        """With the bucket out of the way (10,000/s), the refusal backoff
        alone bounds what refusals at once can make a worker send. One
        worker: the virtual clock moves only by its own waits."""
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.slow_down)
        ld = self.load(c, {"rate_per_s": 10_000, "burst": 50, "concurrency": 1}, clock)
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(100_000)], "max_seconds": 60})
        # About 3 attempts per 1.9 s with the pause; about 3 per 0.3 s without.
        self.assertLess(len(c.sent), 300, "no pause after a refusal")

    def test_probes_lists_and_verification_take_the_same_budget(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.ok)
        ld = self.load(c, {"max_attempts": 30}, clock)
        ld.step({"kind": "put", "keys": ["a", "b"]})
        ld.step({"kind": "probe", "prefix": "p", "put": True, "get_key": "a", "interval": 1.0, "max_seconds": 3})
        ld.step({"kind": "list", "max_pages": 1})
        before = ld.budget.snapshot()["attempts"]
        ld.step({"kind": "verify"})
        snap = ld.budget.snapshot()
        self.assertEqual(snap["attempts"], len(c.sent))
        self.assertGreater(snap["attempts"], before)
        kinds = {k for k in ld.counts}
        self.assertTrue(any(k.startswith("probe-") for k in kinds), kinds)


class Limits(Base):
    def test_concurrent_workers_never_cross_the_limits(self):
        """Blocking requests (real time) from every worker at once: the
        attempts, the body bytes and the requests in flight never pass
        their limits, and nothing is sent after the limit."""
        c = fakes.Scripted(common.Clock(), fakes.ok, hold=0.01)
        ld = self.load(c, {"max_attempts": 37, "concurrency": 4, "rate_per_s": 10_000, "burst": 50},
                       clock=common.Clock())
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(500)]})
        self.assertEqual(len(c.sent), 37)
        self.assertLessEqual(c.max_inflight, 4)
        self.assertEqual(ld.stop_reason, "attempts-limit")
        with self.assertRaises(budget.Stopped):
            ld.budget.acquire("op", 0)

    def test_threads_beyond_the_concurrency_wait_for_a_slot(self):
        c = fakes.Scripted(common.Clock(), fakes.ok, hold=0.02)
        ld = self.load(c, {"concurrency": 2, "rate_per_s": 10_000, "burst": 50}, clock=common.Clock())

        def one(i):
            p = ld.budget.acquire("op", 0)
            try:
                c.request("GET", f"/b/{i}")
            finally:
                p.release()

        threads = [threading.Thread(target=one, args=(i,)) for i in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(c.sent), 16)
        self.assertLessEqual(c.max_inflight, 2)

    def test_body_bytes_are_reserved_before_sending(self):
        c = fakes.Scripted(common.Clock(), fakes.slow_down, hold=0.005)
        ld = self.load(c, {"max_body_bytes": 10 * 1024, "rate_per_s": 10_000, "burst": 50},
                       clock=common.Clock(), size=1024)
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(100)]})
        sent_bytes = sum(n for *_, n in c.sent)
        self.assertEqual(sent_bytes, 10 * 1024)
        self.assertEqual(ld.stop_reason, "bytes-limit")

    def test_the_live_set_limit_refuses_new_keys_not_deletes(self):
        c = fakes.Scripted(common.FakeClock(), fakes.ok)
        ld = self.load(c, {"max_live": 3})
        ld.step({"kind": "put", "keys": ["a", "b", "c", "d", "e"]})
        self.assertEqual(ld.budget.live_count(), 3)
        self.assertGreater(ld.counts.get("live-limit", 0), 0)
        # Which three were stored depends on the workers' order: delete one
        # the ledger shows acknowledged.
        stored = ledger.acknowledged(ledger.read(ld.ledger.path)[0], "PUT")
        self.assertEqual(len(stored), 3)
        ld.step({"kind": "delete", "keys": [stored[0]]})
        self.assertEqual(ld.budget.live_count(), 2)
        self.assertIsNone(ld.stop_reason)

    def test_waiting_workers_send_nothing_after_a_stop(self):
        c = fakes.Scripted(common.Clock(), fakes.ok, hold=0.05)
        ld = self.load(c, {"concurrency": 1, "rate_per_s": 10_000}, clock=common.Clock())
        t = threading.Thread(target=ld.step, args=({"kind": "put", "keys": [f"k{i}" for i in range(1000)]},))
        t.start()
        time.sleep(0.2)
        ld.stop("operator")
        n = len(c.sent)
        t.join(5)
        self.assertFalse(t.is_alive())
        self.assertLessEqual(len(c.sent), n + 1)  # the one in flight at most

    def test_the_run_deadline_ends_permits(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.ok)
        ld = self.load(c, {"run_seconds": 5}, clock)
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(10_000)]})
        self.assertEqual(ld.stop_reason, "run-deadline")
        # 5 s at 20/s plus the burst at most.
        self.assertLessEqual(len(c.sent), 105)
        self.assertGreater(len(c.sent), 50)
        with self.assertRaises(budget.Stopped):
            ld.budget.acquire("op", 0)

    def test_a_stop_file_written_by_another_process_stops_the_load(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.ok)
        ld = self.load(c, clock=clock)
        common.StopFile(os.path.join(self.dir, "stop.json")).stop("heartbeat-lost", "guard", 1)
        ld.step({"kind": "put", "keys": ["a"]})
        self.assertEqual(c.sent, [])
        self.assertEqual(ld.stop_reason, "heartbeat-lost")


class FullLiveSet(Base):
    def test_a_full_live_set_skips_hold_ticks_and_the_hold_goes_on(self):
        """Each hold attempt is a new key: with the live set full every tick
        is skipped (counted), and the schedule continues to its end."""
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.ok)
        ld = self.load(c, {"max_live": 2}, clock)
        ld.step({"kind": "put", "keys": ["a", "b"]})
        out = ld.step({"kind": "hold", "prefix": "h", "interval": 1.0, "max_seconds": 10})
        self.assertGreaterEqual(out["attempts"], 9)
        self.assertGreaterEqual(ld.counts.get("hold-live-limit", 0), 9)
        self.assertIsNone(ld.stop_reason)


class GatedClock(common.FakeClock):
    """A virtual clock whose ``sleep`` first calls ``gate()`` (in the
    sleeping thread): a test holds a worker's wait until another worker
    has reached a given point."""

    def __init__(self, gate):
        super().__init__()
        self.gate = gate

    def sleep(self, seconds, cancel=None):
        self.gate()
        return super().sleep(seconds, cancel)


class FillHeadroom(Base):
    """F5 (CI run 46208775240: 27 live after a fill to 30 - 4): the fill
    counts the live slots of the PUTs it has started, not only those that
    have taken their slot, so ``live_headroom`` slots stay free whatever
    the order in which its workers start, send and are answered."""

    def fill(self, ld, headroom=4, **kw):
        return ld.step(dict({"kind": "put-until-refused", "stage": "fill", "prefix": "p", "max_new": 100,
                             "live_headroom": headroom, "max_seconds": 60}, **kw))

    def check_workers_started_together(self, workers):
        """The worst order: every worker starts its PUT operation before
        any of them takes a slot (a barrier at the operation's start)."""
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.ok)
        ld = self.load(c, {"max_live": 30, "concurrency": workers, "rate_per_s": 1000, "burst": 50}, clock)
        ld.step({"kind": "put", "keys": [f"b{i}" for i in range(25)]})
        self.assertEqual(ld.budget.live_count(), 25)
        gate = threading.Barrier(workers, timeout=10)
        first, real = set(), ld.operation

        def operation(stage, *a, **kw):
            if stage == "fill" and threading.get_ident() not in first:
                first.add(threading.get_ident())
                gate.wait()
            return real(stage, *a, **kw)

        with mock.patch.object(ld, "operation", operation):
            out = self.fill(ld)
        self.assertIsNone(ld.stop_reason)  # the barrier did not break
        self.assertEqual(len(first), workers)
        self.assertTrue(out["headroom_reached"])
        self.assertEqual(ld.budget.live_count(), 26)
        self.assertEqual(ld.counts.get("op-PUT-ack"), 25 + 1)

    def test_workers_that_start_together_leave_the_headroom(self):
        for workers in (2, 4, 8):
            with self.subTest(workers=workers):
                self.tmp = tempfile.TemporaryDirectory()
                self.addCleanup(self.tmp.cleanup)
                self.dir = self.tmp.name
                self.check_workers_started_together(workers)

    def test_a_refused_put_keeps_its_slot_through_its_retry(self):
        """Worker A's PUT is refused and retried; worker B starts between
        the two attempts. A's slot stays taken for its retry, so B finds
        the headroom reached (it may not take the slot A gave back)."""
        state = {"a": None}
        a_refused, b_done = threading.Event(), threading.Event()

        def gate():
            # A in its backoff (its refused attempt ended) waits for B; B's
            # paced start waits for A's backoff.
            if threading.get_ident() == state["a"]:
                a_refused.set()
                self.assertTrue(b_done.wait(10), "gate")
            else:
                self.assertTrue(a_refused.wait(10), "gate")

        def answer(method, path, data):
            if state["a"] is None:
                state["a"] = threading.get_ident()
                return fakes.slow_down()
            if threading.get_ident() != state["a"]:
                b_done.set()
            return fakes.ok(method)

        clock = GatedClock(gate)
        c = fakes.Scripted(clock, answer)
        ld = self.load(c, {"max_live": 5, "concurrency": 2, "rate_per_s": 1000, "burst": 50}, clock)
        real = ld._count

        def count(name, n=1):
            real(name, n)
            if name == "live-limit" and threading.get_ident() != state["a"]:
                b_done.set()

        with mock.patch.object(ld, "_count", count):
            out = self.fill(ld, rate=1)
        self.assertIsNone(ld.stop_reason)
        self.assertTrue(out["headroom_reached"])
        self.assertEqual(ld.budget.live_count(), 1)
        self.assertEqual([m for _, m, *_ in c.sent], ["PUT", "PUT"])
        self.assertEqual(ld.counts.get("retry-PUT-ack"), 1)

    def reserved(self, answers, cap=1, limits=None):
        """One PUT of a new key with ``live_cap``; ``answers`` in turn,
        each seeing the live count while its request is sent. Returns
        (result or exception, live counts seen, live count after)."""
        seen, it = [], iter(answers)
        clock = common.FakeClock()

        def answer(method, path, data):
            seen.append(ld.budget.live_count())
            a = next(it)
            if isinstance(a, BaseException):
                raise a
            return a

        c = fakes.Scripted(clock, answer)
        ld = self.load(c, dict({"max_live": 3}, **(limits or {})), clock)
        try:
            res = ld.operation("fill", "op", "PUT", "k", live_cap=cap)
        except Exception as e:  # noqa: BLE001 - the test's subject
            res = e
        return res, seen, ld.budget.live_count(), ld

    def test_the_reserved_slot_after_each_outcome(self):
        ok, refused = fakes.ok("PUT"), fakes.slow_down()
        lost = s3.Response(0, b"", error="timeout", sent=True)
        never = s3.Response(0, b"", error="refused", sent=False)
        unknown = s3.Response(503, b"<Code>ServiceUnavailable</Code>", sent=True)
        for name, answers, result, after in [
                ("ack", [ok], "ack", 1),
                ("refused, retries too", [refused] * 3, "refused", 0),
                ("refused, then ack", [refused, ok], "ack", 1),
                ("refused, then reply lost", [refused, lost], "unknown", 1),
                ("never connected", [never], "not-sent", 0),
                ("reply lost", [lost], "unknown", 1),
                ("503 not SlowDown", [unknown], "unknown", 1)]:
            with self.subTest(name):
                self.tmp = tempfile.TemporaryDirectory()
                self.addCleanup(self.tmp.cleanup)
                self.dir = self.tmp.name
                res, seen, live, ld = self.reserved(answers)
                self.assertEqual(res, result)
                # One slot while each attempt is sent: reserved once, never
                # counted again by an attempt nor given back between them.
                self.assertEqual(seen, [1] * len(answers))
                self.assertEqual(live, after)
                self.assertEqual("k" in ld.may_exist, bool(after))

    def test_the_reserved_slot_when_the_operation_is_cancelled(self):
        """Stopped in its backoff after a refused attempt (nothing stored):
        the slot is given back once; a stopped run reserves none."""
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.slow_down)
        ld = self.load(c, {"max_live": 3}, clock)

        def stop_in_backoff(seconds, cancel=None):
            ld.stop("operator")
            return True

        with mock.patch.object(clock, "sleep", stop_in_backoff):
            with self.assertRaises(budget.Stopped):
                ld.operation("fill", "op", "PUT", "k", live_cap=1)
        self.assertEqual((len(c.sent), ld.budget.live_count()), (1, 0))
        # Stopped before the slot: none taken.
        with self.assertRaises(budget.Stopped):
            ld.operation("fill", "op", "PUT", "k2", live_cap=1)
        self.assertEqual(ld.budget.live_count(), 0)

    def test_a_stage_deadline_in_the_waits_gives_the_reserved_slot_back(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.ok)
        ld = self.load(c, {"max_live": 3, "rate_per_s": 1, "burst": 1}, clock)
        self.assertEqual(ld.operation("fill", "op", "PUT", "a", live_cap=2), "ack")
        with self.assertRaises(budget.Stopped):
            ld.operation("fill", "op", "PUT", "b", deadline=clock.monotonic(), live_cap=2)
        self.assertEqual((len(c.sent), ld.budget.live_count()), (1, 1))
        self.assertNotIn("b", ld.may_exist)

    def test_a_request_that_fails_once_handed_over_keeps_its_slot(self):
        """Its intent has no outcome: the ledger keeps the write a
        candidate, so the key may be live."""
        for cap in (None, 1):
            with self.subTest(live_cap=cap):
                self.tmp = tempfile.TemporaryDirectory()
                self.addCleanup(self.tmp.cleanup)
                self.dir = self.tmp.name
                clock = common.FakeClock()
                c = fakes.Scripted(clock, mock.Mock(side_effect=RuntimeError("client bug")))
                ld = self.load(c, {"max_live": 3}, clock)
                with self.assertRaises(RuntimeError):
                    ld.operation("fill", "op", "PUT", "k", live_cap=cap)
                self.assertEqual(ld.budget.live_count(), 1)
                self.assertIn("k", ld.may_exist)
                state, unresolved = ledger.expected(ledger.read(ld.ledger.path)[0])
                self.assertEqual(len(unresolved), 1)
                self.assertGreater(len(state["k"]), 1)

    def test_a_key_that_may_exist_takes_no_new_slot(self):
        lost = s3.Response(0, b"", error="timeout", sent=True)
        res, _, live, ld = self.reserved([lost])
        self.assertEqual((res, live), ("unknown", 1))
        # Its retry by a later operation: the cap is full, yet the key is
        # already counted, so it is sent and counted once.
        ld._client().answer = lambda *a: fakes.ok("PUT")
        self.assertEqual(ld.operation("fill", "op", "PUT", "k", live_cap=1), "ack")
        self.assertEqual(ld.budget.live_count(), 1)
        with self.assertRaises(budget.LiveLimit):
            ld.operation("fill", "op", "PUT", "other", live_cap=1)
        self.assertEqual(ld.budget.live_count(), 1)

    def test_the_hold_and_the_probes_still_send_after_the_fill(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.ok)
        ld = self.load(c, {"max_live": 30}, clock)
        out = self.fill(ld)
        self.assertTrue(out["headroom_reached"])
        self.assertEqual(ld.budget.live_count(), 26)
        # Two attempts each: the 4 slots of the headroom.
        hold = ld.step({"kind": "hold", "prefix": "h", "interval": 1.0, "max_seconds": 2})
        probe = ld.step({"kind": "probe", "prefix": "q", "put": True, "interval": 1.0, "max_seconds": 2})
        self.assertEqual(ld.counts.get("hold-live-limit", 0) + ld.counts.get("probe-live-limit", 0), 0)
        self.assertEqual(hold["attempts"] + probe["attempts"], 4)
        self.assertEqual(ld.budget.live_count(), 26 + hold["attempts"] + probe["attempts"])


class LoadHeartbeat(Base):
    def test_the_load_stops_by_itself_when_the_heartbeat_goes_stale(self):
        """The guard gone too: the load reads the heartbeat itself."""
        clock = common.FakeClock()
        c = fakes.Scripted(clock, fakes.ok)
        hb = os.path.join(self.dir, "hb.json")
        with open(hb, "w") as f:
            json.dump({"run_id": "run-t", "seq": 1}, f)
        lim = dict(budget.DEFAULTS, concurrency=1)  # one worker: the virtual clock moves only by its waits
        ld = Load(self.dir, "run-t", ["http://x:1"], lim, clock, c.factory, object_size=10, heartbeat=hb)
        self.addCleanup(ld.close)
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(100_000)], "max_seconds": 600})
        self.assertEqual(ld.stop_reason, "heartbeat-lost")
        self.assertLessEqual(max(t for t, *_ in c.sent), 1000 + 120)


class NoResume(Base):
    def test_a_run_is_never_restarted_with_a_fresh_budget(self):
        c = fakes.Scripted(common.FakeClock(), fakes.ok)
        ld = self.load(c)
        with self.assertRaises(budget.RunExists):
            budget.Budget(self.dir, "run-t", clock=common.FakeClock())
        ld.close()
        with self.assertRaises(budget.RunExists):
            budget.Budget(self.dir, "run-t", clock=common.FakeClock())
        with self.assertRaises(ledger.LedgerFailure):
            ledger.Ledger(os.path.join(self.dir, "ledger.jsonl"), "run-t")


class GroupCommit(unittest.TestCase):
    """L-T14: the ledger's lines share their fsync (LM1 ran its fills at
    about 53/s, each line waiting for the one before it to be synced), and
    every write still returns only once its line is durable."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "ledger.jsonl")
        self.lg = ledger.Ledger(self.path, "r")
        self.addCleanup(self.lg.close)
        self.durable, self.calls, self.failing = 0, 0, set()
        self.lock = threading.Lock()
        self.gate = None

    def fsync(self, fd):
        # What is in the file when the sync starts is what it makes durable.
        with self.lock:
            self.calls += 1
            n = self.calls
        if n == 1 and self.gate:
            self.gate()
        size = os.fstat(fd).st_size
        time.sleep(0.01)
        if n in self.failing:
            raise OSError(5, "Input/output error")
        with self.lock:
            self.durable = max(self.durable, size)

    def write_all(self, threads, per):
        errors, late = [], []

        def run(t):
            for i in range(per):
                mark = f"t{t}-{i}"
                try:
                    self.lg.write({"type": "intent", "op_id": t * per + i, "key": mark})
                except ledger.LedgerFailure as e:
                    errors.append(str(e))
                    return
                with open(self.path, "rb") as f:
                    durable = f.read(self.durable)
                if f'"key":"{mark}"'.encode() not in durable:
                    late.append(mark)
        ts = [threading.Thread(target=run, args=(t,)) for t in range(threads)]
        with mock.patch.object(ledger.os, "fsync", self.fsync):
            for t in ts:
                t.start()
            for t in ts:
                t.join()
        return errors, late

    def test_every_write_durable_before_it_returns_and_the_syncs_shared(self):
        errors, late = self.write_all(32, 10)
        self.assertEqual((errors, late), ([], []))
        recs, torn = ledger.read(self.path)
        self.assertIsNone(torn)
        self.assertEqual(sorted(r["op_id"] for r in recs), list(range(320)))
        # One writer at a time: never more syncs than writes, and with 32
        # writers waiting on a 10 ms sync, far fewer.
        self.assertLess(self.calls, 320 // 4, self.calls)

    def test_one_sync_covers_every_line_flushed_before_it(self):
        # The first sync held until the 31 other lines are flushed: the next
        # sync, by whichever writer, makes all 31 durable.
        def gate():
            end = time.monotonic() + 10
            while self.lg._written < 32 and time.monotonic() < end:
                time.sleep(0.001)
        self.gate = gate
        errors, late = self.write_all(32, 1)
        self.assertEqual((errors, late, self.calls), ([], [], 2))

    def test_no_success_after_a_failure_during_a_sync(self):
        # While the first line's sync runs, another write fails at its
        # flush: the first line is durable, yet its writer fails too.
        class Broken:
            def write(self, _):
                raise OSError(28, "No space left on device")

            def close(self):
                pass

        other = []

        def gate():
            real, self.lg._f = self.lg._f, Broken()
            self.addCleanup(real.close)
            t = threading.Thread(target=lambda: other.append(self.raises(lambda: self.lg.write({"op_id": 2}))))
            t.start()
            t.join()
        self.gate = gate
        errors, late = self.write_all(1, 1)
        self.assertEqual(other, [True])
        self.assertEqual(len(errors), 1)
        self.assertIn("No space left", errors[0])
        self.assertEqual([r["op_id"] for r in ledger.read(self.path)[0]], [0])

    def raises(self, f):
        try:
            f()
        except ledger.LedgerFailure:
            return True
        return False

    def test_close_waits_for_the_sync(self):
        entered, release = threading.Event(), threading.Event()

        def gate():
            entered.set()
            release.wait(10)
        self.gate = gate
        out = {}
        a = threading.Thread(target=lambda: out.update(a=self.raises(lambda: self.lg.write({"op_id": 1}))))
        with mock.patch.object(ledger.os, "fsync", self.fsync):
            a.start()
            self.assertTrue(entered.wait(10))
            b = threading.Thread(target=lambda: out.update(b=self.raises(lambda: self.lg.write({"op_id": 2}))))
            b.start()
            end = time.monotonic() + 10
            while self.lg._written < 2 and time.monotonic() < end:
                time.sleep(0.001)
            c = threading.Thread(target=self.lg.close)
            c.start()
            c.join(0.2)
            self.assertTrue(c.is_alive(), "close() did not wait for the sync")
            release.set()
            for t in (a, b, c):
                t.join(10)
        # The first line synced before the close. The second's writer, woken
        # with the close, either syncs it before the close or finds the
        # ledger closed and fails: never a success without its sync.
        self.assertFalse(out["a"])
        self.assertEqual(self.calls, 1 if out["b"] else 2, out)

    def test_one_writer_syncs_each_line(self):
        errors, late = self.write_all(1, 5)
        self.assertEqual((errors, late, self.calls), ([], [], 5))

    def test_a_failed_sync_fails_its_writers_and_every_later_write(self):
        self.failing = {1}
        errors, late = self.write_all(8, 5)
        # Each writer stopped at its first write: none returned undurable,
        # none went on after the failure, though later syncs would succeed.
        self.assertEqual(late, [])
        self.assertEqual(len(errors), 8)
        self.assertTrue(all("Input/output error" in e for e in errors), errors)
        self.assertEqual(self.calls, 1)
        with self.assertRaises(ledger.LedgerFailure):
            self.lg.write({"type": "intent", "op_id": 99})


class LedgerSafety(Base):
    def test_an_attempt_without_an_outcome_is_both_states(self):
        recs = [{"type": "intent", "op_id": 1, "attempt": 1, "key": "k", "op": "PUT", "version": 1, "sha256": "a"},
                {"type": "outcome", "op_id": 1, "attempt": 1, "result": "ack"},
                {"type": "intent", "op_id": 2, "attempt": 1, "key": "k", "op": "DELETE"}]
        state, unresolved = ledger.expected(recs)
        self.assertEqual(state["k"], {("body", 1, "a"), ledger.ABSENT})
        self.assertEqual(unresolved, [(2, 1)])

    def test_refused_keeps_unknown_adds_ack_replaces(self):
        recs = [{"type": "intent", "op_id": 1, "attempt": 1, "key": "k", "op": "PUT", "version": 1, "sha256": "a"},
                {"type": "outcome", "op_id": 1, "attempt": 1, "result": "refused"},
                {"type": "intent", "op_id": 1, "attempt": 2, "key": "k", "op": "PUT", "version": 1, "sha256": "a"},
                {"type": "outcome", "op_id": 1, "attempt": 2, "result": "unknown"}]
        self.assertEqual(ledger.expected(recs)[0]["k"], {ledger.ABSENT, ("body", 1, "a")})

    def test_a_torn_tail_is_reported_and_corruption_is_an_error(self):
        p = os.path.join(self.dir, "l")
        lg = ledger.Ledger(p, "r")
        lg.write({"type": "intent", "op_id": 1, "attempt": 1, "key": "k", "op": "PUT", "version": 1, "sha256": "a"})
        lg.close()
        with open(p, "a") as f:
            f.write('0000 {"type":"outc')
        recs, torn = ledger.read(p)
        self.assertEqual(len(recs), 1)
        self.assertIsNotNone(torn)
        with open(p, "w") as f:
            f.write('deadbeef {"type":"intent"}\n' + ledger._line({"a": 1}))
        with self.assertRaises(ledger.LedgerFailure):
            ledger.read(p)

    def test_a_ledger_write_failure_stops_the_load_before_sending(self):
        c = fakes.Scripted(common.FakeClock(), fakes.ok)
        ld = self.load(c)

        class Broken:
            def write(self, _):
                raise OSError(28, "No space left on device")

            def flush(self):
                pass

            def fileno(self):
                return 0

            def close(self):
                pass

        ld.ledger._f.close()
        ld.ledger._f = Broken()
        ld.step({"kind": "put", "keys": ["a", "b", "c"]})
        self.assertEqual(c.sent, [])
        self.assertEqual(ld.stop_reason, "ledger-failure")
        self.assertEqual(common.StopFile(os.path.join(self.dir, "stop.json")).reason()["reason"],
                         "ledger-failure")


class AgainstAFakeS3(Base):
    def setUp(self):
        super().setUp()
        self.s3 = fakes.FakeS3()
        self.addCleanup(self.s3.close)

    def real(self, limits=None):
        lim = dict(budget.DEFAULTS, rate_per_s=10_000, burst=50, **(limits or {}))
        ld = Load(self.dir, "run-t", [self.s3.url], lim, common.Clock(), None, object_size=4096)
        self.addCleanup(ld.close)
        return ld

    def test_writes_deletes_and_the_verification(self):
        ld = self.real()
        ld.step({"kind": "create-bucket"})
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(20)]})
        ld.step({"kind": "delete", "keys": [f"k{i}" for i in range(5)]})
        ld.step({"kind": "put", "keys": ["k6"]})  # a second version
        out = ld.step({"kind": "verify"})
        self.assertTrue(out["complete"], out)
        self.assertEqual((out["ok"], out["violations"]), (20, []))
        data, _ = s3.body("k6", 2, 4096)
        self.assertEqual(self.s3.objects["k6"], data)

    def test_a_wrong_body_is_an_integrity_violation(self):
        ld = self.real()
        ld.step({"kind": "put", "keys": ["a", "b"]})
        self.s3.corrupt.add("b")
        out = ld.step({"kind": "verify"})
        self.assertEqual([v["key"] for v in out["violations"]], ["b"])
        self.assertEqual(ld.stop_reason, "integrity-violation")

    def test_a_deleted_key_that_reappears_is_a_violation(self):
        ld = self.real()
        ld.step({"kind": "put", "keys": ["a"]})
        ld.step({"kind": "delete", "keys": ["a"]})
        self.s3.objects["a"] = s3.body("a", 1, 4096)[0]
        out = ld.step({"kind": "verify"})
        self.assertEqual(len(out["violations"]), 1)

    def test_refused_puts_are_not_expected_to_exist(self):
        ld = self.real()
        self.s3.refuse_puts = True
        ld.step({"kind": "put", "keys": ["a"]})
        self.s3.refuse_puts = False
        out = ld.step({"kind": "verify"})
        self.assertEqual((out["ok"], out["violations"]), (1, []))
        recs, _ = ledger.read(ld.ledger.path)
        self.assertEqual(sum(1 for r in recs if r.get("result") == "refused"), 3)  # 1 + 2 retries


class ReviewFindings(Base):
    """Cases from the independent review of P1."""

    def test_limits_that_are_not_finite_are_refused(self):
        for bad in (float("nan"), float("inf"), -1, 0, True):
            with self.assertRaises(ValueError, msg=bad):
                budget.Budget(os.path.join(self.dir, f"r{bad}"), "r", {"max_attempts": bad}, common.FakeClock())
        from r110 import load
        for text in ('{"rate_per_s": NaN}', '{"max_body_bytes": Infinity}'):
            with self.assertRaises(SystemExit):
                load.main(["run", "--run-dir", self.dir, "--endpoint", "http://x:1", "--limits", text])

    def test_bucket_and_listing_requests_are_in_the_ledger_and_the_budget(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, lambda m, path, d: s3.Response(
            200, b"<IsTruncated>true</IsTruncated><NextContinuationToken>a/b+c</NextContinuationToken>"
            if "list-type" in path else b"", sent=True))
        ld = self.load(c, clock=clock)
        ld.step({"kind": "create-bucket"})
        out = ld.step({"kind": "list", "max_pages": 3})
        self.assertEqual(out["pages"], 3)
        recs, _ = ledger.read(ld.ledger.path)
        ops = [r["op"] for r in recs if r["type"] == "intent"]
        self.assertEqual(ops, ["BUCKET-PUT", "LIST", "LIST", "LIST"])
        self.assertEqual(sum(1 for r in recs if r["type"] == "outcome"), 4)
        self.assertEqual(ld.budget.snapshot()["attempts"], len(c.sent))
        self.assertIn("continuation-token=a%2Fb%2Bc", c.sent[-1][2])

    def broken_after(self, ld, n):
        real = ld.ledger._f

        class Breaks:
            count = 0

            def write(self, text):
                Breaks.count += 1
                if Breaks.count > n:
                    raise OSError(28, "No space left on device")
                return real.write(text)

            def flush(self):
                real.flush()

            def fileno(self):
                return real.fileno()

            def close(self):
                real.close()

        ld.ledger._f = Breaks()

    def test_an_outcome_that_cannot_be_written_stops_the_load(self):
        c = fakes.Scripted(common.FakeClock(), fakes.ok)
        ld = self.load(c)
        self.broken_after(ld, 1)  # the intent written, its outcome not
        ld.step({"kind": "put", "keys": ["a"]})  # nothing after it to fail too
        self.assertEqual(len(c.sent), 1)
        self.assertEqual(ld.stop_reason, "ledger-failure")

    def test_a_ledger_failure_during_the_verification_stops_the_run(self):
        c = fakes.Scripted(common.FakeClock(), fakes.ok)
        ld = self.load(c)
        ld.step({"kind": "put", "keys": ["k"]})
        self.broken_after(ld, 2)  # the verify GET's intent and outcome written, its check record not
        out = ld.step({"kind": "verify"})
        self.assertEqual(ld.stop_reason, "ledger-failure")
        self.assertFalse(out["complete"])

    def test_a_5xx_other_than_503_stops_the_run(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, lambda *a: s3.Response(500, b"", sent=True))
        ld = self.load(c, clock=clock)
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(50)]})
        self.assertEqual(ld.stop_reason, "unexpected-5xx")
        self.assertLessEqual(len(c.sent), 4)  # the ones already in flight at most
        self.assertEqual(common.reason_class("unexpected-5xx"), "anomaly")

    def test_a_503_that_is_not_slow_down_is_unknown_and_does_not_stop(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, lambda *a: s3.Response(503, b"<Code>ServiceUnavailable</Code>", sent=True))
        ld = self.load(c, clock=clock)
        ld.step({"kind": "put", "keys": ["a"]})
        self.assertIsNone(ld.stop_reason)
        self.assertEqual(ld.counts, {"op-PUT-unknown": 1})

    def test_a_new_key_stopped_in_its_waits_gives_its_live_slot_back(self):
        clock = common.FakeClock()
        b = budget.Budget(os.path.join(self.dir, "b"), "r", {"rate_per_s": 1, "burst": 1}, clock)
        self.addCleanup(b.close)
        b.acquire("op", 0, new_live=True).release()
        with self.assertRaises(budget.Stopped):
            b.acquire("op", 0, new_live=True, stage_deadline=clock.monotonic())  # stage deadline in the token wait
        self.assertEqual(b.live_count(), 1)

    def test_a_late_unknown_write_stays_a_candidate_after_an_acknowledged_one(self):
        recs = [{"type": "intent", "op_id": 1, "attempt": 1, "key": "k", "op": "PUT", "version": 1, "sha256": "a"},
                {"type": "outcome", "op_id": 1, "attempt": 1, "result": "unknown"},
                {"type": "intent", "op_id": 2, "attempt": 1, "key": "k", "op": "DELETE"},
                {"type": "outcome", "op_id": 2, "attempt": 1, "result": "ack"}]
        self.assertEqual(ledger.expected(recs)[0]["k"], {ledger.ABSENT, ("body", 1, "a")})

    def test_a_step_that_fails_stops_the_run(self):
        c = fakes.Scripted(common.FakeClock(), fakes.ok)
        ld = self.load(c)
        with mock.patch.object(ld, "operation", side_effect=RuntimeError("bug")):
            ld.step({"kind": "put", "keys": ["a"]})
        self.assertEqual(ld.stop_reason, "load-error")

    def test_a_refused_new_key_gives_its_live_slot_back(self):
        clock = common.FakeClock()
        refuse = {"on": True}
        c = fakes.Scripted(clock, lambda m, *a: fakes.slow_down() if refuse["on"] else fakes.ok(m))
        ld = self.load(c, {"max_live": 3}, clock)
        ld.step({"kind": "put", "keys": [f"r{i}" for i in range(20)], "max_seconds": 60})
        self.assertEqual(ld.budget.live_count(), 0)
        refuse["on"] = False
        ld.step({"kind": "put", "keys": ["a", "b", "c"]})
        self.assertEqual(ld.budget.live_count(), 3)
        self.assertEqual(ld.counts.get("op-PUT-ack"), 3)

    def test_a_refused_connection_was_not_sent(self):
        import socket
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        port = srv.getsockname()[1]
        srv.close()
        r = s3.Client(f"http://127.0.0.1:{port}", timeout=2).request("PUT", "/b/k", b"x")
        self.assertEqual((r.status, r.sent), (0, False))
        recs = [{"type": "intent", "op_id": 1, "attempt": 1, "key": "k", "op": "PUT", "version": 1, "sha256": "a"},
                {"type": "outcome", "op_id": 1, "attempt": 1, "result": "not-sent"}]
        self.assertEqual(ledger.expected(recs)[0]["k"], {ledger.ABSENT})

    def test_the_rate_wait_is_recorded_apart_from_the_response_time(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, lambda m, *a: s3.Response(200, b"", sent=True, seconds=0.01))
        ld = self.load(c, {"concurrency": 1}, clock)
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(20)]})
        outs = [r for r in ledger.read(ld.ledger.path)[0] if r["type"] == "outcome"]
        self.assertTrue(all(o["seconds"] == 0.01 for o in outs))
        self.assertGreater(max(o["rate_wait_s"] for o in outs), 0.0)
        self.assertEqual(outs[0]["rate_wait_s"], 0.0)  # within the burst

    def test_the_baseline_probe_stops_the_run_after_three_failures(self):
        clock = common.Clock()
        state = {"n": 0}

        def answer(m, path, d):
            state["n"] += 1
            if state["n"] <= 2:
                return s3.Response(200, b"x", sent=True, seconds=0.01)
            return s3.Response(200, b"x", sent=True, seconds=6.0)  # too slow

        c = fakes.Scripted(clock, answer)
        ld = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.start_probe("b0", interval=0.05)
        for _ in range(200):
            if ld.stop_reason:
                break
            time.sleep(0.02)
        # Plan §6.2: one answer over 5 s stops it (two fast, then the slow one).
        self.assertEqual(ld.stop_reason, "probe")
        self.assertEqual(state["n"], 3)

    def test_three_failures_in_a_row_stop_the_run(self):
        clock = common.Clock()
        state = {"n": 0}

        def answer(m, path, d):
            state["n"] += 1
            return s3.Response(200 if state["n"] in (1, 3) else 404, b"x", sent=True, seconds=0.01)

        c = fakes.Scripted(clock, answer)
        ld = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.start_probe("b0", interval=0.05)
        for _ in range(200):
            if ld.stop_reason:
                break
            time.sleep(0.02)
        # found, missing, found, missing, missing, missing: the third in a row.
        self.assertEqual((ld.stop_reason, state["n"]), ("probe", 6))
        self.assertEqual(common.reason_class("probe"), "anomaly")


class Cleanup(unittest.TestCase):
    def test_a_test_directory_is_removed_only_after_the_load_stopped_writing(self):
        """CI failed with "Directory not empty" at the temporary directory's
        cleanup: the probe thread sets the stop reason, then writes the stop
        file; the test sees the reason and returns, and the directory was
        removed (tearDown) before the load was closed (a cleanup) and its
        thread joined. A slow stop-file write (a slow disk) makes that
        window certain: the directory must still hold the finished stop
        file when it is removed."""
        real_link, real_cleanup = common.link_new, tempfile.TemporaryDirectory.cleanup
        seen = []

        def slow_link(path, text):
            time.sleep(0.5)  # the injected slow disk: the write ends after the stop is seen
            return real_link(path, text)

        def cleanup(td):
            seen.append(os.path.exists(os.path.join(td.name, "stop.json")))
            real_cleanup(td)

        result = unittest.TestResult()
        with mock.patch.object(common, "link_new", slow_link), \
                mock.patch.object(tempfile.TemporaryDirectory, "cleanup", cleanup):
            ReviewFindings("test_the_baseline_probe_stops_the_run_after_three_failures").run(result)
        self.assertTrue(result.wasSuccessful(), result.errors + result.failures)
        self.assertEqual(seen, [True], "the directory was removed while the load was still writing in it")


class Process(Base):
    def test_steps_from_the_control_directory_and_the_exit_status(self):
        srv = fakes.FakeS3()
        self.addCleanup(srv.close)
        with open(os.path.join(self.dir, "run.json"), "w") as f:
            json.dump({"run_id": "run-p"}, f)
        ctl = os.path.join(self.dir, "control")
        os.makedirs(ctl)
        for n, s in enumerate([{"kind": "create-bucket"}, {"kind": "put", "keys": ["a"]},
                               {"kind": "verify"}, {"kind": "finish"}], 1):
            with open(os.path.join(ctl, f"{n:06d}.json"), "w") as f:
                json.dump(s, f)
        from r110 import load
        seen = []
        real = load.write_status
        with mock.patch.object(load, "write_status", lambda d, st: seen.append(st["running"]) or real(d, st)):
            rc = load.main(["run", "--run-dir", self.dir, "--endpoint", srv.url, "--object-size", "512",
                            "--limits", json.dumps({"rate_per_s": 20})])
        self.assertEqual(rc, 0)
        # A step's keys as their number only (L-T5).
        self.assertIn({"kind": "put", "keys_n": 1}, seen)
        self.assertFalse(any("keys" in r for r in seen if r))
        st = common.read_json(os.path.join(self.dir, "status.json"))
        self.assertEqual(st["exit"], "finished")
        self.assertEqual(st["steps"][2]["result"]["ok"], 1)
        # A second process of the same run is refused.
        with self.assertRaises(budget.RunExists):
            load.main(["run", "--run-dir", self.dir, "--endpoint", srv.url])

    def test_limits_above_the_plan_are_refused(self):
        from r110 import load
        with self.assertRaises(SystemExit):
            load.main(["run", "--run-dir", self.dir, "--endpoint", "http://x:1",
                       "--limits", json.dumps({"rate_per_s": 21})])


if __name__ == "__main__":
    unittest.main()


class BaselineProbeLoss(Base):
    """A1 (after-0.2.0): the baseline probe (plan §6.2) is required from
    start-probe to the load's end. A thread that ends any other way (an
    exception) stops the run as a tool failure (``load-error``), and its
    state says how and where it ended; the probe's own stop rule, a run
    stop and a normal end stay distinct."""

    def probe(self, answer, act=None):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, answer)
        ld = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.current_stage = "5"
        ld.start_probe("base", interval=1.0)
        t = ld._probe
        if act:
            act(ld)
        t.join(10)
        self.assertFalse(t.is_alive())
        return ld

    def test_an_exception_in_the_probe_stops_the_run_as_a_tool_failure(self):
        def answer(m, path, d):
            raise RuntimeError("injected")

        ld = self.probe(answer)
        self.assertEqual(ld.stop_reason, "load-error")
        rec = common.StopFile(os.path.join(self.dir, "stop.json")).reason()
        self.assertEqual((rec["reason"], rec["source"]), ("load-error", "baseline-probe"))
        self.assertEqual(common.reason_class(rec["reason"]), "monitor")
        st = ld.probe_snapshot()
        self.assertEqual((st["state"], st["stage"], st["ended_stage"]), ("failed", "5", "5"))
        self.assertIn("RuntimeError: injected", st["error"])
        # No permit after it: new load is refused.
        with self.assertRaises(budget.Stopped):
            ld.budget.acquire("op", 0)

    def test_the_other_ends_of_the_probe_stay_apart(self):
        # Ended by stop-probe: no stop.
        ticks = {"n": 0}

        def found(m, path, d):
            ticks["n"] += 1
            return s3.Response(200, b"x", sent=True, seconds=0.01)

        ld = self.probe(found, lambda ld: ld._probe_end.set())
        self.assertEqual((ld.probe_snapshot()["state"], ld.stop_reason), ("ended", None))
        # Its own rule (plan §6.2): an anomaly, not a tool failure.
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = self.tmp.name
        ld = self.probe(lambda m, p, d: s3.Response(200, b"x", sent=True, seconds=6.0))
        self.assertEqual((ld.probe_snapshot()["state"], ld.stop_reason), ("probe-rule", "probe"))
        # The run stopped by something else first (a budget stop).
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = self.tmp.name
        ld = self.probe(found, lambda ld: ld.stop("attempts-limit"))
        self.assertEqual((ld.probe_snapshot()["state"], ld.stop_reason), ("run-stopped", "attempts-limit"))

    def test_a_run_stopped_while_the_probe_waits_is_not_its_normal_end(self):
        """The run stops while the probe waits for its next tick (a gated
        clock: the stop is made in the probe's own wait); the probe sees
        the stop at its loop's check, not in a request."""
        holder = {}

        def gate():
            if "ld" in holder and not holder["ld"].stop_reason:
                holder["ld"].stop("attempts-limit")

        clock = GatedClock(gate)
        c = fakes.Scripted(clock, lambda m, p, d: s3.Response(200, b"x", sent=True, seconds=0.01))
        ld = holder["ld"] = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.start_probe("base", interval=1.0)
        t = ld._probe
        t.join(10)
        self.assertFalse(t.is_alive())
        self.assertEqual(len(c.sent), 1)  # one GET, then the stop in its wait
        self.assertEqual((ld.probe_snapshot()["state"], ld.stop_reason), ("run-stopped", "attempts-limit"))

    def run_load(self, inject):
        """``load.run`` in a thread, a hold in flight; ``inject`` set: the
        probe's GET raises once the hold has sent its first PUT."""
        from r110 import load as load_mod
        held = threading.Event()

        def answer(m, path, d):
            if m == "PUT" and "/h" in path:
                held.set()
            if m == "GET" and path.endswith("/base") and inject:
                self.assertTrue(held.wait(10))
                raise RuntimeError("injected")
            return fakes.ok(m) if m != "GET" else s3.Response(200, b"x", sent=True, seconds=0.01)

        c = fakes.Scripted(common.Clock(), answer)
        with open(os.path.join(self.dir, "run.json"), "w") as f:
            json.dump({"run_id": "run-p"}, f)
        ctl = os.path.join(self.dir, "control")
        os.makedirs(ctl)
        steps = [{"kind": "put", "keys": ["base"], "stage": "3"},
                 {"kind": "start-probe", "key": "base", "interval": 0.05, "stage": "3"},
                 {"kind": "hold", "prefix": "h", "interval": 0.05, "stage": "4"}]
        for n, s in enumerate(steps, 1):
            common.atomic_write_json(os.path.join(ctl, f"{n:06d}.json"), s)
        args = argparse.Namespace(run_dir=self.dir, endpoint=["http://x:1"], limits=json.dumps({"rate_per_s": 20}),
                                  bucket="r110", object_size=512, heartbeat=None, heartbeat_id=None)
        out = {}
        t = threading.Thread(target=lambda: out.setdefault("rc", load_mod.run(args, client=c.factory)), daemon=True)
        t.start()
        if not inject:
            self.assertTrue(held.wait(10))
            open(os.path.join(ctl, "000003.done"), "w").close()
            common.atomic_write_json(os.path.join(ctl, "000004.json"), {"kind": "finish", "stage": "7"})
        t.join(30)
        if t.is_alive():  # never stopped: end it, then fail
            common.StopFile(os.path.join(self.dir, "stop.json")).stop("operator", "test", 0)
            t.join(30)
            self.fail("the load went on after its baseline probe was lost")
        return out["rc"], common.read_json(os.path.join(self.dir, "status.json"))

    def test_the_load_ends_its_steps_and_exits_stopped_when_the_probe_is_lost(self):
        rc, st = self.run_load(inject=True)
        self.assertEqual((rc, st["exit"], st["stopped"]), (3, "stopped", "load-error"))
        self.assertEqual([s["kind"] for s in st["steps"]], ["put", "start-probe", "hold"])
        self.assertEqual(st["background_left"], [])
        bp = st["baseline_probe"]
        self.assertEqual((bp["state"], bp["stage"], bp["ended_stage"]), ("failed", "3", "4"))

    def test_a_normal_end_records_the_probe_ended(self):
        rc, st = self.run_load(inject=False)
        self.assertEqual((rc, st["exit"], st["stopped"]), (0, "finished", None))
        self.assertEqual(st["baseline_probe"]["state"], "ended")


class ChurnEnd(Base):
    """A2 (after-0.2.0): the churn step says why it ended, so that a churn
    cut short is never taken for the planned one (virtual clock: the
    schedule's time moves only by the churn's own waits)."""

    def churn(self, answer, limits=None, act=None, **step):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, answer)
        ld = self.load(c, dict({"max_live": 100}, **(limits or {})), clock)
        if act:
            act(ld, c)
        return ld, ld.step(dict({"kind": "churn", "stage": "6", "prefix": "c", "seconds": 20, "rate": 1.0,
                                 "min_live": 2}, **step))

    def fresh(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = self.tmp.name

    def test_the_planned_schedule_ends_schedule_done(self):
        ld, out = self.churn(fakes.ok)
        self.assertEqual(out["end_reason"], "schedule-done")
        self.assertEqual((out["iterations"], out["planned_seconds"]), (20, 20))
        self.assertGreaterEqual(out["seconds"], 20)
        self.assertFalse(out["deadline_reached"])

    def test_a_full_live_set_ends_it_live_limit(self):
        """Lost replies keep their keys live (and out of the churn's delete
        order): the live set fills and a PUT finds it full, long before the
        schedule's end; the step's deadline is not reached."""
        lost = s3.Response(0, b"", error="timeout", sent=True)
        ld, out = self.churn(lambda m, *a: lost if m == "PUT" else fakes.ok(m), {"max_live": 3})
        self.assertEqual(out["end_reason"], "live-limit")
        self.assertEqual(out["iterations"], 3)
        self.assertLess(out["seconds"], 20)
        self.assertFalse(out["deadline_reached"])
        self.assertEqual(out["counts"].get("churn-live-limit"), 1)
        self.assertIsNone(ld.stop_reason)  # the step ends; the driver decides the stop

    def test_a_stop_and_a_stage_deadline_are_their_own_ends(self):
        n = {"puts": 0}

        def stop_after_three(m, *a):
            if m == "PUT":
                n["puts"] += 1
                if n["puts"] == 3:
                    holder["ld"].stop("operator")
            return fakes.ok(m)

        holder = {}
        ld, out = self.churn(stop_after_three, act=lambda ld, c: holder.update(ld=ld))
        self.assertEqual((out["end_reason"], ld.stop_reason), ("stopped", "operator"))
        self.fresh()
        ld, out = self.churn(fakes.ok, max_seconds=5)
        self.assertEqual(out["end_reason"], "stage-deadline")
        self.assertTrue(out["deadline_reached"])

    def test_an_error_leaves_no_end_reason(self):
        with self.assertRaises(RuntimeError):
            self.churn(mock.Mock(side_effect=RuntimeError("client bug")))

    def slow(self, put_s, limits=None, first_s=None):
        """A churn whose every PUT takes ``put_s`` of the virtual clock
        (``first_s`` for the first one)."""
        holder, n = {}, {"puts": 0}

        def answer(m, *a):
            if m == "PUT":
                n["puts"] += 1
                holder["clock"].advance(first_s if first_s is not None and n["puts"] == 1 else put_s)
            return fakes.ok(m)

        ld, out = self.churn(answer, limits, act=lambda ld, c: holder.update(clock=c.clock, c=c))
        return ld, out, holder["c"]

    def test_requests_that_take_time_do_not_stretch_the_schedule(self):
        """Review of #89: the churn runs on a fixed schedule (start + i /
        rate). PUTs taking 0.6 s used to add 0.6 s to every 1 s period
        (12 or 13 iterations of 20); they now fit in it."""
        from r110 import driver
        ld, out, _ = self.slow(0.6)
        self.assertEqual((out["end_reason"], out["iterations"]), ("schedule-done", 20))
        self.assertTrue(driver.churn_end(out, 20, 1.0)["done"])

    def test_a_churn_that_cannot_keep_its_schedule_is_not_done(self):
        """PUTs of 1.5 s against a 1 s period: 14 iterations of 20, below
        the 90 % floor, although the schedule's time ran out."""
        from r110 import driver
        ld, out, _ = self.slow(1.5)
        self.assertEqual((out["end_reason"], out["iterations"]), ("schedule-done", 14))
        end = driver.churn_end(out, 20, 1.0)
        self.assertEqual((end["min_iterations"], end["done"]), (18, False))

    def test_catching_up_stays_within_the_rate_and_burst(self):
        """A first PUT of 10 s puts the churn 10 iterations behind; it
        catches up as fast as the budget lets it, never faster."""
        ld, out, c = self.slow(0.0, {"rate_per_s": 4, "burst": 2}, first_s=10.0)
        self.assertEqual((out["end_reason"], out["iterations"]), ("schedule-done", 20))
        times = [t for t, *_ in c.sent]
        self.assertLessEqual(windows(times, 1.0), 4 + 2)
        self.assertGreater(windows(times, 1.0), 2)  # it did catch up (two requests an iteration)


class LScale(Base):
    """L-T4 (r110-l-plan.md §7): the load at L's rate, burst and concurrency
    (100/s, 25, 32), and its live keys kept without a scan per key."""

    def test_l_rate_held_with_l_burst_and_concurrency(self):
        """Real time, the budget's limits alone (no step rate, as the
        verification's reads): requests of 0.2 s each (32 in flight hold up to
        160/s) start at about 100 a second, the burst used and never passed in
        any second, never more than 32 in flight. The ledger's ``fsync`` is
        not timed here (the disk is LM's M4, not the tool's pacing)."""
        c = fakes.Scripted(common.Clock(), fakes.ok, hold=0.2)
        ld = self.load(c, {"rate_per_s": 100.0, "burst": 25, "concurrency": 32, "max_attempts": 10_000},
                       clock=common.Clock())
        with mock.patch.object(ledger.os, "fsync", lambda fd: None):
            out = ld.step({"kind": "put", "stage": "5", "keys": [f"k{i:05d}" for i in range(400)]})
        times = [t for t, *_ in c.sent]
        self.assertEqual(len(times), 400)
        span = max(times) - min(times)
        self.assertGreaterEqual(400 / span, 90, out)
        self.assertGreater(windows(times, 1.0), 100)
        self.assertLessEqual(windows(times, 1.0), 100 + 25)
        self.assertLessEqual(c.max_inflight, 32)
        self.assertGreater(c.max_inflight, 4)

    def test_a_large_put_step_is_not_quadratic(self):
        """No step goes over the live keys once per key; and the bookkeeping
        of a PUT step of 2 x 10^5 keys (requests not sent) is quick, where a
        scan of the live list per key took about 2 x 10^10 comparisons."""
        ld = self.load(fakes.Scripted(common.FakeClock(), fakes.ok))

        class Counted(collections.OrderedDict):
            scans = 0

            def __iter__(self):
                Counted.scans += 1
                return super().__iter__()
        old = [f"o{i:04d}" for i in range(2000)]
        ld.live_order = Counted.fromkeys(old)
        with mock.patch.object(ld, "_pool", lambda *a, **k: None):
            ld.step({"kind": "put", "stage": "3", "keys": [f"n{i:04d}" for i in range(2000)]})
            ld.may_exist.clear()
            ld.step({"kind": "delete", "stage": "7", "keys": old})
        self.assertEqual(Counted.scans, 0)
        self.assertEqual(len(ld.live_order), 2000)
        ld.live_order = collections.OrderedDict()
        keys = [f"k{i:06d}" for i in range(200_000)]
        t0 = time.monotonic()
        with mock.patch.object(ld, "_pool", lambda *a, **k: None):
            ld.step({"kind": "put", "stage": "3", "keys": keys})
            ld.step({"kind": "put", "stage": "3", "keys": keys[:10]})
        self.assertLess(time.monotonic() - t0, 10)
        self.assertEqual(list(ld.live_order), keys)

    def test_the_churn_deletes_the_oldest_unprotected_keys_in_order(self):
        ld = self.load(fakes.Scripted(common.FakeClock(), fakes.ok), {"max_live": 100})
        ld.step({"kind": "put", "stage": "3", "keys": ["base", "a", "b", "c", "d"]})
        ld.step({"kind": "protect", "keys": ["base"]})
        out = ld.step({"kind": "churn", "stage": "6", "prefix": "n", "seconds": 3, "rate": 1.0, "min_live": 2})
        self.assertEqual(out["iterations"], 3)
        self.assertEqual(list(ld.live_order), ["base", "d", "n000000", "n000001", "n000002"])
        deleted = [path for _, m, path, _ in ld._client().sent if m == "DELETE"]
        self.assertEqual(deleted, ["/r110/a", "/r110/b", "/r110/c"])
        # Deleted by a step: out of the order, as the churn's are.
        ld.step({"kind": "delete", "stage": "7", "keys": ["d", "n000001"]})
        self.assertEqual(list(ld.live_order), ["base", "n000000", "n000002"])



def random_ledger(path, keys, ops, seed=1, lost=1):
    """A ledger as the load writes it: PUTs, DELETEs and GETs of ``keys``
    keys with every kind of outcome (``lost`` in 9 none), the bucket's and a
    list's requests, checks, and outcomes that come later than other
    intents."""
    import random
    rng = random.Random(seed)
    versions, op, lines, late = {}, 0, [], []
    for _ in range(ops):
        op += 1
        key = f"k{rng.randrange(keys):06d}"
        kind = rng.choice(("PUT", "PUT", "DELETE", "GET", "BUCKET-PUT", "LIST"))
        for attempt in (1, 2) if rng.random() < 0.1 else (1,):
            rec = {"type": "intent", "op_id": op, "attempt": attempt, "op": kind, "stage": "3", "kind": "op",
                   "budget_attempt": op, "wall_ms": op, "key": key if kind in ("PUT", "DELETE", "GET") else None}
            if kind == "PUT":
                v = versions[key] = versions.get(key, 0) + 1
                rec.update(version=v, sha256=f"{rng.getrandbits(64):016x}")
            lines.append(ledger._line(rec))
            result = rng.choice(("ack", "ack", "ack", "refused", "unknown", "not-sent", "found", "missing", None))
            if result is None and rng.random() >= lost:
                result = "ack"
            out = {"type": "outcome", "op_id": op, "attempt": attempt, "status": 200, "result": result,
                   "wall_ms": op, "seconds": 0.1, "rate_wait_s": 0.0, "concurrency_wait_s": 0.0}
            if rng.random() < 0.05:
                out["error"] = '"op_id":1, "attempt":1}'
            if result is not None:
                (late if rng.random() < 0.2 else lines).append(ledger._line(out))
            if late and rng.random() < 0.5:
                lines.append(late.pop(0))
        if rng.random() < 0.05:
            lines.append(ledger._line({"type": "check", "op_id": op, "key": key, "result": "match"}))
    lines += late
    with open(path, "w") as f:
        f.writelines(lines)


class StreamedLedger(Base):
    """L-T5 (r110-l-plan.md §7): the verification reads the ledger line by
    line, in parts of keys, as ``ledger.expected`` of the whole ledger."""

    def parts(self, p, end, n):
        work = os.path.join(self.dir, f"work-{n}")
        os.mkdir(work)
        out = []
        for j, st, un in ledger.expected_parts(p, end, n, work):
            # A part's file is gone once read.
            self.assertEqual(sorted(os.listdir(work)), sorted(f"{i}.jsonl" for i in range(j + 1, n)))
            out.append((j, st, un))
        self.assertFalse(os.path.exists(work))
        return out

    def test_the_parts_together_are_the_whole(self):
        p = os.path.join(self.dir, "l.jsonl")
        random_ledger(p, 300, 3000)
        recs, torn = ledger.read(p)
        whole = ledger.expected(recs)
        end, torn2 = ledger.complete_end(p)
        self.assertEqual((end, torn2), (os.path.getsize(p), None))
        for n in (1, 2, 7):
            state, unresolved = {}, []
            got = self.parts(p, end, n)
            self.assertEqual([j for j, *_ in got], list(range(n)))
            for j, st, un in got:
                self.assertEqual({ledger.part_of(k, n) for k in st} - {j}, set())
                state.update(st)
                unresolved += un
            with self.subTest(parts=n):
                self.assertEqual(state, whole[0])
                self.assertEqual(sorted(unresolved), sorted(whole[1]))
        self.assertGreater(len(whole[1]), 10)
        self.assertTrue(any(len(c) > 1 for c in whole[0].values()))

    def test_lines_after_the_end_are_not_read(self):
        p = os.path.join(self.dir, "l.jsonl")
        random_ledger(p, 50, 300)
        size = os.path.getsize(p)
        end, _ = ledger.complete_end(p)
        before = self.parts(p, end, 1)
        with open(p, "a") as f:
            f.write(ledger._line({"type": "intent", "op_id": 10_000, "attempt": 1, "op": "PUT", "key": "zz",
                                  "version": 1, "sha256": "x"}))
            f.write('0000 {"type":"outc')
        self.assertEqual(self.parts(p, end, 1), before)
        # Within the size read before: the same end, no torn tail.
        self.assertEqual(ledger.complete_end(p, size), (end, None))
        # A size inside a line: that line torn.
        self.assertEqual(ledger.complete_end(p, size + 5)[0], end)
        self.assertIsNotNone(ledger.complete_end(p, size + 5)[1])
        end2, torn = ledger.complete_end(p)
        self.assertGreater(end2, end)
        self.assertEqual(torn, '0000 {"type":"outc')
        self.assertIn("zz", self.parts(p, end2, 1)[0][1])

    def test_a_corrupt_line_is_an_error(self):
        for bad in ('deadbeef {"type":"intent"}\n', f"{zlib.crc32(b'not json'):08x} not json\n"):
            p = os.path.join(self.dir, "l.jsonl")
            random_ledger(p, 20, 50)
            with open(p, "a") as f:
                f.write(bad + ledger._line({"a": 1}))
            with self.subTest(bad=bad), self.assertRaisesRegex(ledger.LedgerFailure, "corrupt"):
                ledger.complete_end(p)

    def test_a_parts_memory_does_not_grow_with_the_ledger(self):
        """The same writes of 2,000 keys in 10 parts, from a ledger of them
        alone and from one ten times longer with reads, checks and the
        bucket's requests between them (as the verification's and the
        probe's): about the same peak of the Python heap, where the whole
        ledger's parse grows ten times. What stays is a part's writes and
        those still without an outcome."""
        import tracemalloc
        base = os.path.join(self.dir, "base.jsonl")
        random_ledger(base, 2_000, 6_000, lost=0.002)
        long_ = os.path.join(self.dir, "long.jsonl")
        with open(base) as f, open(long_, "w") as g:
            op = 10_000_000
            for line in f:
                g.write(line)
                for _ in range(6):
                    op += 1
                    g.write(ledger._line({"type": "intent", "op_id": op, "attempt": 1, "op": "GET", "key": "k000001",
                                          "stage": "7", "kind": "verify", "wall_ms": op}))
                    g.write(ledger._line({"type": "outcome", "op_id": op, "attempt": 1, "result": "found",
                                          "status": 200, "wall_ms": op}))
                g.write(ledger._line({"type": "check", "op_id": op, "key": "k000001", "result": "match"}))
        self.assertGreater(os.path.getsize(long_), 8 * os.path.getsize(base))
        peaks, states = [], []
        for p in (base, long_):
            end, _ = ledger.complete_end(p)
            work = os.path.join(self.dir, "w" + os.path.basename(p))
            os.mkdir(work)
            tracemalloc.start()
            try:
                got = {}
                for _j, st, _un in ledger.expected_parts(p, end, 10, work):
                    got.update((k, len(v)) for k, v in st.items())
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            states.append(got)
        self.assertEqual(states[0], states[1])
        self.assertLess(peaks[1], 1.5 * peaks[0], peaks)

    def test_the_verification_in_parts(self):
        """Against a fake S3: the verification in parts of 7 keys (8 parts)
        checks every key once and finds as the whole ledger would."""
        srv = fakes.FakeS3()
        self.addCleanup(srv.close)
        lim = dict(budget.DEFAULTS, rate_per_s=10_000, burst=50)
        ld = Load(self.dir, "run-t", [srv.url], lim, common.Clock(), None, object_size=1024)
        self.addCleanup(ld.close)
        ld.step({"kind": "create-bucket"})
        ld.step({"kind": "put", "keys": [f"k{i:02d}" for i in range(50)]})
        ld.step({"kind": "delete", "keys": [f"k{i:02d}" for i in range(10)]})
        ld.step({"kind": "put", "keys": ["k20", "k30"]})
        srv.objects["k40"] = b"another body"
        with mock.patch("r110.load.VERIFY_PART_KEYS", 7):
            out = ld.step({"kind": "verify"})
        self.assertEqual(out["parts"], 8)
        self.assertEqual((out["keys"], out["ok"], out["not_checked"]), (50, 49, 0))
        self.assertEqual([v["key"] for v in out["violations"]], ["k40"])
        recs, _ = ledger.read(ld.ledger.path)
        checks = [r["key"] for r in recs if r["type"] == "check"]
        self.assertEqual(sorted(checks), [f"k{i:02d}" for i in range(50)])
        self.assertTrue(out["complete"])
        self.assertEqual(ld.stop_reason, "integrity-violation")
        self.assertEqual([n for n in os.listdir(self.dir) if n.startswith("verify-parts-")], [])

    def test_a_verification_stopped_in_its_first_part_counts_the_rest(self):
        """Stopped during part 0 of 8: nothing more sent, every key still
        counted (``complete`` false), the ledger read once."""
        c = fakes.Scripted(common.FakeClock(), fakes.ok)
        ld = self.load(c, {"max_live": 1000})
        ld.step({"kind": "put", "keys": [f"k{i:02d}" for i in range(50)]})
        sent, reads = len(c.sent), []
        real_open = open

        def counting(path, *a, **k):
            if path == ld.ledger.path and a[:1] == ("rb",):
                reads.append(1)
            return real_open(path, *a, **k)
        orig = ld.attempt

        def stop_after_two(*a, **k):
            if len(c.sent) - sent >= 2:
                ld.stop("operator")
            return orig(*a, **k)
        with mock.patch("r110.load.VERIFY_PART_KEYS", 7), mock.patch.object(ld, "attempt", stop_after_two), \
                mock.patch("builtins.open", counting):
            out = ld.verify("7")
        self.assertEqual((out["parts"], out["keys"], out["complete"]), (8, 50, False))
        self.assertLessEqual(len(c.sent) - sent, 2 + budget.DEFAULTS["concurrency"])
        self.assertEqual(len(reads), 2)  # complete_end, then the one pass


class KeyBookkeeping(Base):
    """L-T5: one entry per key (its version and whether it may exist), and
    a key's lock only while an operation holds or waits for it."""

    def test_versions_and_may_exist_in_one_entry(self):
        ld = self.load(fakes.Scripted(common.FakeClock(), fakes.ok))
        ld.step({"kind": "put", "keys": ["a", "b"]})
        ld.step({"kind": "put", "keys": ["a"]})
        ld.step({"kind": "delete", "keys": ["b"]})
        self.assertEqual(ld._keys, {"a": 2 << 1 | 1, "b": 1 << 1})
        self.assertIn("a", ld.may_exist)
        self.assertNotIn("b", ld.may_exist)
        self.assertNotIn("c", ld.may_exist)
        self.assertEqual({"a", "b", "c"} - ld.may_exist, {"b", "c"})
        ld.step({"kind": "put", "keys": ["b"]})
        self.assertEqual(ld._keys["b"], 2 << 1 | 1)

    def test_a_keys_lock_is_given_back_after_an_exception(self):
        ld = self.load(fakes.Scripted(common.FakeClock(), fakes.ok))
        with self.assertRaises(RuntimeError):
            with ld._key_lock("k"):
                raise RuntimeError("inside")
        self.assertEqual(ld._key_locks, {})
        with ld._key_lock("k"):
            self.assertEqual(ld._key_locks["k"][1], 1)

    def test_a_keys_lock_is_kept_only_while_used(self):
        ld = self.load(fakes.Scripted(common.Clock(), fakes.ok, hold=0.05), {"concurrency": 4}, clock=common.Clock())
        inside, overlap = [], []

        def one():
            with ld._key_lock("k"):
                inside.append(1)
                overlap.append(len(inside))
                time.sleep(0.02)
                inside.pop()
        threads = [threading.Thread(target=one) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(max(overlap), 1)
        self.assertEqual(ld._key_locks, {})
        ld.step({"kind": "put", "keys": [f"k{i}" for i in range(40)]})
        self.assertEqual(ld._key_locks, {})

class BaselineProbeStall(Base):
    """Review of #88: a probe that hangs (here in a request held by the
    test) stops the run once its last tick is older than
    ``PROBE_STALL_INTERVALS`` intervals, and its end stays ``stuck`` when
    it recovers; a run stopped while the load also ends the probe is the
    probe's ``run-stopped``, never ``ended``."""

    def test_a_hung_probe_stops_the_run_and_stays_stuck(self):
        from r110 import load as load_mod
        clock = common.FakeClock()
        entered, release = threading.Event(), threading.Event()

        def answer(m, path, d):
            entered.set()
            self.assertTrue(release.wait(10))
            return s3.Response(200, b"x", sent=True, seconds=0.01)

        c = fakes.Scripted(clock, answer)
        ld = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.current_stage = "4"
        ld.start_probe("base", interval=1.0)
        self.assertTrue(entered.wait(10))  # the probe's first GET, held
        clock.advance(3.0)
        self.assertIsNone(ld.stopped())  # three intervals: not yet
        clock.advance(0.5)
        self.assertEqual(ld.stopped(), "load-error")
        rec = common.StopFile(os.path.join(self.dir, "stop.json")).reason()
        self.assertEqual((rec["reason"], rec["source"]), ("load-error", "baseline-probe"))
        st = ld.probe_snapshot()
        self.assertEqual((st["state"], st["ended_stage"], st["stuck_s"]), ("stuck", "4", 3.5))
        release.set()  # it recovers: its end stays stuck
        ld._probe.join(10)
        self.assertFalse(ld._probe.is_alive())
        self.assertEqual(ld.probe_snapshot()["state"], "stuck")
        self.assertEqual(load_mod.PROBE_STALL_INTERVALS, 3)

    def test_a_probe_that_keeps_its_ticks_is_never_stuck(self):
        """The positive control: GETs answered on schedule over many
        intervals (the virtual clock moves only by the probe's waits)."""
        clock = common.FakeClock()
        n = {"gets": 0}

        def answer(m, path, d):
            n["gets"] += 1
            if n["gets"] == 50:
                ld._probe_end.set()
            return s3.Response(200, b"x", sent=True, seconds=0.01)

        c = fakes.Scripted(clock, answer)
        ld = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.start_probe("base", interval=1.0)
        ld._probe.join(10)
        self.assertIsNone(ld.stopped())
        self.assertEqual((ld.probe_snapshot()["state"], n["gets"]), ("ended", 50))
        # Its ticks one interval apart (monotonic), the end included.
        self.assertLessEqual(ld.probe_snapshot()["max_gap_s"], 1.0)

    def test_slow_workers_holding_the_other_slots_never_starve_the_probe(self):
        """Re-review of #88: four workers with slow requests (30 s client
        timeouts) used to hold all four concurrency slots, so a healthy
        probe waited for one and was stopped as stuck. One of the four is
        kept for the probe: three workers get theirs, the fourth waits, and
        the probe's next GET is sent at once. (Without the kept slot the
        probe waits, and the slow requests are held 3.5 intervals.)"""
        events = {k: threading.Event() for k in ("slept", "go", "tick2", "done", "probe_blocked", "settled")}
        sleeps = {"n": 0}

        def gate():
            if threading.get_ident() != getattr(ld._probe, "ident", None):
                return
            sleeps["n"] += 1
            if sleeps["n"] == 1:
                events["slept"].set()
                self.assertTrue(events["go"].wait(10))
            else:
                events["tick2"].set()
                events["done"].wait(10)

        clock = GatedClock(gate)
        c = fakes.Scripted(clock, lambda m, p, d: s3.Response(200, b"x", sent=True, seconds=0.01))
        ld = self.load(c, {"rate_per_s": 1000, "burst": 50, "concurrency": 4}, clock)
        workers, held, lock = set(), [], threading.Lock()
        release = threading.Event()
        real_wait = ld.budget._lock.wait

        def wait(timeout=None):
            me = threading.get_ident()
            if me == getattr(ld._probe, "ident", None):
                events["probe_blocked"].set()
            elif me in workers:
                events["settled"].set()  # a worker waits: the slots it may use are taken
            return real_wait(timeout)

        ld.budget._lock.wait = wait

        def worker():
            with lock:
                workers.add(threading.get_ident())
            p = ld.budget.acquire("op", 0)
            with lock:
                held.append(p)
                if len(held) == 4:
                    events["settled"].set()  # every slot taken by the workers
            release.wait(10)
            p.release()

        ld.start_probe("base", interval=1.0)
        self.assertTrue(events["slept"].wait(10))
        ts = [threading.Thread(target=worker, daemon=True) for _ in range(4)]
        for t in ts:
            t.start()
        try:
            self.assertTrue(events["settled"].wait(10))
            events["go"].set()
            while not (events["tick2"].wait(0.01) or events["probe_blocked"].is_set()):
                pass
            if events["probe_blocked"].is_set() and not events["tick2"].is_set():
                clock.advance(3.5)  # the slow requests hold their slots on
            self.assertIsNone(ld.stopped())
            self.assertTrue(events["tick2"].is_set(), "the probe waited for a slot")
            self.assertEqual(len(held), 3)
            self.assertLessEqual(ld.budget.snapshot()["inflight"], 4)
        finally:
            release.set()
            events["done"].set()
            events["go"].set()
            ld._probe_end.set()
            for t in ts:
                t.join(10)
            ld._probe.join(10)
        self.assertEqual(ld.probe_snapshot()["state"], "ended")

    def test_the_gap_to_the_probes_end_counts(self):
        """The time from its last answered GET to its end is a gap too
        (here 5 intervals in its third wait, then the load's end)."""
        holder = {"n": 0}

        def gate():
            ld = holder.get("ld")
            if ld is None or threading.get_ident() != getattr(ld._probe, "ident", None):
                return
            holder["n"] += 1
            if holder["n"] == 3:
                clock.advance(5.0)
                ld._probe_end.set()

        clock = GatedClock(gate)
        c = fakes.Scripted(clock, lambda m, p, d: s3.Response(200, b"x", sent=True, seconds=0.01))
        ld = holder["ld"] = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.start_probe("base", interval=1.0)
        ld._probe.join(10)
        st = ld.probe_snapshot()
        self.assertEqual((st["state"], st["gets"]), ("ended", 3))
        self.assertGreaterEqual(st["max_gap_s"], 5.0)

    def test_answers_at_the_bound_do_not_make_a_gap(self):
        """Re-review of #88: a fast answer, then one at the 5 s bound (not
        over it) after a 0.5 s wait for its token. Measured from answers
        the gap was 10.5 s (over two intervals: never Passed); measured
        from the GETs' starts it is 5.5 s."""
        from r110 import judge
        holder = {"sleeps": 0, "gets": 0}

        def gate():
            ld = holder.get("ld")
            if ld is None or threading.get_ident() != getattr(ld._probe, "ident", None):
                return
            holder["sleeps"] += 1
            if holder["sleeps"] == 1:
                clock.advance(0.5)  # the wait before the second GET

        def answer(m, path, d):
            holder["gets"] += 1
            if holder["gets"] == 2:
                clock.advance(5.0)
                holder["ld"]._probe_end.set()
                return s3.Response(200, b"x", sent=True, seconds=5.0)
            return s3.Response(200, b"x", sent=True, seconds=0.01)

        clock = GatedClock(gate)
        c = fakes.Scripted(clock, answer)
        ld = holder["ld"] = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.start_probe("base", interval=5.0)
        ld._probe.join(10)
        st = ld.probe_snapshot()
        self.assertEqual((st["state"], st["gets"], st["last_result"]), ("ended", 2, "found"))
        self.assertIsNone(ld.stop_reason)  # 5.0 s is not over the bound
        self.assertAlmostEqual(st["max_gap_s"], 5.5, places=3)
        tl = {"baseline_probe_recorded": True, "3": {"baseline_probe_started": True},
              "baseline_probe": {"observed": st}}
        self.assertIsNone(judge.baseline_probe_lost(tl))

    def test_the_kept_slot_is_given_back_when_the_probe_ends(self):
        clock = common.FakeClock()
        c = fakes.Scripted(clock, lambda m, p, d: s3.Response(200, b"x", sent=True, seconds=0.01))
        ld = self.load(c, {"rate_per_s": 1000, "burst": 50, "concurrency": 4}, clock)
        ld.start_probe("base", interval=1.0)
        self.assertEqual(ld.budget.snapshot()["reserved_slots"], 1)
        ld.stop_probe()
        self.assertEqual(ld.budget.snapshot()["reserved_slots"], 0)
        permits = [ld.budget.acquire("op", 0) for _ in range(4)]  # all four again, none blocked
        for p in permits:
            p.release()
        self.assertEqual(ld.budget.snapshot()["inflight"], 0)

    def test_a_run_stop_and_the_loads_end_together_are_run_stopped(self):
        """The load's end sets the probe's end event after a stop (the
        race in load.run's finally): the probe's end is the run's stop."""
        holder = {}

        def gate():
            ld = holder.get("ld")
            if ld is not None and not ld.stop_reason:
                ld.stop("attempts-limit")
                ld._probe_end.set()

        clock = GatedClock(gate)
        c = fakes.Scripted(clock, lambda m, p, d: s3.Response(200, b"x", sent=True, seconds=0.01))
        ld = holder["ld"] = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        ld.start_probe("base", interval=1.0)
        ld._probe.join(10)
        self.assertEqual((ld.probe_snapshot()["state"], ld.stop_reason), ("run-stopped", "attempts-limit"))

    def test_a_probe_exception_is_stopped_before_its_end_is_recorded(self):
        """Whoever reads the probe's end ``failed`` finds the run stopped."""
        seen = []
        clock = common.FakeClock()

        def answer(m, path, d):
            raise RuntimeError("injected")

        c = fakes.Scripted(clock, answer)
        ld = self.load(c, {"rate_per_s": 1000, "burst": 50}, clock)
        real = ld.budget.stop

        def stop(reason, source="generator"):
            seen.append((reason, (ld.probe_snapshot() or {}).get("state")))
            real(reason, source)

        with mock.patch.object(ld.budget, "stop", stop):
            ld.start_probe("base", interval=1.0)
            ld._probe.join(10)
        self.assertEqual(seen, [("load-error", "running")])
        self.assertEqual(ld.probe_snapshot()["state"], "failed")


class ManualClock(common.FakeClock):
    """A virtual clock whose sleepers wake only when the test says so
    (``wake``): ``advance`` moves the time without waking anyone."""

    def __init__(self):
        super().__init__()
        self.sleepers = 0
        self._gen = 0

    def advance(self, seconds):
        with self._cond:
            self._t += seconds

    def wake(self):
        with self._cond:
            self._gen += 1
            self._cond.notify_all()

    def sleep(self, seconds, cancel=None):
        with self._cond:
            gen = self._gen
            self.sleepers += 1
            self._cond.notify_all()
            try:
                while self._gen == gen and not (cancel is not None and cancel.is_set()):
                    self._cond.wait(10)
            finally:
                self.sleepers -= 1
        return bool(cancel and cancel.is_set())

    def wait_sleepers(self, n):
        with self._cond:
            return self._cond.wait_for(lambda: self.sleepers >= n, 10)


class ProbeToken(Base):
    """Re-review of #89 (CI of b1cf26dc: the churn on its fixed schedule at
    10 iterations a second filled the 20/s bucket, the probe lost the
    tokens and the run stopped as load-error): a reserved permit waiting
    for a rate token takes the next one before any other request."""

    def test_the_probe_takes_the_next_token_before_a_worker(self):
        clock = ManualClock()
        b = budget.Budget(os.path.join(self.dir, "b"), "r", {"rate_per_s": 1, "burst": 1, "concurrency": 4}, clock)
        self.addCleanup(b.close)
        b.reserve_slot(True)
        b.acquire("op", 0).release()  # the one token of the burst used
        got = {}

        def take(name, reserved):
            got[name] = b.acquire("probe" if reserved else "op", 0, reserved=reserved)

        probe = threading.Thread(target=take, args=("probe", True), daemon=True)
        probe.start()
        self.assertTrue(clock.wait_sleepers(1))  # the probe waits for its token
        clock.advance(1.0)  # one token due; nobody woken yet
        worker = threading.Thread(target=take, args=("worker", False), daemon=True)
        worker.start()
        # Either the worker takes the token at once, or it waits too.
        with clock._cond:
            clock._cond.wait_for(lambda: "worker" in got or clock.sleepers >= 2, 10)
        self.assertNotIn("worker", got, "a worker took the token the probe waits for")
        clock.wake()
        probe.join(10)
        self.assertIn("probe", got)
        clock.advance(1.0)
        clock.wake()
        worker.join(10)
        self.assertIn("worker", got)
        for p in got.values():
            p.release()

    def test_without_a_waiting_probe_workers_take_tokens_as_before(self):
        clock = ManualClock()
        b = budget.Budget(os.path.join(self.dir, "b"), "r", {"rate_per_s": 1, "burst": 2, "concurrency": 4}, clock)
        self.addCleanup(b.close)
        b.reserve_slot(True)
        permits = [b.acquire("op", 0) for _ in range(2)]  # the burst, no wait
        self.assertEqual(clock.sleepers, 0)
        for p in permits:
            p.release()
