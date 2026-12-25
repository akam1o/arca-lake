#!/usr/bin/env python3
"""The R-110 load process (plan §6.1, §9 P1): executes the steps the driver
gives it, every HTTP attempt under the run's one budget and in the ledger.

  load.py run --run-dir DIR --endpoint URL [--endpoint URL ...]
              [--limits JSON] [--object-size N] [--bucket NAME]

The run directory must hold ``run.json`` (``run_id``) and is claimed for
the process's lifetime (``budget.Budget``: a run is never resumed). Steps
arrive as ``control/NNNNNN.json`` files (exclusively created by the
driver, executed in order); a step with ``until`` runs until the driver
creates ``control/NNNNNN.done`` or its ``max_seconds`` pass. The process
writes ``status.json`` (atomic) after every step and on exit, and ends on:
a stop (the run's stop file, a limit, a ledger failure), a ``finish``
step, or the run deadline. Its exit code: 0 finished, 3 stopped.

Step kinds: ``create-bucket``; ``put`` / ``delete`` / ``get`` (a list of
keys; ``rate`` per second at most, below the run's bucket);
``put-until-refused`` (new keys until ``refused_for`` consecutive
seconds of refusals, ``max_new`` at most); ``hold`` (one PUT attempt per
``interval`` seconds, never retried, until done); ``probe`` (if ``put``,
a PUT of a new key, and if ``get_key``, a GET of it, every ``interval``
seconds on a fixed schedule, until done); ``start-probe`` /
``stop-probe`` (the baseline-key probe of plan §6.2, in a thread of its
own: a GET of ``key`` every 5 s; 3 failures in a row, or an answer over
5 s, stop the run); ``churn`` (``rate`` PUT of a new key and DELETE of
the oldest live key per second, for ``seconds``); ``list`` (pages);
``verify`` (every key the ledger has, checked against its candidates);
``finish``. Every request of every step goes through ``Load.attempt``.
"""

import argparse
import collections
import contextlib
import hashlib
import json
import math
import os
import random
import re
import signal
import sys
import tempfile
import threading
import urllib.parse

from . import budget as budget_mod
from . import common, ledger as ledger_mod, s3

# A 503 is retried at most this many times (plan §6.1): backoff from
# RETRY_BASE_S doubling up to RETRY_MAX_S, full jitter, and no retry starts
# later than RETRY_WINDOW_S after the first refusal.
RETRIES, RETRY_BASE_S, RETRY_MAX_S, RETRY_WINDOW_S = 2, 0.2, 3.2, 10.0
# The baseline probe is stuck when its last tick (a GET answered, or its
# start) is older than this many intervals while it should run: a tool
# failure that stops the run (review of #88).
PROBE_STALL_INTERVALS = 3
# The baseline probe's stage name in the ledger; its attempts use the
# concurrency slot the budget keeps for it.
PROBE_STAGE = "probe"
# The verification reads the ledger in parts of about this many keys each
# (L-T5: its memory follows a part, never the ledger's length).
VERIFY_PART_KEYS = 20_000


class _MayExist:
    """The keys that may exist on the server: bit 0 of the load's one
    per-key entry (``Load._keys``: ``version << 1 | may exist``), so that a
    key costs one entry, not a set's and a dict's (L-T5). Read and changed
    under the load's lock."""

    def __init__(self, keys):
        self._keys = keys

    def __contains__(self, key):
        return self._keys.get(key, 0) & 1 == 1

    def add(self, key):
        self._keys[key] = self._keys.get(key, 0) | 1

    def discard(self, key):
        if key in self._keys:
            self._keys[key] &= ~1

    def clear(self):
        for k in self._keys:
            self._keys[k] &= ~1

    def __rsub__(self, keys):
        return {k for k in keys if k not in self}


class Load:
    def __init__(self, run_dir, run_id, endpoints, limits=None, clock=None, client=None,
                 bucket="r110", object_size=256 << 10, rng=None, heartbeat=None, heartbeat_id=None):
        self.clock = clock or common.Clock()
        self.run_dir = run_dir
        self.run_id = run_id
        self.bucket = bucket
        self.object_size = object_size
        self.budget = budget_mod.Budget(run_dir, run_id, limits, self.clock)
        self.ledger = ledger_mod.Ledger(os.path.join(run_dir, "ledger.jsonl"), run_id)
        self._client_factory = client or (lambda url: s3.Client(url))
        self.endpoints = list(endpoints)
        self._local = threading.local()
        self._rr = 0
        self._lock = threading.Lock()
        # key -> [lock, holders and waiters]: an entry only while one is
        # (L-T5: none kept per key).
        self._key_locks = {}
        # key -> version << 1 | may exist (``_MayExist``).
        self._keys = {}
        self.may_exist = _MayExist(self._keys)
        # The live keys oldest first (r110-l-plan.md L-T4: membership, adding
        # and removing a key, and the oldest key, without scanning the list;
        # at L it holds 10^6 keys). Changed under ``_lock``. An OrderedDict,
        # not a dict: the churn takes the oldest key again and again, and a
        # dict's iteration passes over the slots of the keys deleted before
        # it.
        self.live_order = collections.OrderedDict()
        self.counts = {}
        self.rng = rng or random.Random(1)
        self._closed = False
        self.terminated = False
        # The watchdog's heartbeat, read by the load itself too: if the
        # guard is gone as well, the load still stops within the timeout.
        self._hb = common.Heartbeat(heartbeat, heartbeat_id or run_id, 120.0, self.clock) if heartbeat else None
        self._hb_lock = threading.Lock()
        self._probe = None
        self._probe_end = threading.Event()
        self._probe_tick = None  # monotonic time of the probe's last progress
        # The baseline probe's observed state (in status.json): None until
        # start-probe; then ``state`` running, ended (stop-probe or the
        # load's end), run-stopped (the run stopped first), probe-rule (its
        # own stop rule fired) or failed (the thread ended otherwise: a tool
        # failure that stops the run, ``load-error``).
        self.probe_state = None
        # The stage of the latest step started (the probe's record says
        # where it was lost).
        self.current_stage = None
        # Keys no step of the load deletes (the baseline probe's object).
        self.protected = set()

    @property
    def stop_reason(self):
        """Why the run stopped (this process, the stop file, a limit)."""
        return self.budget.stopped()

    # -- helpers ---------------------------------------------------------------

    def _client(self):
        c = getattr(self._local, "c", None)
        if c is None:
            with self._lock:
                url = self.endpoints[self._rr % len(self.endpoints)]
                self._rr += 1
            c = self._local.c = self._client_factory(url)
        return c

    def _close_client(self):
        # Only the owning thread can see its keep-alive connection.
        client = getattr(self._local, "c", None)
        self._local.c = None
        if hasattr(client, "close"):
            try:
                client.close()
            except OSError:
                # Closing an idle socket cannot change a recorded outcome.
                pass

    def _thread_main(self, fn, *args):
        try:
            fn(*args)
        finally:
            self._close_client()

    @contextlib.contextmanager
    def _key_lock(self, key):
        """One operation at a time on ``key``."""
        with self._lock:
            entry = self._key_locks.get(key)
            if entry is None:
                entry = self._key_locks[key] = [threading.Lock(), 0]
            entry[1] += 1
        try:
            with entry[0]:
                yield
        finally:
            with self._lock:
                entry[1] -= 1
                if not entry[1]:
                    del self._key_locks[key]

    def _count(self, name, n=1):
        with self._lock:
            self.counts[name] = self.counts.get(name, 0) + n

    def stop(self, reason):
        self.budget.stop(reason)

    def stopped(self):
        if self.terminated and not self.budget.stopped():
            self.budget.stop("operator", "sigterm")
        if self._hb is not None:
            with self._hb_lock:
                stale = self._hb.check()
            if stale:
                self.budget.stop("heartbeat-lost", "load")
        self._probe_watch()
        return self.budget.stopped()

    def _probe_watch(self):
        """Stop the run when the baseline probe stopped making progress
        (its thread hung in a request or a wait) while it should run.
        Checked at every ``stopped()`` (every attempt, step loop and the
        control loop's poll)."""
        with self._lock:
            st = self.probe_state
            if st is None or st["state"] != "running" or self._probe_end.is_set():
                return
            age = self.clock.monotonic() - self._probe_tick
            if age <= PROBE_STALL_INTERVALS * st["interval"]:
                return
        if self.budget.stopped():
            return
        self.budget.stop("load-error", "baseline-probe")
        with self._lock:
            if st["state"] == "running":
                st.update(state="stuck", stuck_s=round(age, 3), ended_wall_ms=self.clock.wall_ms(),
                          ended_stage=self.current_stage)

    # -- one operation ------------------------------------------------------------

    def attempt(self, stage, kind, method, key, op_id, attempt_no, version=None, deadline=None,
                op=None, path=None, live=None):
        """One HTTP attempt: permit, intent, request, outcome. ``op`` is the
        ledger's name of the operation (default ``method``; ``BUCKET-PUT``
        and ``LIST`` for the bucket's own requests, with their ``path``).
        ``live``: the operation's ``LiveSlot`` for a new key (the attempt
        then takes no live slot of its own).
        Returns the result (``ack``, ``refused``, ``unknown``,
        ``not-sent``, ``found``, ``missing``, ``unexpected``) and leaves
        the response in ``last_response()``; or raises ``Stopped`` /
        ``LiveLimit``. Every data-plane request of the load is sent here."""
        if self.stopped():
            raise budget_mod.Stopped(self.stopped())
        op = op or method
        obj_put = op == "PUT"
        size = self.object_size if obj_put else 0
        new_live = obj_put and key not in self.may_exist
        own_slot = new_live and live is None
        permit = self.budget.acquire(kind, size, own_slot, deadline, reserved=stage == PROBE_STAGE)
        result = None
        handed = False
        try:
            # Checked again after the waits for a slot and a token, just
            # before anything is written or sent.
            reason = self.stopped()
            if reason:
                raise budget_mod.Stopped(reason)
            data = sha = None
            if obj_put:
                data, sha = s3.body(key, version, size)
            rec = {"type": "intent", "op_id": op_id, "attempt": attempt_no, "key": key, "op": op,
                   "stage": stage, "kind": kind, "budget_attempt": permit.attempt,
                   "wall_ms": self.clock.wall_ms()}
            if obj_put:
                rec.update(version=version, sha256=sha)
                with self._lock:
                    self.may_exist.add(key)
            try:
                self.ledger.write(rec)
            except ledger_mod.LedgerFailure:
                self.stop("ledger-failure")
                raise budget_mod.Stopped("ledger-failure") from None
            handed = True
            r = self._client().request(method, path or f"/{self.bucket}/{key}", data)
            self._local.response = r
            result, detail = self._classify(op, r)
            out = {"type": "outcome", "op_id": op_id, "attempt": attempt_no, "status": r.status,
                   "result": result, "wall_ms": self.clock.wall_ms(), "seconds": round(r.seconds, 6),
                   "rate_wait_s": round(permit.rate_wait_s, 6),
                   "concurrency_wait_s": round(permit.concurrency_wait_s, 6)}
            if r.error:
                out["error"] = r.error[:300]
            if detail:
                out["detail"] = detail
            try:
                self.ledger.write(out)
            except ledger_mod.LedgerFailure:
                self.stop("ledger-failure")
                raise budget_mod.Stopped("ledger-failure") from None
        finally:
            permit.release()
            # A new key's live slot back when it cannot have been stored: the
            # attempt never handed to the client, refused (503 SlowDown,
            # before any write) or never connected. A request that failed
            # once handed over may have been sent (its intent has no outcome,
            # and the ledger keeps it a candidate): its slot stays taken. The
            # operation's ``live`` slot is given back by the operation.
            if new_live and (result in ("refused", "not-sent") or (result is None and not handed)):
                with self._lock:
                    self.may_exist.discard(key)
                if own_slot:
                    self.budget.live_release()
        self._count(f"{kind}-{op}-{result}")
        if r.status >= 500 and r.status != 503:
            self.stop("unexpected-5xx")
        if method == "DELETE" and result == "ack":
            with self._lock:
                was = key in self.may_exist
                self.may_exist.discard(key)
            if was:
                self.budget.live_release()
        if result == "unexpected":
            self.stop("unexpected-response")
        if result in ("mismatch",):
            self.stop("integrity-violation")
        return result

    def last_response(self):
        return getattr(self._local, "response", None)

    @staticmethod
    def _classify(op, r):
        if r.status == 0:
            # Nothing came back: a request that may have been sent is
            # unknown; one never sent (no connection) is not.
            return ("unknown" if r.sent else "not-sent"), None
        if r.slow_down():
            return "refused", None
        if r.status >= 500:
            # Its effect unknown (and any 5xx but 503 stops the run).
            return "unknown", f"status {r.status}"
        if op == "GET":
            if r.status == 200:
                return "found", None
            if r.status == 404:
                return "missing", None
        elif op in ("PUT", "DELETE"):
            if r.status in (200, 204):
                return "ack", None
        elif r.status == 200:
            return "ack", None
        return "unexpected", f"status {r.status}"

    def operation(self, stage, kind, method, key, deadline=None, retries=RETRIES, live_cap=None):
        """A logical operation with its retries after a refusal (each a new
        attempt under the budget). Returns the last attempt's result.
        ``live_cap``: a PUT of a new key first reserves its live slot for
        the whole operation, only while the live set stays at or below
        ``live_cap`` (else ``LiveLimit``, nothing sent); the slot is kept
        if the key may exist at the end, else given back."""
        with self._key_lock(key):
            slot = None
            if live_cap is not None and method == "PUT":
                with self._lock:
                    new = key not in self.may_exist
                if new:
                    slot = self.budget.reserve_live(live_cap)
            try:
                return self._operation(stage, kind, method, key, deadline, retries, slot)
            finally:
                if slot is not None:
                    with self._lock:
                        may_exist = key in self.may_exist
                    slot.settle(may_exist)

    def _operation(self, stage, kind, method, key, deadline, retries, slot):
        op_id = self.ledger.next_operation()
        version = None
        if method == "PUT":
            with self._lock:
                e = self._keys.get(key, 0)
                version = (e >> 1) + 1
                self._keys[key] = version << 1 | e & 1
        first_refusal = None
        for n in range(retries + 1):
            result = self.attempt(stage, "retry" if n else kind, method, key, op_id, n + 1,
                                  version, deadline, live=slot)
            if result != "refused" or n == retries:
                return result
            now = self.clock.monotonic()
            first_refusal = first_refusal or now
            delay = self.rng.uniform(0, min(RETRY_MAX_S, RETRY_BASE_S * 2 ** n))
            if now + delay - first_refusal > RETRY_WINDOW_S:
                return result
            if self.clock.sleep(delay, self.budget._cancel):
                raise budget_mod.Stopped(self.stopped() or "stopped")
        return result

    # -- steps ----------------------------------------------------------------

    def _pool(self, items, fn, rate=None, deadline=None, until=None):
        """Run ``fn(item)`` over ``items`` with the run's concurrency, at most
        ``rate`` starts per second. A worker whose operation ended refused
        waits a growing backoff before its next one (plan §6.1)."""
        items = iter(items)
        it_lock = threading.Lock()
        pace = {"next": self.clock.monotonic()}

        def worker():
            refusals = 0
            while True:
                if self.stopped() or (until and until()):
                    return
                if deadline is not None and self.clock.monotonic() >= deadline:
                    return
                with it_lock:
                    try:
                        item = next(items)
                    except StopIteration:
                        return
                    if rate:
                        now = self.clock.monotonic()
                        start = max(now, pace["next"])
                        pace["next"] = start + 1.0 / rate
                        wait = start - now
                    else:
                        wait = 0
                if wait > 0 and self.clock.sleep(wait, self.budget._cancel):
                    return
                try:
                    result = fn(item)
                except budget_mod.Stopped:
                    return
                except budget_mod.LiveLimit:
                    self._count("live-limit")
                    return
                except ledger_mod.LedgerFailure:
                    self.stop("ledger-failure")
                    return
                except Exception:  # noqa: BLE001 - a worker that fails stops the run, never silently
                    self.stop("load-error")
                    return
                if result == "refused":
                    refusals += 1
                    delay = self.rng.uniform(0, min(RETRY_MAX_S, RETRY_BASE_S * 2 ** min(refusals, 5)))
                    if self.clock.sleep(delay, self.budget._cancel):
                        return
                else:
                    refusals = 0

        threads = [threading.Thread(target=self._thread_main, args=(worker,), daemon=True)
                   for _ in range(int(self.budget.limits["concurrency"]))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    def step(self, s, done=lambda: False):
        """Execute one step (a dict) and return its summary."""
        kind, stage = s["kind"], s.get("stage", "")
        self.current_stage = stage
        t0 = self.clock.monotonic()
        w0 = self.clock.wall_ms()  # t0 on the wall clock the ledger's records use
        deadline = t0 + s["max_seconds"] if s.get("max_seconds") else None
        with self._lock:
            before = dict(self.counts)
        out = {}
        if kind == "create-bucket":
            try:
                out["result"] = self.attempt(stage, "op", "PUT", None, self.ledger.next_operation(), 1,
                                             deadline=deadline, op="BUCKET-PUT", path=f"/{self.bucket}")
                out["status"] = self.last_response().status
            except budget_mod.Stopped:
                out["result"] = "stopped"
        elif kind in ("put", "delete", "get"):
            method = kind.upper()
            if method == "PUT":
                with self._lock:
                    for k in s["keys"]:
                        self.live_order.setdefault(k)
            keys = s["keys"]
            if method == "DELETE":
                with self._lock:
                    kept = {k for k in keys if k in self.protected}
                if kept:
                    out["protected_not_deleted"] = sorted(kept)
                if kept:
                    keys = [k for k in keys if k not in kept]
            self._pool(keys, lambda k: self.operation(stage, "op", method, k, deadline),
                       s.get("rate"), deadline)
            if method == "DELETE":
                with self._lock:
                    for k in s["keys"]:
                        if k not in self.may_exist:
                            self.live_order.pop(k, None)
        elif kind == "put-until-refused":
            prefix, max_new = s["prefix"], s["max_new"]
            state = {"refused_since": None, "reached": False, "headroom_reached": False}

            headroom = s.get("live_headroom", 0)

            def put_new(k):
                # The fill keeps ``live_headroom`` live slots free for the
                # hold's and the probes' attempts (each takes a slot while it
                # runs; a refused one gives it back). Each fill PUT reserves
                # its slot before it starts, against the slots of the PUTs
                # already started too (the workers run concurrently).
                try:
                    r = self.operation(stage, "op", "PUT", k, deadline,
                                       live_cap=self.budget.limits["max_live"] - headroom)
                except budget_mod.LiveLimit:
                    state["headroom_reached"] = True
                    raise
                now = self.clock.monotonic()
                if r == "refused":
                    state["refused_since"] = state["refused_since"] or now
                    if now - state["refused_since"] >= s.get("refused_for", 30):
                        state["reached"] = True
                elif r == "ack":
                    state["refused_since"] = None
                    with self._lock:
                        self.live_order.setdefault(k)
                return r

            self._pool((f"{prefix}{i:06d}" for i in range(max_new)), put_new, s.get("rate"),
                       deadline, until=lambda: state["reached"])
            out["refusal_reached"] = state["reached"]
            out["headroom_reached"] = state["headroom_reached"]
        elif kind in ("hold", "probe"):
            i = 0
            # A fixed schedule (start + i * interval): any window of n
            # intervals holds n attempts.
            interval = s.get("interval", 1.0)
            while not done() and not self.stopped():
                if deadline is not None and self.clock.monotonic() >= deadline:
                    break
                try:
                    if kind == "hold" or s.get("put"):
                        self.operation(stage, "probe" if kind == "probe" else "op", "PUT",
                                       f"{s['prefix']}{i:06d}", deadline, retries=0)
                    if kind == "probe" and s.get("get_key"):
                        self.operation(stage, "probe", "GET", s["get_key"], deadline, retries=0)
                except budget_mod.LiveLimit:
                    # No live slot this tick (the live set is full): counted,
                    # and the schedule goes on.
                    self._count(f"{kind}-live-limit")
                except budget_mod.Stopped:
                    break
                i += 1
                wait = t0 + i * interval - self.clock.monotonic()
                if wait > 0 and self.clock.sleep(wait, self.budget._cancel):
                    break
            out["attempts"] = i
        elif kind == "churn":
            end = t0 + s["seconds"]
            prefix, rate = s.get("prefix"), s.get("rate", 1.0)
            i = 0
            # Why the churn ended: ``schedule-done`` (its planned seconds
            # ran), ``stopped`` (the run stopped), ``stage-deadline``, or
            # ``live-limit`` (a PUT found the live set full). Only the first
            # is the planned churn; an exception leaves none (the step's
            # result then carries ``error``).
            why = None
            # Why an iteration sent no DELETE, per 600 s window of the churn
            # (T8): its PUT not acknowledged (the live set did not grow), or
            # the live set at its minimum otherwise.
            nwin = max(1, math.ceil(s["seconds"] / 600))
            skipped = {"put-not-acknowledged": [0] * nwin, "at-min-live": [0] * nwin}
            while True:
                if self.clock.monotonic() >= end:
                    why = "schedule-done"
                    break
                if self.stopped():
                    why = "stopped"
                    break
                if deadline is not None and self.clock.monotonic() >= deadline:
                    why = "stage-deadline"
                    break
                try:
                    # ``keys``: the keys to PUT, in order (M writes again keys
                    # it deleted); else new keys of ``prefix``.
                    if "keys" in s:
                        if i >= len(s["keys"]):
                            raise ValueError(f"the churn's {len(s['keys'])} keys are used")
                        k = s["keys"][i]
                    else:
                        k = f"{prefix}{i:06d}"
                    put = self.operation(stage, "op", "PUT", k, deadline)
                    with self._lock:
                        if put == "ack":
                            self.live_order.setdefault(k)
                        # The oldest live key that is not protected (only the
                        # protected keys before it are passed over).
                        old = next((key for key in self.live_order if key not in self.protected), None)
                        if old is not None and len(self.live_order) > s.get("min_live", 0):
                            del self.live_order[old]
                        else:
                            old = None
                    if old is not None:
                        self.operation(stage, "op", "DELETE", old, deadline)
                    else:
                        w = min(nwin - 1, int((self.clock.monotonic() - t0) // 600))
                        skipped["put-not-acknowledged" if put != "ack" else "at-min-live"][w] += 1
                except budget_mod.Stopped as e:
                    why = "stage-deadline" if e.reason == "stage-deadline" else "stopped"
                    break
                except budget_mod.LiveLimit:
                    self._count("churn-live-limit")
                    why = "live-limit"
                    break
                i += 1
                # A fixed schedule (start + i / rate), as the hold's: the
                # time an iteration's requests take is not added to its
                # period; one behind its time starts at once, the budget's
                # rate and burst still bounding every attempt.
                wait = t0 + i / rate - self.clock.monotonic()
                if wait > 0 and self.clock.sleep(wait, self.budget._cancel):
                    why = "stopped"
                    break
            # ``iterations``: the iterations whose PUT and (when one was due)
            # DELETE operations were made, whatever their outcome.
            out["iterations"] = i
            out["end_reason"] = why
            out["planned_seconds"] = s["seconds"]
            out["rate"] = rate
            # The churn's start and end on the wall clock of the ledger's
            # intents (T8: its 600 s windows start here), and its length on
            # the monotonic clock (a wall clock that moved shows against it).
            out["delete_skipped"] = skipped
            out["start_wall_ms"] = w0
            out["end_wall_ms"] = self.clock.wall_ms()
            out["monotonic_s"] = round(self.clock.monotonic() - t0, 3)
        elif kind == "list":
            pages = 0
            token = None
            while pages < s.get("max_pages", 100) and not self.stopped():
                q = "?list-type=2" + (f"&continuation-token={urllib.parse.quote(token, safe='')}" if token else "")
                try:
                    res = self.attempt(stage, "list", "GET", None, self.ledger.next_operation(), 1,
                                       deadline=deadline, op="LIST", path=f"/{self.bucket}{q}")
                except budget_mod.Stopped:
                    break
                pages += 1
                text = self.last_response().payload.decode(errors="replace")
                if res != "ack" or "<IsTruncated>true</IsTruncated>" not in text:
                    out["last"] = res
                    break
                m = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", text)
                if not m:
                    out["error"] = "a truncated page without a continuation token"
                    break
                token = m.group(1)
            out["pages"] = pages
        elif kind == "protect":
            with self._lock:
                self.protected.update(s["keys"])
        elif kind == "start-probe":
            self.start_probe(s["key"], s.get("interval", 5.0))
        elif kind == "stop-probe":
            self.stop_probe()
        elif kind == "verify":
            out.update(self.verify(stage, deadline))
        elif kind == "finish":
            pass
        else:
            raise ValueError(f"unknown step kind {kind!r}")
        with self._lock:
            now = dict(self.counts)
        out["counts"] = {k: v - before.get(k, 0) for k, v in now.items() if v != before.get(k, 0)}
        out["seconds"] = round(self.clock.monotonic() - t0, 3)
        out["deadline_reached"] = bool(deadline is not None and self.clock.monotonic() >= deadline)
        return out

    def verify(self, stage, deadline=None):
        """Read every key the ledger knows and check it against its candidate
        states (plan §8 C5). Each read is an attempt under the budget."""
        # The ledger as it is now (its later lines are this verification's
        # and the probe's reads; its size read under the ledger's lock, so at
        # a line's end), in parts of keys (L-T5): one pass gives each part
        # its writes and outcomes, then a part at a time.
        with self.ledger._lock:
            size = os.path.getsize(self.ledger.path)
        end, torn = ledger_mod.complete_end(self.ledger.path, size)
        with self._lock:
            parts = max(1, math.ceil(len(self._keys) / VERIFY_PART_KEYS))
        results = {"keys": 0, "unresolved_attempts": 0, "torn_tail": torn is not None,
                   "ok": 0, "violations": [], "unknown_resolved": 0, "not_checked": 0, "parts": parts}
        lock = threading.Lock()
        state = {}

        def check(key):
            cands = state[key]
            with self._key_lock(key):
                op_id = self.ledger.next_operation()
                res = self.attempt(stage, "verify", "GET", key, op_id, 1, deadline=deadline)
                r = self.last_response()
                if res == "found":
                    got = ("body-sha", hashlib.sha256(r.payload).hexdigest())
                elif res == "missing":
                    got = ("absent",)
                else:
                    got = None
                ok = got is not None and any(
                    (c == ledger_mod.ABSENT and got == ("absent",)) or
                    (c[0] == "body" and got[0] == "body-sha" and c[2] == got[1]) for c in cands)
                try:
                    self.ledger.write({"type": "check", "op_id": op_id, "key": key,
                                       "result": "match" if ok else ("unread" if got is None else "mismatch"),
                                       "wall_ms": self.clock.wall_ms()})
                except ledger_mod.LedgerFailure:
                    self.stop("ledger-failure")
                    raise budget_mod.Stopped("ledger-failure") from None
            with lock:
                if got is None:
                    results["not_checked"] += 1
                elif ok:
                    results["ok"] += 1
                    if len(cands) > 1:
                        results["unknown_resolved"] += 1
                else:
                    results["violations"].append({"key": key, "got": list(got),
                                                  "candidates": sorted(list(c) for c in cands)})
            return "ack"

        work = tempfile.mkdtemp(prefix="verify-parts-", dir=self.run_dir)
        for _j, state, unresolved in ledger_mod.expected_parts(self.ledger.path, end, parts, work):
            results["keys"] += len(state)
            results["unresolved_attempts"] += len(unresolved)
            del unresolved
            # Once stopped (or past the deadline) nothing is sent: the parts
            # left are only counted.
            self._pool(sorted(state), check, None, deadline)
        state = None
        checked = results["ok"] + len(results["violations"]) + results["not_checked"]
        results["complete"] = checked == results["keys"] and results["not_checked"] == 0
        if results["violations"]:
            self.stop("integrity-violation")
        return results

    # -- the baseline-key probe (plan §6.2) ------------------------------------

    def start_probe(self, key, interval=5.0, max_seconds=5.0, failures=3, timeout=5.0):
        """A GET of ``key`` every ``interval`` seconds (a fixed schedule), in
        a thread of its own, until the run stops or ``stop_probe``; each
        under the budget and in the ledger. ``failures`` consecutive
        failures (not found, an error, or a response over ``max_seconds``)
        stop the run (``probe``). Requests time out after ``timeout``."""
        if self._probe is not None:
            return
        with self._lock:
            self.protected.add(key)
        self._probe_end.clear()
        with self._lock:
            self._probe_tick = self.clock.monotonic()
            # ``max_gap_s``: the longest time between the starts of its GETs
            # (and from its start to the first, and from the last to its
            # end), on the monotonic clock. Starts, not answers: answers
            # anywhere within the 5 s bound move them by at most that bound,
            # and a healthy probe's starts keep its schedule (re-review of
            # #88). The stall check keeps the answered ticks above.
            last_start = [self._probe_tick]
            st = self.probe_state = {"key": key, "state": "running", "stage": self.current_stage,
                                     "interval": interval, "started_wall_ms": self.clock.wall_ms(), "gets": 0,
                                     "last_result": None, "max_gap_s": 0.0}
        self.budget.reserve_slot(True)

        def tick():
            # Under self._lock: a GET answered.
            self._probe_tick = self.clock.monotonic()

        def start_tick():
            # Under self._lock: a GET starting, or the probe's end.
            now = self.clock.monotonic()
            st["max_gap_s"] = round(max(st["max_gap_s"], now - last_start[0]), 6)
            last_start[0] = now

        def end(state, **detail):
            # The first end recorded stays (a probe found stuck keeps it).
            with self._lock:
                if st["state"] == "running":
                    start_tick()
                    st.update(state=state, ended_wall_ms=self.clock.wall_ms(), ended_stage=self.current_stage,
                              **detail)

        def loop():
            c = self._client_factory(self.endpoints[0])
            if hasattr(c, "timeout"):
                c.timeout = timeout
            self._local.c = c
            bad, t0, i = 0, self.clock.monotonic(), 0
            while not self._probe_end.is_set() and not self.stopped():
                with self._lock:
                    start_tick()
                try:
                    res = self.operation(PROBE_STAGE, "probe", "GET", key, retries=0)
                except (budget_mod.Stopped, ledger_mod.LedgerFailure):
                    return "run-stopped"
                with self._lock:
                    st["gets"] += 1
                    st["last_result"] = res
                    tick()
                r = self.last_response()
                slow = r is not None and r.seconds > max_seconds
                ok = res == "found" and not slow
                bad = 0 if ok else bad + 1
                self._count("baseline-probe-" + ("ok" if ok else "failed"))
                # Plan §6.2: 3 consecutive failures, or one answer over 5 s.
                if bad >= failures or slow:
                    self.stop("probe")
                    return "probe-rule"
                i += 1
                wait = t0 + i * interval - self.clock.monotonic()
                if wait > 0 and self.clock.sleep(wait, self._probe_end):
                    break
            # A run that stopped is the probe's end whatever ended its wait
            # (the load's end sets ``_probe_end`` after a stop too).
            return "run-stopped" if self.budget.stopped() else "ended"

        def run():
            # Any other end of the thread (an exception, a LiveLimit on a
            # GET) loses the probe the plan requires (§6.2) while the run
            # goes on: a tool failure that stops the run, recorded.
            try:
                end(loop())
            except BaseException as e:  # noqa: BLE001 - the run is stopped, then the end recorded
                try:
                    self.budget.stop("load-error", "baseline-probe")
                except Exception:  # noqa: BLE001 - the in-memory stop is set before the file
                    pass
                finally:
                    end("failed", error=f"{type(e).__name__}: {e}"[:500])
            finally:
                self.budget.reserve_slot(False)

        self._probe = threading.Thread(target=self._thread_main, args=(run,), daemon=True)
        self._probe.start()

    def probe_snapshot(self):
        with self._lock:
            return dict(self.probe_state) if self.probe_state is not None else None

    def stop_probe(self):
        self._probe_end.set()
        if self._probe is not None:
            self._probe.join(60)
            self._probe = None

    def close(self):
        if self._closed:
            return
        self._closed = True
        self.stop_probe()
        self._close_client()
        self.ledger.close()
        self.budget.close()


def write_status(run_dir, status):
    common.atomic_write_json(os.path.join(run_dir, "status.json"), status)


def run(args, clock=None, client=None):
    with open(os.path.join(args.run_dir, "run.json")) as f:
        run_id = json.load(f)["run_id"]
    limits = json.loads(args.limits) if args.limits else None
    load = Load(args.run_dir, run_id, args.endpoint, limits, clock, client, args.bucket, args.object_size,
                heartbeat=args.heartbeat, heartbeat_id=args.heartbeat_id)
    control = os.path.join(args.run_dir, "control")
    os.makedirs(control, exist_ok=True)
    n, steps = 1, []
    rc = 0
    lock = threading.Lock()
    background = {}  # n -> thread of a step running beside the next ones
    running = set()  # the background steps not ended yet
    ending = threading.Event()  # set at the end: background steps stop

    def status(current):
        # A step's keys as their number (L-T5: a list of 10^5 keys and more
        # is the driver's, never copied into every status).
        if current is not None and "keys" in current:
            current = dict({k: v for k, v in current.items() if k != "keys"}, keys_n=len(current["keys"]))
        with lock:
            write_status(args.run_dir, {"run_id": run_id, "step": n, "running": current, "steps": list(steps),
                                        "background": sorted(running), "budget": load.budget.snapshot(),
                                        "baseline_probe": load.probe_snapshot()})

    def execute(num, s, done_path):
        try:
            out = load.step(s, done=lambda: os.path.exists(done_path) or ending.is_set() or bool(load.stopped()))
        except Exception as e:  # noqa: BLE001 - a step that fails stops the run, recorded
            load.stop("load-error")
            out = {"error": f"{type(e).__name__}: {e}"[:500]}
        finally:
            with lock:
                running.discard(num)
        with lock:
            steps.append({"n": num, "kind": s["kind"], "stage": s.get("stage"), "result": out})
        status(None)

    # A SIGTERM (the guard's, after its grace) ends the load like a stop:
    # its status is still written. The handler only sets a flag.
    def on_term(*_):
        load.terminated = True

    try:
        signal.signal(signal.SIGTERM, on_term)
    except ValueError:
        pass  # not the main thread (tests)
    try:
        while True:
            if load.stopped():
                rc = 3
                break
            path = os.path.join(control, f"{n:06d}.json")
            if not os.path.exists(path):
                load.clock.sleep(0.2, load.budget._cancel)
                continue
            s = common.read_json(path)
            done_path = os.path.join(control, f"{n:06d}.done")
            status(s)
            if s.get("background"):
                # The same Load (one budget, one ledger, one stop): a step
                # that runs until its done file, beside the steps after it.
                t = threading.Thread(target=load._thread_main, args=(execute, n, s, done_path), daemon=True)
                background[n] = t
                with lock:
                    running.add(n)
                t.start()
            else:
                execute(n, s, done_path)
            n += 1
            if s["kind"] == "finish":
                break
        if load.stopped():
            rc = 3
    finally:
        ending.set()
        for t in background.values():
            t.join(120)
        left = [k for k, t in background.items() if t.is_alive()]
        load.stop_probe()
        with lock:
            write_status(args.run_dir, {"run_id": run_id, "step": n, "running": None, "steps": list(steps),
                                        "background_left": left, "budget": load.budget.snapshot(),
                                        "baseline_probe": load.probe_snapshot(),
                                        "stopped": load.stop_reason, "exit": "stopped" if rc else "finished"})
        load.close()
    return rc


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("command", choices=["run"])
    p.add_argument("--run-dir", required=True)
    p.add_argument("--endpoint", action="append", required=True)
    p.add_argument("--limits", help="JSON overrides of the campaign's limits (never above them)")
    p.add_argument("--campaign", default="0.2.0", choices=sorted(budget_mod.CEILINGS),
                   help="whose limits (budget.CEILINGS) bound --limits")
    p.add_argument("--bucket", default="r110")
    p.add_argument("--object-size", type=int, default=256 << 10)
    p.add_argument("--heartbeat-id", help="the run id the heartbeat names (default: this run's)")
    p.add_argument("--heartbeat", help="the watchdog's heartbeat file (stop 120 s after the last beat)")
    args = p.parse_args(argv)
    ceil = budget_mod.CEILINGS[args.campaign]
    if args.limits:
        over = {k: v for k, v in json.loads(args.limits).items()
                if k not in ceil or not budget_mod.valid_limit(v) or v > ceil[k]}
        if over:
            p.error(f"limits above the plan's or not finite positive numbers: {over}")
    # The campaign's limits, then the approved ones: none left at another
    # campaign's.
    args.limits = json.dumps(dict(ceil, **(json.loads(args.limits) if args.limits else {})))
    if not 0 < args.object_size <= 256 << 10:
        p.error("object size above the plan's 256 KiB")
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
