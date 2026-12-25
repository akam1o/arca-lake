"""Clocks, atomic files and stop reasons shared by the R-110 tools.

Times: ``Clock.monotonic()`` (seconds, for intervals and deadlines, never
affected by wall-clock changes) and ``Clock.wall_ms()`` (Unix
milliseconds, for records only). Wall time comes from ``time.time_ns()``,
never from formatted ``date`` output (the test hosts' ``date +%3N`` does
not zero-pad, ADR-0035 report §7.5).
"""

import json
import math
import os
import threading
import time


class Clock:
    """The real clocks."""

    def monotonic(self):
        return time.monotonic()

    def wall_ms(self):
        return time.time_ns() // 1_000_000

    def sleep(self, seconds, cancel=None):
        """Sleep, returning early (True) when ``cancel`` (an Event) is set."""
        if seconds <= 0:
            return bool(cancel and cancel.is_set())
        if cancel is None:
            time.sleep(seconds)
            return False
        return cancel.wait(seconds)


class FakeClock(Clock):
    """A virtual clock for tests: time moves only by ``advance`` or by a
    sleeping thread (which moves it to its own wake-up time). Thread-safe."""

    def __init__(self, start=1000.0, wall_ms=1_800_000_000_000):
        self._t = start
        self._wall0 = wall_ms
        self._start = start
        self._cond = threading.Condition()

    def monotonic(self):
        with self._cond:
            return self._t

    def wall_ms(self):
        with self._cond:
            return self._wall0 + int((self._t - self._start) * 1000)

    def advance(self, seconds):
        with self._cond:
            self._t += seconds
            self._cond.notify_all()

    def sleep(self, seconds, cancel=None):
        if cancel is not None and cancel.is_set():
            return True
        with self._cond:
            target = self._t + max(seconds, 0)
            if self._t < target:
                self._t = target
                self._cond.notify_all()
        return bool(cancel and cancel.is_set())


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_json(path, obj):
    """Write ``obj`` to ``path`` atomically and durably (temporary file,
    fsync, rename, fsync of the directory)."""
    d = os.path.dirname(os.path.abspath(path))
    tmp = f"{path}.tmp-{os.getpid()}-{threading.get_ident()}"
    with open(tmp, "w") as f:
        if hasattr(obj, "dump_json"):
            # A ledger's records (``ledger.Records``): the same bytes as
            # ``json.dump``'s, written a record at a time (L-T5).
            obj.dump_json(f)
        else:
            json.dump(obj, f, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fsync_dir(d)


def free_floor(total, gib, pct):
    """The free bytes a file system must keep: ``gib`` GiB, or ``pct`` per
    cent of its ``total`` bytes if more (r110-next-plan.md §9: max(10 GiB,
    20 %)), rounded up to a whole byte."""
    floor = int(gib * (1 << 30))
    if pct:
        floor = max(floor, math.ceil(total * pct / 100))
    return floor


def read_json(path):
    with open(path) as f:
        return json.load(f)


def link_new(path, text):
    """Create ``path`` holding ``text``, whole, only if it does not exist:
    written and synced under a temporary name, then hard-linked into place
    (atomic and exclusive). True if created, False if it existed."""
    tmp = f"{path}.tmp-{os.getpid()}-{threading.get_ident()}"
    with open(tmp, "w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    try:
        os.link(tmp, path)
        created = True
    except FileExistsError:
        created = False
    finally:
        os.unlink(tmp)
    fsync_dir(os.path.dirname(os.path.abspath(path)))
    return created


class StopFile:
    """The run's stop file: the first reason written wins; later writers
    learn the existing reason. Readers poll ``reason()``. The record is
    written whole to a file of its own, then linked to the path (``link``
    fails if the path exists: exclusive, and a reader never sees a file
    being written)."""

    def __init__(self, path):
        self.path = path

    def stop(self, reason, source, wall_ms):
        rec = {"reason": reason, "source": source, "wall_ms": wall_ms}
        return link_new(self.path, json.dumps(rec))

    def reason(self):
        """The stop record, or None. An unreadable or partial file counts
        as a stop (reason ``stop-file-unreadable``): never as running."""
        try:
            with open(self.path) as f:
                text = f.read()
        except FileNotFoundError:
            return None
        except OSError as e:
            return {"reason": "stop-file-unreadable", "detail": str(e)}
        try:
            rec = json.loads(text)
        except ValueError:
            return {"reason": "stop-file-unreadable", "detail": text[:200]}
        if not isinstance(rec, dict) or not isinstance(rec.get("reason"), str):
            return {"reason": "stop-file-unreadable", "detail": text[:200]}
        return rec


class Heartbeat:
    """The watchdog's heartbeat as the guard and the load read it: a JSON
    file ``{"run_id", "seq"}`` that counts only when it names this run and
    its ``seq`` is higher than the last seen; fresh for ``timeout`` seconds
    of the reader's monotonic clock after that (file times and wall clocks
    are not used). Before the first beat: ``timeout`` from the start."""

    def __init__(self, path, run_id, timeout, clock):
        self.path, self.run_id, self.timeout, self.clock = path, run_id, timeout, clock
        self.seq = None
        self.fresh_until = clock.monotonic() + timeout

    def check(self):
        """None when fresh, else the breach reason."""
        try:
            with open(self.path) as f:
                rec = json.load(f)
            if rec.get("run_id") == self.run_id and isinstance(rec.get("seq"), int) \
                    and (self.seq is None or rec["seq"] > self.seq):
                self.seq = rec["seq"]
                self.fresh_until = self.clock.monotonic() + self.timeout
        except (OSError, ValueError, AttributeError):
            pass  # absent, partial or foreign: not a new beat
        return None if self.clock.monotonic() < self.fresh_until else "heartbeat-lost"


# Stop reasons (one vocabulary for the generator, the guard, the watchdog
# and the driver). Classes decide what is stopped (plan §6.2) and how a
# stop is judged (plan §8): ``integrity`` -> Failed; ``resource`` and
# ``monitor`` -> Inconclusive and the test's services stopped too;
# ``limit``, ``anomaly`` (an unexpected answer) and ``operator`` ->
# Inconclusive, load only; ``exercise`` -> a stop exercised on purpose
# in a smoke sub-run, never the main run's.
REASONS = {
    "integrity-violation": "integrity",
    "protection-violation": "integrity",
    "disk-free": "resource",
    "memory": "resource",
    "swap": "resource",
    "oom": "resource",
    "load": "resource",
    "iowait": "resource",
    "system-fdb": "resource",
    # Not among the plan's resource rules (§6.2: space, memory, swap, OOM,
    # load, iowait, system FoundationDB): the load stops, the services stay
    # for the drain's observation.
    "test-fdb": "anomaly",
    "test-dirs": "resource",
    "probe": "anomaly",
    "unexpected-5xx": "anomaly",
    "heartbeat-lost": "monitor",
    "host-unreachable": "monitor",
    # A host booted again (its boot ID changed): every process of the run
    # on it ended with the boot, none was stopped (0.2.0 plan §5).
    "host-reboot": "monitor",
    "monitor-failed": "monitor",
    "stop-file-unreadable": "monitor",
    "guard-lost": "monitor",
    "load-error": "monitor",
    "sentinel-lost": "monitor",
    "driver-error": "monitor",
    # The evidence of C5 is lost, not shown violated.
    "ledger-failure": "monitor",
    "attempts-limit": "limit",
    "bytes-limit": "limit",
    "run-deadline": "limit",
    "stage-deadline": "limit",
    "stage-exit": "limit",
    # A sampler target not read fresh before any load (the third campaign's
    # stage 2): a tooling stop, nothing of the product judged.
    "sampler-targets": "limit",
    # The run's live-set limit (plan §6.1) cut the churn short: the test
    # not established, not a product finding (A2, after 0.2.0).
    "live-limit": "limit",
    "unexpected-response": "anomaly",
    "operator": "operator",
    "smoke-exercise": "exercise",
}


def reason_class(reason):
    """The class of a stop reason; an unknown reason is treated as a
    monitor failure (it stops everything that a monitor loss stops)."""
    return REASONS.get(reason, "monitor") if isinstance(reason, str) else "monitor"
