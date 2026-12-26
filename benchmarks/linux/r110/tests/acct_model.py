"""An independent model of H's generations and shard records for the cohort
accounting (docs/verification/r110-cohort-accounting.md), used as the
oracle of ``accounting.Bound``: every generation, shard record, retirement,
reclaim and count is an event here; the analyser sees only what a sampler
and the loads' ledgers would show.

The model follows H's paths (6fa65b39), not the analyser's formula:

- a PUT creates a pending generation (lease) unless admission refuses it;
  its shards are stored on nodes, appended or not; it commits, or fails and
  is aborted (retired) or left pending (abort failed, outcome unknown) until
  GC expires its lease;
- a DELETE or an overwrite retires the current generation;
- each GC pass expires leases and collects the retired generations older
  than the grace (unless deferred), retiring their appended shards on the
  nodes; at its end it may take the snapshot (one read) or fail to;
- reconciliation removes the shards no generation accounts for (unappended
  shards of a generation no longer pending) during its pass, and logs the
  number at the pass's end;
- each reclaim pass reclaims, per node, the records retired at least
  retention - skew earlier, and adds them to the count at its end;
- the sampler reads each target over an interval: the controller's count
  before its running marks; values at the instants they were read.

Times are seconds of a virtual clock from ``T0``; samples carry Unix ms.
"""

import heapq
import itertools
import random

WALL0 = 1_800_000_000_000
NODES = ("node0", "node1", "node2", "node3")
GRACE, RETENTION, SKEW, LEASE, MIN_ORPHAN = 600.0, 600.0, 60.0, 300.0, 900.0
GC_EVERY, RECLAIM_EVERY, RECONCILE_EVERY, SAMPLE_EVERY = 30.0, 60.0, 300.0, 15.0
FAILURE_KEYS = ("arca_gateway_node_capacity_refusals_total", "arca_gateway_commit_queue_refused_full_total",
                "arca_gateway_commit_queue_refused_wait_total", "arca_gateway_meta_txn_exhausted_total",
                "arca_gateway_refused_write_settle_timeouts_total")


def ms(t):
    return WALL0 + int(round(t * 1000))


class Gen:
    def __init__(self, gid, key, born, cohort, nodes, appended):
        self.gid, self.key, self.born, self.cohort = gid, key, born, cohort
        self.lease_until = born + LEASE
        self.state = "pending"
        self.retired = None      # metadata retirement time
        self.collected = None
        self.defer_until = None
        self.nodes, self.appended = list(nodes), appended


class Record:
    def __init__(self, gid, node, cohort, retired):
        self.gid, self.node, self.cohort, self.retired = gid, node, cohort, retired
        self.reclaimed = None    # on the node
        self.counted = None      # in the controller's count


class Model:
    """Build a run with the load methods, then ``run(until)``."""

    def __init__(self, seed=0, reclaim_pass_s=1.0, reconcile_pass_s=2.0, gc_pass_s=1.0, read_s=(0.01, 1.0),
                 rc_retires=True, snapshot_cap=None, snapshot_check=None):
        self.rng = random.Random(seed)
        # The snapshot as H counts it (``ops::gc::queue_counts``; L-T10): each
        # range up to ``snapshot_cap`` (truncated above it), the shardless
        # generations among the first ``snapshot_check`` of the queue only;
        # None: uncapped.
        self.snapshot_cap, self.snapshot_check = snapshot_cap, snapshot_check
        # Whether a reconciliation removal retires a record the reclaim then
        # counts (False: it removes a shard with no live record, as r110-c6
        # CAP1's 31 removals behaved).
        self.rc_retires = rc_retires
        self.reclaim_pass_s, self.reconcile_pass_s, self.gc_pass_s = reclaim_pass_s, reconcile_pass_s, gc_pass_s
        self.read_s = read_s
        self.gens, self.records, self.current = {}, [], {}
        self.next_gid = 0
        self.ledgers = {0: [], 1: [], 2: [], 3: []}   # 0 the main load, 1-3 the smoke loads
        self.op = 0
        self.failures = {k: [] for k in FAILURE_KEYS}
        self.admission_rejected = []
        self.load_events = []    # (t, fn) applied in order
        self.snapshot_fail = []  # (t0, t1): GC snapshot reads fail
        self.task_errors = []    # times
        self.reconcile_log = []  # (t, n)
        self.samples = []
        self.stage_marks = {}

    # -- the loads ------------------------------------------------------------

    def _ledger(self, ledger, stage, kind, op, key, t, result, end=0.05, attempt=1, op_id=None):
        if op_id is None:
            self.op += 1
            op_id = self.op
        self.ledgers[ledger].append({"type": "intent", "op_id": op_id, "attempt": attempt, "key": key, "op": op,
                                     "stage": stage, "kind": kind, "wall_ms": ms(t)})
        if result is not None:
            self.ledgers[ledger].append({"type": "outcome", "op_id": op_id, "attempt": attempt, "result": result,
                                         "wall_ms": ms(t + end)})
        return op_id

    def _new_gen(self, key, t, cohort, nshards, appended):
        self.next_gid += 1
        start = self.rng.randrange(4)
        nodes = [NODES[(start + i) % 4] for i in range(nshards)]
        g = Gen(self.next_gid, key, t, cohort, nodes, appended)
        self.gens[g.gid] = g
        return g

    def put(self, t, key, how="ack", ledger=0, stage="3", kind="op", shards=3, appended=True, abort_ok=True,
            counter=None, late=15.0, latency=0.02):
        """One PUT attempt at ``t``. ``how``: ``ack``; ``admission`` (refused
        before a generation); ``reserve`` (refused before the chunk's shards:
        a generation with none, aborted); ``failure`` (``shards`` stored,
        ``appended`` or not, the gateway's ``counter`` counts it, answered
        SlowDown); ``unavailable`` (503 ServiceUnavailable: recorded
        unknown); ``timeout`` (no answer); ``late`` (the client gave up and
        recorded ``unknown``; the server began the write ``late`` seconds
        later and committed it)."""
        result = {"ack": "ack", "admission": "refused", "reserve": "refused", "failure": "refused",
                  "unavailable": "unknown", "timeout": None, "late": "unknown"}[how]
        self._ledger(ledger, stage, kind, "PUT", key, t, result, end=latency + 0.03 if how == "ack" else 0.05)
        if how == "late":
            g = self._new_gen(key, t + late, False, shards, True)
            self.load_events.append((t + late + 0.02, lambda: self._commit(g, t + late + 0.02)))
            return g
        if how == "admission":
            self.admission_rejected.append(t)
            return None
        if how == "reserve":
            self.admission_rejected.append(t)
            shards = 0
        g = self._new_gen(key, t, False, shards, appended if how != "ack" else True)
        if counter:
            self.failures[counter].append(t)
        if how == "ack":
            # Pending for ``latency`` (its shards being written), then committed.
            self.load_events.append((t + latency, lambda: self._commit(g, t + latency)))
        elif abort_ok and how in ("reserve", "failure", "unavailable"):
            self.load_events.append((t + 0.03, lambda: self._retire(g, t + 0.03)))
        return g

    def delete(self, t, key, ledger=0, stage="4", kind="op", cohort=False, result="ack", effect=0.02, op_id=None,
               attempt=1):
        """One DELETE attempt; ``effect``: when the server applies it after
        ``t`` (after the recorded outcome for a late ``unknown``)."""
        op_id = self._ledger(ledger, stage, kind, "DELETE", key, t, result, op_id=op_id, attempt=attempt)
        if result in ("refused", "not-sent"):
            return op_id

        def go(t=t + effect):
            g = self.current.pop(key, None)
            if g is not None:
                g.cohort = cohort
                self._retire(g, t)
        self.load_events.append((t + effect, go))
        return op_id

    def _commit(self, g, t):
        if g.state != "pending":
            return
        old = self.current.get(g.key)
        g.state = "live"
        self.current[g.key] = g
        if old is not None:
            self._retire(old, t)

    def _retire(self, g, t):
        if g.state in ("pending", "live"):
            g.state, g.retired = "retiring", t

    def meta_exhausted_elsewhere(self, t):
        """A metadata transaction of the gateway exhausted outside any PUT."""
        self.failures["arca_gateway_meta_txn_exhausted_total"].append(t)

    def defer(self, g, until):
        g.defer_until = until

    def orphans(self, t, node, n):
        """``n`` shards of no generation on ``node`` (an earlier writer's)."""
        g = self._new_gen(f"orphan-{t}", t - MIN_ORPHAN - 1, False, 0, False)
        g.state, g.retired, g.collected = "gone", t - MIN_ORPHAN, t - MIN_ORPHAN
        g.nodes, g.appended = [node] * n, False
        g.born = t - MIN_ORPHAN - 1

    # -- the cluster ----------------------------------------------------------

    def run(self, until):
        events = []  # (time, order, fn)
        n = [0]

        def at(t, fn):
            n[0] += 1
            events.append((t, n[0], fn))
        for t, fn in self.load_events:
            at(t, fn)
        self.reclaimed_total = 0
        self.running = {"reclaim": 0.0, "reconcile": 0.0, "gc": 0.0}
        self.gc_passes = 0
        self.snapshot = {"retired": 0, "pending": 0, "shardless": 0, "truncated": 0, "started": 0.0, "finished": 0.0}
        self.snapshot_failures = 0
        self.log_total = 0
        self.log_lines = []
        t = 0.0
        while t < until:
            at(t, self._gc_start)
            t += GC_EVERY + self.gc_pass_s
        t = 5.0
        while t < until:
            at(t, self._reclaim_start)
            t += RECLAIM_EVERY + self.reclaim_pass_s
        t = 10.0
        while t < until:
            at(t, self._reconcile_start)
            t += RECONCILE_EVERY + self.reconcile_pass_s
        t = 0.0
        while t < until:
            at(t, self._sample)
            t += SAMPLE_EVERY
        self._seq = itertools.count(n[0] + 1)
        self._queue = events
        heapq.heapify(self._queue)
        while self._queue:
            tm, _, fn = heapq.heappop(self._queue)
            self.now = tm
            fn()
        return self

    def _later(self, t, fn):
        heapq.heappush(self._queue, (t, next(self._seq), fn))

    def _gc_start(self):
        t = self.now
        self.running["gc"] = t
        for g in self.gens.values():
            if g.state == "pending" and g.lease_until <= t:
                g.state, g.retired = "retiring", t
        for g in self.gens.values():
            if g.state == "retiring" and g.retired <= t - GRACE and not (g.defer_until and t < g.defer_until):
                g.state, g.collected = "gone", t + 0.5
                if g.appended:
                    for nd in g.nodes:
                        self.records.append(Record(g.gid, nd, g.cohort, t + 0.5))
        self.task_errors_seen = sum(1 for x in self.task_errors if x <= t)

        def end():
            self.gc_passes += 1
            fail = any(a <= self.now <= b for a, b in self.snapshot_fail)
            if fail:
                self.snapshot_failures += 1
            else:
                # Generations whose write has begun by now (the load's are
                # built ahead of their time).
                queue = sorted((g for g in self.gens.values() if g.state == "retiring"),
                               key=lambda g: (g.retired, g.gid))
                q = len(queue)
                # Retired with no chunk record (nothing appended): GC
                # retires no record of theirs.
                checked = queue if self.snapshot_check is None else queue[:min(self.snapshot_check,
                                                                              self.snapshot_cap or q)]
                sl = sum(1 for g in checked if not (g.appended and g.nodes))
                p = sum(1 for g in self.gens.values() if g.state == "pending" and g.born <= self.now)
                cap = self.snapshot_cap
                trunc = int(cap is not None and (q > cap or p > cap))
                if cap is not None:
                    q, p = min(q, cap), min(p, cap)
                self.snapshot = {"retired": q, "pending": p, "shardless": sl, "truncated": trunc,
                                 "started": self.now - 0.01, "finished": self.now}
            self.running["gc"] = 0.0
        self._later(t + self.gc_pass_s, end)

    def _reclaim_start(self):
        t = self.now
        self.running["reclaim"] = t
        done = []
        for r in self.records:
            if r.reclaimed is None and r.retired <= t - (RETENTION - SKEW):
                r.reclaimed = t + self.rng.uniform(0, self.reclaim_pass_s)
                done.append(r)

        def end():
            for r in done:
                r.counted = self.now
            self.reclaimed_total += len(done)
            self.running["reclaim"] = 0.0
        self._later(t + self.reclaim_pass_s, end)

    def _reconcile_start(self):
        t = self.now
        self.running["reconcile"] = t
        removed = 0
        for g in self.gens.values():
            if g.appended or g.state == "pending" or not g.nodes or getattr(g, "orphans_gone", False):
                continue
            if g.state == "live":
                continue
            if g.born > t - MIN_ORPHAN and g.state != "retiring":
                continue
            g.orphans_gone = True
            for nd in g.nodes:
                if self.rc_retires:
                    self.records.append(Record(g.gid, nd, False, t + 0.5))
                removed += 1

        def end():
            self.log_lines.append((self.now, removed))
            self.running["reconcile"] = 0.0
        self._later(t + self.reconcile_pass_s, end)

    def _sample(self):
        t = self.now
        lo, hi = self.read_s
        for target in ("controller", "controller-log", "gateway0") + NODES + tuple(
                f"proc-{p}" for p in ("fdb", "controller", "gateway0") + NODES):
            st = t + self.rng.uniform(0, 0.5)
            en = st + self.rng.uniform(lo, hi)
            self._later(st, lambda target=target, st=st, en=en: self._read(target, st, en))

    def _read(self, target, st, en):
        # Values read during [st, en]: the controller's count first, its
        # running marks later in the same read (H's render order).
        span = en - st
        if target == "controller":
            def finish_count(st=st, en=en):
                v = {"arca_controller_reclaimed_total": self.reclaimed_total}

                def finish_rest():
                    v.update({
                        'arca_controller_pass_running_since_seconds{task="reclaim"}':
                            0 if not self.running["reclaim"] else ms(self.running["reclaim"]) // 1000,
                        'arca_controller_pass_running_since_seconds{task="reconcile"}':
                            0 if not self.running["reconcile"] else ms(self.running["reconcile"]) // 1000,
                        'arca_controller_pass_running_since_seconds{task="gc"}':
                            0 if not self.running["gc"] else ms(self.running["gc"]) // 1000,
                        "arca_controller_task_errors_total": sum(1 for x in self.task_errors if x <= self.now),
                        "arca_controller_reconcile_errors_total": 0,
                        "arca_controller_gc_passes_total": self.gc_passes,
                        "arca_controller_gc_snapshot_retired_generations": self.snapshot["retired"],
                        "arca_controller_gc_snapshot_pending_generations": self.snapshot["pending"],
                        "arca_controller_gc_snapshot_retired_shardless_generations": self.snapshot["shardless"],
                        "arca_controller_gc_snapshot_truncated": self.snapshot["truncated"],
                        "arca_controller_gc_snapshot_started_timestamp_seconds":
                            ms(self.snapshot["started"]) / 1000 if self.snapshot["finished"] else 0,
                        "arca_controller_gc_snapshot_finished_timestamp_seconds":
                            ms(self.snapshot["finished"]) / 1000 if self.snapshot["finished"] else 0,
                        "arca_controller_gc_snapshot_failures_total": self.snapshot_failures,
                        'arca_controller_pass_last_seconds{task="reclaim"}': self.reclaim_pass_s,
                        'arca_controller_pass_last_seconds{task="gc"}': self.gc_pass_s,
                        "arca_controller_gc_backlog": 0, "arca_controller_gc_backlog_oldest_age_seconds": 0,
                        "arca_controller_leader": 1, "arca_controller_leader_token": 7,
                        "arca_controller_leader_acquired_total": 1, "arca_controller_leader_lost_total": 0,
                        "arca_controller_delete_fence_open": 1, "arca_controller_delete_fence_generation": 2,
                        "arca_controller_delete_fence_nodes_stale": 0,
                        "arca_controller_passes_skipped_by_state_total": 0,
                        "arca_controller_reclaim_refused_total": 0, "arca_controller_reclaim_errors_total": 0,
                        "arca_controller_nodes_not_deferring": 0,
                        "arca_controller_gc_collected_total": 0, "arca_controller_reclaimed_bytes_total": 0,
                        "arca_controller_shards_deleted_total": 0, "arca_controller_gc_skipped_referenced_total": 0,
                    })
                    self._emit(target, st, en, v)
                self._later(st + 0.6 * span, finish_rest)
            self._later(st + 0.3 * span, finish_count)
            return

        def read(st=st, en=en):
            now = self.now
            if target == "controller-log":
                v = {"reconcile_deleted": sum(n for tt, n in self.log_lines if tt <= now),
                     "reconcile_passes": sum(1 for tt, _ in self.log_lines if tt <= now),
                     "reconcile_unreachable": 0}
            elif target == "gateway0":
                v = {k: sum(1 for x in xs if x <= now) for k, xs in self.failures.items()}
                v.update({"arca_gateway_admission_state": 0, "arca_gateway_admission_record_age_seconds": 5,
                          "arca_gateway_admission_rejected_total": sum(1 for x in self.admission_rejected
                                                                       if x <= now)})
            elif target.startswith("proc-"):
                v = {"cpu_seconds": now, "rss_bytes": 1 << 26}
            else:
                pend = sum(1 for r in self.records if r.node == target and r.retired <= now
                           and (r.reclaimed is None or r.reclaimed > now))
                v = {"arca_node_reclaim_pending_records": pend, "arca_node_delete_fence_open": 1,
                     "arca_node_delete_fence_generation": 2, "arca_node_compaction_backlog_bytes": 0,
                     'arca_node_written_bytes_total{kind="repair"}': 0,
                     'arca_node_written_bytes_total{kind="migration"}': 0,
                     'arca_node_written_bytes_total{kind="cache"}': 0,
                     'arca_node_index_entries{kind="quarantined"}': 0, "arca_node_reclaim_damaged": 0,
                     'arca_node_written_bytes_total{kind="quarantine_log"}': 0,
                     "arca_node_reclaim_retention_seconds": 600}
            self._emit(target, st, en, v)
        self._later(st + 0.5 * span, read)

    def _emit(self, target, st, en, values):
        self.samples.append({"target": target, "status": "ok", "started_wall_ms": ms(st), "ended_wall_ms": ms(en),
                             "values": {k: {"value": v, "unit": "count"} for k, v in values.items()}})

    # -- the truth ----------------------------------------------------------------

    def cohort_counted_by(self, t):
        """The cohort's records the count held at virtual time ``t``."""
        return sum(1 for r in self.records if r.cohort and r.counted is not None and r.counted <= t)

    def controller_count_instants(self):
        """For each controller sample (by its end, Unix ms), the virtual time
        its count was read."""
        return {x["ended_wall_ms"]: (x["started_wall_ms"] - WALL0) / 1000
                + 0.3 * (x["ended_wall_ms"] - x["started_wall_ms"]) / 1000
                for x in self.samples if x["target"] == "controller"}
