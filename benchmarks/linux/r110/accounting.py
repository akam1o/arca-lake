"""R-110 cohort accounting (docs/verification/r110-cohort-accounting.md):
a lower bound of a delete cohort's records counted in
``arca_controller_reclaimed_total``, never above the truth, from what was
sampled and the loads' ledgers.

    LB(t) = [R(t) - R(c2)] - sum_i pending_i(s_i) - 3 (Q + P) - 3 E(b0, t)
            - 3 F(t) - RC(t)

(§4 of that file: the terms, their selection and why each is an upper
bound of what it subtracts). Every term that is not known leaves the bound
unknown (``None`` with the reason): never 0, never a pass.

It needs the controller's GC snapshot (``arca_controller_gc_snapshot_*``,
added after H 6fa65b39) and the gateway's ``meta_txn_exhausted``: a run
without them is not evaluable under it.
"""

import array
import bisect
import json
import os

from . import campaign as c3, judge, ledger as ledger_mod

RECORDS_PER_OBJECT = 3
RECLAIMED = "arca_controller_reclaimed_total"
PENDING = "arca_node_reclaim_pending_records"
RUNNING = 'arca_controller_pass_running_since_seconds{{task="{}"}}'
TASK_ERRORS = "arca_controller_task_errors_total"
RECONCILE_ERRORS = "arca_controller_reconcile_errors_total"
# 1 on the controller holding the lease (a follower exports zeros).
LEADER = "arca_controller_leader"
SNAP = {"retired": "arca_controller_gc_snapshot_retired_generations",
        "pending": "arca_controller_gc_snapshot_pending_generations",
        "shardless": "arca_controller_gc_snapshot_retired_shardless_generations",
        "truncated": "arca_controller_gc_snapshot_truncated",
        "started": "arca_controller_gc_snapshot_started_timestamp_seconds",
        "finished": "arca_controller_gc_snapshot_finished_timestamp_seconds"}
# Shard-bearing failures the gateway counts (each at most one generation of
# 3 records): a node's capacity refusal after other shards were stored, the
# commit queue's two refusals, metadata conflicts after placement (an upper
# bound: every metadata transaction of the process), and writes aborted on
# the settle deadline.
FAILURES = ("arca_gateway_node_capacity_refusals_total", "arca_gateway_commit_queue_refused_full_total",
            "arca_gateway_commit_queue_refused_wait_total", "arca_gateway_meta_txn_exhausted_total",
            "arca_gateway_refused_write_settle_timeouts_total")
# Writes whose sources' or copies' deletes retire records outside the bound:
# repair, migration, and cache copies (a cached generation retires more than
# its 3 records; R-110 configures no cache tier): any rise is not evaluable.
MOVED = ('arca_node_written_bytes_total{kind="repair"}', 'arca_node_written_bytes_total{kind="migration"}',
         'arca_node_written_bytes_total{kind="cache"}')
CONSTANT = ("arca_controller_leader_token", "arca_controller_leader_acquired_total",
            "arca_controller_leader_lost_total", "arca_controller_delete_fence_generation",
            "arca_controller_passes_skipped_by_state_total")
# Families the bound reads that the third campaign did not sample.
CONTROLLER_FAMILIES = ("arca_controller_reconcile_errors_total", "arca_controller_gc_snapshot_retired_generations",
                       "arca_controller_gc_snapshot_retired_shardless_generations",
                       "arca_controller_gc_snapshot_pending_generations", "arca_controller_gc_snapshot_truncated",
                       "arca_controller_gc_snapshot_started_timestamp_seconds",
                       "arca_controller_gc_snapshot_finished_timestamp_seconds",
                       "arca_controller_gc_snapshot_failures_total")
GATEWAY_FAMILIES = ("arca_gateway_meta_txn_exhausted_total", "arca_gateway_refused_write_settle_timeouts_total")
SMOKE_LOADS = ("smoke-hb", "smoke-limit", "smoke-ops")
# The closure's node families (§4.1): a quarantined record is removed by a
# delete without being retired, a damaged reclaim history may lose
# retirements: either must stay at zero.
QUARANTINED = 'arca_node_index_entries{kind="quarantined"}'
DAMAGED = "arca_node_reclaim_damaged"
# The quarantined gauge is read after a compaction pass: a record
# quarantined and deleted between two passes shows only in the log's bytes.
QUARANTINE_LOG = 'arca_node_written_bytes_total{kind="quarantine_log"}'
CLOSURE_CONSTANT = ("arca_controller_reclaim_errors_total", "arca_controller_reclaim_refused_total",
                    "arca_controller_nodes_not_deferring")
# A node that does not defer removes a record on delete, never counted.
RETENTION = "arca_node_reclaim_retention_seconds"
# One host's wall clock (every process of a run on the load host): a margin
# for its slewing between the controller's, the sampler's and the loads'
# readings of it.
DELTA_MS = 1000


def earliest_reclaim_s(cfg):
    """A record retired at r is reclaimable no earlier than r + retention -
    skew (H's reclaim observation rule)."""
    s = cfg["settings"]
    return s["reclaim_retention_secs"] - s["reclaim_skew_secs"]


class Rows:
    """One target's read samples: ``(started_ms, ended_ms, values)`` in
    the order the reads ended."""

    def __init__(self, samples, target):
        # A sample without its read's start is not used (its read moment is
        # not bounded below).
        self.rows = sorted(((x["started_wall_ms"], x["ended_wall_ms"], x["values"])
                            for x in samples or [] if x.get("target") == target
                            and isinstance(x.get("started_wall_ms"), (int, float))
                            and x.get("status") in ("ok", "partial") and isinstance(x.get("values"), dict)),
                           key=lambda r: r[1])
        self.ended = [r[1] for r in self.rows]
        self.statuses = sorted((x["ended_wall_ms"], x.get("status")) for x in samples or []
                               if x.get("target") == target)

    def last_ended_by(self, t, key):
        i = bisect.bisect_right(self.ended, t) - 1
        while i >= 0:
            if key in self.rows[i][2]:
                return self.rows[i]
            i -= 1
        return None

    def first_started_after(self, t, key, strict=True, pred=None):
        for st, en, v in self.rows:
            if (st > t if strict else st >= t) and key in v and (pred is None or pred(v[key]["value"])):
                return st, en, v
        return None

    def series(self, key, t0, t1):
        a, b = bisect.bisect_left(self.ended, t0), bisect.bisect_right(self.ended, t1)
        return [(en, v[key]["value"]) for _, en, v in self.rows[a:b] if key in v]


def read_smoke(evidence_dir):
    """The smoke loads' ledgers saved with the host's evidence, each read
    as ``ledger.read`` checks it, kept as ``ledger.Records`` (L-T5), or None
    when one is missing or unreadable (the bound is then unknown)."""
    out = []
    for name in SMOKE_LOADS:
        p = os.path.join(evidence_dir, "private", "host", "run", name, "ledger.jsonl")
        try:
            recs, _torn = ledger_mod.read_records(p)
        except (OSError, ValueError, ledger_mod.LedgerFailure):
            return None
        out.append(recs)
    return out


def retiring_events(ledgers, cohort):
    """Every load attempt that may retire a generation, from every ledger:
    ``[(outcome ms or None, intent ms)]``, each at most one generation of 3
    records: a DELETE not of the cohort (by op_id; a retry of the cohort's
    own is the cohort's) and neither refused nor unsent; an acknowledged
    PUT of a key attempted before; a PUT neither acknowledged, refused
    (``SlowDown``: shard-free, or a counted failure) nor unsent. An
    ``unknown`` result (no answer, or a 503 other than ``SlowDown``) has no
    outcome here: the server may still act after the client recorded it
    (the gateway has no request deadline; a metadata commit whose outcome
    was unknown may still apply)."""
    out = []
    _retiring(ledgers, cohort, lambda at, t: out.append((at, t)))
    return out


_RESULTS = {"ack": 1, "refused": 2, "not-sent": 3}


def _retiring(ledgers, cohort, emit):
    """``retiring_events``' events, each given to ``emit(at, t)``: a
    ledger's DELETEs in its order, then its PUTs in time order (ties in the
    ledger's, as a stable sort by time gives them; ``seen`` needs that
    order). Only the fields used are kept, in arrays (L-T5: about 3 x 10^6
    events at L, never a tuple each)."""
    for i, recs in enumerate(ledgers):
        mine = cohort if i == 0 else set()
        outcomes = ledger_mod.lookup(recs, "outcome")
        # Every intent has its time and its pair, as the sort by time and
        # the join read them before L-T5.
        ledger_mod.require(recs, "intent", ("wall_ms", "op_id", "attempt"))
        ts, ats, has_at, codes, kids, ids = (array.array("q"), array.array("q"), bytearray(), bytearray(),
                                             array.array("q"), {})
        for r in ledger_mod.of_type(recs, "intent"):
            if r.get("op") not in ("DELETE", "PUT"):
                continue
            o = outcomes.get((r["op_id"], r["attempt"]))
            res, at = (o or {}).get("result"), (o or {}).get("wall_ms")
            if res not in ("ack", "refused", "not-sent"):
                at = None
            if r["op"] == "DELETE":
                if r["op_id"] not in mine and res not in ("refused", "not-sent"):
                    emit(at, r["wall_ms"])
            else:
                ts.append(r["wall_ms"])
                ats.append(0 if at is None else at)
                has_at.append(at is not None)
                codes.append(_RESULTS.get(res, 0) if isinstance(res, str) else 0)
                kids.append(ids.setdefault(r.get("key"), len(ids)))
        seen = bytearray(len(ids))
        del ids
        for j in sorted(range(len(ts)), key=ts.__getitem__):
            res, k = codes[j], kids[j]
            if res == 1 and seen[k] or res == 0:
                emit(ats[j] if has_at[j] else None, ts[j])
            if res not in (2, 3):
                seen[k] = 1


def proven_retired(ledger, elsewhere=frozenset()):
    """Every acknowledged DELETE of the ledger proven to have retired an
    acknowledged PUT's generation: ``[(intent ms, ack ms)]``. Per key (none
    of ``elsewhere``, the keys of the other ledgers), in the order of the
    attempts: the delete's last earlier attempt not refused or unsent is an
    acknowledged PUT, and every earlier attempt ended before the delete was
    requested; the key's history stops at its first attempt with no outcome
    or an unknown one (it may act later). Each counted delete pairs with its
    acknowledged PUT, one to one, whose generation is retired by the
    delete's acknowledgement (by the delete, or by a later write ordered
    before it), with all its shards stored (the gateway acknowledges only
    when every shard is durable)."""
    outcomes = ledger_mod.lookup(ledger, "outcome")
    hist = {}
    for r in ledger_mod.of_type(ledger, "intent"):
        if r.get("op") in ("PUT", "DELETE") and r.get("key") not in elsewhere:
            o = outcomes.get((r["op_id"], r["attempt"]))
            hist.setdefault(r.get("key"), []).append((r["wall_ms"], r["op_id"], r["attempt"], r["op"],
                                                      (o or {}).get("result"), (o or {}).get("wall_ms")))
    out = []
    for h in hist.values():
        h.sort(key=lambda x: (x[0], x[1], x[2]))
        for k, (start, _op_id, _a, op, res, end) in enumerate(h):
            if end is None or res not in ("ack", "refused", "not-sent"):
                break
            if op != "DELETE" or res != "ack" or any(x[5] > start for x in h[:k]):
                continue
            before = [x for x in h[:k] if x[4] not in ("refused", "not-sent")]
            if before and before[-1][3] == "PUT" and before[-1][4] == "ack":
                out.append((start, end))
    return sorted(out)


def cohort_retired(ledger, cohort):
    """The cohort's operations proven to have retired an existing
    generation, by the time their acknowledgement was recorded: ``[ack
    ms]``. A key's generation existed when its last attempt before the
    delete (in any ledger of the key) was an acknowledged PUT that ended
    before the delete was requested; anything else (an unknown PUT, another
    delete, an attempt still running) is not counted (fewer subtracted from
    the snapshot's queue: never more than the truth)."""
    outcomes = ledger_mod.lookup(ledger, "outcome")
    hist = {}
    for r in ledger_mod.of_type(ledger, "intent"):
        if r.get("op") in ("PUT", "DELETE"):
            o = outcomes.get((r["op_id"], r["attempt"]))
            hist.setdefault(r.get("key"), []).append((r["wall_ms"], r["op_id"], r["attempt"],
                                                      (o or {}).get("wall_ms"), r["op"], (o or {}).get("result")))
    out = []
    for key, h in hist.items():
        h.sort(key=lambda x: (x[0], x[1], x[2]))
        h = [(start, end, op, res, op_id) for start, op_id, _a, end, op, res in h]
        for k, (start, end, op, res, op_id) in enumerate(h):
            if op_id not in cohort or res != "ack":
                continue
            before = [x for x in h[:k] if x[3] not in ("refused", "not-sent") and x[4] != op_id]
            # An earlier attempt still running, or unknown (it may act
            # later), or of the cohort's own operation unresolved: not
            # proven.
            if any(x[1] is None or x[1] > start or x[3] not in ("ack", "refused", "not-sent") for x in h[:k]):
                break
            if before and before[-1][2] == "PUT" and before[-1][3] == "ack":
                out.append(end)
            break
    return sorted(out)


class Bound:
    """LB(t) for one phase: cohort op_ids ``cohort`` (of the main load's
    ledger, ``ledgers[0]``), first delete ``t_s``. Every base whose node
    reads end before the cohort's first records can be retired on a node
    (``t_s`` + the GC grace, less ``DELTA_MS``) gives a valid bound; ``at``
    takes the largest. ``problems``: why no bound at all; ``at(t,
    reclaimed)``: ``(lb, parts, None)`` or ``(None, parts, why)`` for the
    controller sample ending at ``t``."""

    def __init__(self, samples, ledgers, cohort, t_s, cfg, nodes, iv, gap, grace_s=600):
        self.iv, self.gap, self.cfg, self.nodes, self.grace_s = iv, gap, cfg, tuple(nodes), grace_s
        self.ctl = Rows(samples, "controller")
        self.log = Rows(samples, "controller-log")
        self.gw = Rows(samples, "gateway0")
        self.node = {n: Rows(samples, n) for n in nodes}
        self.proc = {p: Rows(samples, f"proc-{p}") for p in ("controller", "gateway0")}
        self._samples = samples
        self.problems, self.parts, self.bases = [], {}, []
        # The run's closure (§4.1): ``{"t_ms", "rc_max", ...}`` or None.
        self.closure, self.closure_why = None, None
        if ledgers is None or any(x is None for x in ledgers):
            self.problems.append("a load's ledger not read (the smoke loads' with the host's evidence)")
            return
        # Kept as arrays of their times (L-T5: about 3 x 10^6 events at L).
        self.ev_intent, self.ev_done = array.array("q"), array.array("q")

        def emit(at, t):
            self.ev_intent.append(t)
            if at is not None:
                self.ev_done.append(at)
        _retiring(ledgers, cohort, emit)
        self.ev_intent = array.array("q", sorted(self.ev_intent))
        self.ev_done = array.array("q", sorted(self.ev_done))
        keys0 = {r.get("key") for recs in ledgers[1:] for r in recs}
        mine = {r["op_id"] for r in ledgers[0] if r.get("op_id") in cohort and r.get("key") not in keys0}
        self.cohort_acks = cohort_retired(ledgers[0], mine)
        snaps = {}
        for _, en, v in self.ctl.rows:
            # The leader's only: a follower exports zeros, a former leader
            # keeps its last snapshot.
            if all(k in v for k in SNAP.values()) and v.get(LEADER, {}).get("value") == 1:
                x = {k: v[key]["value"] for k, key in SNAP.items()}
                if x["finished"] > 0 and x["truncated"] == 0:
                    snaps[(x["started"], x["finished"])] = x
        # Only snapshots after every node and the gateway were first sampled
        # (what happened before is checked from there on).
        firsts = [r.rows[0][1] for r in list(self.node.values()) + [self.gw] if r.rows]
        floor = max(firsts) if len(firsts) == len(self.nodes) + 1 else None
        self.snaps = sorted((x for x in snaps.values() if floor is not None
                             and x["started"] * 1000 - DELTA_MS >= floor), key=lambda x: x["finished"])
        if not self.snaps:
            self.problems.append("no GC snapshot (not sampled, truncated, or none read)")
            return
        limit = t_s + grace_s * 1000 - DELTA_MS
        why_last, seen = None, set()
        for T in [t for t in self.ctl.ended if t_s - gap * iv <= t < limit] or [t_s]:
            b, why = self._base(T, limit)
            if b is None:
                why_last = why
            elif (b["s_min"], b["s_max"]) not in seen:
                seen.add((b["s_min"], b["s_max"]))
                self.bases.append(b)
        if not self.bases:
            self.problems.append(why_last or "no base before the cohort's first records can be retired")
            return
        # The checks' start: from the earliest snapshot any base may take
        # (what happened before it is in that snapshot, the pending count or
        # the count by c2), not the run's first sample.
        b0_min = min(x["started"] * 1000 for b in self.bases for x in b["snaps"]) - DELTA_MS
        r = self.gw.last_ended_by(b0_min, FAILURES[0])
        self.first_gw = r[1] if r is not None else (self.gw.rows[0][1] if self.gw.rows else None)
        self.moved_from = b0_min - self.gap * self.iv
        self.parts = {"bases": len(self.bases), "first_base_node_reads_ms": [self.bases[0]["s_min"],
                                                                              self.bases[0]["s_max"]]}
        if (cfg or {}).get("cohort_closure") == c3.CLOSURE_REVISION:
            self.closure, self.closure_why = self._closure(ledgers)
            self.parts["closure"] = self.closure or {"why": self.closure_why}

    def _closure(self, ledgers):
        """The run's closure (§4.1): a controller sample ``T`` at which every
        proven retirement's generation was collected and its 3 records
        counted, so that the records counted by ``T`` that are not theirs,
        ``R(T) - 3 G``, bound every reconciliation removal counted by then.
        ``(closure, None)`` or ``(None, why)``."""
        if not self.cfg["settings"].get("reclaim_retention_secs", 0) > 0:
            return None, "the nodes do not defer deletes (retention 0)"
        if not self.ctl.rows:
            return None, "the controller not sampled"
        keys = [{r.get("key") for r in ledger_mod.of_type(recs, "intent")} for recs in ledgers]
        proven = []
        for i, recs in enumerate(ledgers):
            proven += proven_retired(recs, set().union(*(k for j, k in enumerate(keys) if j != i)))
        if not proven:
            return None, "no retirement proven by the ledgers"
        t0, t_first = self.ctl.rows[0][0], min(s for s, _ in proven)
        if t_first < t0:
            return None, "a proven retirement requested before the controller's first sample"
        last_ack = max(a for _, a in proven)
        for x in self.snaps:
            if x["started"] * 1000 - DELTA_MS < last_ack or x["retired"] or x["pending"]:
                continue
            fin = x["finished"] * 1000 + DELTA_MS
            reads = [self.node[n].first_started_after(fin, PENDING) for n in self.nodes]
            if any(r is None or r[2][PENDING]["value"] != 0 for r in reads):
                continue
            s_max = max(r[1] for r in reads)
            # The count read after every reclaim pass begun by the node reads
            # had ended (as a base's c and c2).
            over = self.ctl.first_started_after(s_max, RUNNING.format("reclaim"),
                                                pred=lambda v: v == 0 or v > (s_max + DELTA_MS) / 1000)
            read = over and self.ctl.first_started_after(over[1], RECLAIMED)
            if not read:
                continue
            t_q, r_q = read[1], read[2][RECLAIMED]["value"]
            why = self._monotone(self.ctl, RECLAIMED, t0, t_q) \
                or self._monotone(self.proc["controller"], "cpu_seconds", t0, t_q)
            # A record reclaimed on its node but not counted (a node's
            # failed pass, a lost answer) shows as a reclaim error or refusal.
            # The leader and the fence from the first proven retirement's
            # request on (the fence opens at the controller's start).
            for key in CONSTANT + CLOSURE_CONSTANT:
                why = why or self._constant(self.ctl, key, t_first, t_q)
            v = self.ctl.series(CLOSURE_CONSTANT[-1], t_first, t_q)
            why = why or (f"{CLOSURE_CONSTANT[-1]} not 0" if v and v[0][1] != 0 else None)
            for n in self.nodes:
                n0 = self.node[n].rows[0][0]
                for key in MOVED + (QUARANTINED, QUARANTINE_LOG, DAMAGED, RETENTION):
                    why = why or (f"{n}: " + w if (w := self._constant(self.node[n], key, n0, t_q)) else None)
                for key in (QUARANTINED, DAMAGED):
                    v = self.node[n].series(key, n0, t_q)
                    why = why or (f"{n}: {key} not 0" if v and v[0][1] != 0 else None)
                v = self.node[n].series(RETENTION, n0, t_q)
                why = why or (f"{n}: {RETENTION} not above 0" if v and not v[0][1] > 0 else None)
                w = self._monotone(Rows(self._samples, f"proc-{n}"), "cpu_seconds", n0, t_q)
                why = why or (f"proc-{n}: {w}" if w else None)
            if why:
                return None, why
            g = RECORDS_PER_OBJECT * len(proven)
            if r_q < g:
                return None, f"the count at the closure, {r_q}, below the proven retirements' {g} records"
            return {"t_ms": t_q, "rc_max": r_q - g, "reclaimed": r_q, "proven_retirements": len(proven),
                    "snapshot_started": x["started"], "node_reads_ms": s_max}, None
        return None, "no quiet end after the last proven retirement (an empty queue, no pending generation, " \
                     "every node's pending records 0, the count read after)"

    def _base(self, T, limit):
        """A base from each node's last pending read ended by ``T`` (within
        the gap), or ``(None, why)``."""
        s = {}
        for n in self.nodes:
            r = self.node[n].last_ended_by(T, PENDING)
            if r is None or T - r[1] > self.gap * self.iv:
                return None, f"{n}: its pending records not sampled within the gap before the base"
            s[n] = r
        s_min, s_max = min(r[0] for r in s.values()), max(r[1] for r in s.values())
        if s_max >= limit:
            return None, "a node's base read too late (the cohort's records may be retired by then)"
        # c: no reclaim pass running that started at or before s_max (its
        # running mark read after s_max); c2: read after c's read ended (H
        # renders the count before the running mark).
        c = self.ctl.first_started_after(s_max, RUNNING.format("reclaim"),
                                         pred=lambda v: v == 0 or v * 1000 > s_max + DELTA_MS)
        c2 = None if c is None else self.ctl.first_started_after(c[1], RECLAIMED)
        if c2 is None:
            return None, "no controller sample read after every reclaim pass across the base had ended"
        snaps = [x for x in self.snaps if x["finished"] * 1000 + DELTA_MS <= s_min]
        if not snaps:
            return None, "no GC snapshot finished before the base"
        l0 = self.log.last_ended_by(s_min, "reconcile_deleted")
        if l0 is None:
            return None, "reconcile_deleted not sampled before the base"
        return {"s_min": s_min, "s_max": s_max, "pend": sum(r[2][PENDING]["value"] for r in s.values()),
                "c2_ms": c2[1], "r_c2": c2[2][RECLAIMED]["value"], "snaps": snaps,
                "l0_ms": l0[1], "l0": l0[2]["reconcile_deleted"]["value"]}, None

    def _constant(self, rows, key, t0, t1):
        vals = rows.series(key, t0, t1)
        pts = [(t, 0) for t, _ in vals]
        if not judge.covered(pts, t0, t1, self.iv, self.gap):
            return f"{key} not sampled over [{t0}, {t1}]"
        if len({v for _, v in vals}) > 1:
            return f"{key} changed over [{t0}, {t1}]"
        return None

    def _monotone(self, rows, key, t0, t1):
        vals = rows.series(key, t0, t1)
        if not judge.covered(vals, t0, t1, self.iv, self.gap):
            return f"{key} not sampled over [{t0}, {t1}]"
        if not judge._monotone(vals):
            return f"{key} went back over [{t0}, {t1}] (a restart or a reset)"
        return None

    def _rc_end(self, t):
        """The log sample that holds every reconciliation removal that can be
        counted by ``t``: read after the first controller sample (read after
        t - 540 s) showing no reconcile pass that started before it. The
        checks run from the earliest base's log sample (stricter for a later
        base). ``(log value, None)`` or ``(None, why)``."""
        t_r = t - earliest_reclaim_s(self.cfg) * 1000
        c = self.ctl.first_started_after(t_r, RUNNING.format("reconcile"),
                                         pred=lambda v: v == 0 or v * 1000 > t_r + DELTA_MS)
        if c is None:
            return None, "no controller sample shows every reconcile pass begun before a removal's earliest reclaim over"
        lg = self.log.first_started_after(c[1], "reconcile_deleted", strict=False)
        ce = self.ctl.first_started_after(c[1], TASK_ERRORS)
        if lg is None or ce is None:
            return None, "the controller's log or its errors not read after the reconcile pass ended"
        t0, t1, te = min(b["l0_ms"] for b in self.bases), lg[1], max(lg[1], ce[1])
        why = self._monotone(self.log, "reconcile_deleted", t0, t1)
        passes = self.log.series("reconcile_passes", t0, t1)
        if why is None and not (passes and passes[-1][1] > passes[0][1]):
            why = "no reconcile pass logged over the span (a log that hides it, or reconciliation stalled)"
        if why is None and any(t0 <= en <= t1 and st != "ok" for en, st in self.log.statuses):
            why = "the controller's log not read whole (a sample not ok)"
        for rows, key in ((self.log, "reconcile_unreachable"), (self.ctl, TASK_ERRORS),
                          (self.ctl, RECONCILE_ERRORS)) + tuple((self.ctl, k) for k in CONSTANT):
            why = why or self._constant(rows, key, t0, te)
        if why:
            return None, why
        return lg[2]["reconcile_deleted"]["value"], None

    def _failures_at(self, t):
        """The gateway's shard-bearing failure counters, summed, at its first
        sample read after ``t`` (no restart or reset since F's first starting
        sample), or
        ``(None, why)``."""
        r = self.gw.first_started_after(t, FAILURES[0], strict=False)
        if r is None or any(k not in r[2] for k in FAILURES):
            return None, f"the gateway's failure counters not sampled after {t} ({', '.join(FAILURES)})"
        if self.first_gw is None:
            return None, "the gateway not sampled"
        for k in FAILURES:
            why = self._monotone(self.gw, k, self.first_gw, r[1])
            if why:
                return None, why
        why = self._monotone(self.proc["gateway0"], "cpu_seconds", self.first_gw, r[1])
        if why:
            return None, f"proc-gateway0: {why}"
        return sum(r[2][k]["value"] for k in FAILURES), None

    def _failures_before(self, b0):
        """The counters' sum at the last gateway sample read by ``b0`` (0
        before the first: each counter starts at 0 with its process)."""
        r = self.gw.last_ended_by(b0, FAILURES[0])
        if r is None:
            return 0
        if any(k not in r[2] for k in FAILURES):
            return 0
        return sum(r[2][k]["value"] for k in FAILURES)

    def at(self, t, reclaimed):
        """The largest bound over the bases at the controller sample ending
        at ``t`` whose count read ``reclaimed``."""
        if self.problems:
            return None, {}, "; ".join(self.problems)
        parts = dict(self.parts)
        live = [b for b in self.bases if t > b["c2_ms"]]
        if not live:
            return None, parts, "before the base's count was read"
        t0 = min(b["c2_ms"] for b in live)
        why = self._monotone(self.ctl, RECLAIMED, t0, t)
        why = why or self._monotone(self.proc["controller"], "cpu_seconds", t0, t)
        if why:
            return None, parts, why
        for n in self.nodes:
            for key in MOVED:
                why = self._constant(self.node[n], key, self.moved_from, t)
                if why:
                    return None, parts, f"{n}: {why} (a repair or migration)"
        rc_end, why = self._rc_end(t)
        if why:
            return None, parts, why
        f_end, why = self._failures_at(t)
        if why:
            return None, parts, why
        # A load event's records can be counted no earlier than its request
        # plus the GC grace and the retention less the skew (the gateway
        # never deletes shards: only GC retires a generation's records).
        t_e = t - (self.grace_s + earliest_reclaim_s(self.cfg)) * 1000 + DELTA_MS
        n_intent = bisect.bisect_right(self.ev_intent, t_e)
        best = None
        for b in live:
            # Removals logged before the base's log sample but after rc_end's
            # (a reading early in the window) are never credited: a removal
            # that retired no record is in no pending count to offset it.
            rc = max(0, rc_end - b["l0"])
            if self.closure is not None and t <= self.closure["t_ms"]:
                # Every removal counted by t is counted by the closure.
                rc = min(rc, self.closure["rc_max"])
            for x in b["snaps"]:
                b0 = x["started"] * 1000 - DELTA_MS
                # Events requested by t_e, less those done before b0 (and
                # before t_e, so requested by it: fewer taken out, safe).
                e = n_intent - bisect.bisect_left(self.ev_done, min(b0, t_e))
                f = f_end - self._failures_before(b0)
                k = bisect.bisect_right(self.cohort_acks, b0)
                # Retired generations with no chunk record put no record on
                # the nodes through GC (their unappended shards are RC's).
                gens = max(0, x["retired"] - x["shardless"] - k) + x["pending"] + e + f
                lb = reclaimed - b["r_c2"] - b["pend"] - RECORDS_PER_OBJECT * gens - rc
                if best is None or lb > best[0]:
                    best = (lb, {"base_node_reads_ms": [b["s_min"], b["s_max"]], "c2_ms": b["c2_ms"],
                                 "reclaimed_at_c2": b["r_c2"], "pending_at_base": b["pend"],
                                 "snapshot": {k_: x[k_] for k_ in ("retired", "shardless", "pending", "started",
                                                                   "finished")},
                                 "cohort_in_queue": k, "events_after": e, "failures": f, "reconcile_removed": rc,
                                 "reclaimed_since_c2": reclaimed - b["r_c2"]})
        parts.update(best[1])
        return best[0], parts, None


def report_json(x):
    return json.dumps(x, indent=1, default=str)
