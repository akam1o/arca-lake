"""The cohort accounting's bound (``accounting.Bound``) against an
independent model of H's generations and shard records (``acct_model``):
the true set of the cohort's records counted at each controller sample's
read is the oracle; the bound sees only the samples and the ledgers.

Two properties, checked apart (docs/verification/r110-cohort-accounting.md
§4, §7): **soundness**, the bound is never above the truth, in every case
(adversarial ones included); **evaluability**, it reaches ``3n`` in the
realistic ones (background reclaim, shard-free refusals, a few counted
failures). Synthetic runs only; never a host measurement."""

import random
import unittest
from contextlib import ExitStack
from unittest.mock import patch

from r110 import accounting, campaign as c3, cap, driver, judge
from r110.tests import acct_model as am

CFG = {"settings": {"reclaim_retention_secs": 600, "reclaim_skew_secs": 60}}
IV, GAP = 15_000, 2.0
T_S = 4000.0


def scenario(seed=0, n=200, extra=None, until=T_S + 2600, rate=20.0, **kw):
    """Smoke loads at 20 s, the fill at 2,000 s, the cohort's ``n`` deletes
    from ``T_S`` at 20/s; ``extra(m)`` adds more before the run."""
    m = am.Model(seed, **kw)
    for i in range(50):
        m.put(20 + i * 0.1, f"s{i}", ledger=1, stage="smoke")
    for i in range(100):
        m.put(30 + i * 0.1, f"o{i}", ledger=3, stage="smoke")
        m.delete(45 + i * 0.1, f"o{i}", ledger=3, stage="smoke")
    for i in range(n + 50):
        m.put(2000 + i * 0.05, f"b{i:05d}")
    m.cohort = set()
    for i in range(n):
        m.cohort.add(m.delete(T_S + i / rate, f"b{i:05d}", stage="4", cohort=True))
    if extra:
        extra(m)
    m.run(until)
    return m


def bound(m, **kw):
    ledgers = kw.pop("ledgers", [m.ledgers[0], m.ledgers[1], m.ledgers[2], m.ledgers[3]])
    cfg = dict(CFG, cohort_closure=c3.CLOSURE_REVISION) if kw.pop("closure", False) else CFG
    return accounting.Bound(kw.pop("samples", m.samples), ledgers, m.cohort, am.ms(T_S), cfg, am.NODES, IV, GAP)


def series(m, b):
    """``[(t, lb, truth, why)]`` at every controller sample after the base."""
    inst = m.controller_count_instants()
    out = []
    for x in sorted((x for x in m.samples if x["target"] == "controller"), key=lambda x: x["ended_wall_ms"]):
        if x["ended_wall_ms"] < am.ms(T_S):
            continue
        lb, _parts, why = b.at(x["ended_wall_ms"], x["values"][accounting.RECLAIMED]["value"])
        out.append((x["ended_wall_ms"], lb, m.cohort_counted_by(inst[x["ended_wall_ms"]]), why))
    return out


def refusal_first_witnesses(m, b, start, end):
    """Test only: two accounting witnesses, not a verdict. Assume an
    independently checked continuous refusal and complete D1 ledger.
    Since refusal precedes every D1 intent, no D1 credit can predate it.
    The full drain can be observed later, even after admission recovers.
    """
    required = accounting.RECORDS_PER_OBJECT * len(m.cohort)
    if not required or start >= am.ms(T_S) or end <= start:
        raise ValueError("expected a refusal before the D1 cohort")
    progress = drain = None
    long_enough = end - start >= judge.VALUES["c1a_min_refusal_s"] * 1000
    for began, t, values in b.ctl.rows:
        if t < am.ms(T_S) or accounting.RECLAIMED not in values:
            continue
        lb, _, why = b.at(t, values[accounting.RECLAIMED]["value"])
        if why is not None or lb is None:
            continue
        if (progress is None and long_enough and start <= began <= t <= end
                and lb >= required * judge.VALUES["c1a_min_fraction"]):
            progress = t
        if lb >= required:
            drain = t
            break
    return progress, drain


def guarded_progress(samples, window, progress):
    """Test-only corroboration of an attributed sample, not a live verdict."""
    if not window or progress is None:
        return False
    start, end = window
    if not start <= progress <= end or not cap.rehearsal_window_clean(samples, am.NODES, start, end, IV, GAP):
        return False
    ctl = accounting.Rows(samples, cap.CONTROLLER)
    if not any(start <= began <= t == progress and cap.RECLAIMED in v for began, t, v in ctl.rows):
        return False
    gc = "arca_controller_gc_collected_total"
    # Evidence of an increase must be wholly inside the rejection bracket.
    points = [(t, v[gc]["value"]) for began, t, v in ctl.rows if start <= began <= t <= end and gc in v]
    return judge.covered(points, start, end, IV, GAP) and points[-1][1] > points[0][1]


def corroborated_drain(samples, last_ack, quiet, drain):
    """Model only: join the full cohort witness to the recorded quiet poll."""
    floor = last_ack + driver.CHAIN_S * 1000
    deadline = last_ack + judge.VALUES["c1b_deadline_s"] * 1000
    if (quiet is None or not floor <= quiet <= deadline or drain is None
            or not last_ack <= drain <= quiet + 2 * IV):
        return False
    # The controller may publish its count after the nodes read zero.
    # Never use those later samples to backfill the driver's quiet poll.
    prefix = [s for s in samples if s["ended_wall_ms"] <= quiet]
    return (driver.rehearsal_quiet(prefix, am.NODES, floor, quiet, IV)
            and cap.rehearsal_window_clean(samples, am.NODES, last_ack, quiet, IV, GAP))


def complete_hold(records, result, start, stop):
    return driver.rehearsal_hold_complete(records, result, start, stop, stop)


class Oracle(unittest.TestCase):
    def test_rehearsal_rejects_ambiguous_node_and_process_evidence(self):
        m = scenario(rate=1)
        start, end = am.ms(T_S), am.ms(T_S + 600)

        def clean():
            return cap.rehearsal_window_clean(m.samples, am.NODES, start, end, IV, GAP)

        for target, key in ((am.NODES[-1], "arca_node_delete_fence_open"),
                            ("proc-controller", "cpu_seconds"), (cap.CONTROLLER, "arca_controller_leader")):
            row = next(r for r in m.samples if r["target"] == target and r["ended_wall_ms"] >= start + IV)
            for overrides in ({"started_wall_ms": None}, {"started_wall_ms": start - IV},
                              {"started_wall_ms": row["ended_wall_ms"] + 1}, {"ended_wall_ms": None}):
                with self.subTest(target=target, overrides=overrides), patch.dict(row, overrides):
                    self.assertFalse(clean())
            for metric in ({}, {"value": True}, {"value": float("nan")}, {"value": -1}):
                with self.subTest(target=target, metric=metric), patch.dict(row["values"], {key: metric}):
                    self.assertFalse(clean())
            self.assertFalse(cap.rehearsal_window_clean(m.samples + [row], am.NODES, start, end, IV, GAP))
        self.assertTrue(clean())

    def test_rehearsal_counter_edges_require_unambiguous_reads(self):
        m = scenario(rate=1)
        start, end = am.ms(T_S), am.ms(T_S + 600)
        def clean():
            return cap.rehearsal_window_clean(m.samples, am.NODES, start, end, IV, GAP)

        self.assertTrue(clean())
        rows = sorted((r for r in m.samples if r["target"] == cap.CONTROLLER),
                      key=lambda r: r["ended_wall_ms"])
        edge = next(r for r in rows if r["started_wall_ms"] >= end)
        for key in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total"):
            with self.subTest(key=key), patch.dict(edge), patch.dict(edge["values"][key], value=1):
                # The next complete read still fits within the gap budget.
                del edge["started_wall_ms"]
                self.assertFalse(clean())
            for value in (False, -1, 0.5, 2**64):
                with self.subTest(key=key, value=value), ExitStack() as changes:
                    for row in rows:
                        changes.enter_context(patch.dict(row["values"][key], value=value))
                    self.assertFalse(clean())
        for began in (edge["ended_wall_ms"] + 1, float("nan"), True):
            with self.subTest(began=began), patch.dict(edge, started_wall_ms=began):
                self.assertFalse(clean())
        with patch.dict(edge, ended_wall_ms=None):
            self.assertFalse(clean())
        with patch.dict(edge["values"], arca_controller_reclaim_errors_total={}):
            self.assertFalse(clean())
        interior = next(r for r in rows if r["started_wall_ms"] >= start + IV)
        with patch.dict(interior, started_wall_ms=start - IV):
            self.assertFalse(clean())
        self.assertFalse(cap.rehearsal_window_clean(m.samples + [edge], am.NODES, start, end, IV, GAP))
        self.assertTrue(clean())

    def test_rehearsal_requires_one_adopted_fence_across_the_cluster(self):
        m = scenario(rate=1)
        start, end = am.ms(T_S), am.ms(T_S + 600)
        self.assertTrue(cap.rehearsal_window_clean(m.samples, am.NODES, start, end, IV, GAP))
        for target, value in ((am.NODES[-1], 3), (cap.CONTROLLER, 3), (None, 0),
                              (None, 1.5), (None, True), (None, 2**64)):
            with self.subTest(target=target, value=value), ExitStack() as changes:
                for sample in m.samples:
                    if target is not None and sample["target"] != target:
                        continue
                    for key, metric in sample["values"].items():
                        if key.endswith("_delete_fence_generation"):
                            changes.enter_context(patch.dict(metric, value=value))
                self.assertFalse(cap.rehearsal_window_clean(m.samples, am.NODES, start, end, IV, GAP))

    def test_refusal_progress_needs_covered_gc_clean_edges_and_open_fences(self):
        def hold(model):
            for tick in range(1300):
                model.put(T_S + 200 + tick, f"h{tick:06d}", how="admission", stage="4")

        m = scenario(rate=1, extra=hold)
        start, stop = am.ms(T_S - 30), am.ms(T_S + 1500)
        gc = "arca_controller_gc_collected_total"
        for sample in m.samples:
            t = sample["ended_wall_ms"]
            if sample["target"] == "gateway0" and start <= t <= stop:
                sample["values"][cap.ADMISSION]["value"] = 3
            if sample["target"] == cap.CONTROLLER:
                # The generic accounting fixture otherwise stubs GC at zero.
                sample["values"][gc]["value"] = sum(
                    g.collected is not None and am.ms(g.collected) <= sample["started_wall_ms"]
                    for g in m.gens.values())
        first = min(s["ended_wall_ms"] for s in m.samples if s["target"] == "gateway0"
                    and s["ended_wall_ms"] >= start)
        window = cap.refusal_first_window(m.samples, first, stop, am.ms(T_S), judge.VALUES)
        self.assertIsNotNone(window)
        progress, drain = refusal_first_witnesses(m, bound(m), *window)
        self.assertTrue(guarded_progress(m.samples, window, progress))
        _, _, _, last_ack = cap._deletes(m.ledgers[0], {"4"})
        planned = [f"b{i:05d}" for i in range(len(m.cohort))]
        self.assertEqual(driver.rehearsal_d1_window(m.ledgers[0], planned, am.ms(T_S), am.ms(T_S + 200)),
                         (am.ms(T_S), last_ack))
        records = [r for r in m.ledgers[0] if r["wall_ms"] > last_ack]
        result = {"attempts": 1300, "counts": {"op-PUT-refused": 1300}}
        dispatch = am.ms(T_S + 200)
        self.assertLess(last_ack, dispatch)
        self.assertLess(dispatch, progress)
        self.assertTrue(complete_hold(records, result, dispatch, stop))
        # Same ledger and observations for progress, hold, drain and quiet.
        # The quiet window starts at the final ACK plus chain time, not
        # the first delete plus chain time (the end of this hold).
        floor = last_ack + driver.CHAIN_S * 1000
        self.assertLess(stop, floor)
        self.assertIsNotNone(drain)
        self.assertLess(progress, drain)
        self.assertLess(drain, stop)
        self.assertFalse(corroborated_drain(m.samples, last_ack, stop, drain))
        quiet = min(s["ended_wall_ms"] for s in m.samples if s["target"] == cap.CONTROLLER
                    and s["started_wall_ms"] >= floor + IV)
        self.assertTrue(corroborated_drain(m.samples, last_ack, quiet, drain))
        self.assertFalse(corroborated_drain(m.samples, last_ack, quiet, None))
        self.assertTrue(corroborated_drain(m.samples, last_ack, quiet, quiet + 2 * IV))
        self.assertFalse(corroborated_drain(m.samples, last_ack, quiet, quiet + 2 * IV + 1))
        for target, key in [(cap.CONTROLLER, "arca_controller_gc_backlog"),
                            *((n, cap.PENDING) for n in am.NODES)]:
            latest = max((s for s in m.samples if s["target"] == target and s["ended_wall_ms"] <= quiet),
                         key=lambda s: s["ended_wall_ms"])
            with self.subTest(target=target), patch.dict(latest["values"][key], value=1):
                self.assertFalse(corroborated_drain(m.samples, last_ack, quiet, drain))
        # The same summary and controller evidence cannot distinguish these
        # cases. Only a per-tick ledger check detects the substitutions.
        for index, change in ((2, dict(key="h000000")), (2, dict(wall_ms=dispatch + 999)),
                              (3, dict(op_id=records[0]["op_id"])), (3, dict(result="ack")),
                              (3, dict(attempt=2)), (3, dict(wall_ms=dispatch + 999))):
            with self.subTest(change=change), patch.dict(records[index], change):
                self.assertFalse(complete_hold(records, result, dispatch, stop))
        self.assertFalse(complete_hold(records[:-2], result, dispatch, stop))
        self.assertFalse(complete_hold(records[:3] + records[4:] + records[-1:], result, dispatch, stop))
        ctl = accounting.Rows(m.samples, cap.CONTROLLER)
        with ExitStack() as patches:
            for _, _, values in ctl.rows:
                patches.enter_context(patch.dict(values[gc], value=100))
            self.assertFalse(guarded_progress(m.samples, window, progress))
        for key in ("arca_controller_reclaim_refused_total", "arca_controller_reclaim_errors_total"):
            after = ctl.first_started_after(window[1], key, strict=False)
            with patch.dict(after[2][key], value=1):
                self.assertFalse(guarded_progress(m.samples, window, progress))
            # Admission has recovered. Even the first counter read wholly
            # after quiet can reflect an error that happened before quiet.
            edge = ctl.first_started_after(quiet, key, strict=False)
            for rise, accepted in ((after[1] + IV, False), (edge[1], False), (edge[1] + 1, True)):
                with self.subTest(key=key, rise=rise), ExitStack() as changes:
                    for _, t, values in ctl.rows:
                        if t >= rise:
                            changes.enter_context(patch.dict(values[key], value=1))
                    self.assertTrue(guarded_progress(m.samples, window, progress))
                    self.assertEqual(corroborated_drain(m.samples, last_ack, quiet, drain), accepted)
            with self.subTest(gap=key), ExitStack() as changes:
                for _, t, values in ctl.rows:
                    if after[1] + IV <= t <= quiet - IV:
                        changes.enter_context(patch.dict(values))
                        values.pop(key)
                self.assertTrue(guarded_progress(m.samples, window, progress))
                self.assertFalse(corroborated_drain(m.samples, last_ack, quiet, drain))
        # Zero backlog at the poll alone does not bracket the counters.
        prefix = [s for s in m.samples if s["ended_wall_ms"] <= quiet]
        self.assertFalse(corroborated_drain(prefix, last_ack, quiet, drain))
        # Admission has reopened, but a quiet final poll cannot establish
        # continuous leadership and open fences throughout the drain.
        for target, key in ((cap.CONTROLLER, "arca_controller_leader"),
                            (am.NODES[-1], "arca_node_delete_fence_open")):
            rows = cap.Index(m.samples).rows(target, stop + IV, quiet - IV)
            with self.subTest(closed=target), patch.dict(rows[1][1][key], value=0):
                self.assertTrue(guarded_progress(m.samples, window, progress))
                self.assertFalse(corroborated_drain(m.samples, last_ack, quiet, drain))
            with self.subTest(missing=target), patch.dict(rows[1][1]), patch.dict(rows[2][1]):
                for _, values in rows[1:3]:
                    values.pop(key)
                self.assertTrue(guarded_progress(m.samples, window, progress))
                self.assertFalse(corroborated_drain(m.samples, last_ack, quiet, drain))
        for target, key in ((cap.CONTROLLER, gc), (am.NODES[0], "arca_node_delete_fence_open")):
            rows = cap.Index(m.samples).rows(target, *window)
            with patch.dict(rows[5][1][key], value=0):
                self.assertFalse(guarded_progress(m.samples, window, progress))
            with patch.dict(rows[5][1]), patch.dict(rows[6][1]):
                for _, values in rows[5:7]:
                    values.pop(key)
                self.assertFalse(guarded_progress(m.samples, window, progress))
        self.assertTrue(guarded_progress(m.samples, window, progress))

    def check(self, m, evaluable=True, n=200, late_s=60, closure=False):
        b = bound(m, closure=closure)
        self.assertEqual(b.problems, [])
        s = series(m, b)
        known = [(t, lb, truth) for t, lb, truth, why in s if why is None]
        self.assertTrue(known, [why for *_, why in s][:3])
        for t, lb, truth in known:
            self.assertLessEqual(lb, truth, f"the bound above the truth at {t}")
        reached = [t for t, lb, _ in known if lb >= 3 * n]
        if evaluable:
            self.assertTrue(reached, f"never reached {3 * n}: last {known[-1]}")
            # Never before the cohort is truly counted, and not much after:
            # within ``late_s`` of the truth reaching 3n (4 samples; longer
            # where another generation the bound subtracts is reclaimed after
            # the cohort: the end waits for it, a delay on the safe side).
            first = reached[0]
            self.assertEqual(dict((t, tr) for t, _, tr in known)[first], 3 * n)
            times = [t for t, _, _, _ in s]
            truth = next(t for t, _, tr, _ in s if tr >= 3 * n)
            self.assertLessEqual(first - truth, late_s * 1000, (truth, first))
        return s, b

    def naive_overcounts(self, m, b):
        """The count's rise alone is above the truth somewhere (the case is
        not vacuous)."""
        inst = m.controller_count_instants()
        for x in m.samples:
            if x["target"] == "controller" and x["ended_wall_ms"] > b.bases[0]["c2_ms"]:
                rise = x["values"][accounting.RECLAIMED]["value"] - b.bases[0]["r_c2"]
                if rise > m.cohort_counted_by(inst[x["ended_wall_ms"]]):
                    return True
        return False

    def test_a_clean_run_is_sound_and_evaluable(self):
        self.check(scenario())

    def test_refusal_first_fill_can_fake_ten_percent_progress(self):
        def extra(m):
            for i in range(25):
                m.put(T_S - 240 + i, f"fill{i}", how="failure", stage="4",
                      counter="arca_gateway_meta_txn_exhausted_total")
            for i in range(150):
                m.put(T_S - 15 + i * 10, f"probe{i}", how="admission", stage="4", kind="probe")

        m = scenario(extra=extra)
        series_at, _ = self.check(m)
        counts = {x["ended_wall_ms"]: x["values"][accounting.RECLAIMED]["value"]
                  for x in m.samples if x["target"] == "controller"}
        base = counts[max(t for t in counts if t < am.ms(T_S - 15))]
        # Even a long, uninterrupted rejection interval can see enough
        # unrelated records for 10% of D1 before any D1 record is counted.
        self.assertTrue(any(t >= am.ms(T_S + 600) and counts[t] - base >= 60
                            and truth == 0 and lb == 0 for t, lb, truth, _ in series_at))
        self.assertTrue(any(t <= am.ms(T_S + 1475) and lb is not None and lb >= 60
                            for t, lb, _, _ in series_at))
        false_end = next(t for t, lb, truth, _ in series_at
                         if t >= am.ms(T_S + 600) and counts[t] - base >= 60 and truth == 0 and lb == 0)
        progress, drain = refusal_first_witnesses(m, bound(m), am.ms(T_S - 15), false_end)
        self.assertIsNone(progress)
        self.assertGreater(drain, false_end)

    def test_refusal_progress_and_full_drain_have_separate_witnesses(self):
        m = scenario(rate=1)
        s, b = self.check(m)
        start = am.ms(T_S - 15)
        progress, drain = refusal_first_witnesses(m, b, start, am.ms(T_S + 1500))
        truth = {t: actual for t, _, actual, _ in s}
        self.assertGreaterEqual(truth[progress], 60)
        self.assertLess(truth[progress], 600)
        self.assertEqual(truth[drain], 600)
        # Both final rejecting scrapes end *after* the crossing. The
        # earliest instant they may have read the state differs by 1 ms.
        for last, expected in ((progress - 1, None), (progress, progress)):
            reads = [(t, t, 3) for t in range(start, last, IV)]
            reads.extend([(last, progress + 1000, 4), (progress + IV, progress + IV, 0)])
            admission = [{"target": "gateway0", "status": "ok", "started_wall_ms": began,
                          "ended_wall_ms": ended, "values": {cap.ADMISSION: {"value": state}}}
                         for began, ended, state in reads]
            window = cap.refusal_first_window(admission, start, progress + IV, am.ms(T_S), judge.VALUES)
            self.assertEqual(window, (start, last))
            self.assertEqual(refusal_first_witnesses(m, b, *window), (expected, drain))
        with self.assertRaises(ValueError):
            refusal_first_witnesses(m, b, am.ms(T_S + 1), drain)

    def test_partial_progress_is_not_proof_of_drain(self):
        m = scenario(rate=1, until=T_S + 1340)
        progress, drain = refusal_first_witnesses(m, bound(m), am.ms(T_S - 15), am.ms(T_S + 1310))
        self.assertIsNotNone(progress)
        self.assertIsNone(drain)

    def test_shard_free_refusals_add_nothing(self):
        def extra(m):
            for i in range(500):
                m.put(T_S - 300 + i * 0.5, f"p{i}", how="admission", stage="4")
            for i in range(50):
                m.put(T_S - 200 + i, f"r{i}", how="reserve", stage="4")
            for i in range(100):
                m.put(T_S + 30 + i, f"q{i}", how="admission", stage="5", kind="probe")
        self.check(scenario(extra=extra))

    def test_counted_shard_bearing_failures_with_a_failed_abort(self):
        # Before the base, pending until its lease expires; and one after
        # the base; each counted by its gateway counter.
        def extra(m):
            m.put(T_S - 100, "f1", how="failure", stage="4", counter="arca_gateway_meta_txn_exhausted_total",
                  abort_ok=False)
            m.put(T_S - 60, "f2", how="failure", stage="4", counter="arca_gateway_commit_queue_refused_wait_total")
            m.put(T_S + 50, "f3", how="failure", stage="5", counter="arca_gateway_node_capacity_refusals_total",
                  shards=2)
        m = scenario(extra=extra)
        s, b = self.check(m, evaluable=False)
        self.assertTrue(self.naive_overcounts(m, b))
        # f3 left 2 records, counted as 3: one short of 3n for ever (safe).
        self.assertFalse(any(lb is not None and lb >= 600 for _, lb, _, _ in s))
        # Without f3 it is evaluable.
        def extra2(m):
            m.put(T_S - 100, "f1", how="failure", stage="4", counter="arca_gateway_meta_txn_exhausted_total",
                  abort_ok=False)
            m.put(T_S - 60, "f2", how="failure", stage="4", counter="arca_gateway_commit_queue_refused_wait_total")
        m = scenario(extra=extra2)
        _, b = self.check(m, late_s=600)
        self.assertTrue(self.naive_overcounts(m, b))

    def test_unknown_outcomes_overwrites_and_other_deletes(self):
        def extra(m):
            m.put(T_S - 90, "u1", how="unavailable", stage="4", abort_ok=False)
            m.put(T_S - 70, "b00300", stage="4")  # overwrite of a fill key
            m.delete(T_S - 50, "b00240", stage="5")  # another stage's delete
            m.delete(T_S + 40, "b00241", stage="5")
            m.put(T_S + 1, "b00248", stage="5")  # an overwrite after the base
        m = scenario(extra=extra)
        _, b = self.check(m, late_s=600)
        self.assertTrue(self.naive_overcounts(m, b))

    def test_a_deferred_generation_and_a_failed_snapshot_read(self):
        # A generation deferred past the base; the snapshot reads failing
        # from before it was retired to after the base: the bound takes an
        # older snapshot and counts the events since.
        def extra(m):
            m.delete(T_S - 900, "b00245", stage="3x")
            m.load_events.append((T_S - 899, lambda: m.defer(next(g for g in m.gens.values()
                                                                    if g.key == "b00245"), T_S + 200)))
            m.snapshot_fail.append((T_S - 950, T_S + 100))
        m = scenario(extra=extra)
        _, b = self.check(m)
        self.assertTrue(self.naive_overcounts(m, b))

    def test_orphans_removed_by_reconciliation(self):
        # Shards stored, never appended, the write failed (counted) and was
        # aborted: reconciliation removes them inside the window, logged at
        # its pass's end; with short and long passes.
        def extra(m):
            m.put(T_S + 100, "x1", how="failure", stage="3", counter="arca_gateway_meta_txn_exhausted_total",
                  appended=False)
            m.put(T_S + 200, "x2", how="failure", stage="3", counter="arca_gateway_meta_txn_exhausted_total",
                  appended=False, shards=2)
        for pass_s in (2.0, 250.0):
            with self.subTest(reconcile_pass_s=pass_s):
                m = scenario(extra=extra, reconcile_pass_s=pass_s)
                self.assertTrue(m.log_lines and any(n for _, n in m.log_lines))
                _, b = self.check(m, evaluable=False)
                self.assertTrue(self.naive_overcounts(m, b))

    def test_after_another_cohort_and_under_refusals(self):
        # P2's case: another stage's 150 deletes 1,500 s before the cohort
        # (their records reclaimed before it), refused probes and a few
        # shard-free throttled refusals inside the window.
        def extra(m):
            for i in range(150):
                m.put(1500 + i * 0.05, f"d{i}")
                m.delete(T_S - 1500 + i / 20, f"d{i}", stage="4")
            for i in range(150):
                m.put(T_S + i * 10, f"q{i}", how="admission", stage="5", kind="probe")
            for i in range(10):
                m.put(T_S + 300 + i * 30, f"r{i}", how="reserve", stage="5", kind="probe")
        self.check(scenario(extra=extra))

    def test_p2_after_throttled_refusals_with_a_long_cohort(self):
        # P2's shape: the cohort's deletes last longer than the GC grace, so
        # every base needs a snapshot before them; stage 4 ended throttled,
        # its last refusals in reserve_chunk (generations with no chunk
        # record) still queued then, and stage 5's throttled probes refused
        # the same way throughout. The snapshot's shardless count keeps them
        # out of the bound.
        # Stage 4 as S runs it: another cohort (D1) deleted early, then the
        # fill's PUTs always in flight (a pending generation at every
        # snapshot), throttled refusals in reserve_chunk, then refused by
        # admission until stage 5. Only the snapshots of the last seconds
        # have nothing pending and D1 done; their queue holds the throttled
        # refusals.
        def extra(m):
            for i in range(100):
                m.put(1500 + i * 0.05, f"d{i}")
                m.delete(T_S - 2400 + i / 20, f"d{i}", stage="4")
            for i in range(2300):
                m.put(T_S - 2360 + i, f"p{i}", stage="4", latency=1.5)
            for i in range(30):
                m.put(T_S - 60 + i, f"r{i}", how="reserve", stage="4")
            for i in range(30):
                m.put(T_S - 30 + i, f"a{i}", how="admission", stage="4")
            for i in range(45):
                m.put(T_S + i * 20, f"q{i}", how="reserve", stage="5", kind="probe")
        m = scenario(extra=extra, rate=0.25, until=T_S + 3400)
        self.check(m, late_s=60)
        # Without the shardless count, the same evidence never reaches 3n.
        for x in m.samples:
            if x["target"] == "controller":
                x["values"]["arca_controller_gc_snapshot_retired_shardless_generations"]["value"] = 0
        s = series(m, bound(m))
        self.assertFalse(any(lb is not None and lb >= 600 for _, lb, _, _ in s))

    def test_a_put_without_an_answer_is_counted_until_the_end(self):
        # Pending until its lease expires after the base, reclaimed with the
        # cohort: counted in E from its request on (no outcome).
        def extra(m):
            m.put(T_S - 80, "t1", how="timeout", stage="4")
        m = scenario(extra=extra)
        _, b = self.check(m, late_s=600)
        self.assertTrue(self.naive_overcounts(m, b))

    def test_a_cohort_delete_not_proven_to_retire_is_not_subtracted_from_the_queue(self):
        # Cohort deletes of a key never written, of a key whose last PUT was
        # unknown, and of a key deleted before: none is taken from Q.
        def extra(m):
            m.put(2500, "w1", how="unavailable", stage="3")
            m.put(2600, "w2", stage="3")
            m.delete(2700, "w2", stage="3")
            for k in ("never", "w1", "w2"):
                m.cohort.add(m.delete(T_S + 20, k, stage="4", cohort=True))
        m = scenario(extra=extra)
        k = accounting.cohort_retired(m.ledgers[0], m.cohort)
        self.assertEqual(len(k), 200)
        self.check(m, evaluable=False, n=203)

    def test_a_reclaim_pass_across_the_base_and_slow_reads(self):
        for seed in range(4):
            with self.subTest(seed=seed):
                self.check(scenario(seed=seed, reclaim_pass_s=40.0, read_s=(0.5, 3.0)))

    def test_orphans_of_no_generation_with_short_and_long_reconcile_passes(self):
        # Shards no generation accounts for (an earlier writer's), removed by
        # reconciliation inside the window, logged at its pass's end: only RC
        # covers them. A long pass logs well after its removals.
        def extra(m):
            m.orphans(T_S + 100, "node1", 4)
            m.orphans(T_S + 400, "node3", 2)
        for pass_s in (2.0, 250.0):
            with self.subTest(reconcile_pass_s=pass_s):
                m = scenario(extra=extra, reconcile_pass_s=pass_s)
                _, b = self.check(m)
                self.assertTrue(self.naive_overcounts(m, b))

    def test_other_records_reclaimed_by_a_pass_across_the_base(self):
        # Another stage's deletes whose records become reclaimable around the
        # base: a long reclaim pass reclaims them on the nodes before their
        # base reads and adds them to the count after; slow reads put a
        # pass's end between a sample's count and its running marks.
        def extra(m):
            for i in range(300):
                m.put(1000 + i * 0.05, f"a{i}")
            for i in range(300):
                m.delete(T_S - 1180 + i * 0.4, f"a{i}", stage="3x")
        for seed in range(8):
            with self.subTest(seed=seed):
                m = scenario(seed=seed, extra=extra, reclaim_pass_s=55.0, read_s=(2.0, 9.0))
                _, b = self.check(m)
                self.assertTrue(self.naive_overcounts(m, b))

    def test_others_retired_after_the_cohort_was_collected(self):
        # Other deletes after the cohort's generations were collected: a base
        # that late would take the cohort out of a queue that no longer holds
        # it.
        def extra(m):
            for i in range(300):
                m.put(1000 + i * 0.05, f"a{i}")
            for i in range(300):
                m.delete(T_S + 650 + i * 0.1, f"a{i}", stage="5")
        m = scenario(extra=extra)
        _, b = self.check(m)
        self.assertTrue(self.naive_overcounts(m, b))

    def test_the_server_acting_after_the_client_gave_up(self):
        # Other deletes and an overwrite recorded unknown by the client and
        # applied by the server 15 s later (no request deadline), just before
        # the base and its snapshot: the outcome's time bounds nothing.
        def extra(m):
            for i in range(6):
                m.delete(T_S - 40 + i, f"b{240 + i:05d}", stage="3x", result="unknown", effect=15.0)
            m.put(T_S - 30, "b00249", how="late", stage="3x")
        for seed in range(4):
            with self.subTest(seed=seed):
                m = scenario(seed=seed, extra=extra)
                _, b = self.check(m, evaluable=False)
                self.assertTrue(self.naive_overcounts(m, b))

    def test_k_never_credits_a_cohort_delete_after_an_unresolved_attempt(self):
        # An earlier timed-out delete of a cohort key applied late: the
        # cohort's delete then retires nothing; K must not count it.
        def extra(m):
            m.delete(T_S - 20, "b00003", stage="3x", result="unknown", effect=25.0)
        m = scenario(extra=extra)
        acks = accounting.cohort_retired(m.ledgers[0], m.cohort)
        self.assertEqual(len(acks), 199)
        self.check(m, evaluable=False)

    def test_k_never_credits_after_an_unknown_or_a_running_attempt(self):
        # The key's last attempt an acknowledged PUT, but an earlier delete of
        # it unknown (it may apply after the PUT), or the PUT still running
        # when the cohort's delete was requested: not proven.
        def rec(op_id, op, key, start, end, result, kind="op", stage="3"):
            return [{"type": "intent", "op_id": op_id, "attempt": 1, "key": key, "op": op, "stage": stage,
                     "kind": kind, "wall_ms": start},
                    {"type": "outcome", "op_id": op_id, "attempt": 1, "result": result, "wall_ms": end}]
        base = rec(1, "PUT", "k", 1000, 1050, "ack") + rec(2, "PUT", "j", 1000, 1050, "ack")
        clean = base + rec(9, "DELETE", "k", 5000, 5050, "ack", stage="4")
        self.assertEqual(accounting.cohort_retired(clean, {9}), [5050])
        unknown = base + rec(3, "DELETE", "k", 2000, 2050, "unknown") + rec(4, "PUT", "k", 3000, 3050, "ack") \
            + rec(9, "DELETE", "k", 5000, 5050, "ack", stage="4")
        self.assertEqual(accounting.cohort_retired(unknown, {9}), [])
        running = base + rec(4, "PUT", "k", 4900, 5100, "ack") + rec(9, "DELETE", "k", 5000, 5150, "ack", stage="4")
        self.assertEqual(accounting.cohort_retired(running, {9}), [])

    def test_a_retried_cohort_delete_and_an_overwritten_cohort_key(self):
        def extra(m):
            m.put(2500, "b00010", stage="3")  # overwritten before the cohort's delete
            op = next(r["op_id"] for r in m.ledgers[0] if r.get("key") == "b00011" and r.get("op") == "DELETE")
            m.delete(T_S + 30, "b00011", stage="4", cohort=True, op_id=op, attempt=2)
        m = scenario(extra=extra)
        self.assertEqual(len(accounting.cohort_retired(m.ledgers[0], m.cohort)), 200)
        self.check(m)

    def test_a_smoke_key_named_like_a_cohort_key_is_not_credited(self):
        def extra(m):
            m.put(25, "b00005", ledger=2, stage="smoke")
        m = scenario(extra=extra)
        b = bound(m)
        self.assertEqual(len(b.cohort_acks), 199)

    def test_random_mixes_are_always_sound(self):
        hows = ("admission", "reserve", "failure", "unavailable", "timeout", "ack")
        counters = list(am.FAILURE_KEYS)
        for seed in range(12):
            rng = random.Random(seed)

            def extra(m, rng=rng):
                for i in range(rng.randrange(5, 40)):
                    how = rng.choice(hows)
                    t = T_S + rng.uniform(-1500, 1500)
                    m.put(t, f"z{i}" if how != "ack" else f"b{rng.randrange(200, 250):05d}", how=how, stage="5",
                          counter=rng.choice(counters) if how == "failure" else None,
                          shards=rng.choice((1, 2, 3)), appended=rng.random() < 0.7,
                          abort_ok=rng.random() < 0.6)
                for _ in range(rng.randrange(0, 4)):
                    m.meta_exhausted_elsewhere(T_S + rng.uniform(-500, 500))
                if rng.random() < 0.5:
                    a = T_S + rng.uniform(-1200, 0)
                    m.snapshot_fail.append((a, a + rng.uniform(0, 900)))
            with self.subTest(seed=seed):
                self.check(scenario(seed=seed, extra=extra, reclaim_pass_s=rng.choice((1.0, 20.0, 50.0)),
                                    read_s=(0.01, rng.choice((0.5, 3.0)))), evaluable=False)


class SnapshotCap(unittest.TestCase):
    """L-T10 (r110-l-design.md §5.5): H's GC snapshot counts each range up
    to its cap (10,000; here 100 at the model's scale) and is truncated
    above it, the shardless generations among the first 256 of the queue
    only. At L a steady delete rate before a base truncates it (about
    60,000 entries at 100 deletes/s): the bound never stands on a truncated
    snapshot; it takes an older one, the events since it subtracted, or
    none."""

    check = Oracle.check
    CAP = 100

    def stream(self, start, until, rate=2.0):
        """Deletes of their own keys at ``rate`` from ``start`` to ``until``."""
        def extra(m):
            for i in range(int((until - start) * rate)):
                m.put(start + i / rate - 5, f"w{i:05d}")
                m.delete(start + i / rate, f"w{i:05d}", stage="5")
        return extra

    def snapshots(self, m):
        """``{(started, finished): truncated}`` of the leader's snapshots."""
        out = {}
        for x in m.samples:
            v = x["values"]
            if x["target"] == "controller" and v.get(accounting.SNAP["finished"], {}).get("value"):
                out[(v[accounting.SNAP["started"]]["value"], v[accounting.SNAP["finished"]]["value"])] = \
                    v[accounting.SNAP["truncated"]]["value"]
        return out

    def taken(self, m, b):
        """The snapshots the bound took at each controller sample after the
        cohort's first delete."""
        out = set()
        for x in m.samples:
            if x["target"] == "controller" and x["ended_wall_ms"] >= am.ms(T_S):
                lb, parts, _ = b.at(x["ended_wall_ms"], x["values"][accounting.RECLAIMED]["value"])
                if lb is not None:
                    out.add((parts["snapshot"]["started"], parts["snapshot"]["finished"]))
        return out

    def test_the_model_counts_as_h(self):
        # Shard-free failed writes first in the queue, then the stream.
        def extra(m):
            for i in range(10):
                m.put(T_S - 1560 + i, f"f{i}", how="failure", stage="4",
                      counter="arca_gateway_meta_txn_exhausted_total", appended=False)
            self.stream(T_S - 1500, T_S - 700)(m)
        m = scenario(extra=extra, snapshot_cap=self.CAP, snapshot_check=3)
        snaps = [x["values"] for x in m.samples if x["target"] == "controller"
                 and x["values"][accounting.SNAP["truncated"]]["value"] == 1]
        self.assertTrue(snaps)
        self.assertTrue(all(v[accounting.SNAP["retired"]]["value"] == self.CAP for v in snaps))
        shardless = [x["values"][accounting.SNAP["shardless"]]["value"] for x in m.samples
                     if x["target"] == "controller"]
        self.assertEqual(max(shardless), 3)

    def test_a_stream_of_deletes_before_the_base(self):
        # Truncated while the stream's entries are in their grace; quiet
        # again before the base: the bound reaches 3n on a later snapshot.
        m = scenario(extra=self.stream(T_S - 1500, T_S - 700), snapshot_cap=self.CAP)
        snaps = self.snapshots(m)
        self.assertIn(1, snaps.values())
        _, b = self.check(m, late_s=600)
        used = self.taken(m, b)
        self.assertTrue(used)
        self.assertEqual({snaps[x] for x in used}, {0})

    def test_a_stream_of_deletes_up_to_the_base(self):
        # Every snapshot from the stream's first grace to the base
        # truncated: an older snapshot, the stream's deletes subtracted as
        # events after it; never above the truth.
        m = scenario(extra=self.stream(T_S - 1500, T_S - 5), snapshot_cap=self.CAP)
        snaps = self.snapshots(m)
        late = [k for k, tr in snaps.items() if T_S - 700 <= (k[1] * 1000 - am.WALL0) / 1000 <= T_S]
        self.assertTrue(late)
        self.assertEqual({snaps[k] for k in late}, {1})
        _, b = self.check(m, evaluable=False)
        self.assertEqual({snaps[x] for x in self.taken(m, b)}, {0})
        self.assertTrue(all((x[1] * 1000 - am.WALL0) / 1000 < T_S - 1400 for x in self.taken(m, b)))

    def test_a_stream_through_the_whole_run(self):
        # Truncated from about 110 s to the run's end: only a snapshot from
        # before the queue passed the cap is ever taken, never above the
        # truth (every snapshot truncated: no bound, as
        # Unknown.test_a_truncated_or_follower_snapshot).
        m = scenario(extra=self.stream(10, T_S + 2600, rate=1.0), snapshot_cap=self.CAP)
        snaps = self.snapshots(m)
        self.assertEqual({tr for k, tr in snaps.items() if k[0] * 1000 - am.WALL0 >= 700_000}, {1})
        _, b = self.check(m, evaluable=False)
        used = self.taken(m, b)
        self.assertEqual({snaps[x] for x in used}, {0})
        self.assertTrue(all(x[1] * 1000 - am.WALL0 < 700_000 for x in used))

    def test_the_shardless_generations_counted_among_the_first_only(self):
        # Shard-free failed writes in the queue at the base: counted among
        # the first 3 only, the rest subtracted as generations: lower, never
        # above the truth.
        def extra(m):
            for i in range(20):
                m.put(T_S - 300 + i, f"f{i}", how="failure", stage="4",
                      counter="arca_gateway_meta_txn_exhausted_total", appended=False)
        full = scenario(extra=extra, snapshot_cap=self.CAP)
        part = scenario(extra=extra, snapshot_cap=self.CAP, snapshot_check=3)
        s_full, _ = self.check(full, evaluable=False)
        s_part, _ = self.check(part, evaluable=False)
        lbs = {t: lb for t, lb, _, why in s_full if why is None}
        pairs = [(lb, lbs[t]) for t, lb, _, why in s_part if why is None and t in lbs]
        self.assertTrue(pairs)
        self.assertTrue(all(a <= b for a, b in pairs))
        self.assertTrue(any(a < b for a, b in pairs))


def intent(op_id, key, op, t, attempt=1):
    return {"type": "intent", "op_id": op_id, "attempt": attempt, "key": key, "op": op, "stage": "5", "kind": "op",
            "wall_ms": t}


def outcome(op_id, result, t, attempt=1):
    return {"type": "outcome", "op_id": op_id, "attempt": attempt, "result": result, "wall_ms": t}


class Closure(unittest.TestCase):
    """The run's closure (§4.1): RC at most what the quiet end of the run
    leaves for it, from the retirements the ledgers prove."""

    check, naive_overcounts = Oracle.check, Oracle.naive_overcounts

    def test_proven_retirements(self):
        led = [intent(1, "a", "PUT", 10), outcome(1, "ack", 20), intent(2, "a", "DELETE", 30), outcome(2, "ack", 40),
               # a second delete retires nothing more
               intent(3, "a", "DELETE", 50), outcome(3, "ack", 60),
               # after a refused delete, the retried one counts once
               intent(4, "b", "PUT", 10), outcome(4, "ack", 20), intent(5, "b", "DELETE", 30),
               outcome(5, "refused", 31), intent(5, "b", "DELETE", 40, 2), outcome(5, "ack", 45, 2),
               # a PUT still running when the delete was requested
               intent(6, "c", "PUT", 10), outcome(6, "ack", 35), intent(7, "c", "DELETE", 30), outcome(7, "ack", 40),
               # an unknown PUT before: the key's history stops
               intent(8, "d", "PUT", 10), outcome(8, "unknown", 20), intent(9, "d", "PUT", 21),
               outcome(9, "ack", 22), intent(10, "d", "DELETE", 30), outcome(10, "ack", 40),
               # a PUT with no outcome
               intent(11, "e", "PUT", 10), intent(12, "e", "DELETE", 30), outcome(12, "ack", 40),
               # an unknown delete never counts
               intent(13, "f", "PUT", 10), outcome(13, "ack", 20), intent(14, "f", "DELETE", 30),
               outcome(14, "unknown", 40),
               # a key another ledger also writes
               intent(15, "g", "PUT", 10), outcome(15, "ack", 20), intent(16, "g", "DELETE", 30), outcome(16, "ack", 40),
               # an overwrite: one generation proven, the delete's
               intent(17, "h", "PUT", 10), outcome(17, "ack", 20), intent(18, "h", "PUT", 21), outcome(18, "ack", 25),
               intent(19, "h", "DELETE", 30), outcome(19, "ack", 40),
               # a refused PUT between the PUT and the delete
               intent(20, "i", "PUT", 10), outcome(20, "ack", 20), intent(21, "i", "PUT", 21),
               outcome(21, "refused", 22), intent(22, "i", "DELETE", 30), outcome(22, "ack", 41),
               # a later PUT overlapping the delete: the earlier PUT's
               # generation is retired by the delete's acknowledgement
               intent(23, "j", "PUT", 10), outcome(23, "ack", 20), intent(24, "j", "DELETE", 30),
               outcome(24, "ack", 42), intent(25, "j", "PUT", 35), outcome(25, "ack", 45)]
        self.assertEqual(accounting.proven_retired(led, {"g"}), [(30, 40), (30, 40), (30, 41), (30, 42), (40, 45)])
        self.assertEqual(len(accounting.proven_retired(led)), 6)

    def orphan_run(self, rc_retires, until=T_S + 3600):
        # Removed after every base can be taken, logged well before the
        # cohort (its deletes over 800 s) is counted (as r110-c6 CAP1's 31,
        # logged 1,700 s into stage 5).
        def extra(m):
            m.orphans(T_S + 700, "node1", 4)
            m.orphans(T_S + 1000, "node3", 2)
        return scenario(extra=extra, rc_retires=rc_retires, until=until, rate=0.25)

    def test_removals_that_retire_nothing_leave_rc_out(self):
        # r110-c6 CAP1's case: reconciliation's removals never reach the
        # count; the full RC keeps the bound short of 3n for good.
        m = self.orphan_run(False)
        self.assertEqual(sum(n for _, n in m.log_lines), 6)
        # Never above the truth, with or without the closure (a removal
        # logged before a late base's log sample is never credited back).
        s, _ = self.check(m, evaluable=False)
        self.assertFalse([t for t, lb, _, why in s if why is None and lb >= 600])
        s, b = self.check(m, closure=True)
        self.assertEqual((b.closure["rc_max"], b.closure["proven_retirements"]), (0, 300), b.closure)

    def test_a_removal_before_a_late_bases_log_sample_is_never_credited(self):
        # Removals that retire nothing, logged inside the bases' span: an
        # early reading's RC would be negative for a late base (its log
        # sample after rc_end's), adding records no pending count offsets.
        def extra(m):
            m.orphans(T_S + 100, "node1", 4)
            m.orphans(T_S + 400, "node3", 2)
        self.check(scenario(extra=extra, rc_retires=False))

    def test_removals_that_reach_the_count_stay_subtracted(self):
        m = self.orphan_run(True)
        s, b = self.check(m, closure=True)
        self.assertEqual(b.closure["rc_max"], 6, b.closure)
        self.assertTrue(self.naive_overcounts(m, b))

    def test_after_the_closure_the_full_rc(self):
        m = self.orphan_run(False)
        b = bound(m, closure=True)
        later = [x for x in m.samples if x["target"] == "controller" and x["ended_wall_ms"] > b.closure["t_ms"]]
        self.assertTrue(later)
        x = later[0]
        lb, parts, why = b.at(x["ended_wall_ms"], x["values"][accounting.RECLAIMED]["value"])
        self.assertIsNone(why)
        self.assertEqual((lb, parts["reconcile_removed"]), (600 - 6, 6))

    def test_no_quiet_end_no_closure(self):
        # The run ends before the cohort is counted: RC as before.
        m = self.orphan_run(False, until=T_S + 1500)
        b = bound(m, closure=True)
        self.assertIsNone(b.closure)
        self.assertIn("no quiet end", b.closure_why)
        self.assertEqual(b.parts["closure"], {"why": b.closure_why})

    def test_whatever_hides_a_record_leaves_no_closure(self):
        m = self.orphan_run(False)
        cases = (("controller", "arca_controller_reclaim_errors_total", 1, "changed"),
                 ("controller", "arca_controller_reclaim_refused_total", 1, "changed"),
                 ("node2", accounting.QUARANTINED, 1, "changed"),
                 ("node0", accounting.DAMAGED, 1, "changed"),
                 ("node1", 'arca_node_written_bytes_total{kind="repair"}', 9, "changed"),
                 ("proc-node3", "cpu_seconds", -1, "went back"),
                 ("controller", "arca_controller_leader_token", 9, "changed"),
                 ("controller", "arca_controller_nodes_not_deferring", 1, "changed"),
                 ("node1", accounting.QUARANTINE_LOG, 64, "changed"),
                 ("node2", accounting.RETENTION, 0, "changed"),
                 ("controller", accounting.RECLAIMED, 0, "went back"),
                 ("proc-controller", "cpu_seconds", -1, "went back"))
        for target, key, val, want in cases:
            s = []
            for x in m.samples:
                if x["target"] == target and x["ended_wall_ms"] > am.ms(T_S + 300):
                    x = dict(x, values=dict(x["values"], **{key: {"value": val}}))
                s.append(x)
            with self.subTest(key=key):
                b = bound(m, samples=s, closure=True)
                self.assertIsNone(b.closure)
                self.assertIn(want, b.closure_why or "".join(b.problems))
        # A retired generation still queued at every snapshot.
        s = [dict(x, values=dict(x["values"], **{accounting.SNAP["retired"]: {"value": 1}}))
             if x["target"] == "controller" else x for x in m.samples]
        b = bound(m, samples=s, closure=True)
        self.assertIsNone(b.closure)
        self.assertIn("no quiet end", b.closure_why)
        # A fence opened before the first proven retirement: still a closure.
        first = min(r["wall_ms"] for led in m.ledgers.values() for r in led if r.get("type") == "intent")
        s = [dict(x, values=dict(x["values"], arca_controller_delete_fence_generation={"value": 0}))
             if x["target"] == "controller" and x["ended_wall_ms"] < first else x for x in m.samples]
        self.assertTrue(any(x["target"] == "controller" and x["ended_wall_ms"] < first for x in m.samples))
        self.assertIsNotNone(bound(m, samples=s, closure=True).closure)
        # A quarantined record from the start, never changing.
        s = [dict(x, values=dict(x["values"], **{accounting.QUARANTINED: {"value": 1}})) if x["target"] == "node2"
             else x for x in m.samples]
        b = bound(m, samples=s, closure=True)
        self.assertIn("not 0", b.closure_why)
        # A node not deferring, or the controller counting one, from the start.
        for target, key, val, want in (("node3", accounting.RETENTION, 0, "not above 0"),
                                       ("controller", "arca_controller_nodes_not_deferring", 1, "not 0")):
            s = [dict(x, values=dict(x["values"], **{key: {"value": val}})) if x["target"] == target else x
                 for x in m.samples]
            with self.subTest(key=key):
                self.assertIn(want, bound(m, samples=s, closure=True).closure_why)
        # A reclaim pass never ending after the node reads: no count to take.
        s = [dict(x, values=dict(x["values"], **{accounting.RUNNING.format("reclaim"): {"value": am.ms(T_S) / 1000}}))
             if x["target"] == "controller" and x["ended_wall_ms"] > am.ms(T_S + 300) else x for x in m.samples]
        b = bound(m, samples=s, closure=True)
        self.assertIsNone(b.closure)
        self.assertIn("no quiet end", b.closure_why)

    def test_what_the_premise_needs_before_the_samples(self):
        m = self.orphan_run(False)
        # The nodes configured not to defer.
        cfg = {"settings": dict(CFG["settings"], reclaim_retention_secs=0), "cohort_closure": c3.CLOSURE_REVISION}
        led = [m.ledgers[0], m.ledgers[1], m.ledgers[2], m.ledgers[3]]
        b = accounting.Bound(m.samples, led, m.cohort, am.ms(T_S), cfg, am.NODES, IV, GAP)
        self.assertIn("retention 0", b.closure_why)
        # A proven retirement requested before the controller's first sample.
        first = min(x[0] for recs in led for x in accounting.proven_retired(recs))
        s = [x for x in m.samples if x["target"] != "controller" or x["started_wall_ms"] > first + 1000]
        b = bound(m, samples=s, closure=True)
        self.assertIsNone(b.closure)
        self.assertIn("before the controller's first sample", b.closure_why)

    def test_keys_of_two_ledgers_prove_nothing(self):
        # The cohort's ledger given twice: its keys are in both, so none is
        # proven (3 G would count each generation twice).
        m = self.orphan_run(False)
        once = bound(m, closure=True).closure
        b = bound(m, ledgers=[m.ledgers[0], m.ledgers[1], m.ledgers[2], m.ledgers[3], m.ledgers[0]], closure=True)
        self.assertEqual(b.closure["proven_retirements"], once["proven_retirements"] - 200, b.closure)
        # (Its closure is then earlier, before the cohort is counted.)
        self.assertEqual(b.closure["rc_max"], b.closure["reclaimed"] - 3 * b.closure["proven_retirements"])
        self.assertLess(b.closure["t_ms"], once["t_ms"])

    def test_a_count_below_the_proven_records_is_a_contradiction(self):
        m = self.orphan_run(False)
        s = [dict(x, values=dict(x["values"], **{accounting.RECLAIMED: {"value": 0}}))
             if x["target"] == "controller" else x for x in m.samples]
        b = bound(m, samples=s, closure=True)
        self.assertIsNone(b.closure)
        self.assertIn("below the proven", b.closure_why)

    def test_only_under_the_revision(self):
        m = self.orphan_run(False)
        b = bound(m)
        self.assertIsNone(b.closure)
        self.assertNotIn("closure", b.parts)

    def test_random_mixes_are_always_sound(self):
        hows = ("admission", "reserve", "failure", "unavailable", "timeout", "ack", "late")
        for seed in range(12):
            rng = random.Random(100 + seed)

            def extra(m, rng=rng):
                for i in range(rng.randrange(5, 40)):
                    how = rng.choice(hows)
                    t = T_S + rng.uniform(-1500, 1500)
                    m.put(t, f"z{i}" if how != "ack" else f"b{rng.randrange(200, 250):05d}", how=how, stage="5",
                          counter=rng.choice(list(am.FAILURE_KEYS)) if how == "failure" else None,
                          shards=rng.choice((1, 2, 3)), appended=rng.random() < 0.7,
                          abort_ok=rng.random() < 0.6)
                for i in range(rng.randrange(0, 8)):
                    m.orphans(T_S + rng.uniform(-300, 900), rng.choice(am.NODES), rng.randrange(1, 4))
                for i in range(rng.randrange(0, 20)):
                    k = f"b{rng.randrange(200, 250):05d}"
                    m.delete(T_S + rng.uniform(-1500, 1500), k, stage="5",
                             result=rng.choice(("ack", "ack", "unknown", "refused")))
            with self.subTest(seed=seed):
                m = scenario(seed=seed, extra=extra, rc_retires=rng.random() < 0.5,
                             reclaim_pass_s=rng.choice((1.0, 20.0, 50.0)), read_s=(0.01, rng.choice((0.5, 3.0))))
                self.check(m, evaluable=False, closure=True)


class Unknown(unittest.TestCase):
    """What is not known gives no bound: never 0, never a pass."""

    @classmethod
    def setUpClass(cls):
        cls.m = scenario()

    def drop(self, pred):
        return [x for x in self.m.samples if not pred(x)]

    def no_bound(self, b, want):
        if b.problems:
            self.assertTrue(any(want in p for p in b.problems), b.problems)
            return
        s = series(self.m, b)
        self.assertTrue(all(lb is None for _, lb, _, _ in s), [x for x in s if x[1] is not None][:1])
        self.assertTrue(any(want in (why or "") for *_, why in s), [why for *_, why in s][:3])

    def strip(self, keys, target="controller"):
        out = []
        for x in self.m.samples:
            if x["target"] == target:
                x = dict(x, values={k: v for k, v in x["values"].items() if k not in keys})
            out.append(x)
        return out

    def test_a_smoke_ledger_missing(self):
        b = bound(self.m, ledgers=[self.m.ledgers[0], self.m.ledgers[1], None, self.m.ledgers[3]])
        self.no_bound(b, "ledger not read")
        self.assertEqual(refusal_first_witnesses(self.m, b, am.ms(T_S - 15), am.ms(T_S + 1500)),
                         (None, None))

    def test_no_snapshot(self):
        self.no_bound(bound(self.m, samples=self.strip(tuple(accounting.SNAP.values()))), "no GC snapshot")

    def test_a_truncated_or_follower_snapshot(self):
        for key, val in ((accounting.SNAP["truncated"], 1), ("arca_controller_leader", 0)):
            s = []
            for x in self.m.samples:
                if x["target"] == "controller":
                    x = dict(x, values=dict(x["values"], **{key: {"value": val}}))
                s.append(x)
            with self.subTest(key=key):
                self.no_bound(bound(self.m, samples=s), "no GC snapshot")

    def test_a_failure_counter_not_sampled(self):
        for k in accounting.FAILURES:
            with self.subTest(k=k):
                self.no_bound(bound(self.m, samples=self.strip((k,), "gateway0")), "failure counters not sampled")

    def test_the_log_or_errors_not_read(self):
        self.no_bound(bound(self.m, samples=self.drop(lambda x: x["target"] == "controller-log")),
                      "reconcile_deleted not sampled")
        self.no_bound(bound(self.m, samples=self.strip((accounting.RECONCILE_ERRORS,))), "not sampled")

    def test_a_node_not_sampled_at_the_base(self):
        self.no_bound(bound(self.m, samples=self.drop(
            lambda x: x["target"] == "node2" and am.ms(T_S - 40) < x["ended_wall_ms"] < am.ms(T_S + 1))),
            "node2")

    def test_a_restart_or_a_reset(self):
        for target, key in (("proc-gateway0", "cpu_seconds"), ("proc-controller", "cpu_seconds"),
                            ("gateway0", "arca_gateway_meta_txn_exhausted_total")):
            s = []
            for x in self.m.samples:
                if x["target"] == target and x["ended_wall_ms"] > am.ms(T_S + 300):
                    x = dict(x, values=dict(x["values"], **{key: {"value": -1}}))
                s.append(x)
            with self.subTest(target=target):
                self.no_bound(bound(self.m, samples=s), "went back")

    def test_an_error_or_a_leadership_change(self):
        for key, val in ((accounting.TASK_ERRORS, 1), ("arca_controller_leader_token", 9),
                         (accounting.RECONCILE_ERRORS, 2)):
            s = []
            for x in self.m.samples:
                if x["target"] == "controller" and x["ended_wall_ms"] > am.ms(T_S + 100):
                    x = dict(x, values=dict(x["values"], **{key: {"value": val}}))
                s.append(x)
            with self.subTest(key=key):
                self.no_bound(bound(self.m, samples=s), "changed")

    def test_the_count_reset(self):
        s = []
        for x in self.m.samples:
            if x["target"] == "controller" and x["ended_wall_ms"] > am.ms(T_S + 300):
                v = dict(x["values"])
                v[accounting.RECLAIMED] = {"value": v[accounting.RECLAIMED]["value"] - 10_000}
                x = dict(x, values=v)
            s.append(x)
        b = bound(self.m, samples=s)
        later = [x for x in s if x["target"] == "controller" and x["ended_wall_ms"] > am.ms(T_S + 400)]
        lb, _, why = b.at(later[-1]["ended_wall_ms"], later[-1]["values"][accounting.RECLAIMED]["value"])
        self.assertIsNone(lb)
        self.assertIn("went back", why)

    def test_a_repair_or_migration_write(self):
        s = []
        for x in self.m.samples:
            if x["target"] == "node1" and x["ended_wall_ms"] > am.ms(T_S + 100):
                x = dict(x, values=dict(x["values"], **{accounting.MOVED[1]: {"value": 1536}}))
            s.append(x)
        self.no_bound(bound(self.m, samples=s), "repair or migration")

    def test_no_reconcile_pass_logged(self):
        s = []
        for x in self.m.samples:
            if x["target"] == "controller-log":
                x = dict(x, values=dict(x["values"], reconcile_passes={"value": 5}))
            s.append(x)
        self.no_bound(bound(self.m, samples=s), "no reconcile pass logged")

    def test_a_log_sample_not_ok(self):
        s = [dict(x, status="partial") if x["target"] == "controller-log"
             and am.ms(T_S + 100) < x["ended_wall_ms"] < am.ms(T_S + 130) else x for x in self.m.samples]
        self.no_bound(bound(self.m, samples=s), "not read whole")


if __name__ == "__main__":
    unittest.main()
