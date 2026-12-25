"""L-T5, the operator's side (r110-l-plan.md §7): a ledger kept as
``ledger.Records`` (compressed, never a list of a dict per record), read
incrementally from the host and back from ``ledger.json``, written as
``json.dump`` writes it; and every helper that joined intents with outcomes
giving what it gave before on a list, and the same on ``Records``. Local
tests only, never a host measurement."""

import collections
import hashlib
import io
import json
import os
import random
import tempfile
import tracemalloc
import unittest

from r110 import accounting, cap, common, driver, judge, ledger, remote
from r110.tests import test_driver as td


def mixed_ledger(n_ops, keys=200, seed=7):
    """Records as the load writes them, of every stage, kind and outcome,
    retries, outcomes late or missing, checks, the bucket's requests, and
    times with ties."""
    rng = random.Random(seed)
    out, late, t, versions = [], [], 1_000_000, {}
    for op in range(1, n_ops + 1):
        t += rng.choice((0, 0, 1, 5, 40))
        stage = rng.choice(("3", "4", "4", "5", "5", "5-tail", "6", "7", "probe"))
        kind = rng.choice(("op", "op", "op", "retry", "probe", "verify"))
        method = rng.choice(("PUT", "PUT", "DELETE", "DELETE", "GET", "LIST"))
        key = f"{rng.choice('abh')}{rng.randrange(keys):06d}"
        for attempt in range(1, rng.choice((2, 2, 2, 3, 4))):
            rec = {"type": "intent", "op_id": op, "attempt": attempt, "op": method, "stage": stage, "kind": kind,
                   "budget_attempt": op, "wall_ms": t, "key": key if method != "LIST" else None}
            if method == "PUT":
                v = versions[key] = versions.get(key, 0) + 1
                rec.update(version=v, sha256=f"{rng.getrandbits(32):08x}")
            out.append(rec)
            res = rng.choice(("ack", "ack", "ack", "refused", "unknown", "not-sent", "found", "missing", None))
            if res is not None:
                o = {"type": "outcome", "op_id": op, "attempt": attempt, "status": 200, "result": res,
                     "wall_ms": t + rng.choice((0, 1, 3, 700)), "seconds": 0.25, "rate_wait_s": 0.0,
                     "concurrency_wait_s": 0.0}
                (late if rng.random() < 0.2 else out).append(o)
            if late and rng.random() < 0.5:
                out.append(late.pop(0))
        if rng.random() < 0.05:
            out.append({"type": "check", "op_id": op, "key": key, "result": "match", "wall_ms": t})
    return out + late


# The helpers as they were before L-T5 (the oracle).

def old_acknowledged(records, op, stage=None):
    intents = {(r["op_id"], r["attempt"]): r for r in records if r.get("type") == "intent"}
    keys = []
    for r in records:
        if r.get("type") == "outcome" and r["result"] == "ack":
            i = intents.get((r["op_id"], r["attempt"]))
            if i and i["op"] == op and (stage is None or i.get("stage") == stage):
                keys.append(i["key"])
    return keys


def old_attempts(records, stage, kind, op, t0=None, t1=None):
    outcomes = {(r["op_id"], r["attempt"]): r["result"] for r in records if r.get("type") == "outcome"}
    out = []
    for i in records:
        if i.get("type") != "intent":
            continue
        if i.get("stage") != stage or i["op"] != op or (kind and i.get("kind") != kind):
            continue
        if (t0 is not None and i["wall_ms"] < t0) or (t1 is not None and i["wall_ms"] > t1):
            continue
        out.append(outcomes.get((i["op_id"], i["attempt"]), "no-outcome"))
    return out


def old_deletes(records, stages):
    intents, outcomes = {}, {}
    for r in records or []:
        if r.get("type") == "intent" and r.get("stage") in stages and r.get("op") == "DELETE" \
                and r.get("kind") == "op":
            intents.setdefault(r["op_id"], []).append(r)
        elif r.get("type") == "outcome":
            outcomes[(r["op_id"], r["attempt"])] = r
    keys, t_s, t_last, t_ack = set(), None, None, None
    for op, its in intents.items():
        res = [outcomes.get((i["op_id"], i["attempt"])) for i in its]
        if all(o is not None and o["result"] in ("refused", "not-sent") for o in res):
            continue
        keys.add(its[0]["key"])
        first = min(i["wall_ms"] for i in its)
        t_s = first if t_s is None else min(t_s, first)
        end = max([o["wall_ms"] for o in res if o is not None] + [i["wall_ms"] for i in its])
        t_last = end if t_last is None else max(t_last, end)
        for o in res:
            if o is not None and o["result"] == "ack":
                t_ack = o["wall_ms"] if t_ack is None else max(t_ack, o["wall_ms"])
    return len(keys), t_s, t_last, t_ack


def old_cohort_ops(records, stages):
    intents, outcomes = {}, {}
    for r in records or []:
        if r.get("type") == "intent" and r.get("stage") in stages and r.get("op") == "DELETE" \
                and r.get("kind") == "op":
            intents.setdefault(r["op_id"], []).append(r)
        elif r.get("type") == "outcome":
            outcomes[(r["op_id"], r["attempt"])] = r
    return {op for op, its in intents.items()
            if not all((o := outcomes.get((i["op_id"], i["attempt"]))) is not None
                       and o["result"] in ("refused", "not-sent") for i in its)}


def old_retiring_events(ledgers, cohort):
    out = []
    for i, recs in enumerate(ledgers):
        mine = cohort if i == 0 else set()
        outcomes = {(r["op_id"], r["attempt"]): r for r in recs if r.get("type") == "outcome"}
        seen = set()
        for r in sorted((r for r in recs if r.get("type") == "intent"), key=lambda r: r["wall_ms"]):
            o = outcomes.get((r["op_id"], r["attempt"]))
            res, at = (o or {}).get("result"), (o or {}).get("wall_ms")
            if res not in ("ack", "refused", "not-sent"):
                at = None
            if r.get("op") == "DELETE":
                if r["op_id"] not in mine and res not in ("refused", "not-sent"):
                    out.append((at, r["wall_ms"]))
            elif r.get("op") == "PUT":
                if res == "ack" and r.get("key") in seen or res not in ("ack", "refused", "not-sent"):
                    out.append((at, r["wall_ms"]))
                if res not in ("refused", "not-sent"):
                    seen.add(r.get("key"))
    return out


# ``judge.churn_windows`` and ``driver.hold_ledger_complete`` before L-T5,
# run in their modules' namespaces.
OLD_CHURN_WINDOWS = r'''
def churn_windows(records, tl, stage="6"):
    """T8: whether the churn of ``stage`` sent its planned PUTs and DELETEs,
    each separately, overall and in every 600 s window. Counted from the
    ledger: an operation's first attempt (``intent``, kind ``op``, attempt
    1; a retry is not a new intent), once per operation. Time base: the
    intents' ``wall_ms``, written by the load on its own clock, and the
    churn's start on the same clock (the step's ``start_wall_ms``); window
    i is [start + 600 i s, start + 600 (i + 1) s), half-open, i from 0 to
    seconds / 600 - 1, so an intent on a boundary is in the later window
    only and one at or after the last end in none. The overall count is
    the sum of the windows' (the same interval). The planned seconds and
    rate must be the run's configuration's. ``{"established", "reasons",
    ...}``: anything missing is never established."""
    ch = (tl.get(stage) or {}).get("churn")
    plan = tl.get("churn_planned") or {}
    out = {"established": False, "reasons": []}
    if not isinstance(ch, dict):
        out["reasons"].append("the churn's end not recorded")
        return out
    if (_exact(ch.get("planned_seconds")), _exact(ch.get("rate"))) != (_exact(plan.get("seconds")),
                                                                        _exact(plan.get("rate"))):
        out["reasons"].append(f"the churn's plan ({ch.get('planned_seconds')} s at {ch.get('rate')}/s) is not the "
                              f"configuration's ({plan.get('seconds')} s at {plan.get('rate')}/s)")
        return out
    if tl.get("churn_windows_required") and stage == "6" and (
            _exact(plan.get("seconds")), _exact(plan.get("rate"))) != (S_CHURN_PLAN[0], S_CHURN_PLAN[1]):
        out["reasons"].append(f"the configuration's churn ({plan.get('seconds')} s at {plan.get('rate')}/s) is not "
                              f"the plan's ({S_CHURN_PLAN[0]} s at {S_CHURN_PLAN[1]}/s)")
        return out
    floors = churn_window_floors(plan.get("seconds"), plan.get("rate"))
    if floors is None:
        out["reasons"].append("the planned churn is not whole 600 s windows at a positive rate")
        return out
    overall, per, n = floors
    out["floors"] = {"overall": overall, "per_window": per, "windows": n}
    start, end_w, mono = ch.get("start_wall_ms"), ch.get("end_wall_ms"), ch.get("monotonic_s")
    if not all(isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)
               for x in (start, end_w, mono)):
        out["reasons"].append("the churn's start, end or length not recorded")
        return out
    if abs((end_w - start) - mono * 1000) > CHURN_CLOCK_TOLERANCE_MS:
        out["reasons"].append(f"the load's wall clock moved {(end_w - start) - mono * 1000:.0f} ms against its "
                              "monotonic clock during the churn")
        return out
    if records is None:
        out["reasons"].append("the ledger not read")
        return out
    win = CHURN_WINDOW_S * 1000
    counts = {"PUT": [0] * n, "DELETE": [0] * n}
    outside = {"PUT": 0, "DELETE": 0}
    # Per window, the PUT operations never acknowledged (in any attempt):
    # at the minimum live set each is one iteration without a DELETE, so a
    # DELETE shortfall they account for is the product's, recorded as such
    # (it never makes the churn established).
    acked = {r.get("op_id") for r in records if r.get("type") == "outcome" and r.get("result") == "ack"}
    put_not_acked = [0] * n
    seen = set()
    for r in records:
        if r.get("type") != "intent" or r.get("stage") != stage or r.get("kind") != "op" or r.get("attempt") != 1 \
                or r.get("op") not in counts or r.get("op_id") in seen:
            continue
        seen.add(r.get("op_id"))
        t = r.get("wall_ms")
        if not isinstance(t, int) or isinstance(t, bool):
            out["reasons"].append(f"an intent without its time (op {r.get('op_id')})")
            return out
        i = (t - start) // win
        if 0 <= i < n:
            counts[r["op"]][int(i)] += 1
            if r["op"] == "PUT" and r.get("op_id") not in acked:
                put_not_acked[int(i)] += 1
        else:
            outside[r["op"]] += 1
    for op in ("PUT", "DELETE"):
        total = sum(counts[op])
        out[op.lower()] = {"total": total, "windows": counts[op], "outside": outside[op]}
        if total < overall:
            out["reasons"].append(f"{total} {op} intents, {overall} needed")
        short = [i for i, c in enumerate(counts[op]) if c < per]
        if short:
            out["reasons"].append(f"{op} intents below {per} in windows {short} "
                                  f"({', '.join(str(counts[op][i]) for i in short)})")
    out["put_not_acknowledged"] = put_not_acked
    out["delete_shortfall_from_unacknowledged_puts"] = [
        i for i, c in enumerate(counts["DELETE"]) if c < per <= c + put_not_acked[i]]
    out["delete_skipped_by_the_load"] = ch.get("delete_skipped")
    out["established"] = not out["reasons"]
    return out
'''
OLD_HOLD_LEDGER_COMPLETE = r'''
def hold_ledger_complete(records, result, sent_ms, interval_s=1, prefix="h"):
    """The live hold's ledger against its result (the refusal-first order):
    one never-retried PUT intent per tick, key ``prefix`` + the tick, a
    fresh operation, at or after the step was sent, each tick dispatched in
    its slot of the load's fixed schedule (from the first tick, within
    ``accounting.DELTA_MS`` of clock slew, never before the previous
    outcome) and its outcome an ACK or a refusal; the counts equal the
    result's. The load's schedule starts on its own clock, so the slots are
    anchored at the first intent, not at the driver's send."""
    if not isinstance(result, dict) or result.get("error") or not isinstance(result.get("counts"), dict):
        return False
    n = result.get("attempts")
    if type(n) is not int or n < 1 or result["counts"].get("hold-live-limit", 0):
        return False
    def held(r):
        return r.get("stage") == "4" and str(r.get("key") or "").startswith(prefix)

    intents = [r for r in records if r.get("type") == "intent" and held(r)]
    # Operations of every other step: a hold tick never reuses one.
    prior = {r.get("op_id") for r in records if r.get("type") == "intent" and not held(r)}
    if len(intents) != n:
        return False
    outcomes = {}
    for r in records:
        if r.get("type") == "outcome":
            outcomes.setdefault((r.get("op_id"), r.get("attempt")), []).append(r)
    interval, slew = interval_s * 1000, accounting.DELTA_MS
    counts, seen, previous = {"ack": 0, "refused": 0}, set(), None
    intents.sort(key=lambda r: (r.get("wall_ms") if type(r.get("wall_ms")) is int else -1))
    t0 = intents[0].get("wall_ms")
    for tick, intent in enumerate(intents):
        op, t = intent.get("op_id"), intent.get("wall_ms")
        out = outcomes.get((op, 1), [])
        if (intent.get("kind") != "op" or intent.get("op") != "PUT" or intent.get("key") != f"{prefix}{tick:06d}"
                or intent.get("attempt") != 1 or type(op) is not int or op in seen or op in prior
                or type(t) is not int or t < sent_ms or len(out) != 1 or out[0].get("result") not in counts
                or type(out[0].get("wall_ms")) is not int or out[0]["wall_ms"] < t):
            return False
        due = t0 + tick * interval
        if not due - slew <= t < due + interval + slew or (previous is not None and t < previous):
            return False
        previous = out[0]["wall_ms"]
        seen.add(op)
        counts[out[0]["result"]] += 1
    reported = {k: v for k, v in result["counts"].items() if k.startswith("op-PUT-")}
    return set(reported) <= {"op-PUT-ack", "op-PUT-refused"} and \
        all(reported.get(f"op-PUT-{k}", 0) == v for k, v in counts.items())
'''


def _old(src, module, name):
    ns = dict(vars(module))
    exec(src, ns)  # noqa: S102 - the oracle's own text, above
    return ns[name]


CHURN_TL = {"6": {"churn": {"planned_seconds": 600, "rate": 1.0, "start_wall_ms": 1_000_000,
                            "end_wall_ms": 1_600_000, "monotonic_s": 600.0}},
            "churn_planned": {"seconds": 600, "rate": 1.0}}
old_churn_windows = _old(OLD_CHURN_WINDOWS, judge, "churn_windows")
old_hold_ledger_complete = _old(OLD_HOLD_LEDGER_COMPLETE, driver, "hold_ledger_complete")


class Equivalence(unittest.TestCase):
    def setUp(self):
        self.list = mixed_ledger(3000)
        self.recs = ledger.Records.of(self.list)

    def both(self):
        return (("list", self.list), ("Records", self.recs))

    def test_the_records_are_the_list(self):
        self.assertEqual(len(self.recs), len(self.list))
        self.assertEqual(list(self.recs), self.list)
        self.assertEqual(self.recs, self.list)
        self.assertEqual(self.recs[7], self.list[7])
        self.assertEqual(self.recs[-3:], self.list[-3:])
        self.assertEqual(self.recs[100:5000:3], self.list[100:5000:3])
        for t in ("intent", "outcome", "check"):
            self.assertEqual(list(ledger.of_type(self.recs, t)), [r for r in self.list if r.get("type") == t])
        with self.assertRaises(IndexError):
            self.recs[len(self.list)]

    def test_the_lookup_is_the_dict(self):
        for t in ("intent", "outcome"):
            want = {(r["op_id"], r["attempt"]): r for r in self.list if r.get("type") == t}
            got = self.recs.lookup(t)
            for k, v in want.items():
                self.assertEqual(got.get(k), v)
                self.assertIn(k, got)
            for k in ((0, 1), (10 ** 6, 1), (5, 0), ("5", 1), (5, 9), (-1, 1), (2 ** 62, 1)):
                self.assertNotIn(k, got)
            # Keys equal to an int one, as a dict finds them.
            some = next(iter(want))
            self.assertEqual(got.get((float(some[0]), some[1])), want[some])
            self.assertEqual(got.get((some[0], True if some[1] == 1 else float(some[1]))), want[some])

    def test_a_pair_recorded_twice_takes_the_later_record(self):
        recs = [{"type": "outcome", "op_id": 1, "attempt": 1, "result": "refused"},
                {"type": "outcome", "op_id": 1, "attempt": 1, "result": "ack"}]
        self.assertEqual(ledger.Records.of(recs).lookup("outcome").get((1, 1))["result"], "ack")

    def test_an_irregular_pair_is_looked_up_as_a_dict(self):
        recs = [{"type": "outcome", "op_id": 1, "attempt": 9, "result": "ack"},
                {"type": "outcome", "op_id": "x", "attempt": 1, "result": "ack"},
                {"type": "outcome", "op_id": 2, "attempt": 1, "result": "refused"}]
        got = ledger.Records.of(recs).lookup("outcome")
        self.assertEqual((got.get((1, 9))["result"], got.get(("x", 1))["result"], got.get((2, 1))["result"]),
                         ("ack", "ack", "refused"))
        with self.assertRaises(KeyError):
            ledger.Records.of([{"type": "outcome", "op_id": 1}]).lookup("outcome")

    def ledgers(self):
        """The mixed ledger; with pairs recorded twice; with irregular
        records (an op_id of a float, beyond the packed range, an attempt
        beyond 7, a type that is not a string)."""
        dup = list(self.list)
        for k in range(0, len(dup), 97):
            if dup[k]["type"] in ("intent", "outcome"):
                dup.insert(k + 1, dict(dup[k], wall_ms=dup[k]["wall_ms"] + 1,
                                       **({"result": "refused"} if dup[k]["type"] == "outcome" else {})))
        odd = list(self.list)
        i = next(r for r in odd if r["type"] == "intent" and r["op"] == "PUT")
        odd += [dict(i, op_id=float(i["op_id"])), dict(i, op_id=2 ** 60, key="z1"),
                {"type": "outcome", "op_id": 2 ** 60, "attempt": 1, "result": "ack", "wall_ms": i["wall_ms"] + 1},
                dict(i, attempt=9, key="z2"), {"type": ["intent"], "op_id": 3, "attempt": 1},
                {"type": "outcome", "op_id": float(i["op_id"]), "attempt": 1, "result": "unknown",
                 "wall_ms": i["wall_ms"]}]
        return (("mixed", self.list), ("twice", dup), ("irregular", odd))

    def test_the_helpers_give_what_they_gave(self):
        tl = {"6": {"churn": {"planned_seconds": 600, "rate": 1.0, "start_wall_ms": 1_000_000,
                              "end_wall_ms": 1_600_000, "monotonic_s": 600.0}},
              "churn_planned": {"seconds": 600, "rate": 1.0}}
        smoke = mixed_ledger(200, seed=3)
        for lname, base in self.ledgers():
            for name, recs in (("list", base), ("Records", ledger.Records.of(base))):
                with self.subTest(ledger=lname, kind=name):
                    for op in ("PUT", "DELETE", "GET"):
                        for st in (None, "3", "4", "5"):
                            self.assertEqual(ledger.acknowledged(recs, op, st), old_acknowledged(base, op, st))
                    for st in ("3", "4", "5", "6"):
                        for kind in (None, "op", "probe", "retry"):
                            for t0, t1 in ((None, None), (1_010_000, 1_030_000)):
                                self.assertEqual(judge._attempts(recs, st, kind, "PUT", t0, t1),
                                                 old_attempts(base, st, kind, "PUT", t0, t1))
                    for stages in (("4",), ("5",), ("5-tail", "6"), ("9",)):
                        self.assertEqual(cap._deletes(recs, stages), old_deletes(base, stages))
                        self.assertEqual(cap.cohort_ops(recs, stages), old_cohort_ops(base, stages))
                    cohort = old_cohort_ops(base, ("5",))
                    # As a multiset: its one reader (``Bound``) sorts each time apart.
                    got = collections.Counter(accounting.retiring_events([recs, smoke], cohort))
                    self.assertEqual(got, collections.Counter(old_retiring_events([base, smoke], cohort)))
                    self.assertGreater(sum(1 for d, _ in got.elements() if d is None), 0)
                    want = old_churn_windows(base, tl)
                    self.assertEqual(judge.churn_windows(recs, tl), want)
                    self.assertGreater(sum(want["put"]["windows"]), 0)
                    self.assertGreater(sum(want["put_not_acknowledged"]), 0)
                    self.assertEqual(driver.m9(None, recs, None, 0)["attempts"],
                                     sum(1 for r in base if r.get("type") == "intent"))
                    for f in (lambda r: accounting.proven_retired(r),
                              lambda r: accounting.proven_retired(r, {"a000001"}),
                              lambda r: accounting.cohort_retired(r, cohort)):
                        self.assertEqual(f(recs), f(base))

    def test_a_malformed_ledger_raises_as_it_did(self):
        i = {"type": "intent", "op_id": 1, "attempt": 1, "op": "DELETE", "stage": "4", "kind": "op",
             "key": "a1", "wall_ms": 5}
        o = {"type": "outcome", "op_id": 1, "attempt": 1, "result": "ack", "wall_ms": 6}
        g = dict(i, op_id=2, op="GET", stage="7")
        cases = (("an outcome without its result", [i, dict(o, op_id=2, result=None) and
                                                    {k: v for k, v in o.items() if k != "result"}, o],
                  lambda r: judge._attempts(r, "4", "op", "DELETE"), old_attempts),
                 ("a DELETE without its key", [{k: v for k, v in i.items() if k != "key"}, o],
                  lambda r: cap._deletes(r, ("4",)), lambda r: old_deletes(r, ("4",))),
                 ("a DELETE without its time", [{k: v for k, v in i.items() if k != "wall_ms"}, o],
                  lambda r: cap._deletes(r, ("4",)), lambda r: old_deletes(r, ("4",))),
                 ("a GET without its time", [i, o, {k: v for k, v in g.items() if k != "wall_ms"}],
                  lambda r: accounting.retiring_events([r], set()), lambda r: old_retiring_events([r], set())),
                 ("a GET without its attempt", [i, o, {k: v for k, v in g.items() if k != "attempt"}],
                  lambda r: accounting.retiring_events([r], set()), lambda r: old_retiring_events([r], set())),
                 ("a record that is not an object", [i, o, [1]],
                  lambda r: ledger.acknowledged(r, "DELETE"), lambda r: old_acknowledged(r, "DELETE")),
                 ("a record that is not an object, read by type only", [i, o, [1]],
                  lambda r: judge.churn_windows(r, CHURN_TL), lambda r: old_churn_windows(r, CHURN_TL)))
        for why, recs, new, old in cases:
            for kind, x in (("list", recs), ("Records", ledger.Records.of(recs))):
                with self.subTest(why, kind=kind):
                    with self.assertRaises(Exception) as want:
                        old(recs) if old is not old_attempts else old(recs, "4", "op", "DELETE")
                    with self.assertRaises(type(want.exception)):
                        new(x)

    def test_the_hold_gives_what_it_gave(self):
        hold = [{"type": "intent", "op_id": 10_000 + i, "attempt": 1, "op": "PUT", "stage": "4", "kind": "op",
                 "key": f"h{i:06d}", "wall_ms": 2_000_000 + 1000 * i} for i in range(5)]
        outs = [{"type": "outcome", "op_id": 10_000 + i, "attempt": 1, "result": "ack",
                 "wall_ms": 2_000_000 + 1000 * i + 5} for i in range(5)]
        others = [r for r in self.list if not str(r.get("key") or "").startswith("h")]
        recs = others + [r for pair in zip(hold, outs) for r in pair]
        result = {"attempts": 5, "counts": {"op-PUT-ack": 5}}
        self.assertTrue(old_hold_ledger_complete(recs, result, 1_999_000))
        for extra in ([], [dict(outs[2])], [dict(hold[0], key="x", stage="3")], [dict(outs[1], op_id=10_001.0)],
                      [dict(outs[1], attempt=2)], [dict(others[0], op_id=10_003)]):
            want = old_hold_ledger_complete(recs + extra, result, 1_999_000)
            for kind, x in (("list", recs + extra), ("Records", ledger.Records.of(recs + extra))):
                with self.subTest(kind=kind, extra=extra):
                    self.assertEqual(driver.hold_ledger_complete(x, result, 1_999_000), want)


class SavedLedger(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.list = mixed_ledger(2000)
        self.list.append({"type": "check", "op_id": 1, "key": "k \u00e9\u2202 \"q\"", "result": "match",
                          "detail": "\u3042" * 5})
        self.recs = ledger.Records.of(self.list)

    def test_ledger_json_has_the_same_bytes(self):
        a, b = os.path.join(self.tmp.name, "a.json"), os.path.join(self.tmp.name, "b.json")
        common.atomic_write_json(a, self.list)
        common.atomic_write_json(b, self.recs)
        with open(a, "rb") as f, open(b, "rb") as g:
            self.assertEqual(f.read(), g.read())

    def test_ledger_json_read_back_a_piece_at_a_time(self):
        p = os.path.join(self.tmp.name, "l.json")
        common.atomic_write_json(p, self.list)
        raw = open(p, "rb").read()
        for piece, whole in ((1, 0), (3, 0), (17, 0), (4096, 0), (1 << 20, 0), (1 << 20, 1 << 24)):
            h = hashlib.sha256()
            with self.subTest(piece=piece, whole=whole):
                got = ledger.read_json_array(p, h, piece=piece, whole=whole)
                self.assertIsInstance(got, ledger.Records if not whole else list)
                self.assertEqual(list(got), self.list)
                self.assertEqual(h.hexdigest(), hashlib.sha256(raw).hexdigest())
        for text in ("[]", " [ ] ", "[ {\"a\": 1} ]"):
            with open(p, "w") as f:
                f.write(text)
            for whole in (0, 1 << 24):
                self.assertEqual(list(ledger.read_json_array(p, piece=2, whole=whole)), json.loads(text))

    def test_anything_else_is_refused(self):
        p = os.path.join(self.tmp.name, "bad.json")
        for text in ("", "{}", "[1]", "[{\"a\": 1}", "[{\"a\": 1},]", "[{\"a\": 1}] x", "[{\"a\": 1} {\"b\": 2}]",
                     "[{\"a\": 1}, [2]]"):
            with open(p, "w") as f:
                f.write(text)
            for whole in (0, 1 << 24):
                with self.subTest(text=text, whole=whole), self.assertRaises(ValueError):
                    ledger.read_json_array(p, piece=3, whole=whole)
        with open(p, "w") as f:
            f.write("[{\"a\": \"" + "x" * 5000 + "\"}]")
        with self.assertRaisesRegex(ValueError, "limit"):
            ledger.read_json_array(p, piece=100, most=1000, whole=0)

    def test_the_gate_reads_it_with_its_digest(self):
        from r110 import gate
        p = os.path.join(self.tmp.name, "ledger.json")
        common.atomic_write_json(p, self.list)
        run = object.__new__(gate.Run)
        run.dir, run.digests = self.tmp.name, {}
        got = run._load_ledger("ledger.json")
        self.assertEqual(list(got), self.list)
        self.assertEqual(run.digests["ledger.json"], hashlib.sha256(open(p, "rb").read()).hexdigest())

    def test_memory_follows_the_compressed_records(self):
        """The records held: a small part of the list of dicts."""
        recs = mixed_ledger(20_000)
        tracemalloc.start()
        try:
            kept = ledger.Records.of(recs)
            held = tracemalloc.get_traced_memory()[0]
        finally:
            tracemalloc.stop()
        tracemalloc.start()
        try:
            whole = json.loads(json.dumps(recs))
            listed = tracemalloc.get_traced_memory()[0]
        finally:
            tracemalloc.stop()
        self.assertEqual(len(kept), len(whole))
        self.assertLess(held, listed / 8, (held, listed))


class Incremental(td.Base):
    """``SshCluster.ledger_records``: only the bytes written since the last
    read, whole lines only, a piece an ssh call."""

    def cluster(self, data):
        import copy
        cfg = driver.validate(copy.deepcopy(self.cfg))
        calls = []

        def runner(target, command, stdin=None, timeout=120):
            calls.append(command)
            if "ledger.jsonl" not in command:
                return 0, "", ""
            raw = data["text"].encode()
            if command.startswith("head -c "):
                off = int(command.split("head -c ")[1].split()[0])
                return 0, f"{hashlib.sha256(raw[:off]).hexdigest()}  -\n", ""
            skip = int(command.split("skip=")[1].split()[0])
            count = int(command.split("count=")[1].split()[0])
            return 0, data["text"][skip:skip + count], ""
        return remote.SshCluster(cfg, runner=runner), calls

    def test_new_lines_only_and_a_torn_line_read_again(self):
        lines = [ledger._line(r) for r in mixed_ledger(300)]
        data = {"text": "".join(lines[:100]) + lines[100][:7]}
        c, calls = self.cluster(data)
        first = c.ledger_records()
        self.assertEqual(len(first), 100)
        self.assertIn("skip=0 ", calls[-1])
        data["text"] = "".join(lines)
        second = c.ledger_records()
        self.assertEqual(len(first), 100)  # a view: it never grows
        self.assertEqual(list(second), [json.loads(x.split(" ", 1)[1]) for x in lines])
        self.assertIn(f"skip={len(''.join(lines[:100]))} ", calls[-1])

    def test_a_ledger_shrunk_or_rewritten_is_read_again_whole(self):
        lines = [ledger._line(r) for r in mixed_ledger(200)]
        data = {"text": "".join(lines)}
        c, calls = self.cluster(data)
        self.assertEqual(len(c.ledger_records()), len(lines))
        data["text"] = "".join(lines[:25])
        self.assertEqual(len(c.ledger_records()), 25)
        self.assertIn("skip=0 ", calls[-1])
        changed = [ledger._line(dict(json.loads(lines[3].split(" ", 1)[1]), wall_ms=1))] + lines[1:25]
        data["text"] = "".join(changed) + "".join(lines[25:])
        got = c.ledger_records()
        self.assertEqual(len(got), len(lines))
        self.assertEqual(got[0]["wall_ms"], 1)
        self.assertIn("skip=0 ", calls[-1])
        before = len(calls)
        self.assertEqual(len(c.ledger_records()), len(lines))
        self.assertEqual(len(calls) - before, 2)  # the check and one piece from where it was

    def test_in_pieces(self):
        lines = [ledger._line(r) for r in mixed_ledger(300)]
        c, calls = self.cluster({"text": "".join(lines)})
        old = remote.LEDGER_PIECE
        remote.LEDGER_PIECE = 4000
        try:
            got = c.ledger_records()
        finally:
            remote.LEDGER_PIECE = old
        self.assertEqual(len(got), len(lines))
        self.assertGreater(len([x for x in calls if "ledger.jsonl" in x]), 5)

    def test_a_corrupt_line_raises_and_the_next_read_starts_again(self):
        lines = [ledger._line(r) for r in mixed_ledger(50)]
        data = {"text": "".join(lines[:20]) + "deadbeef {}\n" + "".join(lines[20:])}
        c, calls = self.cluster(data)
        with self.assertRaises(ledger.LedgerFailure):
            c.ledger_records()
        data["text"] = "".join(lines)
        self.assertEqual(len(c.ledger_records()), len(lines))
        self.assertIn("skip=0 ", calls[-1])


if __name__ == "__main__":
    unittest.main()
