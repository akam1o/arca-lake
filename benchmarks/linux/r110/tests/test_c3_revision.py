"""The revision of §7's slots (r110-next-plan.md §15 "2026-12-07, after
CAP1: corrected rules, CAP2 (slot 4) and S1 (slot 5)"): CAP2 in slot 4
after a CAP1 not Complete, S1 in slot 5 only after a Complete CAP2 with the
gate after M and CAP2 met, five slots at most in the same campaign, and
every other use of the added slot refused. Local tests only, never a host
measurement."""

import copy
import json
import os
import shutil
import unittest
from unittest import mock

from r110 import campaign as c3, driver, gate, judge
from r110.tests import test_c3 as t3

ZERO = t3.ZERO


class Revision(unittest.TestCase):
    setUp, tearDown, cfg, head, slot, approval, claim, record, finish, gate_extra, cap2_done, refused = (
        t3.Ledger.setUp, t3.Ledger.tearDown, t3.Ledger.cfg, t3.Ledger.head, t3.Ledger.slot, t3.Ledger.approval,
        t3.Ledger.claim, t3.Ledger.record, t3.Ledger.finish, t3.Ledger.gate_extra, t3.Ledger.cap2_done,
        t3.Ledger.refused)

    def test_the_revision_is_named_exactly(self):
        self.assertEqual(c3.REVISION, {"record": "2026-12-07, after CAP1: corrected rules, CAP2 (slot 4) and S1 "
                                                 "(slot 5)", "max_runs": 5, "slots": {"cap2": 4, "s1": 5}})
        self.assertEqual(c3.MAX_RUNS, 4)  # the earlier rule's, unchanged
        # CAP2's configuration names it; no other run's may.
        cfg = self.cfg("cap2")
        for bad in (None, dict(c3.REVISION, max_runs=6), dict(c3.REVISION, slots={"cap2": 4, "s1": 4}),
                    dict(c3.REVISION, record="another record")):
            x = copy.deepcopy(cfg)
            if bad is None:
                x.pop("campaign_revision")
            else:
                x["campaign_revision"] = bad
            with self.subTest(bad=bad), self.assertRaisesRegex(driver.ConfigError, "campaign_revision"):
                driver.validate(x)
        x = copy.deepcopy(self.cfg("m2"))
        x["campaign_revision"] = copy.deepcopy(c3.REVISION)
        with self.assertRaisesRegex(driver.ConfigError, "CAP2's and S1's only"):
            driver.validate(x)

    def test_an_approval_of_the_earlier_rule_never_takes_slot_5(self):
        self.cap2_done(c3.COMPLETE)
        s1 = self.cfg("s1")
        a = self.approval(s1, **self.gate_extra(s1))
        old = {k: v for k, v in a.items() if k != "campaign_revision"}
        with self.assertRaisesRegex(c3.Refused, r"campaign_slot: the slot \(1 to 4\)"):
            c3.check_approval(old, s1, self.tools)
        with self.assertRaisesRegex(c3.Refused, "the campaign's 4 runs are used"):
            c3.check_slot(c3.read(self.path)[0], s1["run_id"], "run", revised=False)
        # The configuration without it, the approval with it: refused.
        bare = {k: v for k, v in s1.items() if k != "campaign_revision"}
        with self.assertRaisesRegex(c3.Refused, "in the approval and the configuration alike"):
            c3.check_approval(a, bare, self.tools)
        self.assertEqual(self.claim(s1)["slot"], 5)

    def test_slot_5_is_s1s_only(self):
        cap2 = self.cap2_done(c3.INCOMPLETE)
        # Never a CAP2 retry, under any name or time; never another kind.
        self.refused(self.cfg("cap2", day=2), text="took its slot")
        self.refused(cap2, text="never repeated")
        self.refused(self.cfg("s1"), text="a Complete CAP2")
        for lb in ("m1", "m2", "cap1"):
            self.refused(self.cfg(lb, day=2), text="took its slot")
        for lb in ("s2", "s3"):
            self.refused(self.cfg(lb), text="runs are used|no s")
        self.assertIsNone(c3.label("r110-c3-cap3-20270101T000000Z"))
        # CAP2's approval naming slot 5: refused.
        with self.assertRaisesRegex(c3.Refused, "takes slot 4"):
            c3.check_approval(self.approval(cap2, kind="cap", judged=False, campaign_slot=5), cap2, self.tools)
        # The ledger still holds four runs: slot 5 unused, never returned.
        self.assertEqual(len(c3.runs(c3.read(self.path)[0])), 4)

    def test_cap2_only_in_slot_4_after_a_cap1_not_complete(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.INCOMPLETE)
        self.refused(self.cfg("cap2"), text="CAP2 needs a Complete M")
        m2 = self.cfg("m2")
        self.claim(m2)
        self.finish(m2, c3.COMPLETE)
        self.refused(self.cfg("cap2"), text="not Complete")  # no CAP1 yet
        cap1 = self.cfg("cap1")
        self.claim(cap1)
        self.refused(self.cfg("cap2"), text="not Complete")  # CAP1's verdict not recorded
        self.finish(cap1, c3.INCOMPLETE)
        # Kind cap, judged false, as CAP1's.
        cap2 = self.cfg("cap2")
        for extra in ({"kind": None, "judged": None}, {"judged": True}, {"kind": "s"}):
            a = self.approval(cap2, **{"kind": "cap", "judged": False, **extra})
            with self.subTest(extra=extra), self.assertRaisesRegex(c3.Refused, "judged: false"):
                c3.check_approval(a, cap2, self.tools)
        # Without the revision: refused (CAP2 exists only under it).
        with self.assertRaisesRegex(c3.Refused, "only under the revision"):
            c3.check_slot(c3.read(self.path)[0], cap2["run_id"], "run", revised=False)
        e = self.claim(cap2)
        self.assertEqual((e["slot"], e["label"]), (4, "cap2"))
        self.assertEqual(c3.kind(cap2["run_id"]), c3.CAP)

    def test_cap1s_result_is_never_cap2s(self):
        self.cap2_done(c3.COMPLETE)
        entries = c3.read(self.path)[0]
        by = {r["label"]: k for k, r in c3.runs(entries).items()}
        cap1_sha = [e for e in entries if e["event"] == "verdict" and e["run_id"] == by["cap1"]][-1]["result_sha256"]
        s1 = self.cfg("s1")
        self.refused(s1, text="not CAP2's result", **dict(self.gate_extra(s1), cap_result_sha256=cap1_sha))
        self.refused(s1, text="cap_run_id is not", **self.gate_extra(s1, cap_run_id=by["cap1"],
                                                                     cap_result_sha256=cap1_sha))
        self.refused(s1, text="cap_result_sha256 is not", **self.gate_extra(s1, cap_result_sha256=cap1_sha))

    def test_the_documentation_only_s1_configuration_is_never_claimed(self):
        self.cap2_done(c3.COMPLETE)
        s1 = self.cfg("s1")
        doc = dict(s1, run_id="r110-c3-s1-20261204T230131Z")
        with self.assertRaisesRegex(c3.Refused, "documentation only"):
            c3.check_slot(c3.read(self.path)[0], doc["run_id"], "run", revised=True)
        a = self.approval(s1, **dict(self.gate_extra(s1), config_sha256="0850d887d8a744b5d02b70e419e73fa175121b30"
                                                                         "84946782a2648127e353c0d8"))
        with self.assertRaisesRegex(c3.Refused, "documentation-only"):
            c3.claim(s1, "run", a, self.tools, ZERO, "t", self.root)
        # Without the revision (as it was written): refused too.
        bare = {k: v for k, v in s1.items() if k != "campaign_revision"}
        with self.assertRaisesRegex(c3.Refused, "the campaign's 4 runs are used"):
            c3.check_slot(c3.read(self.path)[0], s1["run_id"], "run", revised=c3.revision({}, bare))

    def test_mismatched_combinations_are_refused(self):
        cap2 = self.cap2_done(c3.COMPLETE)
        s1 = self.cfg("s1")
        good = self.approval(s1, **self.gate_extra(s1))
        cases = [
            (dict(good, campaign_run="cap2"), "not for run s1"),
            (dict(good, tools_sha256="e" * 64), "tools_sha256"),
            (dict(good, binary=dict(good["binary"], sha256="e" * 64)), "binary"),
            (dict(good, plan_commit="nope"), "plan_commit"),
            (dict(good, campaign_revision=dict(c3.REVISION, record="x")), "campaign_revision"),
            (dict(good, campaign_slot=4), "takes slot 5"),
            (dict(good, kind="cap", judged=False), "never an M's or an S's"),
        ]
        for a, want in cases:
            with self.subTest(want=want), self.assertRaisesRegex(c3.Refused, want):
                c3.check_approval(a, s1, self.tools)
        # CAP2's approval used for S1's configuration: refused.
        with self.assertRaises(c3.Refused):
            c3.check_approval(self.approval(cap2, kind="cap", judged=False), s1, self.tools)
        # S1's run ID differing from the gate's record: refused.
        self.refused(s1, text="s1_run_id is not", **self.gate_extra(s1, s1_run_id="r110-c3-s1-20270109T000000Z"))
        c3.check_approval(good, s1, self.tools)

    def test_old_superseded_and_stale_ledgers_and_duplicate_claims(self):
        m1 = self.cfg("m1")
        self.claim(m1)
        self.finish(m1, c3.INCOMPLETE)
        m2 = self.cfg("m2")
        self.claim(m2)
        self.finish(m2, c3.COMPLETE)
        cap1 = self.cfg("cap1")
        self.claim(cap1)
        # A snapshot of the ledger before CAP1's verdict (seq 7 on the
        # laptop held only M1 and M2): CAP2 is refused on it.
        self.refused(self.cfg("cap2"), text="not Complete")
        stale = self.approval(self.cfg("cap2"), kind="cap", judged=False)
        self.finish(cap1, c3.INCOMPLETE)
        cap2 = self.cfg("cap2")
        # An approval anchored before CAP1's verdict line: refused.
        with self.assertRaisesRegex(c3.Refused, "not the approval's anchor"):
            c3.claim(cap2, "run", stale, self.tools, ZERO, "t", self.root)
        # The superseded copy (renamed as on the laptop): no ledger there.
        sup = self.path + ".superseded-seq7"
        shutil.copy(self.path, sup)
        shutil.copytree(c3.heads_dir(self.path), c3.heads_dir(self.path) + ".superseded-seq7")
        moved = dict(cap2, attempt_ledger=os.path.join(os.path.dirname(self.path), "copy", "attempts.jsonl"))
        os.makedirs(os.path.dirname(moved["attempt_ledger"]))
        os.rename(sup, moved["attempt_ledger"] + ".superseded-seq7")
        with self.assertRaisesRegex(c3.Refused, "no attempt ledger"):
            c3.claim(moved, "run", self.approval(cap2, kind="cap", judged=False), self.tools, ZERO, "t", self.root)
        # Duplicate claims: the same run, another run ID of it.
        self.assertEqual(self.claim(cap2)["slot"], 4)
        self.refused(cap2, text="never repeated")
        self.refused(self.cfg("cap2", day=2), text="took its slot")

    def test_an_edited_gate_record_never_starts_s1(self):
        self.cap2_done(c3.COMPLETE)
        s1 = self.cfg("s1")
        extra = self.gate_extra(s1)
        a = self.approval(s1, **extra)
        rec = json.loads(open(extra["gate_record"]).read())
        computed = copy.deepcopy(rec)
        for r in computed["rows"]:
            if r["n"] == "8":
                r["result"] = gate.FAIL
        computed["verdict"] = gate.NOT_MET
        # The saved record shows MET (its display edited); the gate computed
        # again from the ledger's evidence does not: refused.
        with mock.patch.object(gate, "evaluate_cfg", lambda *x, **k: computed), \
                self.assertRaisesRegex(c3.Refused, "computed again"):
            c3.claim(s1, "run", a, self.tools, ZERO, "t", self.root)
        # The mapping the record names changed: refused before computing.
        with open(rec["capacity_identity"]["path"], "a") as f:
            f.write(" ")
        with mock.patch.object(gate, "evaluate_cfg", lambda *x, **k: rec), \
                self.assertRaisesRegex(c3.Refused, "capacity identity mapping differs"):
            c3.claim(s1, "run", a, self.tools, ZERO, "t", self.root)
        # A record naming no mapping: refused.
        self.refused(s1, text="no capacity identity mapping", **self.gate_extra(s1, capacity_identity=None))

    def test_the_mapping_swapped_after_its_check_is_never_used(self):
        self.cap2_done(c3.COMPLETE)
        s1 = self.cfg("s1")
        extra = self.gate_extra(s1)
        a = self.approval(s1, **extra)
        rec = json.loads(open(extra["gate_record"]).read())
        seen = {}

        def swap_then_evaluate(m_dir, cap_dir, cfg, sha, path, raw=None, cap_run_id=None):
            seen["cap"] = cap_run_id
            # Another mapping put at the path after the claim hashed it.
            with open(path, "w") as f:
                json.dump({"kind": gate.IDENTITY_KIND, "record": "swapped", "runs": {}}, f)
            seen["sha"] = gate.load_identity(path, raw)[1]
            return rec
        with mock.patch.object(gate, "evaluate_cfg", swap_then_evaluate):
            c3.claim(s1, "run", a, self.tools, ZERO, "t", self.root)
        self.assertEqual(seen["sha"], rec["capacity_identity"]["sha256"])
        self.assertEqual(seen["cap"], rec["cap_run_id"])

    def test_pin_changes_come_from_the_ledgers_history(self):
        t = {n: f"{n}" * 64 for n in "1234"}
        m1 = self.cfg("m1")
        self.claim(m1, tools=t["1"])
        self.finish(m1, c3.INCOMPLETE)
        pins = lambda *xs: [{"item": "tools", "from": t[x], "record": f"§15 tools {x}"} for x in xs]  # noqa: E731
        m2 = self.cfg("m2")
        self.claim(m2, tools=t["2"], pin_changes=pins("1"))
        self.finish(m2, c3.COMPLETE)
        cap1 = self.cfg("cap1")
        self.claim(cap1, tools=t["3"], pin_changes=pins("1", "2"))
        self.finish(cap1, c3.INCOMPLETE)
        cap2 = self.cfg("cap2")
        rs = c3.runs(c3.read(self.path)[0])
        need = c3.required_pin_changes(rs, cap2["binary"].get("archive_sha256"), t["4"],
                                       c3.binary_pin(cap2["binary"]))
        self.assertEqual(sorted((x["item"], x["from"], tuple(x["runs"])) for x in need),
                         sorted(("tools", t[n], (rid,)) for n, rid in zip("123", rs)))
        # Each one missing is refused; all three are accepted.
        for drop in "123":
            with self.subTest(drop=drop):
                self.refused(cap2, tools=t["4"], text="another tools",
                             pin_changes=pins(*[x for x in "123" if x != drop]))
        # The same tools as an earlier run: that run needs no entry.
        self.assertEqual([x["from"] for x in c3.required_pin_changes(rs, None, t["3"], c3.binary_pin(
            cap2["binary"])) if x["item"] == "tools"], [t["1"], t["2"]])
        self.assertEqual(self.claim(cap2, tools=t["4"], pin_changes=pins("1", "2", "3"))["slot"], 4)

    def test_the_whole_revised_order(self):
        self.cap2_done(c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1, "preflight")["slot"], 5)
        self.assertEqual(self.claim(s1, "run")["slot"], 5)
        self.finish(s1, judge.FAILED)
        rs = c3.runs(c3.read(self.path)[0])
        self.assertEqual([(r["label"], r["slot"]) for r in rs.values()],
                         [("m1", 1), ("m2", 2), ("cap1", 3), ("cap2", 4), ("s1", 5)])
        for lb in ("s2", "s3", "m2", "cap2"):
            self.refused(self.cfg(lb, day=3), text="runs are used|took its slot|no s")


if __name__ == "__main__":
    unittest.main()
