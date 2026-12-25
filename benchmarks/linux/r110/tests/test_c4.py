"""The fourth campaign, r110-c4 (r110-next-plan.md §15 "2026-12-10, a new
campaign r110-c4: CAP up to twice and S1, M2's values inherited"): its run
IDs, its own ledger, configurations and approvals, refused across
campaigns; r110-c3's M2 inherited only as pinned and verified at every
claim; CAP1 first, CAP2 only after a CAP1 not Complete, S1 only after a
Complete CAP with the gate after M2 and that CAP met, three slots at most.
Local tests only, never a host measurement: M2's evidence and r110-c3's
ledger here are fixtures."""

import contextlib
import copy
import hashlib
import io
import json
import os
import shutil
import tempfile
import unittest
from unittest import mock

from r110 import campaign as c3, candidate, common, driver, evidence, gate, judge
from r110.tests import test_c3 as t3
from r110.tests import test_driver as td
from r110.tests import test_gate as tg

M2 = c3.INHERITED_M["run_id"]
R_B = 105_876
NOW = "2027-01-01T00:00:00+00:00"


def c4_id(lb, day=1):
    return f"r110-c4-{lb}-2027010{day}T000000Z"


def _sha(p):
    with open(p, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def _append(path, rec):
    entries, shas = c3.read(path)
    c3._append(path, entries, shas, rec)


def inherited(tmp):
    """r110-c3's ledger (final at its last line) and M2's evidence, as
    fixtures: ``(pin, c3 ledger, M2's evidence directory)``; ``pin`` is
    ``INHERITED_M`` with these fixtures' digests and head."""
    top = os.path.join(tmp, "r110-c3")
    ev = os.path.join(top, "evidence", M2)
    os.makedirs(os.path.join(ev, "private"))
    for n in c3.INHERITED_FILES:
        common.atomic_write_json(os.path.join(ev, n), {"file": n})
    common.atomic_write_json(os.path.join(ev, "result.json"), {"outcome": c3.COMPLETE, "kind": "m"})
    common.atomic_write_json(os.path.join(top, "evidence", f"{M2}.preflight.json"), {"run_id": M2})
    ledger = os.path.join(top, "attempts.jsonl")
    c3.init(ledger, NOW)
    for cmd in ("preflight", "run"):
        _append(ledger, {"event": "contact", "run_id": M2, "label": "m2", "command": cmd, "evidence_dir": ev})
    _append(ledger, {"event": "verdict", "run_id": M2, "outcome": c3.COMPLETE,
                     "result_sha256": _sha(os.path.join(ev, "result.json"))})
    digests = {n: _sha(p) for n, p in c3.inherited_files(ev, M2).items()}
    pin = dict(c3.INHERITED_M, result_sha256=_sha(os.path.join(ev, "result.json")),
               manifest_sha256=c3.inherited_digest(digests), c3_ledger_head=c3.anchor(c3.read(ledger)[1]))
    return pin, ledger, ev


class Pin(unittest.TestCase):
    def test_the_pin_is_r110_c3s_m2(self):
        self.assertEqual(c3.INHERITED_M, {
            "run_id": "r110-c3-m2-20261202T201102Z",
            "result_sha256": "354074d640ed5ca54b4d3a452282f109fb7d4d4c22e6c4e3ce8f06d8a600bdb8",
            "manifest_sha256": "5472357f8e349e6741879ada062ba5273a90465cfba9c15a57293d4cb45e9186",
            "r_b": 105_876,
            "c3_ledger_head": {"seq": 13, "sha256": "4b08b50175c7a82c75060824f2ca9eeb9c7b4dbbfaa0eb8fc1caddefb55c1dcf"}})
        self.assertEqual(c3.s_values(c3.INHERITED_M["r_b"]), {"l0": 63_525, "d1": 15_881, "stage4_max_new": 63_525,
                                                              "l1": 31_762, "max_live": 127_050})
        self.assertEqual(c3.C4_RECORD, "2026-12-10, a new campaign r110-c4: CAP up to twice and S1, M2's values "
                                       "inherited")
        self.assertEqual((c3.CAMPAIGN4, c3.C4_MAX_RUNS), ("r110-c4", 3))

    def test_run_ids(self):
        for lb in ("cap1", "cap2", "s1"):
            self.assertEqual((c3.label(c4_id(lb)), c3.campaign_of(c4_id(lb))), (lb, c3.CAMPAIGN4))
            self.assertEqual(c3.kind(c4_id(lb)), c3.CAP if lb.startswith("cap") else "s")
        for lb in ("m1", "m2", "s2", "s3", "cap3", "cap0"):
            self.assertIsNone(c3.label(c4_id(lb)))
        self.assertEqual(c3.campaign_of("r110-c3-cap1-20270101T000000Z"), c3.CAMPAIGN)
        self.assertIsNone(c3.label("r110-c4-cap1-20271301T000000Z"))
        # The same limits as r110-c3's S (unchanged).
        self.assertEqual(c3.ceilings_name(c4_id("s1")), "r110-c3-s")
        self.assertIn(c3.CAMPAIGN4, judge.AMENDED[1:])


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.pin, self.c3_ledger, self.m_dir = inherited(self.tmp.name)
        p = mock.patch.dict(c3.INHERITED_M, self.pin)
        p.start()
        self.addCleanup(p.stop)
        top = os.path.join(self.tmp.name, "r110-c4")
        self.root = os.path.join(top, "evidence")
        os.makedirs(self.root)
        self.path = os.path.join(top, "attempts.jsonl")
        c3.init(self.path, NOW, c3.CAMPAIGN4)
        self.tools = evidence.tools_sha256()["tree"]

    def raw(self, lb, day=1):
        cfg = t3.s_cfg(c4_id(lb, day), r_b=R_B)
        cfg.update(campaign=c3.CAMPAIGN4, attempt_ledger=self.path, evidence_root=self.root,
                   inherited_m={**{k: v for k, v in self.pin.items() if k != "r_b"}, "evidence_dir": self.m_dir,
                                "c3_ledger": self.c3_ledger})
        return cfg

    def cfg(self, lb, day=1):
        return driver.validate(self.raw(lb, day))

    def head(self):
        return c3.anchor(c3.read(self.path, campaign=c3.CAMPAIGN4)[1])

    def entries(self):
        return c3.read(self.path, campaign=c3.CAMPAIGN4)[0]

    def slot(self, cfg):
        rs = c3.runs(self.entries())
        return rs[cfg["run_id"]]["slot"] if cfg["run_id"] in rs else len(rs) + 1

    def approval(self, cfg, **extra):
        a = {"campaign": c3.CAMPAIGN4, "campaign_record": c3.C4_RECORD, "campaign_run": c3.label(cfg["run_id"]),
             **t3.binary_approval(cfg), "tools_sha256": self.tools, "plan_commit": t3.PLAN_COMMIT,
             "shard_bytes_per_object": 1536, "ledger_anchor": self.head(), "campaign_slot": self.slot(cfg)}
        if c3.kind(cfg["run_id"]) == c3.CAP:
            a.update(kind=c3.CAP, judged=False)
        a.update(extra)
        return {k: v for k, v in a.items() if v is not None}

    def complete_cap(self):
        entries = self.entries()
        by = {r["label"]: k for k, r in c3.runs(entries).items()}
        return next((by[x] for x in ("cap1", "cap2") if x in by and c3.verdict(entries, by[x]) == c3.COMPLETE), None)

    def gate_extra(self, cfg, **change):
        """S1's approval fields: a record of the gate after M2 and the CAP,
        met, naming the pinned M2 and the ledger's Complete CAP."""
        entries = self.entries()
        last = {e["run_id"]: e for e in entries if e["event"] == "verdict"}
        cap = self.complete_cap()
        ident = os.path.join(self.tmp.name, "capacity-identity.json")
        with open(ident, "w") as f:
            json.dump({"kind": gate.IDENTITY_KIND, "record": "r", "runs": {}}, f)
        rec = {"rows": [{"n": n, "result": "PASS"} for n in [str(i) for i in range(1, 16)] + ["B1", "B2", "B3", "CAP"]],
               "verdict": "MET", "s1_run_id": cfg["run_id"], "s1_config_sha256": "c" * 64, "cap_run_id": cap,
               "cap_result_sha256": last.get(cap, {}).get("result_sha256"), "m_run_id": self.pin["run_id"],
               "m_result_sha256": self.pin["result_sha256"], "m_manifest_sha256": self.pin["manifest_sha256"],
               "c3_ledger_head": self.pin["c3_ledger_head"],
               "capacity_identity": {"path": ident, "sha256": _sha(ident)}}
        rec.update(change)
        raw = json.dumps(rec).encode()
        p = os.path.join(self.tmp.name, f"gate-{hashlib.sha256(raw).hexdigest()}.json")
        with open(p, "wb") as f:
            f.write(raw)
        return {"cap_result_sha256": last.get(cap, {}).get("result_sha256") or t3.ZERO, "gate_record": p,
                "gate_record_sha256": hashlib.sha256(raw).hexdigest(), "config_sha256": "c" * 64}

    def claim(self, cfg, command="run", **extra):
        if c3.label(cfg["run_id"]) == "s1" and "gate_record" not in extra:
            extra = dict(self.gate_extra(cfg), **extra)
        a = self.approval(cfg, **extra)
        c3.check_approval(a, cfg, self.tools)
        rec = None
        try:
            with open(a.get("gate_record") or "", "rb") as f:
                rec = json.loads(f.read())
        except (OSError, ValueError):
            pass
        seen = []

        def again(*x, **k):
            seen.append(x[:2] + (k.get("cap_run_id"),))
            return dict(rec, **getattr(self, "again_change", {})) if isinstance(rec, dict) else {}
        with mock.patch.object(gate, "evaluate_cfg", again):
            out = c3.claim(cfg, command, a, self.tools, t3.ZERO, NOW, self.root)
        self.recomputed = seen
        return out

    def finish(self, cfg, outcome):
        d = os.path.join(self.root, cfg["run_id"])
        os.makedirs(d, exist_ok=True)
        common.atomic_write_json(os.path.join(d, "result.json"), {"outcome": outcome})
        c3.record_verdict(cfg, outcome, os.path.join(d, "result.json"))

    def refused(self, cfg, command="run", text=None, **kw):
        with self.assertRaisesRegex(c3.Refused, text or ""):
            self.claim(cfg, command, **kw)

    def done(self, lb, outcome, day=1):
        cfg = self.cfg(lb, day)
        self.claim(cfg)
        if outcome is not None:
            self.finish(cfg, outcome)
        return cfg


class Configuration(Base):
    def bad(self, change, text):
        cfg = self.raw("cap1")
        change(cfg)
        with self.assertRaisesRegex(driver.ConfigError, text):
            driver.validate(cfg)

    def test_a_c4_configuration_validates(self):
        cfg = self.cfg("cap1")
        self.assertEqual((cfg["campaign"], cfg["settings"]["r_b"], cfg["settings"]["l0"]), (c3.CAMPAIGN4, R_B, 63_525))
        self.assertEqual(driver.limit_ceilings(cfg), driver.limit_ceilings(t3.s_cfg()))

    def test_another_campaigns_name_is_refused(self):
        self.bad(lambda c: c.update(campaign=c3.CAMPAIGN), "campaign: 'r110-c4'")
        x = t3.s_cfg()
        x["campaign"] = c3.CAMPAIGN4
        with self.assertRaisesRegex(driver.ConfigError, "campaign: 'r110-c3'"):
            driver.validate(x)
        # r110-c3's revision and r110-c4's inherited M: never the other's.
        self.bad(lambda c: c.update(campaign_revision=copy.deepcopy(c3.REVISION)), "campaign_revision")
        x = t3.s_cfg()
        x["inherited_m"] = self.raw("s1")["inherited_m"]
        with self.assertRaisesRegex(driver.ConfigError, "inherited_m: r110-c4's only"):
            driver.validate(x)

    def test_the_inherited_m_exactly_as_pinned(self):
        self.bad(lambda c: c.pop("inherited_m"), "inherited_m")
        for k in ("run_id", "result_sha256", "manifest_sha256", "c3_ledger_head"):
            with self.subTest(k=k):
                self.bad(lambda c: c["inherited_m"].update({k: "e" * 64}), f"inherited_m.{k}")
                self.bad(lambda c: c["inherited_m"].pop(k), "inherited_m")
        self.bad(lambda c: c["inherited_m"].update(r_b=R_B), "inherited_m")
        self.bad(lambda c: c["inherited_m"].update(c3_ledger="attempts.jsonl"), "inherited_m.c3_ledger")
        self.bad(lambda c: c["inherited_m"].update(evidence_dir=self.m_dir + "/"), "inherited_m.evidence_dir")
        self.bad(lambda c: c["inherited_m"].update(evidence_dir=os.path.join(self.tmp.name, "other")),
                 "inherited_m.evidence_dir")

    def test_r_b_is_m2s(self):
        def change(c):
            c["settings"].update(r_b=106_000, **{k: v for k, v in c3.s_values(106_000).items() if k != "max_live"})
        self.bad(change, "settings.r_b: 105876")

    def test_the_campaigns_paths_apart_from_r110_c3s(self):
        top = os.path.dirname(self.c3_ledger)
        self.bad(lambda c: c.update(attempt_ledger=self.c3_ledger), "attempt_ledger: apart")
        self.bad(lambda c: c.update(attempt_ledger=os.path.join(top, "c4", "attempts.jsonl")), "attempt_ledger: apart")
        self.bad(lambda c: c.update(evidence_root=os.path.join(top, "evidence")), "evidence_root: apart")
        self.bad(lambda c: c.update(evidence_root=os.path.dirname(top)), "evidence_root: apart")
        self.bad(lambda c: c.update(local_dir=os.path.join(top, "op")), "local_dir: apart")


class Ledger(Base):
    def test_its_own_ledger(self):
        first = self.entries()[0]
        self.assertEqual((first["event"], first["campaign"]), ("init", c3.CAMPAIGN4))
        # r110-c3's ledger is never r110-c4's, nor the reverse.
        with self.assertRaisesRegex(c3.Refused, "not the r110-c3 campaign's init"):
            c3.read(self.path)
        with self.assertRaisesRegex(c3.Refused, "not the r110-c4 campaign's init"):
            c3.read(self.c3_ledger, campaign=c3.CAMPAIGN4)
        # An r110-c4 run on r110-c3's ledger: refused.
        cfg = self.raw("cap1")
        cfg["attempt_ledger"] = self.c3_ledger
        with self.assertRaisesRegex(c3.Refused, "r110-c4 campaign's init"):
            c3.claim(cfg, "run", self.approval(self.cfg("cap1")), self.tools, t3.ZERO, NOW, self.root)

    def test_an_r110_c3_configuration_never_claims_an_r110_c4_slot(self):
        x = t3.s_cfg("r110-c3-cap1-20270101T000000Z")
        x.update(attempt_ledger=self.path, evidence_root=self.root)
        x = driver.validate(x)
        a = dict(self.approval(x), campaign=c3.CAMPAIGN)
        a.pop("campaign_record")
        c3.check_approval(a, x, self.tools)
        with self.assertRaisesRegex(c3.Refused, "not the r110-c3 campaign's init"):
            c3.claim(x, "run", a, self.tools, t3.ZERO, NOW, self.root)
        self.assertEqual(len(self.entries()), 1)

    def test_a_line_of_another_campaign_refuses_the_ledger(self):
        _append_c4 = lambda rec: c3._append(self.path, *c3.read(self.path, campaign=c3.CAMPAIGN4), rec)  # noqa: E731
        _append_c4({"event": "contact", "run_id": "r110-c3-cap1-20270101T000000Z", "command": "run"})
        with self.assertRaisesRegex(c3.Refused, "line 2 is not an event of this campaign"):
            self.entries()

    def test_r110_c3s_evidence_in_the_c4_root_refuses(self):
        os.makedirs(os.path.join(self.root, "r110-c3-cap2-20270101T000000Z"))
        self.refused(self.cfg("cap1"), text="not in the attempt ledger")


class Approval(Base):
    def test_the_fields(self):
        cfg = self.cfg("cap1")
        good = self.approval(cfg)
        c3.check_approval(good, cfg, self.tools)
        cases = [
            (dict(good, campaign=c3.CAMPAIGN), "not for run cap1 of the r110-c4"),
            ({k: v for k, v in good.items() if k != "campaign_record"}, "campaign_record"),
            (dict(good, campaign_record=c3.REVISION_RECORD), "campaign_record"),
            (dict(good, campaign_revision=copy.deepcopy(c3.REVISION)), "campaign_revision"),
            (dict(good, campaign_slot=4), r"campaign_slot: the slot \(1 to 3\)"),
            (dict(good, campaign_slot=0), "campaign_slot"),
            (dict(good, judged=True), "judged: false"),
        ]
        for a, text in cases:
            with self.subTest(text=text), self.assertRaisesRegex(c3.Refused, text):
                c3.check_approval(a, cfg, self.tools)

    def test_an_r110_c3_approval_never_approves_r110_c4_and_the_reverse(self):
        cfg = self.cfg("cap2")
        # r110-c3's CAP2 approval (its campaign and revision, no record).
        a = dict(self.approval(cfg, campaign_record=None), campaign=c3.CAMPAIGN,
                 campaign_revision=copy.deepcopy(c3.REVISION), campaign_slot=4)
        with self.assertRaisesRegex(c3.Refused, "not for run cap2 of the r110-c4"):
            c3.check_approval(a, cfg, self.tools)
        x = driver.validate(dict(t3.s_cfg("r110-c3-s1-20270101T000000Z"),
                                 campaign_revision=copy.deepcopy(c3.REVISION)))
        b = dict(self.approval(cfg), campaign_run="s1")
        with self.assertRaisesRegex(c3.Refused, "not for run s1 of the r110-c3"):
            c3.check_approval(b, x, self.tools)
        b["campaign"] = c3.CAMPAIGN
        with self.assertRaisesRegex(c3.Refused, "campaign_record: r110-c4's to r110-c7's and r110-l's approvals only"):
            c3.check_approval(b, x, self.tools)

    def test_the_approvals_slot_is_the_ledgers(self):
        self.done("cap1", c3.INCOMPLETE)
        cap2 = self.cfg("cap2")
        with self.assertRaisesRegex(c3.Refused, "the run takes slot 2"):
            self.claim(cap2, campaign_slot=3)
        self.assertEqual(self.claim(cap2)["slot"], 2)


class Slots(Base):
    def test_cap1_complete_then_s1_in_slot_2_and_nothing_more(self):
        self.refused(self.cfg("cap2"), text="CAP2 only after a CAP1 recorded as not Complete")
        self.refused(self.cfg("s1"), text="S1 only after a Complete CAP")
        cap1 = self.cfg("cap1")
        self.assertEqual(self.claim(cap1, "preflight")["slot"], 1)
        self.refused(self.cfg("s1"), text="S1 only after a Complete CAP")
        self.refused(self.cfg("cap2"), text="not Complete")  # CAP1's verdict not recorded
        self.assertEqual(self.claim(cap1)["slot"], 1)
        self.finish(cap1, c3.COMPLETE)
        # No CAP after a Complete CAP.
        self.refused(self.cfg("cap2"), text="no CAP after a Complete CAP")
        self.refused(self.cfg("cap1", day=2), text="took its slot")
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 2)
        # The gate computed again from the inherited M2 and CAP1.
        self.assertEqual(self.recomputed, [(self.m_dir, os.path.join(self.root, cap1["run_id"]), cap1["run_id"])])
        self.finish(s1, judge.PASSED)
        self.refused(self.cfg("cap2"), text="no CAP after a Complete CAP")
        self.refused(self.cfg("s1", day=2), text="took its slot")
        self.assertEqual(len(c3.runs(self.entries())), 2)

    def test_cap1_not_complete_then_cap2_then_s1_in_slot_3(self):
        self.done("cap1", c3.INCOMPLETE)
        self.refused(self.cfg("s1"), text="S1 only after a Complete CAP")
        cap2 = self.done("cap2", None)
        self.assertEqual(self.slot(cap2), 2)
        self.refused(self.cfg("s1"), text="S1 only after a Complete CAP")
        self.finish(cap2, c3.COMPLETE)
        s1 = self.cfg("s1")
        self.assertEqual(self.claim(s1)["slot"], 3)
        self.assertEqual(self.recomputed, [(self.m_dir, os.path.join(self.root, cap2["run_id"]), cap2["run_id"])])
        for lb in ("cap1", "cap2", "s1"):
            with self.assertRaisesRegex(c3.Refused, "took its slot"):
                c3.check_slot(self.entries(), c4_id(lb, day=2), "run")
        with mock.patch.object(c3, "RUN_ID4", c3.re.compile(r"r110-c4-(cap[123]|s1)-([0-9]{8}T[0-9]{6}Z)")), \
                mock.patch.dict(c3.RUN_IDS, {c3.CAMPAIGN4: c3.re.compile(r"r110-c4-(cap[123]|s1)-([0-9]{8}T[0-9]{6}Z)")}):
            with self.assertRaisesRegex(c3.Refused, "r110-c4 campaign's 3 runs are used"):
                c3.check_slot(self.entries(), c4_id("cap3"), "run")
        with self.assertRaisesRegex(c3.Refused, r"campaign_slot: the slot \(1 to 3\)"):
            self.claim(self.cfg("cap2", day=2))

    def test_cap2_after_any_cap1_outcome_but_complete(self):
        for outcome in (c3.INCOMPLETE, c3.NOT_RUN, "closed"):
            with self.subTest(outcome=outcome):
                self.setUp()
                cap1 = self.done("cap1", None if outcome == "closed" else outcome)
                if outcome == "closed":
                    self.assertEqual(c3.close(cap1)["outcome"], c3.INCOMPLETE)
                self.assertEqual(self.claim(self.cfg("cap2"))["slot"], 2)

    def test_s1_never_after_a_cap_not_complete(self):
        self.done("cap1", c3.INCOMPLETE)
        cap2 = self.done("cap2", None)
        c3.close(cap2)
        self.refused(self.cfg("s1"), text="S1 only after a Complete CAP")
        self.assertIsNone(c3.label(c4_id("cap3")))
        self.refused(self.cfg("cap2", day=2), text="took its slot")
        # Slot 3 unused, never returned for another CAP.
        self.assertEqual(len(c3.runs(self.entries())), 2)

    def test_a_complete_caps_result_changed_is_not_complete(self):
        cap1 = self.done("cap1", c3.COMPLETE)
        common.atomic_write_json(os.path.join(self.root, cap1["run_id"], "result.json"),
                                 {"outcome": c3.COMPLETE, "edited": True})
        self.refused(self.cfg("s1"), text="S1 only after a Complete CAP")
        # Nor does it allow CAP2 (its verdict is not known as not Complete).
        self.refused(self.cfg("cap2"), text="not Complete")

    def test_a_preflight_consumes_the_slot(self):
        self.claim(self.cfg("cap1"), "preflight")
        self.refused(self.cfg("cap1", day=2), text="took its slot")
        self.refused(self.cfg("cap2"), text="not Complete")

    def test_the_recomputed_gate_names_the_ledgers_cap_and_the_pinned_m(self):
        self.done("cap1", c3.COMPLETE)
        s1 = self.cfg("s1")
        for k in ("cap_run_id", "cap_result_sha256", "m_run_id", "m_result_sha256", "m_manifest_sha256"):
            with self.subTest(k=k):
                self.again_change = {k: "e" * 64}
                self.refused(s1, text=f"computed again: its {k} is not")
        self.again_change = {}
        self.assertEqual(self.claim(s1)["slot"], 2)

    def test_s1_with_the_gate_not_met_or_another_m(self):
        self.done("cap1", c3.COMPLETE)
        s1 = self.cfg("s1")
        self.refused(s1, text="is not met", **self.gate_extra(s1, verdict="NOT MET"))
        for k, v in (("m_run_id", "r110-c3-m1-20261202T015842Z"), ("m_result_sha256", "e" * 64),
                     ("m_manifest_sha256", "e" * 64), ("c3_ledger_head", {"seq": 12, "sha256": "e" * 64}),
                     ("cap_run_id", c4_id("cap2"))):
            with self.subTest(k=k):
                self.refused(s1, text=f"{k} is not", **self.gate_extra(s1, **{k: v}))
        self.refused(s1, text="m_manifest_sha256 is not",
                     **self.gate_extra(s1, m_manifest_sha256=None))
        self.refused(s1, text="not the Complete CAP's result", **dict(self.gate_extra(s1),
                                                                      cap_result_sha256="e" * 64))
        self.assertEqual(self.claim(s1)["slot"], 2)


class InheritedM(Base):
    """The pinned M2 verified at every claim (preflight and run, every
    run of the campaign); anything that does not verify refuses."""

    def assert_refused(self, text, lb="cap1"):
        self.refused(self.cfg(lb), "preflight", text=text)
        self.assertEqual(len(self.entries()), 1, "a refused claim writes no line")

    def test_verified_at_each_claim(self):
        cap1 = self.cfg("cap1")
        with mock.patch.object(c3, "check_inherited_m", wraps=c3.check_inherited_m) as m:
            self.claim(cap1, "preflight")
            self.claim(cap1, "run")
        self.assertEqual(m.call_count, 2)
        self.finish(cap1, c3.COMPLETE)
        # Tampered after CAP1: S1 refused although CAP1 is Complete.
        with open(os.path.join(self.m_dir, "samples.json"), "a") as f:
            f.write(" ")
        self.refused(self.cfg("s1"), text="differs from the pinned digest")

    def test_tampered_or_missing_evidence(self):
        for name in list(c3.INHERITED_FILES) + [f"../{M2}.preflight.json"]:
            with self.subTest(name=name):
                self.setUp()
                p = os.path.normpath(os.path.join(self.m_dir, name))
                with open(p, "rb") as f:
                    raw = f.read()
                with open(p, "wb") as f:
                    f.write(raw + b" ")
                self.assert_refused("differs from the pinned digest|not Complete with the pinned result")
                os.remove(p)
                self.assert_refused("not read|not Complete with the pinned result")

    def test_a_configuration_without_the_pin_is_refused_here_too(self):
        cfg = self.raw("cap1")
        cfg["inherited_m"].pop("evidence_dir")
        with self.assertRaisesRegex(c3.Refused, "inherited_m"):
            c3.check_inherited_m(cfg)

    def test_the_pin_itself_differs(self):
        for k, v in (("manifest_sha256", "e" * 64), ("result_sha256", "e" * 64),
                     ("c3_ledger_head", {"seq": 4, "sha256": "e" * 64})):
            with self.subTest(k=k):
                cfg = self.raw("cap1")
                with mock.patch.dict(c3.INHERITED_M, {k: v}):
                    cfg["inherited_m"][k] = v
                    with self.assertRaisesRegex(c3.Refused, "pinned"):
                        c3.check_inherited_m(cfg)

    def test_r110_c3s_ledger_not_final_or_missing(self):
        _append(self.c3_ledger, {"event": "contact", "run_id": "r110-c3-s1-20270101T000000Z", "command": "preflight",
                                 "evidence_dir": "/x"})
        self.assert_refused("does not end at the pinned head")
        self.setUp()
        os.rename(self.c3_ledger, self.c3_ledger + ".moved")
        self.assert_refused("no attempt ledger")
        self.setUp()
        # Its sidecar edited: the ledger does not read whole.
        os.remove(os.path.join(c3.heads_dir(self.c3_ledger), "00000002"))
        self.assert_refused("sidecar")

    def test_the_evidence_dir_is_the_one_r110_c3_recorded(self):
        other = os.path.join(self.tmp.name, "copy", M2)
        shutil.copytree(self.m_dir, other)
        shutil.copy(os.path.join(os.path.dirname(self.m_dir), f"{M2}.preflight.json"), os.path.dirname(other))
        cfg = self.raw("cap1")
        cfg["inherited_m"]["evidence_dir"] = other
        with self.assertRaisesRegex(c3.Refused, "not the evidence directory"):
            c3.check_inherited_m(driver.validate(cfg))

    def test_m2s_last_verdict_not_complete_with_its_result(self):
        # A later verdict line naming M2's result as Incomplete: not Complete.
        _append(self.c3_ledger, {"event": "verdict", "run_id": M2, "outcome": c3.INCOMPLETE,
                                 "result_sha256": self.pin["result_sha256"]})
        head = c3.anchor(c3.read(self.c3_ledger)[1])
        with mock.patch.dict(c3.INHERITED_M, c3_ledger_head=head):
            cfg = self.raw("cap1")
            cfg["inherited_m"]["c3_ledger_head"] = head
            with self.assertRaisesRegex(c3.Refused, "not Complete with the pinned result"):
                c3.check_inherited_m(cfg)

    def test_m2_not_complete_in_r110_c3s_ledger(self):
        _append(self.c3_ledger, {"event": "verdict", "run_id": M2, "outcome": c3.INCOMPLETE, "result_sha256": None,
                                 "closed": True})
        head = c3.anchor(c3.read(self.c3_ledger)[1])
        with mock.patch.dict(c3.INHERITED_M, c3_ledger_head=head):
            cfg = self.raw("cap1")
            cfg["inherited_m"]["c3_ledger_head"] = head
            with self.assertRaisesRegex(c3.Refused, "not Complete with the pinned result"):
                c3.check_inherited_m(cfg)


class Tools(Base):
    def test_the_timeline_names_the_campaign(self):
        for lb, kind in (("cap1", c3.CAP), ("s1", "s")):
            tl = driver.Run(self.cfg(lb), None, None).tl
            self.assertEqual((tl["campaign"], tl["kind"]), (c3.CAMPAIGN4, kind))
        self.assertEqual(driver.Run(t3.s_cfg(), None, None).tl["campaign"], c3.CAMPAIGN)

    def test_the_ledger_busy_check_reads_the_campaigns_ledger(self):
        cfg = self.cfg("cap1")
        self.assertIsNone(candidate.ledger_busy(cfg))
        self.claim(cfg)
        self.assertIn(cfg["run_id"], candidate.ledger_busy(cfg))


class Driver(td.Base):
    def test_init_ledger_writes_the_campaigns_own(self):
        tmp = tempfile.mkdtemp(dir=self.dir)
        pin, c3_ledger, m_dir = inherited(tmp)
        with mock.patch.dict(c3.INHERITED_M, pin):
            cfg = t3.s_cfg(c4_id("cap1"), r_b=R_B)
            os.makedirs(os.path.join(self.dir, "c4"))
            cfg.update(campaign=c3.CAMPAIGN4, attempt_ledger=os.path.join(self.dir, "c4", "attempts.jsonl"),
                       evidence_root=os.path.join(self.dir, "c4", "evidence"), local_dir=os.path.join(self.dir, "op"),
                       fdb_memory="3GiB",
                       inherited_m={**{k: v for k, v in pin.items() if k != "r_b"}, "evidence_dir": m_dir,
                                    "c3_ledger": c3_ledger})
            p, _ = self.write(cfg)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(driver.main(["init-ledger", p], now=td.NOW), 0)
        first = c3.read(cfg["attempt_ledger"], campaign=c3.CAMPAIGN4)[0][0]
        self.assertEqual(first["campaign"], c3.CAMPAIGN4)


class Gate(tg.GateBase):
    """The gate after the pinned M2 and an r110-c4 CAP (``gate.py``): M only
    as pinned, the CAP the campaign's own; the same rows."""

    def setUp(self):
        super().setUp()
        # The CAP's evidence as r110-c4's CAP1 (its run ID), S1 r110-c4's.
        self.k4_id = c4_id("cap1")
        k4 = os.path.join(self.root, self.k4_id)
        shutil.copytree(self.k, k4)
        shutil.copy(os.path.join(self.root, f"{self.k_id}.preflight.json"),
                    os.path.join(self.root, f"{self.k4_id}.preflight.json"))
        saved = common.read_json(os.path.join(k4, "config.json"))
        saved["config"]["run_id"] = self.k4_id
        common.atomic_write_json(os.path.join(k4, "config.json"), saved)
        self.k4 = k4
        m = gate.Run(self.m)
        p = mock.patch.dict(c3.INHERITED_M, run_id=self.m_id, result_sha256=m.result_sha256,
                            manifest_sha256=m.digest(), r_b=self.s1["settings"]["r_b"])
        p.start()
        self.addCleanup(p.stop)
        s1 = copy.deepcopy(self.s1)
        s1.pop("campaign_revision")
        s1.update(run_id=c4_id("s1"), campaign=c3.CAMPAIGN4,
                  inherited_m={**{k: v for k, v in c3.INHERITED_M.items() if k != "r_b"}, "evidence_dir": self.m,
                               "c3_ledger": "/nonexistent/r110-c3/attempts.jsonl"})
        self.s1_4 = s1
        self.s1_4_path = os.path.join(self.t.name, "s1-c4.json")
        with open(self.s1_4_path, "w") as f:
            json.dump(s1, f)

    def test_met_with_the_pinned_m(self):
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k4, self.s1_4_path, self.ident)
            c3_rec = gate.evaluate(self.m, self.k, self.s1_path, self.ident)
        self.assertEqual(rec["verdict"], gate.MET, {r["n"]: r["result"] for r in rec["rows"]})
        self.assertEqual((rec["campaign"], rec["campaign_record"], rec["m_run_id"], rec["cap_run_id"]),
                         (c3.CAMPAIGN4, c3.C4_RECORD, self.m_id, self.k4_id))
        self.assertEqual((rec["m_manifest_sha256"], rec["c3_ledger_head"]),
                         (c3.INHERITED_M["manifest_sha256"], c3.INHERITED_M["c3_ledger_head"]))
        # The same rows and results as r110-c3's gate on the same evidence.
        res = lambda r: {x["n"]: x["result"] for x in r["rows"]}  # noqa: E731
        self.assertEqual(res(rec), res(c3_rec))
        self.assertNotIn("m_manifest_sha256", c3_rec)
        # A CAP2 of r110-c4 as well.
        k2 = os.path.join(self.root, c4_id("cap2"))
        os.rename(self.k4, k2)
        os.rename(os.path.join(self.root, f"{self.k4_id}.preflight.json"),
                  os.path.join(self.root, f"{c4_id('cap2')}.preflight.json"))
        saved = common.read_json(os.path.join(k2, "config.json"))
        saved["config"]["run_id"] = c4_id("cap2")
        common.atomic_write_json(os.path.join(k2, "config.json"), saved)
        with self.good_p2():
            self.assertEqual(gate.evaluate(self.m, k2, self.s1_4_path, self.ident)["verdict"], gate.MET)

    def test_the_digest_is_of_the_files_the_gate_reads(self):
        m = gate.Run(self.m)
        self.assertEqual(sorted(m.digests), sorted(c3.inherited_files(self.m, self.m_id)))
        self.assertEqual(m.digest(), c3.inherited_digest({n: gate._sha_file(p) for n, p in
                                                          c3.inherited_files(self.m, self.m_id).items()}))

    def test_an_m_not_pinned_is_refused(self):
        with mock.patch.dict(c3.INHERITED_M, manifest_sha256="e" * 64), \
                self.assertRaisesRegex(ValueError, "not .* as pinned"):
            gate.evaluate(self.m, self.k4, self.s1_4_path, self.ident)
        with mock.patch.dict(c3.INHERITED_M, run_id="r110-c3-m2-20261202T201102Z"), \
                self.assertRaisesRegex(ValueError, "as pinned"):
            gate.evaluate(self.m, self.k4, self.s1_4_path, self.ident)
        for name in ("samples.json", "result.json", "private/manifest.json", f"../{self.m_id}.preflight.json"):
            with self.subTest(name=name):
                p = os.path.normpath(os.path.join(self.m, name))
                with open(p, "rb") as f:
                    raw = f.read()
                with open(p, "wb") as f:
                    f.write(raw + b" ")
                with self.assertRaisesRegex(ValueError, "as pinned"):
                    gate.evaluate(self.m, self.k4, self.s1_4_path, self.ident)
                with open(p, "wb") as f:
                    f.write(raw)
        os.remove(os.path.join(os.path.dirname(self.m), f"{self.m_id}.preflight.json"))
        with self.assertRaisesRegex(ValueError, "as pinned"):
            gate.evaluate(self.m, self.k4, self.s1_4_path, self.ident)

    def test_the_cap_chosen_by_the_claim_only(self):
        with self.good_p2():
            self.assertEqual(gate.evaluate_cfg(self.m, self.k4, self.s1_4, "0" * 64, self.ident,
                                               cap_run_id=self.k4_id)["cap_run_id"], self.k4_id)
            with self.assertRaisesRegex(ValueError, "not r110-c4-cap2"):
                gate.evaluate_cfg(self.m, self.k4, self.s1_4, "0" * 64, self.ident, cap_run_id=c4_id("cap2"))

    def test_the_cap_of_the_s1s_campaign_only(self):
        # r110-c3's CAP2 with r110-c4's S1, r110-c4's CAP1 with r110-c3's S1.
        with self.assertRaisesRegex(ValueError, "M, CAP2 and S1"):
            gate.evaluate(self.m, self.k, self.s1_4_path, self.ident)
        with self.assertRaisesRegex(ValueError, "M, CAP2 and S1"):
            gate.evaluate(self.m, self.k4, self.s1_path, self.ident)

    def claim_check(self, rec_raw, outcome=c3.COMPLETE):
        entries = [{"event": "contact", "run_id": self.k4_id, "command": "run", "evidence_dir": self.k4},
                   {"event": "verdict", "run_id": self.k4_id, "outcome": outcome,
                    "result_sha256": gate._sha_file(os.path.join(self.k4, "result.json"))}]
        p = os.path.join(self.t.name, f"gate-{len(os.listdir(self.t.name))}.json")
        with open(p, "wb") as f:
            f.write(rec_raw)
        a = {"cap_result_sha256": gate._sha_file(os.path.join(self.k4, "result.json")), "gate_record": p,
             "gate_record_sha256": gate._sha_file(p), "config_sha256": gate._sha_file(self.s1_4_path)}
        cfg = json.loads(open(self.s1_4_path).read())
        c3.check_gate(entries, a, cfg["run_id"], cfg)

    def test_the_claim_computes_the_gate_again_from_the_pinned_m(self):
        with self.good_p2():
            rec = gate.evaluate(self.m, self.k4, self.s1_4_path, self.ident)
            raw = (json.dumps(rec, indent=1, sort_keys=True, default=str) + "\n").encode()
            self.claim_check(raw)
            with self.assertRaisesRegex(c3.Refused, "not the Complete CAP's result"):
                self.claim_check(raw, outcome=c3.INCOMPLETE)
            # M's evidence changed since the record: the recomputation refuses.
            with open(os.path.join(self.m, "ledger.json"), "a") as f:
                f.write(" ")
            with self.assertRaisesRegex(c3.Refused, "not computed again"):
                self.claim_check(raw)


if __name__ == "__main__":
    unittest.main()
