# R-110, a seventh campaign: plan (approved; closed 2026-12-23, S1 Passed)

Status: **approved by the user on 2026-12-21** with D16a, D17a and D18a
(this text as merged in #244; r110-next-plan.md §15 "2026-12-21, r110-c7
planned" and "r110-c7 approved"). Written 2026-12-21 after
r110-c6 closed with S1 Failed on C3b (r110-next-plan.md §15, "r110-c6 S1:
Failed", "r110-c6 closed", "S1's stall: the shared storage under all three
VMs"). **Run 2026-12-21 to 2026-12-22, closed 2026-12-23** (r110-next-plan.md §15
"2026-12-23, r110-c7 closed"): M1 and CAP1 Complete, the gate
`MET`, S1 **Passed** every criterion on the v0.4.0 archive
(r110-next-plan.md §15 "r110-c7: S1 Passed" and "what S1's pass
verifies"). That verifies the record-bound small-object step, not R-110
(r110-next-plan.md §2): R-110 stays open until the 10⁶-object step L.

It follows [r110-c6-plan.md](r110-c6-plan.md) and changes only what §1
names. Everything not stated here is as in r110-c6-plan.md (and, through
it, r110-c5-plan.md and [r110-next-plan.md](r110-next-plan.md)), unchanged:
the candidate (D15a, the v0.4.0 archive), stage 4 refusal-first, D1 = 3/40
of R_b, P1R and row 13a, the cohort accounting, S's criteria (C1a–C5),
stop rules, limits, the collection limits of r110-c6 §4.1 and the gate.
The closed campaigns, their verdicts and evidence stay as they are; r110-c6
S1's Failed stands and is reported beside this campaign's result.

## 1. Why a new campaign, and what changes

r110-c6 S1 met C1a, C1b, C2, C3a, C4 and C5; C3b failed on one stage-6
sample with the gateway's admission state `throttled` (06:38:46Z). Offline
(§15, "S1's stall"): the virtualisation host's shared storage slowed all
three VMs' disks at once (sysstat: root-disk await 7.7 / 11.3 / 9.7 ms
against 0.3–0.5 ms, on two nearly idle hosts as well); the test's
FoundationDB's own sync latency rose from a median of 3 ms to 94–154 ms
(`AsyncFileKAIOSyncLatency`, 06:39–06:42Z, the only such windows in the
traces kept); the controller's health pass stalled past the admission
record's 30 s TTL, and the gateway acted as ADR-0020 documents. Capacity
was ample. The traces of the first 41 s were rotated out (FDB's default
log size), and nothing in the run sampled the disks.

In sysstat's nine days on the three hosts (12-13 to 12-21) a root-disk
await above 5 ms on two or more hosts in the same 10 minutes happened
twice (12-14 14:00–14:20Z, hosts 1 and 2; 12-21 06:30–06:50Z, all three);
on one host alone, five more times. A rough rate: one shared slowdown per
about 100 h, so a few percent to about 10 % for one S's stage 6. It is
not controllable from the guests.

Changes:

1. **Observation (tools only, no judging change):**
   - **Host I/O sampled on every host:** a `hostio` sampler (new, read
     only, `r110/hostio.py`) reading `/proc/diskstats` (per device:
     completed I/Os, sectors, time in I/O, weighted time) and `/proc/stat`
     (`iowait`, `steal`) every 1 s, one JSON line per sample, bounded
     output (as the sampler's `max_out_bytes`); started with the run's
     processes and stopped at teardown. On HOST_B and HOST_C always; on
     HOST_A per D16.
   - **FDB traces kept for the whole run:** the test's `fdbserver` with
     `--maxlogssize 2GiB` (r110-c6 S1 wrote about 400 MB in 7.5 h; the
     default kept the last 2.5 h). The collection takes them whole; the
     tools change checks how the trace directory is collected today and
     whether r110-c6 §4.1's total limit has to allow for it.
   - **The result names stalls (informational):** the judge adds to
     `result.json` an `observations` entry, never read by any criterion:
     the intervals where a host's disk await (from `hostio`) exceeded
     10 × its run median for 5 s or more, per host, and the stage-6
     samples above `warning` with the nearest such interval. It decides
     nothing (D17a).
2. **C3b unchanged** (D17a).
3. **A fresh M1 → CAP1 → S1** (D18a).

## 2. Decisions

### D16: where `hostio` runs

- **D16a (decided): all three hosts.** A shared slowdown is told
  apart from a slowdown of HOST_B alone only by a host that runs none of
  the test. HOST_A carries nothing of the test today (r110-next-plan §4);
  `hostio` reads `/proc` only, writes its output under `~/r110-dev/`, and
  is the only process of the run there.
- D16b (not chosen): HOST_B and HOST_C only. HOST_C runs the operator (light load), so
  it still shows a slowdown it shares, but less cleanly than an idle host.

### D17: what C3b does with a shared slowdown

- **D17a (decided): no change.** C3b stays as in r110-next-plan; the
  observations are evidence only. A failure on a shared slowdown fails S
  again, and its record then rests on measurements instead of a
  reconstruction. Changing the judging rule after a failure, on one
  event, is what the campaign rules exist to avoid.
- D17b (not chosen): an exception, fixed before any run: a stage-6 sample above
  `warning` does not fail C3b when all hold: the gateway's state is
  `throttled` (never `write_rejected` or `recovery_only`); the controller's
  admission record was older than its TTL at that sample (staleness, not
  capacity: the record's own `computed_ms`, which the sampler would have
  to read, a further tools change); `hostio` shows the disk-await interval
  above on every sampled host overlapping the stale period; at most 2
  such samples and at most 120 s in total in stage 6; the 99 % PUT rule
  met. Any other above-`warning` sample fails C3b as today.
- D17c (not chosen): a product change (the TTL or the staleness margin, ADR-0020):
  not this campaign; a new candidate restarts from M.

### D18: runs

- **D18a (decided): a fresh campaign, as r110-c6 §4.** M1 → CAP1 → S1,
  at most five counted runs (M2, CAP2 under r110-c6's conditions), about
  22 h plus review. Simplest tools change; the whole chain runs under the
  new observation.
- D18b (not chosen): inherit r110-c6's M1 and re-judged CAP2 (same candidate, same
  hosts, gate `MET`) and run S1 only, about 9.5 h. Needs inheritance rules
  in the tools (the gate reading another campaign's M and CAP, as
  `inherited_m` did for r110-c4 only) and the M and CAP ran without the
  observation; more code to review for 12 h of host time saved.

## 3. Values

As r110-c6 §3, at the new M's R_b.

## 4. Time, hosts and cost

- As r110-c6 §6: about 22 h for M1 → CAP1 → S1, plus review.
- `hostio`: about 86,400 lines a day per host, roughly 30 MB per host for
  an S; FDB traces up to 2 GiB on HOST_B's data mount (96 GB free on
  2026-12-21) and in the evidence on HOST_C (158 GB free on `/`).
- No cloud resource, no candidate build.

## 5. Before any host contact

1. D16–D18 decided (2026-12-21: D16a, D17a, D18a); this plan approved by
   the maintainer; both recorded in r110-next-plan.md §15: done
   2026-12-21.
2. **The campaign's tools change**, reviewed independently and merged
   (tests in `tests/test_c7.py`, mutation entries for the new checks):
   `r110-c7`'s name, run-ID pattern, ledger and slots; `hostio.py` and its
   start, stop and collection on the hosts of D16; `--maxlogssize` on the
   test's `fdbserver`, checked in the preflight on its command line; the
   result's `observations`.
3. The tools pinned (`tools_sha256`) at the merged commit with CI passing;
   the archive checked as in r110-c6 §8.
4. The campaign's ledger initialised; each run's configuration and
   approval written and checked offline; a formal preflight per run, each
   asked for first.

## 6. Known limits

- The observation records a slowdown; it cannot prevent one. Under D17a
  S can fail again for the same reason (D17a).
- 1 s samples of `/proc/diskstats` show the guest's view of the virtual
  disk; the hypervisor's cause stays outside it.
- r110-c6 §9 holds unchanged.
