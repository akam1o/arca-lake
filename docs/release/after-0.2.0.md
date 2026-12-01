# After 0.2.0: candidates for the next releases

Open items left after the 0.2.0 publication, collected from the
[0.2.0 readiness](0.2.0-readiness.md) follow-ups and known limitations,
the [risk register](../architecture/risks.md) and the reviews of the
0.2.0 preparation. This is a list of candidates, not a plan: no version
number, date or budget is committed here, and nothing in it is approved
work. Items closed during the 0.2.0 preparation (#44 to #73) are not
repeated; they are in the readiness tracker.

Status (2026-11-29): F1 to F5, P1 and P2 are addressed in 0.2.1 (each
item says by which PR; kept here as the record of what was asked). N1 to
N3 stay open.

Status (2026-12-01): the two follow-ups from the review of #78 (under
F5) are addressed on main after 0.2.1 by [#88](https://github.com/akam1o/arca-lake/pull/88) (merge `6aaf39c`)
and [#89](https://github.com/akam1o/arca-lake/pull/89) (merge `194f648`); they are tooling changes, not in
the published 0.2.1. E1 to E3 (follow-ups after 0.2.1, from the review
of #90) and E4 (from the post-0.2.1 hardening runs) are addressed on main
by [#97](https://github.com/akam1o/arca-lake/pull/97) to
[#100](https://github.com/akam1o/arca-lake/pull/100), not in the
published 0.2.1. The [next R-110 plan](../verification/r110-next-plan.md)'s
tool changes T1 to T8 (T8: the per-600 s-window churn floor on top of
#89's whole-run floor) are implemented by
[#101](https://github.com/akam1o/arca-lake/pull/101) to
[#103](https://github.com/akam1o/arca-lake/pull/103). Summary of the hardening:
[post-0.2.1 hardening](../verification/post-0.2.1-hardening.md).

Grouping:

- **Fix release:** small, local corrections with no format, protocol or
  schema change and no change of documented S3 behaviour.
- **Next feature release:** changes of documented behaviour or design
  (an S3 answer, a reconciliation rule), and the next R-110 step.
- **Release procedure:** applies to whichever release comes next.

Each item gives its evidence, impact, scope, acceptance criteria, the
tests it needs and its dependencies. A product fix needs a regression
test that fails before it and passes after it.

## Fix release

### F1. Flaky test `tiering::tier_moves_spread_over_the_groups_of_the_target_tier`

**Addressed in 0.2.1** by [#76](https://github.com/akam1o/arca-lake/pull/76) (merge `1823f4f`): a placement bias found and fixed, the test's bound derived from the rule ([0.2.1 readiness](0.2.1-readiness.md)).

- **Evidence:** failed once on CI during #50: [run 45182497123](https://github.com/akam1o/arca-lake/actions/runs/45182497123)
  (head `010f6801`), attempt 1, job "fmt, clippy, test (Linux)":
  panicked at `crates/testkit/tests/it/tiering.rs:482:9` with
  `group 2: {2: 8, 3: 32}`; attempt 2 passed; not seen since
  ([readiness follow-ups](0.2.0-readiness.md#follow-ups)). The test makes
  40 promotions over two groups of the target tier, and each group must
  get at least a quarter (`n / 4` = 10).
- **Impact:** CI noise only, as far as known; no product failure has been
  tied to it. A real skew in tier-move placement would be a placement
  quality issue, not a data-safety one.
- **Scope:** a skew, not a missing group: both groups received moves
  (8 and 32 of 40; all 40 promoted). Find whether it is the tail of a
  random spread of 40 moves (the test's bound too tight for the
  placement's distribution) or a placement bias towards one group.
- **Acceptance:** the cause named from evidence (the distribution of the
  spread over many runs, or a bias shown in the placement code); either
  a bound that follows from the placement's guarantee (with the failure
  probability stated) or a fix of the bias, with no assertion removed;
  repeated runs (for example 50 in a loop and the full suite under
  parallel load) pass.
- **Tests:** the test itself in a loop; if the spread is probabilistic,
  a bound computed from the placement rule rather than a fixed quarter.
- **Dependencies:** none.

### F2. Redaction of free-text repair errors

**Addressed in 0.2.1** by [#77](https://github.com/akam1o/arca-lake/pull/77) (merge `ad409f6`); the rule stays a heuristic ([0.2.1 readiness](0.2.1-readiness.md)).

- **Evidence:** review of #55 (readiness follow-ups). A repair task's
  `last_error` for an unrecognised refusal is the status message with
  words that look like an address or a path replaced
  (`sanitised` in `crates/controller/src/integrity.rs`): a word with `/`,
  `\`, `://`, a colon with a digit, or three dots with a digit. A bare
  host name (`storage-1.example`) and an IPv6 address written without
  digits in a form the rule misses are kept.
- **Impact:** Low. The record's documentation promises no addresses or
  paths; a leaked host name in `admin` output or a support bundle is an
  information leak, not a safety issue.
- **Scope:** the `sanitised` rule (host names with a dot, IPv6 forms,
  bracketed addresses); no change to the fixed reasons.
- **Acceptance:** every example class from the review redacted; fixed
  reasons unchanged; messages without addresses unchanged (no
  over-redaction of ordinary words such as `e.g.`), 256-byte bound kept.
- **Tests:** extend
  `integrity::tests::write_failures_are_recorded_without_addresses_or_paths`
  with bare host names and digit-free IPv6 forms (fail before, pass
  after), and cases that must stay unredacted.
- **Dependencies:** none.

### F3. Unreachable `epoch rejected` arm of `write_failure`

**Addressed in 0.2.1** by [#77](https://github.com/akam1o/arca-lake/pull/77) (merge `ad409f6`): the arm and its token removed ([0.2.1 readiness](0.2.1-readiness.md)).

- **Evidence:** review of #55 (readiness follow-ups). In
  `crates/controller/src/integrity.rs` the repair write's result is
  matched for `NodeClients::is_epoch_rejected` before `write_failure` is
  called (the task is re-planned), so the `epoch rejected` arm inside
  `write_failure` is never taken.
- **Impact:** Low: dead code and a reason token that the documentation
  lists but no task records from this path.
- **Scope:** remove the arm (and the token from the list of reasons this
  path records), or route a case to it that is reachable; no behaviour
  change for the re-plan.
- **Acceptance:** no unreachable arm; the documented reasons match what
  can be recorded.
- **Tests:** the existing unit test adjusted; a test that an epoch
  rejection still re-plans the task (it exists in
  `repair_retarget.rs`/`repair.rs`; keep it passing).
- **Dependencies:** none.

### F4. Cleanup refusal metrics

**Addressed in 0.2.1** by [#77](https://github.com/akam1o/arca-lake/pull/77) (merge `ad409f6`): the gateway counter narrowed, failure and controller counters added ([0.2.1 readiness](0.2.1-readiness.md)).

- **Evidence:** review of #55 (readiness follow-ups).
  `arca_gateway_cache_cleanup_refused_total` (registered in
  `crates/cli/src/main.rs`, counted by `note_cleanup_refused` in
  `crates/tiering/src/cache.rs` and `durable.rs`) also counts cleanup
  failures that are not refusals (for example a transport error). The
  controller's node pool counts cleanup refusals too
  (`RpcStats::cleanup_refused` in `crates/protocol/src/client.rs`), but
  no controller metric exports it.
- **Impact:** Low: an operator reading the gateway counter as "refused by
  a node" may chase a fence or identity problem that is a network error;
  controller-side refusals are invisible.
- **Scope:** either count refusals only (and failures separately, or not
  at all), or keep the count and change its help text to say what it
  counts; export the controller pool's counter under a controller name.
  A metric rename is a documented operator-visible change: prefer
  narrowing plus a new counter over renaming.
- **Acceptance:** each counter's help text matches what increments it;
  the controller counter in the metric registry; ADR-0037's description
  of the gateway counter (its §5) and R-117's row updated to match.
- **Tests:** in `write_ownership.rs`, a transport failure during cleanup
  is not counted as a refusal (fails before if narrowed), a refusal is;
  the metric registry test lists the controller counter.
- **Dependencies:** none.

### F5. Flaky R-110 tooling test `test_integration.LiveSet.test_the_hold_sends_its_attempts_after_a_fill_to_the_limit`

**Addressed in 0.2.1** by [#78](https://github.com/akam1o/arca-lake/pull/78) (merge `4bf8ae9`): the cause was in the tool, fixed with deterministic tests ([0.2.1 readiness](0.2.1-readiness.md)). The two follow-ups found in its review (below) stay open.

- **Evidence:** failed once on CI of #74:
  [run 46208775240](https://github.com/akam1o/arca-lake/actions/runs/46208775240)
  (head `3283c569`), attempt 1, job "licenses, secrets, DCO, links",
  step "R-110 retest tooling tests": `AssertionError: 27 not less than or
  equal to 26` at `benchmarks/linux/r110/tests/test_integration.py` line
  144 (the live count after `put-until-refused` with `max_live` 30 and
  `live_headroom` 4); attempt 2 of the job passed. The PR changed no file
  under `benchmarks/`.
- **Impact:** CI noise; the failure stops the job before its DCO and
  link checks. If the cause is in the tool rather than the test, the
  fill can leave fewer free live slots than `live_headroom` for the
  hold's and the probes' attempts. The failed assertion is about that
  headroom (26 = 30 − 4), not about the `max_live` limit itself.
- **Scope:** test timing against the limiter's bound. `put_new` in
  `benchmarks/linux/r110/load.py` checks the live count before it starts
  a PUT, and up to `concurrency` (4) PUTs run at once, so several
  workers can pass the check before the others' PUTs take their slots;
  find whether the overshoot of one comes from that window (then bounded
  by the concurrency) or from the test's timing alone.
- **Acceptance:** a deterministic test (for example a fake clock or a
  barrier that controls when the PUTs take their slots), or a bound in
  the test justified from the tool's concurrency and its headroom check,
  documented in the test; if the tool overshoots, the headroom check
  made to count the slots of PUTs it has started. No loosening of the
  tool's live-set limit (`max_live`) or of the headroom it keeps.
- **Tests:** the test itself in a loop (for example 200 runs) and under
  CPU load; if the tool changes, a test that the fill never leaves fewer
  than `live_headroom` slots with `concurrency` workers.
- **Dependencies:** none; tooling only, no product change.
- **Follow-ups found in the review of #78 (not fixed there):**
  - The baseline probe thread (`Load.start_probe`) ends on any
    exception other than `Stopped`, `LiveLimit` or `LedgerFailure`
    without stopping the run. The run then goes on without its baseline
    GET probe (plan §6.2), and nothing records that the probe has gone.
    **Addressed** (post-0.2.1 hardening A1, [#88](https://github.com/akam1o/arca-lake/pull/88), merge
    `6aaf39c`): the probe's loss now stops
    the run as a tool failure (`load-error`, source `baseline-probe`).
    Its state and the stop's stage are recorded, and a marked timeline
    with a lost probe is never Passed. See the 0.2.0 plan, §8,
    2026-11-30.
  - `churn` ends its loop early on `LiveLimit`. The driver still marks
    stage 6 `completed`, because the step's deadline was not reached, so
    C3b and C4 could be judged on a churn shorter than planned. Runs 1
    to 3 are not affected:
    - run 1 stopped in stage 5, before any churn;
    - run 2's churn ended at 2,137 s by the run's stop
      (`heartbeat-lost`), not by `LiveLimit`;
    - run 3's churn ran its full 5,400 s (5,262 iterations);
    - stage 6 had at most 2,002 live in every run.
    **Addressed** (post-0.2.1 hardening A2, [#89](https://github.com/akam1o/arca-lake/pull/89), merge
    `194f648`): the churn reports why it
    ended; stage 6 is completed only when it ran its planned schedule; a
    churn cut by the live-set limit stops the run (`live-limit`, a limit:
    Inconclusive), and C3b and C4 are never judged on a churn whose end
    is not known to be its schedule's; a whole-run floor of 90 % of the
    planned iterations applies. The per-window floor (T8 of the next
    R-110 plan) is not implemented yet. See the 0.2.0 plan, §8,
    2026-11-30.

## Next feature release

### N1. S3 request digest gaps

- **Evidence:** from #59 and the readiness known limitations; the
  [S3 compatibility guide](../guide/s3-compatibility.md) says that
  DeleteObjects requires neither `Content-MD5` nor a checksum;
  [RFC-007 §10](../rfcs/RFC-007-s3-gateway-compatibility.md#10-open-questions).
  Three separate items:
  1. DeleteObjects without any digest is accepted (AWS answers `400`).
  2. An empty `Content-MD5` header is treated as absent.
  3. Shards of a partly sent body (a PUT or UploadPart that fails
     mid-body) are removed only by reconciliation.
- **Impact:** (1) and (2) are compatibility differences; a client
  relying on arca-lake accepting them would break when the answer
  changes, so they are behaviour changes, not fixes. (3) holds capacity
  until the next reconciliation pass after the minimum orphan age (and,
  under capacity pressure, delays the space's return); no data at risk.
- **Scope:** decide per item: (1) answer `400` as AWS does, possibly with
  a transition flag; (2) answer `InvalidDigest` (check the AWS answer
  first); (3) whether the failed request's own placements may be
  deleted directly (they are its own, never committed), or stay
  reconciliation's, as RFC-007 §10 and RFC-004 §5.10 decide now.
- **Acceptance:** each decision recorded (an ADR or an RFC-007 update)
  with the AWS behaviour it follows; the compatibility guide and the
  changelog updated; for (3), no shard of a committed generation can be
  removed by the new path.
- **Tests:** testkit `s3_content_md5.rs` and `s3_xml_checksums.rs` cases
  for (1) and (2) (fail before, pass after); for (3) a mid-body failure
  test in `membership_faults.rs`/`io_faults_cluster.rs` that the node
  holds no shard of the failed write after the request is answered, and
  a race test against a concurrent commit of the same key.
- **Dependencies:** an AWS SDK client check for each new answer; (3) may
  need a reconciliation rule review (ADR-0033).

### N2. R-110 next step

See [R-110 next step](#r-110-next-step) below: a resource estimate and a
test-plan outline only. The plan for approval is
[r110-next-plan](../verification/r110-next-plan.md) (not run).

### N3. Open risks carried from the register

Unchanged by 0.2.0 and still open (each with its row in the
[risk register](../architecture/risks.md)); none is scheduled here:

- R-104 (Medium, the rest): reconciliation ends its pass on a backend
  error; GC entries of unreachable members hold rebalancing; a second
  failure in a group with one parity waits for a node.
- R-106 (Medium): deferred reclamation's operating requirements.
- R-109 (Medium): access-record cost on GET throughput (7–14 %).
- R-110 (Medium): background passes at object scale (below).
- R-111 (Medium): small-object capacity overhead (about 24 KiB per 1 KiB
  object with three records).
- R-112 (reduced in 0.2.0): the commit queue's latency cost on a hot key.
- R-108 (Low): a completed 24-hour soak is still missing.
- R-115 (Low): the `RUSTSEC-2026-0543` exception (`chrono` through
  `s3s`).
- R-116 (Low): a gateway left running through a metadata restore.
- Residuals of R-117 and R-119 before the finalize, and 0.1.0 nodes'
  `unclassified` retained records (readiness known limitations): they
  end with the upgrade, not with a fix.

## Follow-ups after 0.2.1

E1 to E3 from the review of #90 (eviction waits for the delete fence),
E4 from the post-0.2.1 hardening runs. Each leaves unreferenced cache
copies to cache reconciliation; none loses data or weakens a fence (a
refused delete fails closed).

### E1. The leader opens its fence locally before the nodes have it

**Addressed** (post-0.2.1 follow-up E1, [#99](https://github.com/akam1o/arca-lake/pull/99)): the leader opens a
generation per node, a delete or reclaim going to a node only once it
answered the leader's push holding the generation open under the current
ticket (ADR-0023, "Opened per node"). Eviction waits for the first whole
round of pushes of a generation, then sends no delete to a member that
did not acknowledge (counted in
`arca_controller_cleanup_left_total`, left to reconciliation).
Tests: `evict_fence` (a held push, a failed push on a single-group tier, a
push answered after a close; phase 2 without its `DeleteShard` hold), the
`NodeClients` unit tests (stale ticket, generation, close, latch, round)
and the health pass's acknowledgment guard. Remaining: gateways still take the recorded
generation for every node; a node that restarts after acknowledging
refuses until the next push (E4).

- **Evidence:** the health pass sets the leader pool's fence
  (`set_delete_fence(Some(G))` in `crates/controller/src/process.rs`)
  before the same pass pushes generation `G` to the nodes. A delete
  sent in between is refused by a node still at the former generation
  ("node holds generation g (open), request carries G"); seen in a
  diagnostic run of #90 with every `Health` failing (the round completes,
  the fence opens, no node is told). It also failed the main CI run
  46470168838 (4ea00b24): a test read the leader's new generation from
  the metadata, and the node had not yet received it ("node holds
  generation 1 (open), request carries 2"; the "protocol 5" in that
  message is the all-features version-bump build (workspace
  --all-features; the testkit package alone builds protocol 4)). The tests now wait
  until their nodes hold the generation
  ([#96](https://github.com/akam1o/arca-lake/pull/96)); the product
  window stays open.
- **Impact:** Low. An eviction in that window removes the placement and
  leaves the copy for reconciliation; GC and reconciliation retry.
  Normally milliseconds, longer with a slow or unreachable node.
- **Scope:** open the local fence only after the push (or once the
  nodes report `G`), without delaying the close path.
- **Acceptance:** no delete of the leader carries `G` before the nodes
  it goes to hold `G`; the close is not delayed.
- **Tests:** a leader whose pushes are held: its evict and GC deletes
  wait (none refused by a node); `evict_fence` phase 2 without its
  `DeleteShard` hold.
- **Dependencies:** ADR-0023 review (fence logic).

### E2. A fence closing during an evict pass

**Addressed** (post-0.2.1 follow-up E2, [#100](https://github.com/akam1o/arca-lake/pull/100)): the evict pass checks
this process's fence before each eviction and ends at the first close it
sees (or a reopen under a generation not yet pushed to every node),
removing no further placement (`evict_tier`; with #99 a pass also
waits for the first round of pushes of a generation). An eviction starts with that check and
commits with its placement's removal transaction. Not atomic: a close
between an entry's check and its commit is not seen by that entry, so at
most that one placement is removed after a close, its delete failing
locally and its copy left to cache reconciliation. Atomicity would need
the fence in the removal transaction (a metadata change), not made.
A pass stopped so is counted in `arca_controller_evict_stopped_passes_total`.
Tests: `evict_fence::an_evict_pass_removes_no_placement_after_a_close`,
`a_close_between_check_and_removal_costs_at_most_that_placement` (a hook
between check and removal) and
`a_reopen_during_a_pass_stops_it_until_the_round_ends`.

- **Evidence:** the evict pass checks this process's fence once, at its
  start (#90). A close during the pass (a cluster phase change, a store
  trip) makes the remaining deletes of the pass fail locally after their
  placements were removed.
- **Impact:** Low: at most one pass's evictions leave copies for
  reconciliation.
- **Scope:** check the fence per placement before removing it (the
  delete can still fail after the check; that stays fail-closed).
- **Acceptance:** after a close, no further placement is removed in the
  pass.
- **Tests:** a pass whose fence is closed after its first eviction
  (fault hook): the rest of the tier stays placed.
- **Dependencies:** none.

### E3. Placements removed before their copies are deleted

**Addressed after 0.2.1** by
[#98](https://github.com/akam1o/arca-lake/pull/98) (not in the
published 0.2.1): the placement still goes first, so a bad copy is never served
again. Cache repair now removes the placement of an unreadable cached
chunk only while it is still the copy it read (same group, group epoch
and population time, read before its shards), and then deletes that
copy's remaining shards by the tokens taken with the removal, at the
group's current epoch; a gateway's invalidation likewise removes only
the placement its reader read. A copy populated or written under the
same key since is neither removed nor deleted (conditional deletes,
R-73). A copy of which any shard is not confirmed deleted (a delete
refused or failed, not sent for want of a token, an address or the
group, or a newer record found under the key) is logged and counted
once per copy in the new `arca_gateway_cache_cleanup_left_total` and
`arca_controller_cleanup_left_total`, and left to cache reconciliation,
which removes it once no placement names it. No new queue, no format,
protocol or schema change. Both delete at the group's current epoch
(`max` of the copy's and the group's), so a member replacement since the
copy was written does not get the delete refused as stale. Residuals:

- **Same-millisecond identity:** a copy is identified by its placement
  (group, group epoch, population time in milliseconds). Two
  populations of the same chunk in one group within the same
  millisecond, with a removal in between, are not told apart; a stale
  removal then takes the newer placement and deletes that copy by its
  own tokens (never served bad, repopulated on the next read). Cache
  repair could compare the stored token tuples (the copy's per-shard
  store epoch and sequence, read with the placement before its shards)
  instead, at the cost of one more metadata read per repaired chunk; not
  done here.
- **Invalidation task ends early:** the gateway runs an invalidation in
  a spawned task. A task that ends (a process exit, a panic) after the
  placement removal and before the deletes leaves the copy unreferenced
  and **not counted** in `arca_gateway_cache_cleanup_left_total`; cache
  reconciliation removes it like any other orphan. The same holds for
  any process that stops between a removal and its deletes (an
  eviction, a cache repair).

- **Evidence:** cache invalidation (`invalidate` in
  `crates/tiering/src/cache.rs`) removes the placement and then deletes
  the copies; a refused delete (fence not open, a node's check) leaves
  them. Cache repair (`crates/controller/src/repair.rs`, around line
  1089) removes the placement of an unreadable cached chunk without
  deleting its remaining shards at all.
- **Impact:** Low: orphans until cache reconciliation. Both removals are
  wanted (a corrupt or unreadable copy must stop being served), so they
  are not gated on the fence.
- **Scope:** delete what can be deleted after the removal (repair), and
  count what is left; or document the orphans as expected.
- **Acceptance:** orphans from these paths counted or removed; no copy
  served after its placement is removed.
- **Tests:** cache repair of a chunk with fewer than `k` readable
  shards: the leftover shards are deleted or counted.
- **Dependencies:** none.

### E4. A restarted node refuses deletes until the leader's next fence push

From the post-0.2.1 hardening runs (B1 attempt `b1-3`, an observation
outside the judged cases; `docs/verification/post-0.2.1-hardening.md`
§ Results, B1). Low, docs and operations.

**Status:** the message and the documentation are addressed by
[#97](https://github.com/akam1o/arca-lake/pull/97) (the refusal ends with `no rejoin lease
since the node's start (awaiting the leader's fence push)`; metric help
and the [operations guide](../guide/operations.md#delete-refusals-after-a-storage-node-restart);
testkit test `delete_fence::a_restarted_node_refuses_deletes_until_the_leaders_first_push`).
The window is about one health interval when the leader and network
are healthy, not a guaranteed bound. **Not done:** an immediate fence
push when a restarted node reports. Design cautions for whoever takes it
up:

- the push must stay the normal health-pass push (the leader's own open
  generation, its opener and incarnation, only after its first full
  round of reports); a shortcut that pushes on any report could renew a
  lease for a generation that is not the leader's (a restored or former
  leader's), which ADR-0024 forbids;
- "a node reports" needs a trigger the leader sees: today the leader
  only learns the node's state from its own `Health` call, so a push
  "on report" is really an extra out-of-pass `Health` to that node,
  which must not race the pass's close path (a close must never be
  overtaken by a late open push);
- it shortens the window, it does not bound it: an unreachable leader
  or a partition keeps the node closed whatever the trigger.

- **Evidence:** a storage node keeps its rejoin lease in memory only
  (`open_until` in `crates/storage-node/src/cluster.rs`, around line 89;
  `lease_live`). After a restart it holds its open generation from disk
  but no lease, so `check_delete_fence`
  (`crates/storage-node/src/service.rs`) refuses every delete, also one
  that carries that same generation, until the leader's next push of it
  (about one `--health-interval-secs` when the leader and network are
  healthy; not a guaranteed bound). In `b1-3`, 10 s after the cache
  node's restart, with a 60 s health interval, it refused four of the
  gateway's cache deletes with `delete fence: node holds generation 13
  (open), request carries 13`.
- **Impact:** Low. It fails closed as designed (ADR-0024 § Rejoin fence:
  "A start begins without a lease"). But `*_cleanup_refused_total` rises
  and copies are left for reconciliation. With "node holds generation G
  (open), request carries G" in the warning, this can read like a fence
  fault.
- **Scope:** document it where operators look:
  - the help of the cleanup-refused metrics
    (`crates/common/src/metrics-registry.tsv`) and the operations guide,
    with a pointer to ADR-0024;
  - the refusal message itself could say "no lease since the node's
    start".
  - Optionally, evaluate pushing the fence as soon as a restarted node
    reports (its `Health` answer shows no lease), instead of waiting for
    the next health pass.
- **Acceptance:** the window is documented with its bound and its
  metric signature. If the push is evaluated, the decision is recorded.
- **Tests:** a testkit test that restarts a node and measures the refusal
  window: deletes carrying the open generation are refused from the
  start until the first push, and admitted after it. The bound is one
  health interval (or the shorter one, if the push on report is done).
- **Dependencies:** none (ADR-0024 is the reference; ADR-0037 is shard
  write ownership, not this).

## Release procedure

### P1. Archive reproducibility by two independent builds

**Addressed in 0.2.1** by [#75](https://github.com/akam1o/arca-lake/pull/75) (merge `080489a`): deterministic packaging and the two-build procedure; the check itself is made on the 0.2.1 candidate ([0.2.1 readiness](0.2.1-readiness.md)).

- **Evidence:** 0.2.0 was built once; reproducibility is Not run in the
  [readiness](0.2.0-readiness.md#candidate) (0.1.0's archive was
  reproduced with the same script).
- **Impact:** without a second build, nobody can show that the published
  binary follows from the tagged source alone.
- **Scope:** for the next release candidate, two builds of the candidate
  commit with `deploy/release/package.sh`, in different directories and
  fresh target directories, preferably on different hosts, before the
  candidate is tested.
- **Acceptance:** both archives byte-identical (same archive and binary
  sha256), recorded in the readiness tracker as Passed; any difference
  explained and fixed before the candidate is judged, or recorded as
  Failed.
- **Tests:** none in CI (the archive build is not a CI job); the check is
  the two digests.
- **Dependencies:** disk space for two release builds on the build hosts
  (about 160 MB binary plus target directories), within the host rules.

### P2. Dated changelog and release wording in the candidate commit

**Addressed in 0.2.1** by [#75](https://github.com/akam1o/arca-lake/pull/75) (merge `080489a`): `changelog_check.py` and the procedure in [building](building.md) ([0.2.1 readiness](0.2.1-readiness.md)). **Met at 0.2.1:** the published 0.2.1 archive's `CHANGELOG.md` names `## [0.2.1] - 2026-11-30`, with no TBD or "in preparation" wording, checked after the download ([publication](0.2.1-readiness.md#publication)).

- **Evidence:** the 0.2.0 archive's `CHANGELOG.md` says "[0.2.0] - TBD"
  and "in preparation" (checked after the download,
  [publication](0.2.0-readiness.md#publication)); the dated entry and the
  final records landed on main after the tag (#73).
- **Impact:** a reader of the archive sees an undated, "in preparation"
  release; the archive and main disagree on the release record.
- **Scope:** a release procedure change: the candidate commit carries the
  changelog entry with its planned release date and publish-ready
  wording ("pre-release"; not "in preparation", and not "published"
  either: the publication state lands after the tag), and a moved date
  is an explicit choice between a new candidate and keeping the date;
  only the publication state and the verification results that need the
  candidate itself land after the tag. Write the step into
  [building](building.md) or the
  [release checklist](experimental-checklist.md).
- **Acceptance:** the procedure document states the step; at the next
  release the archive's `CHANGELOG.md` names the release with its date,
  checked by the download-and-compare step after publication.
- **Tests:** a docs check is possible (for example the packaging script
  refusing a `TBD` date in the changelog entry of the version it
  packages); if added, a test of the script with a `TBD` entry.
- **Dependencies:** a fixed date before the candidate build, or the
  acceptance of rebuilding the candidate when it moves.

## R-110 next step

**Status:** the 0.2.0 campaign used **3 of 3** allowed main runs (run 1
Inconclusive, run 2 not judged, run 3 Passed;
[results](../verification/0.2.0-r110-results.md)). Any further R-110 run
needs a **new plan and a new approval**; this section is neither, and it
implies no new budget of runs, host time or load.

Run 3 verified the small-allotment step only (C1a to C5 on four 1 GiB
nodes, every process on HOST_B, a small live set). Not verified: object
scale, a real full file system or `ENOSPC`, larger allotments, more
hosts, long runs, an independent physical host failure (the three test
hosts are VMs on one virtualisation host), physical devices, more than
one FoundationDB process.

### Measured in run 3 (`r110-020-3-20261128T175812Z`)

From its `result.json`, `events.jsonl`, `timeline.json`, the load's
`status.json` and `samples.json` (9,053 samples, one round every 15 s):

| Quantity | Run 3 | Plan limit |
| --- | --- | --- |
| Wall time | 3 h 26 min; stages 1–7: 0.1, 2.6, 20.8, 25.9, 41.1, 90.0, 25.3 min | 7.5 h; stage maxima 30, 30, 60, 60, 60, 100, 60 min |
| HTTP attempts | 35,895 | 70,000 |
| Logical bytes written | 3.21 GB (3,213,361,152 B) | 5 GiB |
| Fill rate | 4,000 PUTs of 256 KiB in 391.9 s (10.2 PUT/s at concurrency 4) | 20 requests/s, burst 5 |
| Verify rate (stage 7) | 12,110 keys in 611.7 s (19.8 keys/s) | as above |
| Live records per node at the refusal | 5,915 on node0 and node1, about 2,800–3,000 on node2 and node3 | live set ≤ 8,000 objects |
| Node allocation at the refusal | node0 and node1: 815 MB allocated, 228 MB reserved, of 1,074 MB; node2 and node3 about 410 MB allocated | allotment 1 GiB |
| Node reserve | 196 MiB per node with no records, 218 MiB at 5,915 live records (about 4 KiB per record: the delete reserve) | — |
| Reclaim backlog | at most 2,661 pending records per node; GC backlog at most 2,661 | — |
| Controller passes (longest single pass) | reclaim 3.8 s, reconcile 0.8 s, scrub 0.7 s, repair 0.5 s, GC 0.4 s | — |
| Node data directories, peak total | 2.45 GB (four nodes) | allotments + 3 GiB |
| HOST_B free space at the preflight | 24.1 GB on the data file system, 52.3 GB on `/` | ≥ 12.2 GiB data, ≥ 3 GiB `/` |
| Evidence on the operator's machine | 77 MB, 109 files; ledger 17.9 MB (about 475 B per attempt), samples 16.4 MB (about 20 KB per round) | — |

Not measured in run 3: per-process memory and CPU (only the watchdog's
host floors, which never triggered), the private FoundationDB's data
size, and client latency per background pass.

One observation for the next plan, not a finding: node0 and node1 held
about twice the records of node2 and node3 (each object had a record on
both), so the busiest nodes reached the admission boundary at about
76 % allocated while the others stayed below 40 %. A plan that sizes the
fill by the cluster's total allotment must size it by the busiest node.

### Estimate for the second step (small objects, record-bound)

The [retest plan](../verification/phase-4.1-r110-retest-plan.md) §3
names a second step at a larger object count with small objects, where
the delete reserve dominates. Estimated from run 3's reserve figures and
the R-111 measurement (about 8 KiB of node capacity per small record: a
4 KiB-aligned record and a 4 KiB tombstone reserve); these are
estimates, not measurements:

- **Objects to reach the boundary** with 1 GiB allotments and the run 3
  layout: about (1 GiB − 196 MiB) / 8 KiB ≈ 10⁵ records on the busiest
  node, so about 10⁵ objects (one record of each on the busiest node, as
  in run 3).
- **Live set:** about 10⁵ objects, about 12 times the plan's limit of
  8,000.
- **Attempts:** fill about 10⁵; deletes for D1, the drain and its tail
  about 7 × 10⁴ (run 3 deleted 3,906 objects: 1,000 for D1, 2,661 in
  the drain, 245 probe keys of stage 5; against 5,662 acknowledged fill PUTs:
  4,000 for L0, 1 baseline object, 1,659 until the refusal and 2
  acknowledged during the hold, plus the 245 probe PUTs; from the load's
  `status.json`); churn
  about 10⁴ (1 per second for 5,400 s, as in run 3); verify about
  1.2 × 10⁵ keys: about 3 × 10⁵ attempts, **about 4 times the 70,000
  limit**.
- **Time at the current request limit** (20 per second; run 3 reached
  10 to 20 per second): fill 1.4–2.8 h, deletes about 1 h, churn 1.5 h,
  verify about 1.7 h, the holds and settle waits about 1 h, plus a scrub
  of 10⁵ objects (not measured): about 7–8 h or more, at or above the
  7.5 h run limit.
- **Evidence:** about 140 MB of ledger and about 50 MB of samples for a
  10 h run; well within the operator's machine.
- **Disk:** node directories stay within the allotments (4 GiB); the
  private FoundationDB's size for 10⁵ objects must be measured in a
  rehearsal before the limit for the test directories is set.
- **Smaller allotments** (the plan allows 768 MiB) lower the object count
  by about a quarter, but the base reserve then takes a larger share and
  the step is less record-bound.

The object scale of R-110 (10⁶ objects) is a different order: 10⁶ PUTs
and 10⁶ verify reads at 20 per second take about 14 h each, about 30
times the attempt limit. It is not an extension of run 3 and needs its
own load design (rate, concurrency, gateways, hosts).

### Test-plan outline (for a new plan, not approved)

1. **Plan and approval first:** a new plan document with its own limits
   (attempts, run time, stage maxima, test-directory bound) derived from
   the estimate above and stated before any run; a new approval by the
   maintainer; a new campaign identifier and run ledger. The 0.2.0
   campaign's approvals and runs are not reused.
2. **Rehearsal without a judged run:** measure on the release binary the
   fill rate of small objects, the private FoundationDB's size and the
   scrub's time at the target object count, and per-process memory
   (add per-process RSS and CPU sampling to the sampler); set the
   limits from these before the judged run.
3. **Criteria:** C1a to C5 of plan version 3 unchanged in meaning
   (refusal with GC and reclaim progress, D1 reclaimed, space returned,
   admission recovered, steady state, integrity with the scrub classes),
   with the fill sized by the busiest node; no criterion loosened from
   run 3's values.
4. **Placement:** as run 3 (every test process on HOST_B, HOST_A and
   HOST_C read only) unless the plan states otherwise; more hosts or a
   real full file system are separate steps with their own plans.
5. **Stop rules and evidence:** the 0.2.0 plan's watchdog, guard and
   sentinel rules and evidence-before-teardown (#54, #69) unchanged.
6. **What it would not verify:** object scale (10⁶), a real `ENOSPC`,
   physical devices, independent physical host failure, long runs; R-110
   stays open after a pass of this step too.
