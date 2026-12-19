# Changelog

[0.4.0](https://github.com/akam1o/arca-lake/releases/tag/v0.4.0) was
published on 2026-12-19 as an experimental pre-release for evaluation and
development; its entry and archive name the planned date, 2026-12-20.
[0.3.0](https://github.com/akam1o/arca-lake/releases/tag/v0.3.0) was
published on 2026-12-15 as an experimental pre-release.
0.2.1, a maintenance release of the experimental 0.2 line, was
published as a pre-release on 2026-11-30 (2026-11-29 23:15 UTC): fixes
on 0.2.0 with no format, protocol or schema change. 0.2.0, the second
experimental release, was published on 2026-11-29; 0.1.0, the first, on
2026-11-23.
This page summarizes what each release contains and the changes that affect users
and operators. Detailed implementation history is preserved in the
[development archive](docs/archive/README.md). The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) (0.x: any minor version may
break compatibility).

## [Unreleased]

## [0.4.0] - 2026-12-20

Experimental pre-release. See the [release notes](docs/release/0.4.0-release-notes.md)
for the staging workflow, compatibility notes and verification limits.
Staging still raises foreground GET and PUT p95 beyond the 5% target on
the test VMs. Long-duration operation and space recovery under
sustained admission refusal (R-110) remain unverified.

### Added

- Experimental [`admin dataset-stage`](docs/guide/tiering.md#stage-or-verify-a-retained-dataset)
  checks cached copies of explicit retained versions on an existing
  cluster. The default `verify` reads all shards. Explicit `--mode fill`
  can populate gaps subject to admission and capacity checks. The command
  requires admin access and bypasses S3 policy checks. After interruption,
  rerun the original manifest with the full budgets. A successful pass
  does not pin copies or guarantee simultaneous residency.
- `admin dataset-stage --metadata-priority background` runs the job's
  FoundationDB transactions at batch priority with low read priority.
- Gateway histograms for GET phases and time spent committing transactions
  within PUT initiation and chunk append. The commit times are included
  in the corresponding phase durations.

### Changed

- **Gateway library API:** replace `batch.restart(mode);` with
  `batch.restart(mode).await?;`. Both fill modes repeat preflight on
  the original versions. If preflight fails or is cancelled, the previous
  pass retains its progress and budget allocation.
- **Rust callers:** [update exhaustive matches and PUT timing struct
  literals](docs/release/0.4.0-release-notes.md#updating-rust-callers)
  for the new staging mode, cache insertion outcomes, startup policy
  and commit timings.

### Fixed

- Restore verification counts orphan shards toward the presence scan's
  page limit and rejects stripes with only wrong-index shards.
- A stale durable migration could overwrite and then delete the winning
  migration's shards. The controller now checks the committed source
  record when claiming the move, before writing to the target.
- Repair and restore verification reject chunk IDs that disagree with
  metadata keys. An invalid first generation key no longer counts as
  an empty shard prefix or the end of a restore scan.
- Restore verification no longer treats a missing durable group, a
  conflicting coding profile or repeated node IDs as a readable stripe.
  Node and group listings reject records stored under another ID.
- A damaged or reset node or group ID counter can no longer cause
  registration to overwrite a live routing record. Restore and member
  replacement reject exhausted epochs rather than wrapping to zero.
- Completing an interrupted member replacement checks the recorded
  slot and target. Repair accounting rejects misfiled reservations
  and byte totals that overflow.
- A decommission or quarantine record filed under another node's ID
  can no longer authorize removing that node.
- A controller with an old group map no longer clears a newer
  replacement request as completed. It rechecks the request and the
  active member together.
- The controller defers decommissioning when its map lacks the node,
  or when the map or drain record changed during the checks.
- Member replacement rejects targets that started draining, left
  service or lost the selected device after selection. An interrupted
  move of a healthy member cannot use a request for a different target
  to resume.
- Recovery and upgrade refuse malformed incarnation and version
  counters instead of overwriting them. The maximum schema value can
  be reported without overflow.
- `admin replace-member --cancel` checks the requested member index
  and any supplied target node before withdrawing a pending request.
- Repair status must belong to the group named by its key. `admin
  status` reports unreadable sections and exits unsuccessfully.
- Versioned publication rejects counter overflow and a rolled-back
  ordinal that could overwrite retained history.
- Version deletion rejects noncanonical history keys that could
  otherwise direct a delete to another version's record.
- Deleting a version or replacing a suspended null version stops if
  another version of the key still references the data to be retired.
- Deleting the current version checks the previous version before
  making it current. Ambiguous history or inconsistent object metadata
  aborts the deletion.
- The restored version must also sit below the deleted current version
  in the history order. A write in a suspended bucket stops if damaged
  metadata would queue the version being published for GC.
- The metadata API no longer returns a versioned bucket to `Disabled`.
  Writes in an unversioned bucket do not read history, so retained
  versions could have been retired. S3 requests could not set this state.
- GC removes a retired-queue entry left without a matching retiring
  generation and reports it as `stale_entries`, not as collected. Such an
  entry was previously counted again on every pass.
- With a nonzero cache limit, a retained reader's `Fill` rechecks
  usage and version binding when publishing a copy. Ordinary read-through
  population can still exceed the limit under concurrent writes.
- GC checks every retired chunk ID against its generation and index
  before deleting any shards of that generation. A misplaced record
  could previously redirect deletion to a live overwrite. Such a
  generation is left in place and counted as `skipped_referenced`.
- Garbage collection checks the retirement time in the generation header
  before removing multipart references or deleting shards. A stale queue
  timestamp can no longer bypass the grace period.
- Multipart cleanup checks current and historical references to a
  retiring root before draining its parts. A missing part reference
  alone no longer permits cleanup when a version still names that root.
- PUT and UploadPart reject pending lease deadlines that overflow the
  timestamp range. Queue scans include the last representable millisecond.
- A stale early lease index entry no longer blocks expiry of other
  pending writes behind it. GC restores the deadline from the header.
- LRU eviction rechecks the scanned cache placement in the removal
  transaction. A newly pinned, touched or replaced placement is skipped.
  Inconsistent tier or timestamp indexes stop the scan.
- Eviction continues across page boundaries within one millisecond
  and accounts for concurrent fills once before finishing a pass.
- Eviction and generation cleanup reject malformed cache usage or a
  counter smaller than the bytes being removed from that tier. Cleanup
  checks the combined charge for all of the generation's copies per tier.
- Delayed retries of PUT and multipart initiation can no longer reset
  a committed generation or reopen a completed or aborted upload.
- Reads, copies and cleanup reject inconsistent object and multipart
  ownership. Manifest scans detect missing chunks and malformed index
  keys even across page boundaries.
- Multipart expiry scans reject upload records that point to another
  upload. A zero sweep limit returns no candidates, and abort cleanup
  with a zero batch size now terminates.
- Completed multipart cleanup checks root ownership before retiring
  parts. A missing or misdirected root stops cleanup instead of making
  live parts appear unused. Cleanup also distinguishes missing references
  in an incomplete manifest from parts omitted at completion.
- Staging distinguishes an unreadable binding from a confirmed missing
  version during read-back. A failed entry does not advance the verified
  prefix.

## [0.3.0] - 2026-12-15

Experimental pre-release. See the [release notes](docs/release/0.3.0-release-notes.md)
for evaluation instructions and limits. Long-duration operation and space
recovery under sustained admission refusal (R-110) remain unverified.

### Added

- `admin dataset-plan` estimates cache space for explicit retained object
  versions, including multipart inputs. Planning is read-only and does
  not reserve capacity or start a job.
- Experimental gateway library APIs for version-bound cache fills, full
  stripe verification, shared in-process staging budgets and bounded
  reader hints. No automatic lookahead on the ordinary GET path.
- GET byte counters by source, PUT `begin_put` timing and synchronous cache
  fill byte and capacity refusal counters. The controller exposes GC
  queue observations for space recovery diagnostics.

### Fixed

- Anonymous gateways now report the S3 operation in request metrics and
  audit records for requests dispatched to the backend. Previously these
  appeared as `unknown` because anonymous mode skips the access hook.
  Failures before dispatch can still lack an operation name.
- A pin request uses the same resolved generation for filling and pinning,
  even when the key is overwritten. Metadata range scans distinguish
  keys containing escaped NULs from shorter keys sharing their prefix.
- Cache eviction waits for the delete fence (ADR-0023): a new controller
  leader's first eviction passes, before its first round of node reports
  opened its fence, removed the placements of a cache tier above its
  watermark and then could not delete their copies (every delete refused
  locally and counted in `arca_controller_cleanup_refused_total`), which
  were left to cache reconciliation. An eviction pass now removes
  nothing while this process's delete fence is not open, counts itself
  in the new `arca_controller_evict_fenced_passes_total`, keeps the
  cache usage and over-watermark gauges current, and evicts once the
  fence is open. No data was at risk: the copies were unreferenced cache
  copies.
- The controller leader opens a new delete fence generation per node
  (ADR-0023, follow-up E1): it sends a delete or reclaim carrying the
  generation to a node only once that node answered the leader's push
  holding it open. Before, the leader opened the generation locally as
  soon as it recorded it, so deletes sent before the push reached a node
  (milliseconds normally, longer with a slow or unreachable node) were
  refused there ("node holds generation g (open), request carries G"),
  and an eviction left those copies to reconciliation. Now such deletes
  are not sent (GC defers, reconciliation keeps); a node that does not
  answer blocks only its own deletes. Eviction waits until the leader's
  first round of pushes of a generation has ended; after that it evicts
  as before but sends no delete to a member that did not acknowledge,
  counting that copy in `arca_controller_cleanup_left_total` (E3) and
  leaving it to cache reconciliation (one member down does not stop a tier from evicting). A
  close still applies at once to every delete not yet sent, and an
  answer to a push made before a close or under another generation opens
  nothing. No node-side check, protocol or metadata change. Gateways are
  unchanged.
- Cache copies whose placement was removed are deleted where that is
  provably the removed copy, and what is left is counted (E3). Cache
  repair of a cached chunk with fewer than `k` readable shards removed
  its placement and left every remaining shard to cache reconciliation;
  it now deletes them by the removed copy's own delete tokens. Cache
  repair and a gateway's invalidation of a copy found bad remove the
  placement only while it still names the copy that was read, so a
  copy populated since keeps its placement and shards. Both delete at
  the group's current epoch, so a member replacement since the copy was
  written no longer gets the delete refused as stale. The placement
  is still removed before any delete, so a bad copy is never served
  again. New counters `arca_gateway_cache_cleanup_left_total` and
  `arca_controller_cleanup_left_total` count, once per copy, cache
  copies of which a shard was not confirmed deleted (refused, failed,
  not sent, or rewritten since); those stay for reconciliation. No
  format, protocol or schema change.
- A cache eviction pass checks the delete fence before each eviction
  (ADR-0023, follow-up E2): once it sees this process's fence closed
  during the pass (a phase change, a trip, a lost lease), or reopened
  under a generation not yet pushed to every node, it removes no further
  placement and ends. Before, it checked once at its start, and
  the rest of the pass removed placements whose deletes then failed
  locally, the copies left to reconciliation. A close between an
  entry's check and its removal still costs at most that one placement
  (its copy left to reconciliation). Such a pass is counted in the new
  `arca_controller_evict_stopped_passes_total` (and logged);
  `arca_controller_evict_fenced_passes_total` counts the passes fenced at
  their start.

### Changed

- Dependencies `serde`/`serde_core`/`serde_derive` 1.0.229 → 1.0.230 and
  `ecdsa` 0.17.0 → 0.17.1 (the earlier versions were yanked upstream);
  lock file only, no code change.
- Dependency `serde_json` 1.0.154 → 1.0.157 (RUSTSEC-2026-0649,
  RUSTSEC-2026-0650; both need its `raw_value` feature, which nothing in
  the workspace enables); lock file only, no code change.
- Dependency `pin-project-lite` 0.2.17 → 0.2.19 (0.2.14–0.2.18 were
  yanked upstream); lock file only, no code change.
- A storage node's delete-fence refusal now says why, after the
  unchanged `delete fence: node holds generation G (open|closed), request
  carries G at protocol P` part (same `FAILED_PRECONDITION` status):
  `no rejoin lease since the node's start (awaiting the leader's fence
  push)`, `no rejoin lease since the fence was (re)opened (...)`,
  `rejoin lease expired (...)`, `generation mismatch`, `fence closed`,
  `no fence adopted yet` or `protocol below V`. A restarted node refusing deletes that
  carry the generation it holds open, until the leader's next fence push
  (about one health interval when the leader and network are healthy;
  ADR-0024), no longer reads like a fence fault. Behaviour is unchanged:
  no lease is restored and nothing more is admitted. The help of the
  cleanup-refused and node fence-refusal metrics and the operations
  guide describe the window.

## [0.2.1] - 2026-11-30

Maintenance release of the experimental 0.2 line, for evaluation and
development; **not production-ready**. It fixes the tier-move target
choice (a bias towards some groups within one millisecond), extends the
redaction of free-text repair errors, makes the cleanup metrics count
what their names say (with new failure counters and controller
counters), and removes known sources of differences between release
builds and pins the toolchain (the two-build check of this archive is
recorded in the [0.2.1 readiness](docs/release/0.2.1-readiness.md)).
Operators see the narrowed meaning of
`arca_gateway_cache_cleanup_refused_total` and three new counters
(below).

- Artifacts: as for 0.2.0, a Linux x86_64 (glibc) binary built with
  `cargo build --release --locked -p arca-lake --features fdb --target x86_64-unknown-linux-gnu`
  and the pinned Rust 1.99.1, and the source; it needs the FoundationDB
  7.3 client library on every host that runs it.
- Compatibility: unchanged from 0.2.0 on every axis (wire protocol 4,
  accepts 3; metadata schema 5, reads 4–5; metadata record version 2;
  segment format 2, reads 1–2; storage record version 1). No new key,
  record or field.
- Upgrade from 0.2.0: replace the binaries in the documented order
  (storage nodes, controllers with the leader last, gateways); there is
  no finalize, and every process can return to 0.2.0. From 0.1.0: as
  for 0.2.0 ([upgrading from 0.1.0](docs/guide/operations.md#upgrading-from-010-to-020)).

### Changed

- Release build inputs: `rust-toolchain.toml` pins Rust 1.99.1 exactly
  (was the 1.99 channel; 0.2.0 was built with 1.99.1). The release
  archive's top directory is mode 0755 whatever the build host's umask
  (0.2.0's was 0775), and `BUILD-INFO.txt` names the build environment,
  the C compiler and the linker. `deploy/release/package.sh` refuses a
  changelog entry without a date or with preparation wording, and build
  settings from outside the sources ([building](docs/release/building.md)).
- `arca_gateway_cache_cleanup_refused_total` now counts only cache
  cleanup deletes refused by a check (fence, epoch, identity,
  incarnation, protocol, authorization: `FAILED_PRECONDITION` or
  `PERMISSION_DENIED`); in 0.2.0 it also counted deletes that failed
  otherwise. Those are counted in the new
  `arca_gateway_cache_cleanup_failed_total` (any other code: a transport
  error, a timeout, a node out of capacity, an invalid argument, a
  node's internal error). An alert on the refused counter
  no longer fires on network errors; add the failed counter to it to
  keep the 0.2.0 total. The controller exports its own cleanups
  (evictions, partial copies of cache repairs) in the new
  `arca_controller_cleanup_refused_total` and
  `arca_controller_cleanup_failed_total` (ADR-0037 §5, R-117).
- Three-host validation for 0.2.1
  ([plan](docs/verification/0.2.1-three-host-validation.md)): a new
  scenario `upgrade-020` from the published 0.2.0 archive (versioned
  data, the documented upgrade order, a rollback of one node, the leading
  controller and one gateway to 0.2.0 and forward again), and live checks
  of the cleanup counters and of the redaction of repair errors.
- R-110 harness (tooling only, for future runs; F5): the fill reserves
  each new key's live slot under the budget's lock before its PUT
  starts and holds it over the PUT's retries, so the fill no longer
  leaves fewer than `live_headroom` free slots with several workers
  (the flaky `test_the_hold_sends_its_attempts_after_a_fill_to_the_limit`);
  a PUT whose request fails after it was handed to the client keeps its
  slot. The judge never passes C1a or C3a when a hold or probe tick was
  skipped on a full live set, or the count is unknown (Inconclusive;
  [plan §8](docs/verification/0.2.0-r110-plan.md), 2026-11-29). The
  0.2.0 campaign's runs and verdicts are unchanged; no R-110 run was made
  for 0.2.1.

### Fixed

- Tier moves chose the target group from a generation id's low bytes as
  they are, whose lowest bits are UUID v7 counter bits fixed for every
  generation a gateway process made in one millisecond, followed by the
  fixed variant bits. Within one millisecond the choice's residue modulo
  the power-of-two factor of the group count (up to 64) was therefore
  fixed: with 2 groups a burst of writes later moved to one group, with 6
  groups to one of 3; with a group count that is a multiple of 128, half
  of the groups (of 256, three quarters) were never chosen. The choice
  now mixes every byte of the id, as write
  placement already did. A pass after the upgrade may name another group
  for a generation than an older controller did; a generation already in
  the target tier is not moved again.
- A repair task's recorded error (`last_error`) for a message without a
  fixed reason also redacts bare host names (`storage-1.example`, with
  `_` in labels, punycode top-level labels), IPv6 addresses written
  without digits, bracketed addresses with or without a port, `user@`
  names, and addresses inside punctuation, after `=` or `,`, in ASCII
  or typographic quotes or before `'s`, keeping the punctuation;
  abbreviations (`e.g.`), version strings (`v0.2.0`), numbers and file
  names without a path are kept. The rule is a heuristic (`sanitised`
  in `crates/controller/src/integrity.rs`), not a guarantee: a
  single-label host name without a port or `user@` (`localhost`), a
  host whose last label is a listed file extension, a non-ASCII host
  name and forms it does not know are not detected. The fixed reasons,
  the 256-byte bound and the stored type (a string) are unchanged.
- The `epoch rejected` reason is no longer listed for a repair write's
  recorded error: an epoch rejection re-plans the task (`epoch changed
  during repair; re-planned`) and never reached that reason.

### Limitations

As for 0.2.0: experimental; R-110 stays open (one passed run of its
small-allotment step, on 0.2.0); long-duration operation, physical
devices and production-scale load are not verified. See the
[0.2.1 readiness](docs/release/0.2.1-readiness.md),
[known limitations](docs/guide/known-limitations.md) and the
[risk register](docs/architecture/risks.md).

## [0.2.0] - 2026-11-29

Second experimental release (tag `v0.2.0`), for evaluation and
development; **not production-ready**. It closes the misdirected-write and failure-domain
gaps found in the 0.1.0 validation (R-117, R-119), makes scrub tell
retained, in-flight and unclassified shards apart (ADR-0036), fixes the
tiering access reset (R-118) and a repair task dropped during a
migration (R-120), makes concurrent writes to one key take turns
(R-112), verifies `Content-MD5` and the checksums of XML request bodies,
and gives body verification failures S3 client errors. It is the first
release with a supported upgrade predecessor: 0.1.0.

- Artifacts: as for 0.1.0, a Linux x86_64 (glibc) binary built with
  `cargo build --release --locked -p arca-lake --features fdb`, and the
  source; it needs the FoundationDB 7.3 client library on every host
  that runs it ([supported platforms](docs/guide/supported-platforms.md)).
- Compatibility axes: metadata schema 5 (reads 4–5; a new store starts
  at 5, an upgraded one stays at 4 until `admin upgrade finalize`); wire
  protocol 4 (accepts 3), metadata record version 2, segment format 2
  (reads 1–2) and storage record version 1, all unchanged from 0.1.0.
  New protobuf fields are additive and ignored by 0.1.0
  ([versions and compatibility](docs/guide/operations.md#versions-and-compatibility)).
- Upgrade: from 0.1.0 only (stores of schema 3 or below go through 0.1.0
  first); storage nodes, then controllers, then the groups' failure
  domains recorded, then gateways, then the one-way finalize
  ([upgrading from 0.1.0](docs/guide/operations.md#upgrading-from-010-to-020)).
- Contents: the Changed, Security, Fixed and Limitations entries below.

### Changed

- Concurrent writes to one key through a gateway take turns (R-112,
  [ADR-0041](docs/adr/0041-hot-key-commit-queue.md)): PUT, DELETE and
  CompleteMultipartUpload on a key wait for the commit ahead of them
  instead of conflicting until refused, and conflicts with other gateways
  back off with jitter. A wait beyond `--commit-queue-wait-ms` (2 s) or
  more than `--commit-queue-max-waiters` (256) waiting writes is answered
  `503 SlowDown` before any commit attempt (nothing applied).
  `--commit-queue off` restores the previous behaviour. Measured with 64
  writers on one key through four gateways: SlowDown 55 % → under 1 %,
  acknowledged PUT/s 1.6–1.7 ×, acknowledged PUT latency higher (p50
  about 200 → 450 ms, p99 about 0.8 → 1.7 s); 16 keys within 3–6 %
  ([results](docs/verification/0.2.0-hot-key-results.md); measured
  against the 0.1.0 tag, so the gain is of all 0.2.0 changes, the queue
  being its cause by mechanism; an on/off control in one binary confirms
  it: SlowDown 54 % → 0.5–2.6 %, acknowledged PUT/s 1.34–1.59 ×). Every
  DELETE form (single, version-specific, DeleteObjects entries) takes
  the same turn and backoff. No format change.
- Gateway deletes of its own partial cache copies (a population that
  could not write every member) now carry the identity token each node
  acknowledged, read with the cluster state every 2 s, so nodes holding
  an identity no longer refuse them (R-100, R-117 follow-up); gateway
  shard writes carry it too, and so do its invalidations and evictions,
  which delete copies other gateways may have populated (after their
  placement was removed). A cache delete a node still refuses (fence,
  epoch, a token not read yet) is logged and counted in the new
  `arca_gateway_cache_cleanup_refused_total`; the copy is left to
  reconciliation, as before. A repair task's recorded error now names
  the refusal (node schema, incarnation, node, epoch, capacity) after
  the status code; other messages are recorded without addresses or
  paths and at most 256 bytes.
- Scrub: each listed shard is classified from its own evidence (chunk
  record in the group, the node's retirement flag, generation state,
  migration intent; ADR-0036). Records deleted and kept for reclaim are
  reported as `retained`, no longer as unexpected shards; damaged ones
  are still findings of their damage class (`retained_damaged`), not
  queued; shards held by an operation in progress are `in_flight`;
  shards that cannot be classified (0.1.0 storage nodes, which do not
  report retirement, or records changing during the pass) are
  `unclassified` and counted as scrub errors. `admin integrity scrub`
  appends `retained … retained_damaged … in_flight … unclassified …` to
  its line (the `findings [8]` array keeps its length and order); new
  metric `arca_controller_scrub_shard_classes_total{class}`. Additive
  protobuf fields `ShardScrub.retired` and
  `ScrubShardsResponse.retirement_reported`; protocol and metadata
  versions unchanged, no metadata record changed.
- Repair (R-120): a task for a damaged shard of a migration's target
  found before the placement switch is kept while the migration intent
  targets the group and repaired after the switch (it was dropped, and
  the stripe stayed one shard short with an empty queue until a degraded
  read or the next scrub pass). Such a waiting task does not hold
  tiering or rebalancing.
- R-110 harness: the scrub parser reads both line formats; the judge's
  count rule for unexpected shards applies only to timelines of earlier
  binaries; unclassified shards make C5 Inconclusive. A run's files on
  the host (logs, guard and sentinel records, the ledger; not the node
  stores) are saved, checked by sha256 and listed in a manifest before
  any teardown may remove them; an incomplete collection is an evidence
  failure, never a pass, and a process lost to a host reboot (boot id
  changed) is recorded as such, never as stopped. The teardown removes
  nothing unless every stop is confirmed and the collection is complete.
- Three-host validation for 0.2.0
  ([plan and rehearsal](docs/verification/0.2.0-three-host-validation.md)):
  mutual TLS for node RPCs and TLS to FoundationDB, SigV4-signed S3
  requests, new steps for multipart uploads, R-117, R-119, the scrub
  classes and a new node joining, and a separate upgrade scenario from
  the published 0.1.0 archive through the finalize; the new node of step
  8c gets the same allotment as the others, restart windows last at
  least 25 s, and each run records its driver commit
  ([results](docs/verification/0.2.0-three-host-validation.md#summary)).
  The hot-key driver runs the on/off control in one binary and stops a
  campaign when a host is unreachable. The R-110 watchdog records what a
  failed system FoundationDB check saw (diagnostic only).
- Metadata schema 5
  ([ADR-0039](docs/adr/0039-schema-5-and-the-0.1.0-upgrade.md)). 0.2.0
  reads schemas 4 and 5 and initialises new stores at 5. A cluster
  upgraded from 0.1.0 stays at schema 4, with the 0.2.0 protections
  degraded, until `admin upgrade finalize` raises it to 5. After that,
  0.1.0 controllers and gateways refuse to start. The leader quarantines
  0.1.0 storage nodes before pushing them anything, and gateways and the
  controller never count a shard write on them (the node must report
  schema 5 in `Health` and in the write's acknowledgement). Restoring a
  pre-finalize backup does not bring 0.1.0 back. The finalize is refused while any
  0.1.0 (or unknown) process or node takes part.
  `admin status --versions` shows each process's and node's software
  and schema, and whether protections are degraded or mandatory.
  Compatibility impact: no record layout, record version byte, wire
  protocol version or segment format change. Two additive fields,
  `HealthResponse.schema_max` (50) and `PutShardResponse.schema_max`
  (5), are ignored by 0.1.0. Stores of
  schema 3 or below must be upgraded through 0.1.0 first
  ([upgrading from 0.1.0](docs/guide/operations.md#upgrading-from-010-to-020)).

### Security

- Shard write ownership (R-117, ADR-0037): a storage node that has
  adopted no incarnation yet (a new disk its controller has not reached)
  refuses every shard write, so another cluster's gateway at a reused
  address can no longer have its shards stored there and counted
  written. Every shard write now names the node it is for (the
  placement member; `PutShardHeader` fields 7–8, the node id and, from
  the controller, the identity token), and a node holding another
  identity refuses it: a write reaching another node of the same cluster
  is never stored or counted written. Once the cluster is finalized to
  metadata schema 5, nodes also refuse shard writes carrying no
  incarnation or naming no node (a cluster 0.2.0 initialises, at schema 5
  (ADR-0039), is strict from its first write; one upgraded from 0.1.0
  accepts such writes and counts them until the finalize). Nodes turn strict when `upgrade finalize`
  pushes schema 5, before the schema is raised: stop or upgrade tools
  that write shards without an incarnation (0.1.0 `nodebench`) first,
  or their writes fail. Accepted unproven writes are counted and
  reported: new metrics `arca_node_writes_unproven_total`,
  `arca_node_write_ownership_strict` and
  `arca_controller_nodes_write_ownership_lenient`, `HealthResponse`
  fields 47–49 (a capability; no protocol version change), and
  `admin node show` reports the mode. A new incarnation (a recovery or a
  restore) is acknowledged by a node only once no write of the previous
  one can still be stored. `arcabench nodebench` writes with the
  target node's incarnation.

### Fixed

- A group with a chunk no member can rebuild (data-unrecoverable) was
  reported as temporarily blocked after each of its retries (hourly by
  default), and for that time held rebalancing and tiering, until the next
  attempt classified it unrecoverable again (up to the repair backoff,
  10 minutes): the member repair left its cursor past the chunk, so the
  retry resumed after it, rebuilt nothing and failed only its
  completeness check. The cursor no longer passes a chunk the walk could
  not rebuild. The status and `arca_controller_repair_groups` flipped; no
  data was at risk. Affects 0.1.0 and the earlier 0.2.0 candidate.
- A write torn by a crash or a failed write (a full device, an I/O error)
  could make the storage node report a segment as corrupt
  (`corrupt_segments`, "record truncated", at every open from then on)
  instead of discarding the torn bytes; affects 0.1.0. It happened when
  a compaction had published its output under a number above the segment
  being written, or when the store went on after the failed write in a new
  segment. No acknowledged record was lost and the node started; the
  segment was no longer appended to. The segment being written now
  always has the highest number, and a failed write is cut off before its
  segment is sealed. A segment 0.1.0 already reported this way stays
  reported until it is compacted (recovery cannot tell it from a damaged
  segment); its records before the torn bytes are intact. No format
  change (RFC-005 §5.3, §5.5).
- `x-amz-checksum-*` (CRC32, CRC32C, CRC64NVME, SHA1, SHA256) of the XML
  bodies of DeleteObjects, PutBucketPolicy, PutBucketVersioning and
  CreateBucket is verified. Before, it was ignored: a corrupted body was
  applied and answered `200` (current SDKs send CRC32 on DeleteObjects
  instead of `Content-MD5`). A mismatch is now `400 BadDigest`; a
  malformed value, several or repeated checksum headers, an algorithm
  header without its value or naming another algorithm, or an
  `aws-chunked` body on these operations `400 InvalidRequest`; the
  operation is not applied (RFC-007 §5.7).
- A PUT or UploadPart that fails while its body is streamed (a refused
  body, a failed chunk) waits for its chunk placements in flight before
  it is answered, instead of cancelling them: a shard already sent could
  be stored after the error reply, after the write's abort and GC. Such
  shards are still reclaimed by node reconciliation; none appears after
  the reply now. The wait is bounded (5 s, or a third of the lease if
  smaller); past it the placements are aborted as before and counted in
  `arca_gateway_refused_write_settle_timeouts_total`. A request dropped
  by its client now also aborts the placement it was waiting for, which
  kept running before.
- `Content-MD5` is verified. Before, a body that did not match it was
  stored and answered `200` (a false success for a client that asked for
  the check). PutObject and UploadPart (plain and `aws-chunked`, any
  size) and the XML bodies of DeleteObjects, CompleteMultipartUpload,
  PutBucketPolicy, PutBucketVersioning and CreateBucket now answer `400
  BadDigest` on a mismatch and `400 InvalidDigest` for a malformed value;
  nothing is committed (RFC-007 §5.7).
- A signed PUT or UploadPart whose body does not match its
  `x-amz-content-sha256` is answered `400 XAmzContentSHA256Mismatch`, as
  AWS, instead of `500 InternalError`, which SDKs retried as a server
  fault; other body verification failures are client errors too
  (`IncompleteBody`, `SignatureDoesNotMatch` for an `aws-chunked` chunk
  signature, `EntityTooLarge`). Nothing was or is stored. Re-creating a
  bucket one owns is `409 BucketAlreadyOwnedByYou` instead of `409
  BucketAlreadyExists` (still answered for another principal's bucket);
  us-east-1's legacy `200 OK` is not emulated (RFC-007 §5.1.1).
- A group's failure domain is recorded and kept by every member move
  (R-119, [ADR-0038](docs/adr/0038-group-failure-domain-record.md)):
  new groups record their label at creation (new metadata key
  `("al","gdomain",group)`; no version change); auto repair,
  `replace-member`, drains, retargets, the dry-run planner, resumed
  moves and the membership commit use the recorded label, not the
  controller's `--failure-domain`. A group created by 0.1.0 moves no
  member until `admin group set-failure-domain` records its label
  (never inferred). `admin group check` and `admin status` report groups
  with two members in one domain, groups without a record and members
  whose node lacks the label (gauges
  `arca_controller_groups_failure_domain_violations`,
  `arca_controller_groups_failure_domain_unrecorded`); a member without
  the label no longer stops cache-group repair for the whole pass, and
  the reason is shown on the replacement request or drain;
  `register-node` refuses a node without a label its groups need.
  `admin upgrade finalize` to schema 5 waits until every group's domain
  is recorded. **Upgrading from 0.1.0:** once the controllers run 0.2.0,
  run `admin group set-failure-domain --all-unrecorded --label <label>`
  (first with `--dry-run`, which lists the groups) with the label the
  groups were created with; until then no member of those groups is
  moved, including the repair of a failed one (repair reason
  `awaiting-failure-domain`; `admin status` warning and gauge
  `arca_controller_groups_failure_domain_unrecorded_at_risk` for such
  groups with a member down). `set-failure-domain` refuses a label no
  member's node carries (`--force`) and exits 2 when it prints warnings.
  See [operations](docs/guide/operations.md#upgrading-from-010-record-the-groups-failure-domains).

- Automatic tiering no longer consumes a generation's access record
  after a move that did not happen (R-118,
  [ADR-0040](docs/adr/0040-tiering-access-reset-completion.md)): the
  record is reset only once every chunk of the generation is in the
  target tier, a generation moved in part is finished by a later pass,
  and reads recorded while the pass ran are kept. No format change.
- Tests: races and environment assumptions fixed in the restore, node
  lifecycle, delete-fence, capacity (allotments that fit on tmpfs),
  S3 error, hot-key, membership isolation (it waits for the other group's
  move by progress, not a fixed 30 s) and R-110 baseline-probe tests; no assertion was
  removed. The CI upgrade job runs against the published 0.1.0 archive
  (its sha256 and `BUILD-INFO.txt` commit pinned).
- Documentation: corrections to the 0.1.0 record (its readiness tracker,
  the roadmap and an ADR-0033 note); the 0.1.0 Release text was
  corrected to match it.

### Limitations

This remains experimental. Verified on the release binary: the
three-host functional validation (main and upgrade scenarios) and one
passed R-110 run of the small-allotment step; R-110 stays open
([0.2.0 R-110 results](docs/verification/0.2.0-r110-results.md)). A
segment that 0.1.0 reported as corrupt after a torn write stays reported
until it is compacted (see Fixed). The `CHANGELOG.md` inside the release
archive predates this entry's date. See the
[0.2.0 readiness](docs/release/0.2.0-readiness.md),
[known limitations](docs/guide/known-limitations.md) and the
[risk register](docs/architecture/risks.md).

## [0.1.0] - 2026-11-23

First experimental release (tag `v0.1.0`; [0.1.0 release](https://github.com/akam1o/arca-lake/releases/tag/v0.1.0)), for
evaluation and development; **not production-ready**.

- Artifacts: a Linux x86_64 (glibc) binary built with
  `cargo build --release --locked -p arca-lake --features fdb`, and the
  source. It needs the FoundationDB 7.3 client library (`libfdb_c`) on
  every host that runs it. No container image, no crates.io package, no
  macOS, aarch64 or Windows binary
  ([supported platforms](docs/guide/supported-platforms.md)).
- Compatibility axes (separate from the software version): wire
  protocol 4 (accepts 3), metadata schema 4 (reads 3), metadata record
  version 2, segment format 2 (reads 1–2), storage record version 1. A new
  store initialises at schema 4 and segment format 2. 0.1.0 has no
  supported upgrade predecessor: the earlier "releases" named below and
  in CI are pre-release development commits used by the upgrade tests
  ([versions and compatibility](docs/guide/operations.md#versions-and-compatibility)).
- Contents: the Added, Changed, Fixed and Limitations entries below.

### Added

- Distributed object storage with stateless S3 gateways, FoundationDB
  metadata, append-only storage nodes, per-profile erasure coding or
  replication, and failure-domain-aware placement.
- Core bucket and object operations, multipart uploads, versioning,
  conditional requests, range reads, copy operations, and checksums.
  Supported operations and differences from Amazon S3 are tracked in the
  [compatibility guide](docs/guide/s3-compatibility.md).
- Durable storage tiers, automatic promotion and demotion, and independent
  read-through cache tiers with replication or erasure coding, prefetch
  and pinning.
- Controller election, integrity scrubbing, repair, garbage collection,
  capacity admission and backpressure, and fenced recovery with deferred
  reclamation. See [operational requirements](docs/guide/operations.md)
  and [backup and restore](docs/guide/backup-restore.md) for their conditions.
- SigV4 authentication, a credential store and bucket-policy subset,
  service mTLS and role authorization, and FoundationDB TLS guidance.
  See the [security model](docs/guide/security-model.md) for the boundary.
- Operator commands, metrics, alerts, fault-injection and compatibility
  tests, and reproducible benchmark tooling.

### Changed

- Access records use a bounded per-gateway table and one batched flusher.
  The transaction checks generation liveness, unknown commit outcomes are
  not retried, and observable losses are counted. The default mode is
  `--access-records on` (the batched path) with a batch of 128 generations;
  `legacy` retains the earlier path. In the reported VM A/B,
  the FoundationDB commits-per-GET target was met, while GET throughput
  remained 7–14 % below `off` and missed its target. See the
  [ADR-0034 verification report](docs/verification/phase-4.1-adr34.md).
  Recording only where tiering acts (ADR-0034 decision 6) is implemented
  as `admin tiering enable | disable` (ADR-0035, below).
- Metadata schema 4 (ADR-0035): no record layout changes; it gates
  disabling tiering. This build reads schemas 3 and 4, so a store of
  schema 2 is upgraded through a release of schema 3 first, and a
  metadata backup taken at schema 2 is restored with a release of schema
  3 (and finalized there) before this one. After `admin upgrade
  finalize` writes schema 4, earlier releases refuse to start and the
  cluster cannot be downgraded below it.
- A tiering pass that finds another migration of a chunk in flight (for
  example a deposed leader's move) no longer resets the generation's
  access record: it moves nothing, keeps the reads and logs the skip.
  Found by the ADR-0035 integration verification
  ([report](docs/verification/phase-4.1-adr35.md) §7).
- `admin tiering objects --bucket B`: each object's tier and access
  record (read-only). Gateways log each change of their tiering
  observation and of their recording decision (every refresh at debug);
  controllers log who holds the lease when they stand by. The test-only
  `fault-injection` feature also holds a gateway's tiering refresh or a
  controller's tiering move (`ARCA_TEST_FAULT_FILE`; never in a release
  build).
- `admin tiering status | enable | disable | set`: the tiering record,
  the cluster's source of truth for whether tiering acts and its policy
  (ADR-0035). Controllers run tiering from it (their `--tiering-*` flags
  only seed an absent record) once the leader has acknowledged it; moves
  a tiering pass started switch only under the policy that decided them;
  demotion waits for a grace after tiering is enabled
  (`--tiering-clock-skew-secs`). Disabling is refused below schema 4.
  Gateways read the tiering and leader records in their two-second
  refresh and stop recording reads only while tiering is confirmed
  disabled by the current leader (unknown, unacknowledged or stale:
  recorded); `--tiering-lease-skew-ms`, `arca_gateway_access_recording`,
  `arca_gateway_access_unrecorded_total`. The flush applies the record's
  promotion cutoff (`arca_gateway_access_dropped_total{reason="cutoff"}`),
  so read counts from before tiering was last enabled never promote
  (`--access-records legacy` does not apply it). Measured with tiering
  disabled, GET throughput is within the spread of `--access-records off`
  ([ADR-0035 report](docs/verification/phase-4.1-adr35.md) §6). On an upgraded
  cluster with `--tiering-*` flags the first pass seeds the record and
  the next acknowledges it: tiering pauses one interval, then nothing is
  demoted for `demote_after` plus the grace margin and earlier read
  counts do not promote until new reads arrive.
- The gateways' `--access-max-age-ms` is at most 30 s (the flush delay
  the tiering grace allows for); 0 or larger values are lowered, with a
  warning.
- Reconciliation and reclaim judge a listing page in one read-only
  metadata transaction and use bounded parallelism. Rebalancing's settle
  time accounts for the measured reconcile cycle. The capacity-pressure
  criterion remains incomplete; see the
  [ADR-0033 verification report](docs/verification/phase-4.1-adr33.md).
- Benchmark retries use bounded exponential backoff and jitter; rejected
  operations pause before the next attempt. Comparisons must account for
  this change in offered load.
- The dependency advisory exception for indirect `chrono` usage is scoped
  to `RUSTSEC-2026-0543`; its rationale and removal conditions are tracked
  as R-115 in the [risk register](docs/architecture/risks.md).

### Fixed

- A repair task for a chunk whose committed object lives in another
  group (a stray copy left by a write diverted while a member was down)
  is dropped instead of being retried every minute forever with the
  repair queue never empty (R-120; found in the 0.1.0 three-host
  validation).
- Dependency `url` 2.5.9 (with `form_urlencoded` 1.2.3), used through
  the S3 request layer (`s3s`): `url` 2.5.8 and earlier overflow the
  stack in `Url::origin()` on nested `blob:` URLs (RUSTSEC-2026-0592).
- A replacement member (`replace-member`, automatic repair, drain, the
  planner) is never placed in a failure domain the group already uses
  (R-119; found in the 0.1.0 three-host validation, where a 2+1 group on
  three hosts had two members put on one host). Groups changed by an
  earlier replacement are not reported: compare each group's members with
  the nodes' labels in `admin status`. Replacements use the controller's
  `--failure-domain`: keep it the label the groups were created with.
- A storage node that has adopted a cluster incarnation refuses shard
  writes carrying another one (R-117): a gateway or controller of another
  cluster reaching it at a reused address is refused instead of having
  its write stored and counted. A write carrying no incarnation is still
  accepted (unlike a delete), as is any write to a node that has adopted
  none. A node holding another incarnation at
  the cluster's sequence (R-97) now refuses the cluster's shard writes
  too, until the next `recovery begin`.
- PUT, UploadPart, CompleteMultipartUpload and DELETE no longer report a
  later attempt's error as a definite refusal when an earlier commit may
  still apply. The outcome is fenced or reported as unknown; resolved
  versioned PUTs return their own version id, and expired unsealed parts
  are not reported as stored. See the
  [commit-outcome verification](docs/verification/phase-4.1-r112.md).
- Restore tests now restart gateways after restoration and verify that
  old gateways are fenced. The intermittent failure was a test race;
  product fencing behavior was unchanged. See the
  [restore-test investigation](docs/verification/phase-4.1-r113.md).

### Limitations

This remains experimental. Long-duration operation under the current
validation criteria and physical-device power-loss behavior are not
verified. Implementation, measured results and unverified conditions are
separate; see [known limitations](docs/guide/known-limitations.md), the
[risk register](docs/architecture/risks.md) and the
[current roadmap](docs/roadmap/README.md).
