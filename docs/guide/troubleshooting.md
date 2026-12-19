# Troubleshooting

Runbooks are in [RFC-013 §10](../rfcs/RFC-013-operations-guide.md); each
alert names its section.

| Symptom | First check | Runbook |
| --- | --- | --- |
| Writes fail with `503 SlowDown` | `admin check-config`; `arca_controller_backpressure_state`; the leader's "write admission state changed" log line | §10.11 |
| Every request `503 ServiceUnavailable` | cluster state (`admin status`), FoundationDB availability | §10.1, §10.6c |
| PUT slow, GET fine | `arca_gateway_put_phase_seconds`, node group-commit latency | §10.2 |
| GET slow | `arca_gateway_get_phase_seconds`, cache fallback and node RPC retries | §10.2 |
| GC backlog growing | `arca_controller_gc_backlog*`, `_gc_stage_seconds` | §10.10 |
| Repair stuck | group state, `arca_controller_groups_repairing` | §10.5 |
| Unrecoverable stripe | `admin integrity status` | §10.6 |
| Node refuses writes: epoch rejected | group epochs | §10.7 |
| Certificate errors | TLS metrics, reload logs | §10.8 |
| Storage node memory | `arca_node_process_memory_bytes` | §10.9 |
| One group of a tier much fuller than the others | `admin check-config` (group rooms), `arca_controller_rebalance_*`, `admin rebalance status` | RFC-008 §6.10 |
| `check-config` reports nodes sharing a file system | give each node its own file system, or `--capacity-bytes` allotments that fit | §6, R-80 |
| GC or reconciliation deletes nothing; "delete fence" refusals in logs | `admin delete-fence status`, `arca_controller_delete_fence_nodes_stale`, `arca_node_delete_fence_*` | §10.12 |

If the GC backlog grows, check controller logs for `invalid retired
chunk key` or `misplaced retired chunk`. These indicate a malformed
chunk key or an ID that does not match its generation and index. GC
rejects that generation before sending shard deletes. Other generations
in the same batch may already have been collected. Preserve the logs
and metadata for investigation. Do not delete the named shards by hand:
the record may point to a live version. Shortening the grace period or
rerunning a cache fill cannot fix the mismatch.

For a slow GET, compare `arca_gateway_get_phase_seconds` by `phase`.
`describe` covers manifest lookup, conditions and part selection.
For regular objects with at most 64 declared chunks, `describe` also
reads the routing version with the manifest. `map` compares that
version with the local map and includes any refresh. For pointers up
to 4 MiB, `describe` starts bounded chunk and placement scans with
the header read. For ordinary objects each full 65-row window requires
a check for further rows after its last key in the same transaction.
For more than 64 declared chunks and for multipart
objects `map` still reads the version separately. Compare
both phases together across builds. `chunk` times
one chunk read inside its task, including cache or durable access,
retries, fallback and integrity checks. It is not pure RPC time. It
excludes scheduling before the task starts, lazy multipart page lookup
and sending the response. Chunk reads can overlap. A phase that returns
an error counts, but a cancelled task that never returns does not.
HEAD and direct staging checks do not contribute. Compare counts
before interpreting sums: an empty GET can have no chunk observation
and a short range can cross two chunks.

`arca_gateway_degraded_reads_total` counts successful durable chunk
reads that needed recovery, not S3 requests or individual missing
shards. For example, a single GET spanning two chunks can increment
the counter twice when one data member is offline. Check member health
and repair progress even if the client received the expected bytes.

For a slow PUT, compare `arca_gateway_put_phase_seconds` by `phase`.
`begin_put` times opening the generation in metadata before streaming
the body, including calls that return an error. `shard_write` measures
storage writes per chunk, `append` measures metadata batches, and
`commit` includes waiting for the commit turn. The phases have different
observation counts; do not add their p95s to estimate request latency.

If `begin_put` rises, compare `arca_gateway_begin_put_commit_seconds`
with `arca_gateway_put_phase_seconds{phase="begin_put"}`. The first
is **inside** the second. It totals time awaiting the opening transaction's
commit calls, including retries, once per returned `begin_put`. A failed
lookup that never reaches commit contributes zero. This is separate
from `phase="commit"`, which publishes the completed object.
For a quiet interval with matching count deltas, subtract the two
sum deltas to estimate time outside opening commits, including metadata
reads and preparing mutations. Do not subtract histogram percentiles.

For `append`, `arca_gateway_append_commit_seconds` measures commit
wait inside each successful append call. A call can span several
transactions when the manifest batch exceeds the store's size budget.
It includes all of their commit attempts, even after a lost reply.
`staging-load.py` reports `append_commit` and the residual `append_other`
when available. Both are already included in `append`. Older traces
without the nested timer cannot separate the two.

If `begin_put`, `append` and `commit` rise together while `shard_write`
stays flat, check FoundationDB commit probes, transaction conflicts and
disk flush times on the database host over the same interval. Separate
client queueing from time after dispatch. In a [controlled run](../../benchmarks/reports/2026-12-15-reader-window.md#separate-virtual-disk),
120 requests missed the schedule but only 30 took longer than the
request period after dispatch. Database health remained green.

If `shard_write` also rises, check whether the storage and metadata
paths share a device or host. For the staging smoke with
`STAGE_PRESSURE=1`, compare `pressure.block` in `churn.json` across
adjacent intervals, especially write and flush counts alongside their
accumulated times. `pressure.stall_pct.io_full` covers the whole host.
In `staging-load.py --verify-tails RUN_DIRECTORY`, `mean_phase_delta_us`
compares per-PUT means, and `fdb_disk_peak` summarizes the entire run,
including setup. None of these counters identifies the writer.

Check `fdb_capacity.trace_files` before interpreting a zero warning
count. `fdb_latency_peaks` shows the largest reported p95 window for
commit, read-version and sync latency separately. A window can end
before the last requests. For per-request evidence, use a diagnostic
`STAGE_PUT_PROFILE=1` run and inspect `tails.put.opening_deltas` by
command overlap. These are sums of signed differences from matching
control slots, in nanoseconds. Divide by the group's nonzero `count`
for a mean. The profile has no p95 verdict.

For GETs, `tails.get.gateway_deltas.running` and `not_running` split
requests by whether a verification command was running when the GET
started. The `over_running` and `over_not_running` groups use the
same split for requests above the paired limit. A command starting
mid-request counts as overlap but does not change the start state.
The interval after stdout and before command completion still counts
as running. Compare `phases_ns.describe` with `wall_ns` and divide
each by that group's `count` when nonzero.

For a local staging trace, check `fdb_alignment.usable` before
comparing `disk_peaks` across phases. A whole-run `peak_position`
of `boundary_or_gap` cannot be assigned to a single phase. A missing
peak is not zero I/O. Older traces lack clock anchors and report
`fdb_alignment: null`. Use the original monotonic samples for deadlines.
To locate a disk peak, subtract the first phase's first `due` from
both request timestamps. Compare the resulting interval with
`peak_interior_ns` or `disk_peaks[].interior_ns`. Both use that same
origin, including in later phases. Only count fully contained requests.

`gateway_transactions` in a new verification report shows changes in
gateway metadata attempts, conflicts, retries after an unknown commit
and exhausted retry budgets. With profiling, `attempts_by_slot` and
`retry_slots` cover successive scrapes up to each PUT/GET pair's end;
`after_last` covers the final scrape gap. These are process counters:
they include background work and cannot identify an individual PUT.
The controller and separate staging CLI have their own processes.
Older reports without these counters do not establish zero retries.

For a fixed verification run, `--verify-tails` includes
`comparisons[].tails.{put,get}.outside_minimum` when commands ran.
With 120 requests, the p95 rule allows six above the limit. If nine
requests outside all staging commands exceeded the limit, at least
three of those requests would need to get faster even if every
overlapping request met the limit. `count` gives that minimum and
`reduction_ns` sums the smallest corresponding excesses, holding the
control and command windows fixed. Zero does not establish causation.
Use the original p95 verdict and deadline counts for acceptance.

`rank_reduction` asks how much faster one side would have to be to
reverse just this PUT or GET comparison. For a miss, `side=test`:
shorten requests to reach the original limit. For a pass,
`side=baseline`: shorten control requests until the test would strictly
exceed 105% of control p95. `slots` lists the cheapest changes first
(ties by index), `target_ns` is the new duration for those slots, and
`reduction_ns` is their total saving. The other side stays fixed.
`null` means no positive duration can reverse the comparison.

For misses with HTTP timing, `http_cover_ns` compares those slots
with their corresponding control slots. Each component gets credit
only for time above its control value, capped at the saving needed in
that slot. Read the components separately: multiple components may
cover the same saving. These are timing comparisons, not causes or
predictions. No sample, deadline or saved verdict is changed.

`quiet_excess_span` asks a stricter question: did seven requests exceed
the same limit in one interval free of staging commands and their probes?
It lists the seven zero-based `slots` in the shortest such interval and
its `elapsed_ns`, from the first request start to the last completion.
The slots need not be consecutive. A command between requests breaks
the interval even if it overlaps neither request. `null` means no such
interval was found. A quiet interval does not exclude delayed effects
of earlier work. Nor does it indicate that the host was idle.

For a fixed-cadence profiled run with both transaction timers,
`comparisons[].tails.put.commit_sensitivity` substitutes the control
slot's opening commit wait, append commit wait, or both into each of
the 120 measured PUT durations. It reranks the results against the
original limit. `moved_under` counts requests that went from above
the limit to at or below it. `moved_over` counts the reverse, including
previously fast requests. The calculation holds other timings fixed;
it cannot predict how a change would affect scheduling or later commits.
Use it to choose what to investigate, never as an acceptance result.

`put_lag4[].commit_waits` uses the original durations. It separates the
contributions of opening commit waits, append commit waits and all other
time to the correlation between PUTs four slots apart (500 ms at the
standard cadence). The contributions can be negative and sum to the
wall-time correlation. A null result means a constant series made the
correlation undefined. An absent field means the timers were unavailable.

`deadline_misses` lists late slots by phase, starting at zero. Each
row splits the time from scheduled start to GET completion into:

- `previous_pair_ns`: the previous GET's completion time past this slot's due time.
- `previous_profile_ns`: any further delay until the previous metrics
  observation finished. This includes the gap before the scrape.
- `remaining_delay_ns`: time from readiness to PUT dispatch.
- `put_ns`, `gap_ns`, `get_ns`: the PUT, gap between requests and GET.

These six durations sum to 125 ms plus `excess_ns`. A fast pair can
still miss its deadline when the previous pair runs long.

`deadline_runs` groups consecutive late slots within each phase.
`first` and `last` are inclusive. `peak_slot` is the first slot with
the largest deadline overrun, which may follow the slowest PUT.
Each late slot appears in exactly one list:

- `slow_pair`: PUT through GET completion alone took over 125 ms.
- `dispatch_delay`: that interval fit, but adding `remaining_delay_ns`
  exceeded 125 ms even without previous work.
- `carry_only`: removing the previous pair and profile overhang would
  bring the slot within 125 ms, holding all other durations fixed.

`longest_put` and `longest_get` identify actual requests, each with
its own `cli_overlap_ns` and HTTP breakdown (`null` for older traces).
Overlap excludes probes and time waiting for the prior pair. This is
timing evidence, not attribution. Every late slot still counts.

Check `order_gate` in the run log or in `--verify-tails` output.
`passed` requires both the 5% p95 limits and zero late pairs in this
order. `late_active` and `late_control` distinguish deadlines missed
with and without staging. A slow control can make all ratios look
favorable while failing the deadline requirement. A null gate denotes
a diagnostic run. Check **both** BAAB and ABBA before accepting a build.

For fixed-cadence `--verify-tails` output, `p95_minus_limit_ns` is
the ranked request time minus the control's 5% limit. Positive values
are above the limit. This is a single rank difference, not the sum of
the reductions needed across requests. In an idle AAAA run the usual
comparisons follow ABBA. `idle_reverse` also shows phases 0 versus 1
and 3 versus 2, using the BAAB denominators. Neither direction scores
an idle run or changes the controls used for a real staging run.

## Restore verification reports `no-durable-group`

Check `admin recovery status` for the generation, chunk index and group
ID. The chunk points to a group missing from the restored map or to a
discardable cache group. `have: 0` means verification could not identify
any authoritative members to check. It does not prove that the shard
files are gone. The controller counts the chunk as unreadable and
does not queue a repair against that group.

Keep the cluster in recovery. Compare the restored map and metadata
backup with the recorded placement before following the
[recovery procedure](../rfcs/RFC-013-operations-guide.md). A cache
fill cannot establish a durable placement.

For `profile-mismatch`, compare the chunk and group coding scheme,
data and parity counts, and the number of members in the group.
Check that every member has a distinct node ID. The
controller cannot infer which coding parameters are correct from a
shard listing. It counts the chunk as unreadable and skips automatic
repair during verification, even if all members answered.

If recovery reports `group epoch exhausted`, the highest epoch in
metadata or on a responding member is already at the maximum. Recovery
cannot fence earlier writers by advancing it. Keep the cluster in
`Restoring` and compare the backup with the members' recorded epochs.
Do not lower a counter or clear an outstanding membership intent to
force the restore through.

## Restore or upgrade reports `invalid compatibility counter`

Check the schema, schema-write, format-write and incarnation sequence
records in a consistent metadata backup. A present value must be an
eight-byte little-endian integer. A malformed value is not evidence
that the cluster is new. Keep the restore marker and progress records,
and compare the sequence with the storage nodes' observations before
retrying recovery. Resetting a counter to zero can make a newer
incarnation look older than one the nodes have already accepted.

## `admin status` reports incomplete status

Check the exit code before interpreting missing lines. If a section
cannot be read, `admin status` names the section on standard error,
prints the available sections and exits unsuccessfully. An absent
`replace group` or `repair group` line in that output does not show
that the request or repair has finished. Recheck metadata availability
and controller logs. If a repair status names the wrong group, preserve
the records for investigation before attempting another member move.

## A member replacement remains pending

Compare the `replace group` line in `admin status` with the group's
current member list. Check `admin node list` for a draining, removed
or quarantined target and `admin group check` for failure-domain
conflicts. If a device was withdrawn after selection, the controller
can finish advancing the epoch without changing membership. The
request can remain pending until an eligible device is available.

To withdraw a pending request, use `admin replace-member --group G
--index I --cancel`. If you supply `--node N`, the request must name
that exact destination. A request that lets the controller choose the
target has no explicit destination. Cancellation does not undo a
rebuild already underway. After a lost reply, check the current request
before retrying: another operator may have requested the same slot.

## Repair stops on a capacity reservation error

`inconsistent capacity reservation` means the reservation names a
different node or group than its key, or records more bytes written
than reserved. `capacity reservation total overflow` means the pending
bytes cannot be represented in the node's accounting. Compare the
reservation with the group membership, slot, epoch and open replacement
intent in a consistent metadata backup. Keep the records for diagnosis.
Clearing them can make space promised to a repair appear available to
another move. These reservations cover member moves, not dataset staging.

## Dataset staging stops before it reports progress

Check the process exit status and stderr before parsing stdout. A
preflight rejection can leave stdout empty. `dataset exceeds --max-bytes`
refers to the logical sizes of distinct retained versions. `dataset
exceeds --max-chunks` includes chunks in every multipart part. Check
the same manifest with `admin dataset-plan` and review the job budget.
Changing the tier capacity cannot fix these limits.

`staging preflight failed: inconsistent retained metadata` means the
traversal encountered malformed records or a missing generation and a
second read still found the requested root version. Check the manifest
records, multipart parts and cache placements for that version. Raising
the limits will not repair them. If the binding disappeared instead,
the CLI reports `version no longer retained`.

If a versioned GET fails with a chunk layout error, check the original
version using `admin integrity verify-object` with `--decode`. Shard
checks alone do not establish that the recorded offsets tile the object.
Multipart GET reads parts lazily: a body error after successful headers
is a failed read. After metadata recovery, retry the original version
and verify the complete body before using it.

If stderr ends with `metadata locked`, wait for recovery and confirm
the active cluster. The lock may have occurred while opening the cluster,
reading the staging context, resolving a batch of version IDs, checking
chunks or refreshing the map. During read-back the same condition appears as `check_failed`
with `check_reason: "metadata_locked"`. Even if a shard returned data,
the current version does not count until its metadata check succeeds.
Rerun `verify` with the original version IDs and full budget. See the
[tiering guide](tiering.md) for handling missing copies and uncertain
placement commits.

## Cache population appears stuck

`arca_gateway_population_queue_queued` counts jobs waiting for a
gateway worker. Once a worker takes a job it may still yield to reads
or wait for node permits. Compare `arca_gateway_population_queue_enqueued_total`
with `arca_gateway_population_queue_completed_total` while the gateway
is running. Check `arca_gateway_population_queue_dropped_full_total` for
misses that never entered the queue. Completion includes failed attempts,
so a drained queue does not show that the cache is warm.
Use `admin dataset-stage --mode verify` with the
original manifest to check the copies on the intended tier.
