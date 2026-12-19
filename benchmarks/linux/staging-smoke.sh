#!/usr/bin/env bash
# Disposable, loopback-only dataset staging validation. Run from the repo
# root with a Linux --features fdb binary, fdbserver, fdbcli, Python 3,
# curl with --aws-sigv4, and free ports 14740-14742, 14900-1, 14950, 14961-4.
# STAGE_REPAIR=1 adds a spare on 14965 and moves a durable group member.
# STAGE_OUTAGE=1 stops the controller until its published decision expires.
# STAGE_EXPIRY=1 tests expiry between two entries of one CLI invocation.
# STAGE_CANCEL=1 sends SIGTERM after the first placement and retries.
# STAGE_CANCEL=kill sends SIGKILL instead and recovers without a report.
# Add STAGE_OUTAGE=1 to cancellation or expiry to check a stale retry
# and a read-only prefix check before restarting the controller.
# STAGE_MARKER=1 hides both versions behind a delete marker before
# resuming a cancelled or expired pass.
# STAGE_LOAD=1 moves the spare under bounded foreground and staging traffic
# instead of between CLI passes. Requires port 14965.
# STAGE_COLD=1 with STAGE_LOAD=1 starts cold batches only after Repairing.
# STAGE_CHURN=1 runs a separate bounded eviction and latency comparison.
# STAGE_INTERVAL_MS=0..80 sets the minimum entry interval for that comparison.
# STAGE_CONTROL=1 with STAGE_CHURN=1 disables fills in all four phases.
# STAGE_PRESSURE=1 adds per-phase Linux PSI, driver child CPU and, where
# sysfs exposes the run filesystem's block device, its I/O counter deltas.
# STAGE_PUT_PROFILE=1 scrapes PUT and available GET phases after each fixed
# verify foreground pair (diagnostic only).
# STAGE_VERIFY_GROUP=2|3 combines fixed verify manifests (15 or 10 calls, 240 entries).
# STAGE_VERIFY_PROBE=0 omits only the external pre-batch usage CLI for fixed verify.
# STAGE_VERIFY_ORDER=ABBA (default), BAAB or AAAA for fixed verify; A is warm idle.
# STAGE_CADENCE_ORDER=FMMF|MFFM|FNNF|NFFN with AAAA only: fixed 125 ms vs
# alternating ten shorter and ten longer gaps (M: ±25 ms, N: ±1 ms).
# Diagnostic, same 125 ms response budget.
# STAGE_PHASE_STRIDE_MS=16000|16100 with fixed-cadence AAAA only:
# schedule phase starts exactly 16 or 16.1 seconds apart (diagnostic).
# STAGE_SETTLE_SECONDS=45 for ordinary AAAA only: wait after warming
# the cache, before the first occupancy check and timed phase.
# STAGE_SETTLE_PAIRS=360 fills that same 45 s window with checked
# PUT/GET pairs at 125 ms. Their deadlines are reported separately.
# STAGE_KEEPALIVE=1 with STAGE_CHURN=1 uses one signed foreground socket
# (requires botocore and the adjacent three-host-client.py).
# STAGE_FIXED=plan|verify|fill with STAGE_CHURN=1 schedules 30 batches per
# active phase, planning or verifying 4 MiB of warm data or filling cold copies.
# STAGE_FIXED=usage runs only the shared pre-batch cache-usage probe.
# STAGE_FIXED=fill or verify accepts STAGE_INTERVAL_MS=0..40 at the same batch count.
# STAGE_CLI_WORKERS=1|2|4 sets Tokio workers only for timed fixed fill or verify.
# STAGE_CLI_PRIORITY=background passes --metadata-priority background to
# timed fixed fill or verify commands only (gateway and probes unchanged).
# STAGE_CLI_CPUS=0|0-3 runs only timed verify commands under taskset.
# Diagnostic on a four-CPU host; requires group 3, four CLI workers and BAAB/ABBA.
# STAGE_VERIFY_SHIFT_MS=62 shifts group-3 BAAB/ABBA verify commands only.
# Diagnostic only: foreground deadlines stay fixed, no release verdict.
# STAGE_CLI_NICE=0..19 lowers CPU priority only for timed fixed verify commands.
# STAGE_PREFLIGHT=1..8 limits concurrent metadata traversals for fixed fill or verify.
# STAGE_VERIFY_BASELINE_BIN adds a paired warm two-chunk CLI comparison
# to the ordinary recovery smoke. Use only matching report/cluster formats.
# STAGE_FILL_BASELINE_BIN runs the same comparison in explicit fill mode
# instead. No new placements or cleanup attempts are expected.
# STAGE_PLAN_ORDER=ABBA|BAAB with STAGE_FIXED=plan compares all-denied
# plans (A) with full lookups (B), using identical inputs in every phase.
set -euo pipefail
umask 077
export ARCA_BIN="${ARCA_BIN:-$PWD/target/release/arca-lake}"
export TRUST_DOMAIN=stage-test.arca-lake.invalid
export FDB_EXTRA_ARGS="${FDB_EXTRA_ARGS:---memory 1500MiB --cache-memory 256MiB}"
unset ARCA_FDB_INSECURE_PLAINTEXT ARCA_INSECURE_PLAINTEXT ARCA_FDB_CLUSTER_FILE
if [[ ${STAGE_MARKER:-0} != 0 && ( ${STAGE_MARKER} != 1 ||
      ( ${STAGE_CANCEL:-0} == 0 && ${STAGE_EXPIRY:-0} != 1 ) ) ]]; then
  echo 'STAGE_MARKER=1 requires cancellation or expiry' >&2
  exit 2
fi
if [[ ${STAGE_CHURN:-0} == 1 ]]; then
  if [[ ${STAGE_CANCEL:-0} != 0 || ${STAGE_EXPIRY:-0} != 0 || ${STAGE_LOAD:-0} != 0 ||
        ${STAGE_REPAIR:-0} != 0 || ${STAGE_OUTAGE:-0} != 0 || ${STAGE_COLD:-0} != 0 ]]; then
    echo 'STAGE_CHURN conflicts with recovery and repair workloads' >&2
    exit 2
  fi
  python3 -I benchmarks/linux/staging-load.py --check-churn
elif [[ ${STAGE_CHURN:-0} != 0 || -n ${STAGE_VERIFY_SHIFT_MS:-} || -n ${STAGE_CLI_CPUS:-} ||
        -n ${STAGE_CADENCE_ORDER:-} || -n ${STAGE_PHASE_STRIDE_MS:-} ||
        -n ${STAGE_SETTLE_SECONDS:-} || -n ${STAGE_SETTLE_PAIRS:-} || -n ${STAGE_FIXED:-} ||
        -n ${STAGE_VERIFY_ORDER:-} || -n ${STAGE_PLAN_ORDER:-} ]]; then
  echo 'a comparison requires STAGE_CHURN=1' >&2
  exit 2
fi
test -x "$ARCA_BIN"
baseline=${STAGE_VERIFY_BASELINE_BIN:-}
pair_mode=verify
if [[ -n ${STAGE_FILL_BASELINE_BIN:-} ]]; then
  if [[ -n $baseline ]]; then
    echo "select one warm baseline mode" >&2
    exit 2
  fi
  baseline=$STAGE_FILL_BASELINE_BIN
  pair_mode=fill
fi
if [[ -n $baseline ]]; then
  test -x "$baseline"
  if [[ ${STAGE_CANCEL:-0} != 0 || ${STAGE_EXPIRY:-0} == 1 || ${STAGE_CHURN:-0} == 1 ]]; then
    echo "baseline comparison requires the ordinary recovery smoke" >&2
    exit 2
  fi
fi
command -v fdbcli >/dev/null
ports=':(1474[012]|1490[01]|14950|1496[12345]) '
listeners=$(ss -Hlnt)
if grep -Eq "$ports" <<<"$listeners"; then
  echo "staging smoke ports already in use" >&2
  exit 1
fi
case ${STAGE_CANCEL:-0} in
  0|1|kill) ;;
  *) echo 'STAGE_CANCEL must be 0, 1 or kill' >&2; exit 2 ;;
esac
python3 -I benchmarks/linux/staging-load.py --check-space "${TMPDIR:-/tmp}"
run=$(mktemp -d "${TMPDIR:-/tmp}/arca-stage.XXXXXXXX")
echo "Run directory: $run" >&2
# Bind even interrupted runs to the CLI, private server and workload
# sources. Store this with the private evidence, never in the public report.
sha256sum "$ARCA_BIN" "$(command -v "${FDBSERVER:-/usr/sbin/fdbserver}")" \
  benchmarks/linux/staging-smoke.sh benchmarks/linux/staging-load.py \
  deploy/dev/fdb-tls-cluster.sh >"$run/staging-inputs.sha256"
if [[ ${STAGE_CHURN:-0} == 1 && ${STAGE_KEEPALIVE:-0} == 1 ]]; then
  sha256sum benchmarks/linux/three-host-client.py >>"$run/staging-inputs.sha256"
fi
pids=()
cleanup() {
  # Allow the controller to finish a running repair before its members
  # disappear, including when a workload assertion fails.
  if [[ -n ${pids[6]:-} ]]; then
    kill "${pids[6]}" 2>/dev/null || true
    wait "${pids[6]}" 2>/dev/null || true
    unset 'pids[6]'
  fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  bash deploy/dev/fdb-tls-cluster.sh stop "$run/fdb"
  # FDB receives a signal from a separate launcher; wait for port release.
  for _ in {1..50}; do
    listeners=$(ss -Hlnt)
    if ! grep -Eq "$ports" <<<"$listeners"; then return 0; fi
    sleep 0.1
  done
  echo "staging smoke ports still in use after teardown" >&2
  exit 1
}
trap cleanup EXIT
bash deploy/dev/fdb-tls-cluster.sh start "$run/fdb" 14740 tls
export ARCA_FDB_CLUSTER_FILE="$run/fdb/fdb.cluster"
pki=$run/fdb/pki
export ARCA_FDB_TLS_CA="$pki/ca/ca.pem"
export ARCA_FDB_TLS_VERIFY_PEERS="Check.Valid=1,S.subjectAltName>=URI:spiffe://$TRUST_DOMAIN/fdb/"
# "Available" alone includes a newly configured database still reporting
# issues. Keep the last status with the run for startup diagnostics.
python3 -I - "$run/fdb-status.json" "$pki" <<'PY'
import json, os, subprocess, sys, time
from pathlib import Path
status, pki = map(Path, sys.argv[1:])
for attempt in range(40):
    raw = subprocess.check_output([
        "fdbcli", "-C", os.environ["ARCA_FDB_CLUSTER_FILE"],
        "--tls-ca-file", pki / "ca/ca.pem",
        "--tls-certificate-file", pki / "admin/cert.pem",
        "--tls-key-file", pki / "admin/key.pem",
        "--exec", "status json"], timeout=10)
    status.write_bytes(raw)
    state = json.loads(raw)["client"]["database_status"]
    if state["available"] and state["healthy"]:
        break
    time.sleep(1)
else:
    raise SystemExit("private FoundationDB did not become healthy")
PY
role() {
  local name=$1
  export ARCA_TLS_CA="$pki/ca/ca.pem" ARCA_TRUST_DOMAIN="$TRUST_DOMAIN"
  export ARCA_TLS_CERT="$pki/$name/cert.pem" ARCA_TLS_KEY="$pki/$name/key.pem"
  export ARCA_FDB_TLS_CERT="$ARCA_TLS_CERT" ARCA_FDB_TLS_KEY="$ARCA_TLS_KEY"
}
role admin
admin() { "$ARCA_BIN" admin --cluster-file "$run/fdb/fdb.cluster" "$@"; }
start_node() {
  local id=$1
  (role "node$id"; exec "$ARCA_BIN" storage-node --listen "127.0.0.1:1496$id" \
    --dir "$run/node$id" --capacity-bytes $((2 << 30))) >>"$run/node$id.log" 2>&1 &
  pids[$id]=$!
}
register_node() {
  local i=$1 class=$2 address registration
  address=127.0.0.1:1496$i
  registration=$(admin register-node --address "$address" --label "host=h$i" --label "device_class=$class")
  [[ "$registration" == *"node $i registered"* ]]
  "$ARCA_BIN" tls issue --ca-dir "$pki/ca" --trust-domain "$TRUST_DOMAIN" \
    --role node --name "$i" --out "$pki/node$i" >/dev/null
  start_node "$i"
}
admin init
for i in 1 2 3; do register_node "$i" hdd; done
register_node 4 ssd
admin create-groups --tier default --device-class hdd --count 1 --k 2 --m 1 --failure-domain host
admin create-cache-groups --tier fast --device-class ssd
capacity=4194315
controller_cache=(--reconcile-interval-secs 3)
if [[ ${STAGE_EXPIRY:-0} == 1 || ${STAGE_CANCEL:-0} != 0 ]]; then
  capacity=4194326
elif [[ ${STAGE_CHURN:-0} == 1 ]]; then
  capacity=8388608
  controller_cache=(--cache-tier fast --cache-capacity-bytes "$capacity"
    --cache-high-watermark 0.75 --cache-low-watermark 0.375 --evict-interval-secs 1)
elif [[ ${STAGE_LOAD:-0} == 1 ]]; then
  capacity=16777216
  register_node 5 hdd
elif [[ ${STAGE_REPAIR:-0} == 1 ]]; then
  register_node 5 hdd
fi
start_controller() {
  (role controller; exec "$ARCA_BIN" controller --cluster-file "$ARCA_FDB_CLUSTER_FILE" \
    --id stage-test --http 127.0.0.1:14950 --failure-domain host \
    "${controller_cache[@]}") >>"$run/controller.log" 2>&1 &
  pids[6]=$!
}
start_controller
secret=$(python3 -c 'import secrets; print(secrets.token_hex(20))')
(role gateway; exec "$ARCA_BIN" gateway --backend cluster --cluster-file "$ARCA_FDB_CLUSTER_FILE" \
  --cache-tier fast --cache-capacity-bytes "$capacity" --cache-admit-after-misses 10 \
  --metrics-listen 127.0.0.1:14901 \
  --listen 127.0.0.1:14900 --access-key stage-test --secret-key "$secret" --k 2 --m 1) \
  >"$run/gateway.log" 2>&1 &
pids+=("$!")
wait_admission() {
  for _ in {1..60}; do
    if admin check-config >"$run/check" 2>&1 &&
        ! grep -q 'warming_up' "$run/check" &&
        grep -Eq 'tier default .*excluded_groups \[\] reason (normal|warning)' "$run/check"; then
      return 0
    fi
    sleep 1
  done
  cat "$run/check" >&2
  return 1
}
wait_admission
stop_controller() {
  kill "${pids[6]}"
  wait "${pids[6]}" || true
  unset 'pids[6]'
}
wait_expired() {
  for _ in {1..45}; do
    if ! admin check-config >"$run/expired" && grep -q 'older than its TTL' "$run/expired"; then break; fi
    sleep 1
  done
  grep 'older than its TTL' "$run/expired"
}
s3() {
  local path=$1
  shift
  curl --noproxy '*' -fsS --max-time 30 --aws-sigv4 "aws:amz:us-east-1:s3" \
    -u "stage-test:$secret" "$@" "http://127.0.0.1:14900/stage-test$path"
}
s3 '' -X PUT
s3 '?versioning' -X PUT --data-binary '<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>'
if [[ ${STAGE_CHURN:-0} == 1 ]]; then
  printf '%s' "$secret" | python3 -I benchmarks/linux/staging-load.py "$run"
  exit 0
fi
python3 -c 'import sys; sys.stdout.buffer.write(bytes(range(256))*16384 + b"hello world")' >"$run/old"
s3 '/part' -T "$run/old" -D "$run/headers"
version=$(awk 'tolower($1)=="x-amz-version-id:" {sub(/\r$/, "", $2); print $2}' "$run/headers")
[[ $version =~ ^[0-9a-f]{32}$ ]]
s3 '/part' -X PUT --data-binary 'replacement' -D "$run/current-headers"
current=$(awk 'tolower($1)=="x-amz-version-id:" {sub(/\r$/, "", $2); print $2}' "$run/current-headers")
[[ $current =~ ^[0-9a-f]{32}$ && $current != "$version" ]]
printf '{"format":1,"entries":[{"bucket":"stage-test","key":"part","version_id":"%s"}]}\n' \
  "$version" >"$run/input.json"
stage() {
  admin dataset-stage --manifest "$run/input.json" --cache-tier fast --allow-bucket stage-test \
    --max-bytes 4194315 --max-chunks 2 "$@"
}
if stage >"$run/cold"; then exit 1; fi
# The old version is exactly 4,194,315 bytes in two chunks. Distinguish
# logical manifest limits from physical cache admission before any fill.
for limit in bytes chunks; do
  bytes=4194315
  chunks=2
  if [[ $limit == bytes ]]; then bytes=4194314; else chunks=1; fi
  if admin dataset-stage --manifest "$run/input.json" --cache-tier fast --allow-bucket stage-test \
      --max-bytes "$bytes" --max-chunks "$chunks" --mode fill --cache-capacity-bytes 4194315 \
      >"$run/budget-$limit" 2>"$run/budget-$limit.log"; then exit 1; fi
  test ! -s "$run/budget-$limit"
  grep -Fq "staging preflight failed: dataset exceeds --max-$limit" "$run/budget-$limit.log"
done
if stage --mode fill --tier unevaluated --cache-capacity-bytes 4194315 >"$run/blocked"; then exit 1; fi
if stage --mode fill --tier fast --cache-capacity-bytes 4194315 >"$run/wrong-source"; then exit 1; fi
python3 -I - "$run/wrong-source" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    report = json.load(f)
assert report["admission_reason"] == "source_tier_mismatch" and report["inserted_bytes"] == 0, report
PY
if stage --mode fill --cache-max-chunk-bytes 4194303 --cache-capacity-bytes 4194315 \
    >"$run/oversize" 2>"$run/oversize.log"; then exit 1; fi
grep -q 'staging preflight failed: chunk exceeds --cache-max-chunk-bytes' "$run/oversize.log"
printf '{"format":1,"entries":[{"bucket":"stage-test","key":"part","version_id":"%s"},{"bucket":"stage-test","key":"part","version_id":"%s"}]}\n' \
  "$current" "$version" >"$run/mixed.json"
if [[ ${STAGE_EXPIRY:-0} == 1 || ${STAGE_CANCEL:-0} != 0 ]]; then
  mixed=("$ARCA_BIN" admin --cluster-file "$ARCA_FDB_CLUSTER_FILE" dataset-stage
    --manifest "$run/mixed.json" --allow-bucket stage-test --cache-tier fast
    --max-chunks 3 --max-bytes "$capacity")
  fill=("${mixed[@]}" --mode fill --cache-capacity-bytes "$capacity")
  if [[ ${STAGE_CANCEL:-0} != 0 ]]; then
    "${fill[@]}" --min-entry-interval-ms 32000 >"$run/interrupted" &
    pids[8]=$!
    for _ in {1..50}; do
      admin cache-usage --tier fast >"$run/probe"
      if grep -Eq '"usage_bytes": *11[,}]' "$run/probe"; then break; fi
      sleep 0.1
    done
    grep -Eq '"usage_bytes": *11[,}]' "$run/probe"
    signal=TERM
    expected_rc=1
    if [[ $STAGE_CANCEL == kill ]]; then
      signal=KILL
      expected_rc=137
    fi
    kill -s "$signal" "${pids[8]}"
    rc=0
    wait "${pids[8]}" || rc=$?
    unset 'pids[8]'
    [[ $rc == "$expected_rc" ]]
  else
    stop_controller
    # The last decision is still fresh for the first version only.
    if "${fill[@]}" --min-entry-interval-ms 32000 >"$run/interrupted"; then exit 1; fi
  fi
  admin cache-usage --tier fast >"$run/interrupted-usage"
  admin node status --node 4 | grep 'live shards 1 '
  s3 "/part?versionId=$version" | cmp - "$run/old"
  if [[ ${STAGE_OUTAGE:-0} == 1 ]]; then
    if [[ -n ${pids[6]:-} ]]; then stop_controller; fi
    wait_expired
    # A fresh process must not infer completion from the prior CLI's
    # exit. Verify can still credit the warm entry while writes are closed.
    if "${fill[@]}" >"$run/stale-retry"; then exit 1; fi
    if "${mixed[@]}" >"$run/stale-verify"; then exit 1; fi
    admin cache-usage --tier fast >"$run/stale-usage"
    admin node status --node 4 | grep 'live shards 1 '
    s3 "/part?versionId=$version" | cmp - "$run/old"
  fi
  if [[ -z ${pids[6]:-} ]]; then
    start_controller
    wait_admission
  fi
  if [[ ${STAGE_MARKER:-0} == 1 ]]; then
    s3 /part -X DELETE -D "$run/marker-headers"
    marker=$(awk 'tolower($1)=="x-amz-version-id:" {sub(/\r$/, "", $2); print $2}' "$run/marker-headers")
    [[ $marker =~ ^[0-9a-f]{32}$ && $marker != "$current" && $marker != "$version" ]]
    grep -Eiq '^x-amz-delete-marker: true[[:space:]]*$' "$run/marker-headers"
    # The cold version comes first. The invalid second entry must stop
    # the entire pass before any of its shards are placed.
    printf '{"format":1,"entries":[{"bucket":"stage-test","key":"part","version_id":"%s"},{"bucket":"stage-test","key":"part","version_id":"%s"}]}\n' \
      "$version" "$marker" >"$run/with-marker.json"
    if admin dataset-stage --manifest "$run/with-marker.json" --allow-bucket stage-test \
        --cache-tier fast --max-chunks 3 --max-bytes "$capacity" --mode fill \
        --cache-capacity-bytes "$capacity" >"$run/marker-rejected" 2>"$run/marker-rejected.log"; then exit 1; fi
    test ! -s "$run/marker-rejected"
    grep -Fxq 'error: entry 1: delete marker' "$run/marker-rejected.log"
    admin cache-usage --tier fast >"$run/marker-usage"
    grep -Eq '"usage_bytes": *11[,}]' "$run/marker-usage"
    admin node status --node 4 | grep 'live shards 1 '
  fi
  "${fill[@]}" >"$run/resumed"
  "${mixed[@]}" >"$run/rechecked"
  admin node status --node 4 | grep 'live shards 3 '
  if [[ ${STAGE_MARKER:-0} == 1 ]]; then
    s3 "/part?versionId=$version" | cmp - "$run/old"
    s3 "/part?versionId=$current" | cmp - <(printf replacement)
    rc=0
    s3 /part -o /dev/null -w '%{http_code}' >"$run/hidden-status" 2>"$run/hidden.log" || rc=$?
    [[ $rc == 22 && $(<"$run/hidden-status") == 404 ]]
  fi
  python3 -I - "$run" "${STAGE_CANCEL:-0}" "${STAGE_OUTAGE:-0}" <<'PY'
import json, sys
from pathlib import Path
def load(name):
    return json.loads((Path(sys.argv[1]) / name).read_text())
assert load("interrupted-usage")["usage_bytes"] == 11
if sys.argv[3] == "1":
    assert load("stale-usage")["usage_bytes"] == 11
    blocked, prefix = load("stale-retry"), load("stale-verify")
    assert blocked["error"] == "admission" and blocked["admission_reason"] == "stale_record", blocked
    assert blocked["checked"] == blocked["failed_index"] == blocked["checked_bytes"] == 0, blocked
    assert prefix["error"] == "check_failed" and prefix["check_reason"] == "missing_copy", prefix
    assert prefix["checked"] == prefix["checked_chunks"] == prefix["failed_index"] == 1, prefix
    assert prefix["checked_bytes"] == 11, prefix
    for report in (blocked, prefix):
        assert report["inserted_bytes"] == report["verified_inserted_bytes"] == 0, report
        assert report["cleanup_unconfirmed_copies"] == report["execution_us"]["fill"] == 0, report
if sys.argv[2] == "kill":
    assert (Path(sys.argv[1]) / "interrupted").stat().st_size == 0
    r = None
else:
    r = load("interrupted")
    assert r["checked"] == r["failed_index"] == r["checked_chunks"], r
    assert r["verified_inserted_bytes"] == r["checked_bytes"] == 11 * r["checked"], r
    assert r["inserted_bytes"] == 11, r
if sys.argv[2] == "1":
    assert r["error"] == "cancelled" and r["admission_reason"] is None, r
    # Usage is visible before read-back. SIGTERM can land on either
    # side of the first verification, but never credit a partial entry.
    assert r["checked"] in (0, 1), r
elif sys.argv[2] == "0":
    assert r["error"] == "admission" and r["admission_reason"] == "stale_record", r
    assert r["pacing_wait_ms"] > 0 and r["checked"] == 1, r
for name, added in (("resumed", 4194315), ("rechecked", 0)):
    report = load(name)
    assert report["error"] is None and report["cleanup_unconfirmed_copies"] == 0, report
    assert report["checked"] == 2 and report["checked_chunks"] == 3 and report["checked_bytes"] == 4194326, report
    assert report["inserted_bytes"] == report["verified_inserted_bytes"] == added, report
    print(name, report)
print("interrupted", r)
PY
  exit 0
fi
admin cache-usage --tier fast >"$run/before"
if stage --mode fill --cache-capacity-bytes 4194314 >"$run/partial"; then exit 1; fi
admin node status --node 4 >"$run/partial-node"
grep -q 'live shards 1 ' "$run/partial-node"
# The cold first entry must not hide a conflicting placement later in the list.
if admin dataset-stage --manifest "$run/mixed.json" --allow-bucket stage-test --cache-tier other \
    --max-chunks 3 --max-bytes 4194326 --mode fill --cache-capacity-bytes 4194326 \
    >"$run/conflict" 2>"$run/conflict.log"; then exit 1; fi
grep -q 'staging preflight failed: copy on another cache tier' "$run/conflict.log"
admin cache-usage --tier fast >"$run/after-conflict"
if [[ ${STAGE_OUTAGE:-0} == 1 ]]; then
  stop_controller
  wait_expired
  for attempt in 1 2; do
    if stage --mode fill --cache-capacity-bytes 4194315 >"$run/stale-$attempt"; then exit 1; fi
  done
  admin cache-usage --tier fast >"$run/stale-usage"
  admin node status --node 4 >"$run/stale-node"
  grep -q 'live shards 1 ' "$run/stale-node"
  # Reads remain available even when no controller is publishing.
  s3 "/part?versionId=$version" --range 0-10 -o "$run/stale-read"
  head -c 11 "$run/old" | cmp - "$run/stale-read"
  start_controller
  wait_admission
fi
if [[ ${STAGE_REPAIR:-0} == 1 && ${STAGE_LOAD:-0} != 1 ]]; then
  # Replace a member between processes, leaving the partially cached
  # version in place. Require an active rebuilt group, not just acceptance.
  admin status >"$run/original-group"
  grep -Eq '^group 1 tier default rs-gf8-v1 2\+1 epoch 1 Active members \[1, 2, 3\]' "$run/original-group"
  admin replace-member --group 1 --index 0 --node 5 --yes
  rebuilt='^group 1 tier default rs-gf8-v1 2\+1 epoch [2-9][0-9]* Active members \[5, 2, 3\]'
  for _ in {1..60}; do
    admin status >"$run/rebuilt"
    if grep -Eq "$rebuilt" "$run/rebuilt"; then break; fi
    sleep 1
  done
  grep -E "$rebuilt" "$run/rebuilt"
fi
stage --mode fill --cache-capacity-bytes 4194315 >"$run/retry"
stage >"$run/verify"
stage --mode fill --cache-capacity-bytes 4194315 >"$run/warm"
admin cache-usage --tier fast >"$run/usage"
admin node status --node 4 >"$run/warm-node"
grep -q 'live shards 2 ' "$run/warm-node"
if [[ -n $baseline ]]; then
  sha256sum "$baseline" "$ARCA_BIN" >"$run/$pair_mode-binaries.sha256"
  python3 -I - "$run" "$pair_mode" "$baseline" "$ARCA_BIN" <<'PY'
import json, os, statistics, subprocess, sys, time
from pathlib import Path

run = Path(sys.argv[1])
mode = sys.argv[2]
bins = dict(zip("AB", sys.argv[3:], strict=True))
args = ["admin", "--cluster-file", os.environ["ARCA_FDB_CLUSTER_FILE"],
        "dataset-stage", "--manifest", run / "input.json", "--cache-tier", "fast",
        "--allow-bucket", "stage-test", "--max-bytes", "4194315", "--max-chunks", "2"]
if mode == "fill":
    args.extend(["--mode", "fill", "--cache-capacity-bytes", "4194315"])
samples = {"A": [], "B": []}
with (run / f"{mode}-pairs.jsonl").open("x") as trace:
    for arm in "ABBABAAB" * 5:
        start = time.monotonic_ns()
        raw = subprocess.check_output([bins[arm], *args], timeout=15)
        elapsed = time.monotonic_ns() - start
        report = json.loads(raw)
        trace.write(json.dumps(dict(arm=arm, elapsed_ns=elapsed, report=report)) + "\n")
        if (report["mode"] != mode or report["error"] or report["inserted_bytes"]
                or report["verified_inserted_bytes"] or report["cleanup_unconfirmed_copies"]
                or report["checked"] != 1 or report["checked_chunks"] != 2
                or report["checked_bytes"] != 4194315 or report["execution_us"]["fill"]):
            raise RuntimeError(f"invalid warm {mode}")
        samples[arm].append(dict(wall=elapsed / 1000, **report["timings_us"],
                                  **report["execution_us"]))
for arm, rows in samples.items():
    print("warm median us", arm, {k: statistics.median(r[k] for r in rows) for k in rows[0]})
PY
fi
metrics() {
  curl --noproxy '*' -fsS --max-time 10 http://127.0.0.1:14901/metrics >"$run/$1.metrics"
}
read_old() {
  s3 "/part?versionId=$version" -o "$run/readback"
  cmp "$run/old" "$run/readback"
}
metrics initial
read_old
metrics hit
s3 "/part?versionId=$version" --range 4194301-4194307 -o "$run/range"
tail -c 14 "$run/old" | head -c 7 | cmp - "$run/range"
metrics range
s3 '/part' -o "$run/current"
printf replacement | cmp - "$run/current"
metrics current

# A direct verifier cannot fall back to durable data. The gateway can,
# and invalidates the two failed placements asynchronously.
kill "${pids[4]}"
wait "${pids[4]}" || true
unset 'pids[4]'
if stage >"$run/offline"; then exit 1; fi
admin cache-usage --tier fast >"$run/after-verify"
read_old
metrics fallback
# The newer, small version has no placement. Its explicit range must
# not consult the failed old copy even while invalidation is in flight.
s3 "/part?versionId=$current" --range 2-6 -o "$run/current-offline"
printf place | cmp - "$run/current-offline"
metrics current_offline
for _ in {1..20}; do
  admin cache-usage --tier fast >"$run/invalidated"
  if grep -q '"usage_bytes":0}' "$run/invalidated"; then break; fi
  sleep 1
done
grep -q '"usage_bytes":0}' "$run/invalidated"
start_node 4
for _ in {1..30}; do
  if ss -Hlnt 'sport = :14964' | grep -q ':14964 '; then break; fi
  sleep 1
done
# Losing the metadata charge is not proof the node released its copies.
# Wait for the controller to reconcile the two now-unreferenced shards.
for _ in {1..40}; do
  if admin node status --node 4 >"$run/reconciled" && grep -q 'live shards 0 ' "$run/reconciled"; then break; fi
  sleep 1
done
grep -q 'live shards 0 ' "$run/reconciled"
stage --mode fill --cache-capacity-bytes 4194315 >"$run/refill"
admin node status --node 4 >"$run/refilled-node"
grep -q 'live shards 2 ' "$run/refilled-node"
read_old
metrics restored
admin cache-usage --tier fast >"$run/final"

# A warm placement must never substitute for a deleted source binding.
s3 "/part?versionId=$version" -X DELETE
if stage >"$run/removed" 2>"$run/removed.log"; then exit 1; fi
grep -q 'entry 0: missing version' "$run/removed.log"
if stage --mode fill --cache-capacity-bytes 4194315 >"$run/removed-fill" 2>"$run/removed-fill.log"; then exit 1; fi
grep -q 'entry 0: missing version' "$run/removed-fill.log"
s3 '/part' -o "$run/survivor"
printf replacement | cmp - "$run/survivor"
python3 -I - "$run" <<'PY'
import json, sys
from pathlib import Path
root = Path(sys.argv[1])
assert json.loads((root / "before").read_text())["usage_bytes"] == 0
assert json.loads((root / "after-conflict").read_text())["usage_bytes"] == 4194304
if (root / "expired").exists():
    assert json.loads((root / "stale-usage").read_text())["usage_bytes"] == 4194304
    for attempt in (1, 2):
        stale = json.loads((root / f"stale-{attempt}").read_text())
        print("stale", attempt, stale)
        assert stale["error"] == "admission" and stale["failed_index"] == 0
        assert stale["admission_reason"] == "stale_record"
        assert stale["inserted_bytes"] == stale["checked"] == stale["cleanup_unconfirmed_copies"] == 0
for phase, error, inserted in (("cold", "check_failed", 0), ("blocked", "admission", 0),
                               ("partial", "capacity", 4194304),
                               ("retry", None, 11), ("verify", None, 0), ("warm", None, 0),
                               ("offline", "check_failed", 0), ("refill", None, 4194315)):
    report = json.loads((root / phase).read_text())
    print(phase, report)
    assert report["error"] == error and report["inserted_bytes"] == inserted
    assert report["admission_reason"] == ("tier_missing" if phase == "blocked" else None)
    assert report["check_reason"] == {"cold": "missing_copy", "offline": "read_back"}.get(phase)
    assert report["failed_index"] == (0 if error else None)
    assert report["checked_bytes"] == (0 if error else 4194315)
    assert report["verified_inserted_bytes"] == (0 if error else inserted)
    assert report["cleanup_unconfirmed_copies"] == 0
for phase in ("usage", "after-verify", "final"):
    assert json.loads((root / phase).read_text())["usage_bytes"] == 4194315

def counters(phase):
    values = dict(line.split() for line in (root / f"{phase}.metrics").read_text().splitlines()
                  if line.startswith(("arca_gateway_get_", "arca_gateway_cache_")) and "{" not in line)
    return [int(values[f"arca_gateway_{key}_total"]) for key in
            ("get_cache_bytes", "get_durable_bytes", "get_streamed_bytes", "cache_hits", "cache_fallbacks")]

before = counters("initial")
for phase, expected in (("hit", [4194315, 0, 4194315, 2, 0]),
                        ("range", [4194315, 0, 7, 2, 0]),
                        ("current", [0, 11, 11, 0, 0]),
                        ("fallback", [0, 4194315, 4194315, 0, 2]),
                        ("current_offline", [0, 11, 5, 0, 0]),
                        ("restored", [4194315, 0, 4194315, 2, 0])):
    after = counters(phase)
    delta = [b - a for a, b in zip(before, after)]
    print(phase, delta)
    assert delta == expected, (phase, delta, expected)
    before = after
PY
if [[ ${STAGE_LOAD:-0} == 1 ]]; then
  printf '%s' "$secret" | python3 -I benchmarks/linux/staging-load.py "$run"
fi
