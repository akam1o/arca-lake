#!/usr/bin/env bash
# Run from the repository root on a disposable Linux host. Each fixture
# needs its own empty FoundationDB; never accept a cluster file as input.
# Optional arguments: exact fixture names (e.g. damaged_usage_fdb).
# STAGE_TEST_BIN: prebuilt arca-lake test harness for a separate test host.
set -euo pipefail
umask 077
cases=(
  dataset::tests::staging_history_on_private_fdb
  dataset::tests::staging_gate_reads_fdb
  dataset::tests::pinned_get_lookup_fdb
  dataset::tests::staging_commit_cadence_fdb
  dataset::stage::tests::damaged_usage_fdb
  dataset::stage::tests::competing_fills_share_tier_limit_fdb
  dataset::stage::tests::concurrent_tail_reuse_fdb
  dataset::stage::tests::changes_during_source_read_fdb
  dataset::stage::tests::multipart_deleted_during_fill_fdb
  dataset::stage::tests::cache_write_reply_loss_fdb
  dataset::stage::tests::fill_storage_outages_fdb
  dataset::stage::tests::deletion_after_preflight_fdb
  dataset::stage::tests::delete_during_readback_fdb
  dataset::stage::tests::unreadable_binding_during_readback_fdb
  dataset::stage::tests::malformed_tail_during_readback_fdb
  dataset::stage::tests::malformed_map_during_readback_fdb
  dataset::stage::tests::reader_late_prefix_fdb
  dataset::stage::tests::uncontended_pool_fill_fdb
  dataset::stage::tests::readback_page_boundary_fdb
  dataset::stage::tests::restore_during_readback_fdb
  dataset::stage::tests::preflight_map_fdb
  dataset::stage::tests::unknown_placement_commit_fdb
  dataset::stage::tests::placement_failures_fdb
  dataset::stage::tests::cancel_inside_retained_version_fdb
)
# Planning benchmarks share the empty-store guard but have longer
# runtimes. Keep them opt-in even when running all staging fixtures.
planning=(
  dataset::tests::retained_shards_on_private_fdb
  dataset::tests::equal_layouts_on_private_fdb
  dataset::tests::paced_history_on_private_fdb
  dataset::tests::full_manifest_paced_on_private_fdb
)
selected=()
for name in "$@"; do
  found=false
  for fixture in "${cases[@]}" "${planning[@]}"; do
    if [[ ${fixture##*::} == "$name" ]]; then
      selected+=("$fixture")
      found=true
      break
    fi
  done
  if [[ $found == false ]]; then
    echo "unknown staging fixture: $name" >&2
    exit 2
  fi
done
if (( $# == 0 )); then selected=("${cases[@]}"); fi
unset ARCA_DATASET_TEST_CLUSTER_FILE FDB_CLUSTER_FILE ARCA_FDB_CLUSTER_FILE
export FDB_EXTRA_ARGS='--memory 1500MiB --cache-memory 256MiB'
if [[ -n ${STAGE_TEST_BIN:-} ]]; then
  test -x "$STAGE_TEST_BIN"
  tests=("$STAGE_TEST_BIN")
  sha256sum "$STAGE_TEST_BIN"
else
  tests=(cargo test --release --locked -p arca-lake --features fdb --bin arca-lake)
  "${tests[@]}" --no-run
  tests+=(--)
fi
for case_name in "${selected[@]}"; do
  "${tests[@]}" --list --exact "$case_name" | grep -Fx "$case_name: test"
done

ports_free() {
  local listeners
  listeners=$(ss -Hlnt) || return 1
  ! grep -Eq ':1475[012] ' <<<"$listeners"
}

cleanup() {
  bash deploy/dev/fdb-tls-cluster.sh stop "$run/fdb"
  for _ in {1..50}; do
    if ports_free; then return 0; fi
    sleep 0.1
  done
  echo "staging fixture ports still occupied" >&2
  exit 1
}

for i in "${!selected[@]}"; do
  case_name=${selected[i]}
  ports_free || { echo "staging fixture ports unavailable" >&2; exit 1; }
  if ! python3 -I benchmarks/linux/staging-load.py --check-space "${TMPDIR:-/tmp}"; then
    {
      printf 'Unstarted fixtures (%d). After checking TMPDIR, run with the same harness:\n' "$((${#selected[@]} - i))"
      printf 'bash benchmarks/linux/staging-fdb.sh'
      for unstarted in "${selected[@]:i}"; do
        printf ' %s' "${unstarted##*::}"
      done
      printf '\n'
    } >&2
    exit 1
  fi
  run=$(mktemp -d "${TMPDIR:-/tmp}/stage-fdb.XXXXXXXX")
  echo "$case_name: $run"
  trap cleanup EXIT
  bash deploy/dev/fdb-tls-cluster.sh start "$run/fdb" 14750 plain
  export ARCA_DATASET_TEST_CLUSTER_FILE="$run/fdb/fdb.cluster"
  grep -Fxq 'test:arca14750@127.0.0.1:14750,127.0.0.1:14751,127.0.0.1:14752' "$ARCA_DATASET_TEST_CLUSTER_FILE"
  python3 -I - "$run/status.json" <<'PY'
import json, os, subprocess, sys, time
from pathlib import Path
for _ in range(40):
    raw = subprocess.check_output(["fdbcli", "-C", os.environ["ARCA_DATASET_TEST_CLUSTER_FILE"],
                                   "--exec", "status json"], timeout=10)
    Path(sys.argv[1]).write_bytes(raw)
    state = json.loads(raw)["client"]["database_status"]
    if state["available"] and state["healthy"]:
        break
    time.sleep(1)
else:
    raise SystemExit("private FoundationDB did not become healthy")
PY
  "${tests[@]}" "$case_name" --exact --ignored --test-threads=1 --nocapture \
    | tee "$run/test.log"
  grep -Fq 'test result: ok. 1 passed;' "$run/test.log"
  if [[ $case_name == dataset::tests::staging_commit_cadence_fdb ]]; then
    python3 -I benchmarks/linux/staging-load.py --commit-cadence "$run/test.log" \
      >"$run/commit-cadence.json"
  fi
  cleanup
  trap - EXIT
done
