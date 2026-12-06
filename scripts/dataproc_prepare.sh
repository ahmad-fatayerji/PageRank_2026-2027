#!/usr/bin/env bash
# One-time data preparation on Dataproc (AGENTS.md rule 9): .gz -> Parquet in GCS, then the
# 10 % sample. Creates the cluster $CLUSTER_PREFIX-prep, runs the steps, deletes it (trap).
#
#   scripts/dataproc_prepare.sh [STEP...]    default: fetch convert sample
#                                            (+ fetch2008 convert2008 if BONUS_2008=1)
#
#   fetch        DATA_SOURCE=cluster: stream the 2018 .gz from Zenodo into $RAW_URI (MD5 checked)
#   convert      prepare_data.py convert: the ONLY read of the .gz (single task), -> $PARQUET_URI
#   sample       prepare_data.py sample: 10 % edge sample of links/ -> links_10pct/
#   fetch2008, convert2008: the same for the 2008 bonus snapshot -> $PARQUET_URI/2008
#
# Logs: results/cloud/prep/logs/. The stats JSONs are pulled by dataproc_collect.sh prep.
# KEEP_CLUSTER=1 keeps the cluster (MAX_IDLE still deletes it). DRY_RUN=1 prints commands.
# shellcheck source=scripts/dataproc_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/dataproc_common.sh"
load_env
require_gcloud

W="$PREP_WORKERS"
check_layout "$W"
CLUSTER="$CLUSTER_PREFIX-prep"
LOGS="$LOCAL_RESULTS/prep/logs"

steps=("$@")
if (( ${#steps[@]} == 0 )); then
  steps=(fetch convert sample)
  [[ "$BONUS_2008" == 1 ]] && steps+=(fetch2008 convert2008)
fi
for s in "${steps[@]}"; do
  case "$s" in fetch|convert|sample|fetch2008|convert2008) ;;
    *) die "unknown step '$s' (fetch convert sample fetch2008 convert2008)" ;; esac
done

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ "${KEEP_CLUSTER:-0}" == 1 ]]; then
    warn "KEEP_CLUSTER=1: $CLUSTER left running (auto-deleted after $MAX_IDLE idle / $MAX_AGE)"
  else
    delete_cluster "$CLUSTER"
  fi
  if (( status == 0 )); then
    "$ROOT/scripts/dataproc_collect.sh" prep || warn "collect failed"
  fi
  exit "$status"
}

do_fetch() {
  local year="$1"
  if [[ "$DATA_SOURCE" != cluster ]]; then
    log "DATA_SOURCE=$DATA_SOURCE: skipping fetch $year (uploaded by dataproc_setup.sh data)"
    return 0
  fi
  submit_pyspark "$CLUSTER" "$W" "$CONVERT_PARTITIONS" "$LOGS/fetch_$year.log" \
    "$CODE/dataproc_fetch.py" -- --year "$year" --dest "$RAW_URI"
}

do_convert() {
  local year="$1" out="$PARQUET_URI"
  [[ "$year" == 2018 ]] || out="$PARQUET_URI/$year"
  submit_pyspark "$CLUSTER" "$W" "$CONVERT_PARTITIONS" "$LOGS/convert_$year.log" \
    "$CODE/prepare_data.py" -- convert --snapshot "$year" \
    --input "$RAW_URI/$(year_file "$year")" --out "$out" --partitions "$CONVERT_PARTITIONS"
}

do_sample() {
  submit_pyspark "$CLUSTER" "$W" 16 "$LOGS/sample_2018.log" \
    "$CODE/prepare_data.py" -- sample --base "$PARQUET_URI" \
    --fraction "$SAMPLE_FRACTION" --seed "$SAMPLE_SEED" --partitions 16
}

package_code
assert_no_cluster
trap cleanup EXIT INT TERM
log "creating $CLUSTER ($W workers, $(cluster_vcpus "$W") vCPU)"
# Image 2.2 gives VMs internal IPs only ("Network is unreachable" to Zenodo); the fetch step
# needs the internet, so only the prep cluster gets external IPs. The 2/4/6 clusters only use GCS.
net_args=()
[[ "$DATA_SOURCE" == cluster ]] && net_args=(--public-ip-address)
create_cluster "$CLUSTER" "$W" "${net_args[@]}"
record_specs "$CLUSTER" "$LOCAL_RESULTS/prep" "$(date -u +%Y%m%dT%H%M%SZ)"   # same hardware as the 2/4/6 clusters
for s in "${steps[@]}"; do
  log "== prepare: $s"
  case "$s" in
    fetch) do_fetch 2018 ;;
    convert) do_convert 2018 ;;
    sample) do_sample ;;
    fetch2008) do_fetch 2008 ;;
    convert2008) do_convert 2008 ;;
  esac
done
log "prepare done: ${steps[*]}"
