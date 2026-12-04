#!/usr/bin/env bash
# One-time GCP setup for the Dataproc runs (docs/cloud.md). Creates no cluster.
#
#   scripts/dataproc_setup.sh [STEP...]      default: apis bucket iam quota data code
#
#   apis    enable the Dataproc, Compute Engine and Cloud Storage APIs
#   bucket  create gs://$BUCKET in $REGION (uniform access) + the spark-events/ folder
#   iam     grant the default Compute Engine service account roles/dataproc.worker
#   quota   print and check the regional/global quotas needed by the 6-worker cluster
#   data    DATA_SOURCE=local: upload $DATA_DIR/raw/*.gz (2018, + 2008 if BONUS_2008=1)
#           DATA_SOURCE=cluster: nothing here (dataproc_prepare.sh fetches from Zenodo)
#   code    package the committed src/ and upload it to gs://$BUCKET/code/<sha>/
#
# DRY_RUN=1 prints the commands without running them.
# shellcheck source=scripts/dataproc_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/dataproc_common.sh"
load_env
require_gcloud

step_apis() {
  run "${GC[@]}" services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com
}

ensure_events_dir() {
  # Spark refuses to start if spark.eventLog.dir does not exist; GCS folders are object
  # prefixes, so write a placeholder object.
  local keep="$BUILD_DIR/.keep"
  run mkdir -p "$BUILD_DIR"
  run touch "$keep"
  run "${GC[@]}" storage cp "$(native_path "$keep")" "$EVENTS_URI/.keep"
}

step_bucket() {
  if ! is_dry && "${GC[@]}" storage buckets describe "$GCS" >/dev/null 2>&1; then
    log "$GCS exists"
  else
    run "${GC[@]}" storage buckets create "$GCS" --location="$REGION" --uniform-bucket-level-access
  fi
  ensure_events_dir
}

step_iam() {
  local number sa
  if is_dry; then
    number="PROJECT_NUMBER"
  else
    number="$("${GC[@]}" projects describe "$PROJECT_ID" --format='value(projectNumber)')"
  fi
  sa="${number}-compute@developer.gserviceaccount.com"
  # Needed when the org policy no longer grants Editor to the default service account.
  run "${GC[@]}" projects add-iam-policy-binding "$PROJECT_ID" \
    --member="serviceAccount:$sa" --role=roles/dataproc.worker --condition=None
  run "${GC[@]}" storage buckets add-iam-policy-binding "$GCS" \
    --member="serviceAccount:$sa" --role=roles/storage.objectAdmin
}

# quota_check SCOPE METRIC NEED: SCOPE is "region" or "global"
quota_check() {
  local scope="$1" metric="$2" need="$3" line limit usage free
  if [[ "$scope" == region ]]; then
    line="$(awk -F, -v m="$metric" '$1 == m' <<<"$REGION_QUOTAS")"
  else
    line="$(awk -F, -v m="$metric" '$1 == m' <<<"$GLOBAL_QUOTAS")"
  fi
  if [[ -z "$line" ]]; then warn "quota $metric not reported"; return 0; fi
  limit="$(cut -d, -f2 <<<"$line")"; usage="$(cut -d, -f3 <<<"$line")"
  free="$(awk -v l="$limit" -v u="$usage" 'BEGIN { printf "%d", l - u }')"
  if (( free >= need )); then
    log "quota OK   $scope $metric: limit ${limit%.*}, used ${usage%.*}, need $need"
  else
    warn "quota LOW  $scope $metric: limit ${limit%.*}, used ${usage%.*}, need $need -> request an increase"
    QUOTA_FAIL=1
  fi
}

step_quota() {
  local max_w=0 w vcpus nodes disk_need family
  for w in $WORKER_CONFIGS; do (( w > max_w )) && max_w="$w"; done
  check_layout "$max_w"
  vcpus="$(cluster_vcpus "$max_w")"; nodes=$(( max_w + 1 ))
  disk_need=$(( MASTER_BOOT_DISK_GB + max_w * WORKER_BOOT_DISK_GB ))
  family="$(tr '[:lower:]' '[:upper:]' <<<"${WORKER_MACHINE_TYPE%%-*}")"
  log "largest cluster: 1 master + $max_w workers = $vcpus vCPU (cap $MAX_VCPUS), $nodes VMs, $disk_need GB disk"
  local fmt='csv[no-heading](quotas.metric,quotas.limit,quotas.usage)'
  run "${GC[@]}" compute regions describe "$REGION" --flatten=quotas --format="$fmt"
  run "${GC[@]}" compute project-info describe --flatten=quotas --format="$fmt"
  is_dry && return 0
  REGION_QUOTAS="$("${GC[@]}" compute regions describe "$REGION" --flatten=quotas --format="$fmt")"
  GLOBAL_QUOTAS="$("${GC[@]}" compute project-info describe --flatten=quotas --format="$fmt")"
  QUOTA_FAIL=0
  quota_check region CPUS "$vcpus"
  [[ "$family" != E2 ]] && quota_check region "${family}_CPUS" "$vcpus"
  quota_check global CPUS_ALL_REGIONS "$vcpus"
  quota_check region IN_USE_ADDRESSES "$nodes"
  quota_check region INSTANCES "$nodes"
  case "$WORKER_BOOT_DISK_TYPE" in
    pd-standard) quota_check region DISKS_TOTAL_GB "$disk_need" ;;
    *) quota_check region SSD_TOTAL_GB "$disk_need" ;;
  esac
  (( QUOTA_FAIL == 0 )) || die "quota too low for $max_w workers (docs/cloud.md, 'Quotas')"
}

step_data() {
  local years=2018 y f local_file size_exp size
  [[ "$BONUS_2008" == 1 ]] && years="2018 2008"
  if [[ "$DATA_SOURCE" != local ]]; then
    log "DATA_SOURCE=$DATA_SOURCE: dataproc_prepare.sh fetches $years from Zenodo on the cluster"
    return 0
  fi
  for y in $years; do
    f="$(year_file "$y")"; local_file="$DATA_DIR/raw/$f"; size_exp="$(year_size "$y")"
    is_dry || [[ -f "$local_file" ]] || die "$local_file missing: DATA_DIR=... scripts/download_data.sh $y"
    # gcloud storage cp checks end-to-end integrity (CRC32C); the MD5 was checked by
    # download_data.sh. The size is compared with the pinned Zenodo size afterwards.
    run "${GC[@]}" storage cp "$(native_path "$local_file")" "$RAW_URI/$f"
    if ! is_dry; then
      size="$("${GC[@]}" storage objects describe "$RAW_URI/$f" --format='value(size)')"
      [[ "$size" == "$size_exp" ]] || die "$RAW_URI/$f: $size bytes, expected $size_exp"
      log "OK $RAW_URI/$f ($size bytes)"
    fi
  done
}

step_code() { package_code; }

steps=("$@")
(( ${#steps[@]} )) || steps=(apis bucket iam quota data code)
for s in "${steps[@]}"; do
  case "$s" in
    apis|bucket|iam|quota|data|code) log "== setup: $s"; "step_$s" ;;
    *) die "unknown step '$s' (apis bucket iam quota data code)" ;;
  esac
done
log "setup done: ${steps[*]}"
