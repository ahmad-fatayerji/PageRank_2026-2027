# shellcheck shell=bash
# Shared helpers for scripts/dataproc_*.sh. Sourced, never executed.
#
#   DRY_RUN=1   print every gcloud/git command instead of running it (no gcloud needed)
#   DATAPROC_ENV=path   settings file (default scripts/dataproc_env.sh; in DRY_RUN the
#                       .example is used as a fallback)

set -euo pipefail
shopt -s inherit_errexit          # a failing $(...) aborts the script too
# Git Bash would rewrite /tmp-like arguments into Windows paths; gs:// URIs must stay as they are.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL='*'

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-0}"

log()  { printf '[%s] %s\n' "$(date '+%H:%M:%S')" "$*" >&2; }
warn() { printf '[%s] WARNING: %s\n' "$(date '+%H:%M:%S')" "$*" >&2; }
die()  { printf '[%s] ERROR: %s\n' "$(date '+%H:%M:%S')" "$*" >&2; exit 1; }
is_dry() { [[ "$DRY_RUN" != "0" && -n "$DRY_RUN" ]]; }

# run CMD ARGS...: print the command (shell-quoted), execute it unless DRY_RUN.
run() {
  printf '+ ' >&2; printf '%q ' "$@" >&2; printf '\n' >&2
  is_dry || "$@"
}

# run_logged LOGFILE CMD ARGS...: like run, and tee stdout+stderr to LOGFILE (exit status kept).
run_logged() {
  local logfile="$1"; shift
  printf '+ ' >&2; printf '%q ' "$@" >&2; printf '  |& tee %q\n' "$logfile" >&2
  is_dry && return 0
  mkdir -p "$(dirname "$logfile")"
  local status=0
  "$@" 2>&1 | tee "$logfile" || status=$?
  return "$status"
}

# Windows gcloud (a Python program) needs D:/... paths, not /d/...; no-op elsewhere.
native_path() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else printf '%s\n' "$1"; fi
}

# "8g" / "2048m" / "512" (MB) -> MB
to_mb() {
  local v="${1,,}"
  case "$v" in
    *g) echo $(( ${v%g} * 1024 )) ;;
    *m) echo "${v%m}" ;;
    *[!0-9]*|"") die "cannot parse memory size '$1' (use e.g. 8g or 2048m)" ;;
    *) echo "$v" ;;
  esac
}

load_env() {
  local env_file="${DATAPROC_ENV:-$ROOT/scripts/dataproc_env.sh}"
  # These settings given on the command line win over the env file, so a fresh clone can run
  # with no file at all:  PROJECT_ID=my-project BONUS_2008=1 bash scripts/dataproc_all.sh
  local cli_vars=(PROJECT_ID BUCKET REGION ZONE BONUS_2008 DATA_SOURCE) v
  local -A cli=()
  for v in "${cli_vars[@]}"; do [[ -n "${!v+x}" ]] && cli[$v]="${!v}"; done
  if [[ -f "$env_file" ]]; then
    # shellcheck source=/dev/null
    source "$env_file"
  elif [[ -n "${cli[PROJECT_ID]:-}" ]] || is_dry; then
    log "$env_file not found: using the scripts/dataproc_env.sh.example defaults"
    # shellcheck source=scripts/dataproc_env.sh.example
    source "$ROOT/scripts/dataproc_env.sh.example"
    [[ -n "${cli[PROJECT_ID]:-}" && -z "${cli[BUCKET]:-}" ]] && cli[BUCKET]="${cli[PROJECT_ID]}-pagerank"
  else
    die "no settings: run with PROJECT_ID=<your-project> (bucket <project>-pagerank), or cp scripts/dataproc_env.sh.example scripts/dataproc_env.sh and edit it"
  fi
  for v in "${!cli[@]}"; do printf -v "$v" '%s' "${cli[$v]}"; done
  if [[ "$PROJECT_ID" == my-gcp-project-id ]] && ! is_dry; then
    die "PROJECT_ID is still the example value: run with PROJECT_ID=<your-project> or edit $env_file"
  fi

  : "${PROJECT_ID:?set PROJECT_ID in the env file}" "${BUCKET:?set BUCKET in the env file}"
  : "${REGION:=europe-west1}" "${ZONE:=}" "${IMAGE_VERSION:=2.2-debian12}"
  : "${MASTER_MACHINE_TYPE:=n2-standard-4}" "${WORKER_MACHINE_TYPE:=n2-standard-4}"
  : "${MASTER_VCPUS:=4}" "${WORKER_VCPUS:=4}" "${MAX_VCPUS:=32}"
  : "${MASTER_BOOT_DISK_TYPE:=pd-balanced}" "${MASTER_BOOT_DISK_GB:=64}"
  : "${WORKER_BOOT_DISK_TYPE:=pd-balanced}" "${WORKER_BOOT_DISK_GB:=64}"
  : "${MIN_CPU_PLATFORM=Intel Ice Lake}"
  : "${CLUSTER_PREFIX:=pagerank}" "${MAX_IDLE:=30m}" "${MAX_AGE:=4h}" "${YARN_NM_MEMORY_MB:=12288}"
  : "${EXECUTORS_PER_WORKER:=1}" "${EXECUTOR_CORES:=4}" "${EXECUTOR_MEMORY:=8g}"
  : "${EXECUTOR_MEMORY_OVERHEAD:=2g}" "${DRIVER_MEMORY:=8g}" "${PARTITIONS_PER_CORE:=3}"
  : "${PARTITIONS:=}" "${WORKER_CONFIGS:=2 4 6}" "${REPEATS:=1}" "${MODES:=pr ppr}"
  : "${EXPLAIN_FULL:=1}" "${ANALYSIS_WORKERS:=6}" "${BONUS_2008:=0}" "${BONUS_WORKERS:=6}"
  : "${DATA_SOURCE:=cluster}" "${DATA_DIR:=$ROOT/../PageRank_data}"
  : "${SAMPLE_FRACTION:=0.1}" "${SAMPLE_SEED:=42}" "${CONVERT_PARTITIONS:=64}" "${PREP_WORKERS:=2}"

  BUCKET="${BUCKET#gs://}"; BUCKET="${BUCKET%/}"
  GCS="gs://$BUCKET"
  # shellcheck disable=SC2034  # used by the scripts that source this file
  RAW_URI="$GCS/raw"                 # enwiki.wikilink_graph.<year>-03-01.csv.gz
  # shellcheck disable=SC2034
  PARQUET_URI="$GCS/parquet"         # links/ titles/ links_10pct/ stats*.json, 2008/
  # shellcheck disable=SC2034
  RESULTS_URI="$GCS/results"         # <N>w/<run-label>/... and prep/
  # shellcheck disable=SC2034
  RANKS_URI="$GCS/ranks"             # full (id, r) tables of ANALYSIS_WORKERS (not in git)
  CODE_URI="$GCS/code"               # <git sha>/main.py, src.zip, ...
  EVENTS_URI="$GCS/spark-events"     # Spark event logs: survive cluster deletion
  # shellcheck disable=SC2034
  LOCAL_RESULTS="$ROOT/results/cloud"
  BUILD_DIR="$ROOT/build/dataproc"
  GC=(gcloud --project="$PROJECT_ID")
}

# Windows/Git Bash: find a winget/installer gcloud that is not on PATH yet, and make its sh
# wrapper use the bundled Python. Otherwise it picks MSYS2's python3, which cannot read the
# C:\ paths and crashes with "LayoutException: ... lib/surface does not exist".
setup_gcloud_windows() {
  command -v cygpath >/dev/null 2>&1 || return 0
  local sdk="" cand
  for cand in "${LOCALAPPDATA:+$(cygpath -u "$LOCALAPPDATA")/Google/Cloud SDK/google-cloud-sdk}" \
              "/c/Program Files (x86)/Google/Cloud SDK/google-cloud-sdk" \
              "/c/Program Files/Google/Cloud SDK/google-cloud-sdk"; do
    [[ -n "$cand" && -x "$cand/bin/gcloud" ]] && { sdk="$cand"; break; }
  done
  [[ -n "$sdk" && -x "$sdk/platform/bundledpython/python.exe" ]] || return 0
  # Call the bundled Python like gcloud.cmd does. The script path must be D:/... form, since
  # MSYS_NO_PATHCONV=1 (set above for gs:// URIs) stops Git Bash from converting it.
  GCLOUD_PYTHON="$sdk/platform/bundledpython/python.exe"
  GCLOUD_PY="$(cygpath -m "$sdk/lib/gcloud.py")"
  gcloud() { "$GCLOUD_PYTHON" "$GCLOUD_PY" "$@"; }
}

require_gcloud() {
  is_dry && return 0
  setup_gcloud_windows
  command -v gcloud >/dev/null 2>&1 || die "gcloud not found: install the Google Cloud SDK (docs/cloud.md)"
}

year_file() { printf 'enwiki.wikilink_graph.%s-03-01.csv.gz\n' "$1"; }

# Pinned sizes (bytes) of the Zenodo files (docs/data.md).
year_size() {
  case "$1" in
    2018) echo 2397200707 ;;
    2008) echo 643111066 ;;
    *) echo "" ;;
  esac
}

cluster_vcpus() { echo $(( MASTER_VCPUS + $1 * WORKER_VCPUS )); }

# Rule 11 + YARN fit checks for a cluster with $1 workers; dies on violation.
check_layout() {
  local w="$1" total per_worker_mb
  [[ "$w" =~ ^[0-9]+$ && "$w" -ge 2 ]] || die "workers must be an integer >= 2 (got '$w')"
  total="$(cluster_vcpus "$w")"
  (( total <= MAX_VCPUS )) || die "$w workers: $total vCPU incl. master > $MAX_VCPUS (rule 11)"
  (( EXECUTORS_PER_WORKER * EXECUTOR_CORES <= WORKER_VCPUS )) \
    || die "EXECUTORS_PER_WORKER*EXECUTOR_CORES > WORKER_VCPUS"
  # +1024 MB: the YARN application master may land on any worker.
  per_worker_mb=$(( EXECUTORS_PER_WORKER * ( $(to_mb "$EXECUTOR_MEMORY") + $(to_mb "$EXECUTOR_MEMORY_OVERHEAD") ) + 1024 ))
  (( per_worker_mb <= YARN_NM_MEMORY_MB )) \
    || die "executors need $per_worker_mb MB per worker (incl. 1 GB AM) > YARN_NM_MEMORY_MB=$YARN_NM_MEMORY_MB"
}

total_cores() { echo $(( $1 * EXECUTORS_PER_WORKER * EXECUTOR_CORES )); }

partitions_for() {
  if [[ -n "$PARTITIONS" ]]; then echo "$PARTITIONS"
  else echo $(( PARTITIONS_PER_CORE * $(total_cores "$1") )); fi
}

# Job-level Spark properties (plain spark.x=y; cluster-level ones use the spark: prefix).
# Pins the executor layout and repeats the AGENTS.md section 2 settings (get_spark enforces
# them too). minRegisteredResourcesRatio=1: the job waits for every executor before starting,
# so the prep timing does not include executors still registering.
job_properties() {
  local w="$1" n="$2"
  local props=(
    "spark.dynamicAllocation.enabled=false"
    "spark.executor.instances=$(( w * EXECUTORS_PER_WORKER ))"
    "spark.executor.cores=$EXECUTOR_CORES"
    "spark.executor.memory=$EXECUTOR_MEMORY"
    "spark.executor.memoryOverhead=$EXECUTOR_MEMORY_OVERHEAD"
    "spark.driver.memory=$DRIVER_MEMORY"
    "spark.scheduler.minRegisteredResourcesRatio=1.0"
    "spark.scheduler.maxRegisteredResourcesWaitingTime=300s"
    "spark.sql.adaptive.enabled=false"
    "spark.sql.autoBroadcastJoinThreshold=-1"
    "spark.sql.shuffle.partitions=$n"
  )
  local IFS=,
  echo "${props[*]}"
}

cluster_properties() {
  local props=(
    "spark:spark.eventLog.enabled=true"
    "spark:spark.eventLog.dir=$EVENTS_URI"
    "spark:spark.history.fs.logDirectory=$EVENTS_URI"
    "spark:spark.dynamicAllocation.enabled=false"
    "spark:spark.sql.adaptive.enabled=false"
    "spark:spark.sql.autoBroadcastJoinThreshold=-1"
    "yarn:yarn.nodemanager.resource.memory-mb=$YARN_NM_MEMORY_MB"
    "yarn:yarn.scheduler.maximum-allocation-mb=$YARN_NM_MEMORY_MB"
    # Memory-only YARN accounting, so the 1-vcore AM never blocks a 4-core executor (verify).
    "capacity-scheduler:yarn.scheduler.capacity.resource-calculator=org.apache.hadoop.yarn.util.resource.DefaultResourceCalculator"
  )
  local IFS=,
  echo "${props[*]}"
}

# Pre-flight: the pinned CPU platform must exist in the zone, otherwise cluster creation fails
# after a few minutes (or, without a zone, Dataproc could pick one that lacks it).
check_cpu_platform() {
  [[ -n "$MIN_CPU_PLATFORM" ]] || return 0
  is_dry && return 0
  [[ -n "$ZONE" ]] || die "MIN_CPU_PLATFORM='$MIN_CPU_PLATFORM' needs an explicit ZONE (same zone for every config)"
  local platforms
  platforms="$("${GC[@]}" compute zones describe "$ZONE" --format='value(availableCpuPlatforms)')"
  [[ ";$platforms;" == *";$MIN_CPU_PLATFORM;"* ]]     || die "zone $ZONE does not offer '$MIN_CPU_PLATFORM' (available: ${platforms//;/, }); pick another ZONE"
}

# create_cluster NAME WORKERS [EXTRA gcloud ARGS...]
create_cluster() {
  local name="$1" w="$2" zone_args=() cpu_args=()
  shift 2
  [[ -n "$ZONE" ]] && zone_args=(--zone="$ZONE")
  # Same CPU generation on every VM of every config: N2 may otherwise mix Cascade Lake and
  # Ice Lake. Ice Lake is the newest N2 platform, so "min" pins it exactly.
  check_cpu_platform
  [[ -n "$MIN_CPU_PLATFORM" ]] && cpu_args=(--master-min-cpu-platform="$MIN_CPU_PLATFORM"
                                            --worker-min-cpu-platform="$MIN_CPU_PLATFORM")
  run "${GC[@]}" dataproc clusters create "$name" \
    --region="$REGION" "${zone_args[@]}" "${cpu_args[@]}" \
    --image-version="$IMAGE_VERSION" \
    --master-machine-type="$MASTER_MACHINE_TYPE" \
    --master-boot-disk-type="$MASTER_BOOT_DISK_TYPE" --master-boot-disk-size="${MASTER_BOOT_DISK_GB}GB" \
    --num-workers="$w" \
    --worker-machine-type="$WORKER_MACHINE_TYPE" \
    --worker-boot-disk-type="$WORKER_BOOT_DISK_TYPE" --worker-boot-disk-size="${WORKER_BOOT_DISK_GB}GB" \
    --num-secondary-workers=0 \
    --bucket="$BUCKET" \
    --enable-component-gateway \
    --max-idle="$MAX_IDLE" --max-age="$MAX_AGE" \
    --properties="$(cluster_properties)" \
    --labels="app=pagerank,workers=$w"     "$@"
}

# Rule 11 evidence: machine type and CPU platform of every VM of the cluster.
record_platform() {
  local name="$1" out="$2"
  run_logged "$out" "${GC[@]}" compute instances list     --filter="labels.goog-dataproc-cluster-name=$name"     --format="csv(name,machineType.basename(),cpuPlatform,zone.basename())"     || warn "could not record the CPU platform of $name"
}

# record_specs NAME DIR STAMP: full hardware record of the cluster (rule 11), then a hard
# check that every VM is identical. Writes DIR/specs_STAMP.{csv,md} and the Dataproc config.
record_specs() {
  local name="$1" dir="$2" stamp="$3"
  local vms="$dir/specs_$stamp.csv" md="$dir/specs_$stamp.md"
  run_logged "$dir/cluster_config_$stamp.yaml" "${GC[@]}" dataproc clusters describe "$name" \
    --region="$REGION" --format=yaml || warn "could not save the cluster config of $name"
  is_dry && { log "(dry run) would record and check the VM specs of $name"; return 0; }
  # One row per VM: the boot disk has the VM's name; vCPU/RAM come from the machine type.
  local inst disks mt
  inst="$("${GC[@]}" compute instances list --filter="labels.goog-dataproc-cluster-name=$name" \
    --format="csv[no-heading](name,machineType.basename(),cpuPlatform,zone.basename())")"
  disks="$("${GC[@]}" compute disks list --filter="name~^$name-" \
    --format="csv[no-heading](name,type.basename(),sizeGb)")"
  mt="$("${GC[@]}" compute machine-types describe "$WORKER_MACHINE_TYPE" --zone="${ZONE:-${REGION}-b}" \
    --format="csv[no-heading](guestCpus,memoryMb)")"
  [[ -n "$inst" ]] || die "no VMs found for cluster $name"
  {
    echo "vm,role,machine_type,vcpu,memory_gb,cpu_platform,disk_type,disk_gb,zone,image"
    local vm mtype plat zone role dline
    while IFS=, read -r vm mtype plat zone; do
      [[ "$vm" == *-m ]] && role=master || role=worker
      dline="$(awk -F, -v v="$vm" '$1 == v {print $2 "," $3}' <<<"$disks")"
      echo "$vm,$role,$mtype,${mt%%,*},$(( ${mt##*,} / 1024 )),$plat,${dline:-?,?},$zone,$IMAGE_VERSION"
    done <<<"$inst"
  } > "$vms"
  {
    echo "# Hardware of cluster \`$name\` ($stamp)"
    echo
    echo "| VM | Role | Machine type | vCPU | RAM (GB) | CPU platform | Disk | Disk (GB) | Zone | Image |"
    echo "|---|---|---|---:|---:|---|---|---:|---|---|"
    tail -n +2 "$vms" | awk -F, '{printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",$1,$2,$3,$4,$5,$6,$7,$8,$9,$10}'
  } > "$md"
  cat "$md" >&2
  # Identical hardware on every VM: machine type, CPU platform, disk type and size.
  local variants
  variants="$(tail -n +2 "$vms" | cut -d, -f3,6,7,8 | sort -u)"
  [[ "$(wc -l <<<"$variants")" == 1 ]] \
    || die "VMs of $name are not identical (machine,cpu,disk,size):"$'\n'"$variants"
  if [[ -n "$MIN_CPU_PLATFORM" ]] && [[ "$(cut -d, -f2 <<<"$variants")" != "$MIN_CPU_PLATFORM" ]]; then
    die "$name runs on $(cut -d, -f2 <<<"$variants"), expected $MIN_CPU_PLATFORM"
  fi
  log "specs OK: every VM of $name is $variants"
}

delete_cluster() {
  local name="$1"
  log "deleting cluster $name"
  run "${GC[@]}" dataproc clusters delete "$name" --region="$REGION" --quiet \
    || warn "delete of $name failed: check 'gcloud dataproc clusters list --region=$REGION'"
}

# Refuse to start when a pagerank cluster already runs: two at once would exceed 32 vCPU.
assert_no_cluster() {
  is_dry && { log "(dry run) skipping the check for running clusters"; return 0; }
  local existing
  existing="$("${GC[@]}" dataproc clusters list --region="$REGION" \
    --filter="labels.app=pagerank" --format='value(clusterName)')"
  [[ -z "$existing" ]] || die "pagerank cluster(s) already exist in $REGION: $existing (delete first; 32 vCPU cap)"
}

# git.exe on Windows does not understand /d/... once MSYS path conversion is off.
git_root() { git -C "$(native_path "$ROOT")" "$@"; }

code_sha() {
  local sha
  sha="$(git_root rev-parse --short=12 HEAD)"
  [[ -n "$sha" ]] || die "cannot read the git HEAD of $ROOT"
  if [[ -n "$(git_root status --porcelain -- src scripts/dataproc_fetch.py)" ]]; then
    warn "src/ has uncommitted changes: only the committed HEAD ($sha) is shipped"
  fi
  echo "$sha"
}

# package_code: ship the committed HEAD (git archive: forward slashes, no __pycache__) to
# $CODE_URI/<sha>/ and set CODE (the URI) for submit_pyspark. main.py imports src.*, so the
# package goes in src.zip (--py-files) and the entry scripts are uploaded next to it.
package_code() {
  local sha dir
  sha="$(code_sha)"
  dir="$BUILD_DIR/$sha"
  CODE="$CODE_URI/$sha"
  log "packaging code $sha -> $CODE"
  run mkdir -p "$dir"
  run git -C "$(native_path "$ROOT")" archive --format=zip -o "$(native_path "$dir")/src.zip" HEAD src
  local f
  for f in src/main.py src/analysis.py src/prepare_data.py scripts/dataproc_fetch.py; do
    if is_dry; then
      printf '+ git show HEAD:%q > %q\n' "$f" "$dir/$(basename "$f")" >&2
    else
      git_root show "HEAD:$f" > "$dir/$(basename "$f")"
    fi
  done
  run "${GC[@]}" storage cp "$(native_path "$dir")/*" "$CODE/"
}

# submit_pyspark CLUSTER WORKERS PARTITIONS LOGFILE MAIN_URI -- ARGS...
submit_pyspark() {
  local cluster="$1" w="$2" n="$3" logfile="$4" main_uri="$5"; shift 5
  [[ "${1:-}" == "--" ]] && shift
  run_logged "$logfile" "${GC[@]}" dataproc jobs submit pyspark "$main_uri" \
    --cluster="$cluster" --region="$REGION" \
    --py-files="$CODE/src.zip" \
    --properties="$(job_properties "$w" "$n")" \
    --labels="app=pagerank,workers=$w" \
    -- "$@"
}

# json_field FILE_OR_TEXT KEY: top-level scalar of a run_info.json (indent=2), without python.
json_field() { sed -n "s/^  \"$2\": \"\{0,1\}\([^\",]*\)\"\{0,1\},\{0,1\}\$/\1/p" <<<"$1" | head -n1; }

# verify_run RUN_URI WORKERS EXPECT_EXPLAIN: executors/cores as requested, one Exchange.
verify_run() {
  local uri="$1" w="$2" explain="$3" info executors cores
  is_dry && { log "(dry run) would verify $uri/run_info.json"; return 0; }
  info="$("${GC[@]}" storage cat "$uri/run_info.json")" || die "no run_info.json at $uri"
  executors="$(json_field "$info" executors)"
  cores="$(json_field "$info" cores_total)"
  log "run_info: executors=$executors cores_total=$cores spark=$(json_field "$info" spark_version)"
  [[ "$executors" == "$(( w * EXECUTORS_PER_WORKER ))" ]] \
    || die "$uri: $executors executors, expected $(( w * EXECUTORS_PER_WORKER )) (YARN did not fit the layout?)"
  [[ "$cores" == "$(total_cores "$w")" ]] || die "$uri: cores_total=$cores, expected $(total_cores "$w")"
  if [[ "$explain" == 1 ]] && ! grep -q '"exchanges": 1' <<<"$info"; then
    die "$uri: plan check missing or not exactly one Exchange"
  fi
}
