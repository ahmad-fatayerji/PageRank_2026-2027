#!/usr/bin/env bash
# Timing experiment for ONE cluster size (AGENTS.md rules 11-12):
#
#   scripts/dataproc_run.sh <workers>          e.g. 2, 4 or 6
#
# 1. ship the committed code to gs://$BUCKET/code/<sha>/
# 2. create $CLUSTER_PREFIX-<workers>w: 1 master + <workers> primary workers, identical
#    machine type and disk, no secondary/spot workers (a lost executor loses the
#    localCheckpoint blocks), scheduled deletion after $MAX_IDLE idle / $MAX_AGE
# 3. 10 % sanity job: --mode both --explain (proves 1 Exchange on Dataproc's Spark version);
#    the config is aborted if it fails or the executor layout is not the requested one
# 4. full data: one job per mode in $MODES (pr, ppr) x $REPEATS, so prep is timed for each
#    mode on its own (prep_shared=False), --explain if EXPLAIN_FULL=1 (outside the timed window)
# 5. if <workers> is in $ANALYSIS_WORKERS: the r1 jobs save the ranks and a last job writes
#    the PPR/PR ratio ranking; if BONUS_2008=1 and <workers> in $BONUS_WORKERS: 2008 job
# 6. delete the cluster (trap: also on failure or Ctrl-C), then pull results to results/cloud/
#
# Each job writes gs://$BUCKET/results/<workers>w/<label>/ (timings.csv, iterations_*.csv,
# plan_iteration_*.txt, top20_*, run_info.json); driver logs go to results/cloud/<w>w/logs/.
# Env: SKIP_10PCT=1, SKIP_FULL=1, KEEP_CLUSTER=1, DRY_RUN=1.
# shellcheck source=scripts/dataproc_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/dataproc_common.sh"
load_env
require_gcloud

W="${1:-}"
[[ -n "$W" ]] || die "usage: $0 <workers>   (2, 4 or 6)"
check_layout "$W"
case " $WORKER_CONFIGS " in *" $W "*) ;; *) warn "$W is not in WORKER_CONFIGS ($WORKER_CONFIGS)" ;; esac

if (( REPEATS > 1 )) && [[ "$MAX_AGE" == 4h ]]; then
  warn "REPEATS=$REPEATS with MAX_AGE=4h: Dataproc deletes the cluster after 4 h even mid-job; raise MAX_AGE (e.g. 8h)"
fi
CLUSTER="$CLUSTER_PREFIX-${W}w"
N_PART="$(partitions_for "$W")"
OUT="$RESULTS_URI/${W}w"
LOGS="$LOCAL_RESULTS/${W}w/logs"
STAMP="$(date -u '+%Y%m%dT%H%M%SZ')"
in_list() { case " $2 " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ "${KEEP_CLUSTER:-0}" == 1 ]]; then
    warn "KEEP_CLUSTER=1: $CLUSTER left running (auto-deleted after $MAX_IDLE idle / $MAX_AGE)"
  else
    delete_cluster "$CLUSTER"
  fi
  "$ROOT/scripts/dataproc_collect.sh" "$W" || warn "collect failed; rerun scripts/dataproc_collect.sh $W"
  if (( status == 0 )); then log "config ${W}w done"; else warn "config ${W}w FAILED (exit $status)"; fi
  exit "$status"
}

# main_job LABEL EXPLAIN INPUT MODE [extra main.py args...]
main_job() {
  local label="$1" explain="$2" input="$3" mode="$4"; shift 4
  # --master yarn: get_spark cannot see spark-submit's master before the JVM starts and would
  # fall back to local[*] on the master VM (first 2w attempt: executors=1, master=local[*]).
  local args=(--master yarn --input "$input" --titles "$TITLES" --mode "$mode" --iters 20
              --partitions "$N_PART" --run-label "$label" --nodes "$W" --out "$OUT")
  [[ "$explain" == 1 ]] && args+=(--explain)
  log "== job $label (mode=$mode, n=$N_PART, explain=$explain)"
  submit_pyspark "$CLUSTER" "$W" "$N_PART" "$LOGS/${label}_$STAMP.log" "$CODE/main.py" -- \
    "${args[@]}" "$@"
  verify_run "$OUT/$label" "$W" "$explain"
}

TITLES="$PARQUET_URI/titles"
log "config ${W}w: $(cluster_vcpus "$W") vCPU incl. master, $(total_cores "$W") executor cores, n=$N_PART"
package_code
assert_no_cluster
trap cleanup EXIT INT TERM
create_cluster "$CLUSTER" "$W"
record_specs "$CLUSTER" "$LOCAL_RESULTS/${W}w" "$STAMP"   # dies (cluster deleted) if VMs differ

# 10 % first (rule 9): correctness + plan proof on this Spark version before the full data.
if [[ "${SKIP_10PCT:-0}" != 1 ]]; then
  main_job "${W}w_10pct" 1 "$PARQUET_URI/links_10pct" both
fi

if [[ "${SKIP_FULL:-0}" != 1 ]]; then
  analysis=0; in_list "$W" "$ANALYSIS_WORKERS" && analysis=1
  for (( r = 1; r <= REPEATS; r++ )); do
    for mode in $MODES; do
      extra=()
      (( analysis == 1 && r == 1 )) && extra=(--save-ranks "$RANKS_URI/${W}w")
      main_job "${W}w_full_${mode}_r$r" "$EXPLAIN_FULL" "$PARQUET_URI/links" "$mode" "${extra[@]}"
    done
  done
  if (( analysis == 1 )); then
    log "== job ${W}w_full_ratio (PPR/PR ranking from the saved ranks)"
    submit_pyspark "$CLUSTER" "$W" "$N_PART" "$LOGS/${W}w_full_ratio_$STAMP.log" \
      "$CODE/analysis.py" -- --master yarn --ranks "$RANKS_URI/${W}w" --titles "$TITLES" \
      --partitions "$N_PART" --source 67453 --out "$OUT/${W}w_full_ratio"
  fi
fi

if [[ "$BONUS_2008" == 1 ]] && in_list "$W" "$BONUS_WORKERS"; then
  TITLES="$PARQUET_URI/2008/titles"
  main_job "${W}w_2008_both" 1 "$PARQUET_URI/2008/links" both
fi
