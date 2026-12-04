#!/usr/bin/env bash
# Pull Dataproc results from GCS into results/cloud/ and merge the timings.
#
#   scripts/dataproc_collect.sh [TARGET...]    default: every config found + prep
#
#   <N>       gs://$BUCKET/results/<N>w/  -> results/cloud/<N>w/   (one folder per run label)
#   prep      gs://$BUCKET/parquet/stats*.json (+ 2008/) -> results/cloud/prep/
#   events    gs://$BUCKET/spark-events/  -> build/spark-events/   (Spark history; not in git)
#
# Then writes results/cloud/timings.csv: every results/cloud/*w/*/timings.csv, one header.
# DRY_RUN=1 prints the commands.
# shellcheck source=scripts/dataproc_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/dataproc_common.sh"
load_env
require_gcloud

pull_config() {
  local w="$1"
  run mkdir -p "$LOCAL_RESULTS/${w}w"
  run "${GC[@]}" storage rsync --recursive "$RESULTS_URI/${w}w" "$(native_path "$LOCAL_RESULTS/${w}w")"
}

pull_prep() {
  local dest="$LOCAL_RESULTS/prep"
  run mkdir -p "$dest/2008"
  run "${GC[@]}" storage cp "$PARQUET_URI/stats*.json" "$(native_path "$dest")/" \
    || warn "no prep stats in $PARQUET_URI yet"
  if [[ "$BONUS_2008" == 1 ]]; then
    run "${GC[@]}" storage cp "$PARQUET_URI/2008/stats*.json" "$(native_path "$dest/2008")/" \
      || warn "no 2008 stats yet"
  fi
}

pull_events() {
  local dest="$ROOT/build/spark-events"
  run mkdir -p "$dest"
  run "${GC[@]}" storage rsync --recursive "$EVENTS_URI" "$(native_path "$dest")"
  log "history UI: see docs/cloud.md 'Spark UI evidence' (local history server on $dest)"
}

merge_timings() {
  local out="$LOCAL_RESULTS/timings.csv" files=() f
  is_dry && { log "(dry run) would merge $LOCAL_RESULTS/*w/*/timings.csv -> $out"; return 0; }
  shopt -s nullglob
  files=("$LOCAL_RESULTS"/*w/*/timings.csv)
  shopt -u nullglob
  (( ${#files[@]} )) || { log "no timings yet"; return 0; }
  head -n1 "${files[0]}" > "$out.tmp"
  for f in "${files[@]}"; do
    [[ "$(head -n1 "$f")" == "$(head -n1 "${files[0]}")" ]] || die "$f: different timings header"
    tail -n +2 "$f" >> "$out.tmp"
  done
  mv "$out.tmp" "$out"
  log "merged ${#files[@]} timings files -> $out ($(( $(wc -l < "$out") - 1 )) rows)"
}

targets=("$@")
if (( ${#targets[@]} == 0 )); then
  targets=(prep)
  if is_dry; then
    read -r -a cfgs <<<"$WORKER_CONFIGS"
  else
    mapfile -t cfgs < <("${GC[@]}" storage ls "$RESULTS_URI/" 2>/dev/null \
      | sed -n 's#.*/\([0-9][0-9]*\)w/$#\1#p')
  fi
  targets+=("${cfgs[@]}")
fi
for t in "${targets[@]}"; do
  case "$t" in
    prep) pull_prep ;;
    events) pull_events ;;
    *[!0-9]*|"") die "unknown target '$t' (a worker count, prep or events)" ;;
    *) pull_config "$t" ;;
  esac
done
merge_timings
