#!/usr/bin/env bash
# Download one WikiLinkGraphs English snapshot from Zenodo (record 2539424,
# doi:10.5281/zenodo.2539424) into "$DATA_DIR/raw/" and verify its MD5.
#
# Usage:  scripts/download_data.sh [YEAR]      (default YEAR=2018)
#         DATA_DIR=/some/dir scripts/download_data.sh 2008
#
# - Resumable: re-running continues a partial download (curl -C -).
# - The MD5 is taken from the Zenodo API, with a pinned fallback for the
#   two snapshots used by the project (2018 main run, 2008 bonus).
set -euo pipefail

YEAR="${1:-2018}"
RECORD=2539424
DATA_DIR="${DATA_DIR:-$(cd "$(dirname "$0")/.." && pwd)/data}"
RAW_DIR="$DATA_DIR/raw"
FILE="enwiki.wikilink_graph.${YEAR}-03-01.csv.gz"
URL="https://zenodo.org/api/records/${RECORD}/files/${FILE}/content"
UA="Mozilla/5.0 (compatible; pagerank-data-fetch/1.0)"

case "$YEAR" in
  2018) PINNED_MD5="e40dd3800f23777816ce55086c9372d2" ;;
  2008) PINNED_MD5="5d9b662ba291c7ade65eeb939968928d" ;;
  *)    PINNED_MD5="" ;;
esac

mkdir -p "$RAW_DIR"
cd "$RAW_DIR"

# Expected checksum from the Zenodo API (falls back to the pinned value).
API_MD5="$(curl -fsSL -A "$UA" "https://zenodo.org/api/records/${RECORD}" 2>/dev/null \
  | python3 -c "import json,sys
d=json.load(sys.stdin)
for f in d['files']:
    if f['key']=='${FILE}': print(f['checksum'].split(':',1)[1])" 2>/dev/null || true)"
EXPECTED_MD5="${API_MD5:-$PINNED_MD5}"
if [ -z "$EXPECTED_MD5" ]; then
  echo "ERROR: could not determine the MD5 for $FILE (unknown year or API down)" >&2
  exit 1
fi
if [ -n "$PINNED_MD5" ] && [ -n "$API_MD5" ] && [ "$API_MD5" != "$PINNED_MD5" ]; then
  echo "WARNING: Zenodo MD5 ($API_MD5) differs from pinned MD5 ($PINNED_MD5); using Zenodo's" >&2
fi

echo "Downloading $URL"
echo "        -> $RAW_DIR/$FILE"
# --retry handles transient failures; -C - resumes a partial file.
curl -fL -A "$UA" --retry 10 --retry-delay 5 --retry-all-errors -C - -o "$FILE" "$URL"

echo "Verifying MD5 (expected $EXPECTED_MD5) ..."
if command -v md5sum >/dev/null 2>&1; then
  ACTUAL_MD5="$(md5sum "$FILE" | awk '{print $1}')"
else
  ACTUAL_MD5="$(md5 -q "$FILE")"
fi
if [ "$ACTUAL_MD5" != "$EXPECTED_MD5" ]; then
  echo "ERROR: MD5 mismatch for $FILE: got $ACTUAL_MD5, expected $EXPECTED_MD5" >&2
  echo "Delete the file and re-run to download it again." >&2
  exit 2
fi
echo "OK: $FILE md5=$ACTUAL_MD5"
