#!/usr/bin/env bash
# Step 0 - Download the raw public dataset (TidyTuesday 2022-05-17, CC0 1.0)
# and record its size and SHA-256 so the exact same bytes can be checked later.
set -euo pipefail

BASE="https://raw.githubusercontent.com/rfordatascience/tidytuesday/main/data/2022/2022-05-17"
OUT="${1:-data/raw}"
mkdir -p "$OUT"

for f in eurovision-votes.csv eurovision.csv; do
  curl -fsSL -o "$OUT/$f" "$BASE/$f"
done

date -u +"downloaded_at_utc=%Y-%m-%dT%H:%M:%SZ" | tee "$OUT/DOWNLOAD_INFO.txt"
(cd "$OUT" && ls -l *.csv && sha256sum *.csv) | tee -a "$OUT/DOWNLOAD_INFO.txt"
echo "total_bytes=$(cat "$OUT"/*.csv | wc -c)" | tee -a "$OUT/DOWNLOAD_INFO.txt"
