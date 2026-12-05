#!/usr/bin/env bash
# Step 1 - Store the raw data, unchanged, on Onyxia's S3.
# Uses the MinIO client `mc` (alias "s3") when the image provides it, otherwise the AWS CLI.
set -euo pipefail

# On the school Onyxia the personal bucket is named after the namespace (user-<name>).
BUCKET="${S3_BUCKET:-${KUBERNETES_NAMESPACE:-}}"
: "${BUCKET:?Run this inside an Onyxia service (or set S3_BUCKET)}"
SRC="${1:-data/raw}"
EP="https://${AWS_S3_ENDPOINT#https://}"

if command -v mc >/dev/null && mc alias list s3 >/dev/null 2>&1; then
  mc cp "$SRC/eurovision-votes.csv" "$SRC/eurovision.csv" "$SRC/DOWNLOAD_INFO.txt" "s3/$BUCKET/eurovision/raw/"
  mc ls --recursive "s3/$BUCKET/eurovision/"
else
  # a brand-new Onyxia account may not have its personal bucket yet
  aws s3api head-bucket --endpoint-url "$EP" --bucket "$BUCKET" 2>/dev/null \
    || aws s3 mb --endpoint-url "$EP" "s3://$BUCKET"
  for f in eurovision-votes.csv eurovision.csv DOWNLOAD_INFO.txt; do
    aws s3 cp --endpoint-url "$EP" "$SRC/$f" "s3://$BUCKET/eurovision/raw/$f"
  done
  echo "--- content of s3://$BUCKET/eurovision/"
  aws s3 ls --endpoint-url "$EP" --recursive --human-readable --summarize "s3://$BUCKET/eurovision/"
fi
