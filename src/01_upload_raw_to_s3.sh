#!/usr/bin/env bash
# Step 1 - Store the raw data, unchanged, on Onyxia's S3 (MinIO).
# Uses the MinIO client `mc` (alias "s3") when the image provides it, otherwise the AWS CLI.
set -euo pipefail

USER_NAME="${ONYXIA_USER:-${KUBERNETES_NAMESPACE#user-}}"
: "${USER_NAME:?Run this inside an Onyxia service}"
SRC="${1:-data/raw}"
EP="https://${AWS_S3_ENDPOINT#https://}"

if command -v mc >/dev/null && mc alias list s3 >/dev/null 2>&1; then
  mc cp "$SRC/eurovision-votes.csv" "$SRC/eurovision.csv" "$SRC/DOWNLOAD_INFO.txt" "s3/$USER_NAME/eurovision/raw/"
  mc ls --recursive "s3/$USER_NAME/eurovision/"
else
  # a brand-new Onyxia account may not have its personal bucket yet
  aws s3api head-bucket --endpoint-url "$EP" --bucket "$USER_NAME" 2>/dev/null \
    || aws s3 mb --endpoint-url "$EP" "s3://$USER_NAME"
  for f in eurovision-votes.csv eurovision.csv DOWNLOAD_INFO.txt; do
    aws s3 cp --endpoint-url "$EP" "$SRC/$f" "s3://$USER_NAME/eurovision/raw/$f"
  done
  echo "--- content of s3://$USER_NAME/eurovision/"
  aws s3 ls --endpoint-url "$EP" --recursive --human-readable --summarize "s3://$USER_NAME/eurovision/"
fi
