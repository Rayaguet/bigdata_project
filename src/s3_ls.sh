#!/usr/bin/env bash
# List the project prefix on S3 (evidence screenshots), with date, user and namespace.
USER_NAME="${ONYXIA_USER:-${KUBERNETES_NAMESPACE#user-}}"
echo "== $(date '+%Y-%m-%d %H:%M:%S %Z') | onyxia user: $USER_NAME | namespace: ${KUBERNETES_NAMESPACE:-n/a}"
if command -v mc >/dev/null && mc alias list s3 >/dev/null 2>&1; then
  mc ls --recursive "s3/$USER_NAME/eurovision/${1:-}"
else
  aws s3 ls --endpoint-url "https://${AWS_S3_ENDPOINT#https://}" --recursive --human-readable --summarize "s3://$USER_NAME/eurovision/${1:-}"
fi
