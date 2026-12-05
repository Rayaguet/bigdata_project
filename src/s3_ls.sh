#!/usr/bin/env bash
# List the project prefix on S3 (evidence screenshots), with date, user and namespace.
# On the school Onyxia the personal bucket is named after the namespace (user-<name>).
BUCKET="${S3_BUCKET:-${KUBERNETES_NAMESPACE:-}}"
echo "== $(date '+%Y-%m-%d %H:%M:%S %Z') | onyxia user: ${KUBERNETES_NAMESPACE#user-} | namespace: ${KUBERNETES_NAMESPACE:-n/a} | bucket: $BUCKET"
if command -v mc >/dev/null && mc alias list s3 >/dev/null 2>&1; then
  mc ls --recursive "s3/$BUCKET/eurovision/${1:-}"
else
  aws s3 ls --endpoint-url "https://${AWS_S3_ENDPOINT#https://}" --recursive --human-readable --summarize "s3://$BUCKET/eurovision/${1:-}"
fi
