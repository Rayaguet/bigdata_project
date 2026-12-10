#!/usr/bin/env bash
# Launch the pipeline as a Kubernetes Job in your Onyxia namespace.
# Run from the repository root, inside an Onyxia VSCode service with
# "Kubernetes access" enabled (kubectl is pre-installed and authenticated).
set -euo pipefail
NS="${KUBERNETES_NAMESPACE:?run inside an Onyxia service}"
BUCKET="${S3_BUCKET:-$NS}"   # on the school Onyxia the personal bucket is the namespace
echo "== $(date '+%Y-%m-%d %H:%M:%S %Z') | onyxia user: ${NS#user-} | namespace: $NS | bucket: $BUCKET"

# 1. code -> ConfigMap ; temporary S3 credentials of the current service -> Secret
kubectl create configmap eurovision-src --from-file=src/ --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic eurovision-s3 \
  --from-literal=S3_BUCKET="$BUCKET" \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
  --from-literal=AWS_S3_ENDPOINT="$AWS_S3_ENDPOINT" \
  --dry-run=client -o yaml | kubectl apply -f -

# 2. (re)start the Job - deleting the old one is the restart method
kubectl delete job eurovision-pipeline --ignore-not-found
kubectl apply -f k8s/job-pipeline.yaml
kubectl wait --for=condition=complete job/eurovision-pipeline --timeout=600s || true
kubectl get job,pods -l app=eurovision-pipeline -o wide
kubectl logs job/eurovision-pipeline --tail=200
