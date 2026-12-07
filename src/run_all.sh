#!/usr/bin/env bash
# Exécution complète dans un service VSCode d'Onyxia (lancer depuis la racine du dépôt) :
# téléchargement -> S3 raw -> pipeline DuckDB -> vérification indépendante, en relisant tout depuis S3.
set -euo pipefail
NS="${KUBERNETES_NAMESPACE:-n/a}"
BUCKET="${S3_BUCKET:-${KUBERNETES_NAMESPACE:-}}"
echo "== run started $(date '+%Y-%m-%d %H:%M:%S %Z') | onyxia user: ${NS#user-} | namespace: $NS | bucket: $BUCKET | pod: $HOSTNAME"
pip install --quiet -r src/requirements.txt
bash src/00_download_raw.sh data/raw
bash src/01_upload_raw_to_s3.sh data/raw
rm -rf data/            # on supprime la copie locale : la suite ne lit que S3
(cd src && python pipeline.py && python verify.py)
bash src/s3_ls.sh
echo "== run finished $(date '+%Y-%m-%d %H:%M:%S %Z')"
