#!/bin/bash
# Cree un cluster Dataproc avec 2, 4 ou 6 workers.
# Utilisation : ./scripts/create_cluster.sh 4
set -euo pipefail

NB_WORKERS="${1:?Donne le nombre de workers : 2, 4 ou 6}"

case "${NB_WORKERS}" in
  2|4|6) ;;
  *) echo "Erreur : choisis 2, 4 ou 6 workers."; exit 1 ;;
esac

REGION="europe-west1"
MACHINE="n2-standard-4"
CLUSTER="pagerank-${NB_WORKERS}w"

gcloud dataproc clusters create "${CLUSTER}" \
  --region="${REGION}" \
  --image-version=2.2-debian12 \
  --master-machine-type="${MACHINE}" \
  --worker-machine-type="${MACHINE}" \
  --num-workers="${NB_WORKERS}" \
  --master-boot-disk-size=100GB \
  --worker-boot-disk-size=100GB \
  --max-idle=30m

echo "Cluster ${CLUSTER} cree avec ${NB_WORKERS} workers."