#!/bin/bash
# Supprime le cluster Dataproc cree par create_cluster.sh.
# Utilisation : ./scripts/delete_cluster.sh 4
set -euo pipefail

NB_WORKERS="${1:?Donne le nombre de workers : 2, 4 ou 6}"

case "${NB_WORKERS}" in
  2|4|6) ;;
  *) echo "Erreur : choisis 2, 4 ou 6 workers."; exit 1 ;;
esac

REGION="europe-west1"
CLUSTER="pagerank-${NB_WORKERS}w"

gcloud dataproc clusters delete "${CLUSTER}" \
  --region="${REGION}" \
  --quiet

echo "Cluster ${CLUSTER} supprime."