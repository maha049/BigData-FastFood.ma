#!/usr/bin/env bash
# =============================================================================
# run_pipeline.sh - Exécute les Jalons 1 et 2 (Parties 1 à 6) de bout en bout.
# Usage : ./run_pipeline.sh [N]
#         SKIP_STREAMING=1 ./run_pipeline.sh   # Parties 1 à 4 seulement
# =============================================================================
set -euo pipefail

cd "$(dirname "$0")"

N="${1:-50000}"
LOGS="docs/logs"
mkdir -p "$LOGS" data

step() {
  echo
  echo "=============================================================================="
  echo "$1"
  echo "=============================================================================="
}

step "1. Build de l'image Spark et démarrage des services"
docker compose build
docker compose up -d

echo "Attente du cluster Spark..."
for i in $(seq 1 40); do
  if docker compose exec -T spark-master true 2>/dev/null; then
    break
  fi
  sleep 3
done
sleep 5
docker compose ps

step "2. Génération de $N commandes (producer.py --mode file)"
docker compose exec -T jupyter python3 /opt/workspace/producer.py \
  --mode file --n "$N" --out /opt/workspace/data/orders_history.jsonl

step "3. Copie de l'historique vers MinIO (lake/bronze/history)"
docker compose exec -T minio-client mc cp /data/orders_history.jsonl \
  local/lake/bronze/history/orders_history.jsonl
docker compose exec -T minio-client mc ls -r local/lake/

for part in partie1_cluster partie2_rdd partie3_sql partie4_graphframes; do
  step "4. Exécution de ${part}.py"
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    "/opt/workspace/scripts/${part}.py" 2>&1 | tee "${LOGS}/${part}.log"
done

if [ "${SKIP_STREAMING:-0}" != "1" ]; then
  step "5. Producteur Kafka (20 événements/s)"
  docker compose exec -d jupyter python3 -u /opt/workspace/producer.py \
    --mode kafka --rate 20 --duration 1700
  sleep 5

  for part in partie5_streaming partie6_pipeline; do
    step "5. Exécution de ${part}.py"
    docker compose exec -T spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      "/opt/workspace/scripts/${part}.py" --duration 600 --reset 2>&1 \
      | tee "${LOGS}/${part}.log"
  done
fi

step "6. Contenu final du bucket lake"
docker compose exec -T minio-client mc ls -r local/lake/
docker compose exec -T minio-client du -sh local/lake/

echo
echo "Jalons 1 et 2 terminés."
echo "  Spark Master UI : http://localhost:18081"
echo "  Spark History   : http://localhost:18080"
echo "  MinIO Console   : http://localhost:9001 (minioadmin/minioadmin)"
echo "  Jupyter Lab     : http://localhost:8888"
