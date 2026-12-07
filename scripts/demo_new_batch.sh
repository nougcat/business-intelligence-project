#!/usr/bin/env bash
# LIVE DEMO: nowa paczka przyrostowa (migawka ofert 2024-06).
# 1) wrzuca plik do strefy surowej, 2) uruchamia DAG kaggle_offers
#    (ten po sukcesie sam uruchamia dbt_build przez Asset).
set -euo pipefail
cd "$(dirname "$0")/.."
cp data/demo_batch/apartments_pl_2024_06.csv data/raw/offers/
echo "Plik skopiowany do data/raw/offers/. Uruchamiam DAG kaggle_offers..."
docker compose exec -T airflow-scheduler airflow dags trigger kaggle_offers | tail -1
echo "Obserwuj: http://localhost:8080 (kaggle_offers -> dbt_build)"
