#!/usr/bin/env bash
# Przywraca stan sprzed demo (usuwa migawkę 2024-06 z Bronze i z load_log),
# żeby demo można było powtórzyć.
set -euo pipefail
cd "$(dirname "$0")/.."
rm -f data/raw/offers/apartments_pl_2024_06.csv
docker compose exec -T postgres psql -U postgres -d staging -c \
 "delete from raw.offers where snapshot_date='2024-06-01';
  delete from meta.load_log where batch_key='apartments_pl_2024_06.csv';"
docker compose exec -T airflow-scheduler airflow dags trigger dbt_build | tail -1
