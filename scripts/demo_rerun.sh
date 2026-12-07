#!/usr/bin/env bash
# DEMO idempotencji: ponowne uruchomienie bez nowych plików -> SKIPPED,
# w meta.load_log brak nowych wierszy, liczba rekordów w raw bez zmian.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T airflow-scheduler airflow dags trigger kaggle_offers | tail -1
