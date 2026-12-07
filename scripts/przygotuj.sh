#!/usr/bin/env bash
# PRZED ZAJĘCIAMI: uruchamia Dockera i stack, czeka na gotowość,
# ustawia stan "przed demo", otwiera Airflow w przeglądarce.
source "$(dirname "$0")/_lib.sh"

say "1/4 Docker Desktop"
if ! docker info >/dev/null 2>&1; then
  open -a Docker; printf "  uruchamiam Dockera "
  for i in $(seq 1 60); do docker info >/dev/null 2>&1 && break; printf "."; sleep 3; done; echo
fi
docker info >/dev/null 2>&1 || die "Docker nie wstał — uruchom Docker Desktop ręcznie i spróbuj ponownie"
ok "Docker działa"

say "2/4 Kontenery (Postgres, Airflow, Superset)"
docker compose up -d 2>&1 | grep -v -E "Running|Waiting|Healthy|Exited" || true
printf "  czekam na Airflow "
for i in $(seq 1 60); do curl -sf http://localhost:8080/api/v2/version >/dev/null && break; printf "."; sleep 3; done; echo
curl -sf http://localhost:8080/api/v2/version >/dev/null || die "Airflow nie odpowiada na :8080 (docker compose logs airflow-apiserver)"
ok "Airflow: http://localhost:8080"
printf "  czekam na DAG-i "
for i in $(seq 1 40); do af dags list -o plain | grep -q dbt_build && break; printf "."; sleep 3; done; echo
af dags list -o plain | grep -q dbt_build || die "DAG-i się nie wczytały (docker compose logs airflow-dag-processor)"
ok "DAG-i wczytane"

say "3/4 Dane: stan sprzed demo"
[ -f data/demo_batch/apartments_pl_2024_06.csv ] || die "Brak data/demo_batch/apartments_pl_2024_06.csv — uruchom scripts/fetch_kaggle.sh"
n=$(sqlv "select count(*) from raw.offers")
[ -z "$n" ] || [ "$n" = 0 ] && die "Bronze jest pusty — DAG kaggle_offers jeszcze się nie wykonał? Odczekaj minutę i uruchom ponownie."
if [ -f data/raw/offers/apartments_pl_2024_06.csv ] || [ "$(sqlv "select max(snapshot_date) from raw.offers")" = "2024-06-01" ]; then
  warn "Demo było już robione — przywracam stan sprzed demo"
  prev=$(last_run dbt_build | cut -d' ' -f1)
  rm -f data/raw/offers/apartments_pl_2024_06.csv
  sql -qc "delete from raw.offers where snapshot_date='2024-06-01';
           delete from meta.load_log where batch_key='apartments_pl_2024_06.csv';" >/dev/null
  af dags trigger dbt_build >/dev/null
  wait_run dbt_build "$prev"
fi
ok "Bronze: $(sqlv "select count(*) from raw.offers") ofert, ostatnia migawka $(sqlv "select max(snapshot_date) from raw.offers")"
ok "Paczka na demo czeka: data/demo_batch/apartments_pl_2024_06.csv"

say "4/4 Przeglądarka"
open "http://localhost:8080/dags"
echo
U=$(grep -E '^AIRFLOW_ADMIN_USER=' .env | cut -d= -f2-); P=$(grep -E '^AIRFLOW_ADMIN_PASSWORD=' .env | cut -d= -f2-)
echo "${B}${G}GOTOWE.${N} Airflow: http://localhost:8080  login: ${B}${U}${N}  hasło: ${B}${P}${N}"
echo "Na zajęciach uruchom ${B}2_DEMO.command${N} (albo ./scripts/demo.sh)."
