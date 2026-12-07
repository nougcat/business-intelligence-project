# Projekt BI — rynek mieszkań (Etap II: Bronze → Silver)

## Start (Docker Desktop)
1. Plik `.env` (ukryty) musi być w katalogu projektu: zmienne z `compose.yaml`, w tym
   `AIRFLOW_JWT_SECRET` i `AIRFLOW_FERNET_KEY`. Klucz Fernet wygenerujesz poleceniem:
   `python3 -c "import base64,secrets;print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"`.
   Ustaw `AIRFLOW_UID=50000`.
2. `./scripts/fetch_kaggle.sh` pobiera dane Kaggle do `data/raw/offers/`.
3. `docker compose up -d --build`

DAG-i startują same: `nbp_rates` i `kaggle_offers` → (Asset) → `dbt_build`.

| Usługa | Adres | Login |
|---|---|---|
| Airflow | http://localhost:8080 | admin / z .env |
| Superset | http://localhost:8089 | admin / z .env |
| Postgres | localhost:5433, baza `staging` | postgres |

## Warstwy
- **Bronze**: `raw.offers`, `raw.nbp_rates` (+ `_loaded_at`, `_run_id`, `_batch_checksum`, `source_file`)
- **Stan przyrostowy**: `meta.load_log` (SHA-1 plików, watermark NBP)
- **Silver**: `stg_*`, `int_offers`, słowniki `dict_city`, `dict_values` (dbt seeds)
- **Kwarantanna**: `quarantine_offers` (kolumna `reject_reason`)
- **Jakość**: testy dbt, `meta.dq_results`, raport `data/reports/dq_latest.html`
- **Alerty**: `meta.pipeline_alerts`

## Live demo (dwuklik w Finderze)
1. **`1_PRZYGOTUJ.command`** (przed zajęciami): uruchamia Dockera i kontenery, czeka na Airflow,
   przywraca stan sprzed demo, otwiera Airflow i wypisuje login.
2. **`2_DEMO.command`** (na zajęciach): demo krok po kroku, Enter = następny krok.
   Nowa paczka 2024-06 → Airflow → load_log → Bronze → Silver → kwarantanna → raport DQ → idempotencja.

Po demo wystarczy znowu uruchomić `1_PRZYGOTUJ.command`.
Z terminala: `./scripts/przygotuj.sh`, `./scripts/demo.sh`.

## Ograniczenia
Źródła RCN (`dags/rcn_transactions.py.disabled`) i OSM (`dags/osm_poi.py.disabled`, brak pyosmium na arm64) są wyłączone.
