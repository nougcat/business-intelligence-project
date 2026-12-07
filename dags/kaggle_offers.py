"""Oferty mieszkań (Kaggle CSV) -> Bronze (raw.offers), przyrostowo.

Nowe miesięczne migawki (apartments_pl_YYYY_MM.csv) trafiają do
data/raw/offers/. DAG sprawdza co godzinę katalog i ładuje TYLKO pliki,
których (nazwa, sha1) nie ma w meta.load_log ze statusem success.
Brak nowych plików -> SKIPPED (dbt_build nie startuje).
"""

from __future__ import annotations

import sys
from datetime import datetime

try:
    from airflow.sdk import Asset as Dataset          # Airflow 3.1+
except ImportError:
    from airflow.datasets import Dataset               # Airflow 2.x
from airflow.exceptions import AirflowSkipException
from airflow.sdk import dag, get_current_context, task

sys.path.insert(0, "/opt/airflow/src")
import offers_csv  # noqa: E402
from pipeline_common import DEFAULT_ARGS  # noqa: E402

OUTLET = Dataset("projbi://offers")


@dag(
    dag_id="kaggle_offers",
    description="Migawki ofert mieszkań (Kaggle) -> raw.offers, przyrostowo",
    schedule="0 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["projbi", "kaggle", "offers", "bronze"],
)
def kaggle_offers_dag():

    @task(outlets=[OUTLET])
    def load_new_files():
        run_id = get_current_context()["run_id"]
        res = offers_csv.load_all(raw_root="/data/raw", run_id=run_id)
        print(f"[offers] podsumowanie: {res}")
        if res["files_loaded"] == 0:
            raise AirflowSkipException("Brak nowych plików ofert")
        return res

    load_new_files()


kaggle_offers_dag()
