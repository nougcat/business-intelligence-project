"""Oferty mieszkań (Kaggle CSV) — ładowanie jednorazowe / ręczne.

Plik ZIP z Kaggle (Apartment Prices in Poland) wkładamy ręcznie do
data/raw/offers/, potem uruchamiamy DAG z UI (bez harmonogramu, jak
w planie: zbiór ładowany jednorazowo).
"""

from __future__ import annotations

import sys

# Airflow 3.1+: Datasets nazywaja sie Assets i sa eksportowane z airflow.sdk
# (Airflow 3.4 nie ma juz airflow.datasets ani airflow.sdk.definitions.datasets).
try:
    from airflow.sdk import Asset as Dataset          # Airflow 3.1+
except ImportError:
    try:
        from airflow.sdk.definitions.datasets import Dataset  # Airflow 3.0
    except ImportError:
        from airflow.datasets import Dataset                   # Airflow 2.x
from airflow.sdk import dag, task

sys.path.insert(0, "/opt/airflow/src")
import offers_csv  # noqa: E402

OUTLET = Dataset("projbi://offers")


@dag(
    dag_id="kaggle_offers",
    description="Migawki ofert mieszkań (Kaggle) -> raw.offers",
    schedule=None,
    catchup=False,
    doc_md=__doc__,
    tags=["projbi", "kaggle", "offers"],
)
def kaggle_offers_dag():

    @task(outlets=[OUTLET])
    def load_all():
        n = offers_csv.load_all(raw_root="/data/raw")
        return {"loaded": n}

    load_all()


kaggle_offers_dag()
