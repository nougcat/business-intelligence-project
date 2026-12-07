"""NBP stopy procentowe — pobranie codzienne rano (plan: harmonogram).

Outlet (Dataset) uruchamia DAG dbt_build po załadowaniu danych.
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
import nbp_xml  # noqa: E402

OUTLET = Dataset("projbi://nbp_rates")


@dag(
    dag_id="nbp_rates",
    description="Stopy procentowe NBP -> PostgreSQL (raw.nbp_rates)",
    schedule="30 6 * * *",
    start_date=None,  # Airflow 3: ustalane przy pierwszym uruchomieniu
    catchup=False,
    doc_md=__doc__,
    tags=["projbi", "nbp"],
)
def nbp_rates_dag():

    @task(outlets=[OUTLET])
    def fetch_and_load():
        n = nbp_xml.fetch_and_load(dest_dir="/data/raw/nbp")
        return {"loaded": n}

    fetch_and_load()


nbp_rates_dag()
