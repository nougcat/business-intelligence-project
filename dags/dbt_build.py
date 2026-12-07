"""dbt build — uruchamiany automatycznie po KAŻDYM załadowaniu danych
(outlet-y Dataset z DAG-ów źródłowych), zgodnie z planem.

Dwie fazy (jeden projekt dbt, dwa targety):
  1. target pg   (PostgreSQL, baza staging): warstwy staging + intermediate
     (dbt build --select tag:pg_layer)
  2. target duck (DuckDB): warstwy marts — schemat gwiazdy z planu
     (dbt build --select tag:duck_layer); model duckdołącza (ATTACH) się
     do PostgreSQL po raz pierwszy (dbt-duckdb instaluje rozszerzenie
     postgres — wymaga internetu przy pierwszym uruchomieniu)
  3. swap: warehouse_build.duckdb -> warehouse.duckdb (atomowo; Superset
     czyta cały czas stary plik, dopóki build trwa — zasada pojedynczego
     pisarza DuckDB)
"""

from __future__ import annotations

import os

# Airflow 3.1+: Datasets nazywaja sie Assets i sa eksportowane z airflow.sdk
# (Airflow 3.4 nie ma juz airflow.datasets ani airflow.sdk.definitions.datasets).
try:
    from airflow.sdk import Asset as Dataset          # Airflow 3.1+
except ImportError:
    try:
        from airflow.sdk.definitions.datasets import Dataset  # Airflow 3.0
    except ImportError:
        from airflow.datasets import Dataset                   # Airflow 2.x
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

DS_NBP = Dataset("projbi://nbp_rates")
DS_OFFERS = Dataset("projbi://offers")
# DS_RCN wyłączone: loader RCN (Geoportal WFS) jest w repo niedokończony
# (PLACEHOLDER: nazwa warstwy i mapowanie atrybutów GML). Tabela raw.rcn_lokal
# istnieje pusta, więc dbt i tak się zbuduje (transakcje = 0 wierszy).
# DS_OSM wyłączone: źródło OSM nie działa na Apple Silicon (brak pyosmium).

DBT = "dbt build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"


@dag(
    dag_id="dbt_build",
    description="dbt: staging/intermediate (PG) + marts (DuckDB) + swap",
    schedule=[DS_NBP, DS_OFFERS],
    catchup=False,
    doc_md=__doc__,
    tags=["projbi", "dbt", "marts"],
)
def dbt_build_dag():

    @task
    def swap_warehouse():
        """Atomowa podmiana pliku hurtowni (single-writer rule)."""
        build = "/data/warehouse_build.duckdb"
        live = "/data/warehouse.duckdb"
        if not os.path.exists(build):
            raise RuntimeError(f"Brak {build} — dbt_duck_layer nie zbudował hurtowni?")
        os.replace(build, live)
        print(f"[dbt] hurtownia podmieniona: {live}")

    dbt_pg = BashOperator(
        task_id="dbt_pg_layer",
        bash_command=f"{DBT} --target pg --select tag:pg_layer",
    )
    dbt_duck = BashOperator(
        task_id="dbt_duck_layer",
        bash_command=f"{DBT} --target duck --select tag:duck_layer",
    )
    dbt_pg >> dbt_duck >> swap_warehouse()


dbt_build_dag()
