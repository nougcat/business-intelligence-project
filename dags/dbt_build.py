"""dbt build: Bronze -> Silver (PG) -> marts (DuckDB) + raport jakości.

Uruchamiany automatycznie po każdej NOWEJ paczce danych (Assets z DAG-ów
źródłowych nbp_rates / kaggle_offers).

  dbt_pg_layer   seeds (słowniki) + staging + intermediate (Silver) +
                 kwarantanna + testy jakości (--store-failures: błędne
                 rekordy trafiają do schematu public_dbt_test__audit).
                 Test z severity=error -> zadanie FAIL -> marts NIE są
                 przebudowywane (Data Quality Gate).
  dbt_duck_layer schemat gwiazdy w DuckDB (warehouse_build.duckdb)
  swap_warehouse atomowa podmiana pliku hurtowni czytanego przez Superset
  dq_report      (zawsze, także po błędzie) raport HTML + meta.dq_results
"""

from __future__ import annotations

import os
import sys
from datetime import datetime

try:
    from airflow.sdk import Asset as Dataset          # Airflow 3.1+
except ImportError:
    from airflow.datasets import Dataset               # Airflow 2.x
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, get_current_context, task

sys.path.insert(0, "/opt/airflow/src")
from pipeline_common import DEFAULT_ARGS  # noqa: E402

DS_NBP = Dataset("projbi://nbp_rates")
DS_OFFERS = Dataset("projbi://offers")
# RCN i OSM wyłączone (patrz README: ograniczenia).

DIR = "/opt/airflow/dbt"
DBT = f"cd {DIR} && dbt build --project-dir {DIR} --profiles-dir {DIR}"
DEPS = f"cd {DIR} && ([ -d dbt_packages/dbt_utils ] || dbt deps --project-dir {DIR} --profiles-dir {DIR})"


@dag(
    dag_id="dbt_build",
    description="dbt: Silver (PG) + testy jakości + marts (DuckDB) + raport",
    schedule=(DS_NBP | DS_OFFERS),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 1},
    doc_md=__doc__,
    tags=["projbi", "dbt", "silver", "marts"],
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

    @task(trigger_rule="all_done")
    def dq_report():
        import dq_report as dq
        return dq.build(get_current_context()["run_id"])

    dbt_pg = BashOperator(
        task_id="dbt_pg_layer",
        bash_command=f"{DEPS} && rm -f target_pg/run_results.json && "
                     f"{DBT} --target pg --select tag:pg_layer "
                     f"--target-path target_pg --store-failures",
    )
    dbt_duck = BashOperator(
        task_id="dbt_duck_layer",
        bash_command=f"rm -f {DIR}/target_duck/run_results.json && "
                     f"{DBT} --target duck --select tag:duck_layer "
                     f"--target-path target_duck",
    )
    dbt_pg >> dbt_duck >> swap_warehouse()
    [dbt_pg, dbt_duck] >> dq_report()


dbt_build_dag()
