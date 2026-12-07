"""NBP stopy procentowe — codziennie 6:30, ładowanie przyrostowe.

Watermark = max(data_obowiazywania) w raw.nbp_rates + sha1 paczki XML
(meta.load_log). Bez zmian w plikach NBP -> zadanie kończy się jako
SKIPPED i NIE uruchamia dbt_build. Nowe dane -> outlet (Asset) uruchamia
DAG dbt_build.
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
import nbp_xml  # noqa: E402
from pipeline_common import DEFAULT_ARGS  # noqa: E402

OUTLET = Dataset("projbi://nbp_rates")


@dag(
    dag_id="nbp_rates",
    description="Stopy procentowe NBP -> Bronze (raw.nbp_rates), przyrostowo",
    schedule="30 6 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["projbi", "nbp", "bronze"],
)
def nbp_rates_dag():

    @task(outlets=[OUTLET])
    def fetch_and_load():
        run_id = get_current_context()["run_id"]
        res = nbp_xml.fetch_and_load(dest_dir="/data/raw/nbp", run_id=run_id)
        if res["skipped"]:
            raise AirflowSkipException("NBP: brak nowych danych (watermark bez zmian)")
        return res

    fetch_and_load()


nbp_rates_dag()
