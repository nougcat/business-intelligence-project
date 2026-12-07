"""RCN transakcje — poniedziałek w nocy, ponowne pobranie ostatnich 4 miesięcy
(harmonogram i okno lookback z planu).
"""

from __future__ import annotations

import os
import re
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
import rcn_wfs  # noqa: E402

OUTLET = Dataset("projbi://rcn_lokal")

#: ile miesięcy pełnych ponownie pobrać w cyklu (plan: ostatnie 4)
LOOKBACK_MONTHS = 4


@dag(
    dag_id="rcn_transactions",
    description="Rejestr Cen Nieruchomości (WFS) -> raw.rcn_lokal",
    schedule="0 3 * * 1",
    catchup=False,
    doc_md=__doc__,
    tags=["projbi", "rcn", "wfs"],
)
def rcn_transactions_dag():

    @task
    def fetch_months() -> list:
        """Pobiera GML per miesiąc do data/raw/rcn/."""
        return rcn_wfs.fetch_recent(LOOKBACK_MONTHS, out_dir="/data/raw/rcn")

    @task(outlets=[OUTLET])
    def load_month(path: str) -> int:
        """Parsuje i ładuje jeden miesiąc (idempotentnie, miesiąc = partycja)."""
        rok_miesiac = re.search(r"(20\d{2}-\d{2})", os.path.basename(path)).group(1)
        records = rcn_wfs.parse_gml(path, rok_miesiac=rok_miesiac)
        if not records:
            print(f"[rcn] {rok_miesiac}: 0 rekordów (możliwe: brak danych "
                  "dla TERYT, zły typeNames albo pusty miesiąc)")
            return 0
        return rcn_wfs.load(records, rok_miesiac)

    load_month.expand(path=fetch_months())


rcn_transactions_dag()
