"""OSM POI (Geofabrik PBF) — raz w miesiącu, pełne odświeżenie (plan).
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
import osm_pbf  # noqa: E402

OUTLET = Dataset("projbi://osm_poi")


@dag(
    dag_id="osm_poi",
    description="POI z OSM (Geofabrik dolnośląskie) -> raw.osm_poi",
    schedule="0 4 1 * *",
    catchup=False,
    doc_md=__doc__,
    tags=["projbi", "osm"],
)
def osm_poi_dag():

    @task
    def download_pbf() -> str:
        """Pobiera dolnoslaskie-latest.osm.pbf do strefy surowej."""
        return osm_pbf.download()

    @task
    def extract_records(pbf_path: str) -> str:
        """Ekstrakcja POI -> pickle w strefie surowej (jednorazowo)."""
        import pickle
        records = osm_pbf.extract(pbf_path)
        if not records:
            raise RuntimeError("OSM: ekstrakcja nie zwróciła żadnych POI")
        pickle_path = pbf_path + ".poi.pickle"
        with open(pickle_path, "wb") as fh:
            pickle.dump(records, fh)
        print(f"[osm] wyodrębniono {len(records)} POI -> {pickle_path}")
        return pickle_path

    @task(outlets=[OUTLET])
    def load(pickle_path: str) -> int:
        import pickle
        with open(pickle_path, "rb") as fh:
            records = pickle.load(fh)
        return osm_pbf.load(records)

    load(extract_records(download_pbf()))


osm_poi_dag()
