"""Ekstrakcja POI z OSM (PBF) do PostgreSQL (raw_osm_poi).

Źródło: ekstrakt Geofabrik dla woj. dolnośląskiego:
  https://download.geofabrik.de/europe/poland/dolnoslaskie-latest.osm.pbf
(pobierany automatycznie; pełne odświeżenie, jak w planie).

Zbieramy obiekty użyteczne dla wymiaru otoczenia (klasyfikacja z planu):
  przystanek  highway=bus_stop | tram_stop | railway=halt
  park        leisure=park | garden
  las         landuse=forest | natural=wood
  sklep       shop=*
  szkola      amenity=school
  przedszkole amenity=kindergarten
  przychodnia amenity=clinic | doctors | dentist
  apteka      amenity=pharmacy

Punkty (nodes) mają współrzędne natywnie; dla obszarów (ways: parki, lasy)
liczymy centroid z węzłów geometrii (NodeLocationsForWays z indeksem).

Uruchamiane przez DAG dags/osm_poi.py (raz w miesiącu, pełne odświeżenie).
"""

from __future__ import annotations

import os
import urllib.request

import osmium
from psycopg2.extras import Json

from db import connect, ensure_raw_tables, upsert_conflicts

GEOFABRIK_URL = (
    "https://download.geofabrik.de/europe/poland/dolnoslaskie-latest.osm.pbf"
)

#: klasyfikacja tagów OSM -> rodzaj POI (pierwsze dopasowanie wygrywa)
CLASSIFY = [
    ("przystanek", lambda t: t.get("highway") in ("bus_stop", "tram_stop")
     or t.get("railway") in ("halt", "station")),
    ("apteka", lambda t: t.get("amenity") == "pharmacy"),
    ("przychodnia", lambda t: t.get("amenity") in ("clinic", "doctors",
                                                   "dentist")),
    ("przedszkole", lambda t: t.get("amenity") == "kindergarten"),
    ("szkola", lambda t: t.get("amenity") in ("school", "college")),
    ("park", lambda t: t.get("leisure") in ("park", "garden")),
    ("las", lambda t: t.get("landuse") == "forest"
     or t.get("natural") == "wood"),
    ("sklep", lambda t: "shop" in t),
]

#: ways liczymy jako centroid tylko dla tych rodzajów (punkty bierzemy wszystkie)
AREA_KINDS = {"park", "las"}


def classify(tags: dict):
    for rodzaj, predicate in CLASSIFY:
        try:
            if predicate(tags):
                return rodzaj
        except Exception:
            continue
    return None


class POICollector(osmium.SimpleHandler):
    """Zbiera POI z pliku PBF (nodes + centroidy ways)."""

    def __init__(self):
        super().__init__()
        self.node_index = osmium.index.create_map("sparse_mem_array")
        self.node_locations = osmium.NodeLocationsForWays(self.node_index)
        self.records = []

    def node(self, n):
        tags = {t.k: t.v for t in n.tags}
        rodzaj = classify(tags)
        if rodzaj:
            self.records.append({
                "osm_id": n.id,
                "osm_type": "node",
                "rodzaj": rodzaj,
                "name": tags.get("name"),
                "latitude": n.location.lat,
                "longitude": n.location.lon,
                "tags": Json(tags),
            })

    def way(self, w):
        tags = {t.k: t.v for t in w.tags}
        rodzaj = classify(tags)
        if rodzaj not in AREA_KINDS:
            return
        lats, lons = [], []
        for ref in w.nodes:
            try:
                loc = self.node_locations.get(ref)
                lats.append(loc.lat)
                lons.append(loc.lon)
            except Exception:
                continue
        if not lats:
            return
        self.records.append({
            "osm_id": w.id,
            "osm_type": "way",
            "rodzaj": rodzaj,
            "name": tags.get("name"),
            "latitude": sum(lats) / len(lats),
            "longitude": sum(lons) / len(lons),
            "tags": Json(tags),
        })


def download(url: str = GEOFABRIK_URL, dest: str = None) -> str:
    """Pobiera plik PBF do strefy surowej (data/raw/osm/)."""
    if dest is None:
        dest = os.path.join("/data/raw/osm", "dolnoslaskie-latest.osm.pbf")
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = dest + ".part"
    with urllib.request.urlopen(url, timeout=600) as resp, \
            open(tmp, "wb") as fh:
        while True:
            chunk = resp.read(1 << 20)
            if not chunk:
                break
            fh.write(chunk)
    os.replace(tmp, dest)
    return dest


def extract(pbf_path: str) -> list:
    """Parsuje PBF -> lista rekordów raw_osm_poi.

    Uwaga (pyosmium >= 3): SimpleHandler automatycznie stosuje także
    "sub-handery" będące atrybutami instancji — NodeLocationsForWays
    (atrybut node_locations) łapie wszystkie nody do indeksu, a metoda
    way() czyta z niego lokalizacje węzłów geometrii.
    """
    collector = POICollector()
    collector.apply_file(pbf_path)
    return collector.records


def load(records) -> int:
    """Pełne odświeżenie: TRUNCATE raw_osm_poi + INSERT (jak w planie)."""
    conn = connect()
    try:
        ensure_raw_tables(conn)
        with conn.cursor() as cur:
            cur.execute("TRUNCATE raw.osm_poi")
        return sum(upsert_conflicts(conn, "osm_poi", records))
    finally:
        conn.close()
