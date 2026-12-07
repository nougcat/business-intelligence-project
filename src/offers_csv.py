"""Import ofert mieszkań (Kaggle "Apartment Prices in Poland") do Bronze.

Źródło: zbiór Kaggle krzysztofjamroz/apartment-prices-in-poland — jeden
plik CSV na miesięczną migawkę ofert (apartments_pl_YYYY_MM.csv).
Pliki wkładamy do strefy surowej data/raw/offers/ (skrypt
scripts/fetch_kaggle.sh albo ręcznie).

Ładowanie PRZYROSTOWE (stan w meta.load_log):
  * każdy plik = jedna paczka; liczymy sha1 zawartości,
  * paczka (nazwa + sha1) już załadowana ze statusem success -> pomijana,
  * nowy plik albo zmieniona zawartość -> ładowany,
  * zapis INSERT ... ON CONFLICT (offer_id, snapshot_date) DO UPDATE, więc
    nawet wymuszone ponowne załadowanie nie tworzy duplikatów (idempotencja).

Bronze = wierna kopia: wartości bez czyszczenia (tylko nazwy kolumn
snake_case, NaN -> NULL) + metadane _loaded_at, _run_id, _batch_checksum,
source_file.
"""

from __future__ import annotations

import hashlib
import math
import os
import re
from datetime import date

import pandas as pd

from db import (already_loaded, connect, ensure_raw_tables, log_batch,
                upsert_conflicts)

RAW_SUBDIR = "offers"
SOURCE = "offers"

#: Kolumny Kaggle -> kolumny raw.offers
COLUMN_MAP = {
    "id": "offer_id",
    "city": "city",
    "type": "building_type",
    "squareMeters": "area_in_square_meters",
    "rooms": "rooms",
    "floor": "floor_num",
    "floorCount": "floor_count",
    "buildYear": "build_year",
    "latitude": "latitude",
    "longitude": "longitude",
    "centreDistance": "centre_distance",
    "poiCount": "poi_count",
    "ownership": "ownership",
    "buildingMaterial": "building_material",
    "condition": "condition",
    "hasParkingSpace": "has_parking_space",
    "hasBalcony": "has_balcony",
    "hasElevator": "has_elevator",
    "price": "total_price",
}

#: tylko oferty SPRZEDAŻY (w zbiorze są też apartments_rent_pl_*)
FILE_RE = re.compile(r"^apartments_pl_(20\d{2})_(\d{2})\.csv$", re.I)
INT_COLS = {"rooms", "floor_num", "floor_count", "build_year"}


def file_sha1(path: str) -> str:
    h = hashlib.sha1()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def snapshot_from_name(name: str) -> date:
    m = FILE_RE.match(name)
    if not m:
        raise ValueError(f"Nie można wyłonić daty migawki z nazwy pliku: {name}")
    return date(int(m.group(1)), int(m.group(2)), 1)


def _clean(v, col):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if col in INT_COLS:
        return int(v)
    if hasattr(v, "item"):  # numpy scalar -> python
        return v.item()
    return v


def read_snapshot(path: str, run_id: str = None, checksum: str = None) -> list:
    """Czyta jeden plik migawki -> lista rekordów raw.offers."""
    name = os.path.basename(path)
    snapshot_date = snapshot_from_name(name)
    df = pd.read_csv(path)
    missing = set(COLUMN_MAP) - set(df.columns)
    if missing:  # kontrola zgodności schematu źródła -> błąd krytyczny
        raise ValueError(f"{name}: brak kolumn w źródle: {sorted(missing)}")
    df = df[list(COLUMN_MAP)].rename(columns=COLUMN_MAP)
    records = []
    for rec in df.to_dict(orient="records"):
        rec = {k: _clean(v, k) for k, v in rec.items()}
        rec["snapshot_date"] = snapshot_date
        rec["source_file"] = name
        rec["_run_id"] = run_id
        rec["_batch_checksum"] = checksum
        records.append(rec)
    return records


def discover_files(raw_root: str) -> list:
    directory = os.path.join(raw_root, RAW_SUBDIR)
    if not os.path.isdir(directory):
        return []
    return [os.path.join(directory, n) for n in sorted(os.listdir(directory))
            if FILE_RE.match(n)]


def load_all(raw_root: str = "/data/raw", run_id: str = None) -> dict:
    """Ładuje NOWE / ZMIENIONE migawki do raw.offers. Zwraca podsumowanie."""
    files = discover_files(raw_root)
    if not files:
        raise RuntimeError(
            f"Brak plików apartments_pl_YYYY_MM.csv w "
            f"{os.path.join(raw_root, RAW_SUBDIR)}")
    conn = connect()
    summary = {"files_seen": len(files), "files_loaded": 0,
               "files_skipped": 0, "inserted": 0, "updated": 0, "loaded": []}
    try:
        ensure_raw_tables(conn)
        for path in files:
            name = os.path.basename(path)
            checksum = file_sha1(path)
            if already_loaded(conn, SOURCE, name, checksum):
                print(f"[offers] {name}: już załadowany (sha1 {checksum[:8]}) — pomijam")
                summary["files_skipped"] += 1
                continue
            try:
                records = read_snapshot(path, run_id, checksum)
                ins, upd = upsert_conflicts(conn, "offers", records)
            except Exception as exc:
                conn.rollback()
                log_batch(conn, SOURCE, name, "failed", checksum=checksum,
                          run_id=run_id, message=str(exc)[:500])
                raise
            log_batch(conn, SOURCE, name, "success", checksum=checksum,
                      run_id=run_id, rows_in=len(records), rows_inserted=ins,
                      rows_updated=upd)
            print(f"[offers] {name}: {len(records)} wierszy "
                  f"(nowe {ins}, zaktualizowane {upd})")
            summary["files_loaded"] += 1
            summary["inserted"] += ins
            summary["updated"] += upd
            summary["loaded"].append(name)
        return summary
    finally:
        conn.close()
