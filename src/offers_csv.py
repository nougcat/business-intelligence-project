"""Import ofert mieszkań (Kaggle "Apartment Prices in Poland") do PostgreSQL.

Źródło: zbiór Kaggle z migawkami ofert sprzedarzy mieszkań w Polsce
(11 plików CSV, po jednym na miesiąc, spakowane w apartments_pl.zip).
Pobierz zbiór ręcznie z Kaggle i umieść ZIP (albo rozpakowane CSV)
w katalogu strefy surowej: data/raw/offers/.

Klucz przyrostowy (jak w planie): (offer_id, snapshot_date), gdzie
offer_id to hasz treści rekordu, a snapshot_date — data migawki
(wywodziwana z nazwy pliku, np. apartments_pl_2023_08.csv -> 2023-08-01).

Uruchamiane przez DAG dags/kaggle_offers.py (jednorazowo / ręcznie).
"""

from __future__ import annotations

import hashlib
import math
import os
import re
import zipfile
from datetime import date

import pandas as pd

from db import connect, ensure_raw_tables, upsert_conflicts

RAW_SUBDIR = "offers"

#: mapa kolumn zbioru Kaggle -> kolumny raw_offers.
#: Dostosowane do nowszej wersji zbioru "Apartment Prices in Poland"
#: (kolumny camelCase: squareMeters, buildYear, type, price, ...).
#: Kolumny raw_offers region/location/market nie występują w tej wersji
#: zbioru — zostaną NULL (są nullowalne), co nie przeszkadza w ładowaniu.
#: Jeśli w pobranym pliku nazwy się różnią, dopisz/edytuj mapę poniżej.
COLUMN_MAP = {
    "city": "city",
    "type": "building_type",
    "squareMeters": "area_in_square_meters",
    "rooms": "rooms",
    "floor": "floor_num",
    "buildYear": "build_year",
    "latitude": "latitude",
    "longitude": "longitude",
    "price": "total_price",
}


def offer_id(row: dict) -> str:
    """Stabilny identyfikator oferty = hasz treści rekordu."""
    payload = "|".join(str(v) for v in row.values())
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


def snapshot_from_name(name: str) -> date:
    """apartments_pl_2023_08.csv -> 2023-08-01 (z nazwy pliku)."""
    m = re.search(r"(20\d{2})[_-]?(\d{2})", name)
    if m:
        return date(int(m.group(1)), int(m.group(2)), 1)
    raise ValueError(f"Nie można wyłonić daty migawki z nazwy pliku: {name}")


def read_snapshot(path: str):
    """Czyta jeden plik migawki (CSV lub wpis w ZIP) -> lista rekordów."""
    frames = []
    if path.endswith(".zip"):
        with zipfile.ZipFile(path) as zf:
            for member in zf.namelist():
                if member.lower().endswith(".csv"):
                    with zf.open(member) as fh:
                        frames.append(pd.read_csv(fh))
    else:
        frames.append(pd.read_csv(path))

    snapshot_date = snapshot_from_name(os.path.basename(path))
    records = []
    for df in frames:
        df = df.rename(columns={k: v for k, v in COLUMN_MAP.items()})
        for tup in df.itertuples(index=False):
            rec = {col: getattr(tup, col, None)
                   for col in set(COLUMN_MAP.values())
                   if hasattr(tup, col)}
            # NaN (puste komórki CSV) -> None, inaczej Postgres odrzuca NaN
            # w kolumnach integer: "integer out of range".
            rec = {k: (None if isinstance(v, float) and math.isnan(v) else v)
                   for k, v in rec.items()}
            rec["offer_id"] = offer_id(rec)
            rec["snapshot_date"] = snapshot_date
            rec["source_file"] = os.path.basename(path)
            records.append(rec)
    return records


def discover_files(raw_root: str) -> list:
    """Znajduje pliki do importu: data/raw/offers/*.zip i *.csv."""
    directory = os.path.join(raw_root, RAW_SUBDIR)
    files = []
    if os.path.isdir(directory):
        for name in sorted(os.listdir(directory)):
            if name.lower().endswith((".zip", ".csv")) and not name.startswith("."):
                files.append(os.path.join(directory, name))
    return files


def load_all(raw_root: str = "/data/raw") -> int:
    """Ładuje wszystkie migawki do raw_offers (idempotentnie)."""
    files = discover_files(raw_root)
    if not files:
        raise RuntimeError(
            f"Brak plików ofert w {os.path.join(raw_root, RAW_SUBDIR)}. "
            "Pobierz zbiór z Kaggle (Apartment Prices in Poland) i umieść "
            "apartments_pl.zip w tym katalogu."
        )
    conn = connect()
    try:
        ensure_raw_tables(conn)
        total = 0
        for path in files:
            records = read_snapshot(path)
            total += upsert_conflicts(conn, "offers", records)
        return total
    finally:
        conn.close()
