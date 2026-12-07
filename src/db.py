"""Wspólny helper bazodanowy dla loaderów (src/*.py).

Połączenie bierze się ze standardowych zmiennych libpq (PGHOST, PGPORT,
PGUSER, PGPASSWORD, PGDATABASE) ustawionych w compose.yaml
(x-airflow-env), więc wystarczy `psycopg2.connect()` bez argumentów.

Schemat danych: baza `staging`, schemat `raw` z tabelami raw_rcn_lokal,
raw_offers, raw_nbp_rates, raw_osm_poi. dbt (target "pg") czyta je jako
źródła (models/sources.yml) i buduje warstwy staging/intermediate w
schemacie public.
"""

from __future__ import annotations

import os
from typing import Iterable, Sequence

import psycopg2
from psycopg2.extras import execute_values

RAW_SCHEMA = "raw"

#: Klucze główne tabel surowych — cel ON CONFLICT w _upsert.
RAW_PK = {
    "nbp_rates": ["data_obowiazywania", "rodzaj_stopy"],
    "offers": ["offer_id", "snapshot_date"],
    "osm_poi": ["osm_id", "osm_type"],
    "rcn_lokal": ["transaction_id", "wersja_wpisu"],
}

#: DDL tabel surowych. CREATE TABLE IF NOT EXISTS — ładowanie jest
#: idempotentne (kolejne uruchomienia uzupełniają / nadpisują dane).
RAW_DDL = {
    "nbp_rates": """
        CREATE TABLE IF NOT EXISTS raw.nbp_rates (
            data_obowiazywania date        NOT NULL,
            rodzaj_stopy        text       NOT NULL,
            wartosc             numeric(6,3) NOT NULL,
            trend               text,
            pobrano             timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (data_obowiazywania, rodzaj_stopy)
        )
    """,
    "offers": """
        CREATE TABLE IF NOT EXISTS raw.offers (
            offer_id               text     NOT NULL,
            snapshot_date          date     NOT NULL,
            city                   text,
            region                 text,
            location               text,
            latitude               double precision,
            longitude              double precision,
            floor_num              integer,
            rooms                  integer,
            area_in_square_meters  numeric,
            total_price            numeric,
            market                 text,
            building_type          text,
            build_year             integer,
            source_file            text     NOT NULL,
            PRIMARY KEY (offer_id, snapshot_date)
        )
    """,
    "osm_poi": """
        CREATE TABLE IF NOT EXISTS raw.osm_poi (
            osm_id        bigint   NOT NULL,
            osm_type      text     NOT NULL,
            rodzaj        text     NOT NULL,
            name          text,
            latitude      double precision,
            longitude     double precision,
            tags          jsonb,
            downloaded_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (osm_id, osm_type)
        )
    """,
    "rcn_lokal": """
        CREATE TABLE IF NOT EXISTS raw.rcn_lokal (
            transaction_id  text    NOT NULL,
            wersja_wpisu    integer NOT NULL DEFAULT 1,
            data_dokumentu  date,
            data_transakcji date    NOT NULL,
            rok_miesiac     text    NOT NULL,   -- YYYY-MM, klucz odświeżania
            cena            numeric,
            powierzchnia    numeric,
            cena_m2         numeric,
            rodzaj_rynku    text,
            rodzaj_transakcji text,
            typ_budynku     text,
            miasto          text,
            ulica           text,
            teryt           text,
            latitude        double precision,
            longitude       double precision,
            source_file     text    NOT NULL,
            PRIMARY KEY (transaction_id, wersja_wpisu)
        )
    """,
}


def connect():
    """Połączenie z PostgreSQL (zmienn PG* z compose.yaml / x-airflow-env)."""
    return psycopg2.connect()


def ensure_raw_tables(conn) -> None:
    """Tworzy schemat `raw` i wszystkie tabele surowe (jeśli brak)."""
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
        for ddl in RAW_DDL.values():
            cur.execute(ddl)
    conn.commit()


def replace_partition(conn, table: str, records: Iterable[dict],
                      delete_sql: str, params: Sequence = ()) -> int:
    """Idempotentne ładowanie: DELETE wg klucza partycji + INSERT.

    Przykład (nadpisanie jednego miesiąca RCN):
        replace_partition(conn, "rcn_lokal", rows,
                          "DELETE FROM raw.rcn_lokal WHERE rok_miesiac = %s",
                          [month])
    """
    if table not in RAW_DDL:
        raise ValueError(f"unknown raw table: {table}")
    cols = None
    with conn.cursor() as cur:
        cur.execute(delete_sql, params)
        n = 0
        batch = []
        for rec in records:
            if cols is None:  # kolumny z pierwszego rekordu
                cols = list(rec.keys())
            batch.append(rec)
            if len(batch) >= 500:
                _insert(cur, table, cols, batch)
                n += len(batch)
                batch = []
        if batch:
            _insert(cur, table, cols, batch)
            n += len(batch)
    conn.commit()
    return n


def upsert_conflicts(conn, table: str, records: Iterable[dict]) -> int:
    """INSERT ... ON CONFLICT DO UPDATE wg PRIMARY KEY (np. NBP, OSM)."""
    if table not in RAW_DDL:
        raise ValueError(f"unknown raw table: {table}")
    pk = RAW_PK[table]
    # Deduplikacja po kluczu głównym (ostatni wygrywa): bez tego ON CONFLICT
    # DO UPDATE rzuca CardinalityViolation, gdy w jednym INSERT trafią dwa
    # rekordy o tym samym kluczu (dane Kaggle mają zduplikowane wiersze).
    _seen = {}
    for _r in records:
        _seen[tuple(_r[c] for c in pk)] = _r
    records = list(_seen.values())
    cols = None
    n = 0
    with conn.cursor() as cur:
        batch = []
        for rec in records:
            if cols is None:
                cols = list(rec.keys())
            batch.append(rec)
            if len(batch) >= 500:
                _upsert(cur, table, cols, batch)
                n += len(batch)
                batch = []
        if batch:
            _upsert(cur, table, cols, batch)
            n += len(batch)
    conn.commit()
    return n


def _placeholders(cols: Sequence[str]) -> str:
    return ", ".join(["%s"] * len(cols))


def _insert(cur, table: str, cols: Sequence[str], batch: list) -> None:
    sql = (f"INSERT INTO {RAW_SCHEMA}.{table} ({', '.join(cols)}) "
           f"VALUES %s")
    execute_values(cur, sql, [tuple(r[c] for c in cols) for r in batch])


def _upsert(cur, table: str, cols: Sequence[str], batch: list) -> None:
    # ON CONFLICT wymaga wskazania celu (kolumny klucza głównego); bez tego
    # Postgres zgłasza błąd składni. SET tylko dla kolumn spoza klucza.
    pk = RAW_PK[table]
    updates = [c for c in cols if c not in pk]
    conflict = f"({', '.join(pk)})"
    if updates:
        action = "DO UPDATE SET " + ", ".join(f"{c} = EXCLUDED.{c}" for c in updates)
    else:
        action = "DO NOTHING"
    sql = (f"INSERT INTO {RAW_SCHEMA}.{table} ({', '.join(cols)}) "
           f"VALUES %s ON CONFLICT {conflict} {action}")
    execute_values(cur, sql, [tuple(r[c] for c in cols) for r in batch])


def data_dir() -> str:
    """Katalog strefy surowej (bind mount ./data w kontenerach)."""
    return os.environ.get("DATA_DIR", "/data")
