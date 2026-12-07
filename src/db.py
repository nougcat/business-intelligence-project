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
            offer_id               text     NOT NULL,   -- kolumna `id` z Kaggle
            snapshot_date          date     NOT NULL,   -- z nazwy pliku (YYYY_MM)
            city                   text,
            region                 text,
            location               text,
            latitude               double precision,
            longitude              double precision,
            floor_num              integer,
            floor_count            integer,
            rooms                  integer,
            area_in_square_meters  numeric,
            total_price            numeric,
            market                 text,
            building_type          text,
            build_year             integer,
            centre_distance        numeric,
            poi_count              numeric,
            ownership              text,
            building_material      text,
            condition              text,
            has_parking_space      text,
            has_balcony            text,
            has_elevator           text,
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


#: Metadane techniczne warstwy Bronze — dokładane do KAŻDEJ tabeli raw.
#: _loaded_at: czas załadowania, _run_id: run_id z Airflow (identyfikator
#: paczki), _batch_checksum: sha1 pliku/paczki źródłowej.
META_COLUMNS = {
    "_loaded_at": "timestamptz NOT NULL DEFAULT now()",
    "_run_id": "text",
    "_batch_checksum": "text",
}

#: Kolumny dodane później do raw.offers (dla baz utworzonych starym DDL).
OFFERS_EXTRA = {
    "floor_count": "integer", "centre_distance": "numeric",
    "poi_count": "numeric", "ownership": "text", "building_material": "text",
    "condition": "text", "has_parking_space": "text", "has_balcony": "text",
    "has_elevator": "text",
}

#: Stan ładowania przyrostowego (watermark / pliki już przetworzone) oraz
#: dziennik alertów i wyników testów jakości.
META_DDL = [
    "CREATE SCHEMA IF NOT EXISTS meta",
    """
    CREATE TABLE IF NOT EXISTS meta.load_log (
        id              bigserial PRIMARY KEY,
        source          text        NOT NULL,   -- offers / nbp_rates / ...
        batch_key       text        NOT NULL,   -- nazwa pliku albo data paczki
        checksum        text,                   -- sha1 zawartości paczki
        run_id          text,                   -- run_id Airflow
        status          text        NOT NULL,   -- success / skipped / failed
        rows_in         integer,
        rows_inserted   integer,
        rows_updated    integer,
        watermark_before text,
        watermark_after  text,
        message         text,
        started_at      timestamptz NOT NULL DEFAULT now(),
        finished_at     timestamptz
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS meta.pipeline_alerts (
        id          bigserial PRIMARY KEY,
        dag_id      text,
        task_id     text,
        run_id      text,
        try_number  integer,
        error       text,
        created_at  timestamptz NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS meta.dq_results (
        id            bigserial PRIMARY KEY,
        run_id        text,
        phase         text,        -- pg (Silver) / duck (marts)
        test_name     text,
        model         text,
        status        text,        -- pass / warn / fail / error
        failures      integer,
        message       text,
        executed_at   timestamptz NOT NULL DEFAULT now()
    )
    """,
]


def connect():
    """Połączenie z PostgreSQL (zmienn PG* z compose.yaml / x-airflow-env)."""
    return psycopg2.connect()


def ensure_raw_tables(conn) -> None:
    """Tworzy schemat `raw` i wszystkie tabele surowe (jeśli brak)."""
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
        for ddl in RAW_DDL.values():
            cur.execute(ddl)
        for table in RAW_DDL:
            for col, typ in META_COLUMNS.items():
                cur.execute(f"ALTER TABLE {RAW_SCHEMA}.{table} "
                            f"ADD COLUMN IF NOT EXISTS {col} {typ}")
        for col, typ in OFFERS_EXTRA.items():
            cur.execute(f"ALTER TABLE {RAW_SCHEMA}.offers "
                        f"ADD COLUMN IF NOT EXISTS {col} {typ}")
        for ddl in META_DDL:
            cur.execute(ddl)
    conn.commit()


# ----------------------------------------------------------------------
# Stan ładowania przyrostowego (meta.load_log)
# ----------------------------------------------------------------------

def already_loaded(conn, source: str, batch_key: str, checksum: str) -> bool:
    """Czy ta sama paczka (nazwa + sha1) została już poprawnie załadowana."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM meta.load_log WHERE source = %s AND batch_key = %s "
            "AND checksum = %s AND status = 'success' LIMIT 1",
            (source, batch_key, checksum))
        return cur.fetchone() is not None


def last_checksum(conn, source: str):
    """sha1 ostatniej poprawnie załadowanej paczki danego źródła."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT checksum FROM meta.load_log WHERE source = %s "
            "AND status = 'success' ORDER BY finished_at DESC LIMIT 1",
            (source,))
        row = cur.fetchone()
        return row[0] if row else None


def log_batch(conn, source: str, batch_key: str, status: str, *,
              checksum=None, run_id=None, rows_in=None, rows_inserted=None,
              rows_updated=None, watermark_before=None, watermark_after=None,
              message=None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO meta.load_log (source, batch_key, checksum, run_id,
                   status, rows_in, rows_inserted, rows_updated,
                   watermark_before, watermark_after, message, finished_at)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, now())""",
            (source, batch_key, checksum, run_id, status, rows_in,
             rows_inserted, rows_updated,
             None if watermark_before is None else str(watermark_before),
             None if watermark_after is None else str(watermark_after),
             message))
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


def upsert_conflicts(conn, table: str, records: Iterable[dict],
                     commit: bool = True) -> tuple:
    """INSERT ... ON CONFLICT DO UPDATE wg PRIMARY KEY.

    Idempotentne: ponowne załadowanie tej samej paczki nie tworzy duplikatów
    (klucz główny), najwyżej nadpisuje wiersze tymi samymi wartościami.
    Zwraca (wstawione, zaktualizowane).
    """
    if table not in RAW_DDL:
        raise ValueError(f"unknown raw table: {table}")
    pk = RAW_PK[table]
    # Deduplikacja po kluczu głównym w obrębie paczki (ostatni wygrywa): bez
    # tego ON CONFLICT DO UPDATE rzuca CardinalityViolation.
    _seen = {}
    for _r in records:
        _seen[tuple(_r[c] for c in pk)] = _r
    records = list(_seen.values())
    if not records:
        return 0, 0
    cols = list(records[0].keys())
    inserted = updated = 0
    with conn.cursor() as cur:
        for i in range(0, len(records), 1000):
            flags = _upsert(cur, table, cols, records[i:i + 1000])
            ins = sum(1 for (f,) in flags if f)
            inserted += ins
            updated += len(flags) - ins
    if commit:
        conn.commit()
    return inserted, updated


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
        if "_loaded_at" not in updates:
            action += ", _loaded_at = now()"
    else:
        action = "DO NOTHING"
    # (xmax = 0) -> wiersz nowo wstawiony; inaczej zaktualizowany
    sql = (f"INSERT INTO {RAW_SCHEMA}.{table} ({', '.join(cols)}) "
           f"VALUES %s ON CONFLICT {conflict} {action} "
           f"RETURNING (xmax = 0)")
    return execute_values(cur, sql, [tuple(r[c] for c in cols) for r in batch],
                          page_size=len(batch), fetch=True)


def data_dir() -> str:
    """Katalog strefy surowej (bind mount ./data w kontenerach)."""
    return os.environ.get("DATA_DIR", "/data")
