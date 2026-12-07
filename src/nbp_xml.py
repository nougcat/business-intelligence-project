"""Import stóp procentowych NBP (XML) do PostgreSQL (raw.nbp_rates).

Źródła (adresy stałe, publiczne):
  * bieżące stopy:   https://static.nbp.pl/dane/stopy/stopy_procentowe.xml
  * archiwum zmian:  https://static.nbp.pl/dane/stopy/stopy_procentowe_archiwum.xml

Format (w obu plikach ten sam): elementy <pozycja id="ref" nazwa="..."
oprocentowanie="3,75" trend="spadek" obowiazuje_od="2026-03-05" />.
Klucz przyrostowy: (data obowiązywania, rodzaj stopy) — jak w planie.

Uwaga z planu (warstwa staging): wartości mają przecinek dziesiętny
("3,75") — zamieniamy na kropkę przy zapisie do numeric.

Uruchamiane przez DAG dags/nbp_rates.py (codziennie rano).
"""

from __future__ import annotations

import hashlib
import os
from datetime import date

import requests
from lxml import etree

from db import (connect, ensure_raw_tables, last_checksum, log_batch,
                upsert_conflicts)

SOURCE = "nbp_rates"

URL_CURRENT = "https://static.nbp.pl/dane/stopy/stopy_procentowe.xml"
URL_ARCHIVE = "https://static.nbp.pl/dane/stopy/stopy_procentowe_archiwum.xml"

#: id pozycji z pliku NBP -> nasza nazwa stopy
RATE_IDS = {
    "ref": "stopa_referencyjna",
    "lom": "stopa_lombardowa",
    "dep": "stopa_depozytowa",
    "red": "stopa_redyskontowa",
    "dys": "stopa_dyskontowa",
}


def fetch(url: str, dest_dir: str = None) -> bytes:
    """Pobiera plik XML do bufora (data/raw/nbp/). Zwraca SUROWE bajty.

    Uwaga: zwracamy resp.content (bajty), a NIE resp.text. Pliki NBP mają
    BOM i nagłówek 'text/xml' bez charsetu, więc requests dekodowałby je jako
    ISO-8859-1 — po re-enkodowaniu do UTF-8 lxml zgłaszał "Start tag expected,
    '<' not found". Bajty parsują się poprawnie (lxml czyta deklarację XML).
    """
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    if dest_dir:
        os.makedirs(dest_dir, exist_ok=True)
        name = url.rsplit("/", 1)[-1]
        with open(os.path.join(dest_dir, name), "wb") as fh:
            fh.write(resp.content)
    return resp.content


def parse(xml_text):
    """Parsuje XML NBP -> lista rekordów raw_nbp_rates.

    Przyjmuje bajty (z fetch) lub str; bajty parsujemy wprost, żeby lxml
    sam odczytał kodowanie z deklaracji XML.
    """
    records = []
    data = xml_text if isinstance(xml_text, (bytes, bytearray)) else xml_text.encode("utf-8")
    root = etree.fromstring(data)
    for poz in root.iter("{*}pozycja"):
        rate_id = poz.get("id")
        nazwa = RATE_IDS.get(rate_id)
        if nazwa is None:  # nieznana stopa — pomijamy z ostrzeżeniem
            continue
        # "3,75" -> "3.75" (przecinek dziesiętny w plikach NBP)
        wartosc = (poz.get("oprocentowanie") or "").replace(",", ".")
        # bieżący plik: atrybut na <pozycja>; archiwum: na nadrzędnym <pozycje>
        parent = poz.getparent()
        obowiazuje_od = poz.get("obowiazuje_od") or (
            parent.get("obowiazuje_od") if parent is not None else None)
        if not (wartosc and obowiazuje_od):
            continue
        records.append({
            "data_obowiazywania": date.fromisoformat(obowiazuje_od),
            "rodzaj_stopy": nazwa,
            "wartosc": wartosc,
            "trend": poz.get("trend"),
        })
    return records


def fetch_and_load(dest_dir: str = None, run_id: str = None) -> dict:
    """Przyrostowe ładowanie stóp NBP.

    Stan: watermark = max(data_obowiazywania) w raw.nbp_rates oraz sha1
    ostatniej paczki w meta.load_log.
      * pliki XML bez zmian (ten sam sha1) -> nic nie ładujemy (skipped),
      * inaczej ładujemy tylko pozycje z data_obowiazywania >= watermark
        (>= a nie >: korekta wartości z dnia watermarku też wejdzie),
      * upsert po (data_obowiazywania, rodzaj_stopy) -> idempotencja.
    """
    contents = [fetch(url, dest_dir) for url in (URL_ARCHIVE, URL_CURRENT)]
    checksum = hashlib.sha1(b"".join(contents)).hexdigest()
    all_records = [r for c in contents for r in parse(c)]
    if not all_records:
        raise RuntimeError("NBP: nie udało się sparsować żadnej stopy")

    batch_key = date.today().isoformat()
    conn = connect()
    try:
        ensure_raw_tables(conn)
        with conn.cursor() as cur:
            cur.execute("SELECT max(data_obowiazywania) FROM raw.nbp_rates")
            watermark = cur.fetchone()[0]
        if watermark is not None and last_checksum(conn, SOURCE) == checksum:
            log_batch(conn, SOURCE, batch_key, "skipped", checksum=checksum,
                      run_id=run_id, rows_in=0, rows_inserted=0,
                      rows_updated=0, watermark_before=watermark,
                      watermark_after=watermark,
                      message="pliki NBP bez zmian")
            print(f"[nbp] bez zmian (sha1 {checksum[:8]}), watermark {watermark}")
            return {"inserted": 0, "updated": 0, "watermark": str(watermark),
                    "skipped": True}
        new = [r for r in all_records
               if watermark is None or r["data_obowiazywania"] >= watermark]
        for r in new:
            r["_run_id"] = run_id
            r["_batch_checksum"] = checksum
        ins, upd = upsert_conflicts(conn, "nbp_rates", new)
        wm_after = max(r["data_obowiazywania"] for r in all_records)
        log_batch(conn, SOURCE, batch_key, "success", checksum=checksum,
                  run_id=run_id, rows_in=len(new), rows_inserted=ins,
                  rows_updated=upd, watermark_before=watermark,
                  watermark_after=wm_after)
        print(f"[nbp] watermark {watermark} -> {wm_after}: "
              f"{len(new)} pozycji (nowe {ins}, zaktualizowane {upd})")
        return {"inserted": ins, "updated": upd, "watermark": str(wm_after),
                "skipped": False}
    finally:
        conn.close()
