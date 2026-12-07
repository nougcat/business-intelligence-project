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

import os
from datetime import date

import requests
from lxml import etree

from db import connect, ensure_raw_tables, upsert_conflicts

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
        obowiazuje_od = poz.get("obowiazuje_od")
        if not (wartosc and obowiazuje_od):
            continue
        records.append({
            "data_obowiazywania": date.fromisoformat(obowiazuje_od),
            "rodzaj_stopy": nazwa,
            "wartosc": wartosc,
            "trend": poz.get("trend"),
        })
    return records


def load(records) -> int:
    """Zapis do PostgreSQL (INSERT ... ON CONFLICT, klucz: data + rodzaj)."""
    conn = connect()
    try:
        ensure_raw_tables(conn)
        return upsert_conflicts(conn, "nbp_rates", records)
    finally:
        conn.close()


def fetch_and_load(dest_dir: str = None) -> int:
    """Pełny cykl: pobierz bieżące + archiwum i załaduj do bazy."""
    all_records = []
    for url in (URL_ARCHIVE, URL_CURRENT):
        xml_text = fetch(url, dest_dir)
        all_records.extend(parse(xml_text))
    if not all_records:
        raise RuntimeError("NBP: nie udało się sparsować żadnej stopy")
    return load(all_records)
