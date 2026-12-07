"""Import transakcji z Rejestru Cen Nieruchomości (RCN) przez WFS.

Źródło: zbiorcza usługa WFS/WMS GUGiK:
  https://mapy.geoportal.gov.pl/wss/service/rcn
(usługa tymczasowa GUGiK agregująca powiatowe RCN; ok. 320 powiatów,
dla Wrocławia TERYT 0264). Sprawdź warstwy (typeNames) przez GetCapabilities:
  https://mapy.geoportal.gov.pl/wss/service/rcn?SERVICE=WFS&REQUEST=GetCapabilities

Zakres danych (jak w planie): ostatnie 4 miesiące ponownie co poniedziałek
(nowsza wersja wpisu zastępuje starszą), pełna historia ładowana jednorazowo
(parametr months_back).

Obejścia znanych błędów usługi (plan, slajd 24):
  1. Filtr dat "mniejsza niż X" zwraca RÓWNIEŻ rekordy z dnia X — dlatego
     od daty końcowej odejmujemy 1 dzień, a parser dodatkowo weryfikuje,
     że data transakcji mieści się w żądanym miesiącu (podwójna kontrola).
  2. Prośba o współrzędne GPS (EPSG:4326) bywa ignorowana — usługa zwraca
     PL-1992 (EPSG:2180) / PL-2001 (EPSG:2177) — dlatego przeliczamy
     współrzędne z GML samodzielnie (funkcja pl_cartesian_to_wgs84).
  3. Kontrola spójności: po pobraniu porównujemy sumę kontrolną z poprzednim
     pobraniem tego samego miesiąca i logujemy różnice.

Uruchamiane przez DAG dags/rcn_transactions.py (poniedziałek ~3:00).
"""

from __future__ import annotations

import hashlib
import os
import re
from datetime import date, timedelta
from math import cos, radians, sin, sqrt, tan

import requests
from lxml import etree

from db import connect, ensure_raw_tables, replace_partition

#: Bazowy adres usługi WFS RCN (zbiorcza usługa GUGiK).
WFS_URL = "https://mapy.geoportal.gov.pl/wss/service/rcn"

#: Nazwa warstwy (typeNames) z GetCapabilities — dopasuj do usługi!
#: Możliwe wartości zweryfikujesz otwierając w przeglądarce:
#:   {WFS_URL}?SERVICE=WFS&VERSION=2.0.0&REQUEST=GetCapabilities
TYPE_NAME = "ms:lokale"  # z GetCapabilities (ms:lokale/budynki/dzialki/powiaty)

#: TERYT gminy (Wrocław = 0264); filtr w CQL/OGC zależnie od usługi.
TERYT = "0264"

#: Mapa atrybutów GML -> kolumny raw_rcn_lokal. Wartości to listy możliwych
#: nazw elementów w GML (bierze pierwszą znalezioną). Jest to PLACEHOLDER —
#: dopasuj do schematu usługi (DescribeFeatureType / przykładowy GetFeature).
FIELDS = {
    "transaction_id": ["idTransakcji", "transakcjaId", "ID_TRANSAKCJI",
                       "id"],
    "wersja_wpisu": ["wersjaWpisu", "wersja", "WERSJA"],
    "data_dokumentu": ["dataDokumentu", "dataAktu", "dataDok"],
    "data_transakcji": ["dataTransakcji", "dataTrans", "dataTransakcjiw",
                        "DATA_TRANSAKCJI"],
    "cena": ["cena", "wartoscCeny", "CENA"],
    "powierzchnia": ["powierzchnia", "powUzytkowa", "POWIERZCHNIA"],
    "cena_m2": ["cenaZaM2", "cenaM2", "CENA_M2"],
    "rodzaj_rynku": ["rodzajRynku", "RYNEK"],
    "rodzaj_transakcji": ["rodzajTransakcji", "rodzaj", "RODZAJ_TRANSAKCJI"],
    "typ_budynku": ["typBudynku", "rodzajBudynku", "TYP_BUDYNKU"],
    "miasto": ["miasto", "miejscowosc", "MIEJSCOWOSC"],
    "ulica": ["ulica", "ULICA"],
    "teryt": ["teryt", "identyfikatorTERYT", "TERYT"],
}

#: Kolejność osi w gml:posList. Usługi geoportalu zwracają (x=Northing,
#: y=Easting), więc domyślnie True. UWAGA: w PL-1992/PL-2001 obie wartości
#: są rzędu setek tysięcy (False Northing = -5 300 000) — nie da się jej
#: zgadnąć po wielkości liczb. Jeśli po pierwszym imporcie punkty leżą
#: w złym miejscu, porównaj z próbką z usługi i ewentualnie przestaw False.
POSLIST_NORTHING_FIRST = True

# ----------------------------------------------------------------------
# Geodezja: odwzorowanie płaskie (PL-1992 / PL-2001) -> WGS84 (GPS)
# ----------------------------------------------------------------------
GRS80_A = 6378137.0
GRS80_F = 1.0 / 298.257222101

#: strefy odwzorowań: EPSG -> (centralny południk, skala, false easting)
#: PL-1992 (EPSG:2180): 19°E, k=0.9993; PL-2001 (EPSG:2177): 21°E, k=0.9997
#: (PL-2001 ma strefy 5-8; 2177 = strefa 7, obowiązuje dla Wrocławia)
ZONES = {
    "2180": (radians(19.0), 0.9993),
    "2177": (radians(21.0), 0.9997),
}
FALSE_EASTING = 500000.0
FALSE_NORTHING = -5300000.0


def pl_to_wgs84(x: float, y: float, epsg: str = "2180"):
    """Rekord EPSG:2180/2177 (northing, easting) -> (lat, lon) WGS84.

    Odwrotne odwzorowanie Merkatora poprzecznego (wzory standardowe,
    dokładność ~metry — wystarczająca dla kwadratów 1 km z planu).
    """
    if epsg == "4326":
        return x, y  # już GPS
    lon0, k0 = ZONES[epsg]
    a, f = GRS80_A, GRS80_F
    e2 = f * (2 - f)
    ep2 = e2 / (1 - e2)

    northing = x - FALSE_NORTHING
    easting = y - FALSE_EASTING
    M = northing / k0
    mu = M / (a * (1 - e2 / 4 - 3 * e2 ** 2 / 64 - 5 * e2 ** 3 / 256))

    e1 = (1 - sqrt(1 - e2)) / (1 + sqrt(1 - e2))
    j1 = 3 * e1 / 2 - 27 * e1 ** 3 / 32
    j2 = 21 * e1 ** 2 / 16 - 55 * e1 ** 4 / 32
    j3 = 151 * e1 ** 3 / 96
    j4 = 1097 * e1 ** 4 / 512

    fp = (mu + j1 * sin(2 * mu) + j2 * sin(4 * mu)
          + j3 * sin(6 * mu) + j4 * sin(8 * mu))
    c1 = ep2 * cos(fp) ** 2
    t1 = tan(fp) ** 2
    n1 = a / sqrt(1 - e2 * sin(fp) ** 2)
    r1 = a * (1 - e2) / (1 - e2 * sin(fp) ** 2) ** 1.5
    d = easting / (n1 * k0)

    lat = fp - (n1 * tan(fp) / r1) * (
        d ** 2 / 2
        - (5 + 3 * t1 + 10 * c1 - 4 * c1 ** 2 - 9 * ep2) * d ** 4 / 24)
    lon = lon0 + (d - (1 + 2 * t1 + c1) * d ** 3 / 6
                  + (5 - 2 * c1 + 28 * t1 - 3 * c1 ** 2 + 8 * ep2
                     + 24 * t1 ** 2) * d ** 5 / 120) / cos(fp)
    from math import degrees
    return degrees(lat), degrees(lon)


# ----------------------------------------------------------------------
# Pobieranie WFS
# ----------------------------------------------------------------------

def month_range(year: int, month: int):
    """(pierwszy dzień, ostatni dzień) miesiąca."""
    start = date(year, month, 1)
    if month == 12:
        end = date(year, 12, 31)
    else:
        end = date(year, month + 1, 1) - timedelta(days=1)
    return start, end


def fetch_month(year: int, month: int, teryt: str = TERYT,
                out_dir: str = "/data/raw/rcn") -> str:
    """Pobiera jeden miesiąc transakcji przez GetFeature -> plik .gml.

    Filtr dat: od początku miesiąca do (ostatni dzień - 1), bo usługa na
    "data < X" zwraca też dzień X (błąd z planu). Parser i tak odrzuci
    rekordy spoza miesiąca.
    """
    start, end = month_range(year, month)
    end_safe = end - timedelta(days=1)  # obejście błędu #1

    params = {
        "SERVICE": "WFS",
        "VERSION": "2.0.0",
        "REQUEST": "GetFeature",
        "typeNames": TYPE_NAME,
        "srsName": "urn:ogc:def:crs:EPSG::2180",
        # Filtr: dopasuj do usługi. Warianty obsługiwane przez GeoServer/Geoportal:
        #   cql_filter=(dataTransakcji BETWEEN '...' AND '...') AND teryt='0264'
        #   albo OGC <fes:Filter> XML w POST.
        "CQL_FILTER": (
            f"dataTransakcji BETWEEN '{start.isoformat()}' "
            f"AND '{end_safe.isoformat()}' AND teryt='{teryt}'"
        ),
        "outputFormat": "text/xml; subtype=gml/3.2",
    }
    resp = requests.get(WFS_URL, params=params, timeout=180)
    resp.raise_for_status()
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"{year}-{month:02d}.gml")
    with open(path, "wb") as fh:
        fh.write(resp.content)

    # kontrola spójności (plan: test sum kontrolnych przy ponownym pobraniu)
    checksum = hashlib.sha1(resp.content).hexdigest()
    marker = path + ".sha1"
    if os.path.exists(marker):
        prev = open(marker).read().strip()
        if prev != checksum:
            print(f"[rcn] UWAGA: {year}-{month:02d} zmienił zawartość "
                  f"(poprzednio {prev[:8]}, teraz {checksum[:8]})")
    with open(marker, "w") as fh:
        fh.write(checksum)
    return path


def fetch_recent(months_back: int, out_dir: str = "/data/raw/rcn") -> list:
    """Pobiera ostatnie `months_back` miesięcy (pełnych) + bieżący."""
    today = date.today()
    paths = []
    for offset in range(months_back, -1, -1):
        # miesiąc bieżący i `months_back` poprzednich
        y, m = (today.year, today.month)
        for _ in range(offset):
            m -= 1
            if m == 0:
                m, y = 12, y - 1
        paths.append(fetch_month(y, m, out_dir=out_dir))
    return paths


# ----------------------------------------------------------------------
# Parsowanie GML
# ----------------------------------------------------------------------

_NUM_RE = re.compile(r"[-+]?\d+(?:\.\d+)?")


def _localname(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def parse_gml(path: str, rok_miesiac: str = None):
    """Parsuje GML -> lista rekordów raw_rcn_lokal.

    Pola opisowe wg mapy FIELDS (PLACEHOLDER — dopasuj do schematu usługi),
    geometria z gml:posList (dwie liczby; kolejność osi wg stałej
    POSLIST_NORTHING_FIRST — w PL-1992/2001 obie wartości są rzędu setek
    tysięcy, więc nie da się jej zgadnąć po wielkości).
    """
    if rok_miesiac is None:
        rok_miesiac = re.search(r"(20\d{2})-(\d{2})", os.path.basename(path)).group(0)

    records = []
    epsg = "2180"  # domyślnie; nadpisywane przez srsName z pliku

    context = etree.iterparse(path, events=("start", "end"))
    feature, geom = None, None
    for action, elem in context:
        name = _localname(elem.tag)
        if action == "start":
            if name in ("featureMember", "member"):
                feature, geom = {}, None
            continue
        # --- koniec elementu ---
        if name in ("featureMember", "member"):
            if feature:
                rec = _finalize(feature, geom, epsg, rok_miesiac, path)
                if rec:
                    records.append(rec)
            feature, geom = None, None
        elif feature is not None:
            if name == "posList" and elem.text:
                nums = _NUM_RE.findall(elem.text)
                if len(nums) >= 2:
                    xv, yv = float(nums[0]), float(nums[1])
                    if POSLIST_NORTHING_FIRST:
                        geom = (xv, yv)  # (northing, easting)
                    else:
                        geom = (yv, xv)
            elif name == "srsName" and elem.text:
                m = re.search(r"EPSG::?(\d+)", elem.text or "")
                if m:
                    epsg = m.group(1)
            else:
                for column, aliases in FIELDS.items():
                    if name in aliases:
                        feature[column] = (elem.text or "").strip()
    return records


def _finalize(feature: dict, geom, epsg: str, rok_miesiac: str,
              path: str) -> dict | None:
    """Waliduje i kompletuje rekord (kontrola dat z planu, GPS z GML)."""
    tx_date = feature.get("data_transakcji")
    if not tx_date or not feature.get("transaction_id"):
        return None
    try:
        tx_date = date.fromisoformat(tx_date[:10])
    except ValueError:
        return None
    # podwójna kontrola dat (błąd #1 z planu): tylko żądany miesiąc
    if tx_date.strftime("%Y-%m") != rok_miesiac:
        return None

    lat = lon = None
    if geom:
        try:
            lat, lon = pl_to_wgs84(geom[0], geom[1], epsg)
        except Exception:
            lat = lon = None

    return {
        "transaction_id": feature["transaction_id"],
        "wersja_wpisu": int(feature.get("wersja_wpisu") or 1),
        "data_dokumentu": feature.get("data_dokumentu"),
        "data_transakcji": tx_date,
        "rok_miesiac": rok_miesiac,
        "cena": feature.get("cena"),
        "powierzchnia": feature.get("powierzchnia"),
        "cena_m2": feature.get("cena_m2"),
        "rodzaj_rynku": feature.get("rodzaj_rynku"),
        "rodzaj_transakcji": feature.get("rodzaj_transakcji"),
        "typ_budynku": feature.get("typ_budynku"),
        "miasto": feature.get("miasto"),
        "ulica": feature.get("ulica"),
        "teryt": feature.get("teryt"),
        "latitude": lat,
        "longitude": lon,
        "source_file": os.path.basename(path),
    }


def load(records, rok_miesiac: str) -> int:
    """Ładuje miesiąc do raw_rcn_lokal (DELETE miesiąca + INSERT)."""
    conn = connect()
    try:
        ensure_raw_tables(conn)
        return replace_partition(
            conn, "rcn_lokal", records,
            "DELETE FROM raw.raw_rcn_lokal WHERE rok_miesiac = %s",
            [rok_miesiac],
        )
    finally:
        conn.close()
