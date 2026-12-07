"""Raport jakości danych z wyników dbt (target*/run_results.json).

Zapisuje wynik każdego testu do meta.dq_results i generuje raport HTML
/data/reports/dq_<run>.html (+ kopia dq_latest.html) z podsumowaniem:
testy pass/warn/fail, liczba rekordów w Bronze/Silver/kwarantannie.
"""

from __future__ import annotations

import html
import json
import os
import re
import shutil
from datetime import datetime

from db import connect, ensure_raw_tables

PHASES = {"pg": "/opt/airflow/dbt/target_pg/run_results.json",
          "duck": "/opt/airflow/dbt/target_duck/run_results.json"}

COUNTS_SQL = [
    ("Bronze", "raw.offers", "SELECT count(*) FROM raw.offers"),
    ("Bronze", "raw.nbp_rates", "SELECT count(*) FROM raw.nbp_rates"),
    ("Silver", "public.stg_offers", "SELECT count(*) FROM public.stg_offers"),
    ("Silver", "public.int_offers", "SELECT count(*) FROM public.int_offers"),
    ("Kwarantanna", "public.quarantine_offers",
     "SELECT count(*) FROM public.quarantine_offers"),
    ("Silver", "public.stg_nbp_rates", "SELECT count(*) FROM public.stg_nbp_rates"),
]


def _model_of(unique_id: str) -> str:
    # test.projbi.not_null_int_offers_obs_id.abc123 -> not_null_int_offers_obs_id
    parts = unique_id.split(".")
    return parts[2] if len(parts) > 2 else unique_id


def build(run_id: str, out_dir: str = "/data/reports") -> dict:
    conn = connect()
    ensure_raw_tables(conn)
    tests, models = [], []
    for phase, path in PHASES.items():
        if not os.path.exists(path):
            continue
        # pomijamy wyniki z poprzednich uruchomień (stary plik)
        data = json.load(open(path))
        for r in data.get("results", []):
            uid = r.get("unique_id", "")
            row = {"phase": phase, "name": _model_of(uid),
                   "status": r.get("status"),
                   "failures": r.get("failures"),
                   "message": (r.get("message") or "")[:300],
                   "time": round(r.get("execution_time") or 0, 2)}
            (tests if uid.startswith("test.") else models).append(row)

    with conn.cursor() as cur:
        for t in tests:
            cur.execute(
                "INSERT INTO meta.dq_results (run_id, phase, test_name, model,"
                " status, failures, message) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                (run_id, t["phase"], t["name"],
                 re.sub(r"^(not_null|unique|accepted_values|accepted_range|"
                        r"relationships|dbt_utils_\w+?)_", "", t["name"]),
                 t["status"], t["failures"], t["message"]))
        counts = []
        for layer, name, sql in COUNTS_SQL:
            try:
                cur.execute(sql)
                counts.append((layer, name, cur.fetchone()[0]))
            except Exception:
                conn.rollback()
                counts.append((layer, name, "brak"))
        cur.execute("SELECT reject_reason, count(*) FROM public.quarantine_offers"
                    " GROUP BY 1 ORDER BY 2 DESC")
        reasons = cur.fetchall()
        cur.execute("SELECT source, batch_key, status, rows_in, rows_inserted,"
                    " rows_updated, watermark_after, finished_at"
                    " FROM meta.load_log ORDER BY id DESC LIMIT 15")
        loads = cur.fetchall()
    conn.commit()
    conn.close()

    summary = {s: sum(1 for t in tests if t["status"] == s)
               for s in ("pass", "warn", "fail", "error")}
    os.makedirs(out_dir, exist_ok=True)
    safe = re.sub(r"[^0-9A-Za-z_-]", "_", run_id or "manual")
    path = os.path.join(out_dir, f"dq_{safe}.html")
    with open(path, "w") as fh:
        fh.write(_html(run_id, summary, tests, models, counts, reasons, loads))
    shutil.copy(path, os.path.join(out_dir, "dq_latest.html"))
    print(f"[dq] testy: {summary} -> {path}")
    return summary


def _table(headers, rows, cls=None):
    out = ["<table><tr>" + "".join(f"<th>{h}</th>" for h in headers) + "</tr>"]
    for r in rows:
        c = f' class="{cls(r)}"' if cls else ""
        out.append(f"<tr{c}>" + "".join(
            f"<td>{html.escape(str(v) if v is not None else '')}</td>" for v in r)
            + "</tr>")
    return "\n".join(out) + "</table>"


def _html(run_id, summary, tests, models, counts, reasons, loads):
    order = {"fail": 0, "error": 0, "warn": 1, "pass": 2}
    tests = sorted(tests, key=lambda t: (order.get(t["status"], 3), t["name"]))
    return f"""<!DOCTYPE html><html lang="pl"><meta charset="utf-8">
<title>Raport jakości danych — {html.escape(run_id or '')}</title>
<style>
body{{font-family:system-ui,sans-serif;margin:2rem;color:#1f2328;max-width:1200px}}
h1{{font-size:1.5rem}} h2{{font-size:1.1rem;margin-top:2rem}}
table{{border-collapse:collapse;width:100%;font-size:.85rem}}
th,td{{border-bottom:1px solid #d0d7de;padding:.35rem .5rem;text-align:left}}
th{{background:#f6f8fa}}
.kpi{{display:inline-block;padding:.8rem 1.2rem;margin-right:.6rem;border-radius:8px;background:#f6f8fa}}
.kpi b{{display:block;font-size:1.6rem}}
tr.fail td,tr.error td{{background:#ffebe9}} tr.warn td{{background:#fff8c5}}
</style>
<h1>Raport jakości danych (dbt tests)</h1>
<p>Uruchomienie: <code>{html.escape(run_id or '')}</code> · wygenerowano {datetime.now():%Y-%m-%d %H:%M}</p>
<div><span class="kpi">pass<b>{summary['pass']}</b></span>
<span class="kpi">warn<b>{summary['warn']}</b></span>
<span class="kpi">fail<b>{summary['fail']}</b></span>
<span class="kpi">error<b>{summary['error']}</b></span></div>
<h2>Liczności warstw</h2>
{_table(["Warstwa", "Tabela", "Wiersze"], counts)}
<h2>Kwarantanna — powody odrzucenia</h2>
{_table(["Powód", "Liczba rekordów"], reasons)}
<h2>Testy</h2>
{_table(["Faza", "Test", "Status", "Błędnych rekordów", "Komunikat"],
        [(t["phase"], t["name"], t["status"], t["failures"], t["message"]) for t in tests],
        cls=lambda r: r[2])}
<h2>Ostatnie paczki (meta.load_log)</h2>
{_table(["Źródło", "Paczka", "Status", "Wiersze", "Nowe", "Zaktual.", "Watermark", "Zakończono"], loads)}
<h2>Modele</h2>
{_table(["Faza", "Model", "Status", "Wiersze/komunikat", "Czas [s]"],
        [(m["phase"], m["name"], m["status"], m["message"], m["time"]) for m in models])}
</html>"""
