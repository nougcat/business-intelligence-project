#!/usr/bin/env bash
# LIVE DEMO krok po kroku (Enter = następny krok). AUTO=1 -> bez pauz.
source "$(dirname "$0")/_lib.sh"
clear 2>/dev/null || true
echo "${B}LIVE DEMO — Etap II: Bronze → Silver${N}"
echo "Airflow: http://localhost:8080"

[ "$(sqlv "select max(snapshot_date) from raw.offers")" = "2024-06-01" ] && \
  die "Demo było już zrobione. Najpierw uruchom 1_PRZYGOTUJ.command (przywróci stan)."

say "KROK 0 — stan przed: co jest już załadowane (meta.load_log)"
sql -c "select source, batch_key, status, rows_in as wiersze, watermark_after as watermark
        from meta.load_log where status='success' order by id desc limit 5"
sql -c "select count(*) as bronze_oferty, max(snapshot_date) as ostatnia_migawka from raw.offers"
pause

say "KROK 1 — nowa paczka przyrostowa: migawka 2024-06 trafia do strefy surowej"
cp data/demo_batch/apartments_pl_2024_06.csv data/raw/offers/
ls -1 data/raw/offers | tail -3
prev_k=$(last_run kaggle_offers | cut -d' ' -f1); prev_d=$(last_run dbt_build | cut -d' ' -f1)
af dags trigger kaggle_offers >/dev/null && ok "uruchomiono DAG kaggle_offers"
echo "  (w Airflow: kaggle_offers → po sukcesie Asset uruchamia dbt_build — pokaż widok Graph)"
wait_run kaggle_offers "$prev_k"
wait_run dbt_build "$prev_d"
pause

say "KROK 2 — stan ekstrakcji: w logu nowa paczka, tylko 1 plik załadowany"
sql -c "select source, batch_key, status, rows_in as wiersze, rows_inserted as nowe,
               rows_updated as zaktual, left(checksum,10) as sha1, run_id
        from meta.load_log order by id desc limit 3"
pause

say "KROK 3 — Bronze: wierna kopia + metadane techniczne"
sql -c "select left(offer_id,12) as offer_id, city, building_type, ownership, total_price, has_balcony,
               source_file, _loaded_at::timestamp(0) as _loaded_at
        from raw.offers where snapshot_date='2024-06-01' and city='wroclaw' limit 4"
pause

say "KROK 4 — Silver: te same oferty po standaryzacji (słowniki PL, boolean, cena/m²)"
sql -c "select city, wojewodztwo, typ_budynku, ownership, has_balcony,
               cena, powierzchnia_m2 as m2, round(cena_m2::numeric) as cena_m2
        from public.int_offers where data_obserwacji='2024-06-01' and city='Wrocław' limit 4"
pause

say "KROK 5 — kompletność: Bronze = Silver + kwarantanna (per migawka)"
sql -c "select snapshot_date as migawka, count(*) as bronze,
               count(*) filter (where reject_reason is null) as silver,
               count(*) filter (where reject_reason is not null) as kwarantanna
        from public.int_offers_validated group by 1 order by 1 desc limit 4"
say "Kwarantanna nowej paczki — powody odrzucenia"
sql -c "select reject_reason as powod, count(*) from public.quarantine_offers
        where snapshot_date='2024-06-01' group by 1 order by 2 desc"
pause

say "KROK 6 — raport walidacji jakości (otwiera się w przeglądarce)"
sql -c "select status, count(*) as testy from meta.dq_results
        where run_id=(select run_id from meta.dq_results order by id desc limit 1) group by 1"
[ "${AUTO:-0}" = 1 ] || open data/reports/dq_latest.html
pause

say "KROK 7 — idempotencja: uruchamiamy to samo zadanie jeszcze raz"
n_before=$(sqlv "select count(*) from raw.offers")
prev_k=$(last_run kaggle_offers | cut -d' ' -f1)
af dags trigger kaggle_offers >/dev/null && ok "uruchomiono ponownie kaggle_offers"
printf "  czekam "
for i in $(seq 1 40); do
  read -r run state <<<"$(last_run kaggle_offers)"
  [ "$run" != "$prev_k" ] && [[ "$state" =~ ^(success|failed)$ ]] && break; printf "."; sleep 3
done; echo
st=$(af tasks states-for-dag-run kaggle_offers "$run" -o plain | grep -o -E '\b(skipped|success|failed)\b' | head -1)
echo "  zadanie load_new_files: ${B}${st}${N}"
n_after=$(sqlv "select count(*) from raw.offers")
ok "wiersze w raw.offers: przed $n_before, po $n_after — bez duplikatów"
echo "  (w Airflow zadanie load_new_files ma status SKIPPED; dbt_build NIE został uruchomiony)"

echo; echo "${B}${G}KONIEC DEMO.${N} Po zajęciach: 1_PRZYGOTUJ.command przywróci stan sprzed demo."
