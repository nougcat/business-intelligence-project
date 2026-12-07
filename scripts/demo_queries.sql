-- psql:  docker compose exec postgres psql -U postgres -d staging -f /dev/stdin < scripts/demo_queries.sql
-- 1. Stan ładowania przyrostowego (watermark / przetworzone paczki)
select source, batch_key, status, rows_in, rows_inserted, rows_updated,
       watermark_after, run_id, finished_at
from meta.load_log order by id desc limit 8;

-- 2. Bronze: wierna kopia + metadane techniczne
select offer_id, snapshot_date, city, building_type, ownership, total_price,
       source_file, _loaded_at, _run_id, left(_batch_checksum, 10) as sha1
from raw.offers order by _loaded_at desc limit 5;

-- 3. Liczności warstw per migawka
select snapshot_date,
       (select count(*) from raw.offers r where r.snapshot_date = s.snapshot_date) as bronze,
       count(*) filter (where reject_reason is null)     as silver,
       count(*) filter (where reject_reason is not null) as kwarantanna
from public.int_offers_validated s group by 1 order by 1;

-- 4. Silver: dane ustandaryzowane (słowniki PL, boolean, waluta)
select obs_id, city, wojewodztwo, typ_budynku, ownership, condition,
       has_balcony, cena, powierzchnia_m2, round(cena_m2::numeric) as cena_m2
from public.int_offers order by data_obserwacji desc limit 5;

-- 5. Kwarantanna
select reject_reason, count(*) from public.quarantine_offers group by 1 order by 2 desc;

-- 6. Wyniki testów jakości ostatniego uruchomienia
select status, count(*) from meta.dq_results
where run_id = (select run_id from meta.dq_results order by id desc limit 1)
group by 1;
