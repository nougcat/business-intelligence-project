-- KWARANTANNA: rekordy odrzucone przez reguły jakości (z powodem).
-- Nie są usuwane z Bronze; można je przejrzeć, poprawić źródło i
-- przeładować. Każde uruchomienie dbt przelicza kwarantannę od nowa.
select
    offer_id,
    snapshot_date,
    reject_reason,
    city, total_price, area_in_square_meters, price_per_m2,
    build_year, floor_num, floor_count, ownership_code,
    latitude, longitude, source_file, _run_id, _loaded_at,
    now() as quarantined_at
from {{ ref('int_offers_validated') }}
where reject_reason is not null
