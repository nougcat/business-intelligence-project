-- SILVER: walidacja ofert regułami biznesowymi -> reject_reason
-- (NULL = rekord poprawny). Z tego modelu powstają:
--   int_offers         rekordy poprawne (Silver, dalej do marts)
--   quarantine_offers  rekordy odrzucone + powód (strefa kwarantanny)
{{ config(materialized='view') }}
with base as (
    select
        s.*,
        -- ten sam lokal wystawiony kilka razy w jednej migawce (różne id,
        -- identyczne położenie/metraż/cena/piętro) -> duplikat ogłoszenia
        row_number() over (
            partition by snapshot_date, round(latitude::numeric, 5),
                         round(longitude::numeric, 5), area_in_square_meters,
                         total_price, floor_num
            order by offer_id) as dup_rank
    from {{ ref('stg_offers') }} s
)
select
    b.*,
    nullif(concat_ws('; ',
        case when latitude is null or longitude is null
                  or latitude not between 49.0 and 55.0
                  or longitude not between 14.0 and 24.2
             then 'brak/niepoprawne współrzędne' end,
        case when total_price is null or total_price < 10000
             then 'brak/zaniżona cena' end,
        case when area_in_square_meters is null
                  or area_in_square_meters not between 10 and 500
             then 'powierzchnia poza 10-500 m2' end,
        case when price_per_m2 not between 4000 and 30000
             then 'cena za m2 poza 4000-30000 zł (outlier)' end,
        case when build_year > extract(year from snapshot_date) + 5
                  or build_year < 1800
             then 'nieprawdopodobny rok budowy' end,
        case when floor_num > floor_count
             then 'piętro > liczba pięter' end,
        case when ownership_code = 'udział'
             then 'udział w nieruchomości (oferta nierynkowa)' end,
        case when dup_rank > 1
             then 'duplikat ogłoszenia w migawce' end
    ), '') as reject_reason
from base b
