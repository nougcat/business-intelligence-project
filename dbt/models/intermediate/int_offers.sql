-- SILVER (cleansed & conformed): oferty mieszkań gotowe do modelu wymiarowego
--  * 1 wiersz = oferta w danej migawce miesięcznej (historia cen oferty)
--  * tylko rekordy, które przeszły reguły z int_offers_validated
--  * kwadraty 1 km (identyczny wzór jak w stg_osm_poi)
with valid as (
    select * from {{ ref('int_offers_validated') }}
    where reject_reason is null
),
gridded as (
    select
        'O_' || offer_id || '_' || to_char(snapshot_date, 'YYYYMM') as obs_id,
        offer_id,
        snapshot_date    as data_obserwacji,
        'oferta'         as typ_ceny,
        'Kaggle'         as zrodlo,
        case market when 'primary' then 'pierwotny'
                    when 'secondary' then 'wtorny' end as rodzaj_rynku,
        null::text       as rodzaj_transakcji,
        building_type    as typ_budynku,
        total_price      as cena,
        area_in_square_meters as powierzchnia_m2,
        price_per_m2     as cena_m2,
        latitude,
        longitude,
        city,
        wojewodztwo,
        floor_num,
        rooms,
        build_year,
        ownership,
        building_material,
        condition,
        centre_distance_km,
        has_parking_space,
        has_balcony,
        has_elevator,
        floor((longitude - 17.0) * 111.320 * cos(radians(50.0)))::int as gx,
        floor((latitude  - 50.0) * 110.574)::int                        as gy,
        'g' || floor((longitude - 17.0) * 111.320 * cos(radians(50.0)))::int
            || '_' || floor((latitude - 50.0) * 110.574)::int           as grid_id
    from valid
)
select
    g.*,
    (select min(sqrt(power((p.latitude - g.latitude) * 110.574, 2)
                      + power((p.longitude - g.longitude) * 111.320
                              * cos(radians(50.0)), 2)))
     from {{ ref('stg_osm_poi') }} p
     where p.rodzaj = 'przystanek'
       and abs(p.gx - g.gx) <= 1 and abs(p.gy - g.gy) <= 1)
        as dist_przystanek_km
from gridded g
