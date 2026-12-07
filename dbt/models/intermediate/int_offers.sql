-- intermediate: oferty mieszkań z Kaggle (plan: warstwa 5)
--  * deduplikacja: jedna oferta = najnowsza migawka (offer_id, snapshot_date)
--  * filtry analogiczne do transakcji (odrzucenie ofert nierynkowych)
--  * kwadraty 1 km (identyczny wzór jak w stg_osm_poi)
with latest as (
    select *
    from (
        select o.*,
               row_number() over (partition by offer_id
                                  order by snapshot_date desc) as rn
        from {{ ref('stg_offers') }} o
    )
    where rn = 1
),
market as (
    select *
    from latest
    where total_price is not null and total_price >= 10000
      and area_in_square_meters is not null and area_in_square_meters >= 10
      and total_price / area_in_square_meters between 500 and 50000
      and latitude is not null and longitude is not null
),
gridded as (
    select
        'O_' || offer_id as obs_id,
        offer_id,
        snapshot_date    as data_obserwacji,
        'oferta'         as typ_ceny,
        'Kaggle'         as zrodlo,
        case market when 'primary' then 'pierwotny'
                    when 'secondary' then 'wtorny' end as rodzaj_rynku,
        null             as rodzaj_transakcji,
        building_type    as typ_budynku,
        total_price      as cena,
        area_in_square_meters as powierzchnia_m2,
        total_price / area_in_square_meters as cena_m2,
        latitude,
        longitude,
        city,
        floor_num,
        rooms,
        build_year,
        floor((longitude - 17.0) * 111.320 * cos(radians(50.0)))::int as gx,
        floor((latitude  - 50.0) * 110.574)::int                        as gy,
        'g' || floor((longitude - 17.0) * 111.320 * cos(radians(50.0)))::int
            || '_' || floor((latitude - 50.0) * 110.574)::int           as grid_id
    from market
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
