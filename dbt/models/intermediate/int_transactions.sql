-- intermediate: transakcje RCN (plan: warstwa 5)
--  * deduplikacja wg klucza z planu: nowsza wersja wpisu zastępuje starszą
--    (partition by transaction_id order by wersja_wpisu desc)
--  * odrzucenie transakcji nierynkowych (plan): ceny poza sensownym
--    zakresem, brak współrzędnych, powierzchnia < 10 m2
--  * kwadraty 1 km (identyczny wzór jak w stg_osm_poi)
--  * odległość do najbliższego przystanku (w kwadracie 3x3)
with latest as (
    select *
    from (
        select t.*,
               row_number() over (partition by transaction_id
                                  order by wersja_wpisu desc) as rn
        from {{ ref('stg_rcn_lokal') }} t
    )
    where rn = 1
),
market as (
    select *
    from latest
    where cena is not null and cena >= 10000
      and powierzchnia is not null and powierzchnia >= 10
      and cena / powierzchnia between 500 and 50000   -- zł/m2, sanity
      and latitude is not null and longitude is not null
),
gridded as (
    select
        'T_' || transaction_id as obs_id,
        transaction_id,
        data_transakcji               as data_obserwacji,
        'transakcja'                   as typ_ceny,
        'RCN'                          as zrodlo,
        rodzaj_rynku,
        rodzaj_transakcji,
        typ_budynku,
        cena,
        powierzchnia                   as powierzchnia_m2,
        cena / powierzchnia            as cena_m2,
        latitude,
        longitude,
        miasto                         as city,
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
