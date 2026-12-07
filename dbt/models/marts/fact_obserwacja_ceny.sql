-- fact_obserwacja_ceny: fakt z planu (1 wiersz = 1 obserwacja ceny:
-- transakcja RCN albo oferta). Klucze wymiarów + miary.
with obs as (
    select
        obs_id,
        data_obserwacji,
        typ_ceny,
        zrodlo,
        rodzaj_rynku,
        rodzaj_transakcji,
        typ_budynku,
        cena,
        powierzchnia_m2,
        cena_m2,
        latitude,
        longitude,
        grid_id,
        dist_przystanek_km,
        null as floor_num,
        null as rooms,
        null as build_year
    from pg.public.int_transactions
    union all
    select
        obs_id,
        data_obserwacji,
        typ_ceny,
        zrodlo,
        rodzaj_rynku,
        rodzaj_transakcji,
        typ_budynku,
        cena,
        powierzchnia_m2,
        cena_m2,
        latitude,
        longitude,
        grid_id,
        dist_przystanek_km,
        floor_num,
        rooms,
        build_year
    from pg.public.int_offers
)
select
    o.obs_id,
    o.data_obserwacji                                as id_czasu,
    l.id_lokalizacji,
    l.id_lokalizacji                                  as id_otoczenia,
    n.id_nieruchomosci,
    r.id_rynku,
    -- klucze naturalne (wygodne do analiz w Superset)
    o.grid_id,
    o.typ_ceny,
    o.rodzaj_rynku,
    -- miary
    o.cena,
    o.powierzchnia_m2,
    o.cena_m2,
    o.dist_przystanek_km,
    1                                                 as liczba_obserwacji
from obs o
join {{ ref('dim_lokalizacja') }} l using (grid_id)
join {{ ref('dim_rynek') }} r
  on r.typ_ceny = o.typ_ceny
 and r.rodzaj_rynku = coalesce(o.rodzaj_rynku, 'nieznany')
 and r.rodzaj_transakcji = coalesce(o.rodzaj_transakcji, 'nieokreslony')
 and r.zrodlo = o.zrodlo
join {{ ref('dim_nieruchomosc') }} n
  on n.klasa_powierzchni = case
        when o.powierzchnia_m2 < 30 then 'do 30 m2'
        when o.powierzchnia_m2 < 50 then '30-50 m2'
        when o.powierzchnia_m2 < 75 then '50-75 m2'
        else 'pow. 75 m2' end
 and n.floor_num is not distinct from o.floor_num
 and n.rooms is not distinct from o.rooms
 and n.klasa_roku_budowy is not distinct from case
        when o.build_year is null then null
        when o.build_year < 1950 then 'przed 1950'
        when o.build_year < 1990 then '1950-1990'
        when o.build_year < 2010 then '1990-2010'
        else 'od 2010' end
 and n.typ_budynku is not distinct from o.typ_budynku
