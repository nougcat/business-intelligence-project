-- dim_nieruchomosc: klasy powierzchni, pokoje, piętro, klasa roku budowy,
-- typ budynku (atrybuty z planu). Piętro/rok budowy wypełniają oferty
-- (Kaggle); dla transakcji RCN są puste, dopóki pola nie dojdą w FIELDS.
with features as (
    select
        powierzchnia_m2,
        null as floor_num,
        null as rooms,
        null as build_year,
        typ_budynku
    from pg.public.int_transactions
    union all
    select
        powierzchnia_m2,
        floor_num,
        rooms,
        build_year,
        typ_budynku
    from pg.public.int_offers
),
distinct_features as (
    select distinct
        case
            when powierzchnia_m2 < 30 then 'do 30 m2'
            when powierzchnia_m2 < 50 then '30-50 m2'
            when powierzchnia_m2 < 75 then '50-75 m2'
            else 'pow. 75 m2'
        end as klasa_powierzchni,
        floor_num,
        rooms,
        case
            when build_year is null then null
            when build_year < 1950 then 'przed 1950'
            when build_year < 1990 then '1950-1990'
            when build_year < 2010 then '1990-2010'
            else 'od 2010'
        end as klasa_roku_budowy,
        typ_budynku
    from features
)
select
    row_number() over (
        order by klasa_powierzchni, rooms, floor_num, klasa_roku_budowy, typ_budynku
    )::int as id_nieruchomosci,
    *
from distinct_features
