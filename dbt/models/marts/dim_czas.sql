-- dim_czas (plan: data, miesiąc, kwartał, rok + stopy NBP na dany dzień)
-- Kalendarz pokrywający zakres obserwacji (+30 dni zapasu).
-- Stopy: ostatnia wartość obowiązywująca w danym dniu ( correlated subquery,
-- tabela ma <100 wierszy — koszt pomijalny).
with bounds as (
    select min(data_obserwacji) as d0, max(data_obserwacji) as d1
    from (
        select data_obserwacji from pg.public.int_transactions
        union all
        select data_obserwacji from pg.public.int_offers
    )
),
days as (
    select unnest(generate_series(d0, d1 + interval 30 day, interval 1 day))::date as dzien
    from bounds
)
select
    dzien                                    as id_czasu,
    dzien                                    as data,
    extract(month from dzien)::int           as nr_miesiaca,
    to_char(dzien, 'YYYY-MM')                as miesiac,
    extract(quarter from dzien)::int         as nr_kwartalu,
    extract(year from dzien)::int            as rok,
    to_char(dzien, 'Month')                  as nazwa_miesiaca,
    case when extract(dow from dzien) in (0, 6) then true else false end as czy_weekend,
    coalesce((select wartosc from pg.public.stg_nbp_rates r
              where r.rodzaj_stopy = 'stopa_referencyjna'
                and r.data_obowiazywania <= dzien
              order by r.data_obowiazywania desc limit 1), 0) as stopa_ref,
    coalesce((select wartosc from pg.public.stg_nbp_rates r
              where r.rodzaj_stopy = 'stopa_lombardowa'
                and r.data_obowiazywania <= dzien
              order by r.data_obowiazywania desc limit 1), 0) as stopa_lombardowa,
    coalesce((select wartosc from pg.public.stg_nbp_rates r
              where r.rodzaj_stopy = 'stopa_depozytowa'
                and r.data_obowiazywania <= dzien
              order by r.data_obowiazywania desc limit 1), 0) as stopa_depozytowa
from days
