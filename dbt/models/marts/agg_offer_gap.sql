-- agg_offer_gap: luka ofertowa (plan: agregat) — mediana ofert vs
-- mediana transakcji w kwadracie 1 km i miesiącu
with offers as (
    select
        to_char(f.id_czasu, 'YYYY-MM') as miesiac,
        f.grid_id,
        median(f.cena_m2)     as mediana_oferta_m2,
        count(*)              as n_ofert
    from {{ ref('fact_obserwacja_ceny') }} f
    where f.typ_ceny = 'oferta'
    group by 1, 2
),
transactions as (
    select
        to_char(f.id_czasu, 'YYYY-MM') as miesiac,
        f.grid_id,
        median(f.cena_m2)     as mediana_transakcja_m2,
        count(*)              as n_transakcji
    from {{ ref('fact_obserwacja_ceny') }} f
    where f.typ_ceny = 'transakcja'
    group by 1, 2
)
select
    coalesce(o.miesiac, t.miesiac) as miesiac,
    coalesce(o.grid_id, t.grid_id) as grid_id,
    o.mediana_oferta_m2,
    o.n_ofert,
    t.mediana_transakcja_m2,
    t.n_transakcji,
    case
        when o.mediana_oferta_m2 is not null
             and t.mediana_transakcja_m2 is not null
        then (o.mediana_oferta_m2 - t.mediana_transakcja_m2)
             / t.mediana_transakcja_m2
    end as luka_ofertowa     -- ułamek, np. 0.12 = +12%
from offers o
full outer join transactions t using (miesiac, grid_id)
