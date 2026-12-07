-- agg_median_sqm: mediana ceny za m2 (plan: agregat) wg miesiąca,
-- typu obserwacji i rynku
select
    to_char(f.id_czasu, 'YYYY-MM')  as miesiac,
    extract(year from f.id_czasu)::int as rok,
    extract(month from f.id_czasu)::int as nr_miesiaca,
    f.typ_ceny,
    f.rodzaj_rynku,
    count(*)                        as liczba_obserwacji,
    median(f.cena_m2)               as mediana_cena_m2,
    avg(f.cena_m2)                  as srednia_cena_m2,
    min(f.cena_m2)                  as min_cena_m2,
    max(f.cena_m2)                  as max_cena_m2
from {{ ref('fact_obserwacja_ceny') }} f
group by 1, 2, 3, 4, 5
