-- dim_rynek: typ obserwacji (transakcja/oferta), rynek pierwotny/wtórny,
-- rodzaj transakcji, źródło danych (atrybuty z planu)
with variants as (
    select distinct
        typ_ceny,
        coalesce(rodzaj_rynku, 'nieznany') as rodzaj_rynku,
        coalesce(rodzaj_transakcji, 'nieokreslony') as rodzaj_transakcji,
        zrodlo
    from (
        select typ_ceny, rodzaj_rynku, rodzaj_transakcji, zrodlo
        from pg.public.int_transactions
        union all
        select typ_ceny, rodzaj_rynku, rodzaj_transakcji, zrodlo
        from pg.public.int_offers
    )
)
select
    row_number() over (
        order by typ_ceny, rodzaj_rynku, rodzaj_transakcji, zrodlo
    )::int as id_rynku,
    *
from variants
