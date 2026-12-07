-- dim_otoczenie: liczba POI w kwadracie 1 km + klasa komunikacyjna (plan)
with cells as (
    select id_lokalizacji, grid_id, gx, gy
    from {{ ref('dim_lokalizacja') }}
),
counts as (
    select
        c.id_lokalizacji,
        c.grid_id,
        count(*) filter (where p.rodzaj = 'przystanek')  as n_przystankow,
        count(*) filter (where p.rodzaj = 'sklep')       as n_sklepow,
        count(*) filter (where p.rodzaj = 'szkola')       as n_szkol,
        count(*) filter (where p.rodzaj = 'przedszkole')  as n_przedszkoli,
        count(*) filter (where p.rodzaj = 'przychodnia')  as n_przychodni,
        count(*) filter (where p.rodzaj = 'apteka')       as n_aptek,
        count(*) filter (where p.rodzaj = 'park')        as n_parkow,
        count(*) filter (where p.rodzaj = 'las')         as n_lasow
    from cells c
    join pg.public.stg_osm_poi p
      on p.gx = c.gx and p.gy = c.gy
    group by c.id_lokalizacji, c.grid_id
)
select
    c.id_lokalizacji as id_otoczenia,
    c.grid_id,
    coalesce(n.n_przystankow, 0)  as n_przystankow,
    coalesce(n.n_sklepow, 0)      as n_sklepow,
    coalesce(n.n_szkol, 0)         as n_szkol,
    coalesce(n.n_przedszkoli, 0)   as n_przedszkoli,
    coalesce(n.n_przychodni, 0)   as n_przychodni,
    coalesce(n.n_aptek, 0)         as n_aptek,
    coalesce(n.n_parkow, 0)        as n_parkow,
    coalesce(n.n_lasow, 0)         as n_lasow,
    case
        when coalesce(n.n_przystankow, 0) >= 3 then 'wysoka'
        when coalesce(n.n_przystankow, 0) >= 1 then 'srednia'
        else 'brak'
    end as klasa_komunikacyjna
from cells c
left join counts n on n.id_lokalizacji = c.id_lokalizacji
