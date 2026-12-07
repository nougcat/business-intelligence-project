-- SILVER / staging: stopy NBP.
-- Przecinek dziesiętny ("3,75") zamieniany na kropkę już w loaderze.
select
    n.data_obowiazywania,
    n.rodzaj_stopy,
    d.label                               as rodzaj_stopy_nazwa,
    cast(n.wartosc as double precision)   as wartosc,   -- [%]
    nullif(trim(n.trend), '')             as trend,
    n.pobrano,
    n._loaded_at,
    n._run_id
from {{ source('raw', 'nbp_rates') }} n
left join {{ ref('dict_values') }} d
       on d.domain = 'rodzaj_stopy' and d.code = n.rodzaj_stopy
