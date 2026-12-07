-- staging: stopy NBP.
-- Przecinek dziesiętny ("3,75") jest już zamieniany na kropkę w loaderze
-- (src/nbp_xml.py) — tu tylko ujednolicenie typów i nazw (plan: warstwa 4).
select
    data_obowiazywania,
    rodzaj_stopy,
    cast(wartosc as double precision) as wartosc,   -- [%]
    nullif(trim(trend), '')          as trend,
    pobrano
from {{ source('raw', 'nbp_rates') }}
