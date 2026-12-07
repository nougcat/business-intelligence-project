-- staging: RCN transakcje — ujednolicenie typów i nazw (plan: warstwa 4)
select
    transaction_id,
    wersja_wpisu,
    data_dokumentu,
    data_transakcji,
    rok_miesiac,
    cast(cena as double precision)          as cena,
    cast(powierzchnia as double precision) as powierzchnia,
    cast(cena_m2 as double precision)       as cena_m2,
    nullif(trim(rodzaj_rynku), '')          as rodzaj_rynku,
    nullif(trim(rodzaj_transakcji), '')     as rodzaj_transakcji,
    nullif(trim(typ_budynku), '')           as typ_budynku,
    nullif(trim(miasto), '')                as miasto,
    nullif(trim(ulica), '')                 as ulica,
    nullif(trim(teryt), '')                 as teryt,
    latitude,
    longitude,
    source_file
from {{ source('raw', 'rcn_lokal') }}
