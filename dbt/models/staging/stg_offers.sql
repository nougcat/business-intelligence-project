-- staging: oferty mieszkań (Kaggle) — ujednolicenie typów i nazw
select
    offer_id,
    snapshot_date,
    nullif(trim(city), '')   as city,
    nullif(trim(region), '') as region,
    nullif(trim(location), '') as location,
    cast(latitude as double precision)          as latitude,
    cast(longitude as double precision)         as longitude,
    cast(floor_num as integer)                  as floor_num,
    cast(rooms as integer)                      as rooms,
    cast(area_in_square_meters as double precision) as area_in_square_meters,
    cast(total_price as double precision)      as total_price,
    lower(nullif(trim(market), ''))             as market,   -- primary/secondary
    nullif(trim(building_type), '')             as building_type,
    cast(build_year as integer)                 as build_year,
    source_file
from {{ source('raw', 'offers') }}
