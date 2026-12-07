-- SILVER / staging: oferty (Kaggle) — standaryzacja typów, słowników, NULL
--  * kody miast -> nazwy z polskimi znakami + województwo (seed dict_city)
--  * kody kategorii -> etykiety PL (seed dict_values), NULL -> 'nieznany'
--  * 'yes'/'no' -> boolean, puste napisy -> NULL
--  * znaczniki czasu w UTC (timestamptz), daty jako date
with src as (
    select * from {{ source('raw', 'offers') }}
),
dict as (
    select domain, code, label from {{ ref('dict_values') }}
)
select
    s.offer_id,
    s.snapshot_date,
    lower(nullif(trim(s.city), ''))                  as city_code,
    coalesce(c.city_name, initcap(s.city))           as city,
    c.voivodeship                                    as wojewodztwo,
    cast(s.latitude as double precision)             as latitude,
    cast(s.longitude as double precision)            as longitude,
    cast(s.floor_num as integer)                     as floor_num,
    cast(s.floor_count as integer)                   as floor_count,
    cast(s.rooms as integer)                         as rooms,
    cast(s.area_in_square_meters as double precision) as area_in_square_meters,
    cast(s.total_price as double precision)          as total_price,
    cast(s.total_price as double precision)
        / nullif(cast(s.area_in_square_meters as double precision), 0) as price_per_m2,
    'PLN'                                            as currency,
    lower(nullif(trim(s.market), ''))                as market,
    nullif(trim(s.building_type), '')                as building_type_code,
    coalesce(bt.label, 'nieznany')                   as building_type,
    cast(s.build_year as integer)                    as build_year,
    cast(s.centre_distance as double precision)      as centre_distance_km,
    cast(s.poi_count as integer)                     as poi_count,
    coalesce(ow.label, 'nieznany')                   as ownership,
    nullif(trim(s.ownership), '')                    as ownership_code,
    coalesce(bm.label, 'nieznany')                   as building_material,
    coalesce(co.label, 'nieznany')                   as condition,
    case lower(s.has_parking_space) when 'yes' then true when 'no' then false end as has_parking_space,
    case lower(s.has_balcony)       when 'yes' then true when 'no' then false end as has_balcony,
    case lower(s.has_elevator)      when 'yes' then true when 'no' then false end as has_elevator,
    s.source_file,
    s._loaded_at,
    s._run_id
from src s
left join {{ ref('dict_city') }} c on c.city_code = lower(trim(s.city))
left join dict bt on bt.domain = 'building_type'     and bt.code = coalesce(nullif(trim(s.building_type), ''), '_null_')
left join dict ow on ow.domain = 'ownership'         and ow.code = coalesce(nullif(trim(s.ownership), ''), '_null_')
left join dict bm on bm.domain = 'building_material' and bm.code = coalesce(nullif(trim(s.building_material), ''), '_null_')
left join dict co on co.domain = 'condition'         and co.code = coalesce(nullif(trim(s.condition), ''), '_null_')
