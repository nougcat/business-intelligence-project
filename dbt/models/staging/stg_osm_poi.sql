-- staging: POI z OSM + siatka kwadratów 1 km (używana też w intermediate).
--
-- Kwadrat 1 km: przybliżenie dla okolic Wrocławia (ok. 50°N, 17°E):
--   1° szerokości ~ 110.574 km, 1° długości ~ 111.320 km * cos(50°)
-- Wzór identyczny w intermediate, żeby grid_id zawsze się zgadzał.
select
    osm_id,
    osm_type,
    nullif(trim(rodzaj), '') as rodzaj,
    nullif(trim(name), '')   as name,
    cast(latitude as double precision)  as latitude,
    cast(longitude as double precision) as longitude,
    tags,
    downloaded_at,
    floor((longitude - 17.0) * 111.320 * cos(radians(50.0)))::int as gx,
    floor((latitude  - 50.0) * 110.574)::int                        as gy,
    'g' || floor((longitude - 17.0) * 111.320 * cos(radians(50.0)))::int
        || '_' || floor((latitude - 50.0) * 110.574)::int           as grid_id
from {{ source('raw', 'osm_poi') }}
