-- dim_lokalizacja: kwadraty 1 km (siatka z planu) z miastem/połozieniem
with cells as (
    select grid_id, gx, gy, latitude, longitude, city
    from pg.public.int_transactions
    union all
    select grid_id, gx, gy, latitude, longitude, city
    from pg.public.int_offers
)
select
    row_number() over (order by grid_id)::int as id_lokalizacji,
    grid_id,
    min(gx) as gx,
    min(gy) as gy,
    avg(latitude)  as srodek_latitude,
    avg(longitude) as srodek_longitude,
    max(city) as miasto
from cells
group by grid_id
