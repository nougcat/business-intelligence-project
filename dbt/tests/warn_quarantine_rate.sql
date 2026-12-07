-- Ostrzeżenie: > 2% rekordów migawki w kwarantannie (potok idzie dalej).
{{ config(severity='warn', tags=['pg_layer']) }}
select snapshot_date, total, rejected, rejected::float / total as rate
from (
    select snapshot_date,
           count(*) as total,
           count(*) filter (where reject_reason is not null) as rejected
    from {{ ref('int_offers_validated') }}
    group by snapshot_date
) t
where rejected::float / total > 0.02
