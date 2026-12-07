-- Data Quality Gate: odsetek rekordów w kwarantannie.
--   (próg ostrzeżenia 2% — patrz warn_quarantine_rate.sql)
--   > 20% -> ERROR (zatrzymanie potoku: marts NIE są przebudowywane)
{{ config(severity='error',
          tags=['pg_layer']) }}
select snapshot_date, total, rejected, rejected::float / total as rate
from (
    select snapshot_date,
           count(*) as total,
           count(*) filter (where reject_reason is not null) as rejected
    from {{ ref('int_offers_validated') }}
    group by snapshot_date
) t
where rejected::float / total > 0.20
