with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    where
        status = 'actief'
),

agg$ as (
    select
        count(*) count
    from query$
)

select
    count
from agg$
