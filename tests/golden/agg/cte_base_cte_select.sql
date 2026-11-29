with s as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
    where jaar = 2024
),

cte$ as (
    select *
    from s
),

query$ as (
    select *
    from cte$
)

select
    faculteit,
    opleiding
from query$
order by
    faculteit
