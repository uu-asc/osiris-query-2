with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    where
        status = 'actief'
        and bedrag > 0
)

select
    faculteit,
    opleiding
from query$
order by
    faculteit,
    opleiding desc
fetch first 5 rows only
