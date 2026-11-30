with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
)

select *
from query$
order by
    dbms_random.value
fetch first 10 rows only
