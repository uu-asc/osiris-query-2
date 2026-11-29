with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    order by dbms_random.value
)

select *
from query$
order by
    faculteit
