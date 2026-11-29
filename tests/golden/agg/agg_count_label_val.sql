with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
),

agg$ as (
    select
        count(*) aantal
    from query$
)

select
    aantal
from agg$
