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
        sum(bedrag) bedrag
    from query$
)

select
    bedrag
from agg$
