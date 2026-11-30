with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

agg$ as (
    select
        sum(bedrag) bedrag
    from cte$
)

select
    bedrag
from agg$
