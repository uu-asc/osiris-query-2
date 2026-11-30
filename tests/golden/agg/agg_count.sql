with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

agg$ as (
    select
        count(*) count
    from cte$
)

select
    count
from agg$
