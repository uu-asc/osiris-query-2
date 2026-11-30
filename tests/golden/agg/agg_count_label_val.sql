with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

agg$ as (
    select
        count(*) aantal
    from cte$
)

select
    aantal
from agg$
