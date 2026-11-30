with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
)

select
    faculteit fac,
    opleiding
from cte$
