with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
)

select
    faculteit,
    opleiding
from cte$
