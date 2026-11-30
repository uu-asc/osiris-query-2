with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
)

select *
from cte$
order by
    faculteit,
    opleiding desc
