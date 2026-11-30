with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
)

select *
from cte$
fetch first 10 rows only
