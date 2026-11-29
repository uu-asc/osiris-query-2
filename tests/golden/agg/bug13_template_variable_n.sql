with cte$ as (
    select faculteit, opleiding, studentnummer
    from studenten
    where rownum <= 5
),

query$ as (
    select *
    from cte$
    fetch first 5 rows only
)

select *
from query$
