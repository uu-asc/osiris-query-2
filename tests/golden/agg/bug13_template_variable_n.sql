with cte$ as (
    select faculteit, opleiding, studentnummer
    from studenten
    where rownum <= 5
),

query$ as (
    select *
    from cte$
)

select *
from query$
fetch first 5 rows only
