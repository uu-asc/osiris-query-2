with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    where
        faculteit is not null
    order by dbms_random.value
    fetch first 10 rows only
),

agg$ as (
    select
        faculteit,
        grouping(faculteit) faculteit$group,
        count(*) count
    from query$
    group by
        faculteit
    order by
        faculteit
)

select
    faculteit,
    count
from agg$
