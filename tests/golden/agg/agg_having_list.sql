with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    where
        faculteit is not null
),

agg$ as (
    select
        faculteit,
        grouping(faculteit) faculteit$group,
        count(*) count
    from query$
    group by
        faculteit
    having
        1 = 1
        and count(*) > 5
        and count(*) < 100
    order by
        faculteit
)

select
    faculteit,
    count
from agg$
