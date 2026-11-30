with s as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

cte$ as (
    -- studenten per opleiding
    select *
    from s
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
    order by
        faculteit
)

select
    faculteit,
    count
from agg$
