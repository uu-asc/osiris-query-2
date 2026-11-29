with s as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
    where jaar = 2024
),

cte$ as (
    select *
    from s
),

query$ as (
    select *
    from cte$
    where
        status = 'actief'
        and faculteit is not null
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
