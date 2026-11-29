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
        sum(bedrag) bedrag,
        count(distinct studentnummer) n
    from query$
    group by
        faculteit
    order by
        faculteit
)

select
    faculteit,
    bedrag,
    n
from agg$
