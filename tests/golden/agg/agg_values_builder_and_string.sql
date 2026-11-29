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
        COUNT(distinct studentnummer) studentnummer,
        sum(bedrag) bedrag
    from query$
    group by
        faculteit
    order by
        faculteit
)

select
    faculteit,
    studentnummer,
    bedrag
from agg$
