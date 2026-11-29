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
        SUM(bedrag) totaal,
        COUNT(case WHEN status = 'actief' THEN 1 end) actief
    from query$
    group by
        faculteit
    order by
        faculteit
)

select
    faculteit,
    totaal,
    actief
from agg$
