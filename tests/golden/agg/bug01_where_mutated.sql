with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    where
        status = 'actief'
        and faculteit is not null
        and opleiding is not null
        and faculteit is not null
        and opleiding is not null
),

agg$ as (
    select
        faculteit,
        grouping(faculteit) faculteit$group,
        opleiding,
        grouping(opleiding) opleiding$group,
        count(*) count
    from query$
    group by
        faculteit,
        opleiding
    order by
        faculteit,
        opleiding
)

select
    faculteit,
    opleiding,
    count
from agg$
