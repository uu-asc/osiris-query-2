with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    where
        faculteit is not null
        and opleiding is not null
),

agg$ as (
    select
        faculteit fac,
        grouping(faculteit) fac$group,
        opleiding,
        grouping(opleiding) opleiding$group,
        sum(bedrag) bedrag
    from query$
    group by
        faculteit,
        opleiding
)

select
    fac,
    opleiding,
    bedrag
from agg$
order by
    agg$.fac,
    agg$.opleiding
