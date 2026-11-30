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
        faculteit,
        grouping(faculteit) faculteit$group,
        opleiding,
        grouping(opleiding) opleiding$group,
        LISTAGG(distinct vt_dt, '; ' on overflow truncate) within group (order by vt_dt desc) vt_dt
    from query$
    group by
        faculteit,
        opleiding
)

select
    faculteit,
    opleiding,
    vt_dt
from agg$
order by
    agg$.faculteit,
    agg$.opleiding
