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
        and vt_dt is not null
),

agg$ as (
    select
        faculteit,
        grouping(faculteit) faculteit$group,
        opleiding,
        grouping(opleiding) opleiding$group,
        vt_dt,
        grouping(vt_dt) vt_dt$group,
        count(*) count
    from query$
    group by
        faculteit,
        opleiding,
        vt_dt
    order by
        faculteit,
        opleiding,
        vt_dt
)

select
    faculteit,
    opleiding,
    vt_dt,
    count
from agg$
