with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    where
        upper(faculteit) is not null
        and substr(opleiding, 1, 3) is not null
        and vt_dt is not null
),

agg$ as (
    select
        upper(faculteit) faculteit,
        grouping(upper(faculteit)) faculteit$group,
        substr(opleiding, 1, 3) niveau,
        grouping(substr(opleiding, 1, 3)) niveau$group,
        vt_dt,
        grouping(vt_dt) vt_dt$group,
        count(*) count
    from query$
    group by
        upper(faculteit),
        substr(opleiding, 1, 3),
        vt_dt
)

select
    faculteit,
    niveau,
    vt_dt,
    count
from agg$
order by
    agg$.faculteit,
    agg$.niveau,
    agg$.vt_dt
