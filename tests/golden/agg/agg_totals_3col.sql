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
        grouping sets (
            (faculteit, opleiding, vt_dt),
            (faculteit, opleiding),
            (faculteit),
            ()
        )
)

select
    case
        when faculteit is not null then to_char(faculteit)
        when faculteit$group = 0 then '<NA>'
        else 'Total'
    end faculteit,
    case
        when opleiding is not null then to_char(opleiding)
        when opleiding$group = 0 then '<NA>'
        else 'Total'
    end opleiding,
    case
        when vt_dt is not null then to_char(vt_dt)
        when vt_dt$group = 0 then '<NA>'
        else 'Total'
    end vt_dt,
    count
from agg$
order by
    agg$.faculteit$group,
    agg$.faculteit,
    agg$.opleiding$group,
    agg$.opleiding,
    agg$.vt_dt$group,
    agg$.vt_dt
