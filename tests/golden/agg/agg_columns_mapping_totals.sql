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
        grouping sets (
            (upper(faculteit), substr(opleiding, 1, 3), vt_dt),
            (upper(faculteit), substr(opleiding, 1, 3)),
            (upper(faculteit)),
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
        when niveau is not null then to_char(niveau)
        when niveau$group = 0 then '<NA>'
        else 'Total'
    end niveau,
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
    agg$.niveau$group,
    agg$.niveau,
    agg$.vt_dt$group,
    agg$.vt_dt
