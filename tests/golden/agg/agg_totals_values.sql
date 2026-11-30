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
        sum(bedrag) bedrag,
        sum(studentnummer) studentnummer
    from query$
    group by
        grouping sets (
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
    bedrag,
    studentnummer
from agg$
order by
    agg$.faculteit$group,
    agg$.faculteit,
    agg$.opleiding$group,
    agg$.opleiding
