with s as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
    where jaar = 2024
),

cte$ as (
    select *
    from s
),

query$ as (
    select *
    from cte$
    where
        status = 'actief'
        and bedrag > 0
),

agg$ as (
    select
        faculteit,
        grouping(faculteit) faculteit$group,
        opleiding,
        grouping(opleiding) opleiding$group,
        sum(bedrag) totaal,
        count(case when vt_dt = 'VT' then 1 end) voltijd
    from query$
    group by
        grouping sets (
            (faculteit, opleiding),
            (faculteit),
            ()
        )
    having
        1 = 1
        and sum(bedrag) > 0
        and count(*) > 1
    order by
        grouping(faculteit),
        faculteit,
        grouping(opleiding),
        opleiding
)

select
    case
        when faculteit is not null then to_char(faculteit)
        when faculteit$group = 0 then 'onbekend'
        else 'Totaal'
    end faculteit,
    case
        when opleiding is not null then to_char(opleiding)
        when opleiding$group = 0 then 'onbekend'
        else 'Totaal'
    end opleiding,
    totaal,
    voltijd
from agg$
