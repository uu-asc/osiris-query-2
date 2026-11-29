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
        count(*) count
    from query$
    group by
        grouping sets (
            (faculteit),
            ()
        )
    order by
        grouping(faculteit),
        faculteit
)

select
    case
        when faculteit is not null then to_char(faculteit)
        when faculteit$group = 0 then '<NA>'
        else 'Total'
    end faculteit,
    count
from agg$
