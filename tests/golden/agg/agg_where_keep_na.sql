with cte$ as (
    select faculteit, opleiding, vt_dt, status, studentnummer, bedrag
    from studenten
),

query$ as (
    select *
    from cte$
    where
        status = 'actief'
),

agg$ as (
    select
        faculteit,
        grouping(faculteit) faculteit$group,
        count(*) count
    from query$
    group by
        faculteit
    order by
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
