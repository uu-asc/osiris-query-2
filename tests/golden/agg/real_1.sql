with cte$ as (
    select nateis, tarief_type, status_nominaal, studentnummer
    from inschrijvingen
),

query$ as (
    select *
    from cte$
    where
        nateis is not null
        and tarief_type is not null
        and status_nominaal is not null
),

agg$ as (
    select
        nateis,
        grouping(nateis) nateis$group,
        tarief_type,
        grouping(tarief_type) tarief_type$group,
        status_nominaal,
        grouping(status_nominaal) status_nominaal$group,
        count(distinct studentnummer) studentnummer
    from query$
    group by
        grouping sets (
            (nateis, tarief_type, status_nominaal),
            (nateis, tarief_type),
            (nateis, status_nominaal),
            (nateis),
            (status_nominaal),
            ()
        )
    order by
        grouping(nateis),
        nateis,
        grouping(tarief_type),
        tarief_type,
        grouping(status_nominaal),
        status_nominaal
)

select
    case
        when nateis is not null then to_char(nateis)
        when nateis$group = 0 then '<NA>'
        else 'Total'
    end nateis,
    case
        when tarief_type is not null then to_char(tarief_type)
        when tarief_type$group = 0 then '<NA>'
        else 'Total'
    end tarief_type,
    case
        when status_nominaal is not null then to_char(status_nominaal)
        when status_nominaal$group = 0 then '<NA>'
        else 'Total'
    end status_nominaal,
    studentnummer
from agg$
