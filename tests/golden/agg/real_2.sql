/*
[parameters.cte]
select = { type = "str|list[str]|dict[str, str]", optional = true }
where = { type = "str|list[str]", optional = true }
order_by = { type = "str|list[str]", optional = true }
n = { type = "int", optional = true }
random = { type = "bool", default = false }
cte = { type = "str", default = "cte$" }

[parameters.aggregation]
aggfunc = { type = "str", optional = true }
distinct = { type = "bool", default = false }
columns = { type = "list[str]", optional = true }
values = { type = "str|list[str]|list[dict[str,str]]", optional = true }
label_val = { type = "str", default = "aantal" }
keep_na = { type = "bool", default = false }
label_na = { type = "str", default = "<NA>" }
totals = { type = "bool", default = false }
grouping_sets = { type = "str|list[str]", optional = true }
cube_totals = { type = "bool", default = false }
label_totals = { type = "str", default = "Total" }
*/


with cte$ as (
    select herkomst_nationaliteit, type_vooropleiding, school_naam, studentnummer
    from vooropleidingen
),

query$ as (
    select *
    from cte$
    where
        herkomst_nationaliteit is not null
        and type_vooropleiding is not null
        and school_naam is not null
),

agg$ as (
    select
        herkomst_nationaliteit,
        grouping(herkomst_nationaliteit) herkomst_nationaliteit$group,
        type_vooropleiding,
        grouping(type_vooropleiding) type_vooropleiding$group,
        school_naam,
        grouping(school_naam) school_naam$group,
        count(distinct studentnummer) studentnummer
    from query$
    
    group by
        grouping sets (
            (herkomst_nationaliteit, type_vooropleiding, school_naam),        (type_vooropleiding, school_naam),        (herkomst_nationaliteit),        ()    )    
    order by
        grouping(herkomst_nationaliteit),
        herkomst_nationaliteit,
        grouping(type_vooropleiding),
        type_vooropleiding,
        grouping(school_naam),
        school_naam)

select
    case
        when herkomst_nationaliteit is not null then to_char(herkomst_nationaliteit)
        when herkomst_nationaliteit$group = 0 then '<NA>'
        else 'Total'
    end herkomst_nationaliteit,
    case
        when type_vooropleiding is not null then to_char(type_vooropleiding)
        when type_vooropleiding$group = 0 then '<NA>'
        else 'Total'
    end type_vooropleiding,
    case
        when school_naam is not null then to_char(school_naam)
        when school_naam$group = 0 then '<NA>'
        else 'Total'
    end school_naam,
    studentnummer

from agg$