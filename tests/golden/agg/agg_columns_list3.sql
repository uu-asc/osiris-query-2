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
        faculteit, opleiding, vt_dt    
    order by
        faculteit, opleiding, vt_dt)

select
    faculteit,
    opleiding,
    vt_dt,
    count

from agg$