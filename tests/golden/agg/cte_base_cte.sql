/*
[parameters.cte]
select = { type = "str|list[str]|dict[str, str]", optional = true }
where = { type = "str|list[str]", optional = true }
order_by = { type = "str|list[str]", optional = true }
n = { type = "int", optional = true }
random = { type = "bool", default = false }
cte = { type = "str", default = "cte$" }
*/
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
    where status = 'actief'
    fetch first 10 rows only
)

select *
from query$
