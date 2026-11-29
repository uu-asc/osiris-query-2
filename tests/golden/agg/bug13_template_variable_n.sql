/*
[parameters.cte]
select = { type = "str|list[str]|dict[str, str]", optional = true }
where = { type = "str|list[str]", optional = true }
order_by = { type = "str|list[str]", optional = true }
n = { type = "int", optional = true }
random = { type = "bool", default = false }
cte = { type = "str", default = "cte$" }
*/


with cte$ as (
    select faculteit, opleiding, studentnummer
    from studenten
    where rownum <= 5

),

query$ as (
    select *
    from cte$
    fetch first 5 rows only
)

select *
from query$
