select *
from {{ source }}
{% if where %}
where
{% for condition in where %}
    {{ 'and ' if not loop.first }}{{ condition }}
{% endfor %}
{% endif %}
{% if random %}
order by dbms_random.value
{% endif %}
{% if n %}
fetch first {{ n }} rows only
{% endif %}
