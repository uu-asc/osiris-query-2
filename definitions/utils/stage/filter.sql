select *
from {{ source }}
where
{% for condition in where %}
    {{ 'and ' if not loop.first }}{{ condition }}
{% endfor %}
