select *
from {{ source }}
{% if where %}
where
{% for condition in where %}
    {{ 'and ' if not loop.first }}{{ condition }}
{% endfor %}
{% endif %}
{% if random_order %}
order by {{ random_order }}
{% endif %}
{% if limit %}
{{ limit }}
{% endif %}
