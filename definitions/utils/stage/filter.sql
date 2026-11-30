select *
from {{ source }}
{% if where %}
where
{% for condition in where %}
    {{ 'and ' if not loop.first }}{{ condition }}
{% endfor %}
{% endif %}
