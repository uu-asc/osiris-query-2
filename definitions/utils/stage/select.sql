{% if select %}
select
{% for item in select %}
    {{ item | indent(4) }}{{ ',' if not loop.last }}
{% endfor %}
{% else %}
select *
{% endif %}
from {{ source }}
{% if order_by %}
order by
{% for item in order_by %}
    {{ item | indent(4) }}{{ ',' if not loop.last }}
{% endfor %}
{% endif %}
{% if limit %}
{{ limit }}
{% endif %}
