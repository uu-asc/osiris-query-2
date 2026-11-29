select
{% for column in agg.columns %}
    {{ column }},
    grouping({{ column }}) {{ column }}$group,
{% endfor %}
{% for measure in agg.measures %}
    {{ measure.sql }}{{ ',' if not loop.last }}
{% endfor %}
from {{ source }}
{% if agg.columns %}
group by
{% for item in agg.group_by %}
    {{ item | indent(4) }}{{ ',' if not loop.last }}
{% endfor %}
{% endif %}
{% if agg.having %}
having
    1 = 1
{% for condition in agg.having %}
    and {{ condition }}
{% endfor %}
{% endif %}
{% if agg.columns %}
order by
{% for item in agg.order_by %}
    {{ item }}{{ ',' if not loop.last }}
{% endfor %}
{% endif %}
