select
{% for column in agg.columns %}
    {{ column }},
    grouping({{ column }}) {{ column }}$group,
{% endfor %}
{% for measure in measures %}
    {{ measure }}{{ ',' if not loop.last }}
{% endfor %}
from {{ source }}
{% if agg.columns %}
group by
{% if agg.cube %}
    cube({{ agg.columns | join(', ') }})
{% elif agg.grouping_sets is not none %}
    grouping sets (
{% for grouping_set in agg.grouping_sets %}
        ({{ grouping_set | join(', ') }}){{ ',' if not loop.last }}
{% endfor %}
    )
{% else %}
{% for column in agg.columns %}
    {{ column }}{{ ',' if not loop.last }}
{% endfor %}
{% endif %}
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
