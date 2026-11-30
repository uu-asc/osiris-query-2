select
{% for column in agg.columns %}
    {{ column.select }},
    grouping({{ column.expr }}) {{ column.name }}$group,
{% endfor %}
{% for measure in measures %}
    {{ measure }}{{ ',' if not loop.last }}
{% endfor %}
from {{ source }}
{% if agg.columns %}
group by
{% if agg.cube %}
    cube({{ agg.columns | map(attribute='expr') | join(', ') }})
{% elif agg.grouping_sets is not none %}
    grouping sets (
{% for grouping_set in agg.grouping_sets %}
        ({{ grouping_set | join(', ') }}){{ ',' if not loop.last }}
{% endfor %}
    )
{% else %}
{% for column in agg.columns %}
    {{ column.expr }}{{ ',' if not loop.last }}
{% endfor %}
{% endif %}
{% endif %}
{% if agg.having %}
having
{% for condition in agg.having %}
    {{ 'and ' if not loop.first }}{{ condition }}
{% endfor %}
{% endif %}
