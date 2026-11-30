select
{% for column, text in columns %}
{% if agg.labelled %}
    case
        when {{ column }} is not null then {{ text }}
        when {{ column }}$group = 0 then '{{ agg.label_na }}'
        else '{{ agg.label_totals }}'
    end {{ column }},
{% else %}
    {{ column }},
{% endif %}
{% endfor %}
{% for name in names %}
    {{ name }}{{ ',' if not loop.last }}
{% endfor %}
from {{ source }}
{% if agg.order_by %}
order by
{% for item in agg.order_by %}
    {{ source }}.{{ item }}{{ ',' if not loop.last }}
{% endfor %}
{% endif %}
