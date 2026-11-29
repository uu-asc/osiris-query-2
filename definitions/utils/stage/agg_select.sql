select
{% for column in agg.columns %}
{% if agg.labelled %}
    case
        when {{ column }} is not null then to_char({{ column }})
        when {{ column }}$group = 0 then '{{ agg.label_na }}'
        else '{{ agg.label_totals }}'
    end {{ column }},
{% else %}
    {{ column }},
{% endif %}
{% endfor %}
{% for measure in agg.measures %}
    {{ measure.name or '' }}{{ ',' if not loop.last }}
{% endfor %}
from {{ source }}
