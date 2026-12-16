{# Generic test: SCD2 validity windows for one key must not overlap. #}
{% test scd2_no_overlap(model, key, valid_from, valid_to) %}
select a.{{ key }}
from {{ model }} a
join {{ model }} b
  on a.{{ key }} = b.{{ key }}
 and a.{{ valid_from }} < coalesce(b.{{ valid_to }}, cast('9999-12-31' as timestamp))
 and b.{{ valid_from }} < coalesce(a.{{ valid_to }}, cast('9999-12-31' as timestamp))
 and a.{{ valid_from }} <> b.{{ valid_from }}
{% endtest %}

{# Generic test: at most `max_pct` percent of rows may fail `condition` (quality SLOs, not absolutes). #}
{% test pct_rows_failing(model, condition, max_pct, column_name=none) %}
with s as (
  select count(*) as total, sum(case when {{ condition }} then 1 else 0 end) as failing from {{ model }}
)
select * from s where total > 0 and 100.0 * failing / total > {{ max_pct }}
{% endtest %}
