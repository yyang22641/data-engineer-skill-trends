select *
from {{ ref('mart_skill_cooccurrence_by_month') }}
where skill_left >= skill_right
