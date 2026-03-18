select
    category,
    canonical_skill,
    alias
from {{ ref('skill_aliases') }}
