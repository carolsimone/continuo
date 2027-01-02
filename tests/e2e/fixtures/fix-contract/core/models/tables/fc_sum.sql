select
    country,
    sum(bigger_number) as total,
    sum(more_decimals) as total_decimals,
    count(*) as orders
from {{ ref('fc_level_2') }}
group by country
