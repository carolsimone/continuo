select
    country,
    count(*) as n,
    sum(cents) as s,
    sum(price) as sp,
    avg(price) as ap,
    avg(cents) as ac,
    min(city) as mc,
    max(seen_at) as ma,
    row_number() over (order by country) as rn
from {{ ref('v_orders') }}
group by country
