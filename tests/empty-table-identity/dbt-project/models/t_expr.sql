-- Computed columns: the engine chooses each type.
select
    id,
    country || '-' || city as joined,
    price * 2 as price2,
    price / 3 as price3,
    cents * price as mixed,
    coalesce(country, 'unknown') as country2,
    case when ok then 'yes' else 'no' end as yn,
    'n' as lit,
    1 as one,
    1.5 as dec1,
    cast(price as integer) as pint,
    upper(city) as up,
    substring(city, 1, 2) as sub2,
    cents / 2 as half,
    cents + big as total,
    round(price, 1) as r1
from {{ ref('v_orders') }}
