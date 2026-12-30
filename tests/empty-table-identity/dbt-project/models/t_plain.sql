select id, country, city, free, price, rate, ok, day, seen_at from {{ ref('v_orders') }}
