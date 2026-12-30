-- A union of two types: the engine widens both columns.
select 'a' as k, 1 as v
union all
select 'abcdef' as k, 22222222222 as v
