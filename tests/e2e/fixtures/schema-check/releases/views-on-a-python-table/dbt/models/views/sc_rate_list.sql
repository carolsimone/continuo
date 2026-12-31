select * from {{ source('python', 'sc_rates') }}
