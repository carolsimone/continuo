select id, bigger_number, multiplied from {{ source('python', 'fc_arrow_script') }}
