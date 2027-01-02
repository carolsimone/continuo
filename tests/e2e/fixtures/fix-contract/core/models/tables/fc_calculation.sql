select
    id,
    bigger_number * more_decimals as multiplied,
    bigger_number + more_decimals as added,
    longer_text || '!' as joined
from {{ ref('fc_level_2') }}
