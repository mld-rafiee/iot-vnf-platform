-- Per second, chain and VNF hop: processing and transit delay of the messages.
select * except (event_date)
from {{ source('raw', 'raw_vnf_hop_1s') }}
qualify row_number() over (partition by second, chain, hop_index, vnf order by second) = 1
