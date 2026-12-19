-- One row per second and VNF: the 25 performance metrics (Prometheus, 1 s).
select * except (hour, event_date)
from {{ source('raw', 'raw_vnf_measurements_1s') }}
qualify row_number() over (partition by vnf, second order by second) = 1
