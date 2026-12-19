-- Each exported hour holds all 3,600 seconds for every VNF.
select vnf, date_trunc('hour', second) as hour, count(*) as seconds
from {{ ref('fct_vnf_second') }}
group by vnf, date_trunc('hour', second)
having count(*) != 3600
