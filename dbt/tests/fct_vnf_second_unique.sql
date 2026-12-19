-- Each VNF has at most one row per second.
select vnf, second, count(*) as rows
from {{ ref('fct_vnf_second') }}
group by vnf, second
having count(*) > 1
