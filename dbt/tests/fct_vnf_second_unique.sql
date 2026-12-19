-- Each VNF has at most one row per second (last day: older data was tested
-- when it was new, and a full scan every run would use free compute).
select vnf, second, count(*) as rows
from {{ ref('fct_vnf_second') }}
where second > current_timestamp() - interval 1 day
group by vnf, second
having count(*) > 1
