-- Resource, traffic and delay values cannot be negative (last day).
select vnf, second
from {{ ref('fct_vnf_second') }}
where second > current_timestamp() - interval 1 day and (
      cpu_cores < 0 or memory_working_set_bytes < 0 or messages_per_s < 0
   or dropped_per_s < 0 or ingress_bytes_per_s < 0 or egress_bytes_per_s < 0
   or processing_delay_mean_s < 0 or queue_depth_bytes < 0
   or net_rx_bytes_per_s < 0 or net_tx_bytes_per_s < 0
   or hop_processing_mean_s < 0)
