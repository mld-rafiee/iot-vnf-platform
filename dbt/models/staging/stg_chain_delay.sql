-- Per second, chain, gateway and sensor type: delays of the delivered messages.
-- The percentile arrays are split into one column each.
select
    second, chain, gateway_id, sensor_type, messages,
    chain_delay_mean_s,
    chain_delay_p50_p95_p99_s[0] as chain_delay_p50_s,
    chain_delay_p50_p95_p99_s[1] as chain_delay_p95_s,
    chain_delay_p50_p95_p99_s[2] as chain_delay_p99_s,
    chain_delay_max_s,
    e2e_delay_mean_s,
    e2e_delay_p50_p95_p99_s[0] as e2e_delay_p50_s,
    e2e_delay_p50_p95_p99_s[1] as e2e_delay_p95_s,
    e2e_delay_p50_p95_p99_s[2] as e2e_delay_p99_s,
    e2e_delay_max_s
from {{ source('raw', 'raw_chain_delay_1s') }}
qualify row_number() over (partition by second, chain, gateway_id, sensor_type order by second) = 1
