-- The training table: one row per VNF and second, with the 25 performance
-- metrics and the delays of the messages that passed the VNF in that second.
-- The DPI is in both chains; its hop values are combined over the chains
-- (means weighted by messages, maxima as the larger). Percentiles cannot be
-- combined that way, so the VNF's p95 comes from processing_delay_p95_s.
{{ config(unique_key=['vnf', 'second'], incremental_strategy='merge') }}

{% set since %}
    {% if is_incremental() %}
    where second > (select max(second) - interval 2 hours from {{ this }})
    {% endif %}
{% endset %}

with measurements as (
    select * from {{ ref('stg_vnf_measurements') }} {{ since }}
),

hops as (
    select
        second, vnf,
        sum(messages)                                      as hop_messages,
        sum(processing_mean_s * messages) / sum(messages)  as hop_processing_mean_s,
        max(processing_max_s)                              as hop_processing_max_s,
        sum(transit_mean_s * messages) / sum(messages)     as hop_transit_mean_s,
        max(transit_max_s)                                 as hop_transit_max_s
    from {{ ref('stg_vnf_hop') }} {{ since }}
    group by second, vnf
)

select
    m.*,
    h.hop_messages,
    h.hop_processing_mean_s,
    h.hop_processing_max_s,
    h.hop_transit_mean_s,
    h.hop_transit_max_s
from measurements m
left join hops h using (vnf, second)
