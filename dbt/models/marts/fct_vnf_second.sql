-- The training table: one row per VNF and second, with the 25 performance
-- metrics and the delays of the messages that passed the VNF in that second.
-- The DPI is in both chains; its hop values are combined over the chains
-- (means weighted by messages, maxima as the larger). Percentiles cannot be
-- combined that way, so the VNF's p95 comes from processing_delay_p95_s.
-- oom_killed is 1 in the second a VNF container was OOM-killed (from
-- last_oom_kill_ts, the kill time reported by kube-state-metrics), else 0.
{{ config(unique_key=['vnf', 'second'], incremental_strategy='merge',
          on_schema_change='append_new_columns') }}   {# new columns (e.g. oom_killed) are added #}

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
),

oom as (
    select distinct vnf, timestamp_seconds(cast(last_oom_kill_ts as bigint)) as second
    from measurements
    where last_oom_kill_ts is not null
)

select
    m.*,
    h.hop_messages,
    h.hop_processing_mean_s,
    h.hop_processing_max_s,
    h.hop_transit_mean_s,
    h.hop_transit_max_s,
    case when o.vnf is null then 0 else 1 end as oom_killed
from measurements m
left join hops h using (vnf, second)
left join oom o using (vnf, second)
