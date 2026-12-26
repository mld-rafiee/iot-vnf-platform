# Measurement catalog

Prometheus on this platform collects about 2,900 metric names. Most describe
Kubernetes, Prometheus and Grafana themselves. This catalog lists the
**102 performance metrics** that matter for research on virtualised
network functions (VNFs) and service function chains (SFCs), with an
explanation of each.

A performance metric here is one Prometheus metric name. Its labels (VNF,
worker process, chain, node, interface) give many time series per name. Each
VNF pod runs 4 worker processes, labelled `vnf="<vnf>-w0"` to `-w3`; sum over
them to get one value per VNF.

- **Tier**: core = needed by most VNF/SFC studies; extended = needed by some.
- **Uses**: what the metric is used for (table below).
- **Delta**: also kept long term in the Delta Lake table `vnf_measurements_1s`
  (Phase 4). All other metrics are kept 7 days in Prometheus.

## Uses

| Code | Use |
|------|-----|
| F | Forecasting |
| S | Autoscaling and resource allocation |
| A | Anomaly and fault detection |
| Q | Service quality (SLA) assurance |
| R | Root-cause analysis |
| P | Placement and capacity planning |
| X | Security |
| D | Digital twin and simulation |

## Metrics per level

| Level | Metrics |
|-------|---------|
| VNF level, generic (VNF exporter, 1 s) | 13 |
| VNF level, function-specific (VNF exporter, 1 s) | 16 |
| Chain level (IoT server, 1 s) | 3 |
| Container level (cAdvisor, 1 s) | 26 |
| Node level (node-exporter, 1 s) | 28 |
| Orchestration (kube-state-metrics, 30 s; kubelet, 10 s) | 14 |
| Control plane (API server, 30 s) | 2 |
| **Total** | **102** |

## 1. VNF level, generic (VNF exporter, 1 s) — 13 metrics

| Metric | Explanation | Tier | Uses | Delta |
|--------|-------------|------|------|-------|
| `vnf_packets_ingress_total` | Packets received by the VNF. | core | F S Q P D |  |
| `vnf_packets_egress_total` | Packets sent by the VNF to the next hop. | core | F S Q P D |  |
| `vnf_bytes_ingress_total` | Bytes received by the VNF. | core | F S Q P D | yes |
| `vnf_bytes_egress_total` | Bytes sent by the VNF to the next hop. | core | F S Q P D | yes |
| `vnf_messages_processed_total` | IoT messages processed and forwarded. At FW1 and FW2 this is the offered load of each chain. | core | F S Q P D | yes |
| `vnf_messages_dropped_total` | Messages dropped by the VNF, labelled by `reason`: decode_error, queue_full, filtered, processing_error, send_error (the kernel refused to send to the next hop). | core | Q A R X | yes |
| `vnf_udp_in_datagrams_total` | UDP datagrams the kernel delivered to the VNF socket. | core | S Q A R | errors |
| `vnf_udp_rcvbuf_errors_total` | UDP datagrams the kernel dropped because the socket receive buffer was full (silent loss). | core | S Q A R | errors |
| `vnf_queue_depth` | Memory held by datagrams waiting in the kernel receive buffers of the VNF input sockets (bytes, including kernel overhead per datagram); shows how full the VNF is. Reported by worker 0. | core | S A Q | yes |
| `vnf_processing_delay_seconds` | Time a message spends inside the VNF, from receive to send (histogram). | core | F S Q R D | mean, p95 |
| `vnf_packet_delay_variation_seconds` | Delay variation between consecutive messages, |D(n) − D(n−1)| as in RFC 3550 (histogram). | extended | Q A |  |
| `vnf_active_flows` | Flows currently in the VNF connection-tracking table. | extended | F A P |  |
| `vnf_packet_log_bytes` | Memory used by the VNF sliding-window packet log. | extended | F A P |  |

## 2. VNF level, function-specific (VNF exporter, 1 s) — 16 metrics

| Metric | Explanation | Tier | Uses | Delta |
|--------|-------------|------|------|-------|
| `vnf_fw_rules_matched_total` | Firewall: messages allowed by a rule. | core | X A Q |  |
| `vnf_fw_rules_blocked_total` | Firewall: messages blocked by a rule. | core | X A Q |  |
| `vnf_fw_nft_rule_packets_total` | Firewall: packets counted by each nftables rule in the kernel, labelled by rule. | extended | X R |  |
| `vnf_fw_active_connections` | Firewall: entries in the connection-tracking table. | extended | F P X |  |
| `vnf_dpi_alerts_total` | DPI: Snort 3 alerts, labelled by `category`. | core | X A |  |
| `vnf_dpi_sfc1_routed_total` | DPI: messages sent on to SFC1 (ENC). | extended | F S D |  |
| `vnf_dpi_sfc2_routed_total` | DPI: messages sent on to SFC2 (NAT). | extended | F S D |  |
| `vnf_enc_cipher_duration_seconds` | Encryption: time to encrypt one message with AES-GCM (histogram). | extended | F D |  |
| `vnf_enc_bytes_before_total` | Encryption: bytes before encryption. | extended | F D |  |
| `vnf_enc_bytes_after_total` | Encryption: bytes after encryption (size overhead = after / before). | extended | F D |  |
| `vnf_comp_duration_seconds` | Compression: time to compress one message with Brotli (histogram). | extended | F D |  |
| `vnf_comp_ratio` | Compression: compressed size / original size per message (histogram; lower is better). | extended | F D |  |
| `vnf_comp_bytes_before_total` | Compression: bytes before compression. | extended | F D |  |
| `vnf_comp_bytes_after_total` | Compression: bytes after compression. | extended | F D |  |
| `vnf_nat_translations_active` | NAT: address translations currently active. | core | F S P A |  |
| `vnf_nat_port_pool_used` | NAT: source ports in use, out of 10,000. | core | F S P A |  |

## 3. Chain level (IoT server, 1 s) — 3 metrics

| Metric | Explanation | Tier | Uses | Delta |
|--------|-------------|------|------|-------|
| `server_chain_delay_seconds` | Delay from gateway transmit to IoT-server receive, per chain (`sfc` label) (histogram). | core | F S Q R D | per hop |
| `server_e2e_delay_seconds` | Delay from reading creation at the sensor to IoT-server receive, including the gateway queue (histogram). | core | Q R | yes |
| `server_messages_received_total` | Messages delivered to the IoT server, per chain; compare with the chain entry to get end-to-end loss. | core | Q A | yes |

## 4. Container level (cAdvisor, 1 s) — 26 metrics

| Metric | Explanation | Tier | Uses | Delta |
|--------|-------------|------|------|-------|
| `container_cpu_usage_seconds_total` | CPU time used by the container (user + system). | core | F S A P D | yes |
| `container_cpu_user_seconds_total` | CPU time in user mode. | core | F S A P D | yes |
| `container_cpu_system_seconds_total` | CPU time in kernel mode. | core | F S A P D | yes |
| `container_cpu_cfs_periods_total` | Scheduler periods in which the container could run (100 ms each). | core | S Q R | share |
| `container_cpu_cfs_throttled_periods_total` | Periods in which the container hit its CPU limit and was paused. | core | S Q R | share |
| `container_cpu_cfs_throttled_seconds_total` | Total time the container was paused by its CPU limit. | core | S Q R | share |
| `container_memory_working_set_bytes` | Memory in active use; the value the OOM killer compares with the limit. | core | F S A | yes |
| `container_memory_rss` | Anonymous memory (heap, stack). | extended | F R |  |
| `container_memory_cache` | Page cache (file-backed memory). | extended | F R |  |
| `container_memory_failcnt` | Times memory use reached the limit. | core | S A |  |
| `container_memory_events_max_total` | cgroup v2 `max` events: allocations that hit the memory limit. | core | S A |  |
| `container_memory_events_high_total` | cgroup v2 `high` events: memory use above the throttling threshold. | core | S A |  |
| `container_memory_workingset_refault_anon_total` | Anonymous pages read back soon after being reclaimed (memory pressure). | extended | A R |  |
| `container_memory_workingset_refault_file_total` | File pages read back soon after being reclaimed (memory pressure). | extended | A R |  |
| `container_memory_pgscan_total` | Pages scanned by memory reclaim. | extended | A R |  |
| `container_fs_reads_bytes_total` | Bytes read from disk. | extended | R P |  |
| `container_fs_writes_bytes_total` | Bytes written to disk. | extended | R P |  |
| `container_spec_cpu_quota` | CPU limit: CPU time allowed per period. | core | S P |  |
| `container_spec_cpu_period` | CPU limit: period length (limit in cores = quota / period). | core | S P |  |
| `container_spec_memory_limit_bytes` | Memory limit of the container. | core | S P |  |
| `container_network_receive_bytes_total` | Bytes received by the pod. | core | F S Q P D | yes |
| `container_network_transmit_bytes_total` | Bytes sent by the pod. | core | F S Q P D | yes |
| `container_network_receive_packets_total` | Packets received by the pod. | core | F S Q P D | yes |
| `container_network_transmit_packets_total` | Packets sent by the pod. | core | F S Q P D | yes |
| `container_network_receive_packets_dropped_total` | Received packets dropped at the pod interface. | core | F S Q P D | yes |
| `container_network_transmit_packets_dropped_total` | Outgoing packets dropped at the pod interface. | core | F S Q P D | yes |

## 5. Node level (node-exporter, 1 s) — 28 metrics

| Metric | Explanation | Tier | Uses | Delta |
|--------|-------------|------|------|-------|
| `node_cpu_seconds_total` | CPU time per core and `mode` (user, system, softirq, steal, iowait, idle). | core | F S P A |  |
| `node_load1` | Average run-queue length over 1 minute. | extended | A |  |
| `node_load5` | Average run-queue length over 5 minutes. | extended | A |  |
| `node_memory_MemAvailable_bytes` | Memory available for new work without swapping. | core | S P |  |
| `node_memory_MemTotal_bytes` | Total memory of the node. | core | S P |  |
| `node_pressure_cpu_waiting_seconds_total` | Time tasks waited for a CPU (pressure stall information). | core | S A R |  |
| `node_pressure_memory_waiting_seconds_total` | Time some tasks waited for memory. | core | S A R |  |
| `node_pressure_memory_stalled_seconds_total` | Time all tasks were stalled on memory. | core | S A R |  |
| `node_pressure_io_waiting_seconds_total` | Time some tasks waited for I/O. | core | S A R |  |
| `node_pressure_io_stalled_seconds_total` | Time all tasks were stalled on I/O. | core | S A R |  |
| `node_network_receive_bytes_total` | Bytes received per interface. | core | F Q P |  |
| `node_network_transmit_bytes_total` | Bytes sent per interface. | core | F Q P |  |
| `node_network_receive_packets_total` | Packets received per interface. | core | F Q P |  |
| `node_network_transmit_packets_total` | Packets sent per interface. | core | F Q P |  |
| `node_network_receive_drop_total` | Received packets dropped per interface. | core | Q A R |  |
| `node_network_receive_errs_total` | Receive errors per interface. | core | Q A R |  |
| `node_softnet_dropped_total` | Packets dropped because the kernel backlog queue was full. | core | Q A R |  |
| `node_softnet_times_squeezed_total` | Times the kernel ran out of budget while processing packets. | core | Q A R |  |
| `node_netstat_Udp_InErrors` | UDP datagrams the node could not deliver. | core | Q R |  |
| `node_netstat_Udp_RcvbufErrors` | UDP datagrams dropped on full socket buffers, node-wide. | core | Q R |  |
| `node_netstat_Udp_NoPorts` | UDP datagrams to a port with no listener. | core | Q R |  |
| `node_nf_conntrack_entries` | Entries in the node connection-tracking table (used by firewall and NAT). | core | S A X |  |
| `node_nf_conntrack_entries_limit` | Size limit of the connection-tracking table. | core | S A X |  |
| `node_disk_io_time_seconds_total` | Time the disk was busy. | extended | R |  |
| `node_disk_read_bytes_total` | Bytes read from disk. | extended | R |  |
| `node_disk_written_bytes_total` | Bytes written to disk. | extended | R |  |
| `node_timex_offset_seconds` | Clock offset from the time source; delays measured across nodes depend on it. | extended | Q D |  |
| `node_timex_sync_status` | 1 if the clock is synchronised. | extended | Q D |  |

## 6. Orchestration (kube-state-metrics, 30 s; kubelet, 10 s) — 14 metrics

| Metric | Explanation | Tier | Uses | Delta |
|--------|-------------|------|------|-------|
| `kube_deployment_spec_replicas` | Replicas requested for the deployment. | core | S | yes |
| `kube_deployment_status_replicas_available` | Replicas running and ready. | core | S | yes |
| `kube_pod_container_resource_requests` | CPU and memory requested per container (`resource` label). | core | S P | yes |
| `kube_pod_container_resource_limits` | CPU and memory limits per container (`resource` label). | core | S P | yes |
| `kube_pod_info` | Which node each pod runs on (placement), with pod IP. | core | P R D F |  |
| `kube_pod_container_status_restarts_total` | Container restarts. | core | A R | restarts |
| `kube_pod_container_status_last_terminated_reason` | Why the container last stopped (`reason` label, e.g. OOMKilled, Error). | core | A R | yes (`last_oom_kill_ts`) |
| `kube_pod_container_status_last_terminated_timestamp` | When the container last stopped (Unix time). With the reason, the exact second of each OOM kill. | core | A | yes (`last_oom_kill_ts`) |
| `kube_pod_status_phase` | Pod phase (Pending, Running, Succeeded, Failed). | extended | A |  |
| `kube_pod_status_ready` | Whether the pod passes its readiness check. | extended | A |  |
| `kube_node_status_allocatable` | CPU and memory of a node that pods can use. | core | P S |  |
| `kube_node_status_capacity` | Total CPU and memory of a node. | core | P S |  |
| `kubelet_pod_start_sli_duration_seconds` | Time from pod creation to running, image pull excluded (histogram); the reaction time of scaling. | core | S |  |
| `container_oom_events_total` | Times the OOM killer stopped a process in the container. Counts per container: when the OOM kill ends the container, the restarted one starts at 0, so the kill is often never seen. OOM kills are taken from the two metrics above. | core | A |  |

## 7. Control plane (API server, 30 s) — 2 metrics

| Metric | Explanation | Tier | Uses | Delta |
|--------|-------------|------|------|-------|
| `etcd_request_duration_seconds` | Delay of API-server requests to etcd (histogram). | extended | S R |  |
| `apiserver_request_duration_seconds` | Delay of requests to the Kubernetes API server (histogram). | extended | S R |  |

## Left out

**Not relevant to VNF/SFC research.** Not stored (dropped at scrape time):
Grafana's internal metrics, Prometheus and operator
self-monitoring, Go and Python runtime metrics of each exporter, API server
flow-control, admission, watch and cache metrics, kubelet volume, image and
work-queue metrics, CoreDNS, client metrics, hardware sensors, and the chart's
recording rules and alerts.

**Derivable, so not collected.** Throughput, loss ratio, encryption overhead
ratio and per-process CPU share follow exactly from the counters above. `vnf_uptime_seconds` is
exported but left out: restarts are counted by
`kube_pod_container_status_restarts_total`.

## Limitations

- **Energy** is not measured: the virtual machines expose no Linux
  power-capping interface (`/sys/class/powercap` is empty).
- **Logs and flow records** (5-tuple) are not collected. For security, the
  platform keeps traffic volumes, drops, connection tracking and IDS alerts.
