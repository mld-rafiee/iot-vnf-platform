# Phase 2 — VNF Service Chains

## Status: Complete ✅

## Overview

Phase 2 builds the system under test: two Service Function Chains (SFCs) of
Virtual Network Functions (VNFs) between the IoT devices and the data platform.
Every VNF runs a real engine: the Linux kernel's nftables and conntrack, Snort 3,
AES-256-GCM and Brotli.

```text
IoT devices (simulator, edge-node)
   │ UDP, one source port per device
   ├──► Firewall-1 ──► DPI ──► Encryption ──► Compression ──┐
   │    (nftables)    (Snort 3, shared)                       ├──► IoT server ──► Kafka
   └──► Firewall-2 ──► DPI ──► NAT ───────────────────────────┘   (ingest ns)    sfc1-egress
        (nftables)              (kernel SNAT + conntrack)                       sfc2-egress
```

By the end of this phase you have:

- Six VNFs, one per dedicated node, in the `vnf` namespace
- An IoT server (`ingest` namespace) that ends both chains, decodes SFC1, and
  publishes plaintext readings to Kafka
- Per-message delay for every VNF, plus chain and end-to-end delay at the server
- Prometheus metrics from every VNF, including the kernel's own counters
- CI tests that send real packets through the real kernel

---

## Background

### Where this sits in a real network

In a mobile network, traffic from devices leaves the core network through the
**N6-LAN** (5G; the Gi/SGi-LAN in 4G). Operators place network functions there
(firewalls, DPI, NAT) and steer each subscriber's traffic through an ordered
list of them. That ordered list is a **service function chain**.

The testbed follows that layout, with Kafka behind the receiving server:

```text
devices ──UDP──► VNF chain (N6-LAN) ──► server ──► Kafka ──► Spark ──► Delta Lake (Phase 4)
```

### The two chains

| Chain | Path | Traffic |
|-------|------|---------|
| SFC1 | Firewall-1 → DPI → Encryption → Compression | Environmental and industrial sensors |
| SFC2 | Firewall-2 → DPI → NAT | Network measurement sensors |

DPI is **shared**: one instance serves both chains and routes each message by
its `sfc_target`.

### Switching a chain off

Each chain can be switched off in the Helm chart values:

```yaml
chains:
  sfc1: {enabled: true}
  sfc2: {enabled: false}    # only SFC1 runs
```

A switched-off chain has none of its own VNFs (SFC1: Firewall-1, Encryption,
Compression; SFC2: Firewall-2, NAT); DPI stays, since both chains use it. The
simulator gets the enabled chains in `SIM_CHAINS` and does not create the
devices of a switched-off chain. Their port indexes stay unused, so every other
device keeps its source port, and the remaining chain gets the same traffic as
when both chains run. Since device types belong to chains, the traffic mix
changes too: SFC1 alone has only environmental and industrial sensors, SFC2
alone only network sensors. `ci/kind/check.sh` and the `VNFMissing` rule count
the VNFs that are deployed instead of assuming 6.

### How a device identifies itself

A real firewall identifies a device by its source IP. Here all simulated
gateways run in one pod with one IP, so identity is carried in the UDP ports
(`vnfs/shared/iot_ports.py`, imported by both the simulator and the firewall):

| Field | Port |
|-------|------|
| Gateway `gw-NN` | source port block `20000 + (NN-1)*1000` … `+999` |
| Device | one source port inside its gateway's block |
| Sensor type | destination port `5001`–`5009` |
| Chain | which firewall the packet is sent to |

---

## The VNFs

| VNF | Node | Engine | What Python does |
|-----|------|--------|------------------|
| Firewall-1/2 | worker-1/2 | nftables ruleset + conntrack | Receives only accepted packets, stamps the hop, forwards |
| DPI | worker-3 | Snort 3.13.2.0 IDS (afpacket, passive) | Routes by chain, forwards, exports Snort alerts |
| Encryption | worker-4 | AES-256-GCM (`cryptography`) | Encrypts the reading |
| Compression | worker-5 | Brotli (quality 2) | Compresses, sends to the server |
| NAT | worker-6 | nftables SNAT + conntrack | Sends from the device's private port; the kernel translates |

All VNFs share `vnfs/shared/base_vnf.py`: UDP in and out, per-hop timestamps, a
health endpoint and Prometheus metrics (ETSI IFA-027 style). Each VNF runs 4
Python worker processes (`NUM_WORKERS` in `base_vnf.py`); the CPU each VNF may
use is set by its Kubernetes limit:

| VNF | CPU request / limit |
|-----|--------------------:|
| Firewall-1 | 0.5 / 1.8 |
| Firewall-2 | 0.5 / 0.9 |
| DPI (forwarder + Snort) | 0.6 / 1.8 |
| Encryption | 0.5 / 3.8 |
| Compression | 0.5 / 3.8 |
| NAT | 0.5 / 0.9 |

### Firewall: nftables

The policy is defined in `generate_rules.py` and compiled by `nft_ruleset.py`
into one nftables table per firewall. Rules are evaluated first-match, in this
order:

| Priority | Rule | Verdict |
|---------:|------|---------|
| 10 | Source on the threat block list (gw-41…43) | drop |
| 11 | Sensor type of the other chain | drop |
| 15 | Factory industrial sensors outside shift hours (22:00–06:00, Europe/Oslo) | drop |
| 18 | High-rate gateways above 10,000 packets/s per sensor type (burst 10,000) | drop excess |
| 20 | Deployed gateways and sensor types (zone policy) | accept |
| — | Everything else | drop (default deny) |

The ruleset follows common firewall practice: default deny, specific rules
before general ones, and no shadowed or redundant rules. Individual rules become
**set elements**, so a lookup costs the same with 500 or 10,000 rules — this is
how large nftables rule sets scale. Each rule category has a named counter.

```bash
kubectl -n vnf exec deploy/firewall-1 -- nft list counters
```

If `nft -f` fails at startup, the pod exits. There is no Python fallback.

### DPI: Snort 3

Snort 3 is built from source in CI (`snort3-base` image: Snort 3.13.2.0, libdaq
3.0.29) and runs as a passive IDS on the pod's interface, beside the forwarder.
It loads the Snort 3 Community ruleset plus IoT rules for the testbed. Alerts are
read from `alert_json.txt` and exported per classification.

### NAT: kernel SNAT

The NAT VNF sends each message to the server from the device's private source
port. An nftables rule in `postrouting` rewrites the source to the NAT address
and a free port from the pool (`10000`–`19999`), and conntrack keeps one mapping
per device flow. When the pool is exhausted, the kernel cannot map new flows and
drops them, as a real NAT does.

```bash
kubectl -n vnf exec deploy/nat -- conntrack -L -p udp --dport 9100 | head -3
# ... sport=20408 dport=9100 ... sport=9100 dport=18490   (20408 -> 18490)
```

### IoT server

The server (`server/main.py`) is the end of both chains and the front door of
the data platform. For SFC1 it reverses the chain's processing like a real
receiving service: Brotli decompress, then AES-256-GCM decrypt with the
transmitted nonce. A message whose GCM tag does not verify is rejected and
counted. Kafka receives plaintext readings.

The key is the same Kubernetes Secret as the Encryption VNF's, copied into the
`ingest` namespace:

```bash
kubectl create secret generic enc-key -n ingest \
  --from-literal=AES_KEY_HEX="$(kubectl -n vnf get secret enc-key -o jsonpath='{.data.AES_KEY_HEX}' | base64 -d)"
```

---

## Hostile traffic

The simulator mixes in about 1% hostile packets so the drop rules see real
traffic: blocked sources, unknown sources and sensor types sent to the wrong
chain. They are not written to `iot-raw`.

---

## Measuring delay

Every message carries its own timing record:

| Field | Meaning |
|-------|---------|
| `sfc_hops[].recv_ts` / `send_ts` | When each VNF received and sent it. For the firewall, `recv_ts` is the kernel receive time, so the delay includes the nftables evaluation and socket queueing |
| `tx_ts` | When the gateway transmitted it |
| `chain_delay_s` | Server receive − `tx_ts`: the network path through the chain |
| `e2e_delay_s` | Server receive − device timestamp: includes waiting in the gateway queue |
| `observed_src` | The source address the server sees (for SFC2, the NAT's pool port) |

Measured in the cluster (1 gateway, 1,000 devices, NNE target ~29 Mbps):

| Chain | Mean chain delay |
|-------|-----------------:|
| SFC1 | 42.8 ms |
| SFC2 | 35.8 ms |

Most of the chain delay is between VNFs, not inside them (see the deviations
register: send batching).

---

## Resource configuration (Static)

The CPU and memory limits are set so that the dataset contains CPU throttling and OOMKilled restarts. The forecasting model learns from these events, and the crash prediction needs them.

One VNF runs on each worker node, so requests only affect scheduling. They are set low (CPU as before, memory 128Mi) and must stay below the limits.

Rules:
- **CPU limit:** below the node's CPU minus about 0.3 core for the DaemonSets, so the limit, not the node, is what throttles. It sits between typical and peak use, so throttling happens when traffic rises.
- **Memory limit:** above average use and below peak use. VNF memory grows with traffic (30 s packet window in `vnfs/shared/vnf_memory.py`), so traffic peaks cause OOM.

| VNF | node (CPU) | CPU limit | memory limit |
|---|---|---|---|
| firewall-1 | worker-1 (1) | 700m | 320Mi |
| firewall-2 | worker-2 (2) | 500m | 192Mi |
| nat | worker-6 (1) | 600m | 272Mi |
| dpi | worker-3 (2) | 1600m | 420Mi |
| encryption | worker-4 (4) | 1800m | 320Mi |
| compression | worker-5 (4) | 2300m | 420Mi |

The values come from one day of use under the old limits (CPU 0.9–3.8 cores, memory 512Mi–2Gi). In that day there was no OOM; dpi was throttled all the time; firewall-1's limit (1.8) was above its node's CPU (1). They are a starting point: after a test run, the number of throttling and OOM events is checked and the limits adjusted. Target: about 200 OOM events in a run, more than 10 minutes apart (Kubernetes' restart back-off grows to 5 minutes and resets after 10 minutes of normal running).

First test run (2 h, 2026-12-20), first values firewall-1 600m CPU and nat 240Mi:
- **nat:** 14 OOMKilled restarts, about one every 8.5 minutes. The memory limit was raised to 272Mi.
- **firewall-1:** 6 restarts by the liveness probe, not by OOM. `/health` reported `worker 0 silent for 19s`: the CPU limit starved a worker for longer than `HEARTBEAT_MAX_AGE` (15 s). Such a restart would label throttling as a crash, so the CPU limit was raised to 700m. Only OOMKilled restarts count as crashes.

After the Kubernetes 1.37 upgrade (2026-12-25/26), firewall-1 at 700m still failed 98 liveness and 233 readiness checks in 24 h, with 3 restarts. Cause: in the firewalls' receive loop (several input ports, kernel timestamps), each worker drains a socket until it is empty, and the heartbeat was written only before each drain. Under overload the socket never empties, so a busy worker looked silent for over 15 s. The heartbeat is now written for every message, so `/health` reports a hung worker (no progress for 15 s), not a busy one. The CPU limit stays at 700m: worker-1 has 1 CPU. The liveness probes also got `timeoutSeconds: 5` (default 1 s).



## Deviations register

Where the testbed differs from a real deployment, and what that changes.

| Area | Real world | Testbed | Why | Effect on results |
|------|-----------|---------|-----|-------------------|
| Device identity | Each device has its own source IP | One simulator IP; identity is the source port; sensor type is the destination port | Calico drops packets whose source IP is not the pod's own | The firewall matches ports where a real one matches addresses |
| Packet forwarding | VNFs route the original packet | Each VNF receives the message and sends a new UDP packet | Lets each VNF record a per-message delay | Every hop has its own 5-tuple |
| Original source through the chain | Carried in the unchanged packet header | Carried as the `src_port` field from the firewall to the NAT | Follows from re-sending at each hop | The NAT translates the same flows a real one would |
| NAT address | Carrier-grade NAT rewrites address and port | Only the port is rewritten; the address is the NAT pod's IP | Calico source-address check | Pool usage and per-flow mappings are real; address translation is not shown |
| NAT pool | Sized by the operator | 10000–19999 | Must not overlap device ports (20000+); Linux keeps a port unchanged if it is already in the pool | 10,000 concurrent flows maximum |
| Hostile traffic | Real attacks and misconfigured devices | ~1% synthetic hostile packets | Exercises the drop rules | Firewall drop counters reflect this share |
| Per-hop timestamps | Not added by real VNFs | Added to every message | Needed for per-VNF delay | A few hundred extra bytes per message |
| Send batching | Packets sent as processed | Up to 10 ms batching before send; `send_ts` is stamped before the wait | Throughput | The wait counts as link time between VNFs, not VNF time |
| Clocks | — | Cross-node delays use NTP-synchronised clocks | — | ~1 ms uncertainty on cross-node delays; within-VNF delays unaffected |
| Gateway queue | Gateways buffer or drop when the uplink is full | Devices generate faster than the NNE rate; the queue fills to 1,000,000 and then drops | Keeps the uplink saturated at the NNE rate | `e2e_delay_s` includes minutes of queueing; use `chain_delay_s` for the network path |
| AES-GCM nonce | Random or counter-based, never reused | Derived from sensor ID and timestamp | Deterministic, reproducible runs | Safe only while (sensor, timestamp) is unique; not for production |
| Brotli | Quality chosen per workload | Quality 2 | CPU budget | Lower compression ratio than higher qualities |
| Encryption scope | Transport or payload encryption | Only the reading (value, unit, type) is encrypted; metadata stays visible | Routing and monitoring need the metadata | Matches field-level IoT encryption |

---

## Tests

`.github/workflows/firewall-nft-test.yml` runs on every change to the VNFs,
simulator or server. Each test creates a private network namespace and sends
real packets through the real kernel:

| Test | Checks |
|------|--------|
| `vnfs/firewall/tests/test_nft_ruleset.py` | Kernel decisions equal the reference engine for every gateway × sensor type, with shift hours open and closed; rate limit drops the excess |
| `vnfs/firewall/tests/test_firewall_vnf.py` | The real firewall VNF: forwards accepted packets, kernel drops the rest, metrics, exits if nft fails |
| `edge/iot-simulator/tests/test_udp_path.py` | The real simulator producer → firewall: device ports, hostile packets dropped |
| `vnfs/nat/tests/test_nat_kernel.py` | Kernel SNAT into the pool, one mapping per device, server receives everything, exits if nft fails |
| `server/tests/test_server.py` | Real Encryption + Compression code → server restores the plaintext, rejects tampered ciphertext |

The DPI image has its own workflows (`snort3-base`, `dpi-snort-test`,
`dpi-image-test`).

---

## Build and deploy

Images are built for `linux/amd64` from the repository root:

```bash
docker buildx build --platform linux/amd64 --push \
  -t ghcr.io/mld-rafiee/iot-vnf-platform/firewall:latest --file vnfs/firewall/Dockerfile .
```

The same pattern applies to `nat`, `compression`, `encryption`, `iot-server`
(`server/Dockerfile`) and `iot-simulator` (`edge/iot-simulator/Dockerfile`).
ArgoCD deploys the manifests from `develop`. When an image needs a new setting
from a manifest, sync ArgoCD before restarting the pods.

## Verify

```bash
# All VNFs and the server are running
kubectl get pods -n vnf
kubectl get pods -n ingest

# Firewall: rule counters (drops by category, accepted traffic)
kubectl -n vnf exec deploy/firewall-1 -- nft list counters

# NAT: live translations
kubectl -n vnf exec deploy/nat -- sh -c 'conntrack -L -p udp --dport 9100 2>/dev/null | wc -l'

# Server: messages per chain and delays (average = sum / count)
kubectl -n ingest exec deploy/iot-server -- python -c "import urllib.request as u;[print(l) for p in (8000,8001) for l in u.urlopen(f'http://127.0.0.1:{p}/metrics').read().decode().splitlines() if l.startswith(('server_messages','server_chain_delay'))]"

# One decoded reading from Kafka
K=$(kubectl -n kafka get pods -l strimzi.io/kind=Kafka -o name | head -1)
kubectl -n kafka exec $K -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sfc1-egress --max-messages 1 --timeout-ms 20000
```