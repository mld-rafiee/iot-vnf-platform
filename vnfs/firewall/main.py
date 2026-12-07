"""
Firewall VNF - entry point of SFC1 (firewall-1) and SFC2 (firewall-2).

Enforcement is done by the Linux kernel with nftables:
  - At startup the policy from generate_rules.py is compiled into an nftables
    ruleset for this chain (nft_ruleset.py) and loaded with `nft -f`.
    If loading fails, the pod exits. There is no Python fallback.
  - Packets are filtered in the kernel before they reach any socket. Python
    only ever sees packets nftables accepted. It stamps the hop (kernel
    receive time -> send time, so the delay includes nftables evaluation and
    queueing) and forwards them to DPI over UDP.
  - Drop/accept counts come from the nftables named counters, exported to
    Prometheus by worker 0. Active connections come from conntrack.

Identity in the UDP header (vnfs/shared/iot_ports.py):
  gateway = source port block, sensor type = destination port.
"""

import json
import logging
import os
import subprocess
import sys
import threading
import time
from typing import Optional

from prometheus_client import Counter

from base_vnf import BaseVNF, add_health_check
from generate_rules import generate_ruleset
from nft_ruleset import COUNTERS, PROFILE_COUNTS, TABLE, compile_ruleset
import iot_ports as P

log = logging.getLogger(__name__)

RULESET_PATH = "/tmp/firewall.nft"
COUNTER_POLL_S = 5.0
VERDICT = dict(COUNTERS)          # counter name -> "accept" | "drop"


def load_ruleset(chain: str, profile: str) -> dict:
    """Compile and load the ruleset. Exit the process if nft rejects it."""
    text, stats = compile_ruleset(generate_ruleset(PROFILE_COUNTS[profile]), chain)
    with open(RULESET_PATH, "w") as f:
        f.write(text)
    r = subprocess.run(["nft", "-f", RULESET_PATH], capture_output=True, text=True)
    if r.returncode != 0:
        log.critical(f"nft -f failed, refusing to start without the firewall:\n{r.stderr}")
        sys.exit(1)
    log.info(f"nftables ruleset loaded for {chain}: {stats['policy_rules_for_chain']} policy "
             f"rules as {stats['set_elements']} set elements, shift window "
             f"{stats['shift_window']} in TZ={os.environ.get('TZ', 'UTC')}")
    return stats


def read_counters() -> dict:
    out = subprocess.run(["nft", "-j", "list", "counters", "table", "inet", TABLE],
                         capture_output=True, text=True, check=True).stdout
    return {c["counter"]["name"]: c["counter"]["packets"]
            for c in json.loads(out)["nftables"] if "counter" in c}


def nft_health():
    r = subprocess.run(["nft", "list", "table", "inet", TABLE], capture_output=True)
    return (True, "ok") if r.returncode == 0 else (False, "nftables table missing")


class FirewallVNF(BaseVNF):

    def __init__(self, vnf_name, config, metrics, mem):
        super().__init__(vnf_name, config, metrics, mem)
        # Worker 0 exports the kernel counters (one exporter per pod, not four).
        if metrics.vnf_name.endswith("-w0"):
            self._nft_packets = Counter(
                "vnf_fw_nft_rule_packets_total",
                "Packets matched per nftables rule category (kernel counters)",
                ["vnf", "rule", "verdict"],
            )
            threading.Thread(target=self._export_loop, daemon=True).start()

    def _export_loop(self):
        last = {}
        while True:
            try:
                cur = read_counters()
                for name, pkts in cur.items():
                    d = pkts - last.get(name, 0)
                    if d <= 0:
                        continue
                    self._nft_packets.labels(vnf=self.vnf_name, rule=name,
                                             verdict=VERDICT[name]).inc(d)
                    if VERDICT[name] == "drop":
                        self.metrics.fw_rules_blocked.labels(vnf=self.vnf_name).inc(d)
                    else:
                        self.metrics.fw_rules_matched.labels(vnf=self.vnf_name).inc(d)
                last = cur
                with open("/proc/sys/net/netfilter/nf_conntrack_count") as f:
                    self.metrics.fw_active_connections.labels(vnf=self.vnf_name).set(int(f.read()))
            except Exception as e:
                log.warning(f"nft counter export failed: {e}")
            time.sleep(COUNTER_POLL_S)

    def get_flow_key(self, message: dict) -> tuple:
        return (message.get("gateway_id", "unknown"), message.get("sensor_id", "unknown"),
                message.get("type", "unknown"), message.get("sfc_target", "unknown"))

    def process(self, message: dict) -> Optional[dict]:
        # The kernel already accepted this packet; nothing is re-checked here.
        message["fw_passed"] = True
        message["fw_engine"] = "nftables"
        message["fw_timestamp"] = time.time()
        return message


def build_config(chain: str) -> dict:
    return {
        "kafka": {"bootstrap_servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "")},
        "transport": {
            "udp_input_ports": [P.sensor_port(t) for t in P.ALL_SENSOR_TYPES],
            "kernel_rx_timestamp": True,
            "record_source_port": True,     # NAT sends from this private port
            "udp_output_host": os.environ.get("NEXT_HOP_HOST", "dpi-svc.vnf.svc.cluster.local"),
            "udp_output_port": int(os.environ.get("NEXT_HOP_PORT", "9001")),
        },
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    chain = os.environ.get("SFC_CHAIN", "sfc1")
    load_ruleset(chain, os.environ.get("FW_PROFILE", "medium"))
    add_health_check(nft_health)
    FirewallVNF.run(vnf_name=os.environ.get("VNF_NAME", "firewall-1"), config=build_config(chain))
