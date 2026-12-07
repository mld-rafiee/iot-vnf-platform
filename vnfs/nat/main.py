"""
NAT VNF - last VNF of SFC2:  DPI -> [NAT] -> server

Translation is done by the Linux kernel (nftables NAT + conntrack), like a
real NAT gateway or carrier-grade NAT (NAPT, RFC 3022):
  - The NAT process sends each message to the server from the device's
    private source port (carried from the firewall as `src_port`).
  - An nftables `snat to <NAT address>:<pool>` rule in postrouting rewrites
    the source of every new flow to a free port from the pool, and
    conntrack keeps the mapping for the flow's lifetime (UDP timeout).
  - When the pool is exhausted, the kernel cannot create a mapping and the
    packet is dropped, as on a real NAT.
  - The server sees the translated source (NAT address : pool port).
If the ruleset cannot be loaded, the pod exits. There is no Python fallback.

Python records the per-message delay and exports the kernel's NAT state
(translated packets, active mappings, pool usage) to Prometheus.
"""

import logging
import os
import resource
import socket
import subprocess
import sys
import threading
import time
from typing import Optional

from base_vnf import BaseVNF, add_health_check

log = logging.getLogger(__name__)

TABLE = "vnf_nat"
RULESET_PATH = "/tmp/nat.nft"
POLL_S = 5.0

SERVER_HOST = os.environ.get("SERVER_HOST", "iot-server-svc.ingest.svc.cluster.local")
SERVER_PORT = int(os.environ.get("SERVER_PORT", "9100"))
POOL_START = int(os.environ.get("NAT_POOL_START", "10000"))
POOL_END = int(os.environ.get("NAT_POOL_END", "19999"))
# The NAT's (public) address: the pod IP, from the Downward API.
NAT_ADDRESS = os.environ.get("NAT_ADDRESS") or socket.gethostbyname(socket.gethostname())


def ruleset() -> str:
    return f"""table ip {TABLE}
delete table ip {TABLE}
table ip {TABLE} {{
    counter snat_packets {{ }}
    chain postrouting {{
        type nat hook postrouting priority srcnat; policy accept;
        udp dport {SERVER_PORT} counter name snat_packets snat ip to {NAT_ADDRESS}:{POOL_START}-{POOL_END}
    }}
}}
"""


def load_ruleset():
    with open(RULESET_PATH, "w") as f:
        f.write(ruleset())
    r = subprocess.run(["nft", "-f", RULESET_PATH], capture_output=True, text=True)
    if r.returncode != 0:
        log.critical(f"nft -f failed, refusing to start without kernel NAT:\n{r.stderr}")
        sys.exit(1)
    log.info(f"nftables NAT loaded: udp to :{SERVER_PORT} -> snat to {NAT_ADDRESS}, pool "
             f"{POOL_START}-{POOL_END} ({POOL_END - POOL_START + 1} ports)")


def nat_health():
    r = subprocess.run(["nft", "list", "table", "ip", TABLE], capture_output=True)
    return (True, "ok") if r.returncode == 0 else (False, "nftables NAT table missing")


def snat_packets() -> int:
    out = subprocess.run(["nft", "list", "counter", "ip", TABLE, "snat_packets"],
                         capture_output=True, text=True, check=True).stdout
    return int(out.split("packets")[1].split()[0])


def active_mappings() -> list:
    """Translated source ports of the live NAT flows (from conntrack)."""
    out = subprocess.run(["conntrack", "-L", "-p", "udp", "--dport", str(SERVER_PORT)],
                         capture_output=True, text=True).stdout
    ports = []
    for line in out.splitlines():
        # original tuple ... sport=<private> dport=9100 | reply tuple ... dport=<public>
        f = [t for t in line.split() if t.startswith("dport=")]
        if len(f) >= 2:
            ports.append(int(f[1].split("=")[1]))
    return ports


class NATVNF(BaseVNF):

    def __init__(self, vnf_name, config, metrics, mem):
        super().__init__(vnf_name, config, metrics, mem)
        if metrics.vnf_name.endswith("-w0"):
            threading.Thread(target=self._export_loop, daemon=True).start()

    def _export_loop(self):
        while True:
            try:
                ports = active_mappings()
                in_pool = [p for p in ports if POOL_START <= p <= POOL_END]
                self.metrics.nat_translations_active.labels(vnf=self.vnf_name).set(len(ports))
                self.metrics.nat_port_pool_used.labels(vnf=self.vnf_name).set(len(set(in_pool)))
            except Exception as e:
                log.warning(f"NAT state export failed: {e}")
            time.sleep(POLL_S)

    def get_flow_key(self, message: dict) -> tuple:
        return (message.get("gateway_id", "unknown"), message.get("src_port", 0))

    def process(self, message: dict) -> Optional[dict]:
        if "src_port" not in message:
            return None            # no private source to translate (counted as filtered)
        message["nat_engine"] = "nftables"
        message["nat_timestamp"] = time.time()
        return message


def build_config() -> dict:
    return {
        "kafka": {"bootstrap_servers": ""},
        "transport": {
            "udp_input": True,
            "udp_input_port": int(os.environ.get("UDP_INPUT_PORT", "9004")),
            "udp_output_host": SERVER_HOST,
            "udp_output_port": SERVER_PORT,
            "udp_output_source_port_field": "src_port",
        },
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    if not 1024 <= POOL_START <= POOL_END < 20000:
        # Device (private) ports start at 20000 (iot_ports.py). Linux NAT keeps a
        # source port unchanged when it is already inside the pool, so the pool
        # must be disjoint from them or flows would not be visibly translated.
        log.critical("NAT pool must lie in 1024-19999, below the device ports")
        sys.exit(1)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))   # one socket per device port
    load_ruleset()
    add_health_check(nat_health)
    NATVNF.run(vnf_name=os.environ.get("VNF_NAME", "nat"), config=build_config())
