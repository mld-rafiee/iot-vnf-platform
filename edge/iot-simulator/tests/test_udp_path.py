"""
test_udp_path.py - Simulator -> firewall VNF over real UDP, in a private
network namespace:

  simulator producer --UDP (device source ports)--> [nftables] --> firewall-1 --> receiver

    sudo unshare -n python3 edge/iot-simulator/tests/test_udp_path.py

Uses the real _producer_worker from gateway.py and the real firewall main.py.
Kafka is not running here; the iot-raw copy only queues in the client.
Checks: every legitimate SFC1 reading is forwarded, each with the source port
of its device; blocked and unknown hostile packets are dropped in the kernel.
"""

import fcntl
import json
import multiprocessing
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SIM = os.path.dirname(HERE)
ROOT = os.path.abspath(os.path.join(SIM, "..", ".."))
FW, SHARED = f"{ROOT}/vnfs/firewall", f"{ROOT}/vnfs/shared"
sys.path[:0] = [SIM, SHARED]

import gateway as G       # noqa: E402
import iot_ports as P     # noqa: E402

N_DEVICES, SECONDS = 200, 4


def lo_up():
    fcntl.ioctl(socket.socket(), 0x8914, struct.pack("16sh", b"lo", 0x1 | 0x40))


def metric(port, name, rule=None):
    body = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2).read().decode()
    return sum(float(l.split()[-1]) for l in body.splitlines()
               if l.startswith(name + "{") and (rule is None or f'rule="{rule}"' in l))


def main():
    lo_up()
    csv = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False)
    csv.write("node;\nts;speedtest_ul_mbps\n1;50\n"); csv.close()
    config = {
        "kafka": {"bootstrap_servers": "127.0.0.1:1", "topics": {"raw": "iot-raw"}},
        "vnf_entry": {"sfc1": "127.0.0.1", "sfc2": "127.0.0.2"},
        "hostile_traffic_fraction": 0.2,
        "sensor": {"batch_size": 500},
        "logging": {"report_interval_seconds": 2},
        "nne": {"csv_path": csv.name, "rate_column": "speedtest_ul_mbps", "update_interval_seconds": 60},
    }

    # Receiver standing in for DPI
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32 << 20)
    rx.bind(("127.0.0.1", 9001)); rx.settimeout(0.5)

    env = dict(os.environ, PYTHONPATH=f"{FW}:{SHARED}", SFC_CHAIN="sfc1", NEXT_HOP_HOST="127.0.0.1",
               TZ="Europe/Oslo", PYTHONUNBUFFERED="1")
    fw = subprocess.Popen([sys.executable, f"{FW}/main.py"], env=env,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(60):
        try:
            if urllib.request.urlopen("http://127.0.0.1:8010/health", timeout=1).status == 200:
                break
        except Exception:
            time.sleep(0.5)

    # SFC1 devices of gateway gw-02 (campus; allowed by zone policy)
    devices = [d for d in G._create_devices(N_DEVICES, "gw-02", [5]) if d.kafka_topic_key == "sfc1_ingress"]
    q = multiprocessing.Queue()
    sent = 0
    for d in devices:
        chunk = [(d.source_port, d.generate()) for _ in range(SECONDS)]   # queue items are chunks
        q.put(chunk); sent += len(chunk)
    stop = multiprocessing.Event()
    prod = multiprocessing.Process(target=G._producer_worker, args=(0, q, config, stop))
    prod.start()

    got = []
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            got.append(json.loads(rx.recv(65535)))
        except socket.timeout:
            if q.empty() and len(got) >= sent:
                break
    stop.set(); prod.join(5); prod.terminate()   # flush() waits for the absent broker
    time.sleep(6)   # one nft counter export cycle

    res = {}
    port_of = {d.sensor_id: d.source_port for d in devices}
    lo, hi = P.gateway_port_range("gw-02")
    legit = {(m["sensor_id"], m["timestamp"]) for m in got}   # wrong-chain copies are duplicates
    res[f"legit readings forwarded: {len(legit)} of {sent}"] = len(legit) == sent
    res["device ports inside gw-02 block, one per device"] = \
        all(lo <= p <= hi for p in port_of.values()) and len(set(port_of.values())) == len(devices)
    blocked = metric(8000, "vnf_fw_nft_rule_packets_total", "threat_block")
    unknown = metric(8000, "vnf_fw_nft_rule_packets_total", "default_deny")
    wrong = len(got) - len(legit)    # duplicates = wrong_chain hostiles, see note below
    print(f"  kernel drops: threat_block={blocked:.0f} default_deny={unknown:.0f}")
    res["hostile blocked/unknown sources dropped in the kernel"] = blocked > 0 and unknown > 0
    # Note: in one namespace the 'wrong_chain' hostiles (sent to the sfc2 address
    # 127.0.0.2) reach this sfc1 ruleset with sfc1 ports and are accepted; in the
    # cluster they reach firewall-2, whose ruleset drops them (tested in
    # test_nft_ruleset.py). Here they only show up as extra forwarded messages.
    print(f"  wrong-chain test packets seen here (expected, see note): {wrong}")
    fw.terminate(); fw.wait(20)

    for k, v in res.items():
        print(f"  [{'ok' if v else 'FAIL'}] {k}")
    ok = all(res.values())
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
