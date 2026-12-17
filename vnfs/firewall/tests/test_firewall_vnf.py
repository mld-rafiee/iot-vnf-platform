"""
test_firewall_vnf.py - Run the real firewall VNF (main.py) in a private network
namespace and check the whole path with real packets:

  sender --UDP--> [nftables] --> firewall VNF --UDP--> receiver (stands in for DPI)

    sudo unshare -n python3 vnfs/firewall/tests/test_firewall_vnf.py

Checks: health 200, accepted packets forwarded with an nftables hop and a
per-message delay, dropped packets never reach Python, Prometheus shows the
kernel counters and the input queue depth, and the pod exits if nft cannot load the ruleset.
"""

import fcntl
import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
FW = os.path.dirname(HERE)
SHARED = os.path.join(FW, "..", "shared")
sys.path[:0] = [SHARED]
import iot_ports as P  # noqa: E402

ENV = dict(os.environ, PYTHONPATH=f"{FW}:{SHARED}", SFC_CHAIN="sfc1", VNF_NAME="firewall-1",
           NEXT_HOP_HOST="127.0.0.1", NEXT_HOP_PORT="9001", TZ="Europe/Oslo", PYTHONUNBUFFERED="1")


def lo_up():
    fcntl.ioctl(socket.socket(), 0x8914, struct.pack("16sh", b"lo", 0x1 | 0x40))


def http(url):
    try:
        with urllib.request.urlopen(url, timeout=2) as r:
            return r.status, r.read().decode()
    except Exception as e:
        return getattr(e, "code", 0), ""


def send(gw_port, sensor, n):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("127.0.0.1", gw_port))
    for i in range(n):
        msg = {"sensor_id": f"t-{i}", "type": sensor, "gateway_id": "x", "timestamp": time.time()}
        s.sendto(json.dumps(msg).encode(), ("127.0.0.1", P.sensor_port(sensor)))
        time.sleep(0.001)
    s.close()


def main():
    lo_up()
    results = {}

    # 1. No fallback: a failing nft must stop the VNF.
    fake = tempfile.mkdtemp()
    with open(f"{fake}/nft", "w") as f:
        f.write("#!/bin/sh\necho 'Error: Operation not permitted' >&2\nexit 1\n")
    os.chmod(f"{fake}/nft", 0o755)
    r = subprocess.run([sys.executable, f"{FW}/main.py"], env=dict(ENV, PATH=f"{fake}:{ENV['PATH']}"),
                       capture_output=True, text=True, timeout=30)
    results["exits when nft -f fails"] = r.returncode == 1 and "refusing to start" in r.stderr

    # 2. The real thing.
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)   # test reads only after sending
    rx.bind(("127.0.0.1", 9001))
    rx.settimeout(0.5)
    proc = subprocess.Popen([sys.executable, f"{FW}/main.py"], env=ENV,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        for _ in range(60):
            if http("http://127.0.0.1:8010/health")[0] == 200:
                break
            time.sleep(0.5)
        results["health 200 with nftables loaded"] = http("http://127.0.0.1:8010/health")[0] == 200

        send(P.device_source_port("gw-02", 3), "temperature", 200)   # campus gw: zone allow
        send(P.device_source_port("gw-41", 3), "temperature", 50)    # blocked gateway
        send(P.device_source_port("gw-02", 3), "latency", 50)        # sfc2 type on sfc1
        send(10000, "temperature", 50)                               # no gateway

        got = []
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                got.append(json.loads(rx.recv(65535)))
            except socket.timeout:
                if len(got) >= 200:
                    break
        delays = sorted(h["send_ts"] - h["recv_ts"] for m in got for h in m["sfc_hops"])
        print(f"  forwarded: {len(got)} (sent 200 allowed + 150 to be dropped)")
        results["200 accepted packets forwarded, 0 dropped ones"] = len(got) == 200
        results["every forwarded message has fw_engine=nftables"] = all(m.get("fw_engine") == "nftables" for m in got)
        results["per-message delay present and positive"] = bool(delays) and delays[0] > 0
        if delays:
            print(f"  delay kernel-rx -> send: median {delays[len(delays)//2]*1e6:.0f} us, "
                  f"p99 {delays[int(len(delays)*0.99)]*1e6:.0f} us")

        time.sleep(6)   # one counter export cycle
        tot = {}
        for port in (8000, 8001, 8002, 8003):
            for l in http(f"http://127.0.0.1:{port}/metrics")[1].splitlines():
                for k in ("vnf_packets_ingress_total", "vnf_packets_egress_total"):
                    if l.startswith(k + "{"):
                        tot[k] = tot.get(k, 0) + float(l.split()[-1])
        print(f"  VNF python counters (all workers): {tot}")
        body = http("http://127.0.0.1:8000/metrics")[1]
        lines = [l for l in body.splitlines() if l.startswith("vnf_fw_nft_rule_packets_total")]
        print("  " + "\n  ".join(lines))

        qd = [l for l in body.splitlines() if l.startswith("vnf_queue_depth{")]
        print("  " + ("\n  ".join(qd) or "no vnf_queue_depth"))
        results["Prometheus: vnf_queue_depth reported by worker 0"] = \
            len(qd) == 1 and float(qd[0].split()[-1]) >= 0
        removed = ("vnf_throughput_mbps", "vnf_cpu_utilization_percent", "vnf_packet_loss_ratio",
                   "vnf_network_outage_total")
        results["Prometheus: removed metrics are gone"] = not any(r in body for r in removed)

        def val(rule):
            for l in lines:
                if f'rule="{rule}"' in l:
                    return float(l.split()[-1])
            return 0.0
        results["Prometheus: threat_block=50, wrong_chain=50, default_deny=50, zone_allow=200"] = \
            (val("threat_block"), val("wrong_chain"), val("default_deny"), val("zone_allow")) == (50, 50, 50, 200)
    finally:
        proc.terminate()
        out = proc.communicate(timeout=20)[0]
        print("  log: " + next((l for l in out.splitlines() if "ruleset loaded" in l), "no load line"))
        errs = [l for l in out.splitlines() if "ERROR" in l or "Traceback" in l]
        print(f"  VNF log errors: {len(errs)}" + ("".join("\n    " + e for e in errs[:5])))

    for k, v in results.items():
        print(f"  [{'ok' if v else 'FAIL'}] {k}")
    ok = all(results.values())
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
