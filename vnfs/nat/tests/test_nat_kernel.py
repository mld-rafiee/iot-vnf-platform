"""
test_nat_kernel.py - Real kernel NAT, real packets, in a private network namespace:

  sender (stands in for DPI) --UDP--> NAT VNF --[nftables masquerade]--> receiver / server

    sudo unshare -n python3 vnfs/nat/tests/test_nat_kernel.py

Phase A (plain receiver on the server port): every device flow arrives from a
port inside the NAT pool, one distinct pool port per device, and conntrack
lists the mappings. Phase B: the real server receives every message.
Also: the VNF exits if nft cannot load the ruleset.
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
NAT = os.path.dirname(HERE)
ROOT = os.path.abspath(os.path.join(NAT, "..", ".."))
SHARED = f"{ROOT}/vnfs/shared"
sys.path.insert(0, SHARED)
import iot_ports as P   # noqa: E402

DEVICES = [P.device_source_port(f"gw-{g}", i) for g in (21, 22) for i in range(100)]   # 200 private ports
POOL = (10000, 19999)
ENV = dict(os.environ, PYTHONPATH=SHARED, SERVER_HOST="127.0.0.1", SERVER_PORT="9100", NAT_ADDRESS="127.0.0.1",
           NAT_POOL_START=str(POOL[0]), NAT_POOL_END=str(POOL[1]), PYTHONUNBUFFERED="1")


def lo_up():
    fcntl.ioctl(socket.socket(), 0x8914, struct.pack("16sh", b"lo", 0x1 | 0x40))


def wait_health():
    for _ in range(60):
        try:
            if urllib.request.urlopen("http://127.0.0.1:8010/health", timeout=1).status == 200:
                return True
        except Exception:
            time.sleep(0.5)
    return False


def send_all(rounds):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    n = 0
    for r in range(rounds):
        for sp in DEVICES:
            m = {"sensor_id": f"d{sp}", "type": "latency", "gateway_id": "gw", "sfc_target": "sfc2",
                 "timestamp": time.time(), "src_port": sp, "round": r}
            s.sendto(json.dumps(m).encode(), ("127.0.0.1", 9004)); n += 1
            time.sleep(0.0005)
    return n


def main():
    lo_up()
    res = {}

    fake = tempfile.mkdtemp()
    with open(f"{fake}/nft", "w") as f:
        f.write("#!/bin/sh\necho 'Error: Operation not permitted' >&2\nexit 1\n")
    os.chmod(f"{fake}/nft", 0o755)
    r = subprocess.run([sys.executable, f"{NAT}/main.py"], env=dict(ENV, PATH=f"{fake}:{ENV['PATH']}"),
                       capture_output=True, text=True, timeout=30)
    res["exits when nft -f fails"] = r.returncode == 1 and "refusing to start" in r.stderr

    # Phase A: plain receiver sees the translated source ports
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 << 20)
    rx.bind(("127.0.0.1", 9100)); rx.settimeout(0.5)
    nat = subprocess.Popen([sys.executable, f"{NAT}/main.py"], env=ENV,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        res["NAT health 200 with nftables loaded"] = wait_health()
        sent = send_all(3)
        got = []
        while True:
            try:
                data, addr = rx.recvfrom(65535)
                got.append((json.loads(data), addr))
            except socket.timeout:
                break
        pub_of = {}
        for m, addr in got:
            pub_of.setdefault(m["src_port"], set()).add(addr[1])
        all_pub = [p for s in pub_of.values() for p in s]
        res[f"all {sent} messages delivered (got {len(got)})"] = len(got) == sent
        res["every source port translated into the pool 10000-19999"] = \
            all(POOL[0] <= p <= POOL[1] for p in all_pub) and not any(p in DEVICES for p in all_pub)
        res["one stable pool port per device flow, none shared"] = \
            all(len(s) == 1 for s in pub_of.values()) and len(set(all_pub)) == len(DEVICES)
        ct = subprocess.run(["conntrack", "-L", "-p", "udp", "--dport", "9100"],
                            capture_output=True, text=True).stdout.splitlines()
        print(f"  conntrack mappings: {len(ct)}; example:\n    {ct[0] if ct else '-'}")
        res["conntrack holds one mapping per device"] = len(ct) == len(DEVICES)
        time.sleep(6)
        body = urllib.request.urlopen("http://127.0.0.1:8000/metrics", timeout=2).read().decode()
        used = [l for l in body.splitlines() if l.startswith("vnf_nat_port_pool_used{")]
        print("  " + (used[0] if used else "no pool metric"))
        res["Prometheus pool usage = 200"] = bool(used) and float(used[0].split()[-1]) == len(DEVICES)
        d = sorted(h["send_ts"] - h["recv_ts"] for m, _ in got for h in m["sfc_hops"])
        if d:
            print(f"  NAT per-message delay: median {d[len(d)//2]*1e6:.0f} us")
    finally:
        rx.close()

    # Phase B: the real server receives everything (no Kafka here; it only queues)
    srv = subprocess.Popen([sys.executable, f"{ROOT}/server/main.py"],
                           env=dict(ENV, WORKERS="1", METRICS_PORT="8100", KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:1", AES_KEY_HEX="00" * 32),
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)
    sent = send_all(1)
    time.sleep(2)
    body = urllib.request.urlopen("http://127.0.0.1:8100/metrics", timeout=2).read().decode()
    rcv = sum(float(l.split()[-1]) for l in body.splitlines() if l.startswith("server_messages_received_total{"))
    e2e = [l for l in body.splitlines() if l.startswith("server_e2e_delay_seconds_count")]
    print(f"  server received {rcv:.0f} of {sent}; {e2e[0] if e2e else ''}")
    res["server receives every translated message"] = rcv == sent
    srv.terminate(); nat.terminate(); nat.wait(20)

    for k, v in res.items():
        print(f"  [{'ok' if v else 'FAIL'}] {k}")
    ok = all(res.values())
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
