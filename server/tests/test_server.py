"""
test_server.py - SFC1 end of chain with the real VNF code:

  reading -> EncryptionVNF.process -> CompressionVNF.process -> UDP -> server

    unshare -n python3 server/tests/test_server.py      (root, private namespace)

Checks: the server restores the exact plaintext reading, rejects a tampered
ciphertext (GCM tag), and receives every message over UDP.
"""

import fcntl
import json
import os
import secrets
import socket
import struct
import subprocess
import sys
import time
import urllib.request
from unittest.mock import MagicMock

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
KEY = secrets.token_hex(32)
os.environ["AES_KEY_HEX"] = KEY
sys.path[:0] = [f"{ROOT}/vnfs/shared", f"{ROOT}/server"]


def load(name, path):
    import importlib.util
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m


enc_mod = load("enc_main", f"{ROOT}/vnfs/encryption/main.py")
comp_mod = load("comp_main", f"{ROOT}/vnfs/compression/main.py")
srv = load("srv_main", f"{ROOT}/server/main.py")

enc = enc_mod.EncryptionVNF("encryption", enc_mod.build_config(), MagicMock(), MagicMock())
comp = comp_mod.CompressionVNF("compression", comp_mod.build_config(), MagicMock(), MagicMock())
aes = srv.AESGCM(bytes.fromhex(KEY))


def reading(i):
    return {"sensor_id": f"env-gw-01-{i:04d}-temperature", "name": "Temperature", "type": "temperature",
            "unit": "C", "value": 20.0 + i / 100, "timestamp": time.time(), "tx_ts": time.time(),
            "gateway_id": "gw-01", "sfc_target": "sfc1", "src_port": 20000 + i,
            "sfc_hops": [{"vnf": "firewall-1", "recv_ts": 1.0, "send_ts": 1.1}]}


def through_chain(m):
    e = enc.process(json.loads(json.dumps(m)))
    e["sfc_hops"].append({"vnf": "compression", "recv_ts": 2.0})
    return comp.process(e)


def main():
    res = {}
    orig = reading(7)
    out = srv.decode_sfc1(through_chain(orig), aes)
    same = all(out[k] == orig[k] for k in ("sensor_id", "type", "unit", "value", "timestamp", "gateway_id"))
    res["decoded reading equals the original plaintext"] = same and out.get("decrypted") is True
    res["hop list includes compression"] = [h["vnf"] for h in out["sfc_hops"]][-1] == "compression"

    bad = through_chain(reading(8))
    inner = json.loads(srv.brotli.decompress(srv.base64.b64decode(bad["payload_compressed"])))
    inner["value"] = ("00" if inner["value"][:2] != "00" else "11") + inner["value"][2:]
    bad["payload_compressed"] = srv.base64.b64encode(srv.brotli.compress(json.dumps(inner).encode())).decode()
    try:
        srv.decode_sfc1(bad, aes); res["tampered ciphertext rejected"] = False
    except srv.InvalidTag:
        res["tampered ciphertext rejected"] = True

    # Over UDP to the real server process
    fcntl.ioctl(socket.socket(), 0x8914, struct.pack("16sh", b"lo", 0x1 | 0x40))
    p = subprocess.Popen([sys.executable, f"{ROOT}/server/main.py"],
                         env=dict(os.environ, WORKERS="1", METRICS_PORT="8100",
                                  KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:1"),
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    for i in range(500):
        s.sendto(json.dumps(through_chain(reading(i))).encode(), ("127.0.0.1", 9100))
    for _ in range(10):
        s.sendto(json.dumps(bad).encode(), ("127.0.0.1", 9100))
    time.sleep(2)
    body = urllib.request.urlopen("http://127.0.0.1:8100/metrics", timeout=2).read().decode()
    def val(prefix):
        return sum(float(l.split()[-1]) for l in body.splitlines() if l.startswith(prefix))
    rx, tag = val('server_messages_received_total{sfc="sfc1"}'), val('server_messages_invalid_total{reason="auth_tag_failed"}')
    print(f"  server: sfc1 received {rx:.0f} of 500, rejected (bad tag) {tag:.0f} of 10, "
          f"chain-delay samples {val('server_chain_delay_seconds_count'):.0f}")
    res["server receives all 500 and rejects the 10 tampered"] = rx == 500 and tag == 10
    p.terminate()

    for k, v in res.items():
        print(f"  [{'ok' if v else 'FAIL'}] {k}")
    ok = all(res.values())
    print("RESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
