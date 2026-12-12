"""Print N egress messages (JSON lines) shaped like the IoT server's output.

Usage: python make_messages.py <chain sfc1|sfc2> <n>
Messages are 10 ms apart in event time, with three VNF hops of known delay.
"""
import json
import sys

BASE = 1_800_000_000.0
chain, n = sys.argv[1], int(sys.argv[2])
for i in range(n):
    tx = BASE + i / 100
    hops, t = [], tx
    for vnf, transit, proc in (("firewall", 0.002, 0.001), ("dpi", 0.003, 0.004), ("nat", 0.001, 0.0005)):
        recv = t + transit
        hops.append({"vnf": vnf, "recv_ts": recv, "send_ts": recv + proc, "processing_delay": proc})
        t = recv + proc
    rx = t + 0.010
    print(json.dumps({"sensor_id": f"s{i % 7}", "type": ["temperature", "humidity"][i % 2],
                      "gateway_id": "gw-01", "sfc_target": chain, "value": 21.5,
                      "timestamp": tx - 1.0, "tx_ts": tx, "server_recv_ts": rx,
                      "chain_delay_s": rx - tx, "e2e_delay_s": rx - tx + 1.0, "sfc_hops": hops}))
