"""
IoT server - where the service chains end, and the front door of the data
platform:

  SFC2:  ... -> NAT  --UDP-->  server  --> Kafka sfc2-egress
  SFC1:  ... -> COMP --UDP-->  server  --> Kafka sfc1-egress   (next step)

For every message it records:
  server_recv_ts   kernel receive time
  e2e_delay_s      server_recv_ts - device timestamp (node clocks via NTP)
  observed_src     source address:port as the server sees it; for SFC2 this
                   is the NAT's translated address and pool port
and publishes it to the egress topic of its chain.

Workers: N processes each bind the same UDP port with SO_REUSEPORT; the
kernel spreads flows across them. Metrics: one Prometheus port per worker.
"""

import json
import logging
import multiprocessing
import os
import socket
import struct
import time

from confluent_kafka import Producer
from prometheus_client import Counter, Histogram, start_http_server

log = logging.getLogger("iot-server")

PORT = int(os.environ.get("SERVER_PORT", "9100"))
WORKERS = int(os.environ.get("WORKERS", "2"))
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8000"))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS",
                           "iot-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092")
TOPICS = {"sfc1": os.environ.get("SFC1_TOPIC", "sfc1-egress"),
          "sfc2": os.environ.get("SFC2_TOPIC", "sfc2-egress")}
SO_TIMESTAMPNS = getattr(socket, "SO_TIMESTAMPNS", 35)
DELAY_BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)


def worker(wid: int):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s w%(wid)s %(message)s")
    lg = logging.LoggerAdapter(log, {"wid": wid})
    start_http_server(METRICS_PORT + wid)
    m_rx = Counter("server_messages_received_total", "Messages received", ["sfc"])
    m_bad = Counter("server_messages_invalid_total", "Messages that could not be decoded", ["reason"])
    m_e2e = Histogram("server_e2e_delay_seconds", "Device timestamp to server receive", ["sfc"],
                      buckets=DELAY_BUCKETS)

    sk = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sk.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    sk.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)
    sk.setsockopt(socket.SOL_SOCKET, SO_TIMESTAMPNS, 1)
    sk.bind(("0.0.0.0", PORT))
    prod = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "1", "linger.ms": 50,
                     "compression.type": "lz4", "queue.buffering.max.messages": 500000})
    lg.info(f"listening on udp/{PORT}, publishing to {TOPICS}")

    n = 0
    while True:
        data, anc, _, addr = sk.recvmsg(65535, socket.CMSG_SPACE(16))
        rx = time.time()
        for lvl, typ, c in anc:
            if lvl == socket.SOL_SOCKET and typ == SO_TIMESTAMPNS:
                sec, nsec = struct.unpack("ll", c[:16]); rx = sec + nsec / 1e9
        try:
            msg = json.loads(data)
            sfc = msg["sfc_target"]
            topic = TOPICS[sfc]
        except Exception:
            m_bad.labels(reason="decode").inc()
            continue
        msg["server_recv_ts"] = rx
        msg["observed_src"] = f"{addr[0]}:{addr[1]}"
        if isinstance(msg.get("timestamp"), (int, float)):
            msg["e2e_delay_s"] = rx - msg["timestamp"]
            m_e2e.labels(sfc=sfc).observe(msg["e2e_delay_s"])
        m_rx.labels(sfc=sfc).inc()
        try:
            prod.produce(topic, key=msg.get("sensor_id", "").encode(), value=json.dumps(msg).encode())
        except BufferError:
            prod.poll(0.1)
            m_bad.labels(reason="kafka_queue_full").inc()
        n += 1
        if n % 1000 == 0:
            prod.poll(0)


if __name__ == "__main__":
    procs = [multiprocessing.Process(target=worker, args=(i,), daemon=True) for i in range(WORKERS)]
    for p in procs:
        p.start()
    while all(p.is_alive() for p in procs):
        time.sleep(2)
    raise SystemExit("a server worker died")   # let Kubernetes restart the pod
