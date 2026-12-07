"""
IoT Gateway — one instance per software gateway.

Uses multiprocessing to bypass Python GIL:
each producer process gets its own CPU core.

Network path (like real devices): every reading is sent as a UDP packet
straight to the first VNF of its chain (firewall-1 or firewall-2). Identity is
in the UDP header (vnfs/shared/iot_ports.py): source port = this gateway's
port block + device index, destination port = sensor type.
A copy of every legitimate reading goes to Kafka `iot-raw` (ground truth for
the data platform). A small configurable share of hostile packets (blocked
sources, unknown sources, wrong-chain traffic) is mixed in, so the firewall
rules see real traffic to drop; hostile packets are not written to iot-raw.
"""
import collections
import json
import logging
import multiprocessing
import random
import resource
import socket
import threading
import time

from confluent_kafka import Producer as ConfluentProducer

from devices import EnvironmentalSensor, IndustrialSensor, NetworkSensor
from nne import NNEBandwidthShaper
import iot_ports as P

log = logging.getLogger(__name__)

_BUFFER_SIZE = 1_000_000

_SENSOR_DISTRIBUTION = [
    (EnvironmentalSensor, 0.4),
    (IndustrialSensor, 0.3),
    (NetworkSensor, 0.3),
]

# Number of parallel producer processes per gateway
# Each gets its own CPU core — bypasses GIL
_NUM_PRODUCERS = 4


def _create_devices(n: int, gateway_id: str, rates: list) -> list:
    if n > P.PORTS_PER_GATEWAY:
        raise ValueError(f"{gateway_id}: {n} devices, but a gateway has only "
                         f"{P.PORTS_PER_GATEWAY} source ports (iot_ports.py)")
    devices = []
    for idx in range(n):
        rand = random.random()
        cumulative = 0
        chosen_class = EnvironmentalSensor
        for cls, weight in _SENSOR_DISTRIBUTION:
            cumulative += weight
            if rand <= cumulative:
                chosen_class = cls
                break
        sensor = chosen_class(gateway_id)
        sensor.rate = random.choice(rates)
        sensor.source_port = P.device_source_port(gateway_id, idx)
        devices.append(sensor)
    return devices


def _device_worker(sensor, queue: multiprocessing.Queue, stop_event):
    interval = 1.0 / sensor.rate
    while not stop_event.is_set():
        message = sensor.generate()
        try:
            queue.put_nowait((sensor.source_port, message))
        except Exception:
            pass  # Drop if queue full
        time.sleep(interval)


def _producer_worker(
    worker_id: int,
    queue: multiprocessing.Queue,
    config: dict,
    stop_event,
):
    """
    One producer process — runs on its own CPU core.
    Reads from shared queue, sends to Kafka.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    )
    log = logging.getLogger(f"producer-{worker_id}")

    bootstrap = config["kafka"]["bootstrap_servers"]
    topics = config["kafka"]["topics"]
    entry = config["vnf_entry"]                       # chain -> first-VNF host
    hostile_frac = float(config.get("hostile_traffic_fraction", 0.0))

    # One socket per device port needs ~1000+ file descriptors per process;
    # the container's default soft limit (often 1024) is too low.
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    log.info(f"open-file limit raised from {soft} to {hard}")

    # Hostile senders use small fixed port pools, so they never grow the socket count.
    blocked_ports = [P.device_source_port(g, i) for g in ("gw-41", "gw-42", "gw-43") for i in range(16)]
    unknown_ports = list(range(10000, 10016))

    # One UDP socket per device source port, created on first use.
    # SO_REUSEPORT lets the 4 producer processes bind the same device port.
    socks = {}

    def sock_for(sport: int) -> socket.socket:
        s = socks.get(sport)
        if s is None:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            s.bind(("0.0.0.0", sport))
            socks[sport] = s
        return s

    # Resolve the firewall Services; refreshed every 30 s.
    dst_ip = {}
    last_resolve = 0.0

    def resolve():
        for chain, host in entry.items():
            try:
                dst_ip[chain] = socket.gethostbyname(host)
            except OSError as e:
                log.error(f"cannot resolve {host}: {e}")

    def hostile_packet(sport, msg):
        """One packet the firewall must drop: (source port, chain, kind)."""
        kind = random.choice(("blocked_source", "unknown_source", "wrong_chain"))
        if kind == "blocked_source":
            return random.choice(blocked_ports), msg["sfc_target"], kind
        if kind == "unknown_source":
            return random.choice(unknown_ports), msg["sfc_target"], kind
        return sport, ("sfc2" if msg["sfc_target"] == "sfc1" else "sfc1"), kind
    batch_size = config["sensor"]["batch_size"]
    report_interval = config["logging"]["report_interval_seconds"]

    nne_cfg = config["nne"]
    shaper = NNEBandwidthShaper(
        csv_path=nne_cfg["csv_path"],
        rate_column=nne_cfg["rate_column"],
        update_interval_seconds=nne_cfg["update_interval_seconds"],
    )

    producer = ConfluentProducer({
        "bootstrap.servers": bootstrap,
        "acks": "1",
        "linger.ms": 50,
        "batch.size": 131072,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 500000,
        "queue.buffering.max.kbytes": 524288,
    })

    total_bytes = 0
    udp_errors = 0
    hostile_sent = collections.Counter()
    last_report = time.time()
    window_bytes = 0
    window_start = time.time()

    while not stop_event.is_set():
        batch = []
        try:
            while len(batch) < batch_size:
                try:
                    msg = queue.get_nowait()
                    batch.append(msg)
                except Exception:
                    break
        except Exception:
            pass

        if not batch:
            time.sleep(0.005)
            continue

        rate_bps = shaper.current_rate_bytes_per_sec() / _NUM_PRODUCERS
        batch_bytes = 0

        if time.time() - last_resolve > 30:
            resolve()
            last_resolve = time.time()

        for sport, msg in batch:
            msg["tx_ts"] = time.time()   # leaves the gateway now (after queueing)
            msg_value = json.dumps(msg).encode("utf-8")
            msg_key = msg["sensor_id"].encode("utf-8")
            batch_bytes += len(msg_value)
            dport = P.sensor_port(msg["type"])

            try:
                sock_for(sport).sendto(msg_value, (dst_ip[msg["sfc_target"]], dport))
            except (KeyError, OSError) as e:
                udp_errors += 1
                if udp_errors % 10000 == 1:
                    log.error(f"UDP send error ({udp_errors} so far): {e!r}")
            try:
                producer.produce(topics["raw"], key=msg_key, value=msg_value)
            except Exception as e:
                log.error(f"Kafka error: {e}")

            if hostile_frac and random.random() < hostile_frac:
                h_sport, h_chain, kind = hostile_packet(sport, msg)
                try:
                    sock_for(h_sport).sendto(msg_value, (dst_ip[h_chain], dport))
                    hostile_sent[kind] += 1
                    batch_bytes += len(msg_value)
                except (KeyError, OSError) as e:
                    udp_errors += 1
                    if udp_errors % 10000 == 1:
                        log.error(f"UDP send error ({udp_errors} so far): {e!r}")

        producer.poll(0)

        # Token bucket rate limiting
        window_bytes += batch_bytes
        window_elapsed = time.time() - window_start
        if window_elapsed > 0:
            current_rate = window_bytes / window_elapsed
            if current_rate > rate_bps:
                sleep_time = (window_bytes / rate_bps) - window_elapsed
                if sleep_time > 0:
                    time.sleep(sleep_time)
        if time.time() - window_start >= 1.0:
            window_bytes = 0
            window_start = time.time()

        total_bytes += batch_bytes
        now = time.time()
        elapsed = now - last_report
        if elapsed >= report_interval:
            rate_mbps = (total_bytes * 8) / (elapsed * 1_000_000)
            nne_mbps = shaper.current_rate_mbps()
            log.info(
                f"TX rate: {rate_mbps:.2f} Mbps | "
                f"NNE target: {nne_mbps:.2f} Mbps | "
                f"Queue: {queue.qsize()} | "
                f"hostile sent: {dict(hostile_sent)} | UDP errors: {udp_errors}"
            )
            total_bytes = 0
            last_report = now

    producer.flush()


class Gateway:

    def __init__(self, gateway_id: str, num_devices: int, config: dict):
        self.gateway_id = gateway_id
        self.num_devices = num_devices
        self.config = config
        self._rates = config["sensor"]["rates_per_second"]

    def start(self):
        log.info(
            f"[{self.gateway_id}] Starting {self.num_devices} devices "
            f"with {_NUM_PRODUCERS} producer processes"
        )

        # Shared queue between device threads and producer processes
        queue = multiprocessing.Queue(maxsize=_BUFFER_SIZE)
        stop_event = multiprocessing.Event()

        # Start producer processes (each on its own CPU core)
        producers = []
        for i in range(_NUM_PRODUCERS):
            p = multiprocessing.Process(
                target=_producer_worker,
                args=(i, queue, self.config, stop_event),
            )
            p.start()
            producers.append(p)
            log.info(f"[{self.gateway_id}] Producer process {i} started (PID {p.pid})")

        # Start device threads (share the queue)
        devices = _create_devices(
            self.num_devices, self.gateway_id, self._rates
        )
        threads = []
        thread_stop = threading.Event()
        for sensor in devices:
            t = threading.Thread(
                target=_device_worker,
                args=(sensor, queue, thread_stop),
                daemon=True,
            )
            t.start()
            threads.append(t)

        log.info(f"[{self.gateway_id}] All {len(devices)} devices started")

        try:
            # Keep main process alive
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            log.info(f"[{self.gateway_id}] Stopping...")
            thread_stop.set()
            stop_event.set()
            for p in producers:
                p.join(timeout=5)
