"""
IoT Gateway — one instance per software gateway.

Uses multiprocessing to bypass Python GIL:
each producer process gets its own CPU core.

Devices are timed by one event scheduler per gateway (a priority queue of
"next reading time" per device), not one thread per device. Each device keeps
its own rate, sensor type, source port and reading model. With 1,000 threads,
the gateway process spent most of its CPU in the kernel (waking threads and
handing over the Python lock), which starved the producers.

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
import heapq
import json
import logging
import multiprocessing
import os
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

_BUFFER_SIZE = 1_000_000                 # readings the gateway queue may hold
_CHUNK = 200                             # readings per queue item (fewer queue operations)
_CHUNK_MAX_WAIT = 0.01                   # send a partial chunk after 10 ms

_SENSOR_DISTRIBUTION = [
    (EnvironmentalSensor, 0.4),
    (IndustrialSensor, 0.3),
    (NetworkSensor, 0.3),
]

# Chains that receive traffic, e.g. "sfc1,sfc2" (set by the Helm chart from
# chains.<chain>.enabled). Devices of a switched-off chain are not created, so
# the other chain gets the same traffic as when both chains run.
ENABLED_CHAINS = {c.strip() for c in os.environ.get("SIM_CHAINS", "sfc1,sfc2").split(",") if c.strip()}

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
        chain = "sfc1" if sensor.kafka_topic_key == "sfc1_ingress" else "sfc2"
        if chain not in ENABLED_CHAINS:
            continue      # its chain is switched off; the port index stays unused
        sensor.rate = random.choice(rates)
        sensor.source_port = P.device_source_port(gateway_id, idx)
        devices.append(sensor)
    return devices


def _device_scheduler(devices: list, queue: multiprocessing.Queue, stop_event, stats: dict):
    """
    Emit every device's readings at its own rate from one thread.

    A heap holds (next_due_time, device_index). The loop pops every device that
    is due, emits its reading, and schedules its next one at due + 1/rate
    (absolute times, so rates do not drift). Readings go to the producers in
    chunks of _CHUNK. If the queue is full, the readings of that chunk are
    counted as dropped at the gateway (uplink congestion) and not built.
    """
    start = time.monotonic()
    # Spread the first readings over one interval so devices are not in phase.
    heap = [(start + random.random() / d.rate, i) for i, d in enumerate(devices)]
    heapq.heapify(heap)
    chunk, chunk_start = [], time.monotonic()
    full = False                         # queue was full at the last put

    def flush():
        nonlocal chunk, chunk_start, full
        if chunk:
            try:
                queue.put_nowait(chunk)
                stats["queued"] += len(chunk)
                full = False
            except Exception:            # queue.Full
                stats["dropped"] += len(chunk)
                full = True
        chunk, chunk_start = [], time.monotonic()

    while not stop_event.is_set():
        now = time.monotonic()
        while heap and heap[0][0] <= now:
            due, i = heapq.heappop(heap)
            d = devices[i]
            if full:
                stats["dropped"] += 1          # do not build a reading that cannot be sent
                if len(chunk) == 0 and now - chunk_start >= _CHUNK_MAX_WAIT:
                    full = queue.full()        # re-check about every 10 ms
                    chunk_start = now
            else:
                chunk.append((d.source_port, d.generate()))
                if len(chunk) >= _CHUNK:
                    flush()
            stats["due"] += 1
            nxt = due + 1.0 / d.rate
            if nxt < now - 1.0:                # fell >1 s behind: skip, do not burst
                stats["late_skipped"] += 1
                nxt = now + 1.0 / d.rate
            heapq.heappush(heap, (nxt, i))
        if chunk and time.monotonic() - chunk_start >= _CHUNK_MAX_WAIT:
            flush()
        wait = (heap[0][0] - time.monotonic()) if heap else 0.01
        if wait > 0:
            time.sleep(min(wait, _CHUNK_MAX_WAIT))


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
    entry = {c: h for c, h in config["vnf_entry"].items() if c in ENABLED_CHAINS}   # chain -> first-VNF host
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
        kinds = ("blocked_source", "unknown_source", "wrong_chain") if len(entry) > 1 else ("blocked_source", "unknown_source")
        kind = random.choice(kinds)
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
        # Bounded local buffer, like a real gateway's store-and-forward queue.
        # Measured with Kafka unreachable (204-byte readings): 500,000 messages
        # took ~220 MB per producer; 4 producers plus the gateway queue went
        # over the pod's 1.5 GiB limit and the kernel killed the gateway on
        # 2026-12-10. 100,000 messages take ~50 MB, so ~200 MB for all four.
        # When the buffer is full, readings are dropped and counted.
        "queue.buffering.max.messages": 100000,
        "queue.buffering.max.kbytes": 32768,
    })

    # Readings Kafka did not get: buffer full (dropped here) or delivery
    # failed later (for example timed out while Kafka was unreachable).
    kafka_lost = collections.Counter()

    def on_delivery(err, _msg):
        if err is not None:
            kafka_lost["delivery_failed"] += 1

    total_bytes = 0
    udp_errors = 0
    hostile_sent = collections.Counter()
    last_report = time.time()
    window_bytes = 0
    window_start = time.time()

    while not stop_event.is_set():
        batch = []
        while len(batch) < batch_size:
            try:
                batch.extend(queue.get_nowait())      # one chunk of readings
            except Exception:
                break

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
                producer.produce(topics["raw"], key=msg_key, value=msg_value,
                                 on_delivery=on_delivery)
            except BufferError:
                kafka_lost["buffer_full"] += 1
            except Exception as e:
                kafka_lost["other"] += 1
                if kafka_lost["other"] % 10000 == 1:
                    log.error(f"Kafka error ({kafka_lost['other']} so far): {e!r}")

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
                f"Queue: ~{queue.qsize() * _CHUNK} | "
                f"hostile sent: {dict(hostile_sent)} | UDP errors: {udp_errors} | "
                f"Kafka lost: {dict(kafka_lost)}"
            )
            total_bytes = 0
            last_report = now

    producer.flush()


class Gateway:

    def _exit_if_broken(self, scheduler, producers):
        """Exit the gateway if its scheduler thread or a producer process died.

        A dead producer stops a quarter of the traffic; a dead scheduler stops
        all of it. Either way the gateway exits; main.py sees that and exits
        too, so Kubernetes restarts the pod. The producers are killed first:
        they are non-daemon children, and exiting while they run would block.
        """
        dead = [p for p in producers if not p.is_alive()]
        if scheduler.is_alive() and not dead:
            return
        for p in dead:
            log.error(f"[{self.gateway_id}] Producer PID {p.pid} exited with code {p.exitcode}")
        if not scheduler.is_alive():
            log.error(f"[{self.gateway_id}] Device scheduler thread stopped")
        for p in producers:
            if p.is_alive():
                p.kill()
        os._exit(1)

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

        # Shared queue between the device scheduler and the producer processes.
        # Items are chunks of up to _CHUNK readings.
        queue = multiprocessing.Queue(maxsize=_BUFFER_SIZE // _CHUNK)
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
        thread_stop = threading.Event()
        stats = collections.Counter()
        scheduler = threading.Thread(
            target=_device_scheduler,
            args=(devices, queue, thread_stop, stats),
            daemon=True,
        )
        scheduler.start()

        expected = sum(d.rate for d in devices)
        log.info(f"[{self.gateway_id}] All {len(devices)} devices started "
                 f"(one scheduler; configured {expected:,.0f} readings/s)")

        report = self.config["logging"]["report_interval_seconds"]
        try:
            last, prev = time.time(), collections.Counter()
            while True:
                time.sleep(report)
                now = time.time()
                cur = collections.Counter(stats)
                dt = now - last
                d = {k: (cur[k] - prev[k]) / dt for k in ("due", "queued", "dropped", "late_skipped")}
                log.info(
                    f"[{self.gateway_id}] devices: {d['due']:,.0f}/s due "
                    f"(configured {expected:,.0f}/s), {d['queued']:,.0f}/s queued, "
                    f"{d['dropped']:,.0f}/s dropped at gateway (queue full), "
                    f"{d['late_skipped']:,.0f}/s skipped late"
                )
                last, prev = now, cur
                self._exit_if_broken(scheduler, producers)
        except KeyboardInterrupt:
            log.info(f"[{self.gateway_id}] Stopping...")
            thread_stop.set()
            stop_event.set()
            for p in producers:
                p.join(timeout=5)
