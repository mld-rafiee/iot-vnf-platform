"""
base_vnf.py — Abstract base class for all VNFs.

Architecture:
  - Entry VNFs (FW1, FW2): consume from Kafka, forward via UDP
  - Middle VNFs (DPI, ENC, COMP, NAT): receive via UDP, forward via UDP or Kafka
  - Exit VNFs (COMP, NAT): receive via UDP, produce to Kafka egress topic

Throughput design:
  Uses multiprocessing (not threading) to bypass Python GIL.
  Each worker process gets its own CPU core, its own Kafka consumer,
  its own UDP socket — same pattern used in the IoT simulator.

  Entry VNFs (Kafka input):
    main process → spawn N worker processes
    each worker process: poll Kafka → process → UDP send

  Middle/exit VNFs (UDP input):
    main process → spawn N worker processes
    each worker: bind UDP port with SO_REUSEPORT → process → UDP/Kafka send

Per-hop SFC timestamping:
  Each VNF adds its own timestamp to the message under sfc_hops[].
  This enables end-to-end SFC chain delay calculation per ETSI TST001
  and PPTMon (Van Tu et al., IEEE TNSM 2021).
"""

import abc
import json
import logging
import multiprocessing
import os
import queue
import signal
import socket
import struct
import threading
import time
import encodings.idna   # pre-import the lazily loaded hostname codec before any fork
import select
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Optional

from confluent_kafka import Consumer, KafkaError, Producer
from prometheus_client import start_http_server

from metrics import VNFMetrics
from vnf_memory import VNFMemoryTracker

log = logging.getLogger(__name__)

# ── Tunable constants ──────────────────────────────────────────────────────────
NUM_WORKERS     = 4        # parallel worker processes (match CPU cores on worker node)
BATCH_SIZE      = 100      # UDP send batch size
BATCH_TIMEOUT   = 0.010    # 10ms batch flush timeout
METRICS_PORT    = 8000     # Prometheus scrape port
HEALTH_PORT     = 8010     # Kubernetes liveness probe port (above metrics ports)
REPORT_INTERVAL = 1.0      # metrics reporting interval (seconds)
UDP_BUFFER_SIZE = 65535    # max datagram size for recvfrom()
UDP_RCVBUF_BYTES = 4 * 1024 * 1024   # requested socket buffer (kernel caps it at net.core.rmem_max)


# ── Health check HTTP server ───────────────────────────────────────────────────

# Health state, set by the parent AFTER the workers are forked
_WORKERS = []
_HEARTBEAT = None
HEARTBEAT_MAX_AGE = 15.0   # seconds without a worker loop iteration => worker is hung


_EXTRA_HEALTH_CHECKS = []


def add_health_check(fn):
    """Register fn() -> (ok, reason). /health and /ready fail while any check fails."""
    _EXTRA_HEALTH_CHECKS.append(fn)


def _set_health_state(workers, heartbeat):
    global _WORKERS, _HEARTBEAT
    _WORKERS, _HEARTBEAT = workers, heartbeat


def _workers_healthy():
    """
    Healthy only if every worker process is alive AND recently completed a loop
    iteration. A pod whose workers are deadlocked or silently dead must NOT
    report healthy (that is how a stuck DPI looked "Ready" for 20 minutes).
    """
    if _HEARTBEAT is None or not _WORKERS:
        return False, "workers not started"
    now = time.time()
    for i, p in enumerate(_WORKERS):
        if not p.is_alive():
            return False, f"worker {i} is dead"
        age = now - _HEARTBEAT[i]
        if age > HEARTBEAT_MAX_AGE:
            return False, f"worker {i} silent for {age:.0f}s"
    for check in _EXTRA_HEALTH_CHECKS:
        ok, why = check()
        if not ok:
            return False, why
    return True, "ok"


class _HealthHandler(BaseHTTPRequestHandler):
    """Minimal HTTP handler for Kubernetes liveness/readiness probes."""

    def do_GET(self):
        if self.path in ("/health", "/ready"):
            ok, why = _workers_healthy()
            self.send_response(200 if ok else 503)
            self.end_headers()
            self.wfile.write(b"ok" if ok else why.encode())
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        pass  # suppress access logs


def _run_health_server(port: int):
    """Run health server in its own thread."""
    server = HTTPServer(("0.0.0.0", port), _HealthHandler)
    server.serve_forever()


# ── Worker process entry point ─────────────────────────────────────────────────

SO_TIMESTAMPNS = getattr(socket, "SO_TIMESTAMPNS", 35)   # Linux value


def make_shared_udp_socket(port: int, kernel_rx_timestamp: bool = False) -> socket.socket:
    """
    ONE UDP socket shared by all worker processes (created before the fork).

    Why not SO_REUSEPORT with one socket per worker? The kernel then picks the
    worker by hashing the sender's (ip, port). With only a handful of senders
    the hash is lumpy: one worker receives most of the traffic and drops
    datagrams while the others idle. With one shared socket, whichever worker
    is free takes the next datagram, so the load balances itself and all
    workers drain a single (larger) receive buffer.

    The socket stays in blocking mode with a kernel-side receive timeout:
    the kernel wakes ONE blocked reader per datagram (no thundering herd) and
    recvfrom() returns every second so workers can notice the stop event.
    """
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        # capped by net.core.rmem_max; the kernel doubles the accepted value
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, UDP_RCVBUF_BYTES)
    except OSError as e:
        log.warning(f"Could not enlarge UDP receive buffer: {e}")
    s.bind(("0.0.0.0", port))
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVTIMEO, struct.pack("ll", 1, 0))
    if kernel_rx_timestamp:
        # The kernel stamps each datagram when the NIC path receives it, BEFORE
        # netfilter. recv time -> send time then includes nftables evaluation
        # and socket queueing, not only the Python handling.
        s.setsockopt(socket.SOL_SOCKET, SO_TIMESTAMPNS, 1)
    log.info(
        f"UDP input 0.0.0.0:{port} shared by all workers "
        f"(receive buffer {s.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)} bytes)"
    )
    return s


def _worker_process(
    worker_id:  int,
    vnf_name:   str,
    config:     dict,
    vnf_class,          # the concrete VNF subclass
    stop_event: multiprocessing.Event,
    udp_input_sock=None,   # shared UDP socket(s) (middle/exit VNFs): one socket or a list
    heartbeat=None,        # shared array: each worker writes its last-alive time
):
    """
    One worker process. Runs on its own CPU core.
    Has its own Kafka consumer, UDP socket, metrics registry,
    and VNFMemoryTracker — no shared state with other workers.
    """
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s [%(levelname)s] {vnf_name}-w{worker_id} — %(message)s",
    )
    log = logging.getLogger(f"{vnf_name}.worker.{worker_id}")

    # Each worker gets its own metrics on a different port
    # (Prometheus will scrape all ports via kubernetes pod annotation)
    metrics_port = METRICS_PORT + worker_id
    metrics = VNFMetrics(vnf_name=f"{vnf_name}-w{worker_id}", port=metrics_port)
    metrics.start_server()

    mem = VNFMemoryTracker(name=f"{vnf_name}-w{worker_id}")

    transport = config["transport"]

    # ── Kafka consumer (entry VNFs only) ───────────────────────────────────────
    kafka_consumer = None
    if transport.get("kafka_input"):
        kafka_consumer = Consumer({
            "bootstrap.servers":       config["kafka"]["bootstrap_servers"],
            "group.id":                f"{vnf_name}-consumer-group",
            "auto.offset.reset":       "latest",
            "enable.auto.commit":      True,
            "auto.commit.interval.ms": 1000,
            "session.timeout.ms":      30000,
            "max.poll.interval.ms":    300000,
        })
        kafka_consumer.subscribe(transport["kafka_input_topics"])
        log.info(f"Kafka consumer subscribed to: {transport['kafka_input_topics']}")

    # ── Kafka producer (exit VNFs only) ───────────────────────────────────────
    kafka_producer = None
    kafka_output_topic = None
    if transport.get("kafka_output"):
        kafka_producer = Producer({
            "bootstrap.servers":             config["kafka"]["bootstrap_servers"],
            "acks":                          "1",
            "linger.ms":                     10,
            "batch.size":                    65536,
            "compression.type":              "lz4",
            "queue.buffering.max.messages":  100000,
        })
        kafka_output_topic = transport["kafka_output_topic"]

    # ── UDP input socket (middle/exit VNFs) ────────────────────────────────────
    # Shared socket created by the parent before the fork (see make_shared_udp_socket)
    udp_inputs = (udp_input_sock if isinstance(udp_input_sock, list)
                  else [udp_input_sock] if udp_input_sock else [])
    udp_input = udp_inputs[0] if len(udp_inputs) == 1 else None
    kernel_ts = transport.get("kernel_rx_timestamp", False)
    record_src = transport.get("record_source_port", False)
    # NAT: send each message from the private source port it carries, so the
    # kernel's SNAT translates one flow per device (conntrack).
    src_port_field = transport.get("udp_output_source_port_field")
    src_socks = {}

    def send_from_port(data: bytes, sport: int):
        sk = src_socks.get(sport)
        if sk is None:
            sk = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sk.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            sk.bind(("0.0.0.0", sport))
            src_socks[sport] = sk
        sk.sendto(data, (next_hop["ip"] or udp_output_host, udp_output_port))

    # ── UDP output socket (entry/middle VNFs) ──────────────────────────────────
    udp_output     = None
    udp_output_host = transport.get("udp_output_host")
    udp_output_port = transport.get("udp_output_port")
    if udp_output_host:
        udp_output = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    # Resolve the next hop ONCE and refresh it periodically.
    # sendto() with a hostname makes Python do a DNS lookup for EVERY packet;
    # in Kubernetes that costs milliseconds each (search-domain expansion).
    next_hop = {"ip": None}

    def resolve_next_hop():
        try:
            next_hop["ip"] = socket.gethostbyname(udp_output_host)
        except OSError as e:
            log.error(f"Cannot resolve {udp_output_host}: {e} (keeping previous IP)")

    if udp_output_host:
        resolve_next_hop()

    # ── UDP batch send queue ───────────────────────────────────────────────────
    send_queue      = deque()
    send_queue_lock = threading.Lock()

    def batch_send(data: bytes):
        with send_queue_lock:
            send_queue.append(data)
            if len(send_queue) >= BATCH_SIZE:
                _flush(send_queue)

    def _flush(q: deque):
        packets = list(q)
        q.clear()
        for pkt in packets:
            try:
                udp_output.sendto(
                    pkt, (next_hop["ip"] or udp_output_host, udp_output_port)
                )
            except Exception as e:
                log.error(f"UDP send error: {e}")

    def batch_sender_loop():
        last_resolve = time.time()
        while not stop_event.is_set():
            time.sleep(BATCH_TIMEOUT)
            if udp_output_host and time.time() - last_resolve > 30:
                resolve_next_hop()
                last_resolve = time.time()
            with send_queue_lock:
                if send_queue:
                    _flush(send_queue)

    threading.Thread(target=batch_sender_loop, daemon=True).start()

    # ── Instantiate the concrete VNF (subclass) ────────────────────────────────
    vnf_instance = vnf_class(
        vnf_name = vnf_name,
        config   = config,
        metrics  = metrics,
        mem      = mem,
    )

    # ── Throughput + jitter tracking ───────────────────────────────────────────
    bytes_window      = 0
    bytes_window_lock = threading.Lock()
    window_start      = time.time()
    last_delay        = None   # for jitter = |D(n) - D(n-1)|
    report_time       = time.time()

    # Cache the labelled child metrics ONCE. Calling .labels() in the per-message
    # path costs ~1.5 us each (hash + lock) and runs 7 times per message.
    _lbl = f"{vnf_name}-w{worker_id}"
    m_bytes_ingress = metrics.bytes_ingress.labels(vnf=_lbl)
    m_packets_ingress = metrics.packets_ingress.labels(vnf=_lbl)
    m_bytes_egress = metrics.bytes_egress.labels(vnf=_lbl)
    m_packets_egress = metrics.packets_egress.labels(vnf=_lbl)
    m_messages_processed = metrics.messages_processed.labels(vnf=_lbl)
    m_processing_delay = metrics.processing_delay.labels(vnf=_lbl)
    m_packet_delay_variation = metrics.packet_delay_variation.labels(vnf=_lbl)

    def process_one(raw_bytes: bytes, rx_ts: Optional[float] = None, src_addr=None):
        nonlocal bytes_window, last_delay

        try:
            message = json.loads(raw_bytes.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            log.error(f"Decode error: {e}")
            metrics.messages_dropped.labels(
                vnf=f"{vnf_name}-w{worker_id}", reason="decode_error"
            ).inc()
            return

        msg_size = len(raw_bytes)

        # Entry VNF: keep the device's source port, so the NAT VNF can send
        # from the same private port (stands in for the device address that a
        # transparent chain would carry unchanged; see deviations register).
        if record_src and src_addr is not None:
            message["src_port"] = src_addr[1]

        # ETSI IFA-027: ingress CP metrics
        m_bytes_ingress.inc(msg_size)
        m_packets_ingress.inc()

        # Memory tracking
        flow_key = vnf_instance.get_flow_key(message)
        mem.record_packet(raw_bytes, flow_key)

        # Per-hop SFC timestamp (ETSI TST001, PPTMon)
        # Records when this VNF received the message
        if "sfc_hops" not in message:
            message["sfc_hops"] = []
        hop_recv_time = rx_ts if rx_ts is not None else time.time()
        message["sfc_hops"].append({
            "vnf":      vnf_name,
            "recv_ts":  hop_recv_time,
        })

        t_start = time.time()

        # VNF-specific processing
        result = vnf_instance.process(message)

        processing_time = time.time() - t_start

        if result is None:
            metrics.messages_dropped.labels(
                vnf=f"{vnf_name}-w{worker_id}", reason="filtered"
            ).inc()
            return

        # Update hop with send timestamp and processing delay
        message["sfc_hops"][-1]["send_ts"]          = time.time()
        message["sfc_hops"][-1]["processing_delay"] = processing_time

        # Processing delay histogram
        m_processing_delay.observe(processing_time)

        # Jitter = |current_delay - previous_delay| (RFC 3550)
        if last_delay is not None:
            jitter = abs(processing_time - last_delay)
            m_packet_delay_variation.observe(jitter)
        last_delay = processing_time

        # Serialize result
        out_bytes = json.dumps(result).encode("utf-8")
        out_size  = len(out_bytes)

        # Forward to next hop
        if kafka_producer:
            kafka_producer.produce(
                kafka_output_topic,
                key=result.get("sensor_id", "").encode("utf-8"),
                value=out_bytes,
            )
            kafka_producer.poll(0)
        elif src_port_field:
            try:
                send_from_port(out_bytes, int(result[src_port_field]))
            except (KeyError, ValueError, OSError) as e:
                log.error(f"send from source port failed: {e!r}")
                metrics.messages_dropped.labels(
                    vnf=f"{vnf_name}-w{worker_id}", reason="send_error"
                ).inc()
                return
        elif udp_output:
            batch_send(out_bytes)

        # Egress metrics
        m_bytes_egress.inc(out_size)
        m_packets_egress.inc()
        m_messages_processed.inc()

        with bytes_window_lock:
            bytes_window += out_size

    # ── Background metrics reporting ───────────────────────────────────────────
    def metrics_loop():
        nonlocal bytes_window, window_start, report_time
        while not stop_event.is_set():
            time.sleep(REPORT_INTERVAL)
            now     = time.time()
            elapsed = now - window_start

            # Throughput Mbps
            with bytes_window_lock:
                snap         = bytes_window
                bytes_window = 0
            mbps = (snap * 8) / (elapsed * 1_000_000) \
                if elapsed > 0 else 0.0
            metrics.throughput_mbps.labels(
                vnf=f"{vnf_name}-w{worker_id}"
            ).set(mbps)
            window_start = now

            # CPU utilization (self-reported)
            try:
                import resource
                usage = resource.getrusage(resource.RUSAGE_SELF)
                cpu_elapsed = now - report_time
                cpu_used = usage.ru_utime + usage.ru_stime
                metrics.cpu_utilization.labels(
                    vnf=f"{vnf_name}-w{worker_id}"
                ).set(min(100.0, (cpu_used / cpu_elapsed) * 100))
            except Exception:
                pass
            report_time = now

            # Uptime + memory
            metrics.update_uptime()
            metrics.update_memory_stats(mem)
            if worker_id == 0:
                metrics.update_udp_stats()   # pod-level counters: report once

            log.info(
                f"throughput: {mbps:.2f} Mbps | "
                f"flows: {mem.stats()['active_flows']}"
            )

    threading.Thread(target=metrics_loop, daemon=True).start()

    # ── Main receive loop ──────────────────────────────────────────────────────
    log.info(f"Worker started (PID {os.getpid()})")

    if kafka_consumer:
        # Entry VNF — poll Kafka
        while not stop_event.is_set():
            if heartbeat is not None:
                heartbeat[worker_id] = time.time()
            msg = kafka_consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error(f"Kafka error: {msg.error()}")
                continue
            process_one(msg.value())
        kafka_consumer.close()

    elif len(udp_inputs) > 1 or (udp_inputs and kernel_ts):
        # Several input ports and/or kernel receive timestamps (firewall).
        # Each worker has its own epoll; EPOLLEXCLUSIVE makes the kernel wake
        # one waiting worker per event (no thundering herd on shared sockets).
        ep = select.epoll()
        by_fd = {}
        for sk in udp_inputs:
            ep.register(sk.fileno(), select.EPOLLIN | getattr(select, "EPOLLEXCLUSIVE", 1 << 28))
            by_fd[sk.fileno()] = sk
        cmsg_space = socket.CMSG_SPACE(16) if kernel_ts else 0
        while not stop_event.is_set():
            if heartbeat is not None:
                heartbeat[worker_id] = time.time()
            for fd, _ in ep.poll(1.0):
                sk = by_fd[fd]
                while True:
                    try:
                        data, anc, _, addr = sk.recvmsg(UDP_BUFFER_SIZE, cmsg_space, socket.MSG_DONTWAIT)
                    except (BlockingIOError, InterruptedError):
                        break
                    except Exception as e:
                        log.error(f"UDP receive error: {e}")
                        break
                    rx_ts = None
                    for lvl, typ, cdata in anc:
                        if lvl == socket.SOL_SOCKET and typ == SO_TIMESTAMPNS:
                            sec, nsec = struct.unpack("ll", cdata[:16])
                            rx_ts = sec + nsec / 1e9
                    try:
                        process_one(data, rx_ts, addr)
                    except Exception as e:
                        log.error(f"Processing error: {e}")
        ep.close()

    elif udp_input:
        # Middle/exit VNF — receive UDP
        while not stop_event.is_set():
            if heartbeat is not None:
                heartbeat[worker_id] = time.time()
            try:
                data, _ = udp_input.recvfrom(UDP_BUFFER_SIZE)
                process_one(data)
            except (socket.timeout, BlockingIOError):
                continue
            except Exception as e:
                log.error(f"UDP receive error: {e}")

    if kafka_producer:
        kafka_producer.flush()

    log.info(f"Worker stopped (PID {os.getpid()})")


# ── Base VNF ───────────────────────────────────────────────────────────────────

class BaseVNF(abc.ABC):
    """
    Abstract base for all VNFs.

    Subclasses must implement:
      process(message: dict) -> Optional[dict]
        Receives the decoded JSON message.
        Returns the processed message to forward, or None to drop it.

    Subclasses may override:
      get_flow_key(message: dict) -> tuple
        Returns a hashable tuple for memory tracking.
    """

    def __init__(
        self,
        vnf_name: str,
        config:   dict,
        metrics:  VNFMetrics  = None,
        mem:      VNFMemoryTracker = None,
    ):
        self.vnf_name = vnf_name
        self.config   = config
        self.metrics  = metrics   # injected by worker process
        self.mem      = mem       # injected by worker process

    @abc.abstractmethod
    def process(self, message: dict) -> Optional[dict]:
        """
        Process one message.
        Return processed message to forward, or None to drop.
        """

    def get_flow_key(self, message: dict) -> tuple:
        return (
            message.get("gateway_id", "unknown"),
            message.get("sfc_target", "unknown"),
            message.get("type", "unknown"),
        )

    @classmethod
    def run(cls, vnf_name: str, config: dict):
        """
        Start the VNF — called from main.py of each VNF.
        Spawns NUM_WORKERS processes and starts health server.
        """
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
        )
        log = logging.getLogger(vnf_name)
        log.info(f"[{vnf_name}] Starting with {NUM_WORKERS} worker processes")

        stop_event = multiprocessing.Event()

        udp_input_sock = None
        tr = config["transport"]
        if tr.get("udp_input_ports"):
            udp_input_sock = [make_shared_udp_socket(p, tr.get("kernel_rx_timestamp", False))
                              for p in tr["udp_input_ports"]]
        elif tr.get("udp_input"):
            udp_input_sock = make_shared_udp_socket(tr["udp_input_port"],
                                                    tr.get("kernel_rx_timestamp", False))

        # Handle SIGTERM gracefully (Kubernetes sends this on pod shutdown)
        def _handle_signal(sig, frame):
            log.info(f"[{vnf_name}] Received signal {sig}, stopping...")
            stop_event.set()

        signal.signal(signal.SIGTERM, _handle_signal)
        signal.signal(signal.SIGINT,  _handle_signal)

        # Fork the workers while this process is still SINGLE-THREADED. Forking while
        # another thread holds a lock (import lock, logging, ...) leaves that lock
        # held forever in every child: the workers hang at startup.
        heartbeat = multiprocessing.Array("d", [time.time()] * NUM_WORKERS, lock=False)
        workers = []
        for i in range(NUM_WORKERS):
            p = multiprocessing.Process(
                target=_worker_process,
                args=(i, vnf_name, config, cls, stop_event, udp_input_sock, heartbeat),
                name=f"{vnf_name}-worker-{i}",
            )
            p.start()
            log.info(f"[{vnf_name}] Worker {i} started (PID {p.pid})")
            workers.append(p)

        # Forks are done: only now start the health thread
        _set_health_state(workers, heartbeat)
        threading.Thread(target=_run_health_server, args=(HEALTH_PORT,), daemon=True).start()

        # Wait for all workers
        for p in workers:
            p.join()

        log.info(f"[{vnf_name}] All workers stopped")
