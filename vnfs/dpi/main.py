"""
DPI VNF (shared by SFC1 and SFC2)

Snort 3 does the deep packet inspection. It runs as an IDS on the pod's network
interface, started by entrypoint.sh next to this process, exactly like the original
testbed. This process is the VNF's forwarding path:

  * receives the UDP datagrams on one shared socket (4 worker processes)
  * routes by sfc_target:  sfc1 -> Encryption,  sfc2 -> NAT
  * records the per-hop timestamps (the per-message delay of this VNF)
  * turns Snort's alerts (alert_json.txt) into Prometheus metrics

Snort is not in the forwarding path (IDS mode): it never holds back or drops a message,
and the alert for a message arrives asynchronously. If Snort is not running, the health
endpoints fail and Kubernetes restarts the pod. There is no fallback inspector.
"""
import json
import logging
import os
import threading
import time
from typing import Optional

from base_vnf import BaseVNF, add_health_check
from metrics import VNFMetrics
from vnf_memory import VNFMemoryTracker

log = logging.getLogger("dpi")

SNORT_READY_MESSAGE = "Commencing packet processing"


def _snort_paths():
    log_dir = os.environ.get("SNORT_LOG_DIR", "/var/log/snort")
    return os.path.join(log_dir, "snort.out"), os.path.join(log_dir, "alert_json.txt")


def snort_process_alive() -> bool:
    """
    True if a process running the 'snort' program exists in this container.

    Snort 3 renames its own main thread to 'snort3' (visible in /proc/PID/comm), so the
    program is identified by argv[0], which the rename does not change.
    """
    for entry in os.listdir("/proc"):
        if entry.isdigit():
            try:
                with open(f"/proc/{entry}/cmdline", "rb") as f:
                    argv0 = f.read().split(b"\0", 1)[0].decode(errors="replace")
            except OSError:
                continue
            if os.path.basename(argv0) == "snort":
                return True
    return False


def packet_socket_open(iface: str) -> bool:
    """
    True if an AF_PACKET socket is bound to iface in this network namespace.
    Snort's afpacket DAQ opens one when it starts capturing.
    """
    try:
        with open(f"/sys/class/net/{iface}/ifindex") as f:
            ifindex = f.read().strip()
        with open("/proc/net/packet") as f:
            lines = f.read().splitlines()
        col = lines[0].split().index("Iface")
    except (OSError, ValueError, IndexError):
        return False
    return any(len(c) > col and c[col] == ifindex for c in (l.split() for l in lines[1:]))


def snort_health():
    """
    (ok, reason): Snort must be running and capturing. Two independent signals say it is:
    its 'Commencing packet processing' message, or an AF_PACKET socket on the interface
    (the message can sit in a buffer when Snort's stdout is a file).
    """
    out_path, _ = _snort_paths()
    if not snort_process_alive():
        return False, "snort is not running"
    try:
        with open(out_path, errors="replace") as f:
            said_ready = SNORT_READY_MESSAGE in f.read()
    except OSError:
        said_ready = False
    if said_ready or packet_socket_open(os.environ.get("SNORT_IFACE", "eth0")):
        return True, "ok"
    return False, "snort is starting (loading rules)"


ROLLED_FILE_MAX_AGE = 3600     # seconds: Snort keeps every rolled-over alert file forever
CLEANUP_INTERVAL = 600


def cleanup_rolled_files(path: str, max_age: float = ROLLED_FILE_MAX_AGE, now: Optional[float] = None) -> int:
    """
    Snort renames a full alert file to '<name>.<unix time>' and never deletes it.
    Remove rolled files older than max_age; the live file is never touched.
    """
    directory, name = os.path.split(path)
    now = time.time() if now is None else now
    removed = 0
    try:
        entries = os.listdir(directory)
    except OSError:
        return 0
    for entry in entries:
        if entry.startswith(name + "."):
            full = os.path.join(directory, entry)
            try:
                if now - os.path.getmtime(full) > max_age:
                    os.remove(full)
                    removed += 1
            except OSError:
                pass
    return removed


class AlertReader(threading.Thread):
    """Follows Snort's alert_json.txt and calls count_alert(classification) per alert."""

    def __init__(self, path, count_alert, stop_event):
        super().__init__(daemon=True, name="snort-alerts")
        self.path = path
        self.count_alert = count_alert
        self.stop_event = stop_event
        self.total = 0

    def _handle(self, line: str):
        try:
            alert = json.loads(line)
        except ValueError:
            log.warning(f"Unreadable Snort alert line: {line[:120]!r}")
            return
        self.total += 1
        self.count_alert(alert.get("class") or "unknown")

    def run(self):
        f, inode, partial = None, None, ""
        last_cleanup = time.time()
        while not self.stop_event.is_set():
            if time.time() - last_cleanup > CLEANUP_INTERVAL:
                cleanup_rolled_files(self.path)
                last_cleanup = time.time()
            if f is None:
                try:
                    f = open(self.path, "r", errors="replace")
                    inode = os.fstat(f.fileno()).st_ino
                    partial = ""
                except FileNotFoundError:
                    time.sleep(0.5)
                    continue
            chunk = f.readline()
            if chunk:
                partial += chunk
                if partial.endswith("\n"):
                    self._handle(partial)
                    partial = ""
                continue
            # end of file: reopen if Snort rolled the file over, otherwise wait for more
            try:
                st = os.stat(self.path)
                if st.st_ino != inode or st.st_size < f.tell():
                    f.close()
                    f = None
                    continue
            except FileNotFoundError:
                f.close()
                f = None
                continue
            time.sleep(0.2)


class DPIVNF(BaseVNF):
    """Routes messages to the next VNF of their chain. The inspection is Snort's job."""

    def __init__(self, vnf_name: str, config: dict, metrics: VNFMetrics, mem: VNFMemoryTracker):
        super().__init__(vnf_name, config, metrics, mem)
        dpi = config["dpi"]
        log.info(
            f"[{vnf_name}] DPI forwarder ready | "
            f"SFC1->{dpi['sfc1_next_hop_host']}:{dpi['sfc1_next_hop_port']} | "
            f"SFC2->{dpi['sfc2_next_hop_host']}:{dpi['sfc2_next_hop_port']}"
        )

    def get_flow_key(self, message: dict) -> tuple:
        return (
            message.get("gateway_id", "unknown"),
            message.get("type", "unknown"),
            message.get("sfc_target", "unknown"),
        )

    def process(self, message: dict) -> Optional[dict]:
        target = message.get("sfc_target")
        if target == "sfc1":
            self.metrics.dpi_sfc1_routed.labels(vnf=self.vnf_name).inc()
        elif target == "sfc2":
            self.metrics.dpi_sfc2_routed.labels(vnf=self.vnf_name).inc()
        else:
            return None          # no chain to route to: dropped (counted as "filtered")
        return message


def build_config() -> dict:
    return {
        "transport": {
            "udp_input":      True,
            "udp_input_port": int(os.environ.get("UDP_INPUT_PORT", "9001")),
        },
        "dpi": {
            "sfc1_next_hop_host": os.environ.get("SFC1_NEXT_HOP_HOST", "encryption-svc.vnf.svc.cluster.local"),
            "sfc1_next_hop_port": int(os.environ.get("SFC1_NEXT_HOP_PORT", "9002")),
            "sfc2_next_hop_host": os.environ.get("SFC2_NEXT_HOP_HOST", "nat-svc.vnf.svc.cluster.local"),
            "sfc2_next_hop_port": int(os.environ.get("SFC2_NEXT_HOP_PORT", "9004")),
        },
    }


def _dpi_worker_process(
    worker_id:  int,
    vnf_name:   str,
    config:     dict,
    stop_event,
    udp_input_sock=None,   # shared UDP socket created by _dpi_run
    heartbeat=None,        # shared array: each worker writes its last-alive time
):
    """
    Worker process of the DPI forwarder. DPI has two outputs (SFC1 -> Encryption,
    SFC2 -> NAT), so it has its own worker instead of the base class one.
    """
    import socket
    from collections import deque

    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s [%(levelname)s] {vnf_name}-w{worker_id} - %(message)s",
    )
    log = logging.getLogger(f"{vnf_name}.worker.{worker_id}")

    metrics = VNFMetrics(vnf_name=f"{vnf_name}-w{worker_id}", port=8000 + worker_id)
    metrics.start_server()
    mem = VNFMemoryTracker(name=f"{vnf_name}-w{worker_id}")

    dpi_cfg = config["dpi"]
    udp_input = udp_input_sock

    sfc1_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sfc2_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sfc1_host, sfc1_port = dpi_cfg["sfc1_next_hop_host"], dpi_cfg["sfc1_next_hop_port"]
    sfc2_host, sfc2_port = dpi_cfg["sfc2_next_hop_host"], dpi_cfg["sfc2_next_hop_port"]

    # Resolve both next hops once (sendto() with a hostname costs a DNS lookup per
    # packet) and refresh them every 30 s from the batch sender thread.
    hop = {"sfc1": None, "sfc2": None}

    def resolve_hops():
        for key, host in (("sfc1", sfc1_host), ("sfc2", sfc2_host)):
            try:
                hop[key] = socket.gethostbyname(host)
            except OSError as e:
                log.error(f"Cannot resolve {host}: {e} (keeping previous IP)")

    resolve_hops()

    sfc1_queue, sfc2_queue = deque(), deque()
    queue_lock = threading.Lock()
    BATCH_SIZE, BATCH_TIMEOUT = 100, 0.010

    # A datagram the kernel refuses to send is a dropped message.
    m_send_errors = metrics.messages_dropped.labels(
        vnf=f"{vnf_name}-w{worker_id}", reason="send_error"
    )

    def _send_all(sock, pkts, addr):
        for p in pkts:
            try:
                sock.sendto(p, addr)
            except OSError as e:
                log.error(f"UDP send error: {e}")
                m_send_errors.inc()

    def flush_sfc1():
        pkts = list(sfc1_queue); sfc1_queue.clear()
        _send_all(sfc1_sock, pkts, (hop["sfc1"] or sfc1_host, sfc1_port))

    def flush_sfc2():
        pkts = list(sfc2_queue); sfc2_queue.clear()
        _send_all(sfc2_sock, pkts, (hop["sfc2"] or sfc2_host, sfc2_port))

    def batch_sender():
        last_resolve = time.time()
        while not stop_event.is_set():
            time.sleep(BATCH_TIMEOUT)
            if time.time() - last_resolve > 30:
                resolve_hops()
                last_resolve = time.time()
            with queue_lock:
                if sfc1_queue: flush_sfc1()
                if sfc2_queue: flush_sfc2()

    threading.Thread(target=batch_sender, daemon=True).start()

    vnf = DPIVNF(vnf_name=vnf_name, config=config, metrics=metrics, mem=mem)

    # Snort is one process per pod, so only worker 0 reads its alerts
    if worker_id == 0:
        _, alerts_path = _snort_paths()
        label = f"{vnf_name}-w{worker_id}"
        AlertReader(
            alerts_path,
            lambda category: metrics.dpi_alerts.labels(vnf=label, category=category).inc(),
            stop_event,
        ).start()

    last_delay = None
    input_ports = [udp_input_sock.getsockname()[1]] if udp_input_sock else []

    _lbl = f"{vnf_name}-w{worker_id}"
    m_bytes_ingress = metrics.bytes_ingress.labels(vnf=_lbl)
    m_packets_ingress = metrics.packets_ingress.labels(vnf=_lbl)
    m_bytes_egress = metrics.bytes_egress.labels(vnf=_lbl)
    m_packets_egress = metrics.packets_egress.labels(vnf=_lbl)
    m_messages_processed = metrics.messages_processed.labels(vnf=_lbl)
    m_processing_delay = metrics.processing_delay.labels(vnf=_lbl)
    m_packet_delay_variation = metrics.packet_delay_variation.labels(vnf=_lbl)

    def process_one(raw_bytes):
        nonlocal last_delay

        try:
            message = json.loads(raw_bytes.decode("utf-8"))
        except Exception as e:
            log.error(f"Decode error: {e}")
            metrics.messages_dropped.labels(vnf=_lbl, reason="decode_error").inc()
            return

        m_bytes_ingress.inc(len(raw_bytes))
        m_packets_ingress.inc()
        mem.record_packet(raw_bytes, vnf.get_flow_key(message))

        if "sfc_hops" not in message:
            message["sfc_hops"] = []
        message["sfc_hops"].append({"vnf": vnf_name, "recv_ts": time.time()})

        t_start = time.time()
        result = vnf.process(message)
        processing_time = time.time() - t_start

        if result is None:
            metrics.messages_dropped.labels(vnf=_lbl, reason="filtered").inc()
            return

        message["sfc_hops"][-1]["send_ts"] = time.time()
        message["sfc_hops"][-1]["processing_delay"] = processing_time
        m_processing_delay.observe(processing_time)
        if last_delay is not None:
            m_packet_delay_variation.observe(abs(processing_time - last_delay))
        last_delay = processing_time

        out_bytes = json.dumps(result).encode("utf-8")
        with queue_lock:
            if result["sfc_target"] == "sfc1":
                sfc1_queue.append(out_bytes)
                if len(sfc1_queue) >= BATCH_SIZE:
                    flush_sfc1()
            else:
                sfc2_queue.append(out_bytes)
                if len(sfc2_queue) >= BATCH_SIZE:
                    flush_sfc2()

        m_bytes_egress.inc(len(out_bytes))
        m_packets_egress.inc()
        m_messages_processed.inc()

    def metrics_loop():
        while not stop_event.is_set():
            time.sleep(1.0)
            metrics.update_uptime()
            metrics.update_memory_stats(mem)
            if worker_id == 0:   # pod-level kernel counters: report once
                metrics.update_udp_stats()
                if input_ports:
                    metrics.update_queue_depth(input_ports)

    threading.Thread(target=metrics_loop, daemon=True).start()

    log.info(f"DPI worker started (PID {os.getpid()})")

    while not stop_event.is_set():
        if heartbeat is not None:
            heartbeat[worker_id] = time.time()
        try:
            data, _ = udp_input.recvfrom(65535)
            process_one(data)
        except (socket.timeout, BlockingIOError):
            continue
        except Exception as e:
            log.error(f"UDP receive error: {e}")

    log.info("DPI worker stopped")


@classmethod
def _dpi_run(cls, vnf_name: str, config: dict):
    import multiprocessing
    import signal
    from base_vnf import (_run_health_server, _set_health_state, NUM_WORKERS,
                          HEALTH_PORT, make_shared_udp_socket)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    log.info(f"[{vnf_name}] Starting the DPI forwarder with {NUM_WORKERS} worker processes")

    stop_event = multiprocessing.Event()
    udp_input_sock = make_shared_udp_socket(config["transport"]["udp_input_port"])

    def _sig(sig, frame):
        log.info(f"[{vnf_name}] Signal {sig} - stopping")
        stop_event.set()

    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)

    # Fork while still single-threaded (see base_vnf.run); the health thread starts afterwards
    heartbeat = multiprocessing.Array("d", [time.time()] * NUM_WORKERS, lock=False)
    workers = []
    for i in range(NUM_WORKERS):
        p = multiprocessing.Process(
            target=_dpi_worker_process,
            args=(i, vnf_name, config, stop_event, udp_input_sock, heartbeat),
            name=f"{vnf_name}-worker-{i}",
        )
        p.start()
        log.info(f"[{vnf_name}] Worker {i} started (PID {p.pid})")
        workers.append(p)

    add_health_check(snort_health)          # not Ready until Snort is processing packets
    _set_health_state(workers, heartbeat)
    threading.Thread(target=_run_health_server, args=(HEALTH_PORT,), daemon=True).start()

    for p in workers:
        p.join()
    log.info(f"[{vnf_name}] All workers stopped")


DPIVNF.run = _dpi_run


if __name__ == "__main__":
    DPIVNF.run(vnf_name=os.environ.get("VNF_NAME", "dpi"), config=build_config())
