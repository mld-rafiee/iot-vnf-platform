"""
IoT VNF Platform — Simulator Entry Point

Orchestrates multiple software IoT gateways dynamically
based on time of day, day of week, and the NNE 4G/5G dataset.

Usage:
  python main.py
  python main.py --config config/simulation.yaml

Process model:
  main.py
   └── gateway process (one per gateway, own process group)
        ├── N device threads
        └── 4 producer processes

Each gateway runs in its OWN process group (os.setsid). When the schedule
changes or the pod shuts down, the whole group (gateway + producers) is
killed in one call. Without this, stopping a gateway deadlocks: the gateway
waits at exit for its non-daemon producers, nobody tells them to stop, and
main.py waits forever for the gateway.
"""
import argparse
import logging
import multiprocessing
import os
import signal
import sys
import time

import yaml

from gateway import Gateway
from scheduler import get_current_scale

_HEALTH_CHECK_SECONDS = 5


def setup_logging(level: str):
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def load_config(path: str) -> dict:
    with open(path, "r") as f:
        return yaml.safe_load(f)


def run_gateway(gateway_id: str, num_devices: int, config: dict):
    """
    Target function for each gateway process.
    Each gateway runs in its own process for true parallelism.
    """
    # Own process group, so main can kill the gateway and its producer
    # processes together with a single killpg().
    os.setsid()
    # The SIGTERM handler installed by main() is inherited through fork;
    # reset it so it cannot run inside the gateway.
    signal.signal(signal.SIGTERM, signal.SIG_DFL)

    gw = Gateway(gateway_id, num_devices, config)
    gw.start()


def stop_gateway(p: multiprocessing.Process):
    """Kill a gateway and all of its producer processes, then reap it."""
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except ProcessLookupError:
        # Process group not created yet (or already gone) — fall back
        p.kill()
    p.join(timeout=10)


def main():
    parser = argparse.ArgumentParser(description="IoT VNF Platform Simulator")
    parser.add_argument(
        "--config",
        default="config/simulation.yaml",
        help="Path to simulation config file",
    )
    args = parser.parse_args()

    config = load_config(args.config)
    setup_logging(config["logging"]["level"])

    log = logging.getLogger("main")
    log.info("=" * 60)
    log.info("IoT VNF Platform — Simulator Starting")
    log.info(f"Config: {args.config}")
    log.info(f"Scaling mode: {config['scaling']['mode']}")
    log.info("=" * 60)

    active_processes = []
    current_scenario = None

    def shutdown(signum, frame):
        log.info("Shutdown signal received. Stopping all gateways...")
        for p in active_processes:
            stop_gateway(p)
        sys.exit(0)

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    cycle_duration = config["gateway"]["cycle_duration_seconds"]

    while True:
        num_gateways, devices_per_gw, scenario_name = get_current_scale(config)

        # Only restart gateways if scale changed
        if scenario_name != current_scenario:
            log.info(
                f"Scale change: '{current_scenario}' → '{scenario_name}' | "
                f"Gateways: {num_gateways} | "
                f"Devices/GW: {devices_per_gw} | "
                f"Total devices: {num_gateways * devices_per_gw:,}"
            )

            # Stop existing gateways (and their producers)
            for p in active_processes:
                stop_gateway(p)
            active_processes.clear()

            # Start new gateways. NOT daemon: a daemonic process is not
            # allowed to spawn the producer child processes.
            for i in range(num_gateways):
                gateway_id = f"gw-{i+1:02d}"
                p = multiprocessing.Process(
                    target=run_gateway,
                    args=(gateway_id, devices_per_gw, config),
                    daemon=False,
                )
                p.start()
                active_processes.append(p)
                log.info(f"Started gateway {gateway_id} (PID {p.pid})")

            current_scenario = scenario_name

        # Wait for the next scale check, but look at the gateways every few
        # seconds. A gateway that dies (for example killed by the kernel when
        # the pod runs out of memory) would otherwise leave the pod "Running"
        # while sending nothing. Exit instead, so Kubernetes restarts the pod
        # and the restart shows in "kubectl get pods".
        deadline = time.time() + cycle_duration
        while time.time() < deadline:
            time.sleep(_HEALTH_CHECK_SECONDS)
            dead = [p for p in active_processes if not p.is_alive()]
            if dead:
                for p in dead:
                    # exitcode < 0 means killed by that signal (-9 = SIGKILL,
                    # which is what the out-of-memory killer sends).
                    log.error(f"Gateway process PID {p.pid} exited with code "
                              f"{p.exitcode}; stopping the simulator so the pod restarts")
                for p in active_processes:
                    stop_gateway(p)
                sys.exit(1)


if __name__ == "__main__":
    main()