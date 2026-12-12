"""The simulator must exit (so Kubernetes restarts the pod) when part of it dies.

Before this, a gateway killed on 2026-12-10 left the pod "Running" and silent
for two days.
"""
import multiprocessing
import os
import sys
import threading
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, ".."))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "..", "vnfs", "shared"))  # iot_ports.py

import main as sim_main  # noqa: E402
from gateway import Gateway  # noqa: E402


def _sleep_forever():
    time.sleep(3600)


def _gateway_with_dead_producer():
    gw = Gateway.__new__(Gateway)
    gw.gateway_id = "gw-test"
    alive = multiprocessing.Process(target=_sleep_forever)
    dead = multiprocessing.Process(target=time.sleep, args=(0,))
    alive.start(); dead.start(); dead.join()
    sched = threading.Thread(target=_sleep_forever, daemon=True); sched.start()
    gw._exit_if_broken(sched, [alive, dead])
    sys.exit(0)  # not reached if the check works


def test_gateway_exits_when_a_producer_dies():
    p = multiprocessing.Process(target=_gateway_with_dead_producer)
    p.start(); p.join(timeout=20)
    assert p.exitcode == 1


def _dying_gateway(gateway_id, num_devices, config):
    os.setsid()
    os._exit(3)


def _run_main():
    sim_main.load_config = lambda path: {
        "logging": {"level": "INFO"}, "scaling": {"mode": "test"},
        "gateway": {"cycle_duration_seconds": 1800}}
    sim_main.get_current_scale = lambda config: (1, 10, "test")
    sim_main.run_gateway = _dying_gateway
    sim_main._HEALTH_CHECK_SECONDS = 0.2
    sys.argv = ["main.py"]
    sim_main.main()


def test_main_exits_when_a_gateway_dies():
    p = multiprocessing.Process(target=_run_main)
    start = time.time()
    p.start(); p.join(timeout=20)
    assert p.exitcode == 1
    assert time.time() - start < 10   # did not wait for the 30-minute cycle
