"""
iot_ports.py - How a simulated IoT packet identifies itself in its UDP header.

A real firewall identifies a device by its source IP. In this testbed all
gateways run inside one simulator pod with one IP, and Calico drops packets
whose source IP is not the pod's own. So the identity moves into the ports
(listed in the deviations register):

  gateway gw-NN  -> source port block 20000 + (NN-1)*1000 ... +999
                    (one source port per device, up to 1000 devices per gateway)
  sensor type    -> destination port 5001 + index in ALL_SENSOR_TYPES
                    (one service port per sensor type, like real services)
  SFC chain      -> which firewall the packet is sent to (FW1 = sfc1, FW2 = sfc2)

The simulator and the firewall both import this file, so they cannot disagree.
"""

SENSOR_TYPES_SFC1 = [
    "temperature", "humidity", "co2",
    "vibration", "pressure", "power_consumption",
]
SENSOR_TYPES_SFC2 = ["packet_loss", "latency", "throughput"]
ALL_SENSOR_TYPES = SENSOR_TYPES_SFC1 + SENSOR_TYPES_SFC2

GATEWAY_PORT_BASE = 20000
PORTS_PER_GATEWAY = 1000
MAX_GATEWAYS = 45            # 20000 + 45*1000 = 65000, stays inside 65535
SENSOR_PORT_BASE = 5001


def gateway_number(gateway_id: str) -> int:
    """'gw-07' -> 7"""
    return int(gateway_id.split("-")[1])


def gateway_port_range(gateway_id: str) -> tuple:
    n = gateway_number(gateway_id)
    if not 1 <= n <= MAX_GATEWAYS:
        raise ValueError(f"{gateway_id}: only gw-01..gw-{MAX_GATEWAYS:02d} have a port block")
    lo = GATEWAY_PORT_BASE + (n - 1) * PORTS_PER_GATEWAY
    return lo, lo + PORTS_PER_GATEWAY - 1


def device_source_port(gateway_id: str, device_index: int) -> int:
    if not 0 <= device_index < PORTS_PER_GATEWAY:
        raise ValueError(f"device index {device_index} outside 0..{PORTS_PER_GATEWAY - 1}")
    return gateway_port_range(gateway_id)[0] + device_index


def sensor_port(sensor_type: str) -> int:
    return SENSOR_PORT_BASE + ALL_SENSOR_TYPES.index(sensor_type)


def chain_of(sensor_type: str) -> str:
    return "sfc1" if sensor_type in SENSOR_TYPES_SFC1 else "sfc2"


SENSOR_PORT_RANGE = (SENSOR_PORT_BASE, SENSOR_PORT_BASE + len(ALL_SENSOR_TYPES) - 1)
