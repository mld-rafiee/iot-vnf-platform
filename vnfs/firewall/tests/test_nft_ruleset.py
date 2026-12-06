"""
test_nft_ruleset.py - Prove the nftables ruleset makes the same decisions as
the reference first-match engine (the old Python engine, frozen in
legacy_engine.py), using real packets through the real kernel.

Needs root (creates a private network namespace, so the host is not touched):
    sudo unshare -n python3 vnfs/firewall/tests/test_nft_ruleset.py

For each firewall (sfc1, sfc2) it:
  1. loads the generated ruleset with `nft -f`
  2. sends one UDP packet for every gateway x sensor type (+ unknown sources)
  3. compares delivered/dropped against the old Python evaluate()
  4. floods one rate-limited key and checks the kernel drops the excess
  5. prints the named counters
Exit code 1 on any mismatch.
"""

import fcntl
import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
FW = os.path.dirname(HERE)
sys.path[:0] = [FW, os.path.join(FW, "..", "shared")]

import iot_ports as P                              # noqa: E402
from generate_rules import generate_ruleset         # noqa: E402
from nft_ruleset import compile_ruleset, TABLE      # noqa: E402

sys.path.insert(0, HERE)
import legacy_engine as old                         # noqa: E402  (old Python engine, frozen)

RULES = generate_ruleset(1500)


def old_engine():
    e = old.NFTablesFirewall.__new__(old.NFTablesFirewall)
    e._rules, e._rate_tracker, e._rate_tracker_lock = RULES, {}, threading.Lock()
    return e


def lo_up():
    s = socket.socket()
    fcntl.ioctl(s, 0x8914, struct.pack("16sh", b"lo", 0x1 | 0x40))


def nft(*args, stdin=None):
    return subprocess.run(["nft", *args], input=stdin, capture_output=True, text=True, check=True).stdout


def counters():
    data = json.loads(nft("-j", "list", "counters", "table", "inet", TABLE))
    return {c["counter"]["name"]: c["counter"]["packets"]
            for c in data["nftables"] if "counter" in c}


def set_tz(shift_open):
    """Pick a time zone in which the current hour is inside (or outside) the
    06-22 shift. nft converts `meta hour` with the TZ it is loaded under, and
    the reference engine uses the same process TZ, so both branches get tested."""
    for off in range(-12, 13):
        os.environ["TZ"] = f"Etc/GMT{-off:+d}"
        time.tzset()
        if (6 <= time.localtime().tm_hour < 22) == shift_open:
            return os.environ["TZ"]
    raise RuntimeError("no suitable TZ")


def run_chain(chain, shift_open):
    tz = set_tz(shift_open)
    text, stats = compile_ruleset(RULES, chain)
    with tempfile.NamedTemporaryFile("w", suffix=".nft", delete=False) as f:
        f.write(text)
    nft("-f", f.name)
    print(f"\n=== {chain}, TZ={tz}, local hour {time.localtime().tm_hour}, shift "
          f"{'OPEN' if shift_open else 'CLOSED'}: {stats['policy_rules_for_chain']} policy rules -> "
          f"{stats['set_elements']} set elements")

    rx = {}
    for st in P.ALL_SENSOR_TYPES:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind(("127.0.0.1", P.sensor_port(st)))
        s.settimeout(0.05)
        rx[st] = s

    def send(sport, st):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", sport))
        s.sendto(b'{"t":1}', ("127.0.0.1", P.sensor_port(st)))
        s.close()
        try:
            rx[st].recv(64)
            return "ALLOW"
        except socket.timeout:
            return "DENY"

    eng = old_engine()
    sources = [(f"gw-{n:02d}", P.device_source_port(f"gw-{n:02d}", 7)) for n in range(1, P.MAX_GATEWAYS + 1)]
    sources.append(("unknown", 10000))          # source port outside every gateway block
    checked = mism = 0
    tally = {"ALLOW": 0, "DENY": 0}
    got_map = {}
    for gw, sport in sources:
        for st in P.ALL_SENSOR_TYPES:
            want, why = eng.evaluate(gw, st, chain, time.time())
            got = send(sport, st)
            got_map[(gw, st)] = got
            checked += 1
            tally[got] += 1
            if got != want:
                mism += 1
                print(f"  MISMATCH {gw} {st}: kernel={got} python={want} ({why})")
    print(f"  {checked} cases: kernel ALLOW {tally['ALLOW']}, DENY {tally['DENY']}; "
          f"mismatches vs Python engine: {mism}")

    # Policy expectations (independent of the reference engine).
    mine = [st for st in P.ALL_SENSOR_TYPES if P.chain_of(st) == chain]
    expect = {f"blocked gw-41..43 dropped": all(got_map[(f"gw-{n}", st)] == "DENY"
                                              for n in (41, 42, 43) for st in mine),
              "unknown source (port 10000) dropped": all(got_map[("unknown", st)] == "DENY" for st in mine),
              "wrong-chain sensor types dropped": all(got_map[(f"gw-{n:02d}", st)] == "DENY"
                                                      for n in range(1, 26) for st in P.ALL_SENSOR_TYPES
                                                      if st not in mine)}
    industrial = [st for st in ("vibration", "pressure", "power_consumption") if st in mine]
    factory = [f"gw-{n:02d}" for n in range(11, 21)]
    legit = [(f"gw-{n:02d}", st) for n in range(1, 26) for st in mine
             if shift_open or not (f"gw-{n:02d}" in factory and st in industrial)]
    expect["all deployed gateways' legit traffic allowed"] = all(got_map[k] == "ALLOW" for k in legit)
    if industrial:
        want = "ALLOW" if shift_open else "DENY"
        expect[f"factory industrial sensors {want} (shift {'open' if shift_open else 'closed'})"] = \
            all(got_map[(g, st)] == want for g in factory for st in industrial)
    for k, v in expect.items():
        print(f"  [{'ok' if v else 'FAIL'}] {k}")

    # Rate limit: flood one key that reaches the rate-limit rule.
    rate_gw, flood_st = next((f"gw-{n:02d}", st) for n in range(1, 26) for st in P.ALL_SENSOR_TYPES
                             if P.chain_of(st) == chain
                             and eng.evaluate(f"gw-{n:02d}", st, chain, time.time())[1].startswith("RATE"))
    before = counters()
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("127.0.0.1", P.device_source_port(rate_gw, 8)))
    dst = ("127.0.0.1", P.sensor_port(flood_st))
    n, t = 0, time.time()
    while n < 30000:
        try:
            s.sendto(b"x", dst); n += 1
        except BlockingIOError:
            pass
    dt = time.time() - t
    after = counters()
    exceeded = after["rate_exceeded"] - before["rate_exceeded"]
    allowed = after["rate_allow"] - before["rate_allow"]
    print(f"  rate flood {rate_gw}/{flood_st}: sent {n} in {dt:.2f}s "
          f"({n/dt:,.0f}/s, limit {stats['rate_limit_per_s']}/s): "
          f"accepted {allowed}, dropped {exceeded}")
    rate_ok = exceeded > 0 and (n / dt) > stats["rate_limit_per_s"]

    print("  counters:", counters())
    for s in rx.values():
        s.close()
    nft("delete", "table", "inet", TABLE)
    return mism == 0 and rate_ok and all(expect.values())


if __name__ == "__main__":
    lo_up()
    print(nft("--version").strip(), "| kernel", os.uname().release,
          "| UTC hour", time.gmtime().tm_hour)
    ok = all([run_chain(c, o) for c in ("sfc1", "sfc2") for o in (True, False)])
    print("\nRESULT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)
