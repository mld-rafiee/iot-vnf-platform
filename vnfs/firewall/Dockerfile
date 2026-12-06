FROM python:3.11-slim

# nftables: the kernel firewall that enforces the policy (main.py exits if it can't load)
# tzdata: shift-hour rules use TZ (Europe/Oslo) when the ruleset is loaded
RUN apt-get update && apt-get install -y --no-install-recommends \
    nftables \
    tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy shared VNF modules
COPY vnfs/shared/base_vnf.py   .
COPY vnfs/shared/metrics.py    .
COPY vnfs/shared/vnf_memory.py .
COPY vnfs/shared/iot_ports.py  .

# Copy firewall-specific files
COPY vnfs/firewall/main.py              .
COPY vnfs/firewall/generate_rules.py    .
COPY vnfs/firewall/nft_ruleset.py       .

COPY vnfs/firewall/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Prometheus metrics — one port per worker process (NUM_WORKERS=4)
# worker-0: 8000, worker-1: 8001, worker-2: 8002, worker-3: 8003
EXPOSE 8000 8001 8002 8003

# Kubernetes health probe port (main process)
EXPOSE 8010

# IoT data: one UDP port per sensor type (vnfs/shared/iot_ports.py)
EXPOSE 5001-5009/udp

CMD ["python", "main.py"]
