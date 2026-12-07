FROM python:3.11-slim

WORKDIR /app

# nftables: kernel NAT ruleset (main.py exits if it can't load)
# conntrack: reads the kernel's live NAT mappings for metrics and evidence
RUN apt-get update && apt-get install -y --no-install-recommends \
    nftables \
    conntrack \
    && rm -rf /var/lib/apt/lists/*

# Copy shared VNF modules
COPY vnfs/shared/base_vnf.py   .
COPY vnfs/shared/metrics.py    .
COPY vnfs/shared/vnf_memory.py .

# Copy NAT-specific files
COPY vnfs/nat/main.py          .
COPY vnfs/nat/requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# Prometheus metrics ports (one per worker)
EXPOSE 8000 8001 8002 8003

# Health port
EXPOSE 8010

CMD ["python", "main.py"]
