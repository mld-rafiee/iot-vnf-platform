# DPI VNF: Snort 3 (IDS on the pod interface) + the Python forwarder.
# Built from the repository root:  docker buildx build --file vnfs/dpi/Dockerfile .
FROM ghcr.io/mld-rafiee/iot-vnf-platform/snort3-base:3.12.4.0

ARG DEBIAN_FRONTEND=noninteractive
LABEL org.opencontainers.image.source="https://github.com/mld-rafiee/iot-vnf-platform"
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-pip curl ca-certificates \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

# Rules: the Snort 3 Community ruleset (real-world baseline) plus our IoT payload rules.
# The tarball checksum is recorded so an image can be traced to the exact ruleset.
RUN set -eux; \
    curl -fsSL -o /tmp/community.tar.gz https://snort.org/downloads/community/snort3-community-rules.tar.gz; \
    sha256sum /tmp/community.tar.gz | tee /etc/snort-community.sha256; \
    mkdir -p /tmp/community /etc/snort/rules /var/log/snort; \
    tar -xzf /tmp/community.tar.gz -C /tmp/community; \
    find /tmp/community -name '*.rules' | sort > /tmp/community-files.txt; \
    test -s /tmp/community-files.txt
COPY vnfs/dpi/config/snort/iot.rules      /etc/snort/rules/iot.rules
COPY vnfs/dpi/config/snort/snort_iot.lua  /etc/snort/snort_iot.lua
RUN set -eux; \
    cat /etc/snort/rules/iot.rules $(cat /tmp/community-files.txt) > /etc/snort/rules/all.rules; \
    rm -rf /tmp/community /tmp/community.tar.gz; \
    snort --daq-dir /usr/local/lib/daq -c /etc/snort/snort_iot.lua -T > /tmp/validate.txt 2>&1 \
        || { cat /tmp/validate.txt; exit 1; }; \
    grep "total rules loaded" /tmp/validate.txt

WORKDIR /app
COPY vnfs/dpi/requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt
COPY vnfs/shared/base_vnf.py vnfs/shared/metrics.py vnfs/shared/vnf_memory.py ./
COPY vnfs/dpi/main.py ./
COPY vnfs/dpi/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENV PYTHONUNBUFFERED=1
EXPOSE 9001/udp 8000 8001 8002 8003 8010
ENTRYPOINT ["/entrypoint.sh"]
