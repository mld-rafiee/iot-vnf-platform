# Build from the repository root (iot_ports.py is shared with the firewall):
#   docker build --file edge/iot-simulator/Dockerfile .
FROM python:3.11-slim

WORKDIR /app

# Install dependencies first (Docker layer caching)
COPY edge/iot-simulator/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code, plus the port mapping shared with the firewall
COPY edge/iot-simulator/ .
COPY vnfs/shared/iot_ports.py .

# Default config path (can be overridden via K8s ConfigMap)
ENV CONFIG_PATH=config/simulation.yaml

CMD ["python", "main.py", "--config", "config/simulation.yaml"]
