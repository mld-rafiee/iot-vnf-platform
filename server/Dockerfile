# Build from the repository root:
#   docker build --file server/Dockerfile .
FROM python:3.11-slim
WORKDIR /app
COPY server/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server/main.py .
# UDP from the last VNF of each chain
EXPOSE 9100/udp
# Prometheus, one port per worker
EXPOSE 8000 8001
CMD ["python", "main.py"]
