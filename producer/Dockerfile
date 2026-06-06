FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        g++ \
        librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=5 \
    CMD python3 -c "import os, time; f='/tmp/producer_healthy'; \
        exit(0 if os.path.exists(f) and time.time()-os.path.getmtime(f)<30 else 1)"

CMD ["python3", "-u", "producer.py"]
