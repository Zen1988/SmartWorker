FROM docker.io/library/python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SMARTWORKER_DATA_DIR=/data \
    SMARTWORKER_INSTANCES_DIR=/config/instances \
    SMARTWORKER_MOCK=true \
    SMARTWORKER_MULTI_MOCK=true \
    SMARTWORKER_HOST=0.0.0.0 \
    SMARTWORKER_PORT=8080

# openssh-client enables Data Domain SSH & NetWorker CLI-over-SSH adapters inside the container
RUN apt-get update \
    && apt-get install -y --no-install-recommends openssh-client \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY pyproject.toml README.md ./
COPY smartworker ./smartworker
COPY config ./config

RUN pip install --no-cache-dir ".[server]" \
    && useradd --create-home --uid 10001 smartworker \
    && mkdir -p /data/instances /config/instances \
    && chown -R smartworker:smartworker /app /data /config

USER smartworker

EXPOSE 8080
VOLUME ["/data", "/config"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=3)"

CMD ["sh", "-c", "smartworker serve --host ${SMARTWORKER_HOST} --port ${SMARTWORKER_PORT}"]
