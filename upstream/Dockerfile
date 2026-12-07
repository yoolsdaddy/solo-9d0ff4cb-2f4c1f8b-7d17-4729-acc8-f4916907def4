FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY fixture.py mock_upstream.py ./

ENV DATA_DIR=/data \
    UPSTREAM_NAME=a \
    FIXTURE_SIZE_MB=16 \
    MANIFEST_BLOCK_SIZE=262144 \
    FAULT_BLOCK_SIZE=262144

EXPOSE 8080

VOLUME ["/data"]

HEALTHCHECK --interval=3s --timeout=5s --start-period=8s --retries=10 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/admin/healthz', timeout=3)" || exit 1

CMD ["uvicorn", "mock_upstream:app", "--host", "0.0.0.0", "--port", "8080"]
