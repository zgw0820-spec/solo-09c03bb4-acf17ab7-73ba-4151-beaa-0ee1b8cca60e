FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Application code and the seed-registry CLI helper.
COPY app ./app
COPY scripts ./scripts

RUN mkdir -p /data

ENV DATA_DIR=/data \
    HOST=0.0.0.0 \
    PORT=8000 \
    CACHE_QUOTA_BYTES=4194304 \
    ENABLE_RESET=true \
    SEED_ON_STARTUP=true \
    REGISTRY_BASE_URL=http://127.0.0.1:8000

VOLUME ["/data"]
EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=12 \
    CMD python -c "import urllib.request,sys; r=urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2); sys.exit(0 if r.status==200 else 1)"

# Single uvicorn worker: the global pull slot and in-memory job state require
# one process.  The embedded registry is served by the same process and the
# puller reaches it over loopback HTTP.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
