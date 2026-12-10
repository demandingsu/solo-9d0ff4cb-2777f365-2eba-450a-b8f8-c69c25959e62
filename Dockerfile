# Quench-tank temperature recorder.
# Pure Python standard library: no pip dependencies, so the image builds even
# in restricted networks as long as the base image can be pulled.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    HOST=0.0.0.0 \
    LISTEN_PORTS=8080,8000 \
    PORT=8080 \
    DATA_DIR=/data \
    STAGING_MAX=64 \
    INSTRUMENT_ID=quench-tank-1

WORKDIR /app

# Only the application package is needed at runtime.
COPY app ./app
COPY server.py ./server.py

RUN mkdir -p /data

EXPOSE 8080 8000

# Healthcheck uses the stdlib only.
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=12 \
    CMD python -c "import urllib.request,sys; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).read()" || exit 1

# Run as root so the bind-mounted ./data directory is writable regardless of
# the host user; the service itself is a small stdlib HTTP server.
CMD ["python", "-m", "app.server"]
