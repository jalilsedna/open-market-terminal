# Container image for the open market terminal.
#
# One service: FastAPI serves the REST API and mounts the research MCP feed at /mcp.
# One auth gate covers both (see app/auth.py).
# The pins in requirements.txt are installed from the hashed lock.

# The base image is pinned by digest, so a moved tag never changes the build.
# The digest is the multi-arch index of python:3.12-slim.
FROM python:3.12-slim@sha256:05cda9777409a9c3ffddd94a4c476b79f0769a0b4857f0c7ed9226b6800b0d6f

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# build-essential: a package without a wheel may need a compiler.
# curl: the container healthcheck uses it.
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential curl \
    && rm -rf /var/lib/apt/lists/*

# Install the dependencies first, so the layer stays cached across code-only changes.
COPY requirements.txt requirements.lock ./
RUN pip install --upgrade pip==26.2.1 \
    && pip install --require-hashes -r requirements.lock

# The streaming SDK. services/stream.py imports it in-process.
# Streaming stays off by default. The SDK only lets the operator turn it on without a rebuild.
COPY requirements-stream.txt requirements-stream.lock ./
RUN pip install --require-hashes -r requirements-stream.lock

COPY . .

# A platform may set $PORT. The default is 8000.
# --proxy-headers and --forwarded-allow-ips make uvicorn trust X-Forwarded-Proto behind a TLS proxy.
# Then request.url.scheme is "https", and the session cookie is Secure.
# One worker is required: the in-memory cache, the schedulers and the stream workers live in one process.
# `exec` makes uvicorn PID 1, so a signal that is sent to the container reaches Python.
# `docker kill -s SIGUSR1` must land on the process that registered the stack dump (app/stack_dump.py).
EXPOSE 8000
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1 --proxy-headers --forwarded-allow-ips='*'"]
