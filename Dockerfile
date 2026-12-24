FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg aria2 curl ca-certificates unzip \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://deno.land/install.sh | sh && \
    printf '#!/bin/sh\nif [ "$1" = "run" ]; then\n  shift\n  exec /root/.deno/bin/deno run --v8-flags=--max-old-space-size=128 "$@"\nfi\nexec /root/.deno/bin/deno "$@"\n' > /usr/local/bin/deno && \
    chmod +x /usr/local/bin/deno

ENV PATH="/usr/local/bin:/root/.deno/bin:${PATH}"

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY app.py index.html cookies.txt* ./

RUN mkdir -p /tmp/cache
ENV CACHE_DIR=/tmp/cache

CMD ["sh", "-c", "uvicorn app:app --host 0.0.0.0 --port ${PORT:-10000}"]
