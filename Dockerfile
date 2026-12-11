FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update \
 && apt-get install -y --no-install-recommends ffmpeg ca-certificates curl unzip \
 && rm -rf /var/lib/apt/lists/*

# Deno 2.3+ (JS runtime for yt-dlp; EJS solver support needs a modern runtime)
RUN curl -fsSL https://deno.land/install.sh | DENO_INSTALL=/usr/local sh -s v2.3.0 \
 && deno --version

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY hello.py ./hello.py
RUN useradd -m -u 10001 appuser && mkdir -p /app/tmp && chown -R appuser:appuser /app
USER appuser
ENV TMPDIR=/app/tmp

EXPOSE 8080
CMD ["sh", "-c", "gunicorn \"hello:APP\" --bind 0.0.0.0:${PORT:-8080} --workers 1 --threads 4 --worker-class gthread --timeout 300 --graceful-timeout 30"]
