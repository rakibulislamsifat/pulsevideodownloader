# PulseDrop — video downloader

**Live demo:** https://pulsevideodownloader.onrender.com

A self-hosted web UI for downloading videos from YouTube and 1000+ other
sites (via yt-dlp), plus direct media links (HLS/DASH/MP4 via yt-dlp,
ffmpeg/ffprobe and streamlink fallbacks). Pick a quality, watch live
progress, cancel anytime, and download the finished file from your browser.

## Features

- Quality picker for single videos, playlists (capped), and direct links
- Live progress/speed/ETA, cancel (queued/download/merge/retry states),
  one download at a time with a visible queue
- 1080p-first default format (higher resolutions still selectable), 700 MB
  max file size, light retry/fragment budgets for small servers
- Optional shared-password gate (`PULSEDROP_ACCESS_PASSWORD`)
- SSRF blocking for private/metadata hosts; per-IP rate limiting;
  server-only cookies/proxy env vars
- Runs on Render's free tier via Docker (see `DEPLOY_GUIDE.md`)

## Run locally

```bash
docker build -t pulsedrop . && docker run --rm -p 8080:8080 pulsedrop
# or without Docker (needs ffmpeg/ffprobe + Deno/Node on PATH):
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python hello.py --serve   # http://localhost:8080
```

## Deploy on Render

1. Push to GitHub (never commit cookies, tokens, `.env`, or the SQLite DB).
2. Render → **New + → Blueprint** → connect the repo (`render.yaml` uses
   the Dockerfile, free plan, `singapore`, `/health` check).
3. Set the prompted env vars (`PULSEDROP_COOKIES_*`, `PULSEDROP_YT_*`,
   `PULSEDROP_PROXY`, optional `PULSEDROP_ACCESS_PASSWORD`).

Full details, free-tier limits and every env var: [`DEPLOY_GUIDE.md`](DEPLOY_GUIDE.md).
