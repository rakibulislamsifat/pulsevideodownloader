# PulseDrop Deployment Guide — Docker on Render (free tier)

PulseDrop is a long-running video downloader (Flask + yt-dlp + ffmpeg), so it
needs a server that stays up while a download runs. Render's free web service
works if you accept its limits (below). Vercel serverless functions time out
too quickly for this — don't deploy the backend there.

## Render free-tier limits you must know

- **512 MB RAM, 0.1 CPU** — downloads are slow; only **1 download runs at a
  time** (others queue visibly and start automatically when it finishes).
- **Spins down after ~15 idle minutes**; first request after that takes
  ~30–60 s to wake. Interrupted downloads are marked *failed* on restart.
- **Ephemeral disk** — uploaded cookies/temp files and finished downloads
  disappear on restart. Completed files auto-delete after
  `PULSEDROP_ARTIFACT_TTL_SECONDS` (default 2 hours).
- **~5 GB bandwidth/month** — the 700 MB max file size and 1080p-first
  default quality exist partly for this. Higher resolutions can still be
  picked per-video in the quality list.

## Deploy on Render (Blueprint, recommended)

1. Push this repo to GitHub (never commit `cookies.txt`, `.env`, tokens, or
   the SQLite DB — they are gitignored and dockerignored).
2. In Render: **New + → Blueprint**, connect the repo. `render.yaml` creates
   a **Docker** web service (free plan, region `singapore`, health check
   `/health`, auto-deploy on push).
3. Fill the `sync: false` env vars in the dashboard when prompted:
   `PULSEDROP_COOKIES_TXT` / `PULSEDROP_COOKIES_B64` (optional),
   `PULSEDROP_YT_PO_TOKEN`, `PULSEDROP_YT_VISITOR_DATA`,
   `PULSEDROP_PROXY`, and optionally `PULSEDROP_ACCESS_PASSWORD`.
4. Wait for the build (first build installs ffmpeg + Deno 2.3 + Python deps),
   open the Render URL, and check `/health` shows ffmpeg, ffprobe and a JS
   runtime available.

The Docker image runs **1 Gunicorn worker, 4 gthreads** — downloads stay as
threads in the same process (job state is in-memory/SQLite + local files, so
extra workers would split state and double RAM). Redis is optional and only
used for rate limiting / an external worker; it is not required.

## Local run

Docker:

```bash
docker build -t pulsedrop .
docker run --rm -p 8080:8080 -e PORT=8080 pulsedrop
# open http://localhost:8080  (check /health for ffmpeg/deno)
```

Without Docker (macOS/Linux; needs `ffmpeg`/`ffprobe` on PATH, Deno or Node):

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python hello.py --serve            # http://localhost:8080
# or: PORT=8080 .venv/bin/gunicorn "hello:APP" --bind 0.0.0.0:8080 --workers 1 --threads 4 --worker-class gthread
```

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `PORT` | `8080` | Listen port (Render injects it) |
| `PULSEDROP_COOKIES_TXT` / `PULSEDROP_COOKIES_B64` | unset | Server-side cookies (client-supplied cookie paths are ignored) |
| `PULSEDROP_YT_PO_TOKEN`, `PULSEDROP_YT_VISITOR_DATA` | unset | YouTube extractor hints |
| `PULSEDROP_PROXY` | unset | Server-side proxy (client-supplied proxies are ignored) |
| `PULSEDROP_ACCESS_PASSWORD` | unset | If set, every route except `/health` requires it: header `X-Pulse-Password`, cookie `PulseAccess`, or `/?password=…` once (sets a 30-day cookie). Unset = unchanged behaviour. |
| `PULSEDROP_MAX_FILE_SIZE_MB` | `700` | Reject/aren't-download files larger than this |
| `PULSEDROP_MAX_PLAYLIST_ITEMS` | `20` | Playlist cap (probe + download) |
| `PULSEDROP_CONCURRENT_FRAGMENTS` | `4` | yt-dlp fragment parallelism |
| `PULSEDROP_RETRIES` / `PULSEDROP_FRAGMENT_RETRIES` / `PULSEDROP_EXTRACTOR_RETRIES` | `8` / `8` / `4` | yt-dlp retry budgets |
| `PULSEDROP_MAX_CONCURRENT_DOWNLOADS` | `1` | Simultaneous download jobs (rest queue) |
| `PULSEDROP_ARTIFACT_TTL_SECONDS` | `7200` | Delete completed artifacts + job rows after this |
| `PULSEDROP_RATE_LIMIT_PER_MINUTE` | `30` | Per-IP limit on `/qualities`, `/direct-qualities`, `/playlist-qualities`, `/start-download` (in-memory; Redis limiter still applies if configured) |
| `PULSEDROP_ALLOW_PRIVATE_URLS` | unset | **Dev only** — disables SSRF blocking of private/metadata hosts |

## Security notes

- URLs pointing at private/loopback/link-local/cloud-metadata hosts are
  blocked (including direct links and short-URL redirect hops). Residual
  risk: yt-dlp/ffmpeg follow in-stream redirects and DNS can be rebound
  after the check — don't expose this publicly without
  `PULSEDROP_ACCESS_PASSWORD`.
- API payloads can no longer set proxy or cookies paths.
- Never commit `cookies.txt`, tokens, `.env`, or `pulsedrop_jobs.sqlite3`.
