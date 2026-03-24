import argparse
import atexit
import base64
import hashlib
import importlib.metadata
import logging
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import uuid
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlparse, urlsplit, urlunsplit

import imageio_ffmpeg
import yt_dlp
from flask import Flask, Response, g, jsonify, render_template_string, request, send_file
from redis import Redis
from yt_dlp import YoutubeDL


APP = Flask(__name__)
DOWNLOAD_DIR = Path(__file__).resolve().parent / "downloads"
DOWNLOAD_DIR.mkdir(exist_ok=True)
DB_PATH = Path(__file__).resolve().parent / "pulsedrop_jobs.sqlite3"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER = logging.getLogger("pulsedrop")

JOBS_LOCK = threading.Lock()
JOBS: dict[str, "DownloadJob"] = {}
QUALITY_CACHE_LOCK = threading.Lock()
QUALITY_CACHE: dict[str, tuple[float, dict]] = {}
QUALITY_CACHE_TTL_SECONDS = 600.0
QUALITY_CACHE_MAX_ENTRIES = 200
QUALITY_CACHE_SCHEMA = "v2"
REDIS_QUEUE_NAME = os.getenv("PULSEDROP_QUEUE_NAME", "pulsedrop-downloads")


class APIError(Exception):
    def __init__(self, message: str, status_code: int = 400, code: str = "bad_request"):
        super().__init__(message)
        self.message = message
        self.status_code = int(status_code)
        self.code = code


@dataclass
class DownloadJob:
    job_id: str
    mode: str
    status: str = "queued"
    progress_percent: float = 0.0
    speed_text: str = "0 B/s"
    eta_text: str = "--"
    detail: str = "Preparing"
    error: str = ""
    temp_dir: str = ""
    artifact_path: str = ""
    download_name: str = ""
    retry_count: int = 0
    created_at: float = field(default_factory=time.time)


def _db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with _db_connect() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                mode TEXT NOT NULL,
                status TEXT NOT NULL,
                progress_percent REAL NOT NULL,
                speed_text TEXT NOT NULL,
                eta_text TEXT NOT NULL,
                detail TEXT NOT NULL,
                error TEXT NOT NULL,
                temp_dir TEXT NOT NULL,
                artifact_path TEXT NOT NULL,
                download_name TEXT NOT NULL,
                retry_count INTEGER NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )


def persist_job(job: DownloadJob) -> None:
    now = time.time()
    with _db_connect() as conn:
        conn.execute(
            """
            INSERT INTO jobs (
                job_id, mode, status, progress_percent, speed_text, eta_text,
                detail, error, temp_dir, artifact_path, download_name, retry_count,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(job_id) DO UPDATE SET
                mode=excluded.mode,
                status=excluded.status,
                progress_percent=excluded.progress_percent,
                speed_text=excluded.speed_text,
                eta_text=excluded.eta_text,
                detail=excluded.detail,
                error=excluded.error,
                temp_dir=excluded.temp_dir,
                artifact_path=excluded.artifact_path,
                download_name=excluded.download_name,
                retry_count=excluded.retry_count,
                updated_at=excluded.updated_at
            """,
            (
                job.job_id,
                job.mode,
                job.status,
                job.progress_percent,
                job.speed_text,
                job.eta_text,
                job.detail,
                job.error,
                job.temp_dir,
                job.artifact_path,
                job.download_name,
                int(job.retry_count),
                float(job.created_at),
                float(now),
            ),
        )


def load_job_from_db(job_id: str) -> DownloadJob | None:
    with _db_connect() as conn:
        row = conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
    if not row:
        return None
    return DownloadJob(
        job_id=row["job_id"],
        mode=row["mode"],
        status=row["status"],
        progress_percent=float(row["progress_percent"]),
        speed_text=row["speed_text"],
        eta_text=row["eta_text"],
        detail=row["detail"],
        error=row["error"],
        temp_dir=row["temp_dir"],
        artifact_path=row["artifact_path"],
        download_name=row["download_name"],
        retry_count=int(row["retry_count"]),
        created_at=float(row["created_at"]),
    )


def list_recent_jobs(limit: int = 20) -> list[DownloadJob]:
    with _db_connect() as conn:
        rows = conn.execute(
            "SELECT * FROM jobs ORDER BY updated_at DESC LIMIT ?",
            (int(max(1, limit)),),
        ).fetchall()
    jobs: list[DownloadJob] = []
    for row in rows:
        jobs.append(
            DownloadJob(
                job_id=row["job_id"],
                mode=row["mode"],
                status=row["status"],
                progress_percent=float(row["progress_percent"]),
                speed_text=row["speed_text"],
                eta_text=row["eta_text"],
                detail=row["detail"],
                error=row["error"],
                temp_dir=row["temp_dir"],
                artifact_path=row["artifact_path"],
                download_name=row["download_name"],
                retry_count=int(row["retry_count"]),
                created_at=float(row["created_at"]),
            )
        )
    return jobs


def delete_job_from_db(job_id: str) -> None:
    with _db_connect() as conn:
        conn.execute("DELETE FROM jobs WHERE job_id = ?", (job_id,))


def _request_id() -> str:
    try:
        rid = getattr(g, "request_id", None)
        if isinstance(rid, str) and rid:
            return rid
    except Exception:
        pass
    return "n/a"


def _json_error(
    message: str,
    status_code: int = 400,
    *,
    code: str = "bad_request",
    details: dict | None = None,
) -> tuple[Response, int]:
    payload = {"error": message, "code": code, "request_id": _request_id()}
    if details:
        payload["details"] = details
    return jsonify(payload), status_code


@APP.before_request
def before_request_logging() -> None:
    incoming = request.headers.get("X-Request-ID") or request.headers.get("X-Request-Id")
    g.request_id = (incoming or uuid.uuid4().hex[:12]).strip()
    g.request_start = time.time()


@APP.after_request
def after_request_logging(response: Response) -> Response:
    elapsed_ms = int((time.time() - float(getattr(g, "request_start", time.time()))) * 1000)
    response.headers["X-Request-ID"] = _request_id()
    LOGGER.info(
        "request_complete request_id=%s method=%s path=%s status=%s elapsed_ms=%s",
        _request_id(),
        request.method,
        request.path,
        response.status_code,
        elapsed_ms,
    )
    return response


@APP.errorhandler(APIError)
def handle_api_error(exc: APIError) -> tuple[Response, int]:
    return _json_error(exc.message, exc.status_code, code=exc.code)


@APP.errorhandler(Exception)
def handle_unexpected_error(exc: Exception) -> tuple[Response, int]:
    LOGGER.exception("unhandled_exception request_id=%s", _request_id())
    return _json_error("Internal server error", 500, code="internal_error")


def _expect_json_payload() -> dict:
    payload = request.get_json(silent=True)
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        raise APIError("Request body must be a JSON object", 400, "invalid_payload")
    return payload


def _cache_key(mode: str, url: str, cookies_file: str | None, proxy_url: str | None) -> str:
    raw = "|".join([QUALITY_CACHE_SCHEMA, mode, url.strip(), cookies_file or "", proxy_url or ""])
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _quality_cache_get(mode: str, url: str, cookies_file: str | None, proxy_url: str | None) -> dict | None:
    key = _cache_key(mode, url, cookies_file, proxy_url)
    now = time.time()
    with QUALITY_CACHE_LOCK:
        cached = QUALITY_CACHE.get(key)
        if not cached:
            return None
        ts, value = cached
        if (now - ts) > QUALITY_CACHE_TTL_SECONDS:
            QUALITY_CACHE.pop(key, None)
            return None
        return dict(value)


def _quality_cache_set(mode: str, url: str, cookies_file: str | None, proxy_url: str | None, value: dict) -> None:
    key = _cache_key(mode, url, cookies_file, proxy_url)
    now = time.time()
    with QUALITY_CACHE_LOCK:
        if len(QUALITY_CACHE) >= QUALITY_CACHE_MAX_ENTRIES:
            oldest_key = min(QUALITY_CACHE.items(), key=lambda item: item[1][0])[0]
            QUALITY_CACHE.pop(oldest_key, None)
        QUALITY_CACHE[key] = (now, dict(value))


def _redis_url() -> str | None:
    return (os.getenv("PULSEDROP_REDIS_URL") or os.getenv("REDIS_URL") or "").strip() or None


def get_redis_connection() -> Redis | None:
    redis_url = _redis_url()
    if not redis_url:
        return None
    return Redis.from_url(redis_url)


def get_job_queue() -> Redis | None:
    return get_redis_connection()


def enqueue_download_job(
    job_id: str,
    mode: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
) -> bool:
    redis_conn = get_job_queue()
    if redis_conn is None:
        return False
    payload = {
        "job_id": job_id,
        "mode": mode,
        "url": url,
        "selector": selector,
        "label": label,
        "cookies_file": cookies_file or "",
        "proxy_url": proxy_url or "",
    }
    redis_conn.rpush(REDIS_QUEUE_NAME, json.dumps(payload))
    return True


def run_worker_loop() -> int:
    redis_conn = get_redis_connection()
    if redis_conn is None:
        print("Redis URL is not configured. Set REDIS_URL or PULSEDROP_REDIS_URL.", file=sys.stderr)
        return 2
    print(f"Starting Redis worker on queue '{REDIS_QUEUE_NAME}'")
    while True:
        item = redis_conn.blpop(REDIS_QUEUE_NAME, timeout=5)
        if not item:
            continue
        _, raw = item
        try:
            data = json.loads(raw.decode("utf-8"))
            process_download_job(
                str(data.get("job_id", "")),
                str(data.get("mode", "")),
                str(data.get("url", "")),
                str(data.get("selector", "")),
                str(data.get("label", "video")),
                str(data.get("cookies_file", "")).strip() or None,
                str(data.get("proxy_url", "")).strip() or None,
            )
        except Exception as exc:
            LOGGER.exception("worker_job_failed error=%s", str(exc))
    return 0


def detect_js_runtime() -> str | None:
    for runtime in ("node", "deno", "bun"):
        if shutil.which(runtime):
            return runtime
    return None


_COOKIE_ENV_LOCK = threading.Lock()
_COOKIE_ENV_PATH: str | None = None


def _cleanup_cookie_env_file() -> None:
    global _COOKIE_ENV_PATH
    if _COOKIE_ENV_PATH and os.path.isfile(_COOKIE_ENV_PATH):
        try:
            os.remove(_COOKIE_ENV_PATH)
        except Exception:
            pass


atexit.register(_cleanup_cookie_env_file)


def _resolve_cookie_file(cookies_file: str | None) -> str | None:
    supplied = (cookies_file or "").strip()
    if supplied:
        if not os.path.isfile(supplied):
            raise ValueError("Cookies file path not found")
        return supplied

    global _COOKIE_ENV_PATH
    with _COOKIE_ENV_LOCK:
        if _COOKIE_ENV_PATH and os.path.isfile(_COOKIE_ENV_PATH):
            return _COOKIE_ENV_PATH

        raw_cookies = (os.getenv("PULSEDROP_COOKIES_TXT") or "").strip()
        b64_cookies = (os.getenv("PULSEDROP_COOKIES_B64") or "").strip()
        cookie_text = ""

        if raw_cookies:
            cookie_text = raw_cookies
        elif b64_cookies:
            try:
                cookie_text = base64.b64decode(b64_cookies).decode("utf-8", errors="replace")
            except Exception as exc:
                raise ValueError("Invalid PULSEDROP_COOKIES_B64 value") from exc

        if not cookie_text:
            local_candidates = [
                Path.cwd() / "cookies.txt",
                Path(__file__).resolve().parent / "cookies.txt",
            ]
            for candidate in local_candidates:
                try:
                    if candidate.is_file():
                        return str(candidate)
                except Exception:
                    continue
            return None

        handle = tempfile.NamedTemporaryFile(prefix="pulsedrop_cookies_", suffix=".txt", delete=False, mode="w", encoding="utf-8")
        try:
            handle.write(cookie_text)
            handle.flush()
        finally:
            handle.close()
        _COOKIE_ENV_PATH = handle.name
        return _COOKIE_ENV_PATH


def _cookie_env_health() -> dict:
    available = bool((os.getenv("PULSEDROP_COOKIES_TXT") or "").strip() or (os.getenv("PULSEDROP_COOKIES_B64") or "").strip())
    if not available:
        return {"available": False, "resolved": False, "valid_format": False}

    try:
        resolved = _resolve_cookie_file(None)
    except Exception:
        return {"available": True, "resolved": False, "valid_format": False}

    if not resolved or not os.path.isfile(resolved):
        return {"available": True, "resolved": False, "valid_format": False}

    valid_format = False
    try:
        with open(resolved, "r", encoding="utf-8", errors="replace") as fh:
            head = fh.read(1024)
        lowered = head.lower()
        valid_format = ("netscape" in lowered) or ("youtube.com" in lowered)
    except Exception:
        valid_format = False

    return {"available": True, "resolved": True, "valid_format": valid_format}


def _yt_dlp_version() -> str:
    try:
        return importlib.metadata.version("yt-dlp")
    except Exception:
        return "unknown"


def _resolve_proxy_url(user_proxy: str | None) -> str | None:
    # Priority: user-supplied > environment variable > None
    if user_proxy and (user_proxy := user_proxy.strip()):
        return user_proxy
    env_proxy = (os.getenv("PULSEDROP_PROXY") or "").strip()
    if env_proxy:
        return env_proxy
    return None


init_db()


HTML_TEMPLATE = """
<!doctype html>
<html lang=\"en\">
<head>
  <meta charset=\"utf-8\">
  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">
  <title>PulseDrop Downloader</title>
  <style>
    @import url('https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@400;500;700&family=Sora:wght@600;700&display=swap');

    :root {
            --ink: #fdf7ed;
            --muted: #dccfb8;
            --bg-deep: #120f16;
            --bg-mid: #23192c;
            --line: rgba(255, 245, 224, 0.14);
            --line-strong: rgba(255, 245, 224, 0.24);
            --orange: #ff9f5a;
            --mint: #5ff6b5;
            --danger: #ff6868;
            --card: rgba(255, 255, 255, 0.04);
            --card-strong: rgba(255, 255, 255, 0.065);
            --glow: 0 16px 48px rgba(255, 159, 90, 0.17);
            --radius-xl: 24px;
            --radius-lg: 16px;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      color: var(--ink);
      font-family: \"Space Grotesk\", \"Segoe UI\", sans-serif;
      background:
        radial-gradient(900px 500px at 8% -10%, rgba(255,147,79,0.22), transparent 60%),
        radial-gradient(900px 500px at 100% 110%, rgba(86,243,154,0.18), transparent 62%),
        linear-gradient(155deg, var(--bg-deep), var(--bg-mid));
            padding: 24px;
      display: grid;
      place-items: center;
    }
    .shell {
            position: relative;
            overflow: hidden;
            width: min(980px, 100%);
            border-radius: var(--radius-xl);
            padding: 28px;
            border: 1px solid var(--line);
            background: linear-gradient(180deg, rgba(255,255,255,0.075), rgba(255,255,255,0.028));
      box-shadow: var(--glow);
      backdrop-filter: blur(8px);
    }
        .shell::before {
            content: "";
            position: absolute;
            inset: 0;
            pointer-events: none;
            background:
                radial-gradient(450px 220px at 0% 0%, rgba(255, 159, 90, 0.1), transparent 70%),
                radial-gradient(420px 220px at 100% 100%, rgba(95, 246, 181, 0.08), transparent 70%);
            z-index: 0;
        }
        .shell > * {
            position: relative;
            z-index: 1;
        }
        .app-top {
            margin-bottom: 12px;
        }
        .eyebrow {
            display: inline-flex;
            align-items: center;
            gap: 8px;
            margin-bottom: 8px;
            color: #ffd3ab;
            letter-spacing: 0.08em;
            font-size: 0.74rem;
            text-transform: uppercase;
            border: 1px solid rgba(255, 159, 90, 0.35);
            border-radius: 999px;
            padding: 6px 10px;
            background: rgba(255, 159, 90, 0.11);
        }
        .eyebrow-dot {
            width: 7px;
            height: 7px;
            border-radius: 999px;
            background: var(--mint);
            box-shadow: 0 0 0 6px rgba(95, 246, 181, 0.12);
        }
    .title {
      margin: 0;
      font-family: \"Sora\", \"Space Grotesk\", sans-serif;
      font-size: clamp(1.8rem, 4.7vw, 3rem);
      letter-spacing: 0.02em;
    }
    .subtitle {
            margin: 10px 0 16px;
      color: var(--muted);
            font-size: 1.02rem;
            max-width: 66ch;
    }
        .badge-row {
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
            margin-bottom: 16px;
        }
        .badge {
            display: inline-flex;
            align-items: center;
            gap: 8px;
            padding: 7px 11px;
            border-radius: 999px;
            font-size: 0.8rem;
            border: 1px solid var(--line);
            color: var(--muted);
            background: rgba(255,255,255,0.04);
        }
        .badge.ok { color: #b8ffd8; border-color: rgba(86, 243, 154, 0.52); }
        .badge.warn { color: #ffd6a8; border-color: rgba(255, 193, 102, 0.5); }
        .badge.err { color: #ffd0d0; border-color: rgba(255, 103, 103, 0.5); }
    .section {
            margin-top: 14px;
      border: 1px solid var(--line);
            border-radius: var(--radius-lg);
            padding: 16px;
            background:
                linear-gradient(180deg, var(--card-strong), rgba(0, 0, 0, 0.2)),
                radial-gradient(220px 90px at 0% 0%, rgba(255, 159, 90, 0.07), transparent 72%);
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.06);
            animation: rise 0.45s ease both;
    }
        .section:nth-of-type(2) { animation-delay: 0.05s; }
        .section:nth-of-type(3) { animation-delay: 0.1s; }
        .section:nth-of-type(4) { animation-delay: 0.15s; }
    .section h2 {
            margin: 0 0 11px;
      font-family: \"Sora\", \"Space Grotesk\", sans-serif;
            font-size: 1.08rem;
            letter-spacing: 0.01em;
        }
        .section-note {
            margin-top: 10px;
            color: var(--muted);
            font-size: 0.88rem;
            line-height: 1.42;
    }
    .grid { display: grid; gap: 12px; }
    .input {
      width: 100%;
            background: rgba(7, 5, 9, 0.34);
      color: var(--ink);
      border: 1px solid var(--line);
            border-radius: 13px;
      padding: 13px 14px;
      font-size: 1rem;
      outline: none;
      transition: border-color 0.2s ease, box-shadow 0.2s ease, background 0.2s ease;
    }
    .input:focus {
      border-color: rgba(86, 243, 154, 0.7);
            box-shadow: 0 0 0 3px rgba(86, 243, 154, 0.15);
            background: rgba(9, 7, 11, 0.4);
    }
        .row { display: flex; flex-wrap: wrap; gap: 12px; align-items: center; justify-content: space-between; }
        .stack-row {
            display: flex;
            gap: 8px;
            align-items: center;
        }
    .btn {
      border: none;
            border-radius: 12px;
      padding: 12px 18px;
            font-size: 0.95rem;
      font-weight: 700;
      color: #1d130b;
      cursor: pointer;
      background: linear-gradient(135deg, #ffc166, var(--orange));
      transition: transform 0.14s ease, box-shadow 0.2s ease, filter 0.2s ease;
      box-shadow: 0 6px 18px rgba(255, 147, 79, 0.24);
    }
    .btn:hover {
      transform: translateY(-1px);
      filter: brightness(1.03);
    }
    .btn:active {
      transform: translateY(0);
    }
    .btn:disabled {
      opacity: 0.7;
      cursor: not-allowed;
      transform: none;
      box-shadow: none;
    }
        .icon-btn {
            min-width: 44px;
            padding: 10px 14px;
            font-size: 1.15rem;
            line-height: 1;
        }
        .danger-btn {
            margin-top: 10px;
            color: #ffe9e9;
            background: linear-gradient(135deg, #ff7a7a, #d94f4f);
            box-shadow: 0 6px 18px rgba(217, 79, 79, 0.26);
        }
        .meta { color: var(--muted); display: grid; gap: 6px; font-size: 0.92rem; }
        .meta-block { margin-top: 10px; }
    .table-scroll { overflow-x: auto; }
    table {
            width: 100%; border-collapse: collapse; margin-top: 10px;
            border: 1px solid var(--line); border-radius: 12px; overflow: hidden; font-size: 0.9rem;
            background: rgba(0, 0, 0, 0.2);
    }
    th, td { text-align: left; padding: 10px; border-bottom: 1px solid rgba(255, 255, 255, 0.08); }
        th {
            color: var(--muted);
            background: rgba(255, 255, 255, 0.045);
            font-weight: 600;
            letter-spacing: 0.01em;
        }
    tr:hover td { background: rgba(255, 255, 255, 0.02); }
    .hidden { display: none; }
    .row-action {
      border: none; border-radius: 10px; background: linear-gradient(135deg, #5af2b6, #8affcf);
      color: #1b150f; font-weight: 700; padding: 8px 10px; cursor: pointer;
      transition: transform 0.14s ease, filter 0.2s ease;
    }
    .row-action:hover {
      transform: translateY(-1px);
      filter: brightness(1.03);
    }
        .queue-wrap {
            margin-top: 10px;
            padding: 11px;
            border: 1px dashed var(--line-strong);
            border-radius: 12px;
            background: rgba(255, 255, 255, 0.02);
        }
        .queue-title {
            font-size: 0.84rem;
            color: var(--muted);
            letter-spacing: 0.04em;
            text-transform: uppercase;
        }
        .queue-list {
            margin-top: 6px;
            max-height: 200px;
            overflow-y: auto;
            display: grid;
            gap: 7px;
        }
    .progress-wrap { margin-top: 10px; }
        .progress-bar { height: 12px; border-radius: 999px; background: rgba(255,255,255,0.12); overflow: hidden; }
    .progress-fill { height: 100%; width: 0%; background: linear-gradient(90deg, var(--mint), #84ffc7); }
        @keyframes rise {
            from {
                opacity: 0;
                transform: translateY(8px);
            }
            to {
                opacity: 1;
                transform: translateY(0);
            }
        }
    @media (max-width: 768px) {
            body { padding: 10px; place-items: stretch; }
            .shell { width: 100%; border-radius: 14px; padding: 14px; }
      .section { padding: 12px; }
      .row { flex-direction: column; align-items: stretch; }
      .btn { width: 100%; padding: 12px 14px; }
            .icon-btn { width: 100%; }
            .stack-row { flex-direction: column; align-items: stretch; }
      .row-action { width: 100%; }
      table, thead, tbody, th, td, tr { display: block; width: 100%; }
      thead { display: none; }
      table { border: none; margin-top: 8px; }
      tr {
        border: 1px solid var(--line);
        border-radius: 12px;
        background: var(--card);
        margin-bottom: 10px;
        padding: 8px;
      }
      td {
        border: none;
        padding: 6px 4px;
        display: flex;
        justify-content: space-between;
        gap: 10px;
        align-items: center;
        font-size: 0.86rem;
      }
      td::before {
        content: attr(data-label);
        color: var(--muted);
        font-size: 0.78rem;
      }
    }
    @media (max-width: 520px) {
      .subtitle { font-size: 0.92rem; }
      .input { font-size: 0.94rem; padding: 11px 12px; }
      .badge { font-size: 0.76rem; }
    }
  </style>
</head>
<body>
  <div class=\"shell\">
        <div class=\"app-top\">
            <span class=\"eyebrow\"><span class=\"eyebrow-dot\"></span>Pro Download Console</span>
        </div>
    <h1 class=\"title\">PulseDrop Downloader</h1>
        <p class=\"subtitle\">Pick quality first, then download with a stable browser-native flow for single videos, playlists, and direct links.</p>
        <div class=\"badge-row\" id=\"health-badges\"></div>

    <section class=\"section\">
      <h2>Single Video Downloader</h2>
      <form id=\"quality-form\" class=\"grid\">
        <input id=\"video-url\" class=\"input\" type=\"text\" placeholder=\"Paste YouTube / Facebook / Instagram / TikTok video link\" required>
                <input id=\"net-proxy\" class=\"input\" type=\"text\" placeholder=\"Optional proxy (e.g. http://127.0.0.1:7890)\">
                <input id=\"net-cookies\" class=\"input\" type=\"text\" placeholder=\"Optional cookies.txt full path (e.g. E:/Javascript/Python/cookies.txt)\">
        <div class=\"row\"><button class=\"btn\" type=\"submit\">Show Available Quality</button></div>
      </form>

            <div id=\"quality-info\" class=\"meta meta-block\"></div>
      <div id=\"quality-table-wrap\" class=\"hidden\">
        <div class=\"table-scroll\">
          <table>
            <thead><tr><th>Quality</th><th>Estimated Size</th><th>Action</th></tr></thead>
            <tbody id=\"quality-table-body\"></tbody>
          </table>
        </div>
      </div>

      <div id=\"single-progress\" class=\"progress-wrap hidden\">
        <div class=\"meta\" id=\"single-progress-text\">Preparing...</div>
        <div class=\"progress-bar\"><div id=\"single-progress-fill\" class=\"progress-fill\"></div></div>
      </div>
    </section>

    <section class=\"section\">
            <h2>Playlist Downloader</h2>
      <form id=\"playlist-form\" class=\"grid\">
        <input id=\"playlist-url\" class=\"input\" type=\"text\" placeholder=\"Paste playlist link\" required>
                <div class=\"row\"><button class=\"btn\" type=\"submit\">Show Playlist Quality</button></div>
      </form>
            <div id=\"playlist-info\" class=\"meta meta-block\"></div>
            <div id=\"playlist-table-wrap\" class=\"hidden\">
                <div class=\"table-scroll\">
                    <table>
                        <thead><tr><th>Quality</th><th>Per Video</th><th>Approx Total</th><th>Action</th></tr></thead>
                        <tbody id=\"playlist-table-body\"></tbody>
                    </table>
                </div>
            </div>
      <div id=\"playlist-progress\" class=\"progress-wrap hidden\">
        <div class=\"meta\" id=\"playlist-progress-text\">Preparing...</div>
        <div class=\"progress-bar\"><div id=\"playlist-progress-fill\" class=\"progress-fill\"></div></div>
      </div>
            <div class=\"section-note\">Playlist is downloaded sequentially and returned as a single ZIP file.</div>
    </section>

    <section class=\"section\">
      <h2>Any Video Downloader (Direct Link)</h2>
      <form id=\"direct-form\" class=\"grid\">
                <div class=\"stack-row\">
                    <input id=\"direct-url\" class=\"input\" type=\"text\" placeholder=\"Paste any direct/public video page or file link\" required>
                    <button type=\"button\" id=\"direct-add-btn\" class=\"btn icon-btn\" title=\"Add another URL to queue\">+</button>
        </div>
                <div id=\"direct-queue-wrap\" class=\"queue-wrap hidden\">
                    <strong class=\"queue-title\">Queue</strong>
                    <div id=\"direct-queue-list\" class=\"queue-list\"></div>
        </div>
        <div class=\"row\"><button class=\"btn\" type=\"submit\" id=\"direct-submit-btn\">Show Quality + Size</button></div>
      </form>
            <div id=\"direct-info\" class=\"meta meta-block\"></div>
            <div id=\"direct-table-wrap\" class=\"hidden\">
                <div class=\"table-scroll\">
                    <table>
                        <thead><tr><th>Quality</th><th>Estimated Size</th><th>Action</th></tr></thead>
                        <tbody id=\"direct-table-body\"></tbody>
                    </table>
                </div>
            </div>
      <div id=\"direct-progress\" class=\"progress-wrap hidden\">
        <div class=\"meta\" id=\"direct-progress-text\">Preparing...</div>
        <div class=\"progress-bar\"><div id=\"direct-progress-fill\" class=\"progress-fill\"></div></div>
                <button type=\"button\" id=\"direct-cancel-btn\" class=\"btn danger-btn\">Cancel Download</button>
      </div>
            <div class=\"section-note\">Use this when you only have a public video page or direct file URL. Add multiple links with <strong>+</strong> to process in queue.</div>
    </section>
  </div>

  <script>
    const qualityForm = document.getElementById('quality-form');
    const qualityInfo = document.getElementById('quality-info');
    const qualityWrap = document.getElementById('quality-table-wrap');
    const qualityBody = document.getElementById('quality-table-body');
    const singleProgress = document.getElementById('single-progress');
    const singleProgressText = document.getElementById('single-progress-text');
    const singleProgressFill = document.getElementById('single-progress-fill');

    const playlistForm = document.getElementById('playlist-form');
    const playlistInfo = document.getElementById('playlist-info');
    const playlistWrap = document.getElementById('playlist-table-wrap');
    const playlistBody = document.getElementById('playlist-table-body');
    const playlistProgress = document.getElementById('playlist-progress');
    const playlistProgressText = document.getElementById('playlist-progress-text');
    const playlistProgressFill = document.getElementById('playlist-progress-fill');

    const directForm = document.getElementById('direct-form');
    const directInfo = document.getElementById('direct-info');
    const directWrap = document.getElementById('direct-table-wrap');
    const directBody = document.getElementById('direct-table-body');
    const directProgress = document.getElementById('direct-progress');
    const directProgressText = document.getElementById('direct-progress-text');
    const directProgressFill = document.getElementById('direct-progress-fill');
    const healthBadges = document.getElementById('health-badges');
    const ACTIVE_JOBS_STORAGE_KEY = 'pulseActiveJobs';
    const DOWNLOADED_JOBS_STORAGE_KEY = 'pulseDownloadedJobs';
    const activePollers = {};

    function getActiveJobs() {
      try {
        const raw = localStorage.getItem(ACTIVE_JOBS_STORAGE_KEY);
        if (!raw) return {};
        const parsed = JSON.parse(raw);
        return parsed && typeof parsed === 'object' ? parsed : {};
      } catch (err) {
        return {};
      }
    }

    function setActiveJob(mode, jobId) {
      const jobs = getActiveJobs();
      jobs[mode] = jobId;
      localStorage.setItem(ACTIVE_JOBS_STORAGE_KEY, JSON.stringify(jobs));
    }

    function clearActiveJob(mode, jobId) {
      const jobs = getActiveJobs();
      if (jobId && jobs[mode] && jobs[mode] !== jobId) return;
      delete jobs[mode];
      localStorage.setItem(ACTIVE_JOBS_STORAGE_KEY, JSON.stringify(jobs));
    }

    function getDownloadedJobs() {
      try {
        const raw = localStorage.getItem(DOWNLOADED_JOBS_STORAGE_KEY);
        if (!raw) return {};
        const parsed = JSON.parse(raw);
        return parsed && typeof parsed === 'object' ? parsed : {};
      } catch (err) {
        return {};
      }
    }

    function markDownloadedJob(jobId) {
      if (!jobId) return;
      const done = getDownloadedJobs();
      done[jobId] = Date.now();
      localStorage.setItem(DOWNLOADED_JOBS_STORAGE_KEY, JSON.stringify(done));
    }

    function hasDownloadedJob(jobId) {
      const done = getDownloadedJobs();
      return !!done[jobId];
    }

    function renderManualDownload(textNode, jobId, prefix = 'Completed.') {
      textNode.textContent = `${prefix} `;
      const link = document.createElement('a');
      link.href = '/download-result/' + encodeURIComponent(jobId);
      link.textContent = 'Download file';
      link.style.color = '#7be7bb';
      link.style.textDecoration = 'underline';
      textNode.appendChild(link);
    }

    function triggerNativeDownload(jobId) {
      const href = '/download-result/' + encodeURIComponent(jobId);
      const anchor = document.createElement('a');
      anchor.href = href;
      anchor.setAttribute('download', '');
      anchor.style.display = 'none';
      document.body.appendChild(anchor);
      anchor.click();
      document.body.removeChild(anchor);
    }

        function showBadges(items) {
            healthBadges.innerHTML = '';
            for (const item of items) {
                const span = document.createElement('span');
                span.className = `badge ${item.level}`;
                span.textContent = `${item.label}: ${item.value}`;
                healthBadges.appendChild(span);
            }
        }

        async function loadHealth() {
            try {
                const resp = await fetch('/health');
                const data = await resp.json();
                if (!resp.ok) {
                    showBadges([{ label: 'Service', value: 'Health check failed', level: 'err' }]);
                    return;
                }

                showBadges([
                    {
                        label: 'FFmpeg',
                        value: data.ffmpeg.available ? 'Available' : 'Missing',
                        level: data.ffmpeg.available ? 'ok' : 'warn',
                    },
                    {
                        label: 'JS Runtime',
                        value: data.js_runtime.available ? data.js_runtime.name : 'Missing',
                        level: data.js_runtime.available ? 'ok' : 'warn',
                    },
                    {
                        label: 'SQLite',
                        value: data.sqlite.available ? 'Ready' : 'Error',
                        level: data.sqlite.available ? 'ok' : 'err',
                    },
                    {
                        label: 'API Status',
                        value: data.status,
                        level: data.status === 'ok' ? 'ok' : 'warn',
                    },
                ]);
            } catch (err) {
                showBadges([{ label: 'Service', value: 'Offline', level: 'err' }]);
            }
        }

        function netOptions() {
            const proxy = (document.getElementById('net-proxy').value || '').trim();
            const cookies = (document.getElementById('net-cookies').value || '').trim();
            return { proxy, cookies };
        }

        async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 18000) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);
      try {
        const resp = await fetch(url, { ...options, signal: controller.signal });
        const data = await resp.json();
        return { resp, data };
      } finally {
        clearTimeout(timer);
      }
    }

        async function fetchJsonWithOneRetry(url, options = {}, timeoutMs = 18000, retryTimeoutMs = 30000) {
            try {
                const first = await fetchJsonWithTimeout(url, options, timeoutMs);
                return { ...first, retried: false };
            } catch (err) {
                if (!(err && err.name === 'AbortError')) {
                    throw err;
                }
                const second = await fetchJsonWithTimeout(url, options, retryTimeoutMs);
                return { ...second, retried: true };
            }
        }

    async function startDownloadJob(payload, mode) {
      const resp = await fetch('/start-download', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      const data = await resp.json();
            if (!resp.ok) {
                const req = data.request_id ? ` [request ${data.request_id}]` : '';
                throw new Error((data.error || 'Unable to start download') + req);
            }
      setActiveJob(mode, data.job_id);
      pollJob(data.job_id, mode);
    }

    async function pollJob(jobId, mode, opts = {}) {
      const restored = !!opts.restored;
      if (activePollers[mode]) {
        clearInterval(activePollers[mode]);
      }
      let wrap, text, fill;
      if (mode === 'single') {
        wrap = singleProgress;
        text = singleProgressText;
        fill = singleProgressFill;
      } else if (mode === 'playlist') {
        wrap = playlistProgress;
        text = playlistProgressText;
        fill = playlistProgressFill;
      } else {
        wrap = directProgress;
        text = directProgressText;
        fill = directProgressFill;
      }

      wrap.classList.remove('hidden');

      const timer = setInterval(async () => {
        try {
          const resp = await fetch('/download-status/' + encodeURIComponent(jobId));
          const state = await resp.json();
          if (!resp.ok) throw new Error(state.error || 'Status check failed');

          fill.style.width = Math.max(0, Math.min(100, state.progress_percent || 0)) + '%';
          const retryNote = state.retry_count ? ` | retries ${state.retry_count}` : '';
          text.textContent = `${state.status} | ${state.progress_percent.toFixed(1)}% | ${state.speed_text} | ETA ${state.eta_text}${retryNote} | ${state.detail}`;

          if (state.status === 'completed') {
            clearInterval(timer);
            delete activePollers[mode];
            clearActiveJob(mode, jobId);
            const alreadyDownloaded = hasDownloadedJob(jobId);
            if (mode === 'direct') {
              if (restored || alreadyDownloaded) {
                renderManualDownload(text, jobId);
              } else {
                text.textContent = 'Completed. Starting browser download...';
                triggerNativeDownload(jobId);
                markDownloadedJob(jobId);
              }
              
              // Process next in queue after 2 seconds
              currentDownloadJobId = null;
              setTimeout(() => {
                const queue = getDirectQueue();
                if (queue.length > 0) {
                  directInfo.textContent = 'Processing next in queue...';
                  processDirectQueue();
                } else {
                  directInfo.textContent = 'Queue complete!';
                  directProgress.classList.add('hidden');
                }
              }, 2000);
            } else {
              if (restored || alreadyDownloaded) {
                renderManualDownload(text, jobId);
              } else {
                text.textContent = 'Completed. Starting browser download...';
                triggerNativeDownload(jobId);
                markDownloadedJob(jobId);
              }
            }
          }
          if (state.status === 'failed' || state.status === 'cancelled') {
            clearInterval(timer);
            delete activePollers[mode];
            clearActiveJob(mode, jobId);
            const message = state.status === 'cancelled' ? 'Cancelled' : 'Failed';
            text.textContent = `${message}: ${state.error}`;
            if (mode === 'direct') {
              currentDownloadJobId = null;
              // Try next in queue after 2 seconds
              setTimeout(() => {
                const queue = getDirectQueue();
                if (queue.length > 0) {
                  directInfo.textContent = 'Failed. Processing next in queue...';
                  processDirectQueue();
                } else {
                  directProgress.classList.add('hidden');
                }
              }, 2000);
            }
          }
        } catch (err) {
          clearInterval(timer);
          delete activePollers[mode];
          text.textContent = 'Failed to poll status';
          if (mode === 'direct') {
            currentDownloadJobId = null;
            setTimeout(() => {
              const queue = getDirectQueue();
              if (queue.length > 0) {
                processDirectQueue();
              } else {
                directProgress.classList.add('hidden');
              }
            }, 2000);
          }
        }
      }, 1000);
      activePollers[mode] = timer;
    }

    function renderRows(url, rows) {
      qualityBody.innerHTML = '';
      for (const row of rows) {
        const tr = document.createElement('tr');
        const quality = document.createElement('td');
        const size = document.createElement('td');
        const action = document.createElement('td');
        const btn = document.createElement('button');
        quality.setAttribute('data-label', 'Quality');
        size.setAttribute('data-label', 'Estimated Size');
        action.setAttribute('data-label', 'Action');

        quality.textContent = row.label;
        size.textContent = row.size_text;
        btn.textContent = 'Download';
        btn.className = 'row-action';
        btn.type = 'button';
        btn.onclick = async () => {
          singleProgressFill.style.width = '0%';
          singleProgressText.textContent = 'Starting...';
          await startDownloadJob({
            mode: 'single',
            url,
            selector: row.selector,
            label: row.label,
                        ...netOptions(),
          }, 'single');
        };

        action.appendChild(btn);
        tr.appendChild(quality);
        tr.appendChild(size);
        tr.appendChild(action);
        qualityBody.appendChild(tr);
      }
    }

        function renderPlaylistRows(url, rows) {
            playlistBody.innerHTML = '';
            for (const row of rows) {
                const tr = document.createElement('tr');
                const quality = document.createElement('td');
                const perVideo = document.createElement('td');
                const total = document.createElement('td');
                const action = document.createElement('td');
                const btn = document.createElement('button');
                quality.setAttribute('data-label', 'Quality');
                perVideo.setAttribute('data-label', 'Per Video');
                total.setAttribute('data-label', 'Approx Total');
                action.setAttribute('data-label', 'Action');

                quality.textContent = row.label;
                perVideo.textContent = row.size_text;
                total.textContent = row.total_size_text || 'Unknown';
                btn.textContent = 'Download ZIP';
                btn.className = 'row-action';
                btn.type = 'button';
                btn.onclick = async () => {
                    playlistProgressFill.style.width = '0%';
                    playlistProgressText.textContent = 'Starting...';
                    await startDownloadJob({
                        mode: 'playlist',
                        url,
                        selector: row.selector,
                        label: row.label,
                        ...netOptions(),
                    }, 'playlist');
                };

                action.appendChild(btn);
                tr.appendChild(quality);
                tr.appendChild(perVideo);
                tr.appendChild(total);
                tr.appendChild(action);
                playlistBody.appendChild(tr);
            }
        }

        function renderDirectRows(url, rows) {
            directBody.innerHTML = '';
            for (const row of rows) {
                const tr = document.createElement('tr');
                const quality = document.createElement('td');
                const size = document.createElement('td');
                const action = document.createElement('td');
                const btn = document.createElement('button');
                quality.setAttribute('data-label', 'Quality');
                size.setAttribute('data-label', 'Estimated Size');
                action.setAttribute('data-label', 'Action');

                quality.textContent = row.label;
                size.textContent = row.size_text;
                btn.textContent = 'Download';
                btn.className = 'row-action';
                btn.type = 'button';
                btn.onclick = async () => {
                    directProgressFill.style.width = '0%';
                    directProgressText.textContent = 'Starting...';
                    const payload = {
                        mode: 'direct',
                        url,
                        selector: row.selector,
                        label: row.label,
                        ...netOptions(),
                    };
                    const resp = await fetch('/start-download', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(payload),
                    });
                    const data = await resp.json();
                    if (!resp.ok) {
                        const req = data.request_id ? ` [request ${data.request_id}]` : '';
                        directProgressText.textContent = 'Failed: ' + (data.error || 'Unable to start download') + req;
                        return;
                    }
                    currentDownloadJobId = data.job_id;
                    setActiveJob('direct', data.job_id);
                    pollJob(data.job_id, 'direct');
                };

                action.appendChild(btn);
                tr.appendChild(quality);
                tr.appendChild(size);
                tr.appendChild(action);
                directBody.appendChild(tr);
            }
        }

    qualityForm.addEventListener('submit', async (ev) => {
      ev.preventDefault();
      qualityWrap.classList.add('hidden');
      const qualitySubmit = qualityForm.querySelector('button[type="submit"]');
      qualitySubmit.disabled = true;
      qualityInfo.textContent = 'Loading available qualities (fast mode)...';
      const url = document.getElementById('video-url').value;

      try {
                const { resp, data, retried } = await fetchJsonWithOneRetry('/qualities', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ url, ...netOptions() })
                }, 18000, 32000);

        if (!resp.ok) {
                    const req = data.request_id ? ` [request ${data.request_id}]` : '';
                    qualityInfo.textContent = (data.error || 'Unable to read quality list') + req;
          return;
        }

                const warning = data.warning ? ` | ${data.warning}` : '';
        const cacheNote = data.cached ? ' | cached' : '';
                const retryNote = retried ? ' | retried' : '';
                qualityInfo.textContent = data.title + ' | ' + data.platform + cacheNote + retryNote + warning;
        renderRows(url, data.qualities);
        qualityWrap.classList.remove('hidden');
      } catch (err) {
        qualityInfo.textContent = (err && err.name === 'AbortError')
                    ? 'Quality lookup timed out twice. Add cookies.txt path in Network options (or place cookies.txt beside hello.py) and retry.'
          : 'Request failed. Please try again.';
      } finally {
        qualitySubmit.disabled = false;
      }
    });

    playlistForm.addEventListener('submit', async (ev) => {
      ev.preventDefault();
      const url = document.getElementById('playlist-url').value;
      const playlistSubmit = playlistForm.querySelector('button[type="submit"]');
      playlistSubmit.disabled = true;
            playlistWrap.classList.add('hidden');
            playlistInfo.textContent = 'Loading playlist quality options (fast mode)...';
      try {
                const { resp, data, retried } = await fetchJsonWithOneRetry('/playlist-qualities', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ url, ...netOptions() })
                }, 22000, 38000);
                if (!resp.ok) {
                    const req = data.request_id ? ` [request ${data.request_id}]` : '';
                    playlistInfo.textContent = (data.error || 'Unable to read playlist quality list') + req;
                    return;
                }

                const countInfo = data.entry_count ? ` | ${data.entry_count} videos` : '';
                                const warning = data.warning ? ` | ${data.warning}` : '';
                const cacheNote = data.cached ? ' | cached' : '';
                                const retryNote = retried ? ' | retried' : '';
                                playlistInfo.textContent = `${data.title}${countInfo}${cacheNote}${retryNote}${warning}`;
                renderPlaylistRows(url, data.qualities);
                playlistWrap.classList.remove('hidden');
      } catch (err) {
                playlistInfo.textContent = (err && err.name === 'AbortError')
                                    ? 'Playlist quality lookup timed out twice. Add cookies.txt path in Network options (or place cookies.txt beside hello.py) and retry.'
                  : 'Request failed. Please try again.';
      } finally {
                playlistSubmit.disabled = false;
      }
    });

    // ===== DIRECT LINK QUEUE MANAGEMENT =====
    const QUEUE_STORAGE_KEY = 'directDownloadQueue';
    let currentDownloadJobId = null;
    
    function getDirectQueue() {
      const stored = localStorage.getItem(QUEUE_STORAGE_KEY);
      return stored ? JSON.parse(stored) : [];
    }
    
    function saveDirectQueue(queue) {
      localStorage.setItem(QUEUE_STORAGE_KEY, JSON.stringify(queue));
      updateDirectQueueUI();
    }
    
    function addToDirectQueue(url) {
      const queue = getDirectQueue();
      if (!queue.some(item => item.url === url)) {
        queue.push({ url, id: Date.now() });
        saveDirectQueue(queue);
        document.getElementById('direct-url').value = '';
      }
    }
    
    function removeFromDirectQueue(id) {
      let queue = getDirectQueue();
      queue = queue.filter(item => item.id !== id);
      saveDirectQueue(queue);
    }
    
    function updateDirectQueueUI() {
      const queue = getDirectQueue();
      const queueWrap = document.getElementById('direct-queue-wrap');
      const queueList = document.getElementById('direct-queue-list');
      
      if (queue.length === 0) {
        queueWrap.classList.add('hidden');
        return;
      }
      
      queueWrap.classList.remove('hidden');
      queueList.innerHTML = '';
      
      for (const item of queue) {
        const itemDiv = document.createElement('div');
        itemDiv.style.display = 'flex';
        itemDiv.style.justifyContent = 'space-between';
        itemDiv.style.alignItems = 'center';
        itemDiv.style.padding = '5px';
        itemDiv.style.marginBottom = '5px';
        itemDiv.style.backgroundColor = '#f5f5f5';
        itemDiv.style.borderRadius = '3px';
        itemDiv.style.fontSize = '12px';
        
        const urlSpan = document.createElement('span');
        urlSpan.textContent = item.url.length > 60 ? item.url.substring(0, 60) + '...' : item.url;
        
        const removeBtn = document.createElement('button');
        removeBtn.textContent = '✕';
        removeBtn.type = 'button';
        removeBtn.style.padding = '2px 8px';
        removeBtn.style.fontSize = '12px';
        removeBtn.style.backgroundColor = '#ff4444';
        removeBtn.style.color = 'white';
        removeBtn.style.border = 'none';
        removeBtn.style.borderRadius = '3px';
        removeBtn.style.cursor = 'pointer';
        removeBtn.onclick = () => removeFromDirectQueue(item.id);
        
        itemDiv.appendChild(urlSpan);
        itemDiv.appendChild(removeBtn);
        queueList.appendChild(itemDiv);
      }
    }
    
    async function processDirectQueue() {
      const queue = getDirectQueue();
      if (queue.length === 0) return;
      
      const item = queue[0];
      removeFromDirectQueue(item.id);
      
      try {
        directWrap.classList.add('hidden');
        directInfo.textContent = `Loading qualities for: ${item.url}`;
        
        const { resp, data } = await fetchJsonWithTimeout('/direct-qualities', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ url: item.url, ...netOptions() })
        }, 18000);
        if (!resp.ok) {
          const req = data.request_id ? ` [request ${data.request_id}]` : '';
          directInfo.textContent = `Failed: ${data.error || 'Unable to read quality list'}${req}`;
          // Continue to next in queue
          setTimeout(() => processDirectQueue(), 2000);
          return;
        }
        
        const warning = data.warning ? ` | ${data.warning}` : '';
        directInfo.textContent = `${data.title}${warning}`;
        renderDirectRows(item.url, data.qualities);
        directWrap.classList.remove('hidden');
      } catch (err) {
        directInfo.textContent = 'Request failed. Trying next in queue...';
        setTimeout(() => processDirectQueue(), 2000);
      }
    }
    
    document.getElementById('direct-add-btn').addEventListener('click', (ev) => {
      ev.preventDefault();
      const url = document.getElementById('direct-url').value.trim();
      if (url) {
        addToDirectQueue(url);
      }
    });

    directForm.addEventListener('submit', async (ev) => {
      ev.preventDefault();
      const url = document.getElementById('direct-url').value.trim();
      if (url) {
        addToDirectQueue(url);
      }
      processDirectQueue();
    });
    
    document.getElementById('direct-cancel-btn').addEventListener('click', async () => {
      if (currentDownloadJobId) {
        try {
          await fetch('/cancel-download', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ job_id: currentDownloadJobId })
          });
          currentDownloadJobId = null;
          clearActiveJob('direct');
          directProgress.classList.add('hidden');
          directInfo.textContent = 'Download cancelled. Processing next in queue...';
          setTimeout(() => processDirectQueue(), 1500);
        } catch (err) {
          directInfo.textContent = 'Error cancelling download.';
        }
      }
    });

    async function restoreActiveJobs() {
      const localJobs = getActiveJobs();
      for (const [mode, jobId] of Object.entries(localJobs)) {
        if (!jobId) continue;
        if (mode === 'direct') {
          currentDownloadJobId = jobId;
        }
        pollJob(jobId, mode, { restored: true });
      }

      try {
        const resp = await fetch('/active-jobs');
        const data = await resp.json();
        if (!resp.ok || !Array.isArray(data.jobs)) return;
        for (const job of data.jobs) {
          if (!job || !job.job_id || !job.mode) continue;
          const known = localJobs[job.mode];
          if (known && known !== job.job_id) continue;
          if (!known) {
            setActiveJob(job.mode, job.job_id);
          }
          if (job.mode === 'direct') {
            currentDownloadJobId = job.job_id;
          }
          pollJob(job.job_id, job.mode, { restored: true });
        }
      } catch (err) {
        // Ignore restore failures and continue with manual usage.
      }
    }
    
    // Restore queue UI on page load
    updateDirectQueueUI();
    restoreActiveJobs();
    loadHealth();
  </script>
</body>
</html>
"""


def resolve_ffmpeg_location() -> str | None:
    system_ffmpeg = shutil.which("ffmpeg")
    if system_ffmpeg:
        return system_ffmpeg
    try:
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def platform_name(url: str) -> str | None:
    host = (urlparse(url).netloc or "").lower()
    if "youtube.com" in host or "youtu.be" in host:
        return "YouTube"
    if "facebook.com" in host or "fb.watch" in host:
        return "Facebook"
    if "instagram.com" in host:
        return "Instagram"
    if "tiktok.com" in host:
        return "TikTok"
    return None


def safe_output_template() -> str:
    return "%(title).180B [%(id)s].%(ext)s"


def format_size(value: int | float | None) -> str:
    if not value or value <= 0:
        return "Unknown"
    units = ["B", "KB", "MB", "GB", "TB"]
    size = float(value)
    idx = 0
    while size >= 1024 and idx < len(units) - 1:
        size /= 1024
        idx += 1
    return f"{size:.2f} {units[idx]}"


def format_speed(value: int | float | None) -> str:
    if not value or value <= 0:
        return "0 B/s"
    units = ["B/s", "KB/s", "MB/s", "GB/s"]
    speed = float(value)
    idx = 0
    while speed >= 1024 and idx < len(units) - 1:
        speed /= 1024
        idx += 1
    return f"{speed:.2f} {units[idx]}"


def format_eta(seconds: int | float | None) -> str:
    if seconds is None or seconds < 0:
        return "--"
    secs = int(seconds)
    mins, sec = divmod(secs, 60)
    hrs, mins = divmod(mins, 60)
    if hrs:
        return f"{hrs:02d}:{mins:02d}:{sec:02d}"
    return f"{mins:02d}:{sec:02d}"


def ensure_valid_url(url: str) -> tuple[str, str]:
    normalized = url.strip()
    if not normalized or not re.match(r"^https?://", normalized, flags=re.IGNORECASE):
        raise ValueError("Please provide a valid URL that starts with http:// or https://")
    platform = platform_name(normalized)
    if not platform:
        raise ValueError("Unsupported URL. Use YouTube, Facebook, Instagram, or TikTok links.")
    return normalized, platform


def ensure_http_url(url: str) -> str:
    normalized = url.strip()
    if not normalized or not re.match(r"^https?://", normalized, flags=re.IGNORECASE):
        raise ValueError("Please provide a valid URL that starts with http:// or https://")
    return normalized


def sanitize_name(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._ -]+", "", value).strip()
    return cleaned or "download"


def _youtube_extractor_args() -> dict:
    # Try multiple YouTube clients because some hosted IPs are blocked on web-only client flows.
    return {
        "youtube": {
            "player_client": ["android", "web", "tv_embedded"],
        }
    }


def _youtube_extractor_profiles() -> list[dict]:
    # Ordered from most permissive to most conservative client profiles.
    return [
        {"youtube": {"player_client": ["android", "web", "tv_embedded"]}},
        {"youtube": {"player_client": ["android"]}},
        {"youtube": {"player_client": ["web"]}},
        {"youtube": {"player_client": ["tv_embedded"]}},
    ]


def _is_youtube_recoverable_error(exc: Exception) -> bool:
    lowered = str(exc).lower()
    tokens = (
        "requested format is not available",
        "format not available",
        "no video formats found",
        "no formats found",
        "no suitable formats",
        "failed to extract any player response",
        "unable to download api page",
        "http error 403",
        "signature extraction failed",
        "nsig extraction failed",
        "precondition check failed",
        "remote end closed connection",
        "timed out",
        "timeout",
        "forcibly closed",
        "handshake",
    )
    return any(token in lowered for token in tokens)


def _is_probe_recoverable_error(exc: Exception) -> bool:
    lowered = str(exc).lower()
    if _is_youtube_recoverable_error(exc):
        return True
    return any(
        token in lowered
        for token in (
            "failed to extract any player response",
            "unable to extract initial player response",
            "no video formats found",
            "no formats found",
            "sign in to confirm",
            "this video is unavailable",
        )
    )


def _normalize_youtube_single_url(url: str) -> str:
    parsed = urlsplit(url)
    host = (parsed.netloc or "").lower()
    if "youtube.com" not in host and "youtu.be" not in host:
        return url

    query_items = parse_qsl(parsed.query, keep_blank_values=True)
    if not query_items:
        return url

    # In single-video mode, drop playlist/radio context that can hide normal format lists.
    drop_keys = {"list", "index", "start_radio", "pp", "feature"}
    filtered = [(k, v) for (k, v) in query_items if k not in drop_keys]
    new_query = urlencode(filtered, doseq=True)
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, new_query, parsed.fragment))


def _extract_info_with_profiles(normalized: str, base_options: dict, download: bool) -> dict:
    is_youtube = platform_name(normalized) == "YouTube"
    profiles = _youtube_extractor_profiles() if is_youtube else [None]
    last_exc: Exception | None = None
    best_info: dict | None = None
    best_count = -1

    def _info_format_count(info_obj: dict) -> int:
        if not isinstance(info_obj, dict):
            return 0
        direct_formats = info_obj.get("formats")
        if isinstance(direct_formats, list) and direct_formats:
            return len(direct_formats)
        entries = info_obj.get("entries")
        if isinstance(entries, list):
            counts = []
            for entry in entries:
                if isinstance(entry, dict):
                    fmts = entry.get("formats")
                    if isinstance(fmts, list):
                        counts.append(len(fmts))
            if counts:
                # Prefer profile that exposes richest per-entry format sets in playlists.
                return max(counts)
        return 0

    for profile in profiles:
        options = dict(base_options)
        if profile is not None:
            options["extractor_args"] = profile
        try:
            with YoutubeDL(options) as ydl:
                info = ydl.extract_info(normalized, download=download)
                if download or not is_youtube:
                    return info
                count = _info_format_count(info)
                if count > best_count:
                    best_info = info
                    best_count = count
        except Exception as exc:
            last_exc = exc
            if is_youtube and _is_youtube_recoverable_error(exc):
                continue
            raise

    if best_info is not None:
        return best_info
    if last_exc:
        raise last_exc
    raise RuntimeError("Could not extract media info with available extractor profiles.")


def build_options(
    output_template: str,
    cookies_file: str | None,
    proxy_url: str | None,
    playlist_mode: bool,
    selector: str | None = None,
    progress_hook=None,
) -> dict:
    ffmpeg_location = resolve_ffmpeg_location()

    # Many sites aggressively block non-browser TLS/HTTP fingerprints.
    browser_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-US,en;q=0.9",
    }

    options = {
        "format": selector or "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best",
        "outtmpl": output_template,
        "noplaylist": not playlist_mode,
        "merge_output_format": "mp4",
        "postprocessors": [{"key": "FFmpegVideoRemuxer", "preferedformat": "mp4"}],
        "concurrent_fragment_downloads": 8,
        "retries": 30,
        "fragment_retries": 30,
        "extractor_retries": 5,
        "socket_timeout": 45,
        # Force IPv4 to avoid unstable IPv6/TLS handshake paths on some networks.
        "source_address": "0.0.0.0",
        "http_headers": browser_headers,
        "sleep_interval_requests": 1,
        "http_chunk_size": 10 * 1024 * 1024,
        "continuedl": True,
        "overwrites": False,
        "quiet": False,
        # Handle unavailable/volatile YouTube formats by allowing partially available formats
        "allow_unplayable_formats": True,
        "skip_unavailable_fragments": True,
        "extractor_args": _youtube_extractor_args(),
        "geo_bypass": True,
        # For playlists: skip entries that can't be downloaded instead of failing entire playlist
        "skip_unavailable_entries": True,
        # Ignore errors for individual entries
        "ignore_no_formats_error": True,
    }
    if progress_hook:
        options["progress_hooks"] = [progress_hook]

    if cookies_file:
        options["cookiefile"] = cookies_file
    if proxy_url:
        options["proxy"] = proxy_url
    if ffmpeg_location:
        options["ffmpeg_location"] = ffmpeg_location

    aria2_path = shutil.which("aria2c")
    if aria2_path:
        options["external_downloader"] = "aria2c"
        options["external_downloader_args"] = [
            "-x16",
            "-s16",
            "-k1M",
            "--file-allocation=none",
            "--summary-interval=0",
        ]

    return options


def _cleanup_path(path: Path) -> None:
    try:
        if path.is_dir():
            shutil.rmtree(path, ignore_errors=True)
        elif path.exists():
            path.unlink(missing_ok=True)
    except Exception:
        pass


def _post_download_files(base_dir: Path) -> list[Path]:
    valid_ext = {".mp4", ".mkv", ".webm", ".mov", ".m4a", ".mp3"}
    files: list[Path] = []
    for path in base_dir.rglob("*"):
        if not path.is_file():
            continue
        if path.suffix.lower() == ".part":
            continue
        if path.suffix.lower() in valid_ext:
            files.append(path)
    files.sort(key=lambda p: p.stat().st_mtime)
    return files


def _size_for_format(fmt: dict, duration: int | float | None) -> int | None:
    for key in ("filesize", "filesize_approx"):
        val = fmt.get(key)
        if isinstance(val, (int, float)) and val > 0:
            return int(val)
    tbr = fmt.get("tbr")
    if isinstance(tbr, (int, float)) and tbr > 0 and duration:
        return int((float(tbr) * 1000.0 / 8.0) * float(duration))
    return None


def _extract_title(info: dict | None, fallback: str = "download") -> str:
    if not info:
        return fallback

    title = info.get("title")
    if isinstance(title, str) and title.strip():
        return title.strip()

    entries = info.get("entries")
    if isinstance(entries, list) and entries:
        first = entries[0]
        if isinstance(first, dict):
            entry_title = first.get("title")
            if isinstance(entry_title, str) and entry_title.strip():
                return entry_title.strip()

    return fallback


def _build_mp4_quality_rows(formats: list, duration: int | float | None) -> list[dict]:
    audio_pool = [
        f
        for f in formats
        if f.get("vcodec") == "none" and f.get("acodec") != "none" and f.get("format_id")
    ]
    best_audio = max(audio_pool, key=lambda x: x.get("abr") or x.get("tbr") or 0, default=None)
    best_audio_size = _size_for_format(best_audio or {}, duration)

    by_height: dict[int, dict] = {}
    for fmt in formats:
        height = fmt.get("height")
        if not isinstance(height, int) or height <= 0:
            continue
        if not fmt.get("format_id") or fmt.get("vcodec") == "none":
            continue

        ext = (fmt.get("ext") or "").lower()
        has_audio = fmt.get("acodec") not in (None, "none")
        if ext not in {"mp4", "webm", "mkv", "mov", "m4v"}:
            continue

        video_size = _size_for_format(fmt, duration)
        selector = str(fmt.get("format_id"))
        total_size = video_size
        ext_label = ext.upper() if ext else "VIDEO"
        label = f"{height}p {ext_label}"

        if not has_audio:
            if best_audio and best_audio.get("format_id"):
                selector = f"{fmt['format_id']}+{best_audio['format_id']}"
                audio_size = best_audio_size or 0
                total_size = (video_size or 0) + audio_size if (video_size or audio_size) else None
                label = f"{height}p {ext_label} (video+audio merge)"
            else:
                continue

        score = float(fmt.get("tbr") or 0)
        if ext == "mp4":
            score += 5000.0
        existing = by_height.get(height)
        if not existing or score > existing["_score"]:
            by_height[height] = {
                "label": label,
                "selector": selector,
                "size_bytes": total_size,
                "size_text": format_size(total_size),
                "_score": score,
            }

    return [
        {
            "label": data["label"],
            "selector": data["selector"],
            "size_bytes": data["size_bytes"],
            "size_text": data["size_text"],
        }
        for _, data in sorted(by_height.items(), key=lambda item: item[0], reverse=True)
    ]


def _build_fallback_quality_rows(formats: list, duration: int | float | None, max_rows: int = 8) -> list[dict]:
    # Fallback path for direct links that don't expose MP4+height variants.
    candidates: list[dict] = []
    seen: set[str] = set()
    preferred_ext = {"mp4", "m4v", "mov", "mkv", "webm", "flv", "avi"}

    for fmt in formats:
        format_id = fmt.get("format_id")
        if not format_id:
            continue
        if fmt.get("vcodec") in (None, "none"):
            continue

        ext = str(fmt.get("ext") or "").lower()
        if ext and ext not in preferred_ext:
            continue

        height = fmt.get("height")
        note = str(fmt.get("format_note") or "").strip()
        tbr = fmt.get("tbr")

        if isinstance(height, int) and height > 0:
            label = f"{height}p {ext.upper() if ext else 'video'}"
        elif note:
            label = f"{note} {ext.upper() if ext else 'video'}".strip()
        else:
            label = f"Format {format_id} {ext.upper() if ext else 'video'}".strip()

        size_bytes = _size_for_format(fmt, duration)
        score = float(tbr or 0)

        key = str(format_id)
        if key in seen:
            continue
        seen.add(key)

        candidates.append(
            {
                "label": label,
                "selector": key,
                "size_bytes": size_bytes,
                "size_text": format_size(size_bytes),
                "_score": score,
            }
        )

    candidates.sort(key=lambda item: item.get("_score", 0), reverse=True)
    trimmed = candidates[:max_rows]
    return [
        {
            "label": row["label"],
            "selector": row["selector"],
            "size_bytes": row["size_bytes"],
            "size_text": row["size_text"],
        }
        for row in trimmed
    ]


def _friendly_extract_error(exc: Exception) -> str:
    msg = str(exc) or "Unknown download error"
    lowered = msg.lower()
    if "no video formats found" in lowered or "no formats found" in lowered:
        return (
            "YouTube did not expose normal video formats for this request path. "
            "The app retried with compatibility profiles and audio-capable fallback selectors."
        )
    if "failed to extract any player response" in lowered:
        return (
            "YouTube changed player response format for this server path. "
            "The app will fall back to auto-selection; if this repeats, ensure latest yt-dlp is installed on host build."
        )
    if "sign in to confirm you" in lowered and "bot" in lowered:
        return (
            "YouTube anti-bot verification blocked this request. "
            "Provide authenticated cookies: set PULSEDROP_COOKIES_TXT or PULSEDROP_COOKIES_B64 in your host environment, "
            "or upload a valid cookies.txt path in the app."
        )
    if any(token in lowered for token in ("timed out", "timeout", "10054", "forcibly closed", "handshake")):
        return "Network/TLS connection failed while reading this link. Try adding cookies.txt, a proxy, or retry in a few moments."
    if "unsupported url" in lowered or "no suitable extractor" in lowered:
        return "This URL is not supported by the extractor for quality listing. You can still try direct download with Best available."
    if "private" in lowered or "login" in lowered or "sign in" in lowered:
        return "This video appears to require authentication. Add cookies.txt from your browser and try again."
    return msg


def _is_format_unavailable_error(exc: Exception) -> bool:
    lowered = str(exc).lower()
    return any(
        token in lowered
        for token in (
            "requested format is not available",
            "format not available",
            "no video formats found",
            "no formats found",
            "no suitable formats",
        )
    )


def _fallback_selector_from_label(label: str | None = None) -> str:
    text = (label or "").lower()
    match = re.search(r"(2160|1440|1080|720|480|360)p", text)
    if match:
        h = int(match.group(1))
        return (
            f"bestvideo*[height<={h}]+bestaudio/best[height<={h}]/bestvideo*+bestaudio/best"
        )
    return "bestvideo*+bestaudio/best/best"


def _selector_chain(primary_selector: str | None, label: str | None = None) -> list[str]:
    chain: list[str] = []
    for candidate in [
        (primary_selector or "").strip(),
        _fallback_selector_from_label(label),
        "bestvideo*+bestaudio/best",
        "best/bestvideo+bestaudio",
        "bestvideo+bestaudio/best",  # Explicit video+audio fallback
        "bestaudio/best",  # Some YouTube paths expose only audio formats.
        "worst",  # Absolute fallback: anything is better than nothing
    ]:
        if candidate and candidate not in chain:
            chain.append(candidate)
    return chain


def _download_with_selector_chain(
    normalized: str,
    output_template: str,
    cookies_file: str | None,
    proxy_url: str | None,
    playlist_mode: bool,
    selectors: list[str],
    progress_hook,
    job_id: str,
    retry_detail: str,
) -> dict:
    is_youtube = platform_name(normalized) == "YouTube"
    profiles = _youtube_extractor_profiles() if is_youtube else [None]
    last_exc: Exception | None = None
    for idx, selector in enumerate(selectors):
        base_options = build_options(
            output_template,
            cookies_file,
            proxy_url,
            playlist_mode=playlist_mode,
            selector=selector,
            progress_hook=progress_hook,
        )
        selector_exc: Exception | None = None
        for profile_idx, profile in enumerate(profiles):
            try:
                options = dict(base_options)
                if profile is not None:
                    options["extractor_args"] = profile
                with YoutubeDL(options) as ydl:
                    return ydl.extract_info(normalized, download=True)
            except Exception as exc:
                selector_exc = exc
                last_exc = exc
                recoverable = _is_format_unavailable_error(exc) or (is_youtube and _is_youtube_recoverable_error(exc))
                if recoverable and profile_idx < len(profiles) - 1:
                    update_job(
                        job_id,
                        status="retrying",
                        detail="Switching YouTube extractor profile...",
                        speed_text="0 B/s",
                        eta_text="--",
                        retry_count=max(1, idx + profile_idx + 1),
                    )
                    continue
                break

        if selector_exc is not None:
            recoverable_selector = _is_format_unavailable_error(selector_exc) or (
                is_youtube and _is_youtube_recoverable_error(selector_exc)
            )
            if recoverable_selector and idx < len(selectors) - 1:
                update_job(
                    job_id,
                    status="retrying",
                    detail=retry_detail,
                    speed_text="0 B/s",
                    eta_text="--",
                    retry_count=idx + 1,
                )
                continue
            raise selector_exc

    # Final nuclear fallback for YouTube: bypass format validation when all selectors fail
    if is_youtube and last_exc and _is_format_unavailable_error(last_exc):
        try:
            update_job(
                job_id,
                status="retrying",
                detail="Attempting nuclear extractor fallback for YouTube...",
                speed_text="0 B/s",
                eta_text="--",
                retry_count=len(selectors) + 1,
            )
            nuclear_options = build_options(
                output_template,
                cookies_file,
                proxy_url,
                playlist_mode=playlist_mode,
                selector="best",
                progress_hook=progress_hook,
            )
            nuclear_options["ignore_no_formats_error"] = True
            with YoutubeDL(nuclear_options) as ydl:
                LOGGER.warning("youtube_nuclear_fallback job_id=%s url=%s", job_id, normalized)
                return ydl.extract_info(normalized, download=True)
        except Exception as nuclear_exc:
            LOGGER.warning("youtube_nuclear_fallback_failed job_id=%s error=%s", job_id, str(nuclear_exc))
            last_exc = nuclear_exc

    if last_exc:
        raise last_exc
    raise RuntimeError("No selector candidates available for download.")


def update_job(job_id: str, **kwargs) -> None:
    with JOBS_LOCK:
        job = JOBS.get(job_id)
        if not job:
            job = load_job_from_db(job_id)
            if not job:
                return
            JOBS[job_id] = job
        for key, value in kwargs.items():
            setattr(job, key, value)
        persist_job(job)


def is_job_cancelled(job_id: str) -> bool:
    with JOBS_LOCK:
        job = JOBS.get(job_id)
    if not job:
        job = load_job_from_db(job_id)
    return bool(job and job.status == "cancelled")


def ensure_job_not_cancelled(job_id: str) -> None:
    if is_job_cancelled(job_id):
        raise RuntimeError("Download cancelled by user")


def extract_quality_options(url: str, cookies_file: str | None = None, proxy_url: str | None = None) -> dict:
    normalized, platform = ensure_valid_url(url)
    if platform == "YouTube":
        normalized = _normalize_youtube_single_url(normalized)
    cookies_file = _resolve_cookie_file(cookies_file)

    browser_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-US,en;q=0.9",
    }

    info_opts = {
        "quiet": True,
        "noplaylist": True,
        "retries": 4,
        "extractor_retries": 2,
        "socket_timeout": 15,
        "source_address": "0.0.0.0",
        "http_headers": browser_headers,
        "sleep_interval_requests": 0,
        # Allow format extraction even if some formats are unavailable
        "allow_unplayable_formats": True,
        "skip_unavailable_fragments": True,
        "extractor_args": _youtube_extractor_args(),
        "geo_bypass": True,
    }
    if cookies_file:
        info_opts["cookiefile"] = cookies_file
    if proxy_url:
        info_opts["proxy"] = proxy_url

    try:
        info = _extract_info_with_profiles(normalized, info_opts, download=False)
    except Exception as format_exc:
        LOGGER.warning(f"Quality probe failed for {normalized}: {format_exc}. Using fallback.")
        return {
            "url": normalized,
            "platform": platform,
            "title": "Video (auto-selection mode)",
            "warning": _friendly_extract_error(format_exc),
            "qualities": [
                {
                    "label": "Best Available (auto-retry)",
                    "format_id": None,
                    "selector": "bestvideo*+bestaudio/best",
                }
            ],
        }

    title = str(info.get("title") or "Unknown title")
    duration = info.get("duration")
    formats = info.get("formats") or []
    qualities = _build_mp4_quality_rows(formats, duration)

    if not qualities:
        # Return fallback when no MP4 formats found but extraction succeeded
        qualities = _build_fallback_quality_rows(formats, duration)
    
    if not qualities:
        # Last resort: return generic best-available option
        qualities = [
            {
                "label": "Best Available (auto)",
                "format_id": None,
                "selector": "bestvideo*+bestaudio/best",
            }
        ]

    return {"url": normalized, "platform": platform, "title": title, "qualities": qualities}


def extract_direct_quality_options(url: str, cookies_file: str | None = None, proxy_url: str | None = None) -> dict:
    normalized = ensure_http_url(url)
    cookies_file = _resolve_cookie_file(cookies_file)

    browser_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-US,en;q=0.9",
    }

    info_opts = {
        "quiet": True,
        "noplaylist": True,
        "retries": 4,
        "extractor_retries": 2,
        "socket_timeout": 15,
        "source_address": "0.0.0.0",
        "http_headers": browser_headers,
        "sleep_interval_requests": 0,
        # Allow format extraction even if some formats are unavailable
        "allow_unplayable_formats": True,
        "skip_unavailable_fragments": True,
        "extractor_args": _youtube_extractor_args(),
        "geo_bypass": True,
    }
    if cookies_file:
        info_opts["cookiefile"] = cookies_file
    if proxy_url:
        info_opts["proxy"] = proxy_url

    try:
        info = _extract_info_with_profiles(normalized, info_opts, download=False)
    except Exception as exc:
        # Return a safe best-only row so users can still try download even if metadata probing fails.
        return {
            "url": normalized,
            "title": "Unknown title",
            "warning": _friendly_extract_error(exc),
            "qualities": [
                {
                    "label": "Best available (auto)",
                    "selector": "bestvideo*+bestaudio/best",
                    "size_bytes": None,
                    "size_text": "Unknown",
                }
            ],
        }

    title = str(info.get("title") or "Unknown title")
    duration = info.get("duration")
    formats = info.get("formats") or []
    qualities = _build_mp4_quality_rows(formats, duration)

    if not qualities:
        qualities = _build_fallback_quality_rows(formats, duration)

    if not qualities:
        # Final fallback: always provide an automatic best selector.
        qualities = [
            {
                "label": "Best available (auto)",
                "selector": "bestvideo*+bestaudio/best",
                "size_bytes": None,
                "size_text": "Unknown",
            }
        ]

    return {"url": normalized, "title": title, "qualities": qualities}


def extract_playlist_quality_options(url: str, cookies_file: str | None = None, proxy_url: str | None = None) -> dict:
    normalized, platform = ensure_valid_url(url)
    cookies_file = _resolve_cookie_file(cookies_file)

    browser_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-US,en;q=0.9",
    }

    info_opts = {
        "quiet": True,
        "noplaylist": False,
        # Probe only a small sample for quality listing; full playlist is used at download time.
        "playlist_items": "1-8",
        "lazy_playlist": True,
        "retries": 4,
        "extractor_retries": 2,
        "socket_timeout": 15,
        "source_address": "0.0.0.0",
        "http_headers": browser_headers,
        "sleep_interval_requests": 0,
        # Allow format extraction even if some formats are unavailable
        "allow_unplayable_formats": True,
        "skip_unavailable_fragments": True,
        "extractor_args": _youtube_extractor_args(),
        "geo_bypass": True,
    }
    if cookies_file:
        info_opts["cookiefile"] = cookies_file
    if proxy_url:
        info_opts["proxy"] = proxy_url

    try:
        info = _extract_info_with_profiles(normalized, info_opts, download=False)
    except Exception as format_exc:
        LOGGER.warning(f"Playlist quality probe failed for {normalized}: {format_exc}. Using fallback.")
        return {
            "url": normalized,
            "platform": platform,
            "title": "Playlist (auto-selection mode)",
            "warning": _friendly_extract_error(format_exc),
            "entry_count": 0,
            "qualities": [
                {
                    "label": "Best Available (auto-retry)",
                    "format_id": None,
                    "selector": "bestvideo*+bestaudio/best",
                }
            ],
        }

    title = str(info.get("title") or "Unknown playlist")
    entries = info.get("entries") if isinstance(info.get("entries"), list) else []
    playlist_count = info.get("playlist_count")
    entry_count = int(playlist_count) if isinstance(playlist_count, int) and playlist_count > 0 else len(entries)
    def _entry_score(entry: dict) -> tuple[int, int]:
        formats = entry.get("formats") if isinstance(entry.get("formats"), list) else []
        heights = [int(f.get("height")) for f in formats if isinstance(f.get("height"), int)]
        return (max(heights) if heights else 0, len(formats))

    candidate_entries = [entry for entry in entries if isinstance(entry, dict) and isinstance(entry.get("formats"), list)]
    best_entry = max(candidate_entries, key=_entry_score, default=None)
    if not best_entry:
        # Return fallback instead of raising
        LOGGER.warning(f"Could not read playlist quality formats from {normalized}. Using fallback.")
        return {
            "url": normalized,
            "platform": platform,
            "title": title,
            "entry_count": entry_count,
            "qualities": [
                {
                    "label": "Best Available (auto)",
                    "format_id": None,
                    "selector": "bestvideo*+bestaudio/best",
                }
            ],
        }

    duration = best_entry.get("duration")
    formats = best_entry.get("formats") or []
    qualities = _build_mp4_quality_rows(formats, duration)
    
    if not qualities:
        # Return fallback when no MP4 formats found but extraction succeeded
        qualities = _build_fallback_quality_rows(formats, duration)
    
    if not qualities:
        # Last resort: return generic best-available option
        qualities = [
            {
                "label": "Best Available (auto)",
                "format_id": None,
                "selector": "bestvideo*+bestaudio/best",
            }
        ]
    for row in qualities:
        total_size = None
        if isinstance(row.get("size_bytes"), int) and entry_count > 0:
            total_size = int(row["size_bytes"]) * entry_count
        row["total_size_text"] = format_size(total_size)

    return {
        "url": normalized,
        "platform": platform,
        "title": title,
        "entry_count": entry_count,
        "qualities": qualities,
    }


def run_single_job(
    job_id: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
) -> None:
    try:
        ensure_job_not_cancelled(job_id)
        normalized, platform = ensure_valid_url(url)
        if platform == "YouTube":
            normalized = _normalize_youtube_single_url(normalized)
        cookies_file = _resolve_cookie_file(cookies_file)
        temp_dir = Path(tempfile.mkdtemp(prefix="pulse_single_"))
        update_job(job_id, temp_dir=str(temp_dir), status="downloading", detail="Starting download")

        def progress_hook(entry: dict) -> None:
            ensure_job_not_cancelled(job_id)
            status = entry.get("status")
            if status == "downloading":
                total = entry.get("total_bytes") or entry.get("total_bytes_estimate") or 0
                done = entry.get("downloaded_bytes") or 0
                percent = (float(done) / float(total) * 100.0) if total else 0.0
                update_job(
                    job_id,
                    status="downloading",
                    progress_percent=max(0.0, min(98.0, percent)),
                    speed_text=format_speed(entry.get("speed")),
                    eta_text=format_eta(entry.get("eta")),
                    detail=Path(str(entry.get("filename", ""))).name or "Downloading...",
                )
            elif status == "finished":
                update_job(
                    job_id,
                    status="processing",
                    progress_percent=99.0,
                    speed_text="0 B/s",
                    eta_text="00:00",
                    detail="Merging streams",
                )

        output_template = str(temp_dir / safe_output_template())
        ensure_job_not_cancelled(job_id)
        selectors = _selector_chain(selector, label)
        info = _download_with_selector_chain(
            normalized=normalized,
            output_template=output_template,
            cookies_file=cookies_file,
            proxy_url=proxy_url,
            playlist_mode=False,
            selectors=selectors,
            progress_hook=progress_hook,
            job_id=job_id,
            retry_detail="Selected format unavailable. Retrying with alternative quality...",
        )

        files = _post_download_files(temp_dir)
        ensure_job_not_cancelled(job_id)
        if not files:
            raise RuntimeError("No downloadable output file was produced.")

        final_file = files[-1]
        video_title = _extract_title(info, fallback=label)
        safe_label = sanitize_name(video_title)
        ext = final_file.suffix or ".mp4"
        download_name = f"{safe_label}{ext}"

        update_job(
            job_id,
            status="completed",
            progress_percent=100.0,
            speed_text="0 B/s",
            eta_text="00:00",
            detail="Ready for browser download",
            artifact_path=str(final_file),
            download_name=download_name,
        )
    except Exception as exc:
        if is_job_cancelled(job_id):
            update_job(job_id, status="cancelled", error="Download cancelled by user", detail="Cancelled")
        else:
            update_job(job_id, status="failed", error=str(exc), detail="Failed")


def run_playlist_job(
    job_id: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
) -> None:
    try:
        ensure_job_not_cancelled(job_id)
        normalized, _ = ensure_valid_url(url)
        cookies_file = _resolve_cookie_file(cookies_file)
        temp_dir = Path(tempfile.mkdtemp(prefix="pulse_playlist_"))
        update_job(job_id, temp_dir=str(temp_dir), status="downloading", detail="Starting playlist download")

        def progress_hook(entry: dict) -> None:
            ensure_job_not_cancelled(job_id)
            status = entry.get("status")
            if status == "downloading":
                total = entry.get("total_bytes") or entry.get("total_bytes_estimate") or 0
                done = entry.get("downloaded_bytes") or 0
                file_percent = (float(done) / float(total) * 100.0) if total else 0.0
                info = entry.get("info_dict", {})
                item_idx = int(info.get("playlist_index") or 1)
                item_total = int(info.get("n_entries") or 1)
                overall = ((item_idx - 1) + (file_percent / 100.0)) / max(1, item_total) * 100.0
                update_job(
                    job_id,
                    status="downloading",
                    progress_percent=max(0.0, min(98.0, overall)),
                    speed_text=format_speed(entry.get("speed")),
                    eta_text=format_eta(entry.get("eta")),
                    detail=f"Item {item_idx}/{item_total}: {Path(str(entry.get('filename', ''))).name}",
                )
            elif status == "finished":
                update_job(
                    job_id,
                    status="processing",
                    progress_percent=99.0,
                    speed_text="0 B/s",
                    eta_text="00:00",
                    detail="Packaging ZIP",
                )

        output_template = str(temp_dir / safe_output_template())
        ensure_job_not_cancelled(job_id)
        selectors = _selector_chain(selector, label)
        info = _download_with_selector_chain(
            normalized=normalized,
            output_template=output_template,
            cookies_file=cookies_file,
            proxy_url=proxy_url,
            playlist_mode=True,
            selectors=selectors,
            progress_hook=progress_hook,
            job_id=job_id,
            retry_detail="Playlist format unavailable. Retrying with alternative quality...",
        )

        media_files = _post_download_files(temp_dir)
        ensure_job_not_cancelled(job_id)
        if not media_files:
            raise RuntimeError("No playlist media files were produced.")

        playlist_title = _extract_title(info, fallback="playlist_download")
        zip_path = temp_dir / f"{sanitize_name(playlist_title)}.zip"
        with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for file_path in media_files:
                zf.write(file_path, arcname=file_path.name)

        update_job(
            job_id,
            status="completed",
            progress_percent=100.0,
            speed_text="0 B/s",
            eta_text="00:00",
            detail="Ready for browser download",
            artifact_path=str(zip_path),
            download_name=zip_path.name,
        )
    except Exception as exc:
        if is_job_cancelled(job_id):
            update_job(job_id, status="cancelled", error="Download cancelled by user", detail="Cancelled")
        else:
            update_job(job_id, status="failed", error=str(exc), detail="Failed")


def run_direct_job(
    job_id: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
) -> None:
    try:
        ensure_job_not_cancelled(job_id)
        normalized = ensure_http_url(url)
        cookies_file = _resolve_cookie_file(cookies_file)
        chosen_selector = selector or "bestvideo*+bestaudio/best"
        temp_dir = Path(tempfile.mkdtemp(prefix="pulse_direct_"))
        update_job(job_id, temp_dir=str(temp_dir), status="downloading", detail="Starting direct link download")

        def progress_hook(entry: dict) -> None:
            ensure_job_not_cancelled(job_id)
            status = entry.get("status")
            if status == "downloading":
                total = entry.get("total_bytes") or entry.get("total_bytes_estimate") or 0
                done = entry.get("downloaded_bytes") or 0
                percent = (float(done) / float(total) * 100.0) if total else 0.0
                update_job(
                    job_id,
                    status="downloading",
                    progress_percent=max(0.0, min(98.0, percent)),
                    speed_text=format_speed(entry.get("speed")),
                    eta_text=format_eta(entry.get("eta")),
                    detail=Path(str(entry.get("filename", ""))).name or "Downloading...",
                )
            elif status == "finished":
                update_job(
                    job_id,
                    status="processing",
                    progress_percent=99.0,
                    speed_text="0 B/s",
                    eta_text="00:00",
                    detail="Finalizing file",
                )

        output_template = str(temp_dir / safe_output_template())
        ensure_job_not_cancelled(job_id)
        selectors = _selector_chain(chosen_selector, label)

        try:
            info = _download_with_selector_chain(
                normalized=normalized,
                output_template=output_template,
                cookies_file=cookies_file,
                proxy_url=proxy_url,
                playlist_mode=False,
                selectors=selectors,
                progress_hook=progress_hook,
                job_id=job_id,
                retry_detail="Selected format unavailable. Retrying with alternative quality...",
            )
        except Exception as first_exc:
            first_msg = str(first_exc).lower()
            if any(token in first_msg for token in ("10054", "handshake", "timed out", "forcibly closed")):
                LOGGER.warning(
                    "direct_retry request_id=%s job_id=%s reason=%s",
                    _request_id(),
                    job_id,
                    str(first_exc),
                )
                update_job(
                    job_id,
                    status="retrying",
                    detail="Connection reset detected. Retrying with compatibility mode...",
                    speed_text="0 B/s",
                    eta_text="--",
                    retry_count=1,
                )
                compatibility_selector = selectors[-1] if selectors else "bestvideo*+bestaudio/best"
                fallback = build_options(
                    output_template,
                    cookies_file,
                    proxy_url,
                    playlist_mode=False,
                    selector=compatibility_selector,
                    progress_hook=progress_hook,
                )
                fallback["force_generic_extractor"] = True
                fallback["nocheckcertificate"] = True
                fallback["socket_timeout"] = 90
                fallback["concurrent_fragment_downloads"] = 1
                fallback["http_chunk_size"] = 0
                with YoutubeDL(fallback) as ydl:
                    info = ydl.extract_info(normalized, download=True)
            else:
                raise

        files = _post_download_files(temp_dir)
        ensure_job_not_cancelled(job_id)
        if not files:
            raise RuntimeError("No downloadable output file was produced.")

        final_file = files[-1]
        video_title = _extract_title(info, fallback=label)
        safe_label = sanitize_name(video_title)
        ext = final_file.suffix or ".mp4"
        download_name = f"{safe_label}{ext}"

        update_job(
            job_id,
            status="completed",
            progress_percent=100.0,
            speed_text="0 B/s",
            eta_text="00:00",
            detail="Ready for browser download",
            artifact_path=str(final_file),
            download_name=download_name,
        )
    except Exception as exc:
        if is_job_cancelled(job_id):
            update_job(job_id, status="cancelled", error="Download cancelled by user", detail="Cancelled")
        else:
            update_job(job_id, status="failed", error=str(exc), detail="Failed")


def process_download_job(
    job_id: str,
    mode: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
) -> None:
    if mode == "single":
        run_single_job(job_id, url, selector, label, cookies_file, proxy_url)
    elif mode == "playlist":
        run_playlist_job(job_id, url, selector, label, cookies_file, proxy_url)
    elif mode == "direct":
        run_direct_job(job_id, url, selector, label, cookies_file, proxy_url)
    else:
        update_job(job_id, status="failed", error=f"Unsupported mode: {mode}", detail="Failed")


@APP.route("/", methods=["GET"])
def index() -> str:
    return render_template_string(HTML_TEMPLATE)


@APP.route("/health", methods=["GET"])
def health() -> Response:
    ffmpeg_ok = resolve_ffmpeg_location() is not None
    js_runtime = detect_js_runtime()
    cookies_env = _cookie_env_health()
    proxy_configured = _resolve_proxy_url(None) is not None
    db_ok = True
    db_error = ""
    try:
        with _db_connect() as conn:
            conn.execute("SELECT 1")
    except Exception as exc:
        db_ok = False
        db_error = str(exc)
    redis_ok = False
    redis_error = ""
    queue_depth = 0
    try:
        redis_conn = get_job_queue()
        if redis_conn is not None:
            queue_depth = int(redis_conn.llen(REDIS_QUEUE_NAME))
            redis_ok = True
    except Exception as exc:
        redis_ok = False
        redis_error = str(exc)

    return jsonify(
        {
            "request_id": _request_id(),
            "status": "ok" if db_ok else "degraded",
            "yt_dlp": {"version": _yt_dlp_version()},
            "ffmpeg": {"available": ffmpeg_ok},
            "js_runtime": {"available": bool(js_runtime), "name": js_runtime or "none"},
            "cookies_env": cookies_env,
            "sqlite": {"available": db_ok, "error": db_error},
            "redis": {"available": redis_ok, "error": redis_error, "queue": REDIS_QUEUE_NAME, "pending_jobs": queue_depth},
            "proxy": {"configured": proxy_configured, "note": "Set PULSEDROP_PROXY env var or pass 'proxy' in request body"},
        }
    )


@APP.route("/qualities", methods=["POST"])
def qualities() -> Response:
    payload = _expect_json_payload()
    url = str(payload.get("url", ""))
    user_proxy = str(payload.get("proxy", "") or "").strip() or None
    proxy_url = _resolve_proxy_url(user_proxy)
    raw_cookies_file = str(payload.get("cookies", "") or "").strip() or None
    cookies_file = _resolve_cookie_file(raw_cookies_file)
    cached = _quality_cache_get("single", url, cookies_file, proxy_url)
    if cached:
        cached_qualities = cached.get("qualities") if isinstance(cached, dict) else None
        if not (
            isinstance(cached_qualities, list)
            and len(cached_qualities) <= 1
            and platform_name(url) == "YouTube"
        ):
            cached["request_id"] = _request_id()
            cached["cached"] = True
            return jsonify(cached)
        # Re-probe YouTube if cached list looks truncated (common with transient extractor/client limits).
        LOGGER.info("quality_cache_bypass request_id=%s reason=truncated_youtube url=%s", _request_id(), url)
    result = extract_quality_options(url, cookies_file=cookies_file, proxy_url=proxy_url)
    _quality_cache_set("single", url, cookies_file, proxy_url, result)
    result["request_id"] = _request_id()
    result["cached"] = False
    return jsonify(result)


@APP.route("/direct-qualities", methods=["POST"])
def direct_qualities() -> Response:
    payload = _expect_json_payload()
    url = str(payload.get("url", ""))
    user_proxy = str(payload.get("proxy", "") or "").strip() or None
    proxy_url = _resolve_proxy_url(user_proxy)
    raw_cookies_file = str(payload.get("cookies", "") or "").strip() or None
    cookies_file = _resolve_cookie_file(raw_cookies_file)
    cached = _quality_cache_get("direct", url, cookies_file, proxy_url)
    if cached:
        cached["request_id"] = _request_id()
        cached["cached"] = True
        return jsonify(cached)
    result = extract_direct_quality_options(url, cookies_file=cookies_file, proxy_url=proxy_url)
    _quality_cache_set("direct", url, cookies_file, proxy_url, result)
    result["request_id"] = _request_id()
    result["cached"] = False
    return jsonify(result)


@APP.route("/playlist-qualities", methods=["POST"])
def playlist_qualities() -> Response:
    payload = _expect_json_payload()
    url = str(payload.get("url", ""))
    user_proxy = str(payload.get("proxy", "") or "").strip() or None
    proxy_url = _resolve_proxy_url(user_proxy)
    raw_cookies_file = str(payload.get("cookies", "") or "").strip() or None
    cookies_file = _resolve_cookie_file(raw_cookies_file)
    cached = _quality_cache_get("playlist", url, cookies_file, proxy_url)
    if cached:
        cached["request_id"] = _request_id()
        cached["cached"] = True
        return jsonify(cached)
    result = extract_playlist_quality_options(url, cookies_file=cookies_file, proxy_url=proxy_url)
    _quality_cache_set("playlist", url, cookies_file, proxy_url, result)
    result["request_id"] = _request_id()
    result["cached"] = False
    return jsonify(result)


@APP.route("/start-download", methods=["POST"])
def start_download() -> Response:
    payload = _expect_json_payload()
    mode = str(payload.get("mode", "single"))
    url = str(payload.get("url", ""))
    selector = str(payload.get("selector", ""))
    label = str(payload.get("label", "video"))
    user_proxy = str(payload.get("proxy", "") or "").strip() or None
    proxy_url = _resolve_proxy_url(user_proxy)
    raw_cookies_file = str(payload.get("cookies", "") or "").strip() or None

    if mode not in {"single", "playlist", "direct"}:
        raise APIError("Invalid mode", 400, "invalid_mode")

    try:
        cookies_file = _resolve_cookie_file(raw_cookies_file)
        if mode == "direct":
            ensure_http_url(url)
        else:
            ensure_valid_url(url)
    except Exception as exc:
        raise APIError(str(exc), 400, "validation_error")

    if mode in {"single", "playlist"} and not selector:
        raise APIError("Missing quality selector", 400, "missing_selector")

    job_id = uuid.uuid4().hex[:12]
    job = DownloadJob(job_id=job_id, mode=mode, status="queued", detail="Queued")
    with JOBS_LOCK:
        JOBS[job_id] = job
        persist_job(job)

    queued = False
    try:
        queued = enqueue_download_job(job_id, mode, url, selector, label, cookies_file, proxy_url)
    except Exception as exc:
        LOGGER.warning("redis_enqueue_failed request_id=%s error=%s", _request_id(), str(exc))
        queued = False

    if not queued:
        update_job(job_id, status="queued", detail="Queued (local worker)")
        thread = threading.Thread(
            target=process_download_job,
            args=(job_id, mode, url, selector, label, cookies_file, proxy_url),
            daemon=True,
        )
        thread.start()
    else:
        update_job(job_id, status="queued", detail=f"Queued in Redis ({REDIS_QUEUE_NAME})")

    LOGGER.info("job_created request_id=%s job_id=%s mode=%s", _request_id(), job_id, mode)
    return jsonify({"job_id": job_id, "request_id": _request_id(), "queued_backend": "redis" if queued else "local"})


@APP.route("/download-status/<job_id>", methods=["GET"])
def download_status(job_id: str) -> Response:
    with JOBS_LOCK:
        job = JOBS.get(job_id)
    if not job:
        job = load_job_from_db(job_id)
        if not job:
            return _json_error("Job not found", 404)
    if job:
        payload = {
            "job_id": job.job_id,
            "mode": job.mode,
            "status": job.status,
            "progress_percent": job.progress_percent,
            "speed_text": job.speed_text,
            "eta_text": job.eta_text,
            "detail": job.detail,
            "error": job.error,
            "retry_count": job.retry_count,
            "request_id": _request_id(),
        }
    return jsonify(payload)


@APP.route("/active-jobs", methods=["GET"])
def active_jobs() -> Response:
    statuses = {"queued", "downloading", "processing", "retrying", "completed"}
    rows = []
    for job in list_recent_jobs(limit=25):
        if job.status not in statuses:
            continue
        if job.status == "completed":
            artifact = Path(job.artifact_path) if job.artifact_path else None
            if not artifact or not artifact.exists() or not artifact.is_file():
                continue
        rows.append(
            {
                "job_id": job.job_id,
                "mode": job.mode,
                "status": job.status,
                "progress_percent": job.progress_percent,
                "speed_text": job.speed_text,
                "eta_text": job.eta_text,
                "detail": job.detail,
                "error": job.error,
                "retry_count": job.retry_count,
                "created_at": job.created_at,
            }
        )
    return jsonify({"jobs": rows, "request_id": _request_id()})


@APP.route("/cancel-download", methods=["POST"])
def cancel_download() -> Response:
    payload = request.get_json(silent=True) or {}
    job_id = str(payload.get("job_id", "")).strip()
    if not job_id:
        return _json_error("Missing job_id", 400)
    
    with JOBS_LOCK:
        job = JOBS.get(job_id)
    
    if not job:
        job = load_job_from_db(job_id)
    
    if not job:
        return _json_error("Job not found", 404)
    
    # Mark job as cancelled
    if job.status in ("queued", "downloading"):
        job.status = "cancelled"
        job.error = "Download cancelled by user"
        update_job(job_id, status="cancelled", error="Download cancelled by user")
    
    return jsonify({"job_id": job_id, "status": "cancelled", "request_id": _request_id()})


@APP.route("/download-result/<job_id>", methods=["GET"])
def download_result(job_id: str) -> Response:
    with JOBS_LOCK:
        job = JOBS.get(job_id)
    if not job:
        job = load_job_from_db(job_id)
    if not job:
        return _json_error("Job not found", 404)
    if job.status != "completed" or not job.artifact_path:
        return _json_error("Result not ready", 409)
    artifact_path = Path(job.artifact_path)
    download_name = job.download_name or artifact_path.name
    temp_dir = Path(job.temp_dir) if job.temp_dir else None

    if not artifact_path.exists() or not artifact_path.is_file():
        return _json_error("Result file missing", 410)

    response = send_file(artifact_path, as_attachment=True, download_name=download_name)

    @response.call_on_close
    def _cleanup() -> None:
        if temp_dir:
            _cleanup_path(temp_dir)
        with JOBS_LOCK:
            JOBS.pop(job_id, None)
        delete_job_from_db(job_id)

    return response


def main() -> int:
    parser = argparse.ArgumentParser(description="Cross-device downloader app for YouTube, Facebook, Instagram, TikTok.")
    parser.add_argument("url", nargs="?", help="Direct media URL to inspect qualities")
    parser.add_argument("--serve", action="store_true", help="Run web UI so all devices can use it from browser")
    parser.add_argument("--worker", action="store_true", help="Run Redis background worker")
    parser.add_argument("--host", default="0.0.0.0", help="Host for web server (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8080, help="Port for web server (default: 8080)")
    args = parser.parse_args()

    if args.worker:
        return run_worker_loop()

    if args.serve or not args.url:
        print(f"Starting web app on http://{args.host}:{args.port}")
        APP.run(host=args.host, port=args.port, debug=False)
        return 0

    try:
        result = extract_quality_options(args.url)
        print("Available qualities:")
        print(json.dumps(result, indent=2))
    except Exception as exc:
        print(f"Failed: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
