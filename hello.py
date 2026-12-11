import argparse
import atexit
import base64
import functools
import hashlib
import ipaddress
import importlib.metadata
import logging
import json
import mimetypes
import os
import re
import secrets
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import zipfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from urllib.error import URLError
from urllib.parse import parse_qs, parse_qsl, quote, urlencode, urlparse, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen

try:
    import imageio_ffmpeg as _imageio_ffmpeg  # optional local fallback only; Docker installs system ffmpeg
except Exception:  # pragma: no cover
    _imageio_ffmpeg = None  # type: ignore[assignment]
from flask import Flask, Response, g, jsonify, render_template_string, request, send_file
from redis import Redis
from yt_dlp import YoutubeDL
from yt_dlp.utils import DownloadError, ExtractorError

# Optional fallback tools — imported lazily; missing ones are silently skipped.
def _gallery_dl_exe() -> str | None:
    """Path to gallery-dl executable (pip-installed or system)."""
    return shutil.which("gallery-dl")

def _streamlink_exe() -> str | None:
    """Path to streamlink executable."""
    return shutil.which("streamlink")

# Sites where gallery-dl reliably beats yt-dlp for video extraction.
_GALLERY_DL_PREFERRED = frozenset({
    "Twitter", "Reddit", "Pinterest", "Tumblr", "Threads",
})
# Sites where streamlink is preferred for live content.
_STREAMLINK_PREFERRED = frozenset({
    "Twitch", "YouTube", "Kick",
})


APP = Flask(__name__)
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


def _env_int(name: str, default: int, minimum: int | None = None, maximum: int | None = None) -> int:
    raw = (os.getenv(name) or "").strip()
    try:
        val = int(raw) if raw else int(default)
    except ValueError:
        val = int(default)
    if minimum is not None:
        val = max(int(minimum), val)
    if maximum is not None:
        val = min(int(maximum), val)
    return val


def _env_flag(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() in {"1", "true", "yes", "on"}


def _max_file_size_bytes() -> int:
    return _env_int("PULSEDROP_MAX_FILE_SIZE_MB", 700, minimum=1) * 1024 * 1024


def _playlist_limit() -> int:
    return _env_int("PULSEDROP_MAX_PLAYLIST_ITEMS", 20, minimum=1, maximum=500)


def _artifact_ttl_seconds() -> float:
    return float(_env_int("PULSEDROP_ARTIFACT_TTL_SECONDS", 7200, minimum=60))


def _max_concurrent_downloads() -> int:
    return _env_int("PULSEDROP_MAX_CONCURRENT_DOWNLOADS", 1, minimum=1, maximum=4)


_DOWNLOAD_SEMAPHORE = threading.BoundedSemaphore(_max_concurrent_downloads())

_METADATA_HOSTS = {"metadata.google.internal", "metadata", "instance-data"}
_BLOCKED_HOST_SUFFIXES = (".local", ".internal", ".lan", ".home", ".corp", ".intranet")


def _is_blocked_ip(ip_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return True
    return bool(
        ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast
        or ip.is_reserved or ip.is_unspecified
    )


def assert_public_url(url: str) -> None:
    """Block SSRF targets: private/loopback/link-local/metadata hosts.

    Set PULSEDROP_ALLOW_PRIVATE_URLS=1 only for trusted local development.
    Note: this validates the initial host (and short-URL redirect hops we
    resolve ourselves); yt-dlp/ffmpeg may still follow in-stream redirects,
    and DNS can be rebound between this check and the fetch (TOCTOU).
    """
    if _env_flag("PULSEDROP_ALLOW_PRIVATE_URLS"):
        return
    parsed = urlparse(url)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        raise ValueError("Please provide a valid URL that starts with http:// or https://")
    host = parsed.hostname.strip().lower().rstrip(".")
    if host in _METADATA_HOSTS or host.endswith(_BLOCKED_HOST_SUFFIXES):
        raise ValueError("URL host is not allowed (private or metadata address)")
    try:
        ipaddress.ip_address(host)
        literal = True
    except ValueError:
        literal = False
    if literal:
        if _is_blocked_ip(host):
            raise ValueError("URL host is not allowed (private or metadata address)")
        return
    port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    try:
        infos = socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)
    except OSError as exc:
        raise ValueError("Could not resolve URL host") from exc
    if not infos:
        raise ValueError("Could not resolve URL host")
    for info in infos:
        ip_str = str(info[4][0])
        if _is_blocked_ip(ip_str):
            raise ValueError("URL host is not allowed (private or metadata address)")


class _SsrfSafeRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        assert_public_url(newurl)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_RATE_LIMIT_PATHS = {"/qualities", "/direct-qualities", "/playlist-qualities", "/start-download"}
_MEMORY_RATE_BUCKETS: dict[str, list[float]] = {}
_MEMORY_RATE_LOCK = threading.Lock()


def _maybe_enforce_memory_rate_limit() -> None:
    """Per-IP in-memory fixed-window limit (works without Redis)."""
    if (request.path or "") not in _RATE_LIMIT_PATHS:
        return
    limit = _env_int("PULSEDROP_RATE_LIMIT_PER_MINUTE", 30, minimum=0)
    if limit <= 0:
        return
    key = f"{_client_ip_for_rate_limit()}:{request.path}"
    now = time.time()
    with _MEMORY_RATE_LOCK:
        bucket = [t for t in _MEMORY_RATE_BUCKETS.get(key, []) if now - t < 60]
        if len(bucket) >= limit:
            _MEMORY_RATE_BUCKETS[key] = bucket
            raise APIError("Too many requests. Please wait a minute and try again.", 429, "rate_limited")
        bucket.append(now)
        _MEMORY_RATE_BUCKETS[key] = bucket
        if len(_MEMORY_RATE_BUCKETS) > 512:  # bound memory: drop emptied buckets
            for k in [k for k, v in _MEMORY_RATE_BUCKETS.items() if not v or now - max(v) >= 60]:
                _MEMORY_RATE_BUCKETS.pop(k, None)


def _maybe_enforce_access_password() -> None:
    """Optional shared-password gate (PULSEDROP_ACCESS_PASSWORD). No-op when unset."""
    expected = (os.getenv("PULSEDROP_ACCESS_PASSWORD") or "").strip()
    if not expected or (request.path or "") == "/health":
        return
    supplied = (
        (request.headers.get("X-Pulse-Password") or "").strip()
        or (request.cookies.get("PulseAccess") or "").strip()
        or ((request.args.get("password") or "").strip() if request.path == "/" else "")
    )
    if supplied and secrets.compare_digest(supplied, expected):
        if request.path == "/" and (request.args.get("password") or "").strip():
            g.pulse_access_cookie = expected
        return
    raise APIError("Access password required", 401, "unauthorized")


def _check_artifact_size(path) -> None:
    try:
        size = Path(path).stat().st_size
    except OSError:
        return
    limit = _max_file_size_bytes()
    if size > limit:
        raise RuntimeError(f"Download exceeds the maximum allowed size ({format_size(limit)}).")


def _remove_job_artifacts(artifact_path: str, temp_dir: str) -> None:
    for raw in (artifact_path, temp_dir):
        if raw:
            try:
                rp = Path(raw)
                if rp.is_dir():
                    shutil.rmtree(rp, ignore_errors=True)
                elif rp.is_file():
                    rp.unlink(missing_ok=True)
            except OSError:
                pass


def cleanup_expired_artifacts() -> None:
    """Delete completed artifacts + old job rows past TTL. Never touches active jobs."""
    ttl = _artifact_ttl_seconds()
    now = time.time()
    try:
        with _db_connect() as conn:
            rows = conn.execute(
                "SELECT job_id,status,artifact_path,temp_dir,updated_at FROM jobs "
                "WHERE status IN ('completed','failed','cancelled')"
            ).fetchall()
    except Exception:
        return
    for row in rows:
        try:
            updated = float(row["updated_at"] or 0)
        except Exception:
            continue
        if now - updated < ttl:
            continue
        _remove_job_artifacts(str(row["artifact_path"] or ""), str(row["temp_dir"] or ""))
        try:
            with _db_connect() as conn:
                conn.execute("DELETE FROM jobs WHERE job_id=?", (row["job_id"],))
        except Exception:
            pass
        with JOBS_LOCK:
            JOBS.pop(str(row["job_id"]), None)


def cleanup_stale_on_startup() -> None:
    """Mark interrupted jobs failed and delete stale pulse_* temp dirs (single-process deploy)."""
    try:
        with _db_connect() as conn:
            conn.execute(
                "UPDATE jobs SET status='failed', detail='Failed', "
                "error='Interrupted: server restarted before the download finished.' "
                "WHERE status IN ('queued','downloading','processing','retrying')"
            )
    except Exception:
        pass
    tmp_root = Path(tempfile.gettempdir())
    try:
        for child in tmp_root.glob("pulse_*_*"):
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
    except OSError:
        pass


def _artifact_cleanup_loop() -> None:
    while True:
        time.sleep(300)
        cleanup_expired_artifacts()


def _verbose_api() -> bool:
    """Full diagnostics in JSON (request_id, detailed /health). Default off for public-facing installs."""
    return (os.getenv("PULSEDROP_VERBOSE_API") or "").strip().lower() in {"1", "true", "yes", "on"}


def _redis_rate_limit_per_minute() -> int:
    """If > 0 and Redis is configured, enforce per-IP per-route limit (fixed 60s window)."""
    raw = (os.getenv("PULSEDROP_REDIS_RATE_LIMIT") or "").strip()
    if not raw:
        return 0
    try:
        return max(0, int(raw))
    except ValueError:
        return 0


def _client_ip_for_rate_limit() -> str:
    forwarded = (request.headers.get("X-Forwarded-For") or "").strip()
    if forwarded:
        return forwarded.split(",")[0].strip() or "unknown"
    return (request.remote_addr or "unknown").strip() or "unknown"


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
    owner_id: str = ""


def _db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with _db_connect() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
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
        _ensure_owner_id_column(conn)


def _ensure_owner_id_column(conn: sqlite3.Connection) -> None:
    cols = {row[1] for row in conn.execute("PRAGMA table_info(jobs)").fetchall()}
    if "owner_id" not in cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN owner_id TEXT NOT NULL DEFAULT ''")


def persist_job(job: DownloadJob) -> None:
    now = time.time()
    with _db_connect() as conn:
        conn.execute(
            """
            INSERT INTO jobs (
                job_id, mode, status, progress_percent, speed_text, eta_text,
                detail, error, temp_dir, artifact_path, download_name, retry_count,
                created_at, updated_at, owner_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                updated_at=excluded.updated_at,
                owner_id=excluded.owner_id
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
                job.owner_id or "",
            ),
        )


def _job_from_row(row: sqlite3.Row) -> DownloadJob:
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
        owner_id=_row_owner_id(row),
    )


def _row_owner_id(row: sqlite3.Row) -> str:
    try:
        return str(row["owner_id"] or "")
    except (KeyError, IndexError):
        return ""


def load_job_from_db(job_id: str) -> DownloadJob | None:
    with _db_connect() as conn:
        row = conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
    if not row:
        return None
    return _job_from_row(row)


def list_recent_jobs(limit: int = 20) -> list[DownloadJob]:
    with _db_connect() as conn:
        rows = conn.execute(
            "SELECT * FROM jobs ORDER BY updated_at DESC LIMIT ?",
            (int(max(1, limit)),),
        ).fetchall()
    return [_job_from_row(row) for row in rows]


def list_recent_jobs_for_owner(owner_id: str, limit: int = 25) -> list[DownloadJob]:
    oid = (owner_id or "").strip()
    if not oid:
        return []
    lim = int(max(1, min(100, limit)))
    with _db_connect() as conn:
        rows = conn.execute(
            "SELECT * FROM jobs WHERE owner_id = ? ORDER BY updated_at DESC LIMIT ?",
            (oid, lim),
        ).fetchall()
    return [_job_from_row(row) for row in rows]


def _request_owner_id() -> str | None:
    v = (request.headers.get("X-Pulse-Client") or request.headers.get("X-Pulse-Owner") or "").strip()
    if v:
        return v
    c = (request.cookies.get("PulseClientId") or "").strip()
    return c if c else None


def _job_accessible_by_requester(job: DownloadJob, owner: str | None) -> bool:
    """Legacy rows have empty owner_id — keep working for single-user upgrades; new jobs are scoped."""
    stored = (job.owner_id or "").strip()
    if not stored:
        return True
    if not owner:
        return False
    if len(stored) != len(owner):
        return False
    return secrets.compare_digest(stored, owner)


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
    payload: dict = {"error": message, "code": code}
    if _verbose_api():
        payload["request_id"] = _request_id()
        if details:
            payload["details"] = details
    return jsonify(payload), status_code


def _with_optional_request_id(body: dict) -> dict:
    body = dict(body)
    if _verbose_api():
        body["request_id"] = _request_id()
    else:
        body.pop("request_id", None)
    return body


@APP.before_request
def before_request_logging() -> None:
    incoming = request.headers.get("X-Request-ID") or request.headers.get("X-Request-Id")
    g.request_id = (incoming or uuid.uuid4().hex[:12]).strip()
    g.request_start = time.time()
    _maybe_enforce_access_password()
    _maybe_enforce_memory_rate_limit()
    _maybe_enforce_redis_rate_limit()


def _maybe_enforce_redis_rate_limit() -> None:
    limit = _redis_rate_limit_per_minute()
    if limit <= 0:
        return
    path = request.path or ""
    if path not in {
        "/qualities",
        "/direct-qualities",
        "/playlist-qualities",
        "/start-download",
    }:
        return
    redis_conn = get_redis_connection()
    if redis_conn is None:
        return
    key = f"pulsedrop:rl:{_client_ip_for_rate_limit()}:{path}"
    try:
        n = int(redis_conn.incr(key))
        if n == 1:
            redis_conn.expire(key, 60)
        if n > limit:
            LOGGER.warning(
                "rate_limited ip=%s path=%s count=%s limit=%s",
                _client_ip_for_rate_limit(),
                path,
                n,
                limit,
            )
            raise APIError("Too many requests. Please wait a minute and try again.", 429, "rate_limited")
    except APIError:
        raise
    except Exception as exc:
        LOGGER.warning("redis_rate_limit_skip error=%s", str(exc))


@APP.after_request
def after_request_logging(response: Response) -> Response:
    rid = _request_id()
    elapsed_ms = int((time.time() - float(getattr(g, "request_start", time.time()))) * 1000)
    if _verbose_api():
        response.headers["X-Request-ID"] = rid
    access_cookie = getattr(g, "pulse_access_cookie", None)
    if isinstance(access_cookie, str) and access_cookie.strip():
        response.set_cookie(
            "PulseAccess", access_cookie.strip(), max_age=30 * 24 * 3600,
            httponly=True, samesite="Lax", secure=bool(request.is_secure), path="/",
        )
    issued = getattr(g, "pulse_client_cookie", None)
    if isinstance(issued, str) and issued.strip():
        response.set_cookie(
            "PulseClientId",
            issued.strip(),
            max_age=365 * 24 * 3600,
            httponly=True,
            samesite="Lax",
            secure=bool(request.is_secure),
            path="/",
        )
    else:
        client_hdr = (request.headers.get("X-Pulse-Client") or request.headers.get("X-Pulse-Owner") or "").strip()
        if client_hdr:
            response.set_cookie(
                "PulseClientId",
                client_hdr,
                max_age=365 * 24 * 3600,
                httponly=True,
                samesite="Lax",
                secure=bool(request.is_secure),
                path="/",
            )
    LOGGER.info(
        "request_complete request_id=%s method=%s path=%s status=%s elapsed_ms=%s",
        rid,
        request.method,
        request.path,
        response.status_code,
        elapsed_ms,
    )
    return response


@APP.errorhandler(APIError)
def handle_api_error(exc: APIError) -> tuple[Response, int]:
    return _json_error(exc.message, exc.status_code, code=exc.code)


@APP.errorhandler(404)
def handle_not_found(exc: Exception) -> tuple[Response, int]:
    return _json_error("Not found", 404, code="not_found")


@APP.errorhandler(405)
def handle_method_not_allowed(exc: Exception) -> tuple[Response, int]:
    return _json_error("Method not allowed", 405, code="method_not_allowed")


@APP.errorhandler(Exception)
def handle_unexpected_error(exc: Exception) -> tuple[Response, int]:
    # Let HTTP exceptions (404, 405, etc.) pass through to their own handlers
    from werkzeug.exceptions import HTTPException
    if isinstance(exc, HTTPException):
        return _json_error(exc.description or exc.name, exc.code or 500, code="http_error")
    LOGGER.exception("unhandled_exception request_id=%s", _request_id())
    return _json_error("Internal server error", 500, code="internal_error")


@APP.route("/favicon.ico")
def favicon() -> tuple[Response, int]:
    return _json_error("Not found", 404, code="not_found")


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


_redis_lock = threading.Lock()
_redis_client: Redis | None = None
_redis_initialized = False


def get_redis_connection() -> Redis | None:
    """Single shared Redis client per process (avoids new pools on every request)."""
    global _redis_client, _redis_initialized
    if _redis_initialized:
        return _redis_client
    with _redis_lock:
        if _redis_initialized:
            return _redis_client
        _redis_initialized = True
        url = _redis_url()
        if url:
            _redis_client = Redis.from_url(url)
        return _redis_client


def enqueue_download_job(
    job_id: str,
    mode: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
    owner_id: str,
) -> bool:
    redis_conn = get_redis_connection()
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
        "owner_id": owner_id or "",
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


@functools.lru_cache(maxsize=1)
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


def _resolve_cookie_file(cookies_file: str | None = None) -> str | None:
    # Security: never honour a caller-supplied cookies path from the API.
    # Only server-provided env cookies (or a local cookies.txt next to the
    # app for local dev) are used.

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


@functools.lru_cache(maxsize=1)
def _optional_python_extras() -> dict[str, bool]:
    """Which optional libraries are installed (yt-dlp uses them for some sites / crypto / compression)."""
    out: dict[str, bool] = {}
    for label, mod in (
        ("brotli", "brotli"),
        ("pycryptodomex", "Cryptodome"),
        ("websockets", "websockets"),
        ("mutagen", "mutagen"),
        ("certifi", "certifi"),
    ):
        try:
            __import__(mod)
            out[label] = True
        except ImportError:
            out[label] = False
    return out


def _resolve_proxy_url(user_proxy: str | None = None) -> str | None:
    # Security: user-supplied proxies from API payloads are ignored.
    _ = user_proxy
    env_proxy = (os.getenv("PULSEDROP_PROXY") or "").strip()
    if env_proxy:
        return env_proxy
    return None


init_db()
cleanup_stale_on_startup()
cleanup_expired_artifacts()
threading.Thread(target=_artifact_cleanup_loop, daemon=True).start()


HTML_TEMPLATE = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
  <meta name="theme-color" content="#0a0b0e">
  <title>PulseDrop — Video downloader</title>
  <style>
    @import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700&display=swap');

    :root {
      --bg: #090a0c;
      --surface: #12141a;
      --surface-elevated: #181b22;
      --border: rgba(255, 255, 255, 0.08);
      --border-focus: rgba(59, 130, 246, 0.45);
      --text: #f4f4f5;
      --text-muted: #a1a1aa;
      --accent: #3b82f6;
      --accent-hover: #2563eb;
      --accent-muted: rgba(59, 130, 246, 0.15);
      --success: #22c55e;
      --warning: #eab308;
      --danger: #f87171;
      --radius: 14px;
      --radius-sm: 10px;
      --font: "Plus Jakarta Sans", system-ui, -apple-system, "Segoe UI", sans-serif;
      --shadow: 0 8px 30px rgba(0, 0, 0, 0.4);
    }

    *, *::before, *::after { box-sizing: border-box; }
    button, .btn, .tab, .row-action, .input {
      touch-action: manipulation;
    }
    html { scroll-behavior: smooth; }
    body {
      margin: 0;
      min-height: 100vh;
      min-height: 100dvh;
      font-family: var(--font);
      color: var(--text);
      background: var(--bg);
      background-image:
        radial-gradient(ellipse 100% 80% at 50% -30%, rgba(59, 130, 246, 0.14), transparent 55%),
        radial-gradient(ellipse 60% 50% at 100% 0%, rgba(34, 197, 94, 0.06), transparent 50%);
      padding:
        max(clamp(12px, 3.5vw, 32px), env(safe-area-inset-top, 0px))
        max(clamp(12px, 3.5vw, 32px), env(safe-area-inset-right, 0px))
        max(clamp(12px, 3.5vw, 32px), env(safe-area-inset-bottom, 0px))
        max(clamp(12px, 3.5vw, 32px), env(safe-area-inset-left, 0px));
      line-height: 1.5;
      -webkit-font-smoothing: antialiased;
      overflow-x: hidden;
    }

    .skip-link {
      position: absolute;
      left: -9999px;
      top: 0;
      padding: 12px 16px;
      background: var(--accent);
      color: #fff;
      font-weight: 600;
      border-radius: var(--radius-sm);
      z-index: 100;
    }
    .skip-link:focus {
      left: 16px;
      top: 16px;
    }

    .app-shell {
      max-width: 880px;
      margin: 0 auto;
    }

    .app-header {
      margin-bottom: 24px;
    }
    .product-kicker {
      margin: 0 0 6px;
      font-size: 0.6875rem;
      font-weight: 700;
      letter-spacing: 0.14em;
      text-transform: uppercase;
      color: var(--text-muted);
    }
    .product-title {
      margin: 0 0 10px;
      font-size: clamp(1.625rem, 4vw, 2.125rem);
      font-weight: 700;
      letter-spacing: -0.03em;
      line-height: 1.15;
    }
    .product-subtitle {
      margin: 0;
      color: var(--text-muted);
      font-size: 0.9375rem;
      max-width: 48rem;
    }

    .sites-row {
      margin-top: 14px;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 6px;
    }
    .sites-label {
      font-size: 0.6875rem;
      font-weight: 700;
      letter-spacing: 0.08em;
      text-transform: uppercase;
      color: var(--text-muted);
      flex-shrink: 0;
    }
    .site-chip {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      padding: 4px 10px;
      border-radius: 999px;
      font-size: 0.6875rem;
      font-weight: 600;
      background: rgba(255,255,255,0.04);
      border: 1px solid var(--border);
      color: var(--text-muted);
      white-space: nowrap;
    }
    .site-chip-dot {
      width: 6px; height: 6px;
      border-radius: 50%;
      background: var(--accent);
      flex-shrink: 0;
    }
    .site-chip-more {
      background: rgba(59,130,246,0.1);
      border-color: rgba(59,130,246,0.25);
      color: #93c5fd;
    }

    @media (max-width: 768px) {
      .sites-row {
        flex-wrap: nowrap;
        overflow-x: auto;
        -webkit-overflow-scrolling: touch;
        scrollbar-width: none;
        padding-bottom: 2px;
      }
      .sites-row::-webkit-scrollbar { display: none; }
      .site-chip { flex: 0 0 auto; }
    }

    .tabs {
      display: flex;
      gap: 4px;
      padding: 5px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      margin-bottom: 20px;
      box-shadow: var(--shadow);
    }
    .tab {
      flex: 1;
      min-width: 0;
      padding: 11px 12px;
      border: none;
      border-radius: var(--radius-sm);
      background: transparent;
      color: var(--text-muted);
      font-family: inherit;
      font-size: 0.8125rem;
      font-weight: 600;
      cursor: pointer;
      transition: color 0.15s ease, background 0.15s ease, box-shadow 0.15s ease;
    }
    .tab:hover { color: var(--text); }
    .tab:focus-visible {
      outline: 2px solid var(--accent);
      outline-offset: 2px;
    }
    .tab[aria-selected="true"] {
      background: var(--surface-elevated);
      color: var(--text);
      box-shadow: 0 1px 3px rgba(0, 0, 0, 0.35);
    }

    .tab-panel { display: none; animation: fadeIn 0.25s ease; }
    .tab-panel.is-active { display: block; }
    @keyframes fadeIn {
      from { opacity: 0; transform: translateY(4px); }
      to { opacity: 1; transform: translateY(0); }
    }

    .section {
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: clamp(16px, 3vw, 22px);
      background: var(--surface);
      box-shadow: var(--shadow);
    }
    .section h2 {
      margin: 0 0 18px;
      font-size: 0.8125rem;
      font-weight: 700;
      letter-spacing: 0.06em;
      text-transform: uppercase;
      color: var(--text-muted);
    }

    .grid { display: grid; gap: 0; }
    .field { margin-bottom: 16px; }
    .field:last-of-type { margin-bottom: 0; }
    .field-label {
      display: block;
      font-size: 0.6875rem;
      font-weight: 700;
      letter-spacing: 0.06em;
      text-transform: uppercase;
      color: var(--text-muted);
      margin-bottom: 8px;
    }
    .input {
      width: 100%;
      padding: 12px 14px;
      border: 1px solid var(--border);
      border-radius: var(--radius-sm);
      background: #0c0e12;
      color: var(--text);
      font-size: 0.9375rem;
      font-family: inherit;
      transition: border-color 0.15s ease, box-shadow 0.15s ease;
    }
    .input::placeholder { color: #71717a; }
    .input:hover { border-color: rgba(255, 255, 255, 0.12); }
    .input:focus {
      outline: none;
      border-color: var(--accent);
      box-shadow: 0 0 0 3px var(--accent-muted);
    }

    .row {
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      align-items: center;
      justify-content: flex-start;
      margin-top: 18px;
    }
    .stack-row {
      display: flex;
      gap: 10px;
      align-items: stretch;
    }
    .stack-row .input { flex: 1; min-width: 0; }

    .btn {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 8px;
      border: none;
      border-radius: var(--radius-sm);
      padding: 12px 20px;
      font-size: 0.875rem;
      font-weight: 700;
      font-family: inherit;
      cursor: pointer;
      transition: transform 0.12s ease, background 0.15s ease, box-shadow 0.15s ease, opacity 0.15s ease;
    }
    .btn:focus-visible {
      outline: 2px solid var(--accent);
      outline-offset: 2px;
    }
    .btn-primary {
      background: linear-gradient(180deg, var(--accent) 0%, var(--accent-hover) 100%);
      color: #fff;
      box-shadow: 0 2px 12px rgba(59, 130, 246, 0.35);
    }
    .btn-primary:hover:not(:disabled) {
      filter: brightness(1.06);
      transform: translateY(-1px);
    }
    .btn-primary:active:not(:disabled) { transform: translateY(0); }
    .btn-primary:disabled {
      opacity: 0.55;
      cursor: not-allowed;
      transform: none;
      box-shadow: none;
    }

    .btn-ghost {
      background: var(--surface-elevated);
      color: var(--text);
      border: 1px solid var(--border);
      min-width: 48px;
      padding-left: 16px;
      padding-right: 16px;
      font-size: 1.25rem;
      line-height: 1;
    }
    .btn-ghost:hover:not(:disabled) {
      background: rgba(255, 255, 255, 0.06);
      border-color: rgba(255, 255, 255, 0.14);
    }

    .btn-danger {
      margin-top: 14px;
      width: 100%;
      background: rgba(248, 113, 113, 0.12);
      color: #fecaca;
      border: 1px solid rgba(248, 113, 113, 0.35);
    }
    .btn-danger:hover:not(:disabled) {
      background: rgba(248, 113, 113, 0.2);
    }

    .meta {
      color: var(--text-muted);
      font-size: 0.875rem;
      line-height: 1.55;
      margin-top: 14px;
      padding: 12px 14px;
      border-radius: var(--radius-sm);
      background: rgba(255, 255, 255, 0.03);
      border: 1px solid var(--border);
      min-height: 1.25em;
    }
    .meta:empty { display: none; padding: 0; border: none; min-height: 0; margin: 0; }

    .section-note {
      margin-top: 16px;
      padding-top: 16px;
      border-top: 1px solid var(--border);
      color: var(--text-muted);
      font-size: 0.8125rem;
      line-height: 1.5;
    }

    .table-scroll {
      overflow-x: auto;
      margin-top: 14px;
      border-radius: var(--radius-sm);
      border: 1px solid var(--border);
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 0.875rem;
      background: #0c0e12;
    }
    th, td {
      text-align: left;
      padding: 12px 14px;
      border-bottom: 1px solid var(--border);
    }
    th {
      font-weight: 600;
      color: var(--text-muted);
      font-size: 0.75rem;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      background: rgba(255, 255, 255, 0.03);
    }
    tr:last-child td { border-bottom: none; }
    tbody tr:hover td { background: rgba(255, 255, 255, 0.02); }

    .row-action {
      border: 1px solid rgba(59, 130, 246, 0.45);
      border-radius: var(--radius-sm);
      background: rgba(59, 130, 246, 0.12);
      color: #93c5fd;
      font-weight: 700;
      font-size: 0.8125rem;
      padding: 8px 14px;
      cursor: pointer;
      font-family: inherit;
      transition: background 0.15s ease, border-color 0.15s ease;
    }
    .row-action:hover {
      background: rgba(59, 130, 246, 0.22);
      border-color: rgba(59, 130, 246, 0.65);
    }
    .row-action:focus-visible {
      outline: 2px solid var(--accent);
      outline-offset: 2px;
    }

    .hidden { display: none !important; }

    .queue-wrap {
      margin-top: 14px;
      padding: 14px;
      border: 1px solid var(--border);
      border-radius: var(--radius-sm);
      background: rgba(255, 255, 255, 0.02);
    }
    .queue-title {
      font-size: 0.6875rem;
      font-weight: 700;
      letter-spacing: 0.08em;
      text-transform: uppercase;
      color: var(--text-muted);
    }
    .queue-list {
      margin-top: 10px;
      max-height: 200px;
      overflow-y: auto;
      display: grid;
      gap: 8px;
    }
    .queue-item {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      padding: 10px 12px;
      border-radius: var(--radius-sm);
      background: var(--surface-elevated);
      border: 1px solid var(--border);
      font-size: 0.8125rem;
    }
    .queue-item-url {
      word-break: break-all;
      color: var(--text-muted);
    }
    .queue-item-remove {
      flex-shrink: 0;
      padding: 6px 10px;
      font-size: 0.75rem;
      font-weight: 600;
      font-family: inherit;
      border: none;
      border-radius: 8px;
      cursor: pointer;
      background: rgba(248, 113, 113, 0.15);
      color: #fecaca;
    }
    .queue-item-remove:hover { background: rgba(248, 113, 113, 0.28); }

    .progress-wrap { margin-top: 16px; }
    .progress-bar {
      height: 8px;
      border-radius: 999px;
      background: rgba(255, 255, 255, 0.08);
      overflow: hidden;
      margin-top: 10px;
    }
    .progress-fill {
      height: 100%;
      width: 0%;
      border-radius: 999px;
      background: linear-gradient(90deg, var(--accent), #60a5fa);
      transition: width 0.35s ease;
    }
    #single-progress-text,
    #playlist-progress-text,
    #direct-progress-text {
      font-size: 0.8125rem;
      font-variant-numeric: tabular-nums;
    }

    .link-download {
      color: #93c5fd;
      font-weight: 600;
      text-decoration: underline;
      text-underline-offset: 3px;
    }
    .link-download:hover { color: #bfdbfe; }

    .app-footer {
      margin-top: 32px;
      padding-top: 20px;
      border-top: 1px solid var(--border);
      font-size: 0.75rem;
      color: var(--text-muted);
      line-height: 1.55;
      text-align: center;
    }

    /* Mobile-first: touch targets, no horizontal scroll, readable tables */
    @media (max-width: 768px) {
      .app-shell { max-width: 100%; }
      .app-header { margin-bottom: 16px; }
      .product-subtitle { font-size: 0.875rem; }

      .tabs {
        flex-direction: row;
        flex-wrap: nowrap;
        overflow-x: auto;
        -webkit-overflow-scrolling: touch;
        gap: 6px;
        padding: 6px;
        scroll-snap-type: x mandatory;
        scrollbar-width: none;
      }
      .tabs::-webkit-scrollbar { height: 0; }
      .tab {
        flex: 1 0 auto;
        min-width: min(42%, 11rem);
        max-width: 12rem;
        min-height: 48px;
        padding: 12px 14px;
        font-size: 0.8125rem;
        scroll-snap-align: start;
      }

      .section { padding: 14px; }
      .section h2 { margin-bottom: 14px; }
      .section-note { font-size: 0.8125rem; }

      .input {
        font-size: 16px;
        min-height: 48px;
        padding: 12px 14px;
      }

      .row {
        flex-direction: column;
        align-items: stretch;
        margin-top: 14px;
      }
      .btn-primary {
        width: 100%;
        min-height: 48px;
        padding: 14px 18px;
        font-size: 0.9375rem;
      }
      .stack-row {
        flex-direction: column;
        align-items: stretch;
        gap: 10px;
      }
      .btn-ghost {
        width: 100%;
        min-height: 48px;
        font-size: 1.35rem;
      }

      .meta {
        font-size: 0.8125rem;
        padding: 12px;
        word-break: break-word;
        overflow-wrap: anywhere;
      }

      .table-scroll {
        overflow-x: visible;
        margin-left: -2px;
        margin-right: -2px;
        padding-left: 2px;
        padding-right: 2px;
        border: none;
      }
      table, thead, tbody, th, td, tr { display: block; width: 100%; }
      thead { display: none; }
      table { border: none; background: transparent; }
      tbody { display: flex; flex-direction: column; gap: 12px; }
      tr {
        border: 1px solid var(--border);
        border-radius: var(--radius-sm);
        background: #0c0e12;
        padding: 0;
        overflow: hidden;
      }
      td {
        border: none;
        padding: 12px 14px;
        display: flex;
        gap: 10px;
      }
      td + td { border-top: 1px solid var(--border); }
      td::before {
        content: attr(data-label);
        color: var(--text-muted);
        font-size: 0.6875rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.05em;
      }
      /* Label + value on one row for data cells; action column stacks full-width button */
      tr td:not(:last-child) {
        flex-direction: row;
        flex-wrap: wrap;
        justify-content: space-between;
        align-items: center;
        gap: 8px;
      }
      tr td:not(:last-child)::before {
        flex: 0 0 auto;
        max-width: 46%;
      }
      tr td:last-child {
        flex-direction: column;
        align-items: stretch;
      }
      td .row-action {
        width: 100%;
        min-height: 48px;
        padding: 12px 16px;
        font-size: 0.875rem;
      }
      tbody tr:hover td { background: transparent; }

      .progress-wrap { margin-top: 10px; }
      .progress-bar { height: 10px; margin-top: 8px; }
      #single-progress-text,
      #playlist-progress-text,
      #direct-progress-text {
        font-size: 0.75rem;
        line-height: 1.45;
      }

      .queue-list { max-height: min(40vh, 240px); }
      .queue-item {
        flex-direction: column;
        align-items: stretch;
        gap: 10px;
      }
      .queue-item-remove {
        width: 100%;
        min-height: 44px;
        padding: 10px 12px;
      }

      .btn-danger {
        margin-top: 12px;
        min-height: 48px;
        padding: 14px 16px;
      }

      .app-footer {
        margin-top: 24px;
        padding-top: 16px;
        font-size: 0.6875rem;
        padding-left: env(safe-area-inset-left, 0);
        padding-right: env(safe-area-inset-right, 0);
      }
    }

    @media (max-width: 380px) {
      .tab {
        min-width: 9.5rem;
        font-size: 0.75rem;
        padding: 12px 10px;
      }
      .product-title { font-size: 1.5rem; }
    }

    @media (prefers-reduced-motion: reduce) {
      *, *::before, *::after {
        animation-duration: 0.01ms !important;
        animation-iteration-count: 1 !important;
        transition-duration: 0.01ms !important;
      }
      html { scroll-behavior: auto; }
    }
  </style>
</head>
<body>
  <a class="skip-link" href="#main-content">Skip to content</a>
  <div class="app-shell">
    <header class="app-header">
      <p class="product-kicker">Self-hosted media</p>
      <h1 class="product-title">PulseDrop</h1>
      <p class="product-subtitle">Fetch qualities, then download in your browser — single videos, playlists (ZIP), or direct links with a queue.</p>
      <div class="sites-row" aria-label="Supported platforms">
        <span class="sites-label">Works with</span>
        <span class="site-chip"><span class="site-chip-dot"></span>YouTube</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Facebook</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Instagram</span>
        <span class="site-chip"><span class="site-chip-dot"></span>TikTok</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Twitter / X</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Reddit</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Vimeo</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Dailymotion</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Twitch</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Bilibili</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Rumble</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Odysee</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Streamable</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Kick</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Threads</span>
        <span class="site-chip"><span class="site-chip-dot"></span>LinkedIn</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Pinterest</span>
        <span class="site-chip"><span class="site-chip-dot"></span>VK</span>
        <span class="site-chip"><span class="site-chip-dot"></span>Tumblr</span>
        <span class="site-chip site-chip-more">1000+ more</span>
      </div>
    </header>

    <nav class="tabs" role="tablist" aria-label="Download mode">
      <button type="button" class="tab" role="tab" id="tab-direct" aria-selected="true" aria-controls="tab-panel-direct">Direct link</button>
      <button type="button" class="tab" role="tab" id="tab-single" aria-selected="false" aria-controls="tab-panel-single">Social Media</button>
      <button type="button" class="tab" role="tab" id="tab-playlist" aria-selected="false" aria-controls="tab-panel-playlist">YT Playlist</button>
    </nav>

    <main id="main-content">
      <div id="tab-panel-single" class="tab-panel" role="tabpanel" aria-labelledby="tab-single">
        <section class="section">
          <h2>Video URL</h2>
          <form id="quality-form" class="grid" novalidate>
            <div class="field">
              <label class="field-label" for="video-url">Link</label>
              <input id="video-url" class="input" type="url" inputmode="url" autocomplete="url" placeholder="https://… (YouTube, TikTok, Twitter, Reddit, Vimeo, …)" required>
            </div>
            <div class="row">
              <button class="btn btn-primary" type="submit">Load qualities</button>
            </div>
          </form>
          <div id="quality-info" class="meta meta-block"></div>
          <div id="quality-table-wrap" class="hidden">
            <div class="table-scroll">
              <table>
                <thead><tr><th>Quality</th><th>Est. size</th><th></th></tr></thead>
                <tbody id="quality-table-body"></tbody>
              </table>
            </div>
          </div>
          <div id="single-progress" class="progress-wrap hidden">
            <div class="meta" id="single-progress-text">Preparing…</div>
            <div class="progress-bar" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="0"><div id="single-progress-fill" class="progress-fill"></div></div>
          </div>
        </section>
      </div>

      <div id="tab-panel-playlist" class="tab-panel" role="tabpanel" aria-labelledby="tab-playlist">
        <section class="section">
          <h2>Playlist URL</h2>
          <form id="playlist-form" class="grid" novalidate>
            <div class="field">
              <label class="field-label" for="playlist-url">Link</label>
              <input id="playlist-url" class="input" type="url" inputmode="url" placeholder="https://… (YouTube playlist, Twitch, Bilibili, …)" required>
            </div>
            <div class="row">
              <button class="btn btn-primary" type="submit">Load playlist qualities</button>
            </div>
          </form>
          <div id="playlist-info" class="meta meta-block"></div>
          <div id="playlist-table-wrap" class="hidden">
            <div class="table-scroll">
              <table>
                <thead><tr><th>Quality</th><th>Per video</th><th>Approx. total</th><th></th></tr></thead>
                <tbody id="playlist-table-body"></tbody>
              </table>
            </div>
          </div>
          <div id="playlist-progress" class="progress-wrap hidden">
            <div class="meta" id="playlist-progress-text">Preparing…</div>
            <div class="progress-bar" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="0"><div id="playlist-progress-fill" class="progress-fill"></div></div>
            <button type="button" id="playlist-cancel-btn" class="btn btn-danger">Cancel download</button>
          </div>
          <p class="section-note">Videos are fetched in order and delivered as one <strong>ZIP</strong> download.</p>
        </section>
      </div>

      <div id="tab-panel-direct" class="tab-panel is-active" role="tabpanel" aria-labelledby="tab-direct">
        <section class="section">
          <h2>Direct URL</h2>
          <form id="direct-form" class="grid" novalidate>
            <div class="field">
              <label class="field-label" for="direct-url">Page or file URL</label>
              <div class="stack-row">
                <input id="direct-url" class="input" type="url" inputmode="url" placeholder="https://… (any video page, .mp4, .m3u8, …)" required>
                <button type="button" id="direct-add-btn" class="btn btn-ghost" title="Add to queue">+</button>
              </div>
            </div>
            <div id="direct-queue-wrap" class="queue-wrap hidden">
              <strong class="queue-title">Queue</strong>
              <div id="direct-queue-list" class="queue-list"></div>
            </div>
            <div class="row">
              <button class="btn btn-primary" type="submit" id="direct-submit-btn">Load qualities</button>
            </div>
          </form>
          <div id="direct-info" class="meta meta-block"></div>
          <div id="direct-table-wrap" class="hidden">
            <div class="table-scroll">
              <table>
                <thead><tr><th>Quality</th><th>Est. size</th><th></th></tr></thead>
                <tbody id="direct-table-body"></tbody>
              </table>
            </div>
          </div>
          <div id="direct-progress" class="progress-wrap hidden">
            <div class="meta" id="direct-progress-text">Preparing…</div>
            <div class="progress-bar" role="progressbar" aria-valuemin="0" aria-valuemax="100" aria-valuenow="0"><div id="direct-progress-fill" class="progress-fill"></div></div>
            <button type="button" id="direct-cancel-btn" class="btn btn-danger">Cancel download</button>
          </div>
          <p class="section-note">Queue multiple URLs with <strong>+</strong>; each runs in order. Supports any video page, direct .mp4/.m3u8 links, and all platforms listed above.</p>
        </section>
      </div>
    </main>

    <footer class="app-footer">
      Vuleo Ulta palta download korben na
      <br>
      GitHub: <a class="link-download" href="https://github.com/rakibulislamsifat" target="_blank" rel="noopener noreferrer">github.com/rakibulislamsifat</a>
    </footer>
  </div>

  <script>
    const DEFAULT_SELECTOR = 'bestvideo*+bestaudio/best[vcodec!=none][acodec!=none]/bestvideo+bestaudio/best[vcodec!=none]+bestaudio/';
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
    const ACTIVE_JOBS_STORAGE_KEY = 'pulseActiveJobs';
    const DOWNLOADED_JOBS_STORAGE_KEY = 'pulseDownloadedJobs';
    const CLIENT_ID_STORAGE_KEY = 'pulseClientId';
    const activePollers = {};

    function getPulseClientId() {
      try {
        let id = localStorage.getItem(CLIENT_ID_STORAGE_KEY);
        if (!id) {
          id = crypto.randomUUID();
          localStorage.setItem(CLIENT_ID_STORAGE_KEY, id);
        }
        return id;
      } catch (e) {
        return 'fallback-' + Math.random().toString(36).slice(2) + Math.random().toString(36).slice(2);
      }
    }

    function rememberClientTokenFromResponse(data) {
      if (!data || typeof data !== 'object' || !data.client_token) return;
      try {
        localStorage.setItem(CLIENT_ID_STORAGE_KEY, String(data.client_token));
      } catch (e) { /* ignore */ }
    }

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
      link.className = 'link-download';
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

        async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 18000) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);
      try {
        const headers = Object.assign({}, options.headers || {}, { 'X-Pulse-Client': getPulseClientId() });
        const resp = await fetch(url, { ...options, headers, signal: controller.signal });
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
        headers: { 'Content-Type': 'application/json', 'X-Pulse-Client': getPulseClientId() },
        body: JSON.stringify(payload),
      });
      const data = await resp.json();
      if (!resp.ok) {
        const req = data.request_id ? ` [request ${data.request_id}]` : '';
        throw new Error((data.error || 'Unable to start download') + req);
      }
      rememberClientTokenFromResponse(data);
      setActiveJob(mode, data.job_id);
      pollJob(data.job_id, mode);
      return data.job_id;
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
          const resp = await fetch('/download-status/' + encodeURIComponent(jobId), {
            headers: { 'X-Pulse-Client': getPulseClientId() },
          });
          const state = await resp.json();
          if (!resp.ok) throw new Error(state.error || 'Status check failed');

          const pct = Math.max(0, Math.min(100, state.progress_percent || 0));
          fill.style.width = pct + '%';
          const barEl = fill.closest('[role="progressbar"]');
          if (barEl) barEl.setAttribute('aria-valuenow', String(Math.round(pct)));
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
            } else if (mode === 'playlist') {
              currentPlaylistJobId = null;
              if (restored || alreadyDownloaded) {
                renderManualDownload(text, jobId);
              } else {
                text.textContent = 'Completed. Starting browser download...';
                triggerNativeDownload(jobId);
                markDownloadedJob(jobId);
              }
              setTimeout(() => playlistProgress.classList.add('hidden'), 4000);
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
            text.textContent = `${message}: ${state.error || 'Unknown error'}`;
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
            } else if (mode === 'playlist') {
              currentPlaylistJobId = null;
              setTimeout(() => playlistProgress.classList.add('hidden'), 3000);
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
          singleProgress.classList.remove('hidden');
          try {
            await startDownloadJob({
              mode: 'single',
              url,
              selector: row.selector,
              label: row.label,
            }, 'single');
          } catch (err) {
            singleProgressText.textContent = 'Failed to start: ' + (err.message || 'Unknown error');
          }
        };

        action.appendChild(btn);
        tr.appendChild(quality);
        tr.appendChild(size);
        tr.appendChild(action);
        qualityBody.appendChild(tr);
      }
    }

    function renderSingleAutoFallback(url, label = 'Best Available (auto)') {
      renderRows(url, [{ label, size_text: 'Auto', selector: DEFAULT_SELECTOR }]);
      qualityWrap.classList.remove('hidden');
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
                    playlistProgress.classList.remove('hidden');
                    try {
                        currentPlaylistJobId = await startDownloadJob({
                            mode: 'playlist',
                            url,
                            selector: row.selector,
                            label: row.label,
                        }, 'playlist');
                    } catch (err) {
                        playlistProgressText.textContent = 'Failed to start: ' + (err.message || 'Unknown error');
                        currentPlaylistJobId = null;
                    }
                };

                action.appendChild(btn);
                tr.appendChild(quality);
                tr.appendChild(perVideo);
                tr.appendChild(total);
                tr.appendChild(action);
                playlistBody.appendChild(tr);
            }
        }

        function renderPlaylistAutoFallback(url, label = 'Best Available (auto)') {
            renderPlaylistRows(url, [{ label, size_text: 'Auto', total_size_text: 'Unknown', selector: DEFAULT_SELECTOR }]);
            playlistWrap.classList.remove('hidden');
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
                    };
                    const resp = await fetch('/start-download', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json', 'X-Pulse-Client': getPulseClientId() },
                        body: JSON.stringify(payload),
                    });
                    const data = await resp.json();
                    if (!resp.ok) {
                        const req = data.request_id ? ` [request ${data.request_id}]` : '';
                        directProgressText.textContent = 'Failed: ' + (data.error || 'Unable to start download') + req;
                        return;
                    }
                    rememberClientTokenFromResponse(data);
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

        function renderDirectAutoFallback(url, label = 'Best Available (auto)') {
            renderDirectRows(url, [{ label, size_text: 'Auto', selector: DEFAULT_SELECTOR }]);
            directWrap.classList.remove('hidden');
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
                    body: JSON.stringify({ url })
                }, 18000, 32000);

        if (!resp.ok) {
                    const req = data.request_id ? ` [request ${data.request_id}]` : '';
                    qualityInfo.textContent = (data.error || 'Unable to read quality list') + req + ' | Showing auto mode.';
                    renderSingleAutoFallback(url, 'Best Available (auto-retry)');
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
                    ? 'Quality lookup timed out twice. If the site needs auth, configure cookies on the server (e.g. cookies.txt beside hello.py) and retry.'
          : 'Request failed. Please try again.';
        renderSingleAutoFallback(url, 'Best Available (auto fallback)');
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
                    body: JSON.stringify({ url })
                }, 22000, 38000);
                if (!resp.ok) {
                    const req = data.request_id ? ` [request ${data.request_id}]` : '';
                    playlistInfo.textContent = (data.error || 'Unable to read playlist quality list') + req + ' | Showing auto mode.';
                    renderPlaylistAutoFallback(url, 'Best Available (auto-retry)');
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
                                    ? 'Playlist quality lookup timed out twice. Configure cookies on the server if needed, then retry.'
                  : 'Request failed. Please try again.';
                renderPlaylistAutoFallback(url, 'Best Available (auto fallback)');
      } finally {
                playlistSubmit.disabled = false;
      }
    });

    // ===== DIRECT LINK QUEUE MANAGEMENT =====
    const QUEUE_STORAGE_KEY = 'directDownloadQueue';
    let currentDownloadJobId = null;
    let currentPlaylistJobId = null;
    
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
        itemDiv.className = 'queue-item';
        const urlSpan = document.createElement('span');
        urlSpan.className = 'queue-item-url';
        urlSpan.textContent = item.url.length > 72 ? item.url.substring(0, 72) + '…' : item.url;
        const removeBtn = document.createElement('button');
        removeBtn.className = 'queue-item-remove';
        removeBtn.type = 'button';
        removeBtn.textContent = 'Remove';
        removeBtn.setAttribute('aria-label', 'Remove from queue');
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
          body: JSON.stringify({ url: item.url })
        }, 18000);
        if (!resp.ok) {
          const req = data.request_id ? ` [request ${data.request_id}]` : '';
          directInfo.textContent = `Failed: ${data.error || 'Unable to read quality list'}${req} | Showing auto mode.`;
          renderDirectAutoFallback(item.url, 'Best Available (auto-retry)');
          // Continue to next in queue
          setTimeout(() => processDirectQueue(), 2000);
          return;
        }
        
        const warning = data.warning ? ` | ${data.warning}` : '';
        directInfo.textContent = `${data.title}${warning}`;
        renderDirectRows(item.url, data.qualities);
        directWrap.classList.remove('hidden');
      } catch (err) {
        directInfo.textContent = 'Request failed. Showing auto mode, then trying next in queue...';
        renderDirectAutoFallback(item.url, 'Best Available (auto fallback)');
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
            headers: { 'Content-Type': 'application/json', 'X-Pulse-Client': getPulseClientId() },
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

    document.getElementById('playlist-cancel-btn').addEventListener('click', async () => {
      if (currentPlaylistJobId) {
        try {
          await fetch('/cancel-download', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'X-Pulse-Client': getPulseClientId() },
            body: JSON.stringify({ job_id: currentPlaylistJobId })
          });
          const cancelled = currentPlaylistJobId;
          currentPlaylistJobId = null;
          clearActiveJob('playlist', cancelled);
          if (activePollers['playlist']) {
            clearInterval(activePollers['playlist']);
            delete activePollers['playlist'];
          }
          playlistProgressText.textContent = 'Cancelled.';
          setTimeout(() => playlistProgress.classList.add('hidden'), 2000);
          playlistInfo.textContent = 'Download cancelled.';
        } catch (err) {
          playlistInfo.textContent = 'Error cancelling download.';
        }
      }
    });

    async function restoreActiveJobs() {
      const localJobs = getActiveJobs();
      for (const [mode, jobId] of Object.entries(localJobs)) {
        if (!jobId) continue;
        if (mode === 'direct') {
          currentDownloadJobId = jobId;
        } else if (mode === 'playlist') {
          currentPlaylistJobId = jobId;
        }
        pollJob(jobId, mode, { restored: true });
      }

      try {
        const resp = await fetch('/active-jobs', {
          headers: { 'X-Pulse-Client': getPulseClientId() },
        });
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
          } else if (job.mode === 'playlist') {
            currentPlaylistJobId = job.job_id;
          }
          pollJob(job.job_id, job.mode, { restored: true });
        }
      } catch (err) {
        // Ignore restore failures and continue with manual usage.
      }
    }
    
    function initTabs() {
      const tabs = document.querySelectorAll('[role="tab"]');
      const byId = {
        'tab-panel-single': document.getElementById('tab-panel-single'),
        'tab-panel-playlist': document.getElementById('tab-panel-playlist'),
        'tab-panel-direct': document.getElementById('tab-panel-direct'),
      };
      tabs.forEach((tab) => {
        tab.addEventListener('click', () => {
          const panelId = tab.getAttribute('aria-controls');
          tabs.forEach((t) => t.setAttribute('aria-selected', t === tab ? 'true' : 'false'));
          Object.entries(byId).forEach(([id, el]) => {
            if (!el) return;
            el.classList.toggle('is-active', id === panelId);
          });
        });
      });
    }

    initTabs();

    // Restore queue UI on page load
    updateDirectQueueUI();
    restoreActiveJobs();
  </script>
</body>
</html>

"""


@functools.lru_cache(maxsize=1)
def resolve_ffmpeg_location() -> str | None:
    candidates: list[str] = []
    system_ffmpeg = shutil.which("ffmpeg")
    if system_ffmpeg:
        candidates.append(system_ffmpeg)
    if _imageio_ffmpeg is not None:
        try:
            bundled = _imageio_ffmpeg.get_ffmpeg_exe()
            if bundled:
                candidates.append(bundled)
        except Exception:
            pass

    for cand in candidates:
        try:
            probe = subprocess.run([cand, "-version"], capture_output=True, text=True, timeout=10)
            if probe.returncode == 0:
                return cand
        except (OSError, subprocess.SubprocessError, ValueError):
            continue
    return None


@functools.lru_cache(maxsize=1)
def _aria2c_path() -> str | None:
    return shutil.which("aria2c")


@functools.lru_cache(maxsize=1)
def _ffprobe_exe() -> str | None:
    ff = resolve_ffmpeg_location()
    if ff:
        parent = Path(ff).parent
        name = "ffprobe.exe" if sys.platform == "win32" else "ffprobe"
        cand = parent / name
        if cand.is_file():
            return str(cand)
    return shutil.which("ffprobe")


@functools.lru_cache(maxsize=512)
def _file_has_audio_stream(path_str: str) -> bool | None:
    """True if container has an audio stream. None if ffprobe missing or failed."""
    probe = _ffprobe_exe()
    if not probe:
        return None
    try:
        r = subprocess.run(
            [
                probe,
                "-v",
                "error",
                "-select_streams",
                "a",
                "-show_entries",
                "stream=index",
                "-of",
                "csv=p=0",
                path_str,
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        if r.returncode != 0:
            return None
        return bool(r.stdout.strip())
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def _best_video_with_audio_preference(candidates: list[Path]) -> Path | None:
    """Prefer the largest video file that ffprobe reports has audio."""
    if not candidates:
        return None
    best: Path | None = None
    best_key: tuple[int, int] = (-1, -1)
    for p in candidates:
        ha = _file_has_audio_stream(str(p))
        rank = 2 if ha is True else (1 if ha is None else 0)
        sz = p.stat().st_size
        key = (rank, sz)
        if key > best_key:
            best_key = key
            best = p
    return best


def platform_name(url: str) -> str | None:
    host = (urlparse(url).netloc or "").lower().lstrip("www.")
    if "youtube.com" in host or "youtu.be" in host or "youtube-nocookie.com" in host:
        return "YouTube"
    if "facebook.com" in host or "fb.watch" in host or host == "fb.com":
        return "Facebook"
    if "instagram.com" in host:
        return "Instagram"
    if "tiktok.com" in host or "vt.tiktok.com" in host:
        return "TikTok"
    if "twitter.com" in host or "x.com" in host:
        return "Twitter"
    if "reddit.com" in host or "v.redd.it" in host or host == "redd.it":
        return "Reddit"
    if "vimeo.com" in host:
        return "Vimeo"
    if "dailymotion.com" in host or host == "dai.ly":
        return "Dailymotion"
    if "twitch.tv" in host:
        return "Twitch"
    if "bilibili.com" in host or host == "b23.tv":
        return "Bilibili"
    if "rumble.com" in host:
        return "Rumble"
    if "odysee.com" in host or "lbry.tv" in host:
        return "Odysee"
    if "streamable.com" in host:
        return "Streamable"
    if "kick.com" in host:
        return "Kick"
    if "threads.net" in host:
        return "Threads"
    if "linkedin.com" in host:
        return "LinkedIn"
    if "pinterest.com" in host or "pin.it" in host:
        return "Pinterest"
    if "vk.com" in host:
        return "VK"
    if "likee.video" in host or "likee.com" in host:
        return "Likee"
    if "snapchat.com" in host:
        return "Snapchat"
    if "tumblr.com" in host:
        return "Tumblr"
    return None


def safe_output_template() -> str:
    return "%(title).180B [%(id)s].%(ext)s"


# Up-to-date UA strings; keeping these recent avoids UA-based blocking on many sites.
_UA_DESKTOP = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/133.0.0.0 Safari/537.36"
)
_UA_MOBILE = (
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/133.0.0.0 Mobile Safari/537.36"
)
_UA_SAFARI_MACOS = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_4) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) "
    "Version/17.4 Safari/605.1.15"
)


def _make_probe_headers(mobile: bool = False) -> dict:
    """Full realistic browser headers — many sites reject requests without Sec-CH-UA / Sec-Fetch-* fields."""
    if mobile:
        return {
            "User-Agent": _UA_MOBILE,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate, br",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "none",
            "Sec-Fetch-User": "?1",
            "Sec-CH-UA": '"Google Chrome";v="133", "Not-A.Brand";v="99", "Chromium";v="133"',
            "Sec-CH-UA-Mobile": "?1",
            "Sec-CH-UA-Platform": '"Android"',
            "Upgrade-Insecure-Requests": "1",
            "DNT": "1",
        }
    return {
        "User-Agent": _UA_DESKTOP,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-User": "?1",
        "Sec-CH-UA": '"Google Chrome";v="133", "Not-A.Brand";v="99", "Chromium";v="133"',
        "Sec-CH-UA-Mobile": "?0",
        "Sec-CH-UA-Platform": '"Windows"',
        "Upgrade-Insecure-Requests": "1",
        "DNT": "1",
    }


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
    assert_public_url(normalized)
    platform = platform_name(normalized)
    # Unknown platforms are passed to yt-dlp's generic extractor — it supports 1000+ sites.
    return normalized, platform or "Web"


def ensure_http_url(url: str) -> str:
    normalized = url.strip()
    if not normalized or not re.match(r"^https?://", normalized, flags=re.IGNORECASE):
        raise ValueError("Please provide a valid URL that starts with http:// or https://")
    assert_public_url(normalized)
    return normalized


def sanitize_name(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._ -]+", "", value).strip()
    return cleaned or "download"


# yt-dlp: never use `best[acodec!=none]` as a fallback — it matches audio-only formats (m4a/opus).
# Always require video via merge (`bestvideo*+bestaudio`, …) or a progressive file with both tracks.
DEFAULT_VIDEO_FORMAT = (
    "bestvideo*[height<=1080]+bestaudio/"
    "bestvideo*+bestaudio/"
    "best[vcodec!=none][acodec!=none]/"
    "bestvideo+bestaudio/"
    "best[vcodec!=none]+bestaudio/"
)
YOUTUBE_API_URL_SELECTOR_PREFIX = "__yt_api_url__:"
YOUTUBE_API_PLAYLIST_SELECTOR = "__yt_api_playlist__"


def _youtube_video_id(url: str) -> str | None:
    parsed = urlsplit(url)
    host = (parsed.netloc or "").lower()
    path = (parsed.path or "").strip("/")
    if "youtu.be" in host and path:
        return path.split("/")[0]
    if "youtube.com" in host:
        if path == "watch":
            return (parse_qs(parsed.query).get("v") or [None])[0]
        if path.startswith("shorts/"):
            return path.split("/", 1)[1].split("/")[0]
        if path.startswith("embed/"):
            return path.split("/", 1)[1].split("/")[0]
    return None


def _youtube_playlist_id(url: str) -> str | None:
    parsed = urlsplit(url)
    host = (parsed.netloc or "").lower()
    if "youtube.com" not in host and "youtu.be" not in host:
        return None
    return (parse_qs(parsed.query).get("list") or [None])[0]


def _youtube_api_instances() -> list[str]:
    raw = (os.getenv("PULSEDROP_YT_API_INSTANCES") or "").strip()
    if raw:
        items = [x.strip().rstrip("/") for x in raw.split(",") if x.strip()]
        if items:
            return items
    return [
        "https://invidious.privacyredirect.com",
        "https://yewtu.be",
        "https://invidious.fdn.fr",
    ]


def _http_json(url: str, timeout: int = 20) -> dict | None:
    req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
    try:
        with urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            parsed = json.loads(body)
            if isinstance(parsed, dict):
                return parsed
    except (URLError, TimeoutError, json.JSONDecodeError, ValueError):
        return None
    return None


def _youtube_api_get(path: str) -> dict | None:
    for base in _youtube_api_instances():
        data = _http_json(f"{base}{path}")
        if isinstance(data, dict):
            return data
    return None


def _pick_api_progressive_stream(video_info: dict) -> dict | None:
    streams = video_info.get("formatStreams")
    if not isinstance(streams, list):
        return None
    candidates = []
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        url = stream.get("url")
        if not isinstance(url, str) or not url.startswith("http"):
            continue
        label = str(stream.get("qualityLabel") or stream.get("quality") or "Auto")
        digits = re.findall(r"\d+", label)
        height = int(digits[0]) if digits else 0
        clen = stream.get("clen")
        size = int(clen) if isinstance(clen, str) and clen.isdigit() else (int(clen) if isinstance(clen, int) else None)
        candidates.append(
            {
                "url": url,
                "height": height,
                "label": label,
                "size_bytes": size,
                "ext": str(stream.get("container") or stream.get("type") or "mp4"),
            }
        )
    if not candidates:
        return None
    return max(candidates, key=lambda c: (c.get("height") or 0, c.get("size_bytes") or 0))


def _youtube_api_video_quality_options(url: str) -> dict | None:
    video_id = _youtube_video_id(url)
    if not video_id:
        return None
    info = _youtube_api_get(f"/api/v1/videos/{quote(video_id)}")
    if not info:
        return None
    stream = _pick_api_progressive_stream(info)
    if not stream:
        return None
    size = stream.get("size_bytes")
    label = f"{stream.get('label', 'Auto')} API stream"
    return {
        "url": url,
        "platform": "YouTube",
        "title": str(info.get("title") or "YouTube video"),
        "warning": "Using YouTube API fallback stream (hosted-mode).",
        "qualities": [
            {
                "label": label,
                "format_id": None,
                "selector": f"{YOUTUBE_API_URL_SELECTOR_PREFIX}{stream['url']}",
                "size_bytes": size,
                "size_text": format_size(size),
            }
        ],
    }


def _youtube_api_playlist_quality_options(url: str) -> dict | None:
    playlist_id = _youtube_playlist_id(url)
    if not playlist_id:
        return None
    info = _youtube_api_get(f"/api/v1/playlists/{quote(playlist_id)}")
    if not info:
        return None
    videos = info.get("videos") if isinstance(info.get("videos"), list) else []
    entry_count = int(info.get("videoCount") or len(videos) or 0)
    return {
        "url": url,
        "platform": "YouTube",
        "title": str(info.get("title") or "YouTube playlist"),
        "warning": "Using YouTube API fallback for playlist download.",
        "entry_count": entry_count,
        "qualities": [
            {
                "label": "Best Available (YouTube API fallback)",
                "format_id": None,
                "selector": YOUTUBE_API_PLAYLIST_SELECTOR,
                "size_bytes": None,
                "size_text": "Unknown",
                "total_size_text": "Unknown",
            }
        ],
    }


def _youtube_env_overrides() -> dict:
    yt_args: dict[str, list[str]] = {}
    visitor_data = (os.getenv("PULSEDROP_YT_VISITOR_DATA") or "").strip()
    po_token = (os.getenv("PULSEDROP_YT_PO_TOKEN") or "").strip()
    if visitor_data:
        yt_args["visitor_data"] = [visitor_data]
    if po_token:
        token = po_token if "+" in po_token else f"web.gvs+{po_token}"
        yt_args["po_token"] = [token]
    return yt_args


def _youtube_extractor_args(cookie_enabled: bool = False) -> dict:
    # Broad client list so yt-dlp picks the first working one per request.
    if cookie_enabled:
        clients = ["web", "ios", "mweb", "tv_embedded", "web_embedded", "android"]
    else:
        clients = ["ios", "android", "web", "mweb", "tv_embedded", "web_embedded"]
    yt_args: dict[str, list[str]] = {"player_client": clients}
    yt_args.update(_youtube_env_overrides())
    return {"youtube": yt_args}


def _youtube_extractor_profiles(cookie_enabled: bool = False) -> list[dict]:
    """Ordered list of extractor profiles tried in sequence; widest net first."""
    base_ov = _youtube_env_overrides()
    def _p(*clients: str) -> dict:
        yt: dict = {"player_client": list(clients)}
        yt.update(base_ov)
        return {"youtube": yt}

    if cookie_enabled:
        return [
            _p("web", "ios", "mweb", "tv_embedded", "web_embedded", "android"),
            _p("web", "ios", "mweb"),
            _p("ios"),
            _p("web"),
            _p("mweb"),
            _p("tv_embedded"),
            _p("web_embedded"),
            _p("android"),
        ]
    return [
        _p("ios", "android", "web", "mweb", "tv_embedded", "web_embedded"),
        _p("ios", "android"),
        _p("ios"),
        _p("android"),
        _p("web"),
        _p("mweb"),
        _p("tv_embedded"),
        _p("web_embedded"),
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
        "http error 429",
        "signature extraction failed",
        "nsig extraction failed",
        "precondition check failed",
        "remote end closed connection",
        "timed out",
        "timeout",
        "forcibly closed",
        "handshake",
        "player response",
        "could not find js",
        "sign in to confirm",
        "confirm you're not a bot",
        "age-restricted",
        "join this channel",
        "members-only",
    )
    return any(token in lowered for token in tokens)


def _is_generic_recoverable_error(exc: Exception) -> bool:
    """Errors that should trigger a generic-extractor fallback for non-YouTube sites."""
    lowered = str(exc).lower()
    tokens = (
        "unsupported url",
        "no suitable extractor",
        "no video formats found",
        "unable to extract",
        "no formats found",
        "http error 403",
        "http error 429",
        "timed out",
        "timeout",
    )
    return any(token in lowered for token in tokens)


def _resolve_short_url(url: str) -> str:
    """Follow redirects for short URLs (vt.tiktok.com, t.co, etc.) before extraction."""
    assert_public_url(url)
    host = (urlparse(url).netloc or "").lower().lstrip("www.")
    needs_resolve = any(h in host for h in ("vt.tiktok.com", "t.co", "bit.ly", "tinyurl.com", "ow.ly", "rb.gy"))
    if not needs_resolve:
        return url
    try:
        req = Request(
            url,
            headers={"User-Agent": _UA_MOBILE, "Accept": "*/*"},
            method="HEAD",
        )
        req.set_unredirected_header("User-Agent", _UA_MOBILE)
        with build_opener(_SsrfSafeRedirectHandler()).open(req, timeout=8) as resp:
            final = resp.url
            if final and final.startswith("http"):
                assert_public_url(final)
                LOGGER.info("short_url_resolved %s -> %s", url, final)
                return final
    except Exception as exc:
        LOGGER.debug("short_url_resolve_failed url=%s error=%s", url, str(exc))
    return url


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
    pname = platform_name(normalized)
    is_youtube = pname == "YouTube"
    cookie_enabled = bool(base_options.get("cookiefile"))
    profiles = _youtube_extractor_profiles(cookie_enabled=cookie_enabled) if is_youtube else [None]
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
            if not is_youtube:
                break
            raise

    if best_info is not None:
        return best_info

    # --- Generic extractor fallback (non-YouTube / unknown sites) ---
    # Tries yt-dlp's HTML page scraper: finds embedded video, og:video, m3u8 links, etc.
    if not is_youtube and last_exc is not None and not download:
        try:
            generic_opts = dict(base_options)
            generic_opts["default_search"] = "auto"
            generic_opts["no_check_formats"] = True
            generic_opts["extractor_args"] = {}
            # Try with mobile UA for sites that hide video on desktop
            mobile_headers = _make_probe_headers(mobile=True)
            generic_opts["http_headers"] = mobile_headers
            with YoutubeDL(generic_opts) as ydl:
                LOGGER.info("generic_extractor_fallback url=%s", normalized)
                info = ydl.extract_info(normalized, download=False)
                if info and (_info_format_count(info) > 0 or info.get("url")):
                    return info
        except Exception as gen_exc:
            LOGGER.info("generic_extractor_fallback_failed url=%s error=%s", normalized, str(gen_exc))

    # --- Alternate mobile probe for non-YouTube known platforms ---
    if not is_youtube and last_exc is not None and not download:
        try:
            mobile_opts = dict(base_options)
            mobile_opts["http_headers"] = _make_probe_headers(mobile=True)
            with YoutubeDL(mobile_opts) as ydl:
                LOGGER.info("mobile_probe_fallback url=%s", normalized)
                return ydl.extract_info(normalized, download=False)
        except Exception as mob_exc:
            LOGGER.info("mobile_probe_fallback_failed url=%s error=%s", normalized, str(mob_exc))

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

    browser_headers = _make_probe_headers()
    playlist_items = f"1-{_playlist_limit()}" 
    fmt = str(selector or DEFAULT_VIDEO_FORMAT)
    insecure = (os.getenv("PULSEDROP_INSECURE_SSL") or "").strip().lower() in {"1", "true", "yes", "on"}
    options = {
        "format": fmt,
        "outtmpl": output_template,
        "noplaylist": not playlist_mode,
        "playlist_items": playlist_items if playlist_mode else "1",
        "concurrent_fragment_downloads": _env_int("PULSEDROP_CONCURRENT_FRAGMENTS", 4, minimum=1, maximum=16),
        "retries": _env_int("PULSEDROP_RETRIES", 8, minimum=0, maximum=40),
        "fragment_retries": _env_int("PULSEDROP_FRAGMENT_RETRIES", 8, minimum=0, maximum=40),
        "extractor_retries": _env_int("PULSEDROP_EXTRACTOR_RETRIES", 4, minimum=0, maximum=20),
        "max_filesize": _max_file_size_bytes(),
        "socket_timeout": 60,
        "source_address": "0.0.0.0",
        "http_headers": browser_headers,
        "sleep_interval_requests": 0,
        "http_chunk_size": 20 * 1024 * 1024,
        "continuedl": True,
        "overwrites": False,
        "quiet": False,
        "skip_unavailable_fragments": True,
        "extractor_args": _youtube_extractor_args(cookie_enabled=bool(cookies_file)),
        "geo_bypass": True,
        "skip_unavailable_entries": True,
        "ignore_no_formats_error": True,
        "no_check_formats": True,
        # Auto-bypass age-gates and consent pop-ups where yt-dlp supports it
        "age_limit": 99,
    }
    if insecure:
        options["nocheckcertificate"] = True
    if progress_hook:
        options["progress_hooks"] = [progress_hook]

    if cookies_file:
        options["cookiefile"] = cookies_file
    if proxy_url:
        options["proxy"] = proxy_url
    if ffmpeg_location:
        options["ffmpeg_location"] = ffmpeg_location
        # MKV muxes VP9/Opus + video reliably; MP4 remux often drops non-AAC audio → silent video.
        options["merge_output_format"] = "mkv"

    # aria2c: use for single-stream downloads; skip for DASH merges (yt-dlp does those itself).
    if _aria2c_path() and "+" not in fmt:
        options["external_downloader"] = "aria2c"
        options["external_downloader_args"] = [
            "-x4",
            "-s4",
            "-k4M",
            "--file-allocation=none",
            "--summary-interval=0",
            "--max-connection-per-server=4",
            "--min-split-size=8M",
        ]

    return options


def _try_gallery_dl(
    url: str,
    output_dir: Path,
    cookies_file: str | None,
    proxy_url: str | None,
    progress_cb: "Callable[[str], None] | None" = None,
) -> list[Path]:
    """
    Attempt to download via gallery-dl as a fallback.
    Returns list of downloaded media files, empty list if unavailable or failed.
    """
    exe = _gallery_dl_exe()
    if not exe:
        return []
    cmd = [
        exe,
        "--no-mtime",
        "--filename", "{filename}.{extension}",
        "--destination", str(output_dir),
        "--retries", "5",
        "--timeout", "30",
    ]
    if cookies_file:
        cmd += ["--cookies", cookies_file]
    if proxy_url:
        cmd += ["--proxy", proxy_url]
    cmd += [url]
    try:
        if progress_cb:
            progress_cb("Trying gallery-dl fallback...")
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=300,
        )
        LOGGER.info("gallery_dl exit=%s stderr=%s", proc.returncode, (proc.stderr or "")[-300:])
        files = [
            p for p in output_dir.rglob("*")
            if p.is_file() and p.suffix.lower() in {
                ".mp4", ".webm", ".mkv", ".mov", ".m4v", ".gif",
                ".m4a", ".mp3", ".opus",
            }
        ]
        return files
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        LOGGER.warning("gallery_dl_failed url=%s error=%s", url, str(exc))
        return []


def _try_streamlink(
    url: str,
    output_dir: Path,
    cookies_file: str | None,
    proxy_url: str | None,
    progress_cb: "Callable[[str], None] | None" = None,
) -> Path | None:
    """
    Attempt to download a live stream via streamlink.
    Returns the output file path, or None if unavailable or failed.
    """
    exe = _streamlink_exe()
    if not exe:
        return None
    out_path = output_dir / "stream_best.mp4"
    cmd = [
        exe,
        "--output", str(out_path),
        "--retry-max", "5",
        "--retry-streams", "3",
        "--hls-segment-attempts", "5",
        "--stream-segment-attempts", "5",
        "--url", url,
        "best",
    ]
    if proxy_url:
        cmd += ["--https-proxy", proxy_url]
    try:
        if progress_cb:
            progress_cb("Trying streamlink fallback (live stream)...")
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        LOGGER.info("streamlink exit=%s stderr=%s", proc.returncode, (proc.stderr or "")[-300:])
        if out_path.is_file() and out_path.stat().st_size > 0:
            return out_path
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        LOGGER.warning("streamlink_failed url=%s error=%s", url, str(exc))
    return None


def _try_ffmpeg_direct_download(
    url: str,
    output_dir: Path,
    proxy_url: str | None,
    progress_cb: "Callable[[str], None] | None" = None,
) -> Path | None:
    """
    Last-resort download using ffmpeg directly.
    Handles HLS (.m3u8), DASH (.mpd), RTMP, raw .mp4/.ts/.webm links,
    and any other URL that ffmpeg's libavformat can open — even when
    yt-dlp and streamlink both fail to extract the video.
    """
    ffmpeg_exe = resolve_ffmpeg_location()
    if not ffmpeg_exe:
        return None

    if progress_cb:
        progress_cb("Trying direct stream fetch via ffmpeg (HLS/DASH/raw)...")

    out_path = output_dir / "ffmpeg_direct.mp4"
    cmd = [ffmpeg_exe, "-y"]

    if proxy_url:
        cmd += ["-http_proxy", proxy_url]

    cmd += [
        # Reconnect on drop — essential for HLS/DASH
        "-reconnect", "1",
        "-reconnect_streamed", "1",
        "-reconnect_on_network_error", "1",
        "-reconnect_delay_max", "10",
        # Spoof a mobile browser so servers don't block ffmpeg's default UA
        "-user_agent", _UA_MOBILE,
        "-headers", f"Accept: */*\r\nOrigin: {url.split('/')[0]}//{url.split('/')[2] if '//' in url else ''}\r\nReferer: {url}\r\n",
        "-i", url,
        # Copy streams when possible; fall back to re-encode
        "-c:v", "copy",
        "-c:a", "aac",
        "-b:a", "192k",
        # Ensure the MP4 moov atom is at the front for streaming playback
        "-movflags", "+faststart",
        str(out_path),
    ]
    try:
        LOGGER.info("ffmpeg_direct_download_start url=%s", url)
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=3600)
        if proc.returncode == 0 and out_path.is_file() and out_path.stat().st_size > 1024:
            LOGGER.info("ffmpeg_direct_download_success url=%s size=%d", url, out_path.stat().st_size)
            return out_path
        # If copy codec fails (codec mismatch), retry with re-encode
        if out_path.exists():
            out_path.unlink(missing_ok=True)
        LOGGER.warning(
            "ffmpeg_direct_copy_failed code=%s stderr=%s — retrying with re-encode",
            proc.returncode,
            (proc.stderr or "")[-600:],
        )
        out_reencode = output_dir / "ffmpeg_direct_reencode.mp4"
        cmd_reencode = [ffmpeg_exe, "-y"]
        if proxy_url:
            cmd_reencode += ["-http_proxy", proxy_url]
        cmd_reencode += [
            "-reconnect", "1",
            "-reconnect_streamed", "1",
            "-reconnect_on_network_error", "1",
            "-reconnect_delay_max", "10",
            "-user_agent", _UA_MOBILE,
            "-headers", f"Accept: */*\r\nReferer: {url}\r\n",
            "-i", url,
            "-c:v", "libx264",
            "-preset", "fast",
            "-crf", "23",
            "-c:a", "aac",
            "-b:a", "192k",
            "-movflags", "+faststart",
            str(out_reencode),
        ]
        proc2 = subprocess.run(cmd_reencode, capture_output=True, text=True, timeout=3600)
        if proc2.returncode == 0 and out_reencode.is_file() and out_reencode.stat().st_size > 1024:
            LOGGER.info("ffmpeg_direct_reencode_success url=%s size=%d", url, out_reencode.stat().st_size)
            return out_reencode
        LOGGER.warning("ffmpeg_direct_reencode_failed code=%s stderr=%s", proc2.returncode, (proc2.stderr or "")[-600:])
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        LOGGER.warning("ffmpeg_direct_exception url=%s error=%s", url, str(exc))
    return None


def _cleanup_path(path: Path) -> None:
    try:
        if path.is_dir():
            shutil.rmtree(path, ignore_errors=True)
        elif path.exists():
            path.unlink(missing_ok=True)
    except Exception:
        pass


def _post_download_files(base_dir: Path) -> list[Path]:
    valid_ext = {
        # Common video containers
        ".mp4", ".mkv", ".webm", ".mov", ".m4v", ".flv", ".avi",
        ".ts", ".mts", ".m2ts",  # MPEG transport streams (HLS segments merged)
        ".3gp", ".3g2",          # Mobile video
        ".wmv", ".asf",          # Windows Media
        ".ogg", ".ogv",          # Ogg video
        # Audio (for audio-only downloads)
        ".m4a", ".mp3", ".opus", ".aac", ".wav", ".ogg", ".flac",
    }
    skip_suffixes = {".part", ".ytdl", ".json", ".description", ".annotations", ".thumbnail"}
    files: list[Path] = []
    for path in base_dir.rglob("*"):
        if not path.is_file():
            continue
        suf = path.suffix.lower()
        if suf in skip_suffixes:
            continue
        if suf in valid_ext:
            files.append(path)
    files.sort(key=lambda p: p.stat().st_mtime)
    return files


_VIDEO_ARTIFACT_EXT = frozenset({
    ".mp4", ".mkv", ".webm", ".mov", ".m4v", ".flv", ".avi",
    ".ts", ".mts", ".m2ts", ".3gp", ".3g2", ".wmv", ".asf", ".ogv",
})
_AUDIO_ARTIFACT_EXT = frozenset({".m4a", ".mp3", ".opus", ".ogg", ".aac", ".wav", ".flac"})


def _path_if_file(value: str | os.PathLike[str] | None) -> Path | None:
    if value is None:
        return None
    try:
        p = Path(value)
        if p.is_file():
            return p
    except (OSError, TypeError, ValueError):
        pass
    return None


def _primary_path_from_info(info: dict | None) -> Path | None:
    if not isinstance(info, dict):
        return None
    for key in ("filepath", "_filename", "filename"):
        cand = _path_if_file(info.get(key))
        if cand:
            return cand
    for item in info.get("requested_downloads") or ():
        if isinstance(item, dict):
            for key in ("filepath", "filename"):
                cand = _path_if_file(item.get(key))
                if cand:
                    return cand
    return None


def _pick_largest(paths: list[Path]) -> Path | None:
    if not paths:
        return None
    return max(paths, key=lambda p: p.stat().st_size)


def _merge_split_streams_if_needed(base_dir: Path, files: list[Path]) -> list[Path]:
    """If yt-dlp leaves separate video/audio files, attempt a lossless ffmpeg mux."""
    if not files:
        return files

    video_candidates = [p for p in files if p.suffix.lower() in _VIDEO_ARTIFACT_EXT]
    audio_candidates = [p for p in files if p.suffix.lower() in _AUDIO_ARTIFACT_EXT]
    if not video_candidates or not audio_candidates:
        return files

    ffmpeg_exe = resolve_ffmpeg_location()
    if not ffmpeg_exe:
        raise RuntimeError(
            "Server ffmpeg is unavailable. Render must have a working ffmpeg binary to merge video+audio."
        )

    # No need to mux if at least one produced video already has an audio stream.
    if any(_file_has_audio_stream(str(v)) is True for v in video_candidates):
        return files

    video_input = _pick_largest(video_candidates)
    audio_input = _pick_largest(audio_candidates)
    if not video_input or not audio_input:
        return files

    # Prefer MP4 output: keep video stream as-is and encode audio to AAC for broad compatibility.
    merged_mp4_name = f"{video_input.stem}.merged.mp4"
    merged_mp4_path = base_dir / sanitize_name(merged_mp4_name)
    try:
        mp4_cmd = [
            ffmpeg_exe,
            "-y",
            "-i",
            str(video_input),
            "-i",
            str(audio_input),
            "-map",
            "0:v:0",
            "-map",
            "1:a:0",
            "-c:v",
            "copy",
            "-c:a",
            "aac",
            "-b:a",
            "192k",
            "-shortest",
            "-movflags",
            "+faststart",
            str(merged_mp4_path),
        ]
        proc = subprocess.run(mp4_cmd, capture_output=True, text=True, timeout=240)
        if proc.returncode == 0 and merged_mp4_path.is_file() and merged_mp4_path.stat().st_size > 0:
            LOGGER.info(
                "manual_mux_mp4_success merged=%s video=%s audio=%s",
                merged_mp4_path.name,
                video_input.name,
                audio_input.name,
            )
            return _post_download_files(base_dir)
        LOGGER.warning(
            "manual_mux_mp4_failed code=%s stderr=%s",
            proc.returncode,
            (proc.stderr or "")[-400:],
        )
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        LOGGER.warning("manual_mux_mp4_exception error=%s", str(exc))

    # Fallback: produce MKV with stream copy if MP4 encode path fails.
    merged_mkv_name = f"{video_input.stem}.merged.mkv"
    merged_mkv_path = base_dir / sanitize_name(merged_mkv_name)
    try:
        mkv_cmd = [
            ffmpeg_exe,
            "-y",
            "-i",
            str(video_input),
            "-i",
            str(audio_input),
            "-map",
            "0:v:0",
            "-map",
            "1:a:0",
            "-c",
            "copy",
            "-shortest",
            str(merged_mkv_path),
        ]
        proc = subprocess.run(mkv_cmd, capture_output=True, text=True, timeout=180)
        if proc.returncode == 0 and merged_mkv_path.is_file() and merged_mkv_path.stat().st_size > 0:
            LOGGER.info(
                "manual_mux_mkv_success merged=%s video=%s audio=%s",
                merged_mkv_path.name,
                video_input.name,
                audio_input.name,
            )
            return _post_download_files(base_dir)
        LOGGER.warning(
            "manual_mux_mkv_failed code=%s stderr=%s",
            proc.returncode,
            (proc.stderr or "")[-400:],
        )
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        LOGGER.warning("manual_mux_mkv_exception error=%s", str(exc))
    raise RuntimeError(
        "Server failed to merge video+audio streams. Verify ffmpeg installation on Render and redeploy."
    )


def _prefer_mp4_output(file_path: Path, base_dir: Path) -> Path:
    """Convert final file to MP4 when possible while preserving audio."""
    if file_path.suffix.lower() == ".mp4":
        return file_path
    ffmpeg_exe = resolve_ffmpeg_location()
    if not ffmpeg_exe:
        return file_path
    if _file_has_audio_stream(str(file_path)) is False:
        return file_path

    out_name = f"{file_path.stem}.mp4"
    out_path = base_dir / sanitize_name(out_name)
    try:
        cmd = [
            ffmpeg_exe,
            "-y",
            "-i",
            str(file_path),
            "-map",
            "0:v:0?",
            "-map",
            "0:a:0?",
            "-c:v",
            "copy",
            "-c:a",
            "aac",
            "-b:a",
            "192k",
            "-movflags",
            "+faststart",
            str(out_path),
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        if proc.returncode == 0 and out_path.is_file() and out_path.stat().st_size > 0:
            if _file_has_audio_stream(str(out_path)) is True:
                LOGGER.info("final_mp4_conversion_success src=%s out=%s", file_path.name, out_path.name)
                return out_path
            LOGGER.warning("final_mp4_conversion_no_audio out=%s", out_path.name)
        else:
            LOGGER.warning("final_mp4_conversion_failed code=%s stderr=%s", proc.returncode, (proc.stderr or "")[-400:])
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        LOGGER.warning("final_mp4_conversion_exception error=%s", str(exc))
    return file_path


def _resolve_output_video_file(info: dict | None, files: list[Path]) -> Path:
    """Prefer yt-dlp's merged filepath; pick a video container that actually contains audio when possible."""
    if not files:
        raise RuntimeError("No downloadable output file was produced.")
    video_candidates = [p for p in files if p.suffix.lower() in _VIDEO_ARTIFACT_EXT]
    audio_only = [p for p in files if p.suffix.lower() in _AUDIO_ARTIFACT_EXT]

    primary = _primary_path_from_info(info)
    if primary and primary.is_file():
        suf = primary.suffix.lower()
        if suf in _VIDEO_ARTIFACT_EXT:
            ha = _file_has_audio_stream(str(primary))
            if ha is True:
                return primary
            if ha is False and video_candidates:
                alt = _best_video_with_audio_preference([p for p in video_candidates if p.resolve() != primary.resolve()])
                if alt:
                    LOGGER.warning(
                        "primary_video_no_audio picked_alternate primary=%s alternate=%s",
                        primary.name,
                        alt.name,
                    )
                    return alt
            if ha is None:
                return primary
        if suf in _AUDIO_ARTIFACT_EXT and video_candidates:
            chosen = _best_video_with_audio_preference(video_candidates) or _pick_largest(video_candidates)
            if chosen:
                return chosen

    chosen = _best_video_with_audio_preference(video_candidates) or _pick_largest(video_candidates)
    if chosen:
        if _file_has_audio_stream(str(chosen)) is False:
            LOGGER.warning("delivered_video_may_lack_audio file=%s", chosen.name)
        return chosen

    chosen = _pick_largest(audio_only)
    if chosen:
        return chosen
    return files[-1]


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


_ANSI_ESC_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]|\x1b\[[0-9;]*m|\x1b\[m")


def _strip_ansi(text: str) -> str:
    """Remove ANSI terminal escape sequences from error strings before showing to users."""
    return _ANSI_ESC_RE.sub("", text).strip()


def _clean_error_msg(exc: Exception) -> str:
    """Return a clean, ANSI-free single-line string from any exception."""
    raw = str(exc) or "Unknown error"
    cleaned = _strip_ansi(raw)
    # Collapse whitespace left by removed codes
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    return cleaned or "Unknown error"


def _friendly_extract_error(exc: Exception) -> str:
    msg = _clean_error_msg(exc)
    lowered = msg.lower()
    if "certificate_verify_failed" in lowered or "certificateverifyerror" in lowered:
        return (
            "TLS certificate verification failed. "
            "Fix: update CA certs on the server, or set PULSEDROP_INSECURE_SSL=1 as a temporary workaround."
        )
    if "no video formats found" in lowered or "no formats found" in lowered or "no suitable formats" in lowered:
        return (
            "No video formats were found for this link. "
            "The app retried with multiple client profiles — if the problem persists, add fresh cookies.txt."
        )
    if "failed to extract any player response" in lowered or "could not find js" in lowered:
        return (
            "Could not extract the video player response (YouTube may have changed their page). "
            "Run: pip install -U yt-dlp to update, then retry."
        )
    if ("sign in to confirm" in lowered and "bot" in lowered) or "confirm you're not a bot" in lowered:
        return (
            "Anti-bot check blocked this request. "
            "Set PULSEDROP_COOKIES_TXT (or _B64) with fresh YouTube cookies, "
            "and optionally set PULSEDROP_YT_PO_TOKEN + PULSEDROP_YT_VISITOR_DATA."
        )
    if "http error 429" in lowered or "too many requests" in lowered:
        return "Rate-limited by the server (HTTP 429). Wait a few minutes, or configure PULSEDROP_PROXY to rotate IP."
    if "http error 403" in lowered or "403 forbidden" in lowered:
        return "Access denied (HTTP 403). The site may require authentication cookies or a different IP/proxy."
    if "age-restricted" in lowered or "age_restricted" in lowered or "adult content" in lowered:
        return "This video is age-restricted. Add authenticated cookies.txt with a signed-in account to download."
    if "members-only" in lowered or "join this channel" in lowered:
        return "This video is for channel members only. Add cookies.txt from a subscribed account."
    if "private" in lowered or ("login" in lowered and "required" in lowered):
        return "This video is private or requires sign-in. Add cookies.txt from your browser and try again."
    if "geo" in lowered and ("block" in lowered or "restrict" in lowered or "not available" in lowered):
        return "This video is not available in this server's region. Configure PULSEDROP_PROXY to a different country."
    if any(token in lowered for token in ("timed out", "timeout", "10054", "forcibly closed", "handshake", "connection reset")):
        return "Network error while fetching this link. Check server connectivity, or retry in a moment."
    if "unsupported url" in lowered or "no suitable extractor" in lowered:
        return "This URL type was not recognized by any extractor. Try the Direct Link tab for generic HTTP video/m3u8 links."
    if "sign in" in lowered or "login" in lowered:
        return "This video requires sign-in. Add cookies.txt from your browser and try again."
    # TikTok-specific: "status code 0" means TikTok returned an empty/blocked response
    if "status code 0" in lowered or ("tiktok" in lowered and "not available" in lowered):
        return (
            "TikTok blocked this request (status 0 — empty response). "
            "This usually means the server IP is geo-blocked by TikTok, or the video was deleted/made private. "
            "Try again in a moment, or set PULSEDROP_PROXY to a residential proxy."
        )
    if "video not available" in lowered or "content not available" in lowered:
        return "This video is not available (deleted, private, or region-restricted). Check the URL and try again."
    if "this video is no longer available" in lowered:
        return "This video has been removed or is no longer available on this platform."
    return msg


def _friendly_job_error(exc: Exception) -> str:
    if isinstance(exc, (ValueError, APIError)):
        return str(exc) or "Invalid request"
    if isinstance(exc, (DownloadError, ExtractorError)):
        return _friendly_extract_error(exc)
    msg = str(exc) or "Download failed"
    lowered = msg.lower()
    if "ffmpeg" in lowered and ("not found" in lowered or "no such file" in lowered):
        return "FFmpeg is required to merge video+audio. Install ffmpeg on the host or ensure it is available on PATH."
    return _friendly_extract_error(exc)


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
            f"bestvideo*[height<={h}]+bestaudio/"
            f"best[vcodec!=none][acodec!=none][height<={h}]/"
            f"bestvideo*+bestaudio/"
            f"best[vcodec!=none]+bestaudio/"
        )
    return DEFAULT_VIDEO_FORMAT


def _selector_chain(primary_selector: str | None, label: str | None = None) -> list[str]:
    chain: list[str] = []
    for candidate in [
        (primary_selector or "").strip(),
        _fallback_selector_from_label(label),
        DEFAULT_VIDEO_FORMAT,
        "bestvideo+bestaudio/best[vcodec!=none]+bestaudio/bestvideo*+bestaudio",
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
    pname = platform_name(normalized)
    is_youtube = pname == "YouTube"
    profiles = _youtube_extractor_profiles(cookie_enabled=bool(cookies_file)) if is_youtube else [None]
    last_exc: Exception | None = None
    retry_total = 0
    for idx, selector in enumerate(selectors):
        ensure_job_not_cancelled(job_id)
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
            ensure_job_not_cancelled(job_id)
            try:
                options = dict(base_options)
                if profile is not None:
                    options["extractor_args"] = profile
                with YoutubeDL(options) as ydl:
                    return ydl.extract_info(normalized, download=True)
            except Exception as exc:
                selector_exc = exc
                last_exc = exc
                retry_total += 1
                recoverable = _is_format_unavailable_error(exc) or (is_youtube and _is_youtube_recoverable_error(exc))
                if recoverable and profile_idx < len(profiles) - 1:
                    update_job(
                        job_id,
                        status="retrying",
                        detail=f"Trying client profile {profile_idx + 2}/{len(profiles)}...",
                        speed_text="0 B/s",
                        eta_text="--",
                        retry_count=retry_total,
                    )
                    continue
                break

        if selector_exc is not None:
            recoverable_selector = _is_format_unavailable_error(selector_exc) or (
                is_youtube and _is_youtube_recoverable_error(selector_exc)
            ) or (not is_youtube and _is_generic_recoverable_error(selector_exc))
            if recoverable_selector and idx < len(selectors) - 1:
                update_job(
                    job_id,
                    status="retrying",
                    detail=retry_detail,
                    speed_text="0 B/s",
                    eta_text="--",
                    retry_count=retry_total,
                )
                continue
            raise selector_exc

    # --- Mobile UA retry for non-YouTube blocked requests ---
    if not is_youtube and last_exc is not None and _is_generic_recoverable_error(last_exc):
        ensure_job_not_cancelled(job_id)
        try:
            mobile_opts = build_options(
                output_template,
                cookies_file,
                proxy_url,
                playlist_mode=playlist_mode,
                selector=selectors[0],
                progress_hook=progress_hook,
            )
            mobile_opts["http_headers"] = _make_probe_headers(mobile=True)
            update_job(
                job_id,
                status="retrying",
                detail="Retrying with mobile browser profile...",
                speed_text="0 B/s",
                eta_text="--",
                retry_count=retry_total + 1,
            )
            with YoutubeDL(mobile_opts) as ydl:
                LOGGER.info("mobile_download_fallback job_id=%s url=%s", job_id, normalized)
                return ydl.extract_info(normalized, download=True)
        except Exception as mob_exc:
            LOGGER.warning("mobile_download_fallback_failed job_id=%s error=%s", job_id, str(mob_exc))
            last_exc = mob_exc

    # Final nuclear fallback for YouTube: bypass format validation when all selectors fail
    if is_youtube and last_exc and _is_format_unavailable_error(last_exc):
        ensure_job_not_cancelled(job_id)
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
                selector=DEFAULT_VIDEO_FORMAT,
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


def _make_base_probe_opts(
    platform: str | None,
    cookies_file: str | None,
    proxy_url: str | None,
) -> dict:
    """Shared probe options used for all quality-listing calls."""
    insecure = (os.getenv("PULSEDROP_INSECURE_SSL") or "").strip().lower() in {"1", "true", "yes", "on"}
    cookie_enabled = bool(cookies_file)
    headers = _make_probe_headers()

    opts: dict = {
        "quiet": True,
        "noplaylist": True,
        "retries": 6,
        "extractor_retries": 4,
        "socket_timeout": 20,
        "source_address": "0.0.0.0",
        "http_headers": headers,
        "sleep_interval_requests": 0,
        "allow_unplayable_formats": True,
        "skip_unavailable_fragments": True,
        "geo_bypass": True,
        "no_check_formats": True,
        "extractor_args": _youtube_extractor_args(cookie_enabled=cookie_enabled),
    }
    if insecure:
        opts["nocheckcertificate"] = True
    if cookies_file:
        opts["cookiefile"] = cookies_file
    if proxy_url:
        opts["proxy"] = proxy_url

    # Platform-specific tweaks
    if platform == "Twitter":
        opts["http_headers"] = dict(headers, **{"Referer": "https://twitter.com/"})
    elif platform == "Reddit":
        opts["http_headers"] = dict(headers, **{"Referer": "https://www.reddit.com/"})
    elif platform == "Facebook":
        opts["http_headers"] = dict(headers, **{"Referer": "https://www.facebook.com/"})
    elif platform == "TikTok":
        mobile_h = _make_probe_headers(mobile=True)
        opts["http_headers"] = mobile_h
        # TikTok needs specific extractor args to bypass region/device checks
        opts["extractor_args"] = {
            "tiktok": {
                "api_hostname": ["api22-normal-c-useast2a.tiktokv.com"],
                "app_version": ["35.1.3"],
            }
        }
    elif platform == "Instagram":
        opts["http_headers"] = dict(headers, **{"Referer": "https://www.instagram.com/"})
    elif platform == "Bilibili":
        opts["http_headers"] = dict(headers, **{
            "Referer": "https://www.bilibili.com/",
            "Origin": "https://www.bilibili.com",
        })

    return opts


def extract_quality_options(url: str, cookies_file: str | None = None, proxy_url: str | None = None) -> dict:
    # Resolve short-links (vt.tiktok.com, t.co …) before platform detection
    url = _resolve_short_url(url)
    normalized, platform = ensure_valid_url(url)
    if platform == "YouTube":
        normalized = _normalize_youtube_single_url(normalized)
    cookies_file = _resolve_cookie_file(cookies_file)
    info_opts = _make_base_probe_opts(platform, cookies_file, proxy_url)

    try:
        info = _extract_info_with_profiles(normalized, info_opts, download=False)
    except Exception as format_exc:
        if platform == "YouTube":
            api_fallback = _youtube_api_video_quality_options(normalized)
            if api_fallback:
                api_fallback["warning"] = f"{_friendly_extract_error(format_exc)} | {api_fallback.get('warning', '')}".strip(" |")
                return api_fallback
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
                    "selector": DEFAULT_VIDEO_FORMAT,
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
                "selector": DEFAULT_VIDEO_FORMAT,
            }
        ]

    return {"url": normalized, "platform": platform, "title": title, "qualities": qualities}


# Sentinel selector value that tells run_direct_job to skip yt-dlp and use ffmpeg directly.
_FFPROBE_DIRECT_SELECTOR = "__ffprobe_direct__"


def _ffprobe_url_streams(
    url: str,
    proxy_url: str | None = None,
    timeout: int = 20,
) -> dict | None:
    """
    Probe a URL with ffprobe to detect media streams before attempting download.
    Works for: HLS (.m3u8), DASH (.mpd), raw MP4/TS/WebM, RTMP, HTTP progressive.
    Returns parsed JSON with 'streams' and 'format' keys, or None if not a media URL.
    """
    probe = _ffprobe_exe()
    if not probe:
        return None
    cmd = [
        probe,
        "-v", "quiet",
        "-print_format", "json",
        "-show_streams",
        "-show_format",
        "-user_agent", _UA_MOBILE,
        "-headers", "Accept: */*\r\n",
    ]
    if proxy_url:
        cmd += ["-http_proxy", proxy_url]
    cmd.append(url)
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if r.returncode == 0 and r.stdout.strip():
            data = json.loads(r.stdout)
            streams = data.get("streams") or []
            has_video = any(s.get("codec_type") == "video" for s in streams)
            has_audio = any(s.get("codec_type") == "audio" for s in streams)
            if has_video or has_audio:
                LOGGER.info("ffprobe_probe_success url=%s streams=%d", url, len(streams))
                return data
    except (OSError, subprocess.SubprocessError, ValueError, json.JSONDecodeError) as exc:
        LOGGER.debug("ffprobe_url_probe_failed url=%s error=%s", url, str(exc))
    return None


def _ffprobe_streams_to_quality_rows(probe_info: dict) -> list[dict]:
    """
    Convert ffprobe stream/format data into quality-row dicts for the Direct tab UI.
    Each row carries selector=_FFPROBE_DIRECT_SELECTOR so run_direct_job uses ffmpeg.
    """
    streams = probe_info.get("streams") or []
    fmt = probe_info.get("format") or {}

    duration_raw = fmt.get("duration")
    duration = float(duration_raw) if duration_raw else None

    video_streams = [s for s in streams if s.get("codec_type") == "video"]
    audio_streams = [s for s in streams if s.get("codec_type") == "audio"]

    if not video_streams and not audio_streams:
        return []

    def _fps_label(stream: dict) -> str:
        for key in ("r_frame_rate", "avg_frame_rate"):
            raw = stream.get(key, "")
            if raw and "/" in raw:
                try:
                    num, den = raw.split("/")
                    val = round(float(num) / float(den))
                    if val > 0:
                        return f" {val}fps"
                except (ValueError, ZeroDivisionError):
                    pass
        return ""

    def _duration_label(sec: float | None) -> str:
        if not sec:
            return ""
        m, s = divmod(int(sec), 60)
        h, m = divmod(m, 60)
        return f" [{h}:{m:02d}:{s:02d}]" if h else f" [{m}:{s:02d}]"

    def _row_size(bitrate_raw: str | int | None) -> int | None:
        br = int(bitrate_raw) if bitrate_raw else int(fmt.get("bit_rate") or 0)
        return int(br / 8.0 * duration) if br and duration else None

    rows = []
    for vs in video_streams:
        h = vs.get("height") or 0
        w = vs.get("width") or 0
        vcodec = vs.get("codec_name", "")
        has_audio = bool(audio_streams)

        res = f"{h}p" if h else (f"{w}×?" if w else "Video")
        codec_part = f" ({vcodec}{_fps_label(vs)})" if vcodec else ""
        audio_part = " + Audio" if has_audio else " (no audio — audio-only stream will be separate)"
        dur_part = _duration_label(duration)

        size_bytes = _row_size(vs.get("bit_rate"))
        rows.append({
            "label": f"{res}{codec_part}{audio_part}{dur_part}",
            "selector": _FFPROBE_DIRECT_SELECTOR,
            "size_bytes": size_bytes,
            "size_text": format_size(size_bytes),
        })

    # Audio-only fallback when there are no video streams at all
    if not video_streams and audio_streams:
        for astream in audio_streams:
            codec = astream.get("codec_name", "audio")
            size_bytes = _row_size(astream.get("bit_rate"))
            rows.append({
                "label": f"Audio ({codec}){_duration_label(duration)}",
                "selector": _FFPROBE_DIRECT_SELECTOR,
                "size_bytes": size_bytes,
                "size_text": format_size(size_bytes),
            })

    return rows


def extract_direct_quality_options(url: str, cookies_file: str | None = None, proxy_url: str | None = None) -> dict:
    normalized = ensure_http_url(url)
    cookies_file = _resolve_cookie_file(cookies_file)
    detected_platform = platform_name(normalized)

    # ── Step 1: ffprobe direct probe ────────────────────────────────────────
    # Fastest path for raw HLS/DASH/MP4 URLs.  ffprobe opens the stream,
    # reads actual codecs/fps/resolution/duration before any download starts,
    # and the quality rows get the special _FFPROBE_DIRECT_SELECTOR so
    # run_direct_job skips yt-dlp entirely and uses ffmpeg.
    probe_info = _ffprobe_url_streams(normalized, proxy_url=proxy_url, timeout=20)
    if probe_info:
        rows = _ffprobe_streams_to_quality_rows(probe_info)
        if rows:
            fmt = probe_info.get("format") or {}
            fmt_name = (fmt.get("format_long_name") or fmt.get("format_name") or "").split(",")[0].strip()
            title = (fmt.get("tags") or {}).get("title") or "Direct stream"
            note = f"Detected via ffprobe — {fmt_name}" if fmt_name else "Detected via ffprobe"
            return {
                "url": normalized,
                "title": title,
                "warning": note,
                "source": "ffprobe",
                "qualities": rows,
            }

    # ── Step 2: yt-dlp info extraction ──────────────────────────────────────
    info_opts = _make_base_probe_opts(detected_platform, cookies_file, proxy_url)
    ytdlp_warning: str | None = None
    try:
        info = _extract_info_with_profiles(normalized, info_opts, download=False)
    except Exception as exc:
        ytdlp_warning = _friendly_extract_error(exc)
        LOGGER.warning("direct_quality_probe_failed url=%s error=%s", normalized, ytdlp_warning)
        # Even though quality listing failed, the download stages (yt-dlp + ffmpeg fallback)
        # may still succeed — so always return an auto-mode row so the user can try.
        return {
            "url": normalized,
            "title": "Video detected — quality list unavailable",
            "warning": (
                f"{ytdlp_warning} | "
                "Qualities could not be listed — use 'Best available' and the system will "
                "try multiple methods including direct stream conversion."
            ),
            "qualities": [
                {
                    "label": "Best available (auto — will convert if needed)",
                    "selector": DEFAULT_VIDEO_FORMAT,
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
        qualities = [
            {
                "label": "Best available (auto)",
                "selector": DEFAULT_VIDEO_FORMAT,
                "size_bytes": None,
                "size_text": "Unknown",
            }
        ]

    return {"url": normalized, "title": title, "qualities": qualities}


def extract_playlist_quality_options(url: str, cookies_file: str | None = None, proxy_url: str | None = None) -> dict:
    normalized, platform = ensure_valid_url(url)
    cookies_file = _resolve_cookie_file(cookies_file)
    info_opts = _make_base_probe_opts(platform, cookies_file, proxy_url)
    info_opts["noplaylist"] = False
    info_opts["playlist_items"] = f"1-{_playlist_limit()}"
    info_opts["lazy_playlist"] = True

    try:
        info = _extract_info_with_profiles(normalized, info_opts, download=False)
    except Exception as format_exc:
        if platform == "YouTube":
            api_fallback = _youtube_api_playlist_quality_options(normalized)
            if api_fallback:
                api_fallback["warning"] = f"{_friendly_extract_error(format_exc)} | {api_fallback.get('warning', '')}".strip(" |")
                return api_fallback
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
                    "selector": DEFAULT_VIDEO_FORMAT,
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
                    "selector": DEFAULT_VIDEO_FORMAT,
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
                "selector": DEFAULT_VIDEO_FORMAT,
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


def _download_direct_media_url(
    media_url: str,
    output_template: str,
    cookies_file: str | None,
    proxy_url: str | None,
    progress_hook,
) -> dict:
    ffmpeg_location = resolve_ffmpeg_location()
    options = {
        "outtmpl": output_template,
        "noplaylist": True,
        "retries": _env_int("PULSEDROP_RETRIES", 8, minimum=0, maximum=40),
        "max_filesize": _max_file_size_bytes(),
        "socket_timeout": 45,
        "source_address": "0.0.0.0",
        "quiet": False,
        "http_headers": {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/126.0.0.0 Safari/537.36"
            ),
        },
    }
    if progress_hook:
        options["progress_hooks"] = [progress_hook]
    if cookies_file:
        options["cookiefile"] = cookies_file
    if proxy_url:
        options["proxy"] = proxy_url
    if ffmpeg_location:
        options["ffmpeg_location"] = ffmpeg_location
    with YoutubeDL(options) as ydl:
        return ydl.extract_info(media_url, download=True)


def _download_youtube_playlist_via_api(
    job_id: str,
    url: str,
    temp_dir: Path,
    cookies_file: str | None,
    proxy_url: str | None,
) -> dict:
    playlist_id = _youtube_playlist_id(url)
    if not playlist_id:
        raise RuntimeError("Could not read YouTube playlist id from URL.")
    info = _youtube_api_get(f"/api/v1/playlists/{quote(playlist_id)}")
    if not info:
        raise RuntimeError("YouTube API fallback could not load this playlist.")
    videos = info.get("videos") if isinstance(info.get("videos"), list) else []
    if not videos:
        raise RuntimeError("YouTube API fallback returned an empty playlist.")
    max_items = _playlist_limit()
    total = min(len(videos), max_items)
    downloaded = 0
    for idx, item in enumerate(videos[:max_items], start=1):
        ensure_job_not_cancelled(job_id)
        if not isinstance(item, dict):
            continue
        video_id = str(item.get("videoId") or "").strip()
        if not video_id:
            continue
        update_job(
            job_id,
            status="downloading",
            progress_percent=((idx - 1) / max(1, total)) * 98.0,
            speed_text="0 B/s",
            eta_text="--",
            detail=f"API item {idx}/{total}",
        )
        video_info = _youtube_api_get(f"/api/v1/videos/{quote(video_id)}")
        if not video_info:
            continue
        stream = _pick_api_progressive_stream(video_info)
        if not stream:
            continue
        item_template = str(temp_dir / f"{sanitize_name(str(video_info.get('title') or video_id))} [%(id)s].%(ext)s")
        _download_direct_media_url(
            media_url=stream["url"],
            output_template=item_template,
            cookies_file=cookies_file,
            proxy_url=proxy_url,
            progress_hook=None,
        )
        downloaded += 1
    if downloaded == 0:
        raise RuntimeError("YouTube API fallback could not download any playlist entries.")
    return {"title": str(info.get("title") or "playlist_download")}


def run_single_job(
    job_id: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
) -> None:
    temp_dir: Path | None = None
    try:
        ensure_job_not_cancelled(job_id)
        url = _resolve_short_url(url)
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
                if (entry.get("total_bytes") or 0) > _max_file_size_bytes() or (entry.get("downloaded_bytes") or 0) > _max_file_size_bytes():
                    raise RuntimeError(f"Download exceeds the maximum allowed size ({format_size(_max_file_size_bytes())}).")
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
        if selector.startswith(YOUTUBE_API_URL_SELECTOR_PREFIX):
            media_url = selector[len(YOUTUBE_API_URL_SELECTOR_PREFIX) :].strip()
            if not media_url:
                raise RuntimeError("YouTube API fallback returned an empty media URL.")
            info = _download_direct_media_url(
                media_url=media_url,
                output_template=output_template,
                cookies_file=cookies_file,
                proxy_url=proxy_url,
                progress_hook=progress_hook,
            )
        else:
            selectors = _selector_chain(selector, label)
            ytdlp_exc: Exception | None = None
            info: dict | None = None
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
            except Exception as e:
                ytdlp_exc = e

            # --- gallery-dl fallback for social/gallery platforms ---
            if ytdlp_exc is not None and platform in _GALLERY_DL_PREFERRED:
                ensure_job_not_cancelled(job_id)
                LOGGER.info("gallery_dl_fallback_attempt job_id=%s url=%s", job_id, normalized)
                gdl_files = _try_gallery_dl(
                    url=normalized,
                    output_dir=temp_dir,
                    cookies_file=cookies_file,
                    proxy_url=proxy_url,
                    progress_cb=lambda msg: update_job(job_id, detail=msg, status="retrying"),
                )
                if gdl_files:
                    files = gdl_files
                    files = _merge_split_streams_if_needed(temp_dir, files)
                    ensure_job_not_cancelled(job_id)
                    final_file = _resolve_output_video_file(None, files)
                    final_file = _prefer_mp4_output(final_file, temp_dir)
                    _check_artifact_size(final_file)
                    safe_label = sanitize_name(label or "download")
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
                    return
                raise ytdlp_exc

            if ytdlp_exc is not None:
                raise ytdlp_exc

        files = _post_download_files(temp_dir)
        files = _merge_split_streams_if_needed(temp_dir, files)
        ensure_job_not_cancelled(job_id)
        final_file = _resolve_output_video_file(info, files)
        final_file = _prefer_mp4_output(final_file, temp_dir)
        _check_artifact_size(final_file)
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
            if temp_dir:
                _cleanup_path(temp_dir)
        else:
            LOGGER.exception("single_job_failed request_id=%s job_id=%s", _request_id(), job_id)
            update_job(job_id, status="failed", error=_friendly_job_error(exc), detail="Failed")
            if temp_dir:
                _cleanup_path(temp_dir)


def run_playlist_job(
    job_id: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
) -> None:
    temp_dir: Path | None = None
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
                if (entry.get("total_bytes") or 0) > _max_file_size_bytes() or (entry.get("downloaded_bytes") or 0) > _max_file_size_bytes():
                    raise RuntimeError(f"Download exceeds the maximum allowed size ({format_size(_max_file_size_bytes())}).")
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
        if selector == YOUTUBE_API_PLAYLIST_SELECTOR:
            info = _download_youtube_playlist_via_api(
                job_id=job_id,
                url=normalized,
                temp_dir=temp_dir,
                cookies_file=cookies_file,
                proxy_url=proxy_url,
            )
        else:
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

        _check_artifact_size(zip_path)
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
            if temp_dir:
                _cleanup_path(temp_dir)
        else:
            LOGGER.exception("playlist_job_failed request_id=%s job_id=%s", _request_id(), job_id)
            update_job(job_id, status="failed", error=_friendly_job_error(exc), detail="Failed")
            if temp_dir:
                _cleanup_path(temp_dir)


def run_direct_job(
    job_id: str,
    url: str,
    selector: str,
    label: str,
    cookies_file: str | None,
    proxy_url: str | None,
) -> None:
    temp_dir: Path | None = None
    try:
        ensure_job_not_cancelled(job_id)
        normalized = ensure_http_url(url)
        cookies_file = _resolve_cookie_file(cookies_file)
        chosen_selector = selector or DEFAULT_VIDEO_FORMAT
        temp_dir = Path(tempfile.mkdtemp(prefix="pulse_direct_"))
        update_job(job_id, temp_dir=str(temp_dir), status="downloading", detail="Starting direct link download")

        def progress_hook(entry: dict) -> None:
            ensure_job_not_cancelled(job_id)
            status = entry.get("status")
            if status == "downloading":
                if (entry.get("total_bytes") or 0) > _max_file_size_bytes() or (entry.get("downloaded_bytes") or 0) > _max_file_size_bytes():
                    raise RuntimeError(f"Download exceeds the maximum allowed size ({format_size(_max_file_size_bytes())}).")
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
        info: dict | None = None
        stage_errors: list[str] = []   # collects per-stage failure reasons for final error

        # ══════════════════════════════════════════════════════════════════════
        # Stage 0 — ffprobe fast path (for quality rows detected via ffprobe)
        # When the user clicked "Download" on a quality that was detected by
        # ffprobe (selector == _FFPROBE_DIRECT_SELECTOR), we skip yt-dlp
        # entirely because we already know ffmpeg can open this URL.
        # ══════════════════════════════════════════════════════════════════════
        if chosen_selector == _FFPROBE_DIRECT_SELECTOR:
            update_job(
                job_id,
                status="downloading",
                detail="Stream detected — downloading and converting via ffmpeg...",
                speed_text="0 B/s",
                eta_text="--",
            )
            ff_file = _try_ffmpeg_direct_download(
                url=normalized,
                output_dir=temp_dir,
                proxy_url=proxy_url,
                progress_cb=lambda msg: update_job(job_id, detail=msg, status="downloading"),
            )
            files = [ff_file] if ff_file else []
            if not files:
                stage_errors.append("Stage 0 (ffmpeg direct): ffmpeg could not convert the stream")
        else:
            # ── Stage 1: yt-dlp selector chain ──────────────────────────────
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
            except Exception as stage1_exc:
                stage_errors.append(f"yt-dlp: {_clean_error_msg(stage1_exc)}")
                LOGGER.warning("direct_stage1_failed job_id=%s error=%s", job_id, str(stage1_exc))

                # ── Stage 2: yt-dlp no-check-formats ────────────────────────
                # Bypasses yt-dlp format pre-validation. Useful when yt-dlp
                # wrongly marks formats unavailable (geo-shifted CDNs, soft paywalls).
                ensure_job_not_cancelled(job_id)
                try:
                    update_job(
                        job_id,
                        status="retrying",
                        detail="[2/5] Retrying without format validation...",
                        speed_text="0 B/s",
                        eta_text="--",
                        retry_count=1,
                    )
                    no_check_opts = build_options(
                        output_template,
                        cookies_file,
                        proxy_url,
                        playlist_mode=False,
                        selector="best",
                        progress_hook=progress_hook,
                    )
                    no_check_opts["check_formats"] = False
                    no_check_opts["ignore_no_formats_error"] = True
                    no_check_opts["nocheckcertificate"] = True
                    with YoutubeDL(no_check_opts) as ydl:
                        info = ydl.extract_info(normalized, download=True)
                except Exception as stage2_exc:
                    stage_errors.append(f"yt-dlp (no-check): {_clean_error_msg(stage2_exc)}")
                    LOGGER.warning("direct_stage2_failed job_id=%s error=%s", job_id, str(stage2_exc))

                    # ── Stage 3: yt-dlp generic HTML scraper ────────────────
                    # Forces yt-dlp to scan page HTML for <video> tags,
                    # og:video meta, embedded m3u8, JS player sources, etc.
                    ensure_job_not_cancelled(job_id)
                    try:
                        update_job(
                            job_id,
                            status="retrying",
                            detail="[3/5] Scanning page HTML for embedded video source...",
                            speed_text="0 B/s",
                            eta_text="--",
                            retry_count=2,
                        )
                        compat_selector = selectors[-1] if selectors else DEFAULT_VIDEO_FORMAT
                        generic_opts = build_options(
                            output_template,
                            cookies_file,
                            proxy_url,
                            playlist_mode=False,
                            selector=compat_selector,
                            progress_hook=progress_hook,
                        )
                        generic_opts["force_generic_extractor"] = True
                        generic_opts["nocheckcertificate"] = True
                        generic_opts["ignore_no_formats_error"] = True
                        generic_opts["socket_timeout"] = 90
                        generic_opts["concurrent_fragment_downloads"] = 1
                        generic_opts["http_chunk_size"] = 0
                        generic_opts["http_headers"] = _make_probe_headers(mobile=True)
                        with YoutubeDL(generic_opts) as ydl:
                            info = ydl.extract_info(normalized, download=True)
                    except Exception as stage3_exc:
                        stage_errors.append(f"yt-dlp (generic): {_clean_error_msg(stage3_exc)}")
                        LOGGER.warning("direct_stage3_failed job_id=%s error=%s", job_id, str(stage3_exc))
                        # Stages 4 & 5 run below regardless — let file-check decide

            files = _post_download_files(temp_dir)

            # ── Stage 4: ffmpeg direct download ─────────────────────────────
            # Handles HLS (.m3u8), DASH (.mpd), raw MP4/TS/WebM URLs, RTMP,
            # and anything libavformat can open — even when yt-dlp cannot.
            if not files:
                ensure_job_not_cancelled(job_id)
                update_job(
                    job_id,
                    status="retrying",
                    detail="[4/5] Attempting direct stream fetch via ffmpeg (HLS/DASH/raw)...",
                    speed_text="0 B/s",
                    eta_text="--",
                    retry_count=3,
                )
                ff_file = _try_ffmpeg_direct_download(
                    url=normalized,
                    output_dir=temp_dir,
                    proxy_url=proxy_url,
                    progress_cb=lambda msg: update_job(job_id, detail=msg, status="retrying"),
                )
                if ff_file:
                    files = [ff_file]
                else:
                    stage_errors.append("ffmpeg direct: could not open URL as media stream")

            # ── Stage 5: streamlink fallback for live streams ────────────────
            if not files:
                detected = platform_name(normalized)
                if detected in _STREAMLINK_PREFERRED or not detected:
                    ensure_job_not_cancelled(job_id)
                    update_job(
                        job_id,
                        status="retrying",
                        detail="[5/5] Trying streamlink (live stream fallback)...",
                        speed_text="0 B/s",
                        eta_text="--",
                        retry_count=4,
                    )
                    sl_file = _try_streamlink(
                        url=normalized,
                        output_dir=temp_dir,
                        cookies_file=cookies_file,
                        proxy_url=proxy_url,
                        progress_cb=lambda msg: update_job(job_id, detail=msg, status="retrying"),
                    )
                    if sl_file:
                        files = [sl_file]
                    else:
                        stage_errors.append("streamlink: could not open as live stream")

        # ── Final gate: collect all output files then raise if still nothing ───
        # Re-scan disk so files produced inside the if/else block are captured.
        files = _post_download_files(temp_dir) or files
        if not files:
            details = " → ".join(stage_errors) if stage_errors else "All download methods exhausted"
            raise RuntimeError(
                f"Could not download video after trying all methods. "
                f"Tried: {details}. "
                f"If the video is visible in a browser, try copying the direct .m3u8 or .mp4 URL "
                f"from the browser's Network tab and paste it here instead."
            )

        files = _merge_split_streams_if_needed(temp_dir, files)
        ensure_job_not_cancelled(job_id)
        final_file = _resolve_output_video_file(info, files)
        final_file = _prefer_mp4_output(final_file, temp_dir)
        _check_artifact_size(final_file)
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
            if temp_dir:
                _cleanup_path(temp_dir)
        else:
            LOGGER.exception("direct_job_failed request_id=%s job_id=%s", _request_id(), job_id)
            update_job(job_id, status="failed", error=_friendly_job_error(exc), detail="Failed")
            if temp_dir:
                _cleanup_path(temp_dir)


def _queued_download_runner(job_id, mode, url, selector, label, cookies_file, proxy_url) -> None:
    _DOWNLOAD_SEMAPHORE.acquire()
    try:
        if is_job_cancelled(job_id):
            update_job(job_id, status="cancelled", error="Download cancelled by user", detail="Cancelled")
            return
        process_download_job(job_id, mode, url, selector, label, cookies_file, proxy_url)
    finally:
        _DOWNLOAD_SEMAPHORE.release()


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
    ffprobe_ok = _ffprobe_exe() is not None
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
    redis_url_configured = bool(_redis_url())
    try:
        redis_conn = get_redis_connection()
        if redis_conn is not None:
            queue_depth = int(redis_conn.llen(REDIS_QUEUE_NAME))
            redis_ok = True
    except Exception as exc:
        redis_ok = False
        redis_error = str(exc)

    if _verbose_api():
        return jsonify(
            {
                "request_id": _request_id(),
                "status": "ok" if db_ok else "degraded",
                "yt_dlp": {
                    "version": _yt_dlp_version(),
                    "optional_python": _optional_python_extras(),
                    "hint": "Keep yt-dlp updated (pip install -U yt-dlp). Optional packages are listed in requirements.txt.",
                },
                "ffmpeg": {"available": ffmpeg_ok},
                "ffprobe": {"available": ffprobe_ok},
                "js_runtime": {"available": bool(js_runtime), "name": js_runtime or "none"},
                "cookies_env": cookies_env,
                "sqlite": {"available": db_ok, "error": db_error},
                "redis": {
                    "available": redis_ok,
                    "url_configured": redis_url_configured,
                    "error": redis_error,
                    "queue": REDIS_QUEUE_NAME,
                    "pending_jobs": queue_depth,
                },
                "proxy": {"configured": proxy_configured, "note": "Set PULSEDROP_PROXY on the server if needed."},
                "youtube_auth": {
                    "po_token_configured": bool((os.getenv("PULSEDROP_YT_PO_TOKEN") or "").strip()),
                    "visitor_data_configured": bool((os.getenv("PULSEDROP_YT_VISITOR_DATA") or "").strip()),
                },
            }
        )
    return jsonify(
        {
            "status": "ok" if db_ok else "degraded",
            "ffmpeg": ffmpeg_ok,
            "ffprobe": ffprobe_ok,
            "js_runtime": bool(js_runtime),
            "database": db_ok,
            "redis": redis_ok,
            "redis_url_configured": redis_url_configured,
            "limits": {
                "max_file_size_mb": _env_int("PULSEDROP_MAX_FILE_SIZE_MB", 700, minimum=1),
                "max_playlist_items": _playlist_limit(),
                "concurrent_downloads": _max_concurrent_downloads(),
                "artifact_ttl_seconds": int(_artifact_ttl_seconds()),
            },
            "js_runtime_name": js_runtime,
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
            cached["cached"] = True
            return jsonify(_with_optional_request_id(cached))
        # Re-probe YouTube if cached list looks truncated (common with transient extractor/client limits).
        LOGGER.info("quality_cache_bypass request_id=%s reason=truncated_youtube url=%s", _request_id(), url)
    try:
        result = extract_quality_options(url, cookies_file=cookies_file, proxy_url=proxy_url)
    except ValueError as exc:
        raise APIError(str(exc), 400, "validation_error")
    _quality_cache_set("single", url, cookies_file, proxy_url, result)
    result["cached"] = False
    return jsonify(_with_optional_request_id(result))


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
        cached["cached"] = True
        return jsonify(_with_optional_request_id(cached))
    try:
        result = extract_direct_quality_options(url, cookies_file=cookies_file, proxy_url=proxy_url)
    except ValueError as exc:
        raise APIError(str(exc), 400, "validation_error")
    _quality_cache_set("direct", url, cookies_file, proxy_url, result)
    result["cached"] = False
    return jsonify(_with_optional_request_id(result))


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
        cached["cached"] = True
        return jsonify(_with_optional_request_id(cached))
    try:
        result = extract_playlist_quality_options(url, cookies_file=cookies_file, proxy_url=proxy_url)
    except ValueError as exc:
        raise APIError(str(exc), 400, "validation_error")
    _quality_cache_set("playlist", url, cookies_file, proxy_url, result)
    result["cached"] = False
    return jsonify(_with_optional_request_id(result))


@APP.route("/start-download", methods=["POST"])
def start_download() -> Response:
    payload = _expect_json_payload()
    mode = str(payload.get("mode", "single"))
    url = str(payload.get("url", ""))
    selector = str(payload.get("selector", ""))
    label = str(payload.get("label", "video"))
    # Security: client-supplied proxy/cookies paths are ignored; server env only.
    proxy_url = _resolve_proxy_url(None)
    raw_cookies_file = None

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
    owner = _request_owner_id()
    issued_token: str | None = None
    if not owner:
        owner = secrets.token_urlsafe(32)
        g.pulse_client_cookie = owner
        issued_token = owner
    job = DownloadJob(job_id=job_id, mode=mode, status="queued", detail="Queued", owner_id=owner)
    with JOBS_LOCK:
        JOBS[job_id] = job
        persist_job(job)

    queued = False
    try:
        queued = enqueue_download_job(
            job_id, mode, url, selector, label, cookies_file, proxy_url, owner_id=owner
        )
    except Exception as exc:
        LOGGER.warning("redis_enqueue_failed request_id=%s error=%s", _request_id(), str(exc))
        queued = False

    if not queued:
        busy = _DOWNLOAD_SEMAPHORE._value < _max_concurrent_downloads() if hasattr(_DOWNLOAD_SEMAPHORE, "_value") else False
        update_job(job_id, status="queued", detail="Queued — waiting for current download to finish" if busy else "Queued (local worker)")
        thread = threading.Thread(
            target=_queued_download_runner,
            args=(job_id, mode, url, selector, label, cookies_file, proxy_url),
            daemon=True,
        )
        thread.start()
    else:
        update_job(job_id, status="queued", detail=f"Queued in Redis ({REDIS_QUEUE_NAME})")

    LOGGER.info("job_created request_id=%s job_id=%s mode=%s", _request_id(), job_id, mode)
    body: dict = {"job_id": job_id}
    if issued_token:
        body["client_token"] = issued_token
    if _verbose_api():
        body["queued_backend"] = "redis" if queued else "local"
    return jsonify(_with_optional_request_id(body))


@APP.route("/download-status/<job_id>", methods=["GET"])
def download_status(job_id: str) -> Response:
    owner = _request_owner_id()
    with JOBS_LOCK:
        job = JOBS.get(job_id)
    if not job:
        job = load_job_from_db(job_id)
        if not job:
            return _json_error("Job not found", 404)
    if not _job_accessible_by_requester(job, owner):
        return _json_error("Job not found", 404)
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
    }
    return jsonify(_with_optional_request_id(payload))


@APP.route("/active-jobs", methods=["GET"])
def active_jobs() -> Response:
    owner = _request_owner_id()
    if not owner:
        return jsonify(_with_optional_request_id({"jobs": []}))
    statuses = {"queued", "downloading", "processing", "retrying", "completed"}
    rows = []
    for job in list_recent_jobs_for_owner(owner, 25):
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
    return jsonify(_with_optional_request_id({"jobs": rows}))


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

    if not _job_accessible_by_requester(job, _request_owner_id()):
        return _json_error("Job not found", 404)
    
    if job.status in ("queued", "downloading", "processing", "retrying"):
        update_job(job_id, status="cancelled", error="Download cancelled by user", detail="Cancelled")
        return jsonify(_with_optional_request_id({"job_id": job_id, "status": "cancelled"}))
    return jsonify(_with_optional_request_id({"job_id": job_id, "status": job.status}))


def _mimetype_for_download(artifact_path: Path, download_name: str) -> str:
    """Safari/iOS need a real video/* (or zip) type — not application/octet-stream."""
    ext = (Path(download_name).suffix or artifact_path.suffix or "").lower()
    by_ext = {
        ".mp4": "video/mp4",
        ".mkv": "video/x-matroska",
        ".webm": "video/webm",
        ".mov": "video/quicktime",
        ".m4v": "video/x-m4v",
        ".zip": "application/zip",
        ".m4a": "audio/mp4",
        ".mp3": "audio/mpeg",
        ".opus": "audio/opus",
    }
    if ext in by_ext:
        return by_ext[ext]
    guessed, _ = mimetypes.guess_type(download_name or artifact_path.name)
    return guessed or "application/octet-stream"


@APP.route("/download-result/<job_id>", methods=["GET"])
def download_result(job_id: str) -> Response:
    owner = _request_owner_id()
    with JOBS_LOCK:
        job = JOBS.get(job_id)
    if not job:
        job = load_job_from_db(job_id)
    if not job:
        return _json_error("Job not found", 404)
    if not _job_accessible_by_requester(job, owner):
        return _json_error("Job not found", 404)
    if job.status != "completed" or not job.artifact_path:
        return _json_error("Result not ready", 409)
    artifact_path = Path(job.artifact_path)
    download_name = job.download_name or artifact_path.name
    temp_dir = Path(job.temp_dir) if job.temp_dir else None

    if not artifact_path.exists() or not artifact_path.is_file():
        return _json_error("Result file missing", 410)

    mimetype = _mimetype_for_download(artifact_path, download_name)
    response = send_file(
        artifact_path,
        as_attachment=True,
        download_name=download_name,
        mimetype=mimetype,
        max_age=0,
    )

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
        port = args.port
        env_port = (os.getenv("PORT") or "").strip()
        if env_port:
            try:
                port = int(env_port)
            except ValueError:
                pass
        print(f"Starting web app on http://{args.host}:{port}")
        APP.run(host=args.host, port=port, debug=False)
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
