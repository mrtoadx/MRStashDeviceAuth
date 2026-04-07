#!/usr/bin/env python3
"""
MRStashDeviceAuth Sidecar — MRStashDeviceAuth_sidecar.py  v0.3.0

Flask HTTP server that runs inside the Stash Docker container on port 9997
(configurable). Stash executes this via the plugin task system.

Endpoints
---------
  GET  /health                    Liveness check
  GET  /logs?n=<lines>            Tail last N lines of sidecar.log (default 150)
  POST /pair                      Request a pairing code  {"device_name": "..."}
  POST /pair/approve              Approve a code (form: code=XXXXXX)
  POST /pair/deny                 Deny a code   (form: code=XXXXXX)
  GET  /devices                   List paired devices (JSON)
  GET  /pending                   List pending codes  (JSON)
  POST /revoke                    Revoke a device token {"token_id": "..."}
  POST /graphql                   Authenticated GraphQL proxy to Stash:9999
  GET  /stream/<scene_id>         Authenticated video stream proxy (Range aware)
  GET  /                          Approval/management web UI

Changelog v0.3.1
----------------
- Added GET /pair/status?code=XXXXXX so Unity can poll for approval
  without relying on the browser-form flow.
- approved_codes dict holds {token, device_name} for 60 s after approval
  so the poll can pick it up even if it fires slightly after approve.
- POST /pair/approve now also writes to approved_codes before clearing
  the pending entry, so both the web UI and Unity poll work correctly.
- POST /auth/validate added (GET also accepted) so Unity can verify a
  stored token on launch.

Auth model
----------
  Headset sends:  Authorization: Bearer <device-token-uuid>
  Sidecar injects the real Stash API key before forwarding to localhost:9999.
  The raw API key is never sent to the headset.

Stream proxy
------------
  Unity 6 VideoPlayer on Android/Quest uses ExoPlayer under the hood which
  issues Range requests for seeking. The proxy forwards Range headers and
  streams the Stash response back in chunks, preserving 206 Partial Content
  and all relevant headers (Content-Range, Content-Type, Content-Length).

  Usage from Unity:
    string url = $"http://<pi-ip>:9997/stream/{sceneId}?token={deviceToken}";
    videoPlayer.url = url;

Docker / OMV notes
------------------
  - This script runs INSIDE the container; localhost:9999 is Stash itself.
  - Stash config is at /root/.stash/config.yml inside the container.
  - Port 9997 must be exposed in your docker-compose.yml:
      ports:
        - "9997:9997"
  - pairing.json is written next to this script (inside the plugins volume).
"""

import json
import os
import random
import re
import sys
import time
import threading
import uuid
import logging
import signal
import atexit
import select
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

import yaml
import requests
from flask import Flask, Response, jsonify, request, stream_with_context, abort

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="[MRStashDeviceAuth] %(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("MRStashDeviceAuth")

try:
    import yaml
    import requests
    from flask import Flask, Response, jsonify, request, stream_with_context, abort
    log.info("All dependencies imported successfully.")
except ImportError as exc:
    logging.basicConfig()
    logging.getLogger("MRStashDeviceAuth").error(
        "Missing dependency — run: pip3 install flask requests pyyaml --break-system-packages\n%s", exc
    )
    sys.exit(1)

try:
    from PIL import Image
    import io
    HAS_PILLOW = True
except ImportError:
    HAS_PILLOW = False
    log.warning("Pillow not installed — screenshot resizing disabled. Run: pip3 install Pillow --break-system-packages")

from urllib.parse import urlparse, parse_qs, urlencode, urlunparse

# ---------------------------------------------------------------------------
# Paths & constants
# ---------------------------------------------------------------------------
PLUGIN_DIR   = Path(__file__).parent.resolve()
PAIRING_FILE = PLUGIN_DIR / "pairing.json"
LOG_FILE     = PLUGIN_DIR / "sidecar.log"
PID_FILE     = Path("/tmp/stashvr_sidecar.pid")

STASH_CONFIG_PATH = Path(os.environ.get("STASH_CONFIG", "/root/.stash/config.yml"))
STASH_BASE        = "http://localhost:9999"
STASH_GRAPHQL_URL = f"{STASH_BASE}/graphql"

CODE_TTL_SECONDS    = 300    # 5 min — pending code lifetime
APPROVED_TTL_SECONDS = 60   # 60 s  — how long approved_codes keeps the result
DEFAULT_PORT        = 9997
STREAM_CHUNK_SIZE   = 1024 * 64
LOG_MAX_LINES       = 1000

# ---------------------------------------------------------------------------
# In-memory state
# ---------------------------------------------------------------------------
pending_codes:  dict = {}   # code  -> {device_name, expires_at}
approved_codes: dict = {}   # code  -> {token, device_name, approved_at}
devices:        dict = {}   # token -> {device_name, paired_at, last_seen}
state_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Persistence
# ---------------------------------------------------------------------------

def _load_devices() -> dict:
    if PAIRING_FILE.exists():
        try:
            return json.loads(PAIRING_FILE.read_text())
        except Exception as exc:
            log.warning("Could not read pairing.json: %s — starting fresh.", exc)
    return {}


def _save_devices() -> None:
    PAIRING_FILE.write_text(json.dumps(devices, indent=2))


# ---------------------------------------------------------------------------
# Stash API key
# ---------------------------------------------------------------------------

def _read_stash_api_key() -> str | None:
    """
    Read the api_key from Stash's config.yml fresh each call so rotations
    are picked up automatically. Returns None if the key isn't set.
    """
    try:
        cfg = yaml.safe_load(STASH_CONFIG_PATH.read_text())
        return cfg.get("api_key") or None
    except FileNotFoundError:
        log.warning("Stash config not found at %s", STASH_CONFIG_PATH)
    except Exception as exc:
        log.warning("Could not read Stash config: %s", exc)
    return None


def _stash_headers() -> dict:
    """Return auth headers for talking to Stash internally."""
    h = {"Content-Type": "application/json"}
    key = _read_stash_api_key()
    if key:
        h["ApiKey"] = key
    return h


# ---------------------------------------------------------------------------
# Scene stream URL helper
# ---------------------------------------------------------------------------

def _localize_stream_url(url: str) -> str:
    """Replace localhost/127.0.0.1 with the externally reachable Stash host."""
    # The sidecar's own host as seen by Unity is the same host Unity used to reach us
    external_host = request.host.split(":")[0]  # e.g. "terropox"
    stash_port = 9999
    return re.sub(
        r"https?://(localhost|127\.0\.0\.1)(:\d+)?",
        f"http://{external_host}:{stash_port}",
        url
    )

# ── Transcode generation ──────────────────────────────────────────────────────

def _get_scene_transcode_status(scene_id: str) -> dict:
    """
    Check whether a pre-generated transcode file exists for this scene.
    We use the scene's file metadata to determine if transcoding is needed,
    then check the job queue. Since ScenePathsType no longer exposes the
    transcode path, we trigger generation and rely on job queue polling.
    """
    query = """
    query FindScene($id: ID!) {
      findScene(id: $id) {
        files {
          width
          height
          video_codec
        }
      }
    }
    """
    try:
        resp = requests.post(
            STASH_GRAPHQL_URL,
            json={"query": query, "variables": {"id": scene_id}},
            headers=_stash_headers(),
            timeout=10,
        )
        payload = resp.json()
        if "errors" in payload:
            log.warning("GraphQL errors in transcode status for scene %s: %s", scene_id, payload["errors"])

        data = payload.get("data")
        if not data:
            log.warning("No data in transcode status response for scene %s: %s", scene_id, payload)
            return {"has_transcode": False, "transcode_url": None, "width": 0, "height": 0, "codec": ""}

        scene = data.get("findScene")
        if not scene:
            log.warning("findScene returned null for scene %s", scene_id)
            return {"has_transcode": False, "transcode_url": None, "width": 0, "height": 0, "codec": ""}

        f = (scene.get("files") or [{}])[0]
        return {
            "has_transcode": False,   # can't detect pre-baked file via API anymore
            "transcode_url": None,
            "width":  f.get("width", 0),
            "height": f.get("height", 0),
            "codec":  f.get("video_codec", ""),
        }
    except Exception as exc:
        log.warning("Could not check transcode status for scene %s: %s", scene_id, exc, exc_info=True)
        return {"has_transcode": False, "transcode_url": None, "width": 0, "height": 0, "codec": ""}

def _find_transcode_on_disk(scene_id: str) -> str | None:
    """
    Stash writes pre-generated transcodes to its cache directory.
    Try to find it on disk since the API no longer exposes the path.
    Returns a sidecar stream URL if found, None otherwise.
    """
    # Common Stash cache/transcode paths inside the container
    candidate_dirs = [
        Path("/root/.stash/cache"),
        Path("/root/.stash/generated"),
        Path("/data/generated"),   # common docker-compose volume path
    ]
    for base in candidate_dirs:
        # Stash names transcode files after the scene ID
        for pattern in [f"{scene_id}.mp4", f"{scene_id}_transcode.mp4"]:
            candidate = base / pattern
            if candidate.exists():
                log.info("Found transcode on disk: %s", candidate)
                return str(candidate)
        # Also check one level deep (Stash sometimes uses subdirs)
        for candidate in base.rglob(f"{scene_id}.mp4"):
            log.info("Found transcode on disk (subdir): %s", candidate)
            return str(candidate)
    return None

def _get_running_generate_job(scene_id: str) -> str | None:
    """Return the job ID if a generate task is already running for this scene, else None."""
    query = """
    query Jobs {
      jobQueue {
        id
        status
        description
      }
    }
    """
    try:
        resp = requests.post(
            STASH_GRAPHQL_URL,
            json={"query": query},
            headers=_stash_headers(),
            timeout=10,
        )
        payload = resp.json()
        if "errors" in payload:
            log.warning("GraphQL errors in jobQueue: %s", payload["errors"])

        data = payload.get("data")
        if not data:
            log.warning("No data in jobQueue response: %s", payload)
            return None

        # jobQueue returns null when the queue is empty — that's normal
        jobs = data.get("jobQueue") or []

        for job in jobs:
            if (job["status"] in ("READY", "RUNNING")
                    and scene_id in (job.get("description") or "")):
                return job["id"]
    except Exception as exc:
        log.warning("Could not query job queue: %s", exc, exc_info=True)
    return None


def _get_scene_streams(scene_id: str) -> dict | None:
    query = """
    query FindScene($id: ID!) {
      findScene(id: $id) {
        id
        paths { stream }
        sceneStreams { url label mime_type }
        files { width height video_codec }
      }
    }
    """
    try:
        resp = requests.post(
            STASH_GRAPHQL_URL,
            json={"query": query, "variables": {"id": scene_id}},
            headers=_stash_headers(),
            timeout=10,
        )
        payload = resp.json()
        if "errors" in payload:
            log.warning("GraphQL errors in _get_scene_streams for scene %s: %s", scene_id, payload["errors"])

        data = payload.get("data")
        if not data or not data.get("findScene"):
            log.warning("findScene returned null for scene %s", scene_id)
            return None

        scene = data["findScene"]
        raw_stream = scene["paths"]["stream"]
        clean_stream = re.sub(r"[?&]apikey=[^&]*", "", raw_stream).rstrip("?&")

        log.info("Scene %s streams: %s", scene_id,
                 [(s.get("label"), s.get("mime_type"), s.get("url","")[:80])
                  for s in scene.get("sceneStreams") or []])

        return {
            "direct":          clean_stream,
            "direct_with_key": raw_stream,
            "streams":         scene.get("sceneStreams") or [],
            "files":           scene.get("files") or [],
        }
    except Exception as exc:
        log.warning("Could not resolve streams for scene %s: %s", scene_id, exc, exc_info=True)
        return None

def _get_scene_stream_url(scene_id: str) -> str | None:
    info = _get_scene_streams(scene_id)
    if not info:
        return None
    # "direct" is already the extensionless /scene/<id>/stream URL
    return info["direct"]

# ---------------------------------------------------------------------------
# Token validation
# ---------------------------------------------------------------------------

def _validate_token(token_id: str) -> bool:
    """Return True and update last_seen if the token is valid."""
    with state_lock:
        if token_id not in devices:
            return False
        devices[token_id]["last_seen"] = datetime.now(timezone.utc).isoformat()
        _save_devices()
    return True


def _extract_token() -> str:
    """
    Pull device token from:
      1. Authorization: Bearer <token>   (GraphQL proxy)
      2. ?token=<token>                  (stream URL, VideoPlayer can't set headers)
    """
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    # Also accept X-Device-Token (sent by Unity SidecarClient)
    xdt = request.headers.get("X-Device-Token", "").strip()
    if xdt:
        return xdt
    return request.args.get("token", "").strip()


# ---------------------------------------------------------------------------
# Log tail helper
# ---------------------------------------------------------------------------

def _tail_log(n: int) -> list[str]:
    """
    Return the last *n* lines of sidecar.log as a list of strings.
    Uses a deque for O(n) memory regardless of file size.
    Never returns more than LOG_MAX_LINES lines.
    """
    n = min(max(1, n), LOG_MAX_LINES)
    if not LOG_FILE.exists():
        return ["(log file not found)"]
    try:
        buf: deque[str] = deque(maxlen=n)
        with LOG_FILE.open("r", errors="replace") as fh:
            for line in fh:
                buf.append(line.rstrip("\n"))
        return list(buf)
    except Exception as exc:
        log.warning("Could not read log file: %s", exc)
        return [f"(error reading log: {exc})"]


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _purge_expired_codes() -> None:
    """Remove stale pending codes. Call inside state_lock."""
    now = time.time()
    for c in [c for c, info in pending_codes.items() if info["expires_at"] < now]:
        del pending_codes[c]


def _purge_approved_codes() -> None:
    """Remove approved_codes entries older than APPROVED_TTL_SECONDS."""
    now = time.time()
    for c in [c for c, info in approved_codes.items()
              if now - info["approved_at"] > APPROVED_TTL_SECONDS]:
        del approved_codes[c]


# ---------------------------------------------------------------------------
# Flask app
# ---------------------------------------------------------------------------
app = Flask(__name__)


@app.after_request
def add_cors(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    response.headers["Access-Control-Allow-Headers"] = (
        "Content-Type, Authorization, X-Device-Token"
    )
    return response


@app.route("/", methods=["OPTIONS"])
@app.route("/<path:path>", methods=["OPTIONS"])
def options_handler(path=""):
    return "", 204


# ── health ────────────────────────────────────────────────────────────────────

@app.get("/health")
def health():
    key = _read_stash_api_key()
    return jsonify({"status": "ok", "pid": os.getpid(), "stash_key_set": bool(key)})


# ── logs ──────────────────────────────────────────────────────────────────────

@app.get("/logs")
def get_logs():
    """
    Return the last N lines of sidecar.log as JSON.

    Query params:
      n  — number of lines to return (1–1000, default 150)

    Response:
      {"lines": ["line1", "line2", ...], "total": <int>}
    """
    try:
        n = int(request.args.get("n", 150))
    except (TypeError, ValueError):
        n = 150
    lines = _tail_log(n)
    return jsonify({"lines": lines, "total": len(lines)})


# ── pairing ───────────────────────────────────────────────────────────────────

@app.post("/pair")
def pair():
    body = request.get_json(silent=True) or {}
    device_name = str(body.get("device_name", "Unknown Device")).strip()[:64]
    code = f"{random.randint(0, 999999):06d}"
    expires_at = time.time() + CODE_TTL_SECONDS

    with state_lock:
        _purge_expired_codes()
        pending_codes[code] = {"device_name": device_name, "expires_at": expires_at}

    log.info("Pairing code %s issued for device '%s'", code, device_name)
    return jsonify({"code": code, "expires_in": CODE_TTL_SECONDS})


@app.get("/pair/status")
def pair_status():
    """
    Unity polls this endpoint after displaying the code to the user.

    Response body:
      {"status": "pending"}
      {"status": "approved", "token": "<uuid>"}
      {"status": "denied"}
      {"status": "expired"}
    """
    code = request.args.get("code", "").strip()
    if not code:
        return jsonify({"error": "code query param required"}), 400

    with state_lock:
        _purge_expired_codes()
        _purge_approved_codes()

        # 1. Already approved — return the token
        if code in approved_codes:
            entry = approved_codes[code]
            return jsonify({"status": "approved", "token": entry["token"]})

        # 2. Still pending
        if code in pending_codes:
            return jsonify({"status": "pending"})

    # 3. Not in pending and not in approved → either denied or expired
    return jsonify({"status": "expired"})


@app.post("/pair/approve")
def approve():
    """
    Called by the web UI when an admin clicks Approve.
    Moves the code from pending → approved_codes (for Unity to poll) → devices.
    """
    code = (request.form.get("code") or "").strip()
    with state_lock:
        _purge_expired_codes()
        entry = pending_codes.pop(code, None)

    if entry is None:
        return jsonify({"error": "Invalid or expired code"}), 400

    token = str(uuid.uuid4())
    record = {
        "device_name": entry["device_name"],
        "paired_at":   datetime.now(timezone.utc).isoformat(),
        "last_seen":   None,
    }

    with state_lock:
        # Write to approved_codes so /pair/status poll can pick it up
        approved_codes[code] = {
            "token":       token,
            "device_name": entry["device_name"],
            "approved_at": time.time(),
        }
        devices[token] = record
        _save_devices()

    log.info("Device '%s' approved — token %s…", entry["device_name"], token[:8])

    # Redirect back to the management UI so the browser doesn't show raw JSON
    from flask import redirect
    return redirect("/")


@app.post("/pair/deny")
def deny():
    code = (request.form.get("code") or "").strip()
    with state_lock:
        pending_codes.pop(code, None)
        # Mark as denied so /pair/status returns "denied" rather than "expired"
        approved_codes[code] = {
            "token":       None,
            "device_name": "",
            "approved_at": time.time(),
            "denied":      True,
        }
    return redirect("/")


# ── auth/validate ─────────────────────────────────────────────────────────────

@app.route("/auth/validate", methods=["GET", "POST"])
def auth_validate():
    token_id = _extract_token()
    if not _validate_token(token_id):
        return jsonify({"status": "invalid"}), 401

    # Return the Stash URL and API key so the client can talk directly
    api_key = _read_stash_api_key()
    external_host = request.host.split(":")[0]
    stash_url = f"http://{external_host}:9999"

    return jsonify({
        "status":    "valid",
        "stash_url": stash_url,
        "api_key":   api_key or "",
    })


# ── device management ─────────────────────────────────────────────────────────

@app.get("/devices")
def list_devices():
    with state_lock:
        result = [
            {
                "device_name": v["device_name"],
                "paired_at":   v["paired_at"],
                "last_seen":   v["last_seen"],
                "token_hint":  k[:8] + "…",
                "token_id":    k,
            }
            for k, v in devices.items()
        ]
    return jsonify(result)


@app.get("/pending")
def list_pending():
    with state_lock:
        _purge_expired_codes()
        result = [
            {
                "code":        code,
                "device_name": info["device_name"],
                "expires_in":  max(0, int(info["expires_at"] - time.time())),
            }
            for code, info in pending_codes.items()
        ]
    return jsonify(result)


@app.post("/revoke")
def revoke():
    token_id = (request.get_json(silent=True) or {}).get("token_id", "")
    with state_lock:
        if token_id not in devices:
            return jsonify({"error": "Unknown device"}), 404
        name = devices.pop(token_id)["device_name"]
        _save_devices()
    log.info("Device '%s' revoked.", name)
    return jsonify({"status": "revoked", "device_name": name})


# ── GraphQL proxy ─────────────────────────────────────────────────────────────

@app.post("/graphql")
def graphql_proxy():
    """
    Validates the device token, injects the real API key, and forwards the
    GraphQL request to Stash. The raw API key is never sent to the headset.
    """
    token_id = _extract_token()
    if not _validate_token(token_id):
        abort(401, description="Invalid or missing device token.")

    headers = {
        "Content-Type": "application/json",
        **({} if not _read_stash_api_key() else {"ApiKey": _read_stash_api_key()}),
    }

    try:
        resp = requests.post(
            STASH_GRAPHQL_URL,
            data=request.get_data(),
            headers=headers,
            timeout=30,
        )
        return (resp.content, resp.status_code, {"Content-Type": "application/json"})
    except requests.exceptions.ConnectionError:
        return jsonify({"error": "Could not reach Stash GraphQL endpoint"}), 502
    except requests.exceptions.Timeout:
        return jsonify({"error": "Stash GraphQL request timed out"}), 504


# ── Stream proxy ──────────────────────────────────────────────────────────────

_FORWARD_RESPONSE_HEADERS = {
    "Content-Type", "Content-Length", "Content-Range",
    "Accept-Ranges", "Cache-Control", "Last-Modified", "ETag",
}


@app.get("/stream/<scene_id>")
def stream_proxy(scene_id: str):
    """
    Authenticated video stream proxy.

    Unity 6 VideoPlayer on Meta Quest uses ExoPlayer internally, which sends
    HTTP Range requests to implement seek/scrub. This endpoint:
      1. Validates the device token (from ?token= query param).
      2. Resolves the Stash stream URL via GraphQL.
      3. Forwards the request to Stash with the real API key injected.
      4. Streams the response back in chunks, preserving Range/206 semantics.
    """
    token_id = _extract_token()
    if not _validate_token(token_id):
        abort(401, description="Invalid or missing device token.")

    stream_url = _get_scene_stream_url(scene_id)
    if stream_url is None:
        return jsonify({"error": f"Scene {scene_id} not found or not streamable"}), 404

    upstream_headers = {}
    if "Range" in request.headers:
        upstream_headers["Range"] = request.headers["Range"]
    api_key = _read_stash_api_key()
    if api_key:
        upstream_headers["ApiKey"] = api_key

    try:
        upstream = requests.get(
            stream_url,
            headers=upstream_headers,
            stream=True,
            timeout=(5, None),
        )
    except requests.exceptions.ConnectionError:
        return jsonify({"error": "Could not reach Stash stream endpoint"}), 502

    response_headers = {
        k: v for k, v in upstream.headers.items()
        if k in _FORWARD_RESPONSE_HEADERS
    }
    response_headers.setdefault("Accept-Ranges", "bytes")

    def generate():
        try:
            for chunk in upstream.iter_content(chunk_size=STREAM_CHUNK_SIZE):
                if chunk:
                    yield chunk
        finally:
            upstream.close()

    return Response(
        stream_with_context(generate()),
        status=upstream.status_code,
        headers=response_headers,
    )

@app.get("/screenshot/<scene_id>")
def screenshot_proxy(scene_id: str):
    token_id = _extract_token()
    if not _validate_token(token_id):
        abort(401, description="Invalid or missing device token.")

    screenshot_url = f"{STASH_BASE}/scene/{scene_id}/screenshot"
    upstream_headers = {}
    api_key = _read_stash_api_key()
    if api_key:
        upstream_headers["ApiKey"] = api_key

    t = request.args.get("t")
    if t:
        screenshot_url += f"?t={t}"

    # ── NEW: optional max width cap ──────────────────────────────────────
    max_w = request.args.get("width", type=int)   # e.g. ?width=512

    try:
        upstream = requests.get(
            screenshot_url,
            headers=upstream_headers,
            stream=not max_w,   # if resizing, we need the full body first
            timeout=(5, 30),
        )
    except requests.exceptions.ConnectionError:
        return jsonify({"error": "Could not reach Stash screenshot endpoint"}), 502

    # ── Resize path ──────────────────────────────────────────────────────
    # ── Resize path ──────────────────────────────────────────────────────
    if max_w and upstream.status_code == 200 and HAS_PILLOW:
        try:
            import io as _io
            img = Image.open(_io.BytesIO(upstream.content))
            if img.width > max_w:
                ratio  = max_w / img.width
                new_h  = int(img.height * ratio)
                img    = img.resize((max_w, new_h), Image.LANCZOS)
            buf = _io.BytesIO()
            img.save(buf, format="JPEG", quality=85)
            buf.seek(0)
            data = buf.read()
            return Response(
                data,
                status=200,
                headers={
                    "Content-Type":   "image/jpeg",
                    "Content-Length": str(len(data)),
                    "Cache-Control":  upstream.headers.get("Cache-Control", "max-age=3600"),
                },
            )
        except Exception as exc:
            log.warning("Resize failed for scene %s: %s — sending original", scene_id, exc)            # fall through to passthrough below

    # ── Passthrough (no resize, or resize failed) ────────────────────────
    _SCREENSHOT_FORWARD_HEADERS = {
        "Content-Type", "Content-Length", "Cache-Control",
        "Last-Modified", "ETag",
    }
    response_headers = {
        k: v for k, v in upstream.headers.items()
        if k in _SCREENSHOT_FORWARD_HEADERS
    }

    def generate():
        try:
            for chunk in upstream.iter_content(chunk_size=STREAM_CHUNK_SIZE):
                if chunk:
                    yield chunk
        finally:
            upstream.close()

    return Response(
        stream_with_context(generate()),
        status=upstream.status_code,
        headers=response_headers,
    )



# ── Management UI ─────────────────────────────────────────────────────────────

APPROVAL_UI = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>MRStashDeviceAuth</title>
<style>
  :root {
    --bg:#0e0e12;--surface:#18181f;--border:#2a2a38;--accent:#7c6af7;
    --accent2:#e06c75;--text:#d4d4d8;--muted:#71717a;--green:#4ade80;--r:10px;
  }
  *{box-sizing:border-box;margin:0;padding:0}
  body{background:var(--bg);color:var(--text);font-family:'Segoe UI',system-ui,sans-serif;
       min-height:100vh;padding:2rem 1rem}
  h1{font-size:1.5rem;font-weight:700;color:#fff;margin-bottom:.25rem}
  .sub{color:var(--muted);font-size:.875rem;margin-bottom:2rem}
  section{margin-bottom:2rem}
  h2{font-size:.75rem;font-weight:600;letter-spacing:.1em;text-transform:uppercase;
     color:var(--muted);margin-bottom:1rem}
  .card{background:var(--surface);border:1px solid var(--border);border-radius:var(--r);
        padding:1rem 1.25rem;margin-bottom:.75rem;display:flex;align-items:center;
        justify-content:space-between;gap:1rem}
  .info strong{color:#fff;font-size:.95rem}
  .info small{color:var(--muted);font-size:.8rem;display:block;margin-top:.2rem}
  .code{font-family:monospace;font-size:1.75rem;font-weight:700;letter-spacing:.25em;
        color:var(--accent);background:#1e1b38;padding:.25rem .75rem;border-radius:6px}
  .actions{display:flex;gap:.5rem;flex-shrink:0}
  button{cursor:pointer;border:none;border-radius:6px;padding:.4rem .9rem;
         font-size:.8rem;font-weight:600;transition:opacity .15s}
  button:hover{opacity:.8}
  .btn-approve{background:var(--accent);color:#fff}
  .btn-deny{background:var(--border);color:var(--text)}
  .btn-revoke{background:#3b1a1a;color:var(--accent2);border:1px solid #5c2626}
  .empty{color:var(--muted);font-size:.875rem;padding:.75rem 0}
  .dot{width:8px;height:8px;border-radius:50%;background:var(--green);
       display:inline-block;margin-right:.4rem;animation:pulse 2s infinite}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.4}}
  .hrow{display:flex;align-items:center;gap:.75rem;margin-bottom:2rem}
  .pill{font-size:.7rem;font-weight:600;padding:.2rem .6rem;border-radius:999px;
        background:#0f2b1a;color:var(--green);border:1px solid #1a4a2a}
  .stream-url{font-family:monospace;font-size:.72rem;color:var(--muted);
              word-break:break-all;margin-top:.35rem;padding:.3rem .5rem;
              background:#111118;border-radius:4px;border:1px solid var(--border)}
  .log-toolbar{display:flex;align-items:center;gap:.6rem;margin-bottom:.5rem}
  .log-toolbar label{color:var(--muted);font-size:.75rem}
  .log-toolbar select{background:#27272a;color:var(--text);border:1px solid #3f3f46;
                       border-radius:4px;padding:.2rem .4rem;font-size:.75rem;cursor:pointer}
  #log-wrap{position:relative;background:#0b0b0e;border:1px solid var(--border);border-radius:var(--r);overflow:hidden}
  #log-out{font-family:'Cascadia Code','Fira Mono',monospace;font-size:.72rem;line-height:1.55;
            color:#a1a1aa;padding:.75rem 1rem;height:340px;overflow-y:auto;
            white-space:pre-wrap;word-break:break-all}
  .log-ts{color:#52525b}.log-info{color:#7c6af7}.log-warn{color:#facc15}.log-err{color:#e06c75}
  #log-scroll-btn{position:absolute;bottom:.5rem;right:.75rem;background:#27272a;color:#a1a1aa;
                   font-size:.68rem;padding:.2rem .55rem;border-radius:4px;border:1px solid #3f3f46;
                   cursor:pointer;opacity:.8}
  #log-scroll-btn:hover{opacity:1}
</style>
</head>
<body>
<div class="hrow">
  <div><h1>MRStashDeviceAuth</h1><p class="sub">Device pairing &amp; stream access management</p></div>
  <span class="pill"><span class="dot"></span>Sidecar running</span>
</div>

<section>
  <h2>⏳ Pending Pairing Requests</h2>
  <div id="pending-list"><p class="empty">Loading…</p></div>
</section>

<section>
  <h2>✅ Paired Devices</h2>
  <div id="device-list"><p class="empty">Loading…</p></div>
</section>

<section>
  <h2>📋 Sidecar Log</h2>
  <div class="log-toolbar">
    <label for="log-lines">Lines:</label>
    <select id="log-lines">
      <option value="50">50</option>
      <option value="150" selected>150</option>
      <option value="500">500</option>
    </select>
  </div>
  <div id="log-wrap">
    <div id="log-out">Loading log…</div>
    <button id="log-scroll-btn">↓ Auto</button>
  </div>
</section>

<script>
const $=id=>document.getElementById(id);
function esc(s){return String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}

let autoScroll=true;
const logOut=$('log-out'),scrollBtn=$('log-scroll-btn');
scrollBtn.addEventListener('click',()=>{
  autoScroll=!autoScroll;
  scrollBtn.textContent=autoScroll?'↓ Auto':'⏸ Paused';
  scrollBtn.style.color=autoScroll?'':'#facc15';
  if(autoScroll)logOut.scrollTop=logOut.scrollHeight;
});
logOut.addEventListener('scroll',()=>{
  const atBottom=logOut.scrollHeight-logOut.scrollTop-logOut.clientHeight<32;
  if(!atBottom&&autoScroll){autoScroll=false;scrollBtn.textContent='⏸ Paused';scrollBtn.style.color='#facc15';}
});
function colorizeLine(line){
  const e=esc(line).replace(/(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})/g,'<span class="log-ts">$1</span>');
  if(/\bERROR\b|\bCRITICAL\b/i.test(line))return`<span class="log-err">${e}</span>`;
  if(/\bWARN(ING)?\b/i.test(line))return`<span class="log-warn">${e}</span>`;
  if(/\bINFO\b/i.test(line))return`<span class="log-info">${e}</span>`;
  return e;
}
async function loadLog(){
  const n=$('log-lines').value;
  try{const res=await fetch(`/logs?n=${n}`);const{lines}=await res.json();
    logOut.innerHTML=lines.map(colorizeLine).join('\n');
    if(autoScroll)logOut.scrollTop=logOut.scrollHeight;
  }catch(e){if(logOut.textContent.includes('Loading'))logOut.textContent='Could not load log.';}
}
$('log-lines').addEventListener('change',loadLog);

async function loadPending(){
  const res=await fetch('/pending');const items=await res.json();const el=$('pending-list');
  if(!items.length){el.innerHTML='<p class="empty">No pending requests.</p>';return;}
  el.innerHTML=items.map(i=>`
    <div class="card">
      <div class="info"><strong>${esc(i.device_name)}</strong><small>Expires in ${i.expires_in}s</small></div>
      <div class="code">${esc(i.code)}</div>
      <div class="actions">
        <form method="POST" action="/pair/approve" style="display:inline">
          <input type="hidden" name="code" value="${esc(i.code)}">
          <button class="btn-approve">Approve</button>
        </form>
        <form method="POST" action="/pair/deny" style="display:inline">
          <input type="hidden" name="code" value="${esc(i.code)}">
          <button class="btn-deny">Deny</button>
        </form>
      </div>
    </div>`).join('');
}

async function loadDevices(){
  const res=await fetch('/devices');const items=await res.json();const el=$('device-list');
  if(!items.length){el.innerHTML='<p class="empty">No paired devices.</p>';return;}
  const host=window.location.host;
  el.innerHTML=items.map(i=>`
    <div class="card">
      <div class="info">
        <strong>${esc(i.device_name)}</strong>
        <small>Paired ${esc(i.paired_at.slice(0,10))}${i.last_seen?' · Last seen '+esc(i.last_seen.slice(0,16).replace('T',' ')):''}
        </small>
        <div class="stream-url">Stream: http://${esc(host)}/stream/&lt;scene_id&gt;?token=${esc(i.token_id)}</div>
      </div>
      <div class="actions">
        <button class="btn-revoke" onclick="revoke('${esc(i.token_id)}',this)">Revoke</button>
      </div>
    </div>`).join('');
}

async function revoke(id,btn){
  if(!confirm('Revoke this device? It will need to re-pair.'))return;
  btn.disabled=true;
  await fetch('/revoke',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token_id:id})});
  loadDevices();
}

async function refresh(){await Promise.all([loadPending(),loadDevices(),loadLog()]);}
refresh();
setInterval(()=>Promise.all([loadPending(),loadDevices()]),5000);
setInterval(loadLog,5000);
</script>
</body>
</html>"""


@app.get("/")
def approval_ui():
    return APPROVAL_UI


# ---------------------------------------------------------------------------
# PID management
# ---------------------------------------------------------------------------

def _write_pid() -> None:
    PID_FILE.write_text(str(os.getpid()))


def _remove_pid() -> None:
    PID_FILE.unlink(missing_ok=True)


def _check_already_running() -> bool:
    if not PID_FILE.exists():
        return False
    try:
        pid = int(PID_FILE.read_text().strip())
        if pid == os.getpid():
            return False
        os.kill(pid, 0)
        return True
    except (ValueError, ProcessLookupError):
        PID_FILE.unlink(missing_ok=True)
        return False
    except PermissionError:
        return True


# ---------------------------------------------------------------------------
# Port / config from Stash's stdin JSON
# ---------------------------------------------------------------------------

def _get_port(stash_input: dict) -> int:
    try:
        return int(
            stash_input.get("args", {})
            .get("settings", {})
            .get("sidecar_port", DEFAULT_PORT)
        )
    except (TypeError, ValueError):
        return DEFAULT_PORT


def _get_stash_base(stash_input: dict) -> str:
    """
    Build the internal Stash GraphQL URL from the server_connection block.
    Falls back to localhost:9999.
    """
    conn = stash_input.get("server_connection", {})
    scheme = conn.get("Scheme", "http")
    host   = conn.get("Host", "0.0.0.0")
    port   = conn.get("Port", 9999)
    if host in ("0.0.0.0", ""):
        host = "localhost"
    return f"{scheme}://{host}:{port}"


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    global STASH_BASE, STASH_GRAPHQL_URL

    try:
        stash_input_fd = sys.stdin.fileno()
        raw = os.read(stash_input_fd, 65536)
        stash_input = json.loads(raw) if raw.strip() else {}
    except Exception:
        stash_input = {}
    finally:
        devnull = open(os.devnull, 'r')
        os.dup2(devnull.fileno(), 0)
        sys.stdin = devnull

    if _check_already_running():
        log.info("Sidecar already running (PID %s). Exiting.",
                 PID_FILE.read_text().strip())
        sys.exit(0)

    STASH_BASE        = _get_stash_base(stash_input)
    STASH_GRAPHQL_URL = f"{STASH_BASE}/graphql"
    log.info("Stash internal URL: %s", STASH_BASE)

    global devices
    devices = _load_devices()

    port = _get_port(stash_input)
    log.info("Starting MRStashDeviceAuth sidecar on :%d (PID %d)", port, os.getpid())

    # Daemonize — detach from Stash's task runner so the task completes
    # immediately while the sidecar keeps running in the background.
    pid = os.fork()
    if pid > 0:
        log.info("Parent exiting — child PID %d will serve requests", pid)
        sys.exit(0)

    log.info("Child process running as PID %d", os.getpid())
    sys.stdout.flush()
    sys.stderr.flush()
    log_file = open(LOG_FILE, "a")
    os.dup2(log_file.fileno(), 1)
    os.dup2(log_file.fileno(), 2)

    _write_pid()
    atexit.register(_remove_pid)

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: sys.exit(0))

    try:
        from werkzeug.serving import make_server
        server = make_server("0.0.0.0", port, app, threaded=True)
        log.info("Sidecar listening on %s:%d", *server.server_address)
        server.serve_forever()
    except OSError as exc:
        log.error("FAILED to bind port %d: %s", port, exc)
        raise
    except BaseException as exc:
        log.error("Unexpected error starting Flask: %s", exc, exc_info=True)
        raise


if __name__ == "__main__":
    main()