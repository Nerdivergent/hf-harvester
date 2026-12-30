#!/usr/bin/env python3
"""HF-Harvester — localhost-only Hugging Face file downloader.

Backend: Flask + thread-pool job runner + Hugging Face Hub REST API + requests.
Frontend: single-page HTML/CSS/JS (templates/index.html), no build step.
Live progress: Server-Sent Events (GET /api/jobs/<id>/events).

Binds to 127.0.0.1 by default. Requires Python 3.10+.

Run:  python app.py [--host 127.0.0.1] [--port 8346] [--no-browser]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeout
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import logging

import requests
from flask import Flask, Response, jsonify, request, send_from_directory, stream_with_context

VERSION = "1.2.6"
APP_NAME = "HF-Harvester"
DEFAULT_PORT = 8346
BOUND_PORT = DEFAULT_PORT  # set in main(); used by the Host check
RING_SIZE = 65536   # D9 — raised from 4096; long jobs evict early SSE events within minutes
CHUNK_SIZE = 64 * 1024
# v1.2.2 — stall watchdog. The old STALL_TIMEOUT=30 was defined but never
# referenced anywhere: a worker blocked in an unbounded call (Windows DNS
# resolution happens outside requests' timeout; a sleeping/network destination
# drive blocks file I/O indefinitely; half-open sockets can drip) pinned a
# scheduler slot at "running / 0 B/s" forever with no error surface. The
# watchdog below fails any running job with no recorded activity for
# STALL_LIMIT_SECONDS — retryable, visible in the row and the server console.
STALL_LIMIT_SECONDS = 180.0   # generous: scan cap 60s + probe cap 90s + margin
STALL_CHECK_INTERVAL = 15.0   # watchdog sweep period
SCAN_TIMEOUT = 60   # max seconds for a fresh dest collision scan (v1.2.1)
# v1.2.3 — dest-scan pathology fix: every
# job walked the WHOLE dest folder and sha256'd every file (2 passes per listed
# file, 1 per orphan), fresh=True, no cap, no cache. On a slow drive the scan
# alone ate minutes of the 60 s cap, so EVERY job in the batch died on the same
# timeout — zero downloads. Gate: a 1 GB dest file must scan in <5 s and a
# 12-job batch must scan dest exactly ONCE.
SCAN_CACHE_TTL = 60.0                 # max age of cached scan verdicts; dest fingerprint invalidates earlier
SCAN_HASH_BUDGET_BYTES = 2 * 1024**3  # max dest bytes hashed per scan; beyond => unverifiable
SSE_HEARTBEAT = 15  # seconds between keepalive comments

BASE_DIR = Path(__file__).resolve().parent
TEMPLATES_DIR = BASE_DIR / "templates"
DEFAULT_DEST = BASE_DIR / "downloads"
LOGS_DIR = BASE_DIR / "logs"
SETTINGS_FILE = BASE_DIR / "settings.json"
MANIFEST_FILE = BASE_DIR / "manifest.json"
for _d in (TEMPLATES_DIR, DEFAULT_DEST, LOGS_DIR):
    _d.mkdir(parents=True, exist_ok=True)

LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"
server_logger = logging.getLogger("hfharvester")
server_logger.setLevel(logging.INFO)
server_logger.propagate = False
if not server_logger.handlers:
    _fh = logging.FileHandler(LOGS_DIR / "server.log")
    _fh.setFormatter(logging.Formatter(LOG_FORMAT))
    server_logger.addHandler(_fh)
    _sh = logging.StreamHandler()
    _sh.setFormatter(logging.Formatter(LOG_FORMAT))
    server_logger.addHandler(_sh)


def job_logger(job_id: str) -> logging.Logger:
    logger = logging.getLogger(f"hfharvester.job.{job_id}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        _fh = logging.FileHandler(LOGS_DIR / f"job-{job_id}.log")
        _fh.setFormatter(logging.Formatter(LOG_FORMAT))
        logger.addHandler(_fh)
    return logger

NOW = lambda: datetime.now(timezone.utc)
ISO = lambda: NOW().isoformat()

HF_API = "https://huggingface.co/api"
HF_RESOLVE = "https://huggingface.co"


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
DEFAULT_SETTINGS = {
    "bandwidth_kbps": 0,          # 0 = unlimited
    "retry_delay": 10,            # seconds
    "max_retries": 5,
    "max_concurrent": 3,         # max simultaneous running jobs
    "segments_per_file": 4,      # 1 = single-connection path
    "hf_token": "",
    "default_dest": str(DEFAULT_DEST),
    "browse_allowlist": [],       # empty = legacy root list; set paths to scope /api/browse
    "network_roots": [],          # v1.2.5 — UNC shares / NFS-SMB mount points; additive to the allowlist
}

# Redaction marker shown in place of the real HF token in settings API
# responses. The UI keeps its own client-side copy (localStorage) for auth and
# shows a placeholder when the token is hidden; has_token tells it whether one
# is set at all.
TOKEN_REDACTED = "\n\n****"

_settings_lock = threading.Lock()


_settings_error: str | None = None   # D4 — last settings parse failure (None = healthy)
_settings_error_logged = False


def load_settings() -> dict:
    """Load settings.json, falling back to defaults. D4: a corrupt file used to be
    silently swallowed — the user's bandwidth cap / retry policy / token reverted to
    defaults with no signal. Now the failure is logged once at WARNING and exposed
    via GET /api/settings so the UI can warn the user."""
    global _settings_error, _settings_error_logged
    try:
        with open(SETTINGS_FILE) as f:
            data = json.load(f)
        s = dict(DEFAULT_SETTINGS)
        s.update({k: v for k, v in data.items() if k in s})
        _settings_error = None
        return s
    except Exception as e:
        _settings_error = f"settings.json unreadable or corrupt: {e}"
        if not _settings_error_logged:
            server_logger.warning("settings.json load failed, falling back to defaults: %s", e)
            _settings_error_logged = True
        return dict(DEFAULT_SETTINGS)


def save_settings(s: dict):
    with _settings_lock:
        _atomic_write_text(Path(SETTINGS_FILE), json.dumps(s, indent=2))   # P5/C10 — atomic write


# ---------------------------------------------------------------------------
# Rate limiter (global, app-wide)
# ---------------------------------------------------------------------------
class RateLimiter:
    def __init__(self):
        self._lock = threading.Lock()
        self._bytes = 0
        self._start = time.monotonic()
        self._kbps = None       # N4 — cached bandwidth limit (1s TTL), avoids a settings disk read per chunk
        self._kbps_ts = 0.0

    def wait(self, n_bytes: int, cancel_event=None, abort_events=()):
        now = time.monotonic()   # N4/C5 — cache the settings read instead of a disk hit per chunk
        if self._kbps is None or now - self._kbps_ts > 1.0:
            try:
                self._kbps = float(load_settings().get("bandwidth_kbps", 0) or 0)
            except Exception:
                self._kbps = 0.0
            self._kbps_ts = now
        kbps = self._kbps
        if kbps <= 0:
            # zero limit — no wait; cancellation is checked in the chunk loops
            return
        target_rate = kbps * 1024.0
        with self._lock:
            now = time.monotonic()
            if now - self._start > 1.0:
                self._start = now
                self._bytes = 0
            self._bytes += n_bytes
            target = self._bytes / target_rate
            elapsed = now - self._start
            sleep_for = target - elapsed
        if sleep_for > 0:
            # D2: sleep in bounded slices so BOTH the cancel event and per-job
            # abort events (pause→play transition) can wake a rate-limited
            # worker. Previously only the cancel event was honoured, so the
            # worker could sleep past the caller's join timeout and the queue
            # would spawn a second writer onto the same file.
            deadline = time.monotonic() + sleep_for
            while True:
                if any(ev is not None and ev.is_set() for ev in (cancel_event, *abort_events)):
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                time.sleep(min(0.25, remaining))


APP_LIMITER = RateLimiter()


def get_app_limiter() -> RateLimiter:
    return APP_LIMITER


# ---------------------------------------------------------------------------
# Repo URL parsing
# ---------------------------------------------------------------------------
REPO_RE = re.compile(
    r"^(?:https?://)?(?:www\.)?huggingface\.co/(models|datasets|spaces)/([^/?#]+(?:/[^/?#]+)?)(?:/.*)?$"
)

BROWSER_RE = re.compile(
    r"^(?:https?://)?(?:www\.)?huggingface\.co/([^/?#]+)/([^/?#]+)(?:/.*)?$"
)


def parse_repo_url(url: str) -> tuple[str, str] | None:
    url = (url or "").strip()
    m = REPO_RE.match(url)
    if m:
        repo_type, repo_id = m.group(1), m.group(2)
        return repo_type, repo_id
    m = BROWSER_RE.match(url)
    if m and m.group(1) not in ("models", "datasets", "spaces"):
        return "models", f"{m.group(1)}/{m.group(2)}"
    # B5: legacy single-segment model URL (huggingface.co/<repo> or bare <repo>) -> models type
    m = re.match(r"^(?:https?://)?(?:www\.)?huggingface\.co/([^/?#]+)$", url)
    if m and m.group(1) not in ("models", "datasets", "spaces"):
        return "models", m.group(1)
    if re.match(r"^[^/?#]+$", url) and url not in ("models", "datasets", "spaces"):
        return "models", url
    parts = url.split("/")
    if len(parts) == 2 and all(parts) and "://" not in url and "huggingface.co" not in url:
        return "models", url
    return None


def list_files(repo_type: str, repo_id: str, token: str | None, revision: str = "main") -> list[dict]:
    url = f"{HF_API}/{repo_type}/{repo_id}/tree/{revision}"
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    files = []
    seen = set()
    params = {"recursive": "true", "limit": 1000}
    MAX_PAGES = 200   # D7 — hard cap: 200 x 1000 entries is far beyond any real repo
    pages = 0
    while True:
        pages += 1
        if pages > MAX_PAGES:
            raise RuntimeError(f"list_files exceeded {MAX_PAGES} pages for {repo_type}/{repo_id}")
        r = requests.get(url, headers=headers, params=params, timeout=60)
        if r.status_code != 200:
            raise RuntimeError(f"HF API returned {r.status_code}: {r.text[:300]}")
        data = r.json()
        items = data if isinstance(data, list) else []
        for item in items:
            if item.get("type") == "file":
                path = item.get("path") or item.get("name")
                if path in seen:
                    continue
                seen.add(path)
                files.append({
                    "path": path,
                    "size": item.get("size") or 0,
                    "type": item.get("type"),
                    "blob_id": (item.get("lfs") or {}).get("oid") if isinstance(item.get("lfs"), dict) else (item.get("blobId") or item.get("oid")),
                    "git_oid": item.get("oid"),
                })
        # D7: the end of the listing is "no Link header", NOT "empty page". An
        # empty page with a Link header must be followed, otherwise a transient
        # empty page silently truncates the file list.
        link = r.headers.get("Link", "")
        m = re.search(r'<([^>]+)>;\s*rel="next"', link)
        if not m:
            break
        url = m.group(1)
        params = None
    return files


# ---------------------------------------------------------------------------
# Jobs (one job = one file)
# ---------------------------------------------------------------------------
# Worker-internal control flow — raised when a job is paused (status set by the endpoint).
class _PauseRequested(RuntimeError): pass
class _ReplaceRequested(RuntimeError): pass   # D2 — superseded by a newer worker after a pause→play transition


@dataclass
class Job:
    id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    tab_id: str = ""
    repo_type: str = ""
    repo_id: str = ""
    path: str = ""
    size: int = 0
    dest: str = ""
    token: str | None = None
    status: str = "queued"      # queued|running|paused|waiting_for_decision|done|failed|cancelled
    created: str = field(default_factory=ISO)
    started: str | None = None
    ended: str | None = None
    attempts: int = 0
    error: str | None = None
    bytes_done: int = 0
    blob_id: str | None = None   # F5 — HF blob id (lfs.oid or git oid) from tree API at fetch time
    sha256: str | None = None    # F5 — hex digest of the completed file
    # Collision-fix (spec B1/B2/B4): ownership + decision state
    created_out: bool = False    # did THIS job ever write the dest file? (R6 gate)
    decision: str | None = None  # keep_both | overwrite | ignore, once answered
    collision: list | None = None  # scan results shown in the modal
    skipped: bool = False           # True when the job completed via the identical-file skip path
    priority: int = 0               # F2 (v1.2) — scheduler priority; higher starts first, FIFO tiebreak. UI levels: high=10, normal=0, low=-10
    prescan: dict | None = None     # F3/H — display-only badge verdict stamped at job creation (run_job re-scans fresh)
    last_activity: float = field(default_factory=time.time)  # v1.2.2 — watchdog: last byte / phase / retry progress
    phase: str = ""                 # v1.2.2 — starting|scanning|probing|downloading|retrying|parked
    _gate_exempt: bool = False      # F1 (v1.2) — explicit play under an active pause gate lets THIS job claim a slot; cleared on next pause/retry
    _decision_event: threading.Event = field(default_factory=threading.Event)  # B2 — wakes the parked worker
    _events: deque = field(default_factory=lambda: deque(maxlen=RING_SIZE))
    _seq: int = 0
    _lock: threading.RLock = field(default_factory=threading.RLock)
    _cancel_event: threading.Event = field(default_factory=threading.Event)
    _abort_event: threading.Event = field(default_factory=threading.Event)  # D2 — set on pause→play; old worker exits promptly
    _worker: object = field(default=None)
    _generation: int = 0
    _response: object = field(default=None)
    _slot_freed: bool = False                     # B8 — guard so finally cleanup runs exactly once per thread
    _pre_overwrite_bak: str | None = None         # v1.2.5 fix — path to the renamed old revision (restored on failure, deleted on success)

    def emit(self, evt: dict):
        with self._lock:
            self._seq += 1
            evt = dict(evt)
            evt["seq"] = self._seq
            evt["ts"] = ISO()
            self._events.append(evt)

    def events_since(self, seq: int):
        with self._lock:
            return [e for e in self._events if e["seq"] > seq]


JOBS: dict[str, Job] = {}
JOBS_LOCK = threading.Lock()
SCHED_LOCK = threading.Lock()
SCHED_RUNNING = 0
# F1 (v1.2) — global pause/stop state. EPHEMERAL: never persisted; a server
# restart always comes back unpaused. GLOBAL_PAUSE gates the scheduler for
# every tab; PAUSED_TABS holds tab ids with a page-scoped pause (same effect,
# one tab only). Both are module state, not Job fields.
GLOBAL_PAUSE = False
PAUSED_TABS: set = set()
PRIO_MIN, PRIO_MAX = -10, 10   # F2 (v1.2) — numeric priority range; UI uses 10/0/-10
ACTIVE_MANIFEST = str(MANIFEST_FILE)  # F5 — manifest file used by check/list; set via /api/manifest/load
MANIFEST_LOCK = threading.Lock()
TREE_CACHE_TTL = 300.0            # spec B1 — tree-listing TTL; stale revision never pinned
_TREE_CACHE: dict = {}            # (repo_type, repo_id, token, revision) -> (ts, files)
_TREE_ERRORS: dict = {}           # v1.2.1 — key -> (ts, "ExcType: msg"); last tree-fetch failure per repo
_SCAN_CACHE: dict = {}            # v1.2.3 — (repo_type, repo_id, token, dest fingerprint) -> (ts, results)
_SCAN_CACHE_LOCK = threading.Lock()
_HASH_CACHE: dict = {}            # v1.2.3 — (path, size, mtime_ns) -> sha256 hex; invalidated by any write
_HASH_CACHE_LOCK = threading.Lock()
_HASH_CACHE_MAX = 4096            # v1.2.3 — bounded; oldest entries evicted on overflow


def _start_next_jobs():
    global SCHED_RUNNING
    with SCHED_LOCK:
        # F1 — global pause gates the scheduler: no queued job may start,
        # EXCEPT one explicitly played while the gate was up (_gate_exempt,
        # set by _play_job) — the user's per-row Play is authoritative for
        # that job; every other queued job stays held.
        if GLOBAL_PAUSE:
            with JOBS_LOCK:
                _exempt = any(j.status == "queued" and j._gate_exempt for j in JOBS.values())
            if not _exempt:
                return
        limit = max(1, int(load_settings().get("max_concurrent") or 3))
        while SCHED_RUNNING < limit:
            with JOBS_LOCK:
                candidates = [j for j in JOBS.values()
                              if j.status == "queued"
                              and (j.tab_id not in PAUSED_TABS or j._gate_exempt)]
            if not candidates:
                break
            # F2 — priority first (higher starts first), FIFO by created as tiebreak.
            # Re-prioritizing queued jobs takes effect at the next slot decision;
            # running jobs are NEVER preempted.
            candidates.sort(key=lambda j: (-j.priority, j.created))
            j = candidates[0]
            with j._lock:
                if j.status != "queued" or j._cancel_event.is_set():
                    continue   # P4 — re-check cancel before claiming the slot
                SCHED_RUNNING += 1
                j.status = "running"
                _touch(j, "starting")   # v1.2.2 — watchdog clock starts at spawn
            t = threading.Thread(target=run_job, args=(j.id,), daemon=True)
            j._worker = t
            t.start()
            j.emit({"type": "status", "status": "running"})


def _finish_slot(job=None, expected_generation=None) -> None:
    global SCHED_RUNNING
    if job is not None:
        resp = job._response   # C2 — close the socket on every exit path (cancel already does this pattern)
        job._response = None
        if resp is not None:
            try: resp.close()
            except Exception: pass
    if job is not None and (job._slot_freed or (expected_generation is not None and job._generation != expected_generation)):
        return
    with SCHED_LOCK:
        if SCHED_RUNNING > 0:
            SCHED_RUNNING -= 1
    if job is not None:
        job._slot_freed = True
    _start_next_jobs()


def _sanitize_relpath(path: str) -> str | None:
    """v1.2.4 — normalize a repo-relative path for local filesystem use.

    HF tree paths are POSIX relative paths ("sub/dir/model.safetensors"), but
    be defensive about anything that reaches the disk: absolute prefixes
    (leading "/", Windows drive segments like "C:") are stripped, "." / empty
    segments are dropped, and ".." segments are removed — a path that would
    escape dest is CONTAINED, never traversed. Returns the sanitized relative
    path in POSIX form, or None when nothing survives (caller falls back to
    "download.bin").
    """
    if not path:
        return None
    parts = []
    for seg in str(path).split("/"):
        if seg in ("", "."):
            continue
        if seg == "..":
            continue                      # contained, not traversed (safety)
        if len(seg) == 2 and seg[1] == ":" and seg[0].isalpha():
            continue                      # "C:" drive segment — would win an absolute join on Windows
        parts.append(seg)
    return "/".join(parts) if parts else None


def _out_path(dest: str, path: str) -> Path | None:
    """v1.2.4 — resolve a repo file path to its local dest path, PRESERVING the
    repo's directory structure (matches huggingface_hub.snapshot_download):
    "sub/dir/model.safetensors" -> <dest>/sub/dir/model.safetensors. The
    relative path is sanitized first (see _sanitize_relpath) so ".." / absolute
    prefixes can never escape dest. Root-level files land directly under dest
    (unchanged). Empty/unusable path -> <dest>/download.bin."""
    try:
        rel = _sanitize_relpath(path)
        if rel is None:
            return Path(dest) / "download.bin"
        return Path(dest, *rel.split("/"))
    except Exception:
        return None


def _duplicate_error(blocker: Job, op: Path | None) -> str:
    """P3/K2 — actionable duplicate-of-active-job error (v1.1.4 dup-guard bug).

    The bare ``duplicate of <id> (same dest path)`` told the user nothing: no
    resolved path, no blocker file/status, no way out. The message now carries
    the resolved dest path, the blocker's repo file, its live status, and
    concrete guidance (wait/cancel, or choose a different destination)."""
    dest = str(op) if op is not None else "?"
    return (
        f"duplicate of active job {blocker.id}: it is downloading "
        f"{blocker.repo_type}/{blocker.repo_id} file '{blocker.path}' to {dest} "
        f"(status: {blocker.status}). Wait for it to finish or cancel it "
        f"(POST /api/jobs/{blocker.id}/cancel), or choose a different destination."
    )


def create_job(**kwargs) -> Job:
    j = Job(**kwargs)
    # P3 — reject/merge jobs targeting the same resolved out_path while active or recorded
    op = _out_path(j.dest, j.path) if j.dest and j.path else None
    with JOBS_LOCK:
        for other in JOBS.values():
            if other is not j and other.status not in ("done", "failed", "cancelled"):
                o = _out_path(other.dest, other.path)
                if op is not None and o == op:
                    j.status = "failed"; j.error = _duplicate_error(other, op)
                    JOBS[j.id] = j
                    j.emit({"type": "file_failed", "error": j.error})   # K3 — terminal event so SSE subscribers close cleanly
                    return j
        JOBS[j.id] = j
    return j


def free_space_warning(dest: str, required_bytes: int) -> dict | None:
    """D — free-space pre-check (spec item D, warn-only).

    Compares the total bytes about to be written against the free space on the
    destination disk (shutil.disk_usage). Warn-only: the caller surfaces the
    warning but never blocks the download — a TOCTOU race between check and
    write is acceptable for a warning. Returns None when there is enough room
    (or the check could not be performed).
    """
    if required_bytes is None or required_bytes <= 0:
        return None
    try:
        free = shutil.disk_usage(dest).free
    except OSError:
        # dest missing/unreadable: stay silent rather than guess.
        return None
    if required_bytes > free:
        return {
            "required": int(required_bytes),
            "free": int(free),
            "shortfall": int(required_bytes - free),
        }
    return None


def get_job(job_id: str) -> Job | None:
    with JOBS_LOCK:
        return JOBS.get(job_id)


def cancel_job(job_id: str) -> bool:
    global SCHED_RUNNING
    j = get_job(job_id)
    if not j:
        return False
    with j._lock:
        j._cancel_event.set()
        resp = j._response
    if resp is not None:
        try:
            resp.close()
        except Exception:
            pass
    if j.status in ("queued", "running", "paused", "waiting_for_decision"):
        # BUG-1 fix (v1.2.1): a job holding a scheduler slot (running or
        # parked on collision) must release it NOW, not wait for the worker
        # thread to wake from its 0.5 s decision-loop sleep. Without this,
        # SCHED_RUNNING stays elevated for up to 0.5 s and the scheduler
        # silently stalls — the "stops downloading completely" bug.
        if j.status in ("running", "waiting_for_decision") and not j._slot_freed:
            with SCHED_LOCK:
                if SCHED_RUNNING > 0:
                    SCHED_RUNNING -= 1
            j._slot_freed = True
        j.status = "cancelled"
        j.ended = ISO()
        # K5 — cancel means cancel: clean up this job's partial + sidecar (worker-owned cleanup only runs for running jobs; paused/queued jobs need it here)
        # B4 — only ever unlink the file THIS job created; a pre-existing user file
        # survives cancellation unless the user explicitly chose overwrite.
        try:
            if j.dest and j.path and j.created_out:
                # v1.2.4 — resolve through _out_path so the cleanup targets the
                # SAME (now nested) path the worker writes; the old basename
                # join would have missed dest/sub/file and orphaned the partial.
                out_path = _out_path(j.dest, j.path)
                if out_path is not None:
                    out_path.unlink(missing_ok=True)
                    _remove_sidecar(_sidecar_path(out_path))
        except Exception: pass
        j.emit({"type": "done", "status": "cancelled"})
    _start_next_jobs()   # B8 — refill slots freed by cancellation (paused/queued threads may already be dead)
    return True


# ---------------------------------------------------------------------------
# F1 (v1.2) — global / page-scoped pause & stop helpers
# ---------------------------------------------------------------------------
def _scope_jobs(tab: str | None) -> list:
    """Jobs in scope: one tab when `tab` is given, everything otherwise."""
    with JOBS_LOCK:
        jobs = list(JOBS.values())
    if tab:
        jobs = [j for j in jobs if j.tab_id == tab]
    return jobs


def _pause_job_internal(j) -> bool:
    """Pause one running job via the EXISTING per-job pause path (same status
    transition + `paused` event as POST /api/jobs/<id>/pause). Transfers
    suspend at the next 64 KB chunk boundary; resumable; progress kept."""
    with j._lock:
        if j.status == "running":
            j.status = "paused"
            j._gate_exempt = False   # F1 — a fresh pause re-subjects the job to the gate; the exemption was for the played run only
            j.emit({"type": "paused"})
            return True
    return False


def _play_job(j) -> tuple[bool, str | None]:
    """Resume one paused job. Extracted verbatim from api_job_play so the
    per-job endpoint, global resume and page resume share ONE implementation
    (D2 abort/join dance included). Returns (ok, error)."""
    old = j._worker
    if old and old.is_alive():
        # D2 — signal the paused worker to abort BEFORE joining. A rate-limited
        # worker sleeping in limiter.wait previously slept past the join timeout,
        # and the queue then spawned a second writer onto the same file + sidecar.
        j._abort_event.set()
        old.join(timeout=70)   # P4 — never let the new worker overlap the paused one's tail
        if old.is_alive():
            # Still stuck (e.g. blocked in a network read with no data flowing);
            # refuse the transition rather than double-write. Leave the abort
            # flag SET so the old worker exits on its next limiter slice —
            # clearing it here would let it resume writing to the file.
            return False, "previous worker still exiting — try again"
        j._abort_event.clear()
    # E2 — clear the abort flag unconditionally on the re-queue path (see api_job_play).
    j._abort_event.clear()
    with j._lock:
        resp = j._response
    if resp is not None:       # C2 — close stale response before re-queueing
        try: resp.close()
        except Exception: pass
    with j._lock:
        if j.status != "paused":
            return False, f"job not paused (status={j.status})"
        j._generation += 1    # P4 — old worker's finish must not free the new slot
        j._cancel_event = threading.Event()   # fresh cancel event for the re-queued run
        j._response = None
        j._slot_freed = False   # B8 fix — re-queueing must reset the slot guard
        j.status = "queued"
        # F1 (v1.2) — an explicit play under an ACTIVE gate (global pause or
        # this page's pause) exempts THIS job so it claims the next free slot
        # while other queued jobs stay held. resume-all lifts the gate BEFORE
        # playing, so it never needs the exemption. Cleared on next pause/retry.
        if GLOBAL_PAUSE or (j.tab_id and j.tab_id in PAUSED_TABS):
            j._gate_exempt = True
        j.emit({"type": "resumed", "status": "queued"})
    _start_next_jobs()
    return True, None


def _sidecar_path(out_path: Path) -> Path:
    return Path(str(out_path) + ".hfseg.json")


def _atomic_write_text(sp: Path, text: str) -> None:
    tmp = sp.with_name(f"{sp.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    try:
        tmp.write_text(text)
        os.replace(tmp, sp)
    except Exception as e:
        server_logger.warning("atomic write failed for %s: %s", sp, e)
        try: tmp.unlink()
        except Exception: pass


def _load_sidecar(sp: Path, size: int, n_segments: int, identity: dict | None = None) -> dict | None:
    try:
        data = json.loads(sp.read_text())
        segs = data.get("segments") if isinstance(data, dict) else None
        if not isinstance(segs, list) or len(segs) != n_segments:
            return None
        ok = True
        for s in segs:
            st, en = int(s.get("start", -1)), int(s.get("end", -1))
            bd = int(s.get("bytes_done", 0))
            if st < 0 or en <= st or not (0 <= bd <= en - st):
                ok = False; break
        if data.get("size") != size or not ok:
            return None
        # P1 — identity check: sidecar must belong to the same repo/path it is read for
        if identity is not None and isinstance(data, dict):
            for k in ("repo_type", "repo_id", "path"):
                if data.get(k) != identity.get(k):
                    return None
            # D1 — blob id is part of the identity key when this job actually knows
            # it. When the tree lookup failed (offline / transient) blob_id is None
            # and we fall back to repo+path+size, which still rules out cross-repo
            # conflation — we just can't pin a specific revision.
            if identity.get("blob_id") and data.get("blob_id") != identity["blob_id"]:
                return None
        return {"segments": [{"start": int(s["start"]), "end": int(s["end"]), "bytes_done": int(s["bytes_done"])} for s in segs]}
    except Exception:
        return None


def _save_sidecar(sp: Path, size: int, segments: list, identity: dict | None = None) -> None:
    try:
        payload = {"size": size, "segments": segments}
        if identity is not None:
            for k in ("repo_type", "repo_id", "path", "blob_id"):
                if k in identity:
                    payload[k] = identity.get(k)
        _atomic_write_text(sp, json.dumps(payload))
    except Exception as e:
        server_logger.warning("sidecar write failed: %s", e)


def _remove_sidecar(sp: Path) -> None:
    try:
        sp.unlink()
    except Exception:
        pass


def _file_sha256(p: Path) -> str | None:
    h = hashlib.sha256()
    try:
        with open(p, "rb") as f:
            while True:
                chunk = f.read(CHUNK_SIZE)
                if not chunk:
                    break
                h.update(chunk)
    except Exception:
        return None
    return h.hexdigest()


def _file_sha256_cached(p: Path) -> str | None:
    """v1.2.3 — `_file_sha256` with a (path, size, mtime_ns) result cache.

    A dest file whose size and mtime are unchanged hashes to the same value, so
    the repeated passes that made every job walk and re-hash the whole dest are
    free after the first scan. Any write to the file invalidates the entry.
    Budget accounting (SCAN_HASH_BUDGET_BYTES) is done by the caller, not here.
    """
    try:
        st = p.stat()
    except OSError:
        return None
    key = (str(p), st.st_size, st.st_mtime_ns)
    with _HASH_CACHE_LOCK:
        if key in _HASH_CACHE:
            return _HASH_CACHE[key]
        if len(_HASH_CACHE) >= _HASH_CACHE_MAX:
            oldest = next(iter(_HASH_CACHE))
            del _HASH_CACHE[oldest]
    sha = _file_sha256(p)
    with _HASH_CACHE_LOCK:
        _HASH_CACHE[key] = sha
    return sha


def captured_sha_for(repo_type: str, repo_id: str, path: str) -> str | None:
    """Captured download truth: the sha256 recorded in the manifest for this
    (repo_type, repo_id, path) at the time of the last completed download.

    Policy: the sha256
    published on the page is the source of truth at download time and is what
    every local copy is checked against. Non-LFS files publish no sha256 —
    identity then falls back to captured download truth, the sha256 of the
    completed download bytes. Never git-blob sha1.
    """
    best = None
    for e in load_manifest():
        if (e.get("repo_type"), e.get("repo_id"), e.get("path")) == (repo_type, repo_id, path):
            # §2.1 step 3 (fix-direction correction): steps 1+2 alone do
            # NOT fix the poisoning — read only current/non-versioned records.
            # Without this filter the last rp-match (a versioned record carrying
            # the OLD sha) wins and poisons the captured truth, false-parking
            # every subsequent run of unchanged non-LFS content.
            if e.get("versioned") or e.get("version", 1) != 1 or e.get("current") is False:
                continue
            s = e.get("sha256")
            if isinstance(s, str) and len(s) == 64:
                best = s   # last record wins (manifest order)
    return best


def _expected_sha(entry: dict) -> str | None:
    """Upstream identity hash for a repo file: the page-published sha256.

    Files with no published sha256 (non-LFS) get their identity from captured
    download truth via captured_sha_for() at the comparison site — never
    git-blob sha1.
    """
    blob = entry.get("blob_id")
    if blob and len(blob) == 64:
        return blob
    return None


def _match_expected(p: Path, expected: str | None, sha: str | None = None) -> bool | None:
    """True/False if `p` matches the upstream identity hash; None if unknown.

    The identity hash is always a sha256 (page-published or captured); the
    git-blob-sha1 comparison branch was removed with the sha1 fallback.

    v1.2.3 — `sha` lets the caller pass a hash it already computed (from the
    collision scan) so the same file is never hashed twice per scan; without it
    this re-reads the file and would double the scan's dest I/O.
    """
    if not expected:
        return None
    try:
        if len(expected) == 64:
            if sha is None:
                sha = _file_sha256(p)
            return sha == expected if sha else None
    except Exception:
        return None
    return None


def _dest_fingerprint(dest: Path) -> tuple:
    """v1.2.3 — stable identity of a dest dir's contents for scan caching.

    (relpath, size, mtime_ns) of every file, RECURSIVELY, sorted. Any add,
    removal, write or touch changes the fingerprint and invalidates cached
    scan verdicts. v1.2.4: the walk is recursive — downloads now preserve repo
    paths, so job files live in nested dirs and a top-level-only fingerprint
    would miss every write below dest root (stale cached verdicts, wrong
    skip/park decisions). (The v1.2.3 top-level-only walk was correct only
    because downloads flattened repo paths to dest basenames.)
    """
    entries: list[tuple] = []
    try:
        for root, _dirs, fnames in os.walk(dest):
            for fn in fnames:
                p = Path(root) / fn
                try:
                    st = p.stat()
                except OSError:
                    continue
                try:
                    rel = str(p.relative_to(dest))
                except ValueError:
                    rel = p.name
                entries.append((rel, st.st_size, st.st_mtime_ns))
    except OSError:
        return ()
    return tuple(sorted(entries))


def _versioned_name(name: str, n: int) -> str:
    """name.ext -> name.vN.ext for the versioned-coexistence scheme (spec B3)."""
    stem, dot, ext = name.rpartition(".")
    if not dot:
        return f"{name}.v{n}"
    return f"{stem}.v{n}{dot}{ext}"


def get_tree_files(repo_type: str, repo_id: str, token: str | None = None, revision: str = "main",
                   fresh: bool = False) -> list[dict]:
    """Cached HF tree listing (spec B1): ONE list_files call per repo, reused
    across every job in a batch. TTL-guarded so a long-running queue doesn't
    pin a stale revision; a failed lookup is NOT cached (retried next time).
    `fresh=True` bypasses and invalidates the cache — used at each job start so
    the collision gate always classifies against the CURRENT upstream revision."""
    key = (repo_type, repo_id, token or "", revision)
    now = time.time()
    hit = _TREE_CACHE.get(key)
    if not fresh and hit and (now - hit[0]) < TREE_CACHE_TTL:
        return hit[1]
    _TREE_CACHE.pop(key, None)
    try:
        files = list_files(repo_type, repo_id, token=token) or []
    except Exception as e:
        # v1.2.1 — a failed lookup used to be invisible (silent [] → every file
        # "unverifiable" → mass-park, the v1.2 head-of-line stall). Record it so
        # scan_dest_collisions can fail retryably instead of guessing.
        _TREE_ERRORS[key] = (now, f"{type(e).__name__}: {e}")
        return []
    _TREE_ERRORS.pop(key, None)
    _TREE_CACHE[key] = (now, files)
    return files


def scan_dest_collisions(repo_type: str, repo_id: str, files: list[str] | None, dest: str,
                         token: str | None = None, fresh: bool = False) -> list[dict]:
    """Classify the destination dir against the upstream tree listing (spec B1).

    Per repo file: `missing` | `identical` | `collision` | `unverifiable`.
    Identical files carry `precheck_skip=True` — run_job takes the no-write skip
    path. Plus `orphan`:
    dest files not covered by this job's repo selection — retained, reported,
    validated against a known sha256 where available, never deleted (unconditional).

    `unverifiable` means the upstream identity hash could not be obtained (tree
    unreachable / missing from listing) so a byte-exact compare is impossible;
    the caller must surface a decision popup rather than guess.

    v1.2.3 — dest-scan perf gate (measured on a 1 GB dest file,
    KB-scale .gitattributes job dying on the same 60 s timeout as the 15 GB
    GGUF jobs): verdicts are cached per (repo, token, dest fingerprint) for
    SCAN_CACHE_TTL, so a 12-job batch scans the dest once; hashing is capped
    at SCAN_HASH_BUDGET_BYTES.  The cached verdicts are FILES-INDEPENDENT
    (the dest walk classifies every dest file against the tree regardless of
    which job's selection is passed).  The `orphan` re-classification —
    "in the tree but not in this job's selection" — is a DISPLAY-level tag
    applied per call on copies of the cached verdicts, never written back, so
    a scan cached for files=[A] never leaks its orphan tagging into a later
    scan for files=[B].  That leak was the t08/t30 regression: park1.bin was
    served `orphan` from a sibling job's scan and fell through the park gate
    to download and fail.
    """
    dest = Path(dest)
    fp = _dest_fingerprint(dest)
    key = (repo_type, repo_id, token or "", fp)
    now = time.time()
    with _SCAN_CACHE_LOCK:
        hit = _SCAN_CACHE.get(key)
        if hit is not None and (now - hit[0]) < SCAN_CACHE_TTL and not fresh:
            core = hit[1]
        else:
            core = None
    if core is None:
        core = _scan_dest_uncached(repo_type, repo_id, files, dest, token, True)  # ty: ignore[invalid-argument-type] — `dest` is a Path after the reassignment above; ty does not narrow reassigned params
        with _SCAN_CACHE_LOCK:
            _SCAN_CACHE[key] = (now, core)
            while len(_SCAN_CACHE) > 64:
                oldest = min(_SCAN_CACHE, key=lambda k: _SCAN_CACHE[k][0])
                del _SCAN_CACHE[oldest]
    # Per-call orphan re-classification (R6: retained + reported, never
    # deleted).  Applied to COPIES so the cached core verdicts are never
    # mutated — a verdict cached for one job's selection must not bleed into
    # another job's scan.  v1.2.4 — matched on PRESERVED repo-relative paths
    # (the v1.2 basename matching existed only because downloads flattened
    # paths; see _scan_dest_uncached).
    wanted_paths = {_sanitize_relpath(w) or w for w in files} if files is not None else None
    if wanted_paths is None:
        return core
    results = []
    for r in core:
        r = dict(r)
        if r["path"] not in wanted_paths and r["kind"] in ("collision", "identical", "unverifiable"):
            r["kind"] = "orphan"
            r["orphan"] = True
        results.append(r)
    return results


def _scan_dest_uncached(repo_type: str, repo_id: str, files: list[str] | None,
                        dest: Path, token: str | None, fresh: bool) -> list[dict]:
    # v1.2.3 — always fetch the CURRENT tree (fresh=True).  The `fresh` flag
    # governs the SCAN CACHE only; the tree must never be stale across tests
    # or across batch jobs.  A stale tree classifies files against the wrong
    # upstream revision (the t03/t08/t30/t40 regression root cause).
    tree = get_tree_files(repo_type, repo_id, token, fresh=True)
    # v1.2.1 — a tree-fetch failure must never masquerade as an "empty listing":
    # silently returning [] here parks EVERY file as unverifiable (mass-park →
    # scheduler head-of-line block, lethal at max_concurrent=1). Failed lookups
    # record an error marker and are never cached, so `not tree` + marker means
    # the API is unreachable → raise a retryable error instead of guessing.
    # (A legitimately empty repo carries no marker and classifies as before.)
    if not tree:
        _terr = _TREE_ERRORS.get((repo_type, repo_id, token or "", "main"))
        if _terr:
            raise RuntimeError(
                f"HF tree API unreachable ({_terr[1]}) — cannot verify files "
                f"already at the destination; retry when the API responds")
    by_path: dict[str, list[dict]] = {}
    for f in tree:
        p = f.get("path")
        if p:
            by_path.setdefault(_sanitize_relpath(p) or p, []).append(f)
    # v1.2 merge hardening (ported from Track B t33) matched the selection on
    # BASENAMES because downloads flattened repo paths to dest basenames.
    # v1.2.4 — downloads PRESERVE repo paths (dest/<repo-path>), so matching
    # is on the preserved relative path: a selection of "sub/a.bin" covers
    # exactly dest/sub/a.bin and nothing else. Basename matching under
    # preservation would invert the old silent-overwrite risk — a root-level
    # user file "a.bin" would vouch for a nested repo file "sub/a.bin".
    results: list[dict] = []
    covered_paths: set[str] = set()
    budget = {"hashed": 0}   # v1.2.3 — dest bytes hashed in THIS scan; SCAN_HASH_BUDGET_BYTES cap

    def _classify(entry: dict | None, rel: str, out: Path) -> dict:
        # v1.2.4 — rel = repo-relative path (the result's "path", matched
        # against job.path); "name" stays the basename for display/tests.
        name = rel.rsplit("/", 1)[-1]
        expected = _expected_sha(entry) if entry else None
        if expected is None and entry:
            # Policy: no published sha256 → captured
            # download truth (sha256 of the last completed download).
            expected = captured_sha_for(repo_type, repo_id, entry.get("path") or rel)
        r = {"path": (entry or {}).get("path") or rel, "name": name, "kind": "missing",
               "verified": bool(expected), "size": (entry or {}).get("size"),
               "local_sha": None, "expected_sha": expected}
        if out.exists():
            try:
                st = out.stat()
                r["local_size"] = st.st_size
                r["mtime"] = int(st.st_mtime)
            except Exception:
                st = None
            if st is not None:
                exp_size = (entry or {}).get("size")
                # v1.2.3 gate 1 — size mismatch ⇒ not the same file. A sha256
                # identity implies equal length, so the two full-file hash
                # passes that made every job grind the whole dest are skipped.
                if exp_size is not None and st.st_size != exp_size:
                    r["kind"] = "collision" if expected else "unverifiable"
                    r["verified"] = bool(expected)
                else:
                    # v1.2.3 gate 2 — the manifest's captured download truth
                    # vouches for the existing bytes as identical — the manifest
                    # policy: sha256 of the completed download is the identity
                    # source of truth. Trust it; no hash pass.
                    cap = captured_sha_for(repo_type, repo_id, (entry or {}).get("path") or rel)
                    vr = _vouch_record(repo_type, repo_id, (entry or {}).get("path") or rel, st.st_size)
                    if cap and cap == expected and vr is not None:
                        r["kind"] = "identical"
                        r["precheck_skip"] = True
                        r["local_sha"] = cap
                    elif budget["hashed"] >= SCAN_HASH_BUDGET_BYTES:
                        # v1.2.3 gate 3 — hash budget exhausted; classify the
                        # rest as unverifiable instead of hashing them all.
                        r["kind"] = "unverifiable"
                        r["verified"] = False
                    else:
                        local_sha = _file_sha256_cached(out)
                        budget["hashed"] += st.st_size
                        r["local_sha"] = local_sha
                        matched = _match_expected(out, expected, sha=local_sha)
                        if matched is None:
                            r["kind"] = "unverifiable"
                            r["verified"] = False
                        elif matched:
                            r["kind"] = "identical"
                            r["precheck_skip"] = True
                        else:
                            r["kind"] = "collision"
        return r

    # v1.2.4 — RECURSIVE dest walk: downloads preserve repo paths, so job
    # files live in nested dirs. Files and dirs are sorted for a deterministic
    # walk order (the hash-budget gate consumes verdicts in this order).
    if dest.exists():
        for root, dirs, fnames in os.walk(dest):
            dirs.sort()
            for fn in sorted(fnames):
                p = Path(root) / fn
                if not p.is_file():
                    continue
                try:
                    rel = p.relative_to(dest).as_posix()
                except ValueError:
                    rel = fn
                cands = by_path.get(rel, [])
                if not cands:
                    # In dest but in no repo listing at all — orphan: retained, reported,
                    # never deleted (unconditional). v1.2.4 note: legacy FLAT
                    # downloads of nested repo files land here (their preserved
                    # path is no longer the basename) — retained as orphans,
                    # never deleted; re-download creates the nested copy.
                    sha = None
                    if budget["hashed"] < SCAN_HASH_BUDGET_BYTES:
                        try:
                            sha = _file_sha256_cached(p)
                            budget["hashed"] += p.stat().st_size
                        except OSError:
                            pass
                    results.append({"path": rel, "name": fn, "kind": "orphan",
                                    "orphan": True, "verified": False,
                                    "local_sha": sha})
                    continue
                for entry in cands:
                    r = _classify(entry, rel, p)
                    covered_paths.add(rel)
                    results.append(r)

    # files the listing expects but are not on disk: missing
    if files is None:
        files = sorted(covered_paths)
    for f in files:
        rel = _sanitize_relpath(f) or f
        if rel in covered_paths:
            continue
        entry = next((e for e in tree if e.get("path") == f), None)
        results.append(_classify(entry, f, Path(dest, *rel.split("/"))))
    return results


def _vouch_record(repo_type: str, repo_id: str, path: str, size: int) -> dict | None:
    """Current, non-versioned v1 manifest record for (repo, path) whose recorded
    size equals `size`. Companion to captured_sha_for(): a vouch is only trusted
    when the record's size matches what is on disk, so a record from a different
    revision or a partial download cannot vouch a live file."""
    for e in load_manifest():
        if (e.get("repo_type"), e.get("repo_id"), e.get("path")) == (repo_type, repo_id, path) \
                and int(e.get("size") or 0) == size \
                and not e.get("versioned") and e.get("version", 1) == 1 and e.get("current") is not False:
            return e
    return None


def collision_for_job(job, scan_results: list[dict]) -> dict | None:
    """Pick the scan result for this job's own file (None when clean/missing).

    A file can appear under several kinds at once — e.g. `orphan` from the dest
    scan plus `unverifiable` from the expected-files loop when the upstream tree
    is unreachable (offline). The most severe actionable kind wins: a real
    collision first, then unverifiable. `orphan` alone never parks (R6:
    orphans are surfaced in the scan report, never deleted).
    """
    kinds = [r for r in scan_results if r.get("path") == job.path]
    for r in kinds:
        if r.get("kind") == "collision":
            return r
    for r in kinds:
        if r.get("kind") == "unverifiable":
            return r
    return None


# F3 (v1.2) — badge verdict selection. Severity order: collision >
# unverifiable > identical > missing. Orphans never badge (R6: reported,
# never actioned).
_VERDICT_SEVERITY = {"collision": 0, "unverifiable": 1, "identical": 2, "missing": 3}


def _worst_verdict(rows: list[dict]) -> dict | None:
    rows = [r for r in rows if not r.get("orphan")]
    if not rows:
        return None
    return min(rows, key=lambda r: _VERDICT_SEVERITY.get(r.get("kind"), 9))


def _prescan_badge(scan: list[dict], path: str) -> dict | None:
    """Most severe actionable verdict for a path — F3/H badge source.

    Display-only: the UI renders a badge from this at queue time; run_job
    still re-scans fresh at start and the R3 skip / B2 park gates are the
    authoritative behaviour."""
    return _worst_verdict([r for r in scan if r.get("path") == path])


def _stamp_prescans(repo_type: str, repo_id: str, paths: list[str], dest: str,
                    token: str | None, created: list) -> None:
    """F3/H — stamp each freshly created job with a display-only dest verdict
    in a BACKGROUND thread. Display-only by design: a failing or slow scan can
    never block job creation or download start (run_job re-scans fresh and the
    R3/B2 gates are authoritative). Deviation from the unmerged H-A patch:
    H-A stamped synchronously inside POST /api/jobs, which would block the
    response on a full dest hash (minutes on a large dest folder); the badge
    is non-authoritative, so async stamping + the 5 s job reconciler is the
    honest trade."""
    try:
        scan = scan_dest_collisions(repo_type, repo_id, paths, dest, token)
        for j in created:
            j.prescan = _prescan_badge(scan, j.path)
    except Exception:
        pass   # badge data must never affect jobs


def next_manifest_version(repo_type: str, repo_id: str, path: str) -> int:
    """Highest existing version for this (repo, path) + 1 (spec B3 dedupe)."""
    highest = 1
    for e in load_manifest():
        if (e.get("repo_type"), e.get("repo_id"), e.get("path")) == (repo_type, repo_id, path):
            v = e.get("version", 1)
            try:
                v = int(v)
            except (TypeError, ValueError):
                v = 1
            highest = max(highest, v)
    return highest + 1


def _truncate_to(p: Path, n: int) -> None:
    """D1 — cut a resumed file back to the byte count the sidecar vouches for.

    A paused download can leave more bytes on disk than the sidecar records
    (e.g. a crash between writing bytes and persisting the sidecar). Trusting
    the sidecar means trusting its count, not the raw file size.
    """
    try:
        with open(p, "r+b") as f:
            f.truncate(n)
    except Exception:
        pass


def _retry_backoff(base_delay: float, attempt: int) -> float:
    """Gap 3 — cancel-aware backoff between retries, honoring the retry_delay setting.

    Previously the backoff was a hardcoded `min(2**(attempt-1), 8)` that never read
    retry_delay. The setting is now the base delay; growth is exponential and capped
    so a bad value can't stall a job indefinitely.
    """
    try:
        base = max(float(base_delay), 1.0)
    except (TypeError, ValueError):
        base = 1.0
    return min(base * (2 ** max(0, attempt - 1)), 60.0)


def _resume_bytes(out_path: Path, expected: int, identity: dict, log) -> int:
    """D1 — how many bytes of a pre-existing on-disk file we can positively

    A partial file is vouched for only by a sidecar written by this repo whose
    identity and size match; a completed file only by a manifest record whose
    recorded sha256 matches the bytes actually on disk. Anything else is
    unverified and reported as 0, so the caller re-downloads from scratch
    instead of resuming from a stale cross-repo file of the same size.
    """
    try:
        if not out_path.exists() or expected <= 0:
            return 0
        disk = out_path.stat().st_size
        if disk <= 0:
            return 0
        if disk < expected:
            loaded = _load_sidecar(_sidecar_path(out_path), expected, 1, identity)
            if loaded is None:
                return 0
            done = int(loaded["segments"][0].get("bytes_done") or 0)
            return max(0, min(done, disk))
        for e in load_manifest():
            if (e.get("repo_type"), e.get("repo_id"), e.get("path"), e.get("version", 1)) == (
                    identity.get("repo_type"), identity.get("repo_id"), identity.get("path"), 1):
                if int(e.get("size") or 0) != expected:
                    return 0
                sha = _file_sha256(out_path)
                return expected if sha and sha == e.get("sha256") else 0
        return 0
    except Exception as e:
        log.warning("resume-state lookup failed (treating on-disk file as unverified): %s", e)
        return 0


def _segment_ranges(size: int, n: int) -> list[tuple[int, int]]:
    """Contiguous byte ranges for a file of size `size` split into at most n parts."""
    if size <= 0 or n < 2:
        return [(0, max(int(size), 1))]
    chunk = (int(size) + n - 1) // n
    ranges = []
    for i in range(n):
        st = i * chunk
        en = min(st + chunk, int(size))
        if st < en:
            ranges.append((st, en))
    return ranges or [(0, int(size))]


def _touch(job: "Job", phase: str | None = None) -> None:
    """v1.2.2 — record worker activity for the stall watchdog."""
    job.last_activity = time.time()
    if phase:
        job.phase = phase


def run_job(job_id: str) -> None:
    job = get_job(job_id)
    if not job:
        return
    with job._lock:   # C19 — record when the worker actually started (not at creation time)
        job.started = ISO()
    _touch(job, "starting")   # v1.2.2
    try:
        gen = job._generation

        log = job_logger(job_id)
        log.info("started repo=%s/%s path=%s dest=%s", job.repo_type, job.repo_id, job.path, job.dest)

        settings = load_settings() or {}
        max_retries = int(settings.get("max_retries", DEFAULT_SETTINGS["max_retries"]))   # align fallback with default (item 11)
        segments_per = int(settings.get("segments_per_file", 4) or 1)
        retry_delay = float(settings.get("retry_delay", DEFAULT_SETTINGS["retry_delay"]) or 0)   # gap 3 — was read but never used
        token = job.token or settings.get("hf_token") or None
        headers = {"User-Agent": f"HF-Harvester/{VERSION}"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        limiter = get_app_limiter()

        # v1.2.4 — out_path PRESERVES the repo-relative path (same resolver the
        # create_job dedup guard uses, so guard and write can never disagree);
        # intermediate directories are created below.
        out_path = _out_path(job.dest, job.path)
        if out_path is None:
            job.status = "failed"; job.error = f"invalid dest/path ({job.dest!r}, {job.path!r})"
            job.emit({"type": "file_failed", "error": job.error})
            return _finish_slot(job, gen)
        sidecar_path = _sidecar_path(out_path)
        def _cancel_cleanup() -> None:   # P8 — cancel mid-stream: unlink partial + sidecar (P7 preserve wins only when not cancelled)
            if job.created_out:          # B4 — only delete what this job created
                try: out_path.unlink(missing_ok=True)
                except Exception: pass
            # restore pre-overwrite backup if the wipe branch created one
            bak_s = getattr(job, "_pre_overwrite_bak", None)
            if bak_s:
                try: Path(bak_s).rename(out_path)
                except Exception: pass
                job._pre_overwrite_bak = None
            _remove_sidecar(sidecar_path)
            job.status = "cancelled"
        expected = int(job.size or 0)
        if job.repo_type == "models":
            url = f"https://huggingface.co/{job.repo_id}/resolve/main/{job.path}"
        else:
            url = f"https://huggingface.co/{job.repo_type}/{job.repo_id}/resolve/main/{job.path}"

        try:
            # v1.2.4 — create the file's OWN parent chain (dest root for
            # root-level files, nested dirs for preserved repo paths).
            out_path.parent.mkdir(parents=True, exist_ok=True)
        except Exception as e:
            job.status = "failed"; job.error = f"dest mkdir failed: {e}"
            job.emit({"type": "file_failed", "error": job.error})
            return _finish_slot(job, gen)
        if expected < 0:
            # P2/C1 — fail rather than pass when the size is unknown or negative
            job.status = "failed"; job.error = f"invalid size {expected}"
            job.emit({"type": "file_failed", "error": job.error})
            return _finish_slot(job, gen)

        # ---- D — free-space pre-check at job start (warn-only, never blocks) ----
        # The batch-level warning fired at POST /api/jobs; this keeps warning as
        # queued jobs actually begin consuming space, so the user sees the
        # shortfall even if they dismissed the toast earlier.
        _wspace = free_space_warning(job.dest, expected)
        if _wspace:
            log.warning(
                "low free space for %s: need %d bytes, dest has %d (dest=%s)",
                job.path, _wspace["required"], _wspace["free"], job.dest,
            )
            job.emit({"type": "low_space", "required": _wspace["required"], "free": _wspace["free"]})

        # ---- Collision gate (spec B1/B2): scan + decide BEFORE any file I/O ----
        # Runs in the job worker thread (not the API thread). Identical copy on
        # disk -> no-write skip (R3). Collision/unverifiable -> park the worker on
        # _decision_event before touching the file (B2).
        if not job.blob_id:
            try:
                # v1.2.1 — cache-first: the collision scan below fetches fresh
                # anyway, so a second fresh fetch per job doubled the tree-API
                # load and its failure surface. The TTL cache keeps this
                # non-fatal lookup cheap (and shared across the batch).
                for _f in get_tree_files(job.repo_type, job.repo_id, token, fresh=False) or []:
                    if _f.get("path") == job.path:
                        job.blob_id = _f.get("blob_id"); break
            except Exception as e:
                log.warning("tree lookup for blob id failed (non-fatal): %s", e)
        # BUG-1 anchor (4) fix (v1.2.1): the fresh dest scan calls into the HF
        # tree API (get_tree_files). On a huge dest dir or a flaky network the
        # call can hang indefinitely — the worker thread blocks, SCHED_RUNNING
        # stays elevated, and the scheduler stalls with no error surface. A
        # 60 s cap turns a silent hang into an actionable job failure the user
        # can retry.
        _scan_err = None
        scan = None
        _touch(job, "scanning")   # v1.2.2
        # v1.2.3 — explicit pool, NO with-block: the old `with
        # ThreadPoolExecutor(...)` __exit__ joined the scan thread on timeout,
        # defeating SCAN_TIMEOUT (the worker waited out the very scan it had
        # given up on). Orphaned scan threads are bounded by
        # SCAN_HASH_BUDGET_BYTES and never write job state themselves.
        _scan_pool = ThreadPoolExecutor(max_workers=1)
        try:
            _scan_future = _scan_pool.submit(
                scan_dest_collisions, job.repo_type, job.repo_id, [job.path],
                job.dest, token, False)
            scan = _scan_future.result(timeout=SCAN_TIMEOUT)
            _touch(job)   # v1.2.2 — scan finished; watchdog clock resets
        except FuturesTimeout:
            # v1.2.1 — hang → retryable job failure (was: silent stall). This
            # used to `raise RuntimeError`, which escaped the worker thread
            # (this altitude has no outer handler) and leaked the scheduler
            # slot with the job frozen in 'running' — fail through the
            # standard idiom instead.
            _scan_err = (f"dest scan timed out after {SCAN_TIMEOUT}s "
                         f"(dest={job.dest}, file={job.path}) — retry or check disk/network")
        except Exception as e:
            # v1.2.1 — a failed scan (incl. HF tree API unreachable) must fail
            # the job cleanly: never park it as "unverifiable" (mass-park →
            # scheduler head-of-line block, lethal at max_concurrent=1) and
            # never escape the thread (slot leak). Retry = re-queue the job.
            _scan_err = f"scan failed: {e}"
        finally:
            _scan_pool.shutdown(wait=False, cancel_futures=True)
        if _scan_err:
            log.error("dest scan failed for %s: %s", job.path, _scan_err)
            # v1.2.3 — the stall watchdog (or a user stop) may have already
            # ended this job while the scan was in flight; never overwrite a
            # terminal verdict with the scan error (card item 6).
            with job._lock:
                if job.status != "running" or job._slot_freed:
                    return _finish_slot(job, gen)
            job.status = "failed"; job.error = _scan_err[:300]
            job.emit({"type": "file_failed", "error": job.error})
            return _finish_slot(job, gen)
        with job._lock:
            if job.status != "running" or job._slot_freed:
                # v1.2.3 — a late scan result must never overwrite a terminal
                # verdict (watchdog fail, user cancel/stop) or resume a
                # superseded job back into downloading.
                return _finish_slot(job, gen)
        job.collision = scan
        col = collision_for_job(job, scan)
        # F1 (v1.2) — resume honesty: a job's OWN sidecar-vouched partial file
        # (paused mid-download: progress kept, resumable) must not park the job
        # as a collision against itself. Positive vouch = sidecar written for
        # this repo/path/size (+ blob id when known) AND file still partial
        # (0 <= size < expected). The download section below re-validates and
        # resumes from the vouched byte count; completed files, user files with
        # no vouching sidecar, and cross-repo namesakes stay under the gate, so
        # the F3 non-destructive default is untouched.
        if col is not None and expected > 0:
            try:
                _disk = out_path.stat().st_size if out_path.exists() else -1
            except Exception:
                _disk = -1
            if 0 <= _disk < expected:
                _ident_key = {"repo_type": job.repo_type, "repo_id": job.repo_id,
                              "path": job.path, "blob_id": job.blob_id}
                if any(_load_sidecar(sidecar_path, expected, _n, _ident_key) is not None
                       for _n in (1, segments_per)):
                    log.info("resume vouch: sidecar-backed partial (%d/%d bytes) — gate exempted", _disk, expected)
                    col = None
                    job.collision = [r for r in scan if r.get("path") != job.path]
        _ident = next((r for r in scan if r.get("path") == job.path and r.get("kind") == "identical"), None)
        if col is None and _ident is not None and _ident.get("precheck_skip"):
            # Identical upstream copy already on disk: skip without write (R3).
            job.bytes_done = expected
            job.status = "done"
            job.skipped = True
            try:
                with MANIFEST_LOCK:
                    present = any((e.get("repo_type"), e.get("repo_id"), e.get("path"), e.get("version", 1))
                                  == (job.repo_type, job.repo_id, job.path, 1) for e in load_manifest())
                if not present:
                    upsert_manifest({"repo_type": job.repo_type, "repo_id": job.repo_id, "path": job.path,
                                     "dest": str(out_path), "dest_root": str(job.dest),
                                     "size": expected, "sha256": _ident.get("local_sha"),
                                     "hf_blob_id": job.blob_id, "downloaded_at": ISO(), "version": 1})
            except Exception as e:
                log.warning("skip-path manifest upsert failed: %s", e)
            job.emit({"type": "file_done", "bytes": expected, "skipped": True})
            return _finish_slot(job, gen)
        if col is not None:
            # Park: emit the collision event, then wait for the user's decision.
            job.status = "waiting_for_decision"
            _touch(job, "parked")   # v1.2.2 (watchdog ignores parked jobs)
            incoming = {"size": col.get("size")}
            esha = col.get("expected_sha")
            if esha and len(esha) == 64:
                incoming["sha256"] = esha; incoming["sha_type"] = "sha256"
            else:
                # No published sha256 and no captured truth yet (first
                # download of a non-LFS file) — no confident verdict.
                incoming["sha_type"] = "unverifiable"
            job.emit({"type": "collision", "job_id": job.id, "path": job.path,
                      "existing": {"size": col.get("local_size"), "sha256": col.get("local_sha"),
                                   "mtime": col.get("mtime")},
                      "incoming": incoming, "verified": bool(col.get("verified"))})
            log.info("parked %s awaiting decision (%s)", job.path, col.get("kind"))
            while not job._decision_event.is_set():
                if job._cancel_event.is_set():
                    job.status = "cancelled"; job.ended = ISO()   # B4: no unlink
                    job.emit({"type": "done", "status": "cancelled"})
                    return _finish_slot(job, gen)
                if job._abort_event.is_set():
                    raise _ReplaceRequested("replaced while waiting for decision")
                job._decision_event.wait(0.5)
            job._decision_event.clear()
            dec = job.decision
            job.status = "running"
            _touch(job, "probing")   # v1.2.2 — decision answered; download resumes
            job.emit({"type": "status", "status": "running"})
            if dec == "ignore":
                job.status = "done"; job.bytes_done = 0; job.skipped = True  # zero file I/O (B2)
                job.emit({"type": "file_done", "bytes": 0, "skipped": True,
                          "reason": "user ignored update"})
                return _finish_slot(job, gen)
            job.created_out = True   # B4: from here the job owns the dest file
            if dec == "keep_both":
                try:
                    # v1.2.4 — the versioned copy stays in the file's OWN
                    # directory (subdir/model.v2.safetensors), never drops to
                    # dest root; out_path.name carries the basename.
                    n = next_manifest_version(job.repo_type, job.repo_id, job.path)
                    vname = _versioned_name(out_path.name, n)
                    vpath = out_path.parent / vname
                    while vpath.exists():   # dedupe while bumping (B3)
                        n += 1; vname = _versioned_name(out_path.name, n); vpath = out_path.parent / vname
                    os.rename(out_path, vpath)
                    try:
                        upsert_manifest({"repo_type": job.repo_type, "repo_id": job.repo_id,
                                         "path": job.path, "version": n, "versioned": True,
                                         "current": False,   # §2.1 step 2: explicit, never setdefault
                                         "versioned_of": job.path, "renamed_from": out_path.name,
                                         "dest": str(vpath), "dest_root": str(job.dest),
                                         "size": col.get("local_size") or 0,
                                         "sha256": col.get("local_sha"), "hf_blob_id": job.blob_id,
                                         "downloaded_at": ISO()})
                    except Exception as e:
                        log.warning("versioned manifest record failed: %s", e)
                    log.info("keep_both: renamed %s -> %s", out_path, vpath)
                except Exception as e:
                    job.status = "failed"; job.error = f"keep_both rename failed: {e}"
                    job.emit({"type": "file_failed", "error": job.error})
                    return _finish_slot(job, gen)
            # overwrite: fall through to the normal fresh download below

        if job._cancel_event.is_set():   # P8/C4 — cancel before tree-fetch
            if job.created_out:           # B4 — only delete what we created
                try: out_path.unlink(missing_ok=True)
                except Exception: pass
            _remove_sidecar(sidecar_path)
            job.status = "cancelled"
            return _finish_slot(job, gen)

        if expected == 0:
            # D5 — HF tree listings legitimately include 0-byte placeholder files.
            # They are real files, not errors: write the empty file, record it in
            # the manifest, mark the job done (documented decision, see fix report).
            try:
                # v1.2.5 — a 0-byte placeholder over a NON-EMPTY file must clear
                # the old bytes first: touch() does NOT truncate, so the overwrite
                # decision (created_out / explicit overwrite) has to remove the
                # stale file or the manifest records a chimera (size 0, empty sha)
                # describing none of the bytes on disk and the next scan re-parks
                # forever (local size != upstream size 0). Pre-existing files are
                # only removed under the job's overwrite authority (B4).
                if out_path.exists() and (job.created_out or job.decision == "overwrite"):
                    out_path.unlink()
                out_path.touch()
            except Exception as e:
                job.status = "failed"; job.error = f"dest open failed: {e}"
                job.emit({"type": "file_failed", "error": job.error})
                return _finish_slot(job, gen)
            job.sha256 = hashlib.sha256(b"").hexdigest()
            try:
                upsert_manifest({"repo_type": job.repo_type, "repo_id": job.repo_id, "path": job.path,
                                 "dest": str(out_path), "dest_root": str(job.dest),
                                 "size": 0, "sha256": job.sha256,
                                 "hf_blob_id": job.blob_id, "downloaded_at": ISO()})
            except Exception as e:
                log.warning("manifest upsert failed: %s", e)
            job.status = "done"; job.bytes_done = 0
            job.emit({"type": "file_done", "bytes": 0})
            return _finish_slot(job, gen)
        # F5 — capture HF blob id at fetch time (best-effort; non-fatal if tree API is unreachable)
        try:
            for _f in list_files(job.repo_type, job.repo_id, token=token) or []:
                if _f.get("path") == job.path:
                    job.blob_id = _f.get("blob_id"); break
        except Exception as e:
            log.warning("tree lookup for blob id failed (non-fatal): %s", e)

        # D1 — sidecar identity now includes the blob id captured above, so a file
        # written by a *different* repo (or a different revision of the same repo)
        # can never be conflated with this job's bytes.
        identity = {"repo_type": job.repo_type, "repo_id": job.repo_id,
                    "path": job.path, "blob_id": job.blob_id}

        use_segments = segments_per > 1 and expected > 0
        ranges = _segment_ranges(expected, segments_per) if use_segments else [(0, max(expected, 1))]

        if job._cancel_event.is_set():   # P8/C4 — cancel before probe
            if job.created_out:          # B4 — only delete what this job created
                try: out_path.unlink(missing_ok=True)
                except Exception: pass
            _remove_sidecar(sidecar_path)
            job.status = "cancelled"
            return _finish_slot(job, gen)
        # probe Range support up front — one tiny ranged request decides the path
        server_honors_range = None
        for attempt in range(3):   # P7 — retry the probe before trusting it
            try:
                probe = requests.get(url, headers={**headers, "Range": "bytes=0-0"}, stream=True, timeout=30)
                server_honors_range = (probe.status_code == 206)
                try: probe.close()
                except Exception: pass
                break
            except Exception as e:   # network failure / rare HTTP error — keep resume state
                log.warning("Range probe failed (attempt %d/3): %s", attempt + 1, e)
        if server_honors_range is None or not server_honors_range:
            # cannot resume via Range — restart in place; never unlink a partial on network exception / 403 (P7/C4)
            log.warning("Range probe did not confirm 206; restarting %s without discarding partial state", job.path)
            use_segments = False
            ranges = [(0, max(expected, 1))]
        _touch(job, "downloading")   # v1.2.2 — probe done; transfer loop begins

        # per-segment state (resume from disk + sidecar when available)
        segs: list[dict] | None = None
        total_written = 0
        if use_segments:
            loaded = _load_sidecar(sidecar_path, expected, len(ranges), identity) if out_path.exists() else None
            if out_path.exists() and loaded is None and expected > 0:
                # v1.2.5 — D1 extension (reported bug: "segmented overwrite
                # leaves stale trailing bytes and the manifest records a wrong
                # SHA256"). The segmented path must not infer resume state from
                # the raw on-disk size. An unvouched file — no valid sidecar,
                # e.g. the OVERWRITE case where the prior download completed
                # and its sidecar was deleted but the old revision is still on
                # disk — would keep stale trailing bytes past `expected`; the
                # finalize check only sums sidecar counts, so the chimera
                # would pass and the manifest would record a wrong size plus a
                # SHA256 describing none of the bytes on disk. Wipe and
                # re-download; any collision parks the job first, so the user
                # has already authorized replacing the file (created_out is
                # set at the decision gate).
                # v1.2.5 fix: rename to a backup instead of unlink, so a
                # failed download can restore the previous revision.
                bak = out_path.with_name(out_path.name + ".hf-preoverwrite.bak")
                try: out_path.rename(bak)
                except Exception: pass
                job._pre_overwrite_bak = str(bak)
                _remove_sidecar(sidecar_path)
            disk_bytes = out_path.stat().st_size if out_path.exists() else 0
            segs = []
            for i, (st, en) in enumerate(ranges):
                bd = loaded["segments"][i]["bytes_done"] if loaded else 0
                actual = max(0, min(en - st, disk_bytes - st)) if disk_bytes > st else 0
                segs.append({"start": st, "end": en, "bytes_done": min(bd, actual)})
            _save_sidecar(sidecar_path, expected, segs, identity)
            total_written = sum(s["bytes_done"] for s in segs)
        else:
            # D1 — the single-connection fallback has no segmented resume bookkeeping
            # of its own, so it must not infer resume state from raw on-disk size.
            # A file is resumed only when positively attributed to this repo/path/size;
            # anything else is unverified and gets re-downloaded from scratch.
            total_written = _resume_bytes(out_path, expected, identity, log)
            if total_written == 0 and out_path.exists():
                # B4 — only delete a file this job created, or when the user
                # explicitly chose overwrite; never a pre-existing user file.
                if job.created_out or job.decision == "overwrite":
                    try: out_path.unlink()
                    except Exception: pass
                    _remove_sidecar(sidecar_path)
            elif total_written < expected and out_path.exists():
                _truncate_to(out_path, total_written)
            disk_bytes = out_path.stat().st_size if out_path.exists() else 0

        if not out_path.exists():
            try: out_path.touch()
            except Exception as e:
                job.status = "failed"; job.error = f"dest open failed: {e}"
                job.emit({"type": "file_failed", "error": job.error})
                return _finish_slot(job, gen)
            job.created_out = True   # B4/K5 — THIS job created the file at touch; a cancel
                                     # landing before the first chunk write must still clean it
                                     # up (cancel_job gated its unlink on created_out).
        if job._cancel_event.is_set():   # P8/C4 — cancel landed before OR after the touch;
            try: out_path.unlink(missing_ok=True)
            except Exception: pass
            _remove_sidecar(sidecar_path)
            job.status = "cancelled"
            return _finish_slot(job, gen)
        # hash existing bytes already on disk (bounded by what we will keep writing)
        hasher = hashlib.sha256()
        seed_upto = total_written
        if out_path.exists():
            with open(out_path, "rb") as f:
                remaining = min(seed_upto, expected) if expected > 0 else seed_upto
                while remaining > 0:
                    if job._cancel_event.is_set():   # P8/C4 — cancel mid-hash-seed; clean artifacts
                        if job.created_out:          # B4
                            try: out_path.unlink(missing_ok=True)
                            except Exception: pass
                        _remove_sidecar(sidecar_path)
                        job.status = "cancelled"
                        return _finish_slot(job, gen)
                    chunk = f.read(min(remaining, CHUNK_SIZE))
                    if not chunk: break
                    hasher.update(chunk); remaining -= len(chunk)
        job.bytes_done = seed_upto

        # C17 — completion short-circuit before the download loop (re-downloading a complete file must not 416 itself).
        # Gated on the collision scan (spec B3): the sidecar byte count alone never proves completion; only an
        # identical scan verdict does. A collision/unverifiable scan must never short-circuit here.
        _scan_row = next((r for r in (job.collision or []) if r.get("path") == job.path), None)
        if (expected > 0 and total_written >= expected
                and _scan_row is not None and _scan_row.get("kind") == "identical"
                and _scan_row.get("precheck_skip")):
            try:
                upsert_manifest({"repo_type": job.repo_type, "repo_id": job.repo_id, "path": job.path,
                                 "dest": str(out_path), "dest_root": str(job.dest),
                                 "size": expected, "sha256": hasher.hexdigest(),
                                 "hf_blob_id": job.blob_id, "downloaded_at": ISO()})
            except Exception as e:
                log.warning("manifest upsert failed: %s", e)
            _remove_sidecar(sidecar_path)   # C17 short-circuit: file already complete and verified
            job.status = "done"; job.bytes_done = expected
            job.sha256 = hasher.hexdigest()
            job.emit({"type": "file_done", "bytes": expected})
            return _finish_slot(job, gen)

        last_emit = time.time()
        last_bytes = seed_upto

        def _paused() -> bool:
            return job.status == "paused" and not job._cancel_event.is_set()

        def _progress(force=False) -> None:
            nonlocal last_emit, last_bytes
            if job.status == "paused": return
            now = time.time()
            if not force and now - last_emit < 0.5: return
            dt = max(now - last_emit, 1e-3)
            speed = (job.bytes_done - last_bytes) / dt
            job.emit({"type": "progress", "downloaded": job.bytes_done, "size": expected or None, "speed": max(0.0, speed)})
            last_emit = now; last_bytes = job.bytes_done

        try:
            if use_segments and segs is not None:
                last_sidecar_write = time.time()   # P10 — throttle sidecar writes (~160k full-JSON writes per 10 GB file)
                for idx, seg in enumerate(segs):
                    st, en = seg["start"], seg["end"]; done = seg["bytes_done"]
                    if done >= en - st: continue
                    seg_attempt = 0
                    while True:
                        try:
                            headers_range = dict(headers); headers_range["Range"] = f"bytes={st + done}-{en - 1}"
                            resp = requests.get(url, headers=headers_range, stream=True, timeout=60)
                            job._response = resp
                            if resp.status_code == 200:
                                # server ignored Range mid-file — fall back to single connection from scratch
                                log.warning("Range not honored on segment %d/%d; restarting file as single connection", idx + 1, len(segs))
                                resp.close()
                                use_segments = False; segs = None
                                _remove_sidecar(sidecar_path)
                                hasher = hashlib.sha256()
                                if out_path.exists(): out_path.unlink()   # our partial, mid-restart
                                job.bytes_done = 0; total_written = 0
                                break
                            if resp.status_code != 206: raise RuntimeError(f"HTTP {resp.status_code} on segment {idx + 1}/{len(segs)}")
                            with open(out_path, "r+b") as f:
                                f.seek(st + done)
                                for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                                    if not chunk: continue
                                    if not job.created_out: job.created_out = True   # B4 — first successful write
                                    if job._cancel_event.is_set(): _cancel_cleanup(); return _finish_slot(job, gen)
                                    if job._abort_event.is_set(): raise _ReplaceRequested("replaced")   # D2
                                    if _paused(): raise _PauseRequested("paused")
                                    if limiter: limiter.wait(len(chunk), job._cancel_event, (job._abort_event,))
                                    f.write(chunk); hasher.update(chunk); done += len(chunk); seg["bytes_done"] = done
                                    job.bytes_done = sum(s["bytes_done"] for s in segs) if use_segments else 0
                                    _touch(job)   # v1.2.2 — bytes on disk reset the watchdog clock
                                    now = time.time()
                                    if now - last_sidecar_write >= 1.0:   # P10 — at most once per second per segment loop
                                        _save_sidecar(sidecar_path, expected, segs, identity); last_sidecar_write = now
                                    _progress()
                                f.flush()
                            resp.close()
                            _save_sidecar(sidecar_path, expected, segs, identity); last_sidecar_write = time.time()   # P10 boundary save
                            break  # segment complete — next segment via outer loop
                        except _ReplaceRequested: raise
                        except _PauseRequested: raise
                        except Exception as e:
                            if job._cancel_event.is_set(): _cancel_cleanup(); return _finish_slot(job, gen)
                            seg_attempt += 1; job.attempts = seg_attempt
                            _touch(job, "retrying")   # v1.2.2 — backoff sleep must not trip the watchdog
                            log.warning("segment %d/%d failed (attempt %d): %s", idx + 1, len(segs or []), seg_attempt, e)
                            job.emit({"type": "file_retry"})
                            if seg_attempt > max_retries: raise RuntimeError(f"segment failed after {seg_attempt} attempts: {e}") from e
                            job._cancel_event.wait(_retry_backoff(retry_delay, seg_attempt))   # gap 3 — cancel-aware backoff sleep
                            continue
                    if not use_segments: break
            # single-connection path — runs on entry or after mid-file Range fallback
            if not use_segments:
                attempt = job.attempts
                # D1 — the single-connection path keeps its own resume bookkeeping so a
                # paused download can be positively attributed on the next run.
                last_sidecar_write = time.time()
                single_seg = {"start": 0, "end": expected, "bytes_done": total_written}
                while True:
                    try:
                        headers_single = dict(headers)
                        if expected > 0 and total_written > 0:
                            headers_single["Range"] = f"bytes={total_written}-{expected - 1}"
                        resp = requests.get(url, headers=headers_single, stream=True, timeout=60)
                        job._response = resp
                        if resp.status_code == 200 and total_written > 0:
                            log.warning("Range not honored on resume; restarting %s from scratch", job.path)
                            resp.close()
                            hasher = hashlib.sha256()
                            if out_path.exists(): out_path.unlink()   # our partial, mid-restart
                            total_written = 0; disk_bytes = 0; job.bytes_done = 0
                            single_seg["bytes_done"] = 0
                            continue
                        resp.raise_for_status()
                        with open(out_path, "ab") as f:
                            for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                                if not chunk: continue
                                if not job.created_out: job.created_out = True   # B4 — first successful write
                                if job._cancel_event.is_set(): _cancel_cleanup(); return _finish_slot(job, gen)
                                if job._abort_event.is_set(): raise _ReplaceRequested("replaced")   # D2
                                if _paused(): raise _PauseRequested("paused")
                                if limiter: limiter.wait(len(chunk), job._cancel_event, (job._abort_event,))
                                f.write(chunk); hasher.update(chunk); total_written += len(chunk)
                                job.bytes_done = total_written
                                _touch(job)   # v1.2.2 — bytes on disk reset the watchdog clock
                                now = time.time()
                                if now - last_sidecar_write >= 1.0:   # P10 — at most once per second
                                    single_seg["bytes_done"] = total_written
                                    _save_sidecar(sidecar_path, expected, [single_seg], identity)
                                    last_sidecar_write = now
                                _progress()
                            f.flush()
                        resp.close()
                        single_seg["bytes_done"] = total_written
                        _save_sidecar(sidecar_path, expected, [single_seg], identity)
                        break  # single-connection download complete
                    except _ReplaceRequested: raise
                    except _PauseRequested: raise
                    except Exception as e:
                        if job._cancel_event.is_set(): _cancel_cleanup(); return _finish_slot(job, gen)
                        attempt += 1; job.attempts = attempt
                        _touch(job, "retrying")   # v1.2.2 — backoff sleep must not trip the watchdog
                        log.warning("attempt %d failed: %s", attempt, e)
                        job.emit({"type": "file_retry"})
                        if attempt > max_retries: raise RuntimeError(f"download failed after {attempt} attempts: {e}") from e
                        job._cancel_event.wait(_retry_backoff(retry_delay, attempt))   # gap 3 — cancel-aware backoff sleep
            # ---- completion check & finalize ----
            if job._cancel_event.is_set(): _cancel_cleanup(); return _finish_slot(job, gen)
            if use_segments and segs is not None:
                total = sum(s["bytes_done"] for s in segs)
                job.bytes_done = total
                ok = (expected <= 0 or total == expected) and all(s["bytes_done"] >= s["end"] - s["start"] for s in segs)
            else:
                disk = out_path.stat().st_size if out_path.exists() else 0
                ok = (expected <= 0 and disk > 0) or (disk == expected)
            if not ok: raise RuntimeError(f"download incomplete ({job.bytes_done}/{expected or '?'} bytes)")
            final_size = out_path.stat().st_size if out_path.exists() else 0
            if use_segments and expected > 0 and final_size != expected:
                # v1.2.5 — defensive: never record a manifest SHA256 that does
                # not describe the bytes on disk. A chimera file (stale tail
                # survived a silent partial write on a flaky network share) is
                # cut back to `expected` and re-hashed from disk, so the
                # recorded size and SHA256 always agree with reality.
                log.warning("finalize: dest %s is %d bytes, expected %d — truncating and re-hashing",
                            out_path, final_size, expected)
                try: _truncate_to(out_path, expected)
                except Exception: pass
                final_size = out_path.stat().st_size if out_path.exists() else 0
                job.sha256 = _file_sha256(out_path) if final_size > 0 else None
            else:
                job.sha256 = hasher.hexdigest() if final_size > 0 else None
            try:
                upsert_manifest({"repo_type": job.repo_type, "repo_id": job.repo_id, "path": job.path,
                                 "dest": str(out_path), "dest_root": str(job.dest),
                                 "size": final_size, "sha256": job.sha256,
                                 "hf_blob_id": job.blob_id, "downloaded_at": ISO()})
            except Exception as e:
                log.warning("manifest upsert failed: %s", e)
            log.info("completed %d bytes sha256=%s", final_size, job.sha256)
            _remove_sidecar(sidecar_path)   # both paths: completed file is authoritative, sidecar is stale
            bak_s = getattr(job, "_pre_overwrite_bak", None)   # v1.2.5 fix: success → drop backup
            if bak_s:
                try: Path(bak_s).unlink()
                except Exception: pass
                job._pre_overwrite_bak = None
            job.status = "done"; job.bytes_done = final_size
            job.emit({"type": "file_done", "bytes": final_size})
            return _finish_slot(job, gen)
        except _ReplaceRequested as e:
            # D2 — superseded by a newer worker after a pause→play transition. Exit
            # promptly (no cancel cleanup: the partial file stays for the new worker
            # to resume from) so two writers never overlap on the same file.
            log.info("replaced by newer worker at %s bytes: %s", job.bytes_done, e)
            if use_segments and segs is not None: _save_sidecar(sidecar_path, expected or 0, segs, identity)
            else: _save_sidecar(sidecar_path, expected or 0, [{"start": 0, "end": expected, "bytes_done": total_written}], identity)
            return _finish_slot(job, gen)
        except _PauseRequested as e:
            log.info("paused at %s bytes (%s)", job.bytes_done, e)
            if use_segments and segs is not None: _save_sidecar(sidecar_path, expected or 0, segs, identity)
            else: _save_sidecar(sidecar_path, expected or 0, [{"start": 0, "end": expected, "bytes_done": total_written}], identity)
            return _finish_slot(job, gen)
        except Exception as e:
            if job._cancel_event.is_set(): _cancel_cleanup(); return _finish_slot(job, gen)
            # v1.2.5 fix: restore pre-overwrite backup if the wipe branch created one
            bak_s = getattr(job, "_pre_overwrite_bak", None)
            if bak_s:
                try: Path(bak_s).rename(out_path)
                except Exception: pass
                job._pre_overwrite_bak = None
            log.error("download failed: %s", e)
            # v1.2.2 — job logs go to logs/job-*.log only (propagate=False); mirror
            # failures to the server console so the terminal shows why a job died.
            server_logger.warning("job FAILED %s (%s) after %d attempt(s): %s",
                                  job.id[:8], job.path, job.attempts, str(e)[:200])
            job.status = "failed"; job.error = str(e)[:300]
            job.emit({"type": "file_failed", "error": job.error})
            return _finish_slot(job, gen)
    finally:
        _finish_slot(job, gen)


def _stall_watchdog_loop() -> None:
    """v1.2.2 — fail running jobs that recorded no activity for STALL_LIMIT_SECONDS.

    Converts every silent hang (DNS resolution blocking outside requests'
    timeout, sleeping/network destination drives, half-open sockets that never
    RST) into a visible, retryable job failure instead of a scheduler slot
    pinned at "running / 0 B/s" forever. The orphaned worker's finally calls
    _finish_slot, which is guarded by _slot_freed, so the slot is not
    double-decremented.
    """
    while True:
        time.sleep(STALL_CHECK_INTERVAL)
        try:
            with JOBS_LOCK:
                running = [j for j in JOBS.values() if j.status == "running"]
            for job in running:
                age = time.time() - job.last_activity
                if age <= STALL_LIMIT_SECONDS:
                    continue
                server_logger.warning(
                    "STALL WATCHDOG: job %s (%s) — no progress for %ds (phase=%s); failing retryably",
                    job.id[:8], job.path, int(age), job.phase or "?")
                job._cancel_event.set()
                job.status = "failed"
                job.error = (f"stalled: no progress for {int(age)}s (phase: {job.phase or 'unknown'})"
                             f" — auto-failed by stall watchdog; Retry to re-queue")[:300]
                job.ended = ISO()
                job.emit({"type": "file_failed", "error": job.error})
                _finish_slot(job, job._generation)
        except Exception:
            server_logger.exception("stall watchdog sweep error")
# Flask app
# ---------------------------------------------------------------------------
app = Flask(__name__, template_folder=str(TEMPLATES_DIR))


@app.before_request
def _host_check():
    # SEV-17: reject Host headers not in {127.0.0.1:PORT, localhost:PORT}.
    host = request.host.lower()
    allowed_names = ("127.0.0.1", "localhost")
    if ":" in host:
        name, port = host.rsplit(":", 1)
        if name in allowed_names and port == str(BOUND_PORT):
            return None
    return jsonify({"error": "host not allowed"}), 400


@app.before_request
def _origin_check():
    """D10 — CSRF guard for state-changing endpoints (localhost threat model).

    Browsers attach an Origin header to cross-origin POST/PUT; a malicious page
    on the user's machine can otherwise reach 127.0.0.1:8346 and drive it
    (e.g. exfiltrate the token via a crafted PUT). Non-browser clients (curl,
    scripts) send no Origin and are unaffected. The Host check above already
    covers DNS rebinding; this covers cross-site request forgery.
    """
    if request.method in ("POST", "PUT", "DELETE"):
        origin = request.headers.get("Origin")
        if origin:
            allowed = {f"http://127.0.0.1:{BOUND_PORT}", f"http://localhost:{BOUND_PORT}"}
            if origin not in allowed:
                return jsonify({"ok": False, "error": "origin not allowed"}), 403


@app.get("/")
def index():
    return send_from_directory(TEMPLATES_DIR, "index.html")


@app.get("/health")
def health():
    return jsonify({"ok": True, "version": VERSION, "app": APP_NAME})


@app.post("/api/repos/list")
def api_repos_list():
    data = request.get_json(silent=True) or {}
    url = data.get("url", "")
    token = data.get("token") or load_settings().get("hf_token") or None
    parsed = parse_repo_url(url)
    if not parsed:
        return jsonify({"ok": False, "error": "Could not parse HF repo URL. Expected https://huggingface.co/<models|datasets|spaces>/<owner>/<repo>"}), 400
    repo_type, repo_id = parsed
    try:
        files = list_files(repo_type, repo_id, token)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 502
    return jsonify({"ok": True, "repo_type": repo_type, "repo_id": repo_id, "files": files, "total": sum(f["size"] for f in files)})


@app.post("/api/jobs")
def api_jobs():
    data = request.get_json(silent=True) or {}
    url = data.get("url", "")
    parsed = parse_repo_url(url)
    if not parsed:
        return jsonify({"ok": False, "error": "Could not parse HF repo URL"}), 400
    repo_type, repo_id = parsed
    files = data.get("files") or []
    if not files:
        return jsonify({"ok": False, "error": "No files selected"}), 400
    # B2 — dest honesty: empty UI dest falls back to Settings default only when
    # set; if BOTH are empty fail with a clear error instead of silently
    # inheriting a stale/default destination that collides downstream.
    dest_typed = (data.get("dest") or "").strip()
    dest = dest_typed or (load_settings().get("default_dest") or "").strip()
    if not dest:
        return jsonify({"ok": False, "error": "destination directory required — set one in the UI or under Settings → Default destination"}), 400
    token = data.get("token") or load_settings().get("hf_token") or None
    tab_id = data.get("tab_id", "")
    # F2 (v1.2) — page-batch priority: the UI sends the panel's selected level
    # with every batch; per-job changes afterwards use POST /api/jobs/<id>/priority.
    prio_raw = data.get("priority", 0)
    if prio_raw is None:
        prio_raw = 0
    try:
        prio = int(prio_raw)
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": f"invalid priority {prio_raw!r} (integer in [{PRIO_MIN}, {PRIO_MAX}])"}), 400
    prio = max(PRIO_MIN, min(PRIO_MAX, prio))

    job_ids = []
    created = []
    for f in files:   # K7 — validate shape before use; UI never sends these but the API contract should not 500
        if not isinstance(f, dict):
            return jsonify({"ok": False, "error": "invalid file entry (must be an object with path and size)"}), 400
        p = str(f.get("path") or "").strip()
        if not p:
            return jsonify({"ok": False, "error": "invalid file entry (missing path)"}), 400
        try: sz = int(f.get("size")) if f.get("size") is not None else None
        except (TypeError, ValueError): sz = None
        # D5 — size 0 is a legitimate HF placeholder file; unknown/negative still rejected
        if sz is None or sz < 0:
            return jsonify({"ok": False, "error": f"invalid size for {p} (must be >= 0)"}), 400
    for f in files:
        j = create_job(
            tab_id=tab_id, repo_type=repo_type, repo_id=repo_id,
            path=f["path"], size=f["size"], dest=dest, token=token, priority=prio,
        )
        if j.status == "failed" and "duplicate" in (j.error or ""):
            # QA-2026-12-22 (v1.1.5 gate) — the early abort must not strand jobs
            # created earlier in this batch: schedule them before returning 400.
            # v1.1.4 returned here without _start_next_jobs(), leaving prior jobs
            # 'queued' forever (live-QA repro: 12 jobs stuck, 0 bytes, 11+ min).
            _start_next_jobs()
            return jsonify({"ok": False, "error": j.error}), 400
        created.append(j)
        job_ids.append(j.id)
    # F3/H — display-only dest badges: stamp the batch's verdicts in a
    # background thread (never blocks creation; run_job re-scans fresh).
    if created:
        threading.Thread(target=_stamp_prescans,
                         args=(repo_type, repo_id, [j.path for j in created], dest, token, created),
                         daemon=True).start()
    _start_next_jobs()
    # D — free-space pre-check (warn-only, never blocks): sum this batch's
    # sizes + still-queued jobs headed for the same dest vs the dest disk's
    # free space. Surfaced to the UI via `low_space`; downloads proceed anyway.
    # mkdir first so disk_usage can see the dest (run_job would do this too).
    try:
        Path(dest).mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    batch_total = sum(int(f["size"] or 0) for f in files)
    with JOBS_LOCK:
        queued_same_dest = sum(
            (j.size or 0) for j in JOBS.values()
            if j.dest == dest and j.status == "queued" and j.id not in job_ids
        )
    warn = free_space_warning(dest, batch_total + queued_same_dest)
    # B2 — echo the resolved dest so the UI can show what the job actually got
    # (the field may have been empty; the Settings default may have been used).
    resp = {"ok": True, "job_ids": job_ids, "dest": dest, "priority": prio}
    if warn:
        resp["low_space"] = warn
    return jsonify(resp)


@app.get("/api/jobs")
def api_jobs_list():
    tab = request.args.get("tab", "")
    with JOBS_LOCK:
        jobs = [j for j in JOBS.values() if not tab or j.tab_id == tab]
    return jsonify({"ok": True, "jobs": [
        {"id": j.id, "tab_id": j.tab_id, "path": j.path, "size": j.size, "status": j.status,
         "attempts": j.attempts, "bytes_done": j.bytes_done, "error": j.error,
         "created": j.created, "started": j.started, "ended": j.ended,
         "skipped": j.skipped, "decision": j.decision, "collision": j.collision,
         "priority": j.priority, "prescan": j.prescan,
         "last_activity": j.last_activity, "phase": j.phase,
         "events": list(j._events)}
        for j in jobs
    ]})


@app.get("/api/disk-space")
def api_disk_space():
    """Free-space pre-check (feature D). Warn-only — never blocks; TOCTOU acceptable."""
    dest = (request.args.get("dest", "") or "").strip()
    if not dest:
        return jsonify({"ok": False, "error": "missing dest"}), 400
    p = Path(dest)
    if not p.exists():
        return jsonify({"ok": False, "error": "dest not found"}), 400
    usage = shutil.disk_usage(p)
    return jsonify({"ok": True, "dest": str(p), "total": usage.total, "free": usage.free, "used": usage.used})


@app.get("/api/jobs/<job_id>")
def api_job(job_id: str):
    j = get_job(job_id)
    if not j:
        return jsonify({"ok": False, "error": "not found"}), 404
    return jsonify({"ok": True, "id": j.id, "tab_id": j.tab_id, "path": j.path, "size": j.size,
                    "status": j.status, "attempts": j.attempts, "bytes_done": j.bytes_done,
                    "error": j.error, "created": j.created, "started": j.started, "ended": j.ended,
                    "skipped": j.skipped, "decision": j.decision, "collision": j.collision,
                    "priority": j.priority, "prescan": j.prescan,
                    "last_activity": j.last_activity, "phase": j.phase,
                    "events": list(j._events)})


@app.post("/api/jobs/<job_id>/cancel")
def api_cancel(job_id: str):
    if not cancel_job(job_id):
        return jsonify({"ok": False, "error": "not found"}), 404
    return jsonify({"ok": True})


@app.post("/api/jobs/<job_id>/retry")
def api_retry(job_id: str):
    j = get_job(job_id)
    if not j:
        return jsonify({"ok": False, "error": "not found"}), 404
    if j.status == "running" and j._worker and j._worker.is_alive():
        return jsonify({"ok": False, "error": "already running"}), 409
    # C6 — retry only from failed/cancelled (done is terminal; paused uses play)
    if j.status not in ("failed", "cancelled"):
        return jsonify({"ok": False, "error": f"cannot retry job in status {j.status}"}), 409
    # K2 — re-check the dest-path duplicate guard before re-queueing (create_job does this at creation only)
    op = _out_path(j.dest, j.path) if j.dest and j.path else None
    with JOBS_LOCK:
        for other in JOBS.values():
            if other is not j and other.status not in ("done", "failed", "cancelled"):
                o = _out_path(other.dest, other.path)
                if op is not None and o == op:
                    j.status = "failed"; j.error = _duplicate_error(other, op)
                    j.emit({"type": "file_failed", "error": j.error})   # K3 — terminal event for SSE subscribers
                    return jsonify({"ok": False, "error": j.error, "dest": j.dest}), 409
    # wait for old worker to exit so the new one never runs concurrently
    old = j._worker
    if old and old.is_alive():
        old.join(timeout=70)   # C2 — close stale response before re-queueing (cancel already does this pattern)
    with j._lock:
        resp = j._response
    if resp is not None:
        try: resp.close()
        except Exception: pass
    with j._lock:
        j._events.clear()
        j._seq = 0
        j._generation += 1
        j._cancel_event = threading.Event()
        j._response = None
        j.status = "queued"
        j._slot_freed = False   # B8 fix — re-queueing must reset the slot guard
        j.error = None
        j.bytes_done = 0
        j.attempts = 0
        j._gate_exempt = False   # F1 — retry re-queues under the current gates; no play-time exemption carries over
    j.emit({"type": "status", "status": "queued"})
    _start_next_jobs()
    return jsonify({"ok": True})


@app.post("/api/jobs/<job_id>/decision")
def api_job_decision(job_id: str):
    """Resolve a parked collision job (spec B2). choice ∈ keep_both|overwrite|ignore.
    apply_to_all fans the same decision out to sibling waiting jobs of the same
    (repo_type, repo_id, dest) so the user answers once for the whole repo."""
    j = get_job(job_id)
    if not j:
        return jsonify({"ok": False, "error": "not found"}), 404
    body = request.get_json(silent=True) or {}
    choice = body.get("choice")
    if choice not in ("keep_both", "overwrite", "ignore"):
        return jsonify({"ok": False, "error": f"invalid choice {choice!r}"}), 400
    apply_to_all = bool(body.get("apply_to_all"))
    if j.status != "waiting_for_decision":
        return jsonify({"ok": False, "error": f"job {job_id} is {j.status}, not waiting for a decision"}), 409
    with j._lock:
        j.decision = choice
        jobs = [j]
        if apply_to_all:
            with JOBS_LOCK:
                for other in JOBS.values():
                    if other is not j and other.status == "waiting_for_decision" \
                            and (other.repo_type, other.repo_id, other.dest) == (j.repo_type, j.repo_id, j.dest):
                        other.decision = choice
                        jobs.append(other)
        for t in jobs:
            t._decision_event.set()
    return jsonify({"ok": True, "choice": choice, "applied_to": [t.id for t in jobs]})


# ---------------------------------------------------------------------------
# F1 (v1.2) — global + page-scoped pause/stop endpoints
# All pause state is EPHEMERAL module state: a server restart always comes
# back unpaused (nothing is persisted to disk).
# ---------------------------------------------------------------------------
@app.post("/api/jobs/pause-all")
def api_pause_all():
    """Pause every running job (via the existing per-job pause path: transfers
    suspend, resumable, progress kept) AND gate the scheduler so no queued job
    starts. With `tab`, the gate + pauses apply to that page's jobs only."""
    data = request.get_json(silent=True) or {}
    tab = str(data.get("tab") or "").strip() or None
    global GLOBAL_PAUSE
    if tab:
        PAUSED_TABS.add(tab)
    else:
        GLOBAL_PAUSE = True
    paused = sum(1 for j in _scope_jobs(tab) if _pause_job_internal(j))
    return jsonify({"ok": True, "global_paused": GLOBAL_PAUSE,
                    "paused_tabs": sorted(PAUSED_TABS), "paused": paused})


@app.post("/api/jobs/resume-all")
def api_resume_all():
    """Lift the pause gate and re-queue every paused job in scope (per-job
    play path: fresh cancel event, generation bump, scheduler refill)."""
    data = request.get_json(silent=True) or {}
    tab = str(data.get("tab") or "").strip() or None
    global GLOBAL_PAUSE
    if tab:
        PAUSED_TABS.discard(tab)
    else:
        GLOBAL_PAUSE = False
    resumed, errors = 0, []
    for j in _scope_jobs(tab):
        if j.status == "paused":
            ok, err = _play_job(j)
            if ok:
                resumed += 1
            else:
                errors.append({"id": j.id, "error": err})
    _start_next_jobs()   # queued jobs held by the gate are released by the flag lift
    return jsonify({"ok": True, "resumed": resumed, "errors": errors,
                    "global_paused": GLOBAL_PAUSE, "paused_tabs": sorted(PAUSED_TABS)})


@app.post("/api/jobs/stop-all")
def api_stop_all():
    """Cancel ALL jobs in scope: queued -> cancelled, running -> terminated via
    the existing cancel path, waiting_for_decision -> cancelled. Destructive on
    the JOB list only — pre-existing dest files are never deleted (B4). Pause
    flags are left untouched (stop is not resume); document accordingly."""
    data = request.get_json(silent=True) or {}
    tab = str(data.get("tab") or "").strip() or None
    cancelled = 0
    for j in _scope_jobs(tab):
        if j.status not in ("done", "failed", "cancelled"):
            if cancel_job(j.id):
                cancelled += 1
    return jsonify({"ok": True, "cancelled": cancelled,
                    "global_paused": GLOBAL_PAUSE, "paused_tabs": sorted(PAUSED_TABS)})


@app.get("/api/control/state")
def api_control_state():
    """Current pause state for the UI (header + page buttons reflect it on
    load; state is ephemeral and resets on server restart).

    v1.2.1 — `waiting_decision`: the count the v1.2 UI never had. A parked job
    holds its scheduler slot (lethal at max_concurrent=1) and this endpoint
    said nothing about it, so the stall was invisible. The banner reads it.
    """
    _waiting = sum(1 for j in _scope_jobs(None) if j.status == "waiting_for_decision")
    return jsonify({"ok": True, "global_paused": GLOBAL_PAUSE, "paused_tabs": sorted(PAUSED_TABS),
                    "waiting_decision": _waiting})


# ---------------------------------------------------------------------------
# F2 (v1.2) — priority endpoints. Numeric, higher = starts first; the UI maps
# high=10 / normal=0 / low=-10. Queued jobs only — running jobs are never
# preempted (the stop-one/start-one flow uses per-job cancel).
# ---------------------------------------------------------------------------
def _parse_priority(v):
    try:
        p = int(v)
    except (TypeError, ValueError):
        return None
    return max(PRIO_MIN, min(PRIO_MAX, p))


@app.post("/api/jobs/<job_id>/priority")
def api_job_priority(job_id):
    j = get_job(job_id)
    if not j:
        return jsonify({"ok": False, "error": "not found"}), 404
    data = request.get_json(silent=True) or {}
    p = _parse_priority(data.get("priority"))
    if p is None:
        return jsonify({"ok": False,
                        "error": f"priority must be an integer in [{PRIO_MIN}, {PRIO_MAX}] (got {data.get('priority')!r})"}), 400
    with j._lock:
        j.priority = p
    j.emit({"type": "priority", "priority": p})
    return jsonify({"ok": True, "priority": p})


@app.post("/api/jobs/priority")
def api_priority_batch():
    """Page-batch priority: set on every non-terminal job in the tab (or on
    all tabs when no `tab` is given). Takes effect at the next slot decision
    for queued jobs; already-running jobs keep their slot."""
    data = request.get_json(silent=True) or {}
    tab = str(data.get("tab") or "").strip() or None
    p = _parse_priority(data.get("priority"))
    if p is None:
        return jsonify({"ok": False,
                        "error": f"priority must be an integer in [{PRIO_MIN}, {PRIO_MAX}] (got {data.get('priority')!r})"}), 400
    n = 0
    for j in _scope_jobs(tab):
        if j.status not in ("done", "failed", "cancelled"):
            with j._lock:
                j.priority = p
            j.emit({"type": "priority", "priority": p})
            n += 1
    return jsonify({"ok": True, "priority": p, "applied_to": n})


# ---------------------------------------------------------------------------
# F3 (v1.2) — visible dest index at fetch time. READ-ONLY: scans the dest
# against the repo listing and returns per-file badge verdicts. Never creates
# jobs, never writes; the non-destructive gates (R3 skip / B2 park) are the
# authoritative behaviour at download time.
# ---------------------------------------------------------------------------
@app.post("/api/index/scan")
def api_index_scan():
    data = request.get_json(silent=True) or {}
    url = data.get("url", "")
    parsed = parse_repo_url(url)
    if not parsed:
        return jsonify({"ok": False, "error": "Could not parse HF repo URL"}), 400
    repo_type, repo_id = parsed
    dest_typed = str(data.get("dest") or "").strip()
    dest = dest_typed or (load_settings().get("default_dest") or "").strip()
    if not dest:
        return jsonify({"ok": False, "error": "destination directory required"}), 400
    if not _within_roots(Path(dest)):   # same allowlist scope as /api/browse
        return jsonify({"ok": False, "error": "path not in browse allowlist"}), 403
    token = data.get("token") or load_settings().get("hf_token") or None
    files = [str(f.get("path")) for f in (data.get("files") or [])
             if isinstance(f, dict) and f.get("path")]
    try:
        scan = scan_dest_collisions(repo_type, repo_id, files or None, dest, token, fresh=True)
    except Exception as e:
        return jsonify({"ok": False, "error": f"scan failed: {e}"}), 502
    # Per-path badge: most severe actionable verdict; orphans never badge (R6).
    badges: dict[str, dict] = {}
    for r in scan:
        path = r.get("path")
        if not path:
            continue
        w = _worst_verdict([r])
        if w is None:
            continue
        prev = badges.get(path)
        if prev is None or _VERDICT_SEVERITY.get(w.get("kind"), 9) < _VERDICT_SEVERITY.get(prev.get("kind"), 9):
            badges[path] = w
    # F3(d) — path-collision hazard (v1.2.4; was the flat-layout basename
    # hazard). Downloads now PRESERVE repo-relative paths, so two listed files
    # only collide on disk when their SANITIZED relative paths are equal —
    # distinct repo paths ("a/config.json" vs "b/config.json") are distinct
    # dest paths and no longer collide. Within one repo listing that is
    # effectively never (tree paths are unique); the check stays as a
    # defensive net for odd paths that sanitize to the same relative path.
    # Detected at LIST time so the UI can warn before anything is queued.
    by_rel: dict[str, list[str]] = {}
    for f in files:
        by_rel.setdefault(_sanitize_relpath(f) or f, []).append(f)
    flat = [{"name": n, "paths": ps} for n, ps in sorted(by_rel.items()) if len(ps) > 1]
    # v1.2.1 — dest inventory (user request: "not seeing what's in the folders,
    # what's completed, what matches ... the same file name ... gigabytes").
    # Full folder truth, recursively; the detail list is capped at 500 entries
    # so a huge dest can't bloat the response — totals always count everything.
    inv = {"files": [], "total_files": 0, "total_bytes": 0, "truncated": False, "error": None}
    try:
        for _root, _dirs, _fnames in os.walk(dest):
            for _fn in _fnames:
                _p = Path(_root) / _fn
                try:
                    _sz = _p.stat().st_size
                except OSError:
                    _sz = 0
                inv["total_files"] += 1
                inv["total_bytes"] += _sz
                if len(inv["files"]) < 500:
                    inv["files"].append({"name": str(_p.relative_to(dest)), "size": _sz})
                else:
                    inv["truncated"] = True
    except OSError as e:
        inv["error"] = str(e)
    return jsonify({"ok": True, "dest": dest, "badges": badges, "flat_collisions": flat,
                    "inventory": inv})


def _sse(evt: dict) -> str:
    return f"data: {json.dumps(evt)}\n\n"


@app.get("/api/jobs/<job_id>/events")
def job_events(job_id: str):
    j = get_job(job_id)
    if not j:
        return jsonify({"ok": False, "error": "not found"}), 404

    def gen():
        last_seq = int(request.headers.get("Last-Event-ID") or request.args.get("since", "0") or 0)
        saw_done = False
        last_hb = time.monotonic()
        for evt in j.events_since(last_seq):
            yield _sse(evt)
            last_seq = evt["seq"]
            if evt.get("type") == "done":
                saw_done = True
        while True:
            with j._lock:
                events = [e for e in j._events if e["seq"] > last_seq]
                status = j.status
                worker = j._worker
            for evt in events:
                yield _sse(evt)
                last_seq = evt["seq"]
                if evt.get("type") == "done":
                    saw_done = True
            if saw_done:
                break
            if status in ("done", "failed", "cancelled") and (worker is None or not worker.is_alive()):
                # worker exited without a done event (crash) — close stream safely
                break
            if time.monotonic() - last_hb > SSE_HEARTBEAT:
                yield ": hb\n\n"
                last_hb = time.monotonic()
            time.sleep(0.2)

    return Response(stream_with_context(gen()), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


def _network_roots() -> list[str]:
    """v1.2.5 — user-configured network paths: UNC shares (Windows:
    \\\\server\\share\\models) and NFS/SMB mount points (Linux: /mnt/nas).
    Additive to the legacy root list on every platform, so downloads can be
    saved over the network without loosening the browse allowlist (D10)."""
    roots = load_settings().get("network_roots")
    if not isinstance(roots, list):
        return []
    out: list[str] = []
    for r in roots:
        r = str(r).strip()
        if r and r not in out:
            out.append(r)
    return out


def _browse_roots() -> list[str]:
    """Roots for the folder picker (U3): configured network roots first, then
    existing drive letters on Windows / '/' + home elsewhere. Additive —
    /api/browse keeps its existing fields."""
    roots: list[str] = list(_network_roots())
    if sys.platform.startswith("win"):
        import string
        for letter in string.ascii_uppercase:
            p = Path(f"{letter}:\\")
            try:
                if p.exists():
                    roots.append(str(p))
            except OSError:
                continue
        if not roots:  # no enumerable drives — fall back to the home anchor
            roots.append(str(Path.home()) or "C:\\")
    else:
        roots.append("/")
        home = str(Path.home())
        if home and home not in roots:
            roots.append(home)
    # dedupe while preserving order
    seen, out = set(), []
    for r in roots:
        if r not in seen:
            seen.add(r)
            out.append(r)
    return out


def _allowed_roots() -> list[str]:
    """D10 — filesystem scope for /api/browse, /api/open-folder, /api/index/scan
    and /api/manifest/load. Configured via the browse_allowlist setting; empty
    (the default) falls back to the legacy root list. v1.2.5 — network_roots
    are ADDITIVE in all cases: a network share the user configured is always
    in scope, even when a tighter browse allowlist is set."""
    base = load_settings().get("browse_allowlist")
    roots = [str(r) for r in base] if isinstance(base, list) and base else _browse_roots()
    for nr in _network_roots():
        if nr not in roots:
            roots.append(nr)
    return roots


def _within_roots(p: Path) -> bool:
    """True if p resolves to (or inside) one of the allowed roots."""
    try:
        rp = Path(p).resolve()
    except Exception:
        return False
    for r in _allowed_roots():
        try:
            root = Path(r).resolve()
        except Exception:
            continue
        if rp == root or root in rp.parents:
            return True
    return False


@app.get("/api/browse")
def api_browse():
    path = request.args.get("path", "")
    if not path:
        path = str(Path.home())
    p = Path(path).expanduser()
    if not _within_roots(p):   # scoped to the configured browse allowlist
        return jsonify({"ok": False, "error": "path not in browse allowlist"}), 403
    if not p.exists():
        return jsonify({"ok": False, "error": "path does not exist"}), 400
    if p.is_file():
        p = p.parent
    entries = []
    try:
        for child in sorted(p.iterdir(), key=lambda c: (not c.is_dir(), c.name.lower())):
            entries.append({"name": child.name, "is_dir": child.is_dir(), "path": str(child)})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    parent = str(p.parent) if p.parent != p else None
    return jsonify({"ok": True, "path": str(p), "parent": parent, "entries": entries,
                    "roots": _browse_roots()})


# ---------------------------------------------------------------------------
# Native folder dialog (v1.2.5 Windows; v1.2.6 Linux parity)
# ---------------------------------------------------------------------------

_NATIVE_DIALOG_TITLE = "Select destination folder"


def _tkinter_dialog(title: str) -> tuple[str, str]:
    """Hidden-root tkinter directory dialog. Returns ("ok", path) on pick,
    ("cancel", "") on user cancel; raises on display/dialog errors so the
    caller can map them to a failure status. Used on Windows and as the
    Linux fallback when zenity is unavailable."""
    import tkinter as tk
    from tkinter import filedialog
    root = tk.Tk()
    root.withdraw()
    try: root.attributes("-topmost", True)
    except Exception: pass
    try:
        path = filedialog.askdirectory(parent=root, title=title)
    finally:
        root.destroy()   # never leak the hidden root window on a dialog error
    if not path:
        return ("cancel", "")
    return ("ok", path)


def _zenity_dialog(title: str) -> tuple[str, str]:
    """GTK file chooser via zenity — the most native-feeling picker on
    desktop Linux (GNOME/KDE). Zenity exit codes: 0 = OK (path on stdout),
    1 = user cancel, 5 = error. With no display zenity exits 1 but prints a
    Gtk warning on stderr, so cancel is only reported when stderr is empty;
    any other failure falls through to the next mechanism. A 10-minute
    timeout is mapped to cancel so the UI never pops a second dialog."""
    if not shutil.which("zenity"):
        return ("error", "zenity not found")
    try:
        proc = subprocess.run(
            ["zenity", "--file-selection", "--directory", "--title", title],
            capture_output=True, text=True, timeout=600)
    except subprocess.TimeoutExpired:
        return ("cancel", "")
    except (OSError, ValueError) as e:
        return ("error", f"zenity failed to run: {e}")
    if proc.returncode == 0:
        return ("ok", proc.stdout.rstrip("\n"))
    if proc.returncode == 1 and not proc.stderr.strip():
        return ("cancel", "")
    return ("error", (proc.stderr.strip() or "zenity exited with an error")[:200])


_NET_FSTYPES = {"nfs", "nfs4", "cifs", "smbfs", "fuse.smbfs", "fuse.cifs",
                "9p", "glusterfs", "afs"}


def _net_mounts() -> list[tuple[str, str]]:
    """(fstype, mountpoint) pairs for mounted network filesystems, read from
    /proc/mounts. Missing/unreadable file => empty list (headless hosts
    often lack it)."""
    out: list[tuple[str, str]] = []
    try:
        with open("/proc/mounts") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 3 and parts[2] in _NET_FSTYPES:
                    out.append((parts[2], parts[1]))
    except OSError:
        pass
    return out


def _is_network_path(p: str) -> bool:
    """True when p lives on (or inside) a mounted network filesystem — the
    Linux analogue of a Windows UNC share (\\\\server\\share\\...)."""
    try:
        rp = Path(p).resolve()
    except Exception:
        return False
    for _fstype, mp in _net_mounts():
        try:
            if rp == mp or Path(mp).resolve() in rp.parents:
                return True
        except Exception:
            continue
    return False


def _register_network_root(p: str) -> bool:
    """Add p to the network_roots setting, server-side. Mirrors the UI's
    noteNetworkRoot() so a Linux network mount picked via the native dialog
    is browsable/scannable over the network (D10 additive scope, v1.2.5)."""
    s = load_settings()
    roots = s.get("network_roots")
    if not isinstance(roots, list):
        roots = []
    if p in roots:
        return False
    roots.append(p)
    s["network_roots"] = roots[:64]
    save_settings(s)
    return True


@app.post("/api/browse/native")
def api_browse_native():
    """v1.2.5 — native OS folder picker for the Windows build (user request:
    "the windows version to use the native windows file browser"). v1.2.6 —
    the Linux build gets the same treatment: zenity first (most native feel
    on desktop Linux), tkinter fallback, then 501 so the UI drops back to
    the built-in web picker. Any failure (headless host, no display, user
    cancel) falls back in the UI. UNC shares (Windows) and NFS/SMB mount
    points (Linux) picked here are registered under Settings → Network
    Roots; the response carries a `mechanism` field so the UI can report
    which dialog was used."""
    title = _NATIVE_DIALOG_TITLE
    if sys.platform.startswith("win"):
        try:
            status, val = _tkinter_dialog(title)
        except ImportError as e:
            return jsonify({"ok": False, "error": f"native dialog unavailable: {e}"}), 501
        except Exception as e:
            return jsonify({"ok": False, "error": f"native dialog failed: {e}"}), 500
        mech = "tkinter"
    elif sys.platform.startswith("linux"):
        mech, status, val = None, "error", "no native dialog mechanism available"
        for fn, name in ((_zenity_dialog, "zenity"), (_tkinter_dialog, "tkinter")):
            try:
                status, val = fn(title)
            except ImportError as e:
                status, val = "error", f"native dialog unavailable: {e}"
            except Exception as e:
                status, val = "error", str(e)
            if status != "error":
                mech = name
                break
        if status == "error":
            return jsonify({"ok": False, "error": val}), 501
    else:
        return jsonify({"ok": False,
                        "error": f"native dialog not supported on {sys.platform}"}), 501

    if status == "cancel":
        return jsonify({"ok": True, "cancelled": True, "mechanism": mech})
    # v1.2.6 — D10 allowlist parity with the web picker (/api/browse): a
    # native pick must not set an out-of-scope dest the queue will reject
    # later. UNC shares (Windows) are always allowed — the UI auto-registers
    # them via noteNetworkRoot. Linux network mounts are always allowed and
    # registered server-side below. Everything else is validated against
    # _within_roots; a 403 carries an actionable error.
    if (not val.startswith("\\\\")
            and not (sys.platform.startswith("linux") and _is_network_path(val))
            and not _within_roots(Path(val))):
        return jsonify({"ok": False,
                        "error": "selected folder is outside the browse allowlist — add it under Settings → Browse Allowlist or Network Roots"}), 403
    resp: dict = {"ok": True, "path": val, "mechanism": mech}
    if sys.platform.startswith("linux") and _is_network_path(val):
        if _register_network_root(val):
            resp["network_root"] = True
    return jsonify(resp)


@app.post("/api/open-folder")
def api_open_folder():
    data = request.get_json(silent=True) or {}
    path = data.get("path", "")
    p = Path(path).expanduser()
    if not _within_roots(p):   # xdg-open scoped to the browse allowlist
        return jsonify({"ok": False, "error": "path not in browse allowlist"}), 403
    if not p.exists():
        return jsonify({"ok": False, "error": "path does not exist"}), 400
    try:
        if sys.platform == "darwin":
            subprocess.Popen(["open", str(p)])
        elif sys.platform.startswith("linux"):
            subprocess.Popen(["xdg-open", str(p)])
        else:
            subprocess.Popen(["explorer", str(p)])
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500
    return jsonify({"ok": True})


@app.post("/api/download-file")
def api_download_file():
    # Queue a re-download for a single file (updates modal "Download new versions").
    # Same create_job flow as POST /api/jobs; dest/size fall back to the manifest
    # entry for this file, then to the default destination.
    data = request.get_json(silent=True) or {}
    repo_type = (data.get("repo_type") or "").strip()
    repo_id = (data.get("repo_id") or "").strip()
    path = (data.get("path") or "").strip()
    if not repo_type or not repo_id or not path:
        return jsonify({"ok": False, "error": "repo_type, repo_id and path are required"}), 400
    # Minimal in-flight guard: never queue a second live job for the same file.
    with JOBS_LOCK:
        for j in JOBS.values():
            if (j.repo_type, j.repo_id, j.path) == (repo_type, repo_id, path) \
                    and j.status in ("queued", "running", "paused"):
                return jsonify({"ok": True, "job_ids": [j.id], "already_queued": True})
    dest = (data.get("dest") or "").strip()
    size = data.get("size")
    try:
        for e in load_manifest():
            if (e.get("repo_type"), e.get("repo_id"), e.get("path")) == (repo_type, repo_id, path):
                # v1.2.4 — manifest stores dest_root (the repo-root dest) for
                # re-download in place. Fall back to stripping the repo path
                # from the stored dest for pre-1.2.4 entries.
                if not dest:
                    if e.get("dest_root"):
                        dest = str(e["dest_root"])
                    else:
                        old = Path(e.get("dest") or "")
                        if old.name and old.parent.is_dir():
                            dest = str(old.parent)
                if size is None:
                    size = e.get("size")   # keep None (not 0) when the entry has no size
                break
    except ValueError as err:
        return jsonify({"ok": False, "error": str(err)}), 500
    if not dest:
        dest = (load_settings().get("default_dest") or "").strip()
    if not dest:
        # B2 — same clear error as POST /api/jobs (no vague downstream collision).
        return jsonify({"ok": False, "error": "destination directory required — set one in the UI or under Settings → Default destination"}), 400
    if size is None:
        size = -1   # no size from request or manifest — cannot queue
    else:
        try:
            size = int(size)
        except (TypeError, ValueError):
            size = -1
    # D5 — explicit size 0 allowed (HF placeholder files); negative/unknown rejected
    if size < 0:
        return jsonify({"ok": False, "error": f"invalid size for {path} (must be >= 0)"}), 400
    token = data.get("token") or load_settings().get("hf_token") or None
    j = create_job(
        tab_id=data.get("tab_id", ""), repo_type=repo_type, repo_id=repo_id,
        path=path, size=size, dest=dest, token=token,
    )
    _start_next_jobs()
    return jsonify({"ok": True, "job_ids": [j.id], "dest": dest})


def load_manifest(path=None) -> list:
    p = Path(path or ACTIVE_MANIFEST)
    if not p.exists():
        return []
    try:
        data = json.loads(p.read_text())
    except Exception as e:
        raise ValueError(f"manifest corrupt ({p}): {e}") from e   # P5/C10 — never silently [] on a corrupt file
    if not isinstance(data, list):
        raise ValueError(f"manifest corrupt ({p}): expected a JSON array")
    return [e for e in data if isinstance(e, dict)]


def upsert_manifest(entry, path=None) -> None:
    p = Path(path or ACTIVE_MANIFEST)
    with MANIFEST_LOCK:   # P5/C10 — lock across the entire read-modify-write + atomic write
        entries = load_manifest(str(p))
        key = (entry.get("repo_type"), entry.get("repo_id"), entry.get("path"),
               entry.get("version", 1))
        rp = (entry.get("repo_type"), entry.get("repo_id"), entry.get("path"))
        entry.setdefault("current", True)
        # Bug-check §2.1: demote ALL rp-matches, not just
        # the ones before the key match — no early break. The old break left a
        # versioned record AFTER the v1 entry with current=True (double-current).
        replaced = False
        for i, e in enumerate(entries):
            if (e.get("repo_type"), e.get("repo_id"), e.get("path")) != rp:
                continue
            ekey = (e.get("repo_type"), e.get("repo_id"), e.get("path"), e.get("version", 1))
            if ekey == key:
                entries[i] = entry
                replaced = True
            else:
                entries[i] = {**e, "current": False}
        if not replaced:
            entries.append(entry)
        _atomic_write_text(p, json.dumps(entries, indent=2))


@app.get("/api/manifest")
def api_manifest():
    try:
        entries = load_manifest()
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 500
    return jsonify({"ok": True, "path": ACTIVE_MANIFEST, "entries": entries})


@app.post("/api/manifest/load")
def api_manifest_load():
    data = request.get_json(silent=True) or {}
    path = (data.get("path") or "").strip()
    if not path:
        return jsonify({"ok": False, "error": "No manifest path given"}), 400
    p = Path(path).expanduser()
    if not _within_roots(p):   # D10 — manifest switching scoped to the browse allowlist
        return jsonify({"ok": False, "error": "manifest path not in browse allowlist"}), 403
    if not p.exists() or not p.is_file():
        return jsonify({"ok": False, "error": f"Manifest file not found: {p}"}), 404
    try:
        entries = load_manifest(str(p))
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 500
    global ACTIVE_MANIFEST
    with MANIFEST_LOCK:
        ACTIVE_MANIFEST = str(p.resolve())
    return jsonify({"ok": True, "path": ACTIVE_MANIFEST, "entries": len(entries)})


@app.post("/api/manifest/check")
def api_manifest_check():
    data = request.get_json(silent=True) or {}
    path = (data.get("path") or "").strip() or None
    try:
        entries = load_manifest(path)
    except ValueError as err:
        return jsonify({"ok": False, "error": str(err)}), 500
    token = load_settings().get("hf_token") or None
    repos = {}
    for e in entries:
        key = (e.get("repo_type"), e.get("repo_id"))
        if not all(key): continue
        if key not in repos:
            try:
                files = list_files(key[0], key[1], token=token)
                tree = {}
                for f in files or []:
                    tree[f.get("path")] = {"size": f.get("size") or 0, "blob_id": f.get("blob_id")}
                repos[key] = tree
            except Exception as exc:
                job_logger("manifest-check").warning("live tree fetch failed for %s/%s: %s", key[0], key[1], exc)
                repos[key] = None
    rows = []
    totals = {"up_to_date": 0, "new_version": 0, "missing_locally": 0, "not_in_manifest": 0}
    for e in entries:
        # D3 — one malformed entry (hand-edited or older-version manifest) must not
        # 500 the whole check: guard per entry and classify bad data as a sentinel.
        status = note = disk = live = live_size = None
        try:
            key = (e.get("repo_type"), e.get("repo_id"))
            tree = repos.get(key) if all(key) else None
            live = tree.get(e.get("path")) if isinstance(tree, dict) else None
            local = Path(e.get("dest") or "")
            disk = local.stat().st_size if (local and local.exists() and local.is_file()) else None
            rec_size = e.get("size")
            if not local or not local.exists():
                status = "missing_locally"; note = "file missing on disk"
            elif not isinstance(rec_size, int):
                status = "missing_locally"; note = "manifest entry has no valid size — cannot verify"
            elif disk != rec_size:
                status = "missing_locally"; note = f"local size {disk} differs from recorded download size {rec_size}"
            elif tree is None:
                status = "new_version"; note = "live HF tree unreachable — cannot confirm up-to-date"
            elif live is None:
                status = "new_version"; note = "file not present in live HF tree (upstream deleted/renamed)"
            else:
                live_size = live.get("size")
                if live.get("blob_id") == e.get("hf_blob_id") and live_size == disk:
                    status = "up_to_date"; note = "matches site (blob + size)"
                else:
                    status = "new_version"; note = f"site blob/size differs from manifest (local {disk} vs site {live_size})"
        except Exception as exc:
            status = "missing_locally"; note = f"manifest entry could not be classified: {exc}"
        totals[status] += 1
        rows.append({"repo_type": e.get("repo_type"), "repo_id": e.get("repo_id"), "path": e.get("path"),
                     "status": status, "local_size": disk, "site_size": live_size if isinstance(live, dict) else None,
                     "note": note})
    for key, tree in repos.items():
        if not isinstance(tree, dict): continue
        have = {e.get("path") for e in entries if (e.get("repo_type"), e.get("repo_id")) == key}
        for p2, info in tree.items():
            if p2 not in have:
                totals["not_in_manifest"] += 1
                rows.append({"repo_type": key[0], "repo_id": key[1], "path": p2, "status": "not_in_manifest",
                             "local_size": None, "site_size": info.get("size") or 0,
                             "note": "file not in manifest (new upload on site)"})
    return jsonify({"ok": True, "path": ACTIVE_MANIFEST if not path else str(Path(path).resolve()),
                    "totals": totals, "files": rows})


@app.post("/api/jobs/<job_id>/pause")
def api_job_pause(job_id):
    j = get_job(job_id)
    if not j: return jsonify({"ok": False, "error": "not found"}), 404
    with j._lock:
        if j.status == "running" or j.status == "queued":   # gap 4 — dead retry status removed; backend never assigns it
            j.status = "paused"
            j.emit({"type": "paused"})
            return jsonify({"ok": True, "status": "paused"})
        if j.status == "paused":
            return jsonify({"ok": True, "status": "paused"})
        return jsonify({"ok": False, "error": f"cannot pause job in status {j.status}"}), 409


@app.post("/api/jobs/<job_id>/play")
def api_job_play(job_id):
    j = get_job(job_id)
    if not j: return jsonify({"ok": False, "error": "not found"}), 404
    # F1 (v1.2) — body extracted to _play_job() so global/page resume share it.
    ok, err = _play_job(j)
    if not ok:
        code = 409
        return jsonify({"ok": False, "error": err}), code
    return jsonify({"ok": True, "status": "queued"})


@app.get("/api/settings")
def api_settings_get():
    s = load_settings()
    out = dict(s)
    # D10 — never echo the HF token back to a reader. The UI keeps its own
    # client-side copy (localStorage) for API auth and shows a placeholder when
    # the token is hidden; has_token tells it whether one is set at all.
    has_token = bool(s.get("hf_token"))
    if has_token:
        out["hf_token"] = TOKEN_REDACTED
    out["has_token"] = has_token
    # D4 — surface a corrupt settings.json instead of silently reverting to defaults
    out["settings_error"] = _settings_error
    return jsonify({"ok": True, "settings": out})


@app.put("/api/settings")
def api_settings_put():
    data = request.get_json(silent=True) or {}
    s = load_settings()
    if "bandwidth_kbps" in data:
        try:
            s["bandwidth_kbps"] = float(data["bandwidth_kbps"])
        except (TypeError, ValueError):
            pass
    if "retry_delay" in data:
        try:
            s["retry_delay"] = float(data["retry_delay"])
        except (TypeError, ValueError):
            pass
    if "max_retries" in data:
        try:
            s["max_retries"] = int(data["max_retries"])
        except (TypeError, ValueError):
            pass
    if "max_concurrent" in data:
        try:
            v = int(data["max_concurrent"])
            if 1 <= v <= 64: s["max_concurrent"] = v
        except (TypeError, ValueError): pass
    if "segments_per_file" in data:
        # D8 — out-of-range values used to be silently dropped; tell the client.
        try:
            v = int(data["segments_per_file"])
        except (TypeError, ValueError):
            v = None
        if v is None or not (1 <= v <= 64):
            return jsonify({"ok": False, "error": f"segments_per_file must be an integer between 1 and 64 (got {data['segments_per_file']!r})"}), 400
        s["segments_per_file"] = v
    if "hf_token" in data:
        t = "" if data["hf_token"] is None else str(data["hf_token"]).strip()
        # D10 — never persist the redaction marker back into settings. E1: the marker
        # begins with "\n\n", so compare against the STRIPPED marker — a round-tripping
        # client sends the marker back verbatim and .strip() would otherwise never match.
        if t != TOKEN_REDACTED.strip():
            s["hf_token"] = t
    if "default_dest" in data:
        s["default_dest"] = ("" if data["default_dest"] is None else str(data["default_dest"])).strip()
    if "network_roots" in data:
        # v1.2.5 — network paths (UNC shares / NFS-SMB mounts) the picker may
        # browse and save into. Additive to the D10 browse allowlist.
        nr = data["network_roots"]
        if not isinstance(nr, list):
            return jsonify({"ok": False, "error": "network_roots must be a list of paths"}), 400
        cleaned: list[str] = []
        for r in nr:
            r = str(r).strip()
            if r and r not in cleaned:
                cleaned.append(r)
        s["network_roots"] = cleaned[:64]
    save_settings(s)
    out = dict(s)
    # D10 — redact the token in the response too; the client just wrote it and
    # keeps its own copy. Uniform redaction across GET/PUT.
    if out.get("hf_token"):
        out["hf_token"] = TOKEN_REDACTED
    out["has_token"] = bool(s.get("hf_token"))
    out["settings_error"] = _settings_error
    return jsonify({"ok": True, "settings": out})


def main():
    parser = argparse.ArgumentParser(description=APP_NAME)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args()

    global BOUND_PORT
    BOUND_PORT = args.port

    print(f"{APP_NAME} v{VERSION}")
    print(f"Serving on http://{args.host}:{args.port}")
    server_logger.info("%s v%s starting on %s:%s", APP_NAME, VERSION, args.host, args.port)
    if not args.no_browser:
        try:
            import webbrowser
            webbrowser.open(f"http://{args.host}:{args.port}")
        except Exception:
            pass
    threading.Thread(target=_stall_watchdog_loop, daemon=True, name="stall-watchdog").start()
    app.run(host=args.host, port=args.port, debug=False, threaded=True)


if __name__ == "__main__":
    main()
