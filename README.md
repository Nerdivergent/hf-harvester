# HF-Harvester

A local web app for downloading files from Hugging Face repos (models, datasets, spaces).
Flask backend + single-page vanilla-JS frontend, localhost-only, no build step.

## Features

- Folder structure preserved 1:1 — a file at repo-relative path `onnx/model.onnx` lands at `dest/onnx/model.onnx`, intermediate dirs created as needed; root-level files are unchanged. Same layout as HF's `snapshot_download`.
- Destination collision safety — before downloading, the destination is scanned and matched against the selection by repo-relative path. Identical files (sha256-verified) are skipped without re-downloading; files that differ at the destination get an honest "differs at dest" warning, never a false vouch. You can keep both as versioned copies (they stay in the file's own directory), overwrite, or ignore.
- Paste a repo URL (`https://huggingface.co/models/owner/repo`, `/datasets/...`, `/spaces/...`) → list every downloadable file with sizes (GB / MB)
- Select individual files; live totalizer shows selected count + total size
- Browser-style tabs — each tab is one repo session with its own file list, settings and per-file progress rows (no separate job section)
- Per-tab destination directory (folder picker + path) — native OS folder dialog on Windows (`tkinter`) and Linux (`zenity`, falling back to `tkinter`); network shares/mounts picked there auto-register under Settings → Network Roots
- Optional HF access token (settings) — wired for gated/private repos; not yet end-to-end verified against a live gated repo
- Bandwidth cap (KB/s or MB/s, app-wide), applied to all downloads
- Automatic retry of failed downloads (configurable retry delay and max retries); jobs stalled with no progress for 180 s fail visibly and expose a per-row Retry button
- Max concurrent downloads (`max_concurrent`) — jobs queue; at most N run at once
- Fragmented multi-connection downloads (`segments_per_file`) — files split into contiguous ranges, each on its own connection; per-segment resume via sidecar JSON
- Manifest + SHA256 comparator — `manifest.json` records completed downloads with sha256 + HF blob id; "Check for updates" compares local vs live tree API (up_to_date / new_version / missing_locally)
- Pause/Play per row — pause keeps bytes on disk, releases the concurrency slot; play resumes via Range from existing bytes
- ETA shown as HH:MM:SS on one line
- Port 8346

## Requirements

- Python 3.10+
- Linux / macOS / Windows

## Quick start

```bash
./start.sh          # Linux / macOS
start.bat           # Windows (cmd)
start.ps1           # Windows (PowerShell)
```

First run creates `venv/` and installs `requirements.txt`. The app launches on `http://127.0.0.1:8346` and opens the browser.

Manual launch:

```bash
python3 -m venv venv
venv/bin/pip install -r requirements.txt
venv/bin/python app.py --host 127.0.0.1 --port 8346
```

## Usage

1. Paste a repo URL in the tab and click **Fetch files**
2. Toggle files on/off — the totalizer updates live
3. Set a destination directory (Browse… or type a path)
4. Click **Download selected** — per-file progress rows show live progress
5. Failed downloads auto-restart after the configured delay (see Settings)

## Settings

Gear icon → Settings drawer:

- Bandwidth cap (KB/s or MB/s; 0 = unlimited)
- Retry delay (5s / 10s / 30s / 1min / 5min / 15min / custom)
- Max retries
- HF access token (`hf_…`)
- Default destination
- Max concurrent downloads (default 3; jobs queue beyond the cap)
- Segments per file (default 4; 1 = single connection)

## Ports

- 8346 (default) — override with `PORT=8347 ./start.sh` or `--port`

## Notes

- Localhost-only bind (`127.0.0.1`)
- Progress is streamed over SSE (`/api/jobs/<id>/events`)
- `settings.json`, `downloads/`, `logs/*.log`, `dist/` and `*.zip` are gitignored

## SSE contract

`GET /api/jobs/<id>/events` streams Server-Sent Events. Query param `since` (or `Last-Event-ID`) replays buffered events with `seq > since`. The stream closes after the terminal `done` event (or when the worker exits without one). The server emits a `: hb` keepalive comment every 15 s while idle.

Event types emitted (all carry `seq` and `ts`):

- `status` — job status transition (`running`, `queued`)
- `paused` — worker stopped; bytes stay on disk; concurrency slot released
- `resumed` — paused job re-queued by Play
- `progress` — `{downloaded, size, speed}`
- `file_done` — `{bytes}` (plus `skipped: true` and a `reason` when a collision skip avoided I/O)
- `file_retry` — a failed attempt is being retried
- `file_failed` — `{error}`
- `collision` — `{job_id, path, existing, incoming, verified}` — job parked for a keep_both/overwrite/ignore decision
- `low_space` — `{required, free}` — disk-headroom guard warning
- `priority` — `{priority}` — queue priority changed
- `done` — `{status: "cancelled"}` (only cancellation emits a terminal event)

The stream closes after a terminal `done` event, or when the job reaches a terminal state and its worker exits — successful and failed jobs close the stream without a `done` event; the final state lives on the job.

**Re-subscribe-after-`/retry` contract:** `POST /api/jobs/<id>/retry` clears the event ring buffer and seq counter, resets the cancel event and generation, and re-queues the job. A client that was subscribed to the old stream must close it and open a fresh `EventSource` on `/api/jobs/<id>/events` — the new stream replays only events emitted after the retry. Do not reuse the old stream after a retry; it will not see the re-queued job's events.

## Version history

See [CHANGELOG.md](CHANGELOG.md).

## License

Apache License 2.0 — see [LICENSE](LICENSE).