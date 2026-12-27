# Changelog

## v1.2.4 — 2026-12-27 — Initial public release

First public release of HF-Harvester: a local web app for browsing and
downloading files from Hugging Face repositories (models, datasets, spaces).

**Folder structure is preserved 1:1.** A repository file at relative path `P`
is written to `dest/P`, with intermediate directories created as needed — the
same layout `snapshot_download` produces. Root-level files are unchanged.

### Highlights

- **Repo browsing** — paste a repository URL; every downloadable file is listed
  with its size; download any selective subset.
- **Collision-safe destination** — files are matched by their preserved
  relative path, never by basename alone. Identical files (SHA256-verified
  where the API publishes a hash) are skipped without re-downloading; a
  different file at the same path raises an explicit decision (overwrite / keep
  both / skip) — never a silent overwrite, never a false "already downloaded".
- **Pause / resume** — completed bytes stay on disk and resume continues from
  the recorded offset. Segmented multi-connection downloads keep per-segment
  sidecar state, so partial transfers survive restarts.
- **Destination inventory** — the UI shows what is actually in the destination
  folder (file count, size on disk, captured timestamp) instead of guessing.
- **Update checking** — a manifest plus SHA256 comparator reports
  `up_to_date`, `new_version`, or `missing_locally` per file.
- **Throughput controls** — bandwidth cap, retry policy with bounded backoff,
  configurable max-concurrent jobs, and a stall watchdog that surfaces visible
  errors instead of hanging.
- **Path safety** — repository paths are sanitized (`..`, absolute paths, and
  Windows drive segments are dropped); traversal attempts stay contained within
  the destination folder.

### Compatibility note

Downloads written by earlier versions used a flat layout (all files in the
destination root). Those files are retained and reported as orphans — never
deleted, never vouched — and re-downloading a repository creates the nested
copies alongside them.

### Testing

Regression suite of 56 tests (`collision_suite.py`), including live end-to-end
verification against the Hugging Face API: nested-path preservation, traversal
safety, pause/resume offsets, segmented resume, cancel cleanup, and
collision-decision handling.

### License

Apache-2.0 — see `LICENSE`.
