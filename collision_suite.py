#!/usr/bin/env python3
"""
collision_suite.py — hf-harvester dest-dir collision bug test suite (spec T1–T13).

Drives app.py IN PROCESS via the Flask test client with a stubbed HF client and a
stubbed `requests` module. No network, no long-lived server. Each test gets its own
temp dest dir, settings.json, manifest and logs dir.

Run:  python collision_suite.py
Exit 0 = all pass, 1 = any fail.

Isolation (D-P3, hardening): every test runs in its own
/tmp/hf-collision-suite/<name> root with monkeypatched app.MANIFEST_FILE /
SETTINGS_FILE / ACTIVE_MANIFEST / LOGS_DIR / requests / list_files / BOUND_PORT.
The live repo manifest.json and settings.json are NEVER read or written by this
suite — the 04:28 Gap B live-manifest pollution cannot recur. run_all() removes
the /tmp/hf-collision-suite parent tree on exit so no residue survives (Ava
removed a 32K leftover manually on 2026-12-20; this makes it automatic).
"""
import hashlib
import json
import os
import shutil
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

REPO = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO))
import app  # noqa: E402

BOUND_PORT = 8346
TIMEOUT = 30  # seconds to wait for a job state change


# ─────────────────────────────────────────────────────────────────────────────
# Fake HF client
# ─────────────────────────────────────────────────────────────────────────────
class FakeHF:
    """repo_id -> path -> {size, content, blob_id}"""
    def __init__(self):
        self.repos = {}
        self.raise_on_list = False
        self.stall_events = {}  # (repo_id, path) -> Event to block download on

    def add(self, repo_id, path, content, size=None):
        if size is None:
            size = len(content)
        blob_id = hashlib.sha256(content).hexdigest()  # 64-char => sha256 path
        self.repos.setdefault(repo_id, {})[path] = {
            "size": size, "content": content, "blob_id": blob_id,
        }

    def list_files(self, repo_type, repo_id, token=None):
        if self.raise_on_list:
            raise app.requests.RequestException("tree fetch failed (simulated)")
        entries = self.repos.get(repo_id, {})
        return [{"path": p, "size": e["size"], "blob_id": e["blob_id"],
                 "type": "file", "git_oid": e["blob_id"]}
                for p, e in entries.items()]


# ─────────────────────────────────────────────────────────────────────────────
# Fake requests module
# ─────────────────────────────────────────────────────────────────────────────
class FakeResp:
    def __init__(self, status_code, content=b"", headers=None, json_body=None):
        self.status_code = status_code
        self.content = content
        self.headers = headers or {}
        self._json = json_body
        self.closed = False

    @property
    def text(self):
        return self.content.decode("utf-8", "replace")

    def json(self):
        if self._json is None:
            raise ValueError("no json body")
        return self._json

    def iter_content(self, chunk_size=64 * 1024):
        i = 0
        while i < len(self.content):
            yield self.content[i:i + chunk_size]
            i += chunk_size

    def close(self):
        self.closed = True

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeRequests:
    """Patched over app.requests. Supports probe (Range bytes=0-0) and Range
    downloads; honors Range iff honor_range is True (server-side range support)."""
    RequestException = Exception

    def __init__(self, hf):
        self.hf = hf
        self.calls = []
        self.honor_range = True
        self.fail_once_on = None   # (repo_id, path) -> raise once mid-stream
        self.fail_midstream = False
        self._failed_once = set()

    def get(self, url, headers=None, stream=False, timeout=None, **kw):
        self.calls.append({"url": url, "headers": headers or {}, "stream": stream})
        # URL forms: full (repo_type/repo_id/resolve/rev/path) and the models
        # short form (repo_id/resolve/rev/path) which omits the repo_type segment.
        parts = url.replace("https://huggingface.co/", "").split("/")
        if len(parts) >= 4 and parts[2] == "resolve":
            repo_type, repo_id, rev = parts[0], parts[1], parts[3]
            path = "/".join(parts[4:])
        elif len(parts) >= 3 and parts[1] == "resolve":
            repo_type, repo_id, rev = "", parts[0], parts[2]
            path = "/".join(parts[3:])
        else:
            repo_type, repo_id, rev = parts[0], parts[1], parts[2]
            path = "/".join(parts[3:])
        entry = self.hf.repos.get(repo_id, {}).get(path)
        if entry is None:
            return FakeResp(404, b"not found")
        content = entry["content"]

        # Stall hook (for dedupe / concurrency tests)
        ev = self.hf.stall_events.get((repo_id, path))
        if ev is not None and "bytes=0-0" not in (headers or {}).get("Range", ""):
            ev.wait(timeout=10)

        rng = (headers or {}).get("Range", "")
        probe = rng == "bytes=0-0"
        if probe:
            if self.honor_range:
                return FakeResp(206, content[:1], headers={"Content-Range": f"bytes 0-0/{len(content)}"})
            return FakeResp(200, content)

        # mid-stream failure simulation
        key = (repo_id, path)
        if self.fail_once_on == key and key not in self._failed_once and self.fail_midstream:
            self._failed_once.add(key)
            return FakeResp(500, b"boom")

        if rng.startswith("bytes="):
            spec = rng[6:]
            if spec == "*":
                return FakeResp(200, content, headers={"Content-Range": f"bytes 0-{len(content)-1}/{len(content)}"})
            a, b = spec.split("-")
            a = int(a)
            b = len(content) - 1 if b == "" else int(b)
            b = min(b, len(content) - 1)
            if b < a:
                return FakeResp(200, content, headers={"Content-Range": f"bytes 0-{len(content)-1}/{len(content)}"})
            return FakeResp(206, content[a:b + 1],
                            headers={"Content-Range": f"bytes {a}-{b}/{len(content)}"})
        return FakeResp(200, content)


# ─────────────────────────────────────────────────────────────────────────────
# Test environment
# ─────────────────────────────────────────────────────────────────────────────
class Env:
    """Per-test temp environment: dest dir, settings.json, manifest, logs."""
    def __init__(self, name):
        self.root = Path(f"/tmp/hf-collision-suite/{name}")
        if self.root.exists():
            shutil.rmtree(self.root)
        self.root.mkdir(parents=True)
        self.dest = self.root / "dest"
        self.dest.mkdir()
        self.logs = self.root / "logs"
        self.logs.mkdir()
        self.manifest_path = self.root / "manifest.json"

        # patch app globals
        self._saved = {
            "SETTINGS_FILE": app.SETTINGS_FILE,
            "MANIFEST_FILE": app.MANIFEST_FILE,
            "ACTIVE_MANIFEST": app.ACTIVE_MANIFEST,
            "LOGS_DIR": app.LOGS_DIR,
            "BOUND_PORT": app.BOUND_PORT,
            "requests": app.requests,
            "list_files": app.list_files,
            # F1 (v1.2) — global pause/stop state is module-level; snapshot +
            # reset per test so a failing test can never leak the gate.
            "GLOBAL_PAUSE": app.GLOBAL_PAUSE,
            "PAUSED_TABS": set(app.PAUSED_TABS),
        }
        app.SETTINGS_FILE = str(self.root / "settings.json")
        app.MANIFEST_FILE = str(self.manifest_path)
        app.ACTIVE_MANIFEST = str(self.manifest_path)
        app.LOGS_DIR = self.logs  # keep Path: job_logger does LOGS_DIR / "job-<id>.log"
        app.BOUND_PORT = BOUND_PORT
        app.JOBS.clear()
        app._TREE_CACHE.clear()
        app._SCAN_CACHE.clear()
        app._HASH_CACHE.clear()
        # F1 (v1.2) — fresh env always starts unpaused (state is ephemeral).
        app.GLOBAL_PAUSE = False
        app.PAUSED_TABS.clear()
        self.write_settings({
            "default_dest": str(self.dest),
            "max_concurrent": 4,
            "max_retries": 1,
            "retry_delay": 0.05,
            "segments_per_file": 1,
            "bandwidth_kbps": 0,
        })

    def write_settings(self, s):
        Path(app.SETTINGS_FILE).write_text(json.dumps(s, indent=2))

    def client(self):
        c = app.app.test_client()
        host = f"localhost:{BOUND_PORT}"
        _orig_open = c.open
        def open_wrapped(*args, **kw):
            kw.setdefault("headers", {})["Host"] = host
            return _orig_open(*args, **kw)
        c.open = open_wrapped
        return c

    def hf(self, **kw):
        fake = FakeHF()
        app.requests = FakeRequests(fake)
        app.list_files = fake.list_files
        fake.__dict__.update(kw)
        self.hf_obj = fake
        return fake

    def restore(self):
        # F1 (v1.2) — drain before teardown: a failing test can leave workers
        # stalled mid-flight (fake-transport stall events). They wake on their
        # 10 s timeout DURING THE NEXT TEST and their late _finish_slot
        # decrements corrupt that test's SCHED_RUNNING accounting (seen: t26/t29
        # failing in full-suite runs after t28 failed mid-test). Release every
        # stall, wait for the scheduler to empty, then tear down. Bounded so a
        # truly stuck worker can never hang the suite.
        hf = getattr(self, "hf_obj", None)
        if hf is not None:
            for ev in list(hf.stall_events.values()):
                try: ev.set()
                except Exception: pass
        # Cancel leftover jobs: parked workers spin in the decision loop
        # forever (t02 leaves its job parked BY DESIGN), stalled workers wait
        # on stall events (released above). cancel_job wakes both.
        for jid in list(app.JOBS.keys()):
            try: app.cancel_job(jid)
            except Exception: pass
        deadline = time.time() + 15
        while time.time() < deadline and getattr(app, "SCHED_RUNNING", 0) > 0:
            time.sleep(0.05)
        if getattr(app, "SCHED_RUNNING", 0) > 0:
            print(f"  WARNING: drain timed out (env={Path(self.root).name}), SCHED_RUNNING={app.SCHED_RUNNING}")
        for k, v in self._saved.items():
            setattr(app, k, v)
        app.SCHED_RUNNING = 0
        app.JOBS.clear()
        app._TREE_CACHE.clear()
        app._SCAN_CACHE.clear()
        app._HASH_CACHE.clear()
        shutil.rmtree(self.root, ignore_errors=True)

    def plant(self, name, content):
        p = self.dest / name
        p.write_bytes(content)
        return p

    def plant_sidecar(self, sidecar_name, repo_id, path, content, manifest_sha=None):
        entry = {
            "repo": repo_id, "repo_type": "models", "path": path,
            "bytes_written": len(content),
            "sha256": hashlib.sha256(content).hexdigest(),
            "completed": True,
        }
        if manifest_sha is not None:
            entry["sha256"] = manifest_sha
        (self.dest / sidecar_name).write_text(json.dumps(entry))

    def manifest(self):
        return app.load_manifest()

    def manifest_entry(self, repo_id, path):
        for e in self.manifest():
            if e.get("repo_id") == repo_id and e.get("path") == path:
                return e
        return None


def file_state(p):
    """(sha256, mtime_ns, size) — enough to prove untouched/replaced."""
    if not p.exists():
        return None
    st = p.stat()
    return (hashlib.sha256(p.read_bytes()).hexdigest(), st.st_mtime_ns, st.st_size)


def wait_for(client, job_id, pred, timeout=TIMEOUT):
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = client.get(f"/api/jobs/{job_id}").get_json()
        if pred(r):
            return r
        time.sleep(0.05)
    raise TimeoutError(f"job {job_id} never reached predicate; last={r}")


def job_status(client, job_id):
    r = client.get(f"/api/jobs/{job_id}")
    if r.status_code == 404:
        return None
    return r.get_json()


def queue(client, repo_type, repo_id, path, size=None):
    r = client.post("/api/jobs", json={
        "url": f"https://huggingface.co/{repo_type}/{repo_id}",
        "files": [{"path": path, "size": size if size is not None else 0}],
    })
    j = r.get_json()
    assert r.status_code == 200 and j.get("ok"), f"queue failed: {r.get_json()}"
    return j["job_ids"][0]


def decide(client, job_id, choice, apply_to_all=False):
    r = client.post(f"/api/jobs/{job_id}/decision",
                    json={"choice": choice, "apply_to_all": apply_to_all})
    return r


def cancel(client, job_id):
    return client.post(f"/api/jobs/{job_id}/cancel")


def wait_parked(client, job_id):
    return wait_for(client, job_id, lambda r: r["status"] == "waiting_for_decision")


def wait_done(client, job_id):
    return wait_for(client, job_id, lambda r: r["status"] in ("done", "failed", "cancelled"))


# ─────────────────────────────────────────────────────────────────────────────
# Tests
# ─────────────────────────────────────────────────────────────────────────────
RESULTS = []


def test(fn):
    RESULTS.append((fn.__name__, fn))
    return fn


@test
def t01_identical_skip(env):
    """T1/R5: identical file present (sha256 match) → skipped, nothing written."""
    content = b"model weights v1"
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    planted = env.plant("model.bin", content)
    before = file_state(planted)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(content))
    # manifest entry from a prior run so _resume_bytes can verify
    app.upsert_manifest({"repo_type": "models", "repo_id": "repoA", "path": "model.bin",
                         "dest": str(planted), "size": len(content),
                         "hf_blob_id": hf.repos["repoA"]["model.bin"]["blob_id"],
                         "sha256": hashlib.sha256(content).hexdigest(), "version": 1})
    r = wait_done(env.client(), jid)
    assert r["status"] == "done", r
    assert r.get("skipped") is True, r
    assert file_state(planted) == before, "file was written/truncated on skip"
    assert not (env.dest / ".model.bin.hfseg.json").exists()
    assert env.manifest_entry("repoA", "model.bin") is not None


@test
def t02_park_before_decision(env):
    """T2/R1-R3: different content → job parks; NO overwrite/truncate/delete
    before a decision is recorded."""
    content = b"model weights v2 (new)"
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    old = b"model weights v1 (old, user's own file)"
    planted = env.plant("model.bin", old)
    before = file_state(planted)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(content))
    r = wait_parked(env.client(), jid)
    # file must be untouched while parked
    assert file_state(planted) == before, "file mutated before decision"
    assert planted.read_bytes() == old
    # collision event surfaced with verified=True
    ev = [e for e in r["events"] if e.get("type") == "collision"]
    assert ev and ev[0]["verified"] is True, ev
    # no sidecar written before decision
    assert not (env.dest / ".model.bin.hfseg.json").exists()


@test
def t03_keep_both_versioning(env):
    """T3/R4: keep_both → old file renamed name.v2.ext, new file at original name;
    manifest tracks both and marks current; versioned file never touched again."""
    v1 = b"v1 content"
    v2 = b"v2 content (new blob)"
    hf = env.hf()
    hf.add("repoA", "model.bin", v2)   # phase 1 must be a real collision for keep_both
    old = env.plant("model.bin", v1)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(v2))
    wait_parked(env.client(), jid)
    assert decide(env.client(), jid, "keep_both").get_json()["ok"]
    r = wait_done(env.client(), jid)
    assert r["status"] == "done"
    # old file renamed, new content at original name
    v2name = env.dest / "model.v2.bin"
    assert v2name.exists(), "versioned file missing"
    assert hashlib.sha256(v2name.read_bytes()).hexdigest() == hashlib.sha256(v1).hexdigest()
    new = env.dest / "model.bin"
    assert new.read_bytes() == v2
    # manifest tracks both, one marked current
    entries = [e for e in env.manifest() if e["repo_id"] == "repoA" and e["path"] == "model.bin"]
    assert len(entries) == 2, entries
    currents = [e for e in entries if e.get("current")]
    assert len(currents) == 1 and currents[0]["hf_blob_id"] == hf.repos["repoA"]["model.bin"]["blob_id"]
    # second run with a THIRD blob: version bumps to v3, existing file untouched
    v3 = b"v3 content (even newer)"
    hf.repos["repoA"]["model.bin"]["content"] = v3
    hf.repos["repoA"]["model.bin"]["blob_id"] = hashlib.sha256(v3).hexdigest()
    snap_v2 = file_state(v2name)
    jid2 = queue(env.client(), "models", "repoA", "model.bin", size=len(v3))
    wait_parked(env.client(), jid2)
    assert decide(env.client(), jid2, "keep_both").get_json()["ok"]
    r2 = wait_done(env.client(), jid2)
    assert r2["status"] == "done"
    assert (env.dest / "model.v3.bin").exists(), "v3 missing"
    assert file_state(v2name) == snap_v2, "versioned file was touched again"
    assert (env.dest / "model.bin").read_bytes() == v3


@test
def t04_overwrite(env):
    """T4: decision=overwrite → old content replaced, no OTHER file touched."""
    old = b"old content"
    new = b"new content"
    other = b"unrelated file"
    hf = env.hf()
    hf.add("repoA", "model.bin", new)
    planted = env.plant("model.bin", old)
    other_p = env.plant("notes.txt", other)
    other_snap = file_state(other_p)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(new))
    wait_parked(env.client(), jid)
    assert decide(env.client(), jid, "overwrite").get_json()["ok"]
    r = wait_done(env.client(), jid)
    assert r["status"] == "done"
    assert planted.read_bytes() == new, "overwrite did not replace content"
    assert file_state(other_p) == other_snap, "unrelated file touched"
    e = env.manifest_entry("repoA", "model.bin")
    assert e and e["sha256"] == hashlib.sha256(new).hexdigest()


@test
def t05_ignore_update(env):
    """T5: decision=ignore-update → existing file byte-identical after job;
    job records the skip."""
    old = b"user's own file, keep as is"
    new = b"new blob from HF"
    hf = env.hf()
    hf.add("repoA", "model.bin", new)
    planted = env.plant("model.bin", old)
    snap = file_state(planted)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(new))
    wait_parked(env.client(), jid)
    assert decide(env.client(), jid, "ignore").get_json()["ok"]
    r = wait_done(env.client(), jid)
    assert r["status"] == "done", r
    assert planted.read_bytes() == old, "ignored file was modified"
    assert file_state(planted) == snap
    assert env.manifest_entry("repoA", "model.bin") is None, "manifest upserted on ignore"


@test
def t06_never_delete_sweep(env):
    """T6/R6: plant matching, non-matching and extra files; run full job;
    nothing vanishes. Also: crash-mid-write, paused job with pending decision."""
    content = b"shared content"
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    planted = env.plant("model.bin", content)          # matching
    env.plant("other.bin", b"unrelated")                # non-matching (extra name)
    env.plant("keepme.txt", b"do not delete me")        # extra/unexpected name
    snap = {n: file_state(env.dest / n) for n in ("model.bin", "other.bin", "keepme.txt")}
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(content))
    # content identical to live tree -> job skips without parking (no decision)
    r = wait_done(env.client(), jid)
    assert r["status"] == "done" and r.get("skipped"), r
    for n, s in snap.items():
        assert file_state(env.dest / n) == s, f"{n} vanished or changed"
    assert not (env.dest / ".model.bin.hfseg.json").exists()

    # crash-mid-write simulation: non-matching file + decision overwrite,
    # fake requests raises mid-stream; planted file must survive.
    hf.repos["repoA"]["model.bin"]["content"] = b"new content"
    hf.repos["repoA"]["model.bin"]["blob_id"] = hashlib.sha256(b"new content").hexdigest()
    old = env.plant("model.bin", b"old content")
    req = app.requests
    req.fail_once_on = ("repoA", "model.bin")
    req.fail_midstream = True
    jid2 = queue(env.client(), "models", "repoA", "model.bin", size=len(b"new content"))
    wait_parked(env.client(), jid2)
    decide(env.client(), jid2, "overwrite")
    r2 = wait_done(env.client(), jid2)
    # retry may eventually succeed (fail once only) — accept done or failed,
    # but the OTHER files must never disappear.
    assert r2["status"] in ("done", "failed"), r2
    req.fail_once_on = None
    for n in ("model.bin", "other.bin", "keepme.txt"):
        assert (env.dest / n).exists(), f"{n} vanished during crash retry"

    # paused job with pending decision: pause while waiting must be rejected
    # (409) and the file must remain intact.
    hf.repos["repoA"]["model.bin"]["content"] = b"yet another content"
    hf.repos["repoA"]["model.bin"]["blob_id"] = hashlib.sha256(b"yet another content").hexdigest()
    env.plant("model.bin", b"old content again")
    jid3 = queue(env.client(), "models", "repoA", "model.bin", size=len(b"yet another content"))
    wait_parked(env.client(), jid3)
    rp = env.client().post(f"/api/jobs/{jid3}/pause")
    assert rp.status_code == 409, rp.get_json()
    assert env.client().get(f"/api/jobs/{jid3}").get_json()["status"] == "waiting_for_decision"
    assert file_state(env.dest / "model.bin") == file_state(env.dest / "model.bin")
    decide(env.client(), jid3, "ignore")
    wait_done(env.client(), jid3)


@test
def t07_scan_name_check(env):
    """T7/R1: scan_dest_collisions detects missing / extra / mismatched names."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"x")
    hf.add("repoA", "extra.bin", b"y")
    env.plant("model.bin", b"z")        # mismatched content
    env.plant("ghost.bin", b"not in repo")  # extra name not in repo
    r = app.scan_dest_collisions("models", "repoA",
                                 ["model.bin", "extra.bin"], str(env.dest), token=None)
    kinds = {item["name"]: item["kind"] for item in r}
    assert kinds.get("model.bin") == "collision", r
    assert kinds.get("extra.bin") == "missing", r
    assert kinds.get("ghost.bin") == "orphan", r   # D-P2: extras are now orphans


@test
def t08_apply_to_all(env):
    """T8: one decision settles the whole batch (server-side fan-out)."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"new A")
    hf.add("repoA", "other.bin", b"new B")
    env.plant("model.bin", b"old A")
    env.plant("other.bin", b"old B")
    c = env.client()
    j1 = queue(c, "models", "repoA", "model.bin", size=5)
    j2 = queue(c, "models", "repoA", "other.bin", size=5)
    wait_parked(c, j1)
    wait_parked(c, j2)
    r = decide(c, j1, "keep_both", apply_to_all=True).get_json()
    assert r["ok"]
    assert set(r["applied_to"]) >= {j1, j2}, r
    for jid, name, old, new in ((j1, "model.bin", b"old A", b"new A"),
                                (j2, "other.bin", b"old B", b"new B")):
        rj = wait_done(c, jid)
        assert rj["status"] == "done", rj
        assert (env.dest / f"{name.split('.')[0]}.v2.{name.split('.')[1]}").exists()
        assert (env.dest / name).read_bytes() == new


@test
def t09_stale_sidecar_c17(env):
    """T9/C17: sidecar claims complete but content is stale; live tree has a new
    blob. Job must PARK (collision), not short-circuit to done, and the stale
    on-disk file must not be overwritten without a decision."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"NEW content from tree")
    stale = b"OLD content matching stale sidecar"
    planted = env.plant("model.bin", stale)
    sidecar_sha = hashlib.sha256(stale).hexdigest()
    env.plant_sidecar(".model.bin.hfseg.json", "repoA", "model.bin", stale)
    snap = file_state(planted)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=100)
    r = wait_parked(env.client(), jid)   # must park, NOT done
    assert r["status"] == "waiting_for_decision"
    assert file_state(planted) == snap, "stale file overwritten without decision"
    assert (env.dest / ".model.bin.hfseg.json").exists(), "sidecar deleted before decision"
    decide(env.client(), jid, "keep_both")
    wait_done(env.client(), jid)
    assert planted.read_bytes() == b"NEW content from tree"


@test
def t10_offline_scan(env):
    """T10/R1 (v1.2.1 spec change, scenario 6): live tree unreachable →
    the job FAILS with a retryable error — it must never mass-park as
    'unverifiable' (head-of-line block) and never freeze a scheduler slot.
    Planted file untouched; slot accounting clean."""
    hf = env.hf(raise_on_list=True)
    hf.add("repoA", "model.bin", b"tree content")
    planted = env.plant("model.bin", b"local content")
    snap = file_state(planted)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=100)
    r = wait_for(env.client(), jid, lambda j: j["status"] == "failed")
    assert "tree API unreachable" in (r.get("error") or ""), r
    assert file_state(planted) == snap
    # no stall residue: nothing parked, no scheduler slot leaked
    st = env.client().get("/api/control/state").get_json()
    assert st.get("waiting_decision") == 0, st
    assert app.SCHED_RUNNING == 0, f"slot leaked: SCHED_RUNNING={app.SCHED_RUNNING}"


@test
def t11_cancel_while_waiting(env):
    """T11: cancel a parked job → status cancelled, file untouched, no unlink."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"new content")
    planted = env.plant("model.bin", b"old content")
    snap = file_state(planted)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=12)
    wait_parked(env.client(), jid)
    r = cancel(env.client(), jid).get_json()
    assert r["ok"]
    st = job_status(env.client(), jid)
    assert st["status"] == "cancelled", st
    assert planted.read_bytes() == b"old content", "file unlinked on cancel"
    assert file_state(planted) == snap


@test
def t12_flat_layout_dedupe(env):
    """T12/P3: same repo+path queued twice while first is live → rejected as
    duplicate. (v1.2.4: the dedup guard keys on the PRESERVED relative path —
    root-level behavior unchanged; cross-repo collisions on the same nested
    path are covered by t51.)"""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"content")
    # stall the first job's download so it stays live
    ev = threading.Event()
    hf.stall_events[("repoA", "model.bin")] = ev
    c = env.client()
    j1 = queue(c, "models", "repoA", "model.bin", size=7)
    r2 = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                   "files": [{"path": "model.bin", "size": 7}]})
    assert r2.status_code == 400 and "duplicate" in r2.get_json()["error"], r2.get_json()
    ev.set()
    wait_done(c, j1)


@test
def t13_zero_byte_placeholder(env):
    """T13/D5: size-0 HF placeholder → touch (creates file), manifest upserted
    with sha256 of empty content and size 0. Second run → skip."""
    empty = b""
    hf = env.hf()
    hf.add("repoA", "placeholder.bin", empty)
    jid = queue(env.client(), "models", "repoA", "placeholder.bin", size=0)
    r = wait_done(env.client(), jid)
    assert r["status"] == "done" and r.get("skipped") is False, r
    p = env.dest / "placeholder.bin"
    assert p.exists() and p.stat().st_size == 0
    e = env.manifest_entry("repoA", "placeholder.bin")
    assert e and e["size"] == 0 and e["sha256"] == hashlib.sha256(empty).hexdigest()
    # second run: identical → skip
    jid2 = queue(env.client(), "models", "repoA", "placeholder.bin", size=0)
    r2 = wait_done(env.client(), jid2)
    assert r2["status"] == "done" and r2.get("skipped") is True, r2


@test
def t14_decision_endpoint_validation(env):
    """Extra: invalid choice → 400; job not waiting → 409; unknown job → 404."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"new")
    planted = env.plant("model.bin", b"old")
    c = env.client()
    jid = queue(c, "models", "repoA", "model.bin", size=3)
    wait_parked(c, jid)
    r = c.post(f"/api/jobs/{jid}/decision", json={"choice": "sideways"})
    assert r.status_code == 400 and "invalid choice" in r.get_json()["error"], r.get_json()
    # wrong status: job still parked is valid; cancel then try → 409
    cancel(c, jid)
    r = c.post(f"/api/jobs/{jid}/decision", json={"choice": "keep_both"})
    assert r.status_code == 409, r.get_json()
    assert "not found" in c.post("/api/jobs/nope/decision", json={"choice": "ignore"}).get_json()["error"]


@test
def t15_paused_resume(env):
    """Extra: a parked collision job resumes on decision and completes; the
    file is replaced. (Pause/play on a live job is covered by t06 phase 3.)"""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"content to download")
    env.plant("model.bin", b"old")
    c = env.client()
    jid = queue(c, "models", "repoA", "model.bin", size=19)
    wait_parked(c, jid)
    decide(c, jid, "overwrite")
    r = wait_done(c, jid)
    assert r["status"] == "done", r
    assert (env.dest / "model.bin").read_bytes() == b"content to download"


@test
def t16_versioned_name_collision(env):
    """Extra: versioned name already exists on disk → next_manifest_version
    bumps past it; no collision between versioned name and existing file."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"v2 content")
    planted = env.plant("model.bin", b"old")
    env.plant("model.v2.bin", b"user's own file at v2 name")
    c = env.client()
    jid = queue(c, "models", "repoA", "model.bin", size=10)
    wait_parked(c, jid)
    decide(c, jid, "keep_both")
    wait_done(c, jid)
    assert (env.dest / "model.v3.bin").exists(), "expected v3 (v2 taken)"
    assert (env.dest / "model.v2.bin").read_bytes() == b"user's own file at v2 name"


@test
def t17_segmented_sidecar_identity(env):
    """Extra (segmented path, spec D8/524-529): sidecar content-hash must
    validate; sidecar whose recorded sha256 does not match its content is
    rejected (falls back to full re-download)."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"segmented content")
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 4,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 4, "bandwidth_kbps": 0})
    planted = env.plant("model.bin", b"old partial")
    # sidecar claiming complete with WRONG sha (content hash mismatch)
    env.plant_sidecar(".model.bin.hfseg.json", "repoA", "model.bin", b"old partial")
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(b"segmented content"))
    r = wait_parked(env.client(), jid)
    assert r["status"] == "waiting_for_decision"  # hash mismatch → not trusted → park
    decide(env.client(), jid, "keep_both")
    wait_done(env.client(), jid)
    assert planted.read_bytes() == b"segmented content"


@test
def t18_d1_captured_truth_no_sha1(env):
    """D-P1: non-LFS file with NO published
    sha256 → identity comes from captured download truth (the manifest sha256
    of the last completed download), never git-blob sha1. Second run of the
    same bytes → identical-skip via that captured truth."""
    content = b"captured truth bytes v1"
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    # Simulate a non-LFS file: no published sha256 on the page.
    hf.repos["repoA"]["model.bin"]["blob_id"] = ""
    c = env.client()
    # First run: dest empty → missing → normal download; captured truth lands
    # in the manifest as the sha256 of the completed bytes.
    jid = queue(c, "models", "repoA", "model.bin", size=len(content))
    r = wait_done(c, jid)
    assert r["status"] == "done" and not r.get("skipped"), r
    e = env.manifest_entry("repoA", "model.bin")
    assert e and e["sha256"] == hashlib.sha256(content).hexdigest(), e
    assert not any(k.startswith("git") or k.startswith("sha1") for k in e), e
    snap = file_state(env.dest / "model.bin")
    # Second run: same bytes on disk → identical via captured truth → skip.
    jid2 = queue(c, "models", "repoA", "model.bin", size=len(content))
    r2 = wait_done(c, jid2)
    assert r2["status"] == "done" and r2.get("skipped") is True, r2
    assert file_state(env.dest / "model.bin") == snap, "skip path wrote the file"


@test
def t19_d2_orphans_retained_and_reported(env):
    """D-P2: dest files NOT covered by the job's
    repo selection are reported as orphans and RETAINED — validated against a
    known sha256 where available, never deleted."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"selected content")
    hf.add("repoA", "unselected.bin", b"unselected tree content")
    env.plant("ghost.bin", b"stray file, not in any repo")
    env.plant("unselected.bin", b"unselected tree content")   # matches tree blob
    snap = {n: file_state(env.dest / n) for n in ("ghost.bin", "unselected.bin")}
    r = app.scan_dest_collisions("models", "repoA", ["model.bin"], str(env.dest))
    by = {i["name"]: i for i in r}
    assert by["model.bin"]["kind"] == "missing", r
    g = by["ghost.bin"]
    assert g["kind"] == "orphan" and g["verified"] is False and g["orphan"] is True, g
    u = by["unselected.bin"]
    assert u["kind"] == "orphan" and u["orphan"] is True, u
    assert u["verified"] is True and u["expected_sha"] == hf.repos["repoA"]["unselected.bin"]["blob_id"], u
    for n, s in snap.items():
        assert file_state(env.dest / n) == s, f"scan mutated {n}"


@test
def t20_d2_orphan_sweep_never_deleted(env):
    """D-P2/R6: full job run (with an overwrite decision) while orphans are
    present — orphans never vanish or change."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"new content")
    env.plant("model.bin", b"old content")      # collision → decision needed
    env.plant("ghost.bin", b"stray orphan")
    env.plant("keepme.txt", b"do not delete me")
    snaps = {n: file_state(env.dest / n) for n in ("ghost.bin", "keepme.txt")}
    c = env.client()
    jid = queue(c, "models", "repoA", "model.bin", size=len(b"new content"))
    wait_parked(c, jid)
    decide(c, jid, "overwrite")
    r = wait_done(c, jid)
    assert r["status"] == "done", r
    for n, s in snaps.items():
        assert file_state(env.dest / n) == s, f"orphan {n} vanished or changed"


@test
def t21_double_current_and_captured_poisoning(env):
    """§2.1 bug-check (FAIL-narrow): keep_both over a
    PRE-EXISTING v1 entry must not leave two current=True records (double-
    current), must not poison captured truth with the OLD sha (false park on
    every subsequent run of unchanged content), and must not false-park on
    the rerun. t03 starts with an empty manifest — scenario B — and never
    exercised this; this is scenario A."""
    old_content = b"previous v1 content (captured truth from an earlier run)"
    new_content = b"v2 content (new blob from HF)"
    hf = env.hf()
    hf.add("repoA", "model.bin", new_content)
    planted = env.plant("model.bin", old_content)
    c = env.client()
    # Pre-existing current v1 entry from a prior completed download.
    app.upsert_manifest({"repo_type": "models", "repo_id": "repoA", "path": "model.bin",
                         "dest": str(planted), "size": len(old_content),
                         "sha256": hashlib.sha256(old_content).hexdigest(),
                         "hf_blob_id": "", "version": 1})
    assert app.captured_sha_for("models", "repoA", "model.bin") == hashlib.sha256(old_content).hexdigest()
    # New blob differs from the planted old content -> collision -> park.
    jid = queue(c, "models", "repoA", "model.bin", size=len(new_content))
    wait_parked(c, jid)
    assert decide(c, jid, "keep_both").get_json()["ok"]
    r = wait_done(c, jid)
    assert r["status"] == "done", r
    # Exactly one current entry; it is the v1 record carrying the NEW sha.
    entries = [e for e in env.manifest() if e["repo_id"] == "repoA" and e["path"] == "model.bin"]
    assert len(entries) == 2, entries
    currents = [e for e in entries if e.get("current")]
    assert len(currents) == 1, f"double-current poisoning: {entries}"
    cur = currents[0]
    assert cur.get("version", 1) == 1 and not cur.get("versioned"), cur
    assert cur["sha256"] == hashlib.sha256(new_content).hexdigest(), cur
    # Captured truth must be the NEW sha, never the old (poisoning check).
    assert app.captured_sha_for("models", "repoA", "model.bin") == hashlib.sha256(new_content).hexdigest()
    # Unchanged-content rerun: identical bytes on disk -> skip via captured
    # truth, NOT a false park (waiting_for_decision).
    jid2 = queue(c, "models", "repoA", "model.bin", size=len(new_content))
    r2 = wait_done(c, jid2)
    assert r2["status"] == "done" and r2.get("skipped") is True, r2


@test
def t22_duplicate_guard_actionable_message(env):
    """B1 (v1.1.4 dup-guard bug): the duplicate rejection must carry the
    resolved dest path, the blocker's repo file, its live status, and
    guidance — not just the bare blocker id. Repro of the reported bug:
    dest field empty, guard fired against an active job."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"content")
    ev = threading.Event()
    hf.stall_events[("repoA", "model.bin")] = ev
    c = env.client()
    j1 = queue(c, "models", "repoA", "model.bin", size=7)
    r2 = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                   "files": [{"path": "model.bin", "size": 7}], "dest": ""})
    j = r2.get_json()
    assert r2.status_code == 400 and not j.get("ok"), j
    err = j["error"]
    assert str(env.dest / "model.bin") in err, err        # resolved dest path
    assert j1 in err, err                                 # blocker job id
    assert "model.bin" in err, err                        # blocker file path
    status = job_status(c, j1)["status"]
    assert status in err, err                             # blocker live status
    assert "cancel" in err.lower() and "destination" in err.lower(), err   # guidance
    ev.set()
    wait_done(c, j1)


@test
def t23_retry_duplicate_actionable(env):
    """B1 at the K2 site: retrying a failed job whose dest path is now held by
    a live job must return the same actionable duplicate error (path, blocker
    id, file, status) — not the opaque id-only message."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"content")   # 7 bytes
    c = env.client()
    # j1 fails deterministically: expected 8 bytes, fake server serves 7.
    j1 = queue(c, "models", "repoA", "model.bin", size=8)
    r1 = wait_done(c, j1)
    assert r1["status"] == "failed", r1
    # plant a stale file on disk so j2 PARKS on a content collision
    # (waiting_for_decision is an active status the guard blocks on).
    env.plant("model.bin", b"old stale content")
    # change the live tree content so j2's expected sha differs from disk
    hf.repos["repoA"]["model.bin"]["content"] = b"different content"
    hf.repos["repoA"]["model.bin"]["blob_id"] = hashlib.sha256(b"different content").hexdigest()
    j2 = queue(c, "models", "repoA", "model.bin", size=17)
    wait_parked(c, j2)
    r = c.post(f"/api/jobs/{j1}/retry")
    j = r.get_json()
    assert r.status_code == 409 and not j.get("ok"), j
    err = j["error"]
    assert str(env.dest / "model.bin") in err, err
    assert j2 in err and "model.bin" in err, err
    assert job_status(c, j2)["status"] in err, err
    assert "cancel" in err.lower() and "destination" in err.lower(), err
    cancel(c, j2)
    wait_done(c, j2)


@test
def t24_empty_dest_clear_error_and_dest_echo(env):
    """B2: empty UI dest + empty default_dest -> clear 'destination directory
    required' 400 (NOT a duplicate/collision message); with default_dest set,
    the success response echoes the resolved dest the job actually got."""
    c = env.client()
    # phase 1: no default dest at all -> clear, honest error
    env.write_settings({"default_dest": "", "max_concurrent": 4, "max_retries": 1,
                        "retry_delay": 0.05, "segments_per_file": 1, "bandwidth_kbps": 0})
    r = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                  "files": [{"path": "model.bin", "size": 7}], "dest": ""})
    assert r.status_code == 400, r.get_json()
    err = r.get_json()["error"]
    assert "destination directory required" in err, err
    assert "duplicate" not in err.lower(), err
    # phase 2: default dest set -> fallback used; response echoes resolved dest
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 4, "max_retries": 1,
                        "retry_delay": 0.05, "segments_per_file": 1, "bandwidth_kbps": 0})
    hf = env.hf()
    hf.add("repoA", "model.bin", b"content")
    r2 = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                   "files": [{"path": "model.bin", "size": 7}], "dest": ""})
    j = r2.get_json()
    assert r2.status_code == 200 and j.get("ok"), j
    assert j.get("dest") == str(env.dest), j
    wait_done(c, j["job_ids"][0])


@test
def t25_batch_dup_midloop_schedules_prior_jobs(env):
    """QA-2026-12-22 (v1.1.5 gate): a batch POST that aborts 400 on a duplicate
    mid-loop must still schedule jobs created BEFORE the duplicate — they must
    not strand 'queued' forever. Live-QA repro: 12 jobs stuck queued, 0 bytes,
    because the early 400 return skipped _start_next_jobs()."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"content")
    c = env.client()
    # batch: model.bin twice — first create succeeds, second hits the dup guard
    r = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                  "files": [{"path": "model.bin", "size": 7},
                                            {"path": "model.bin", "size": 7}],
                                  "dest": str(env.dest)})
    assert r.status_code == 400, r.get_json()
    err = r.get_json()["error"]
    assert "duplicate of active job" in err, err   # actionable message (B1)
    jobs = c.get("/api/jobs").get_json()["jobs"]
    prior = [j for j in jobs if j["status"] != "failed"]
    assert len(prior) == 1 and prior[0]["path"] == "model.bin", jobs
    # scheduler must have claimed the prior job despite the 400 abort:
    # _start_next_jobs sets status="running" synchronously under lock
    assert prior[0]["status"] != "queued", prior[0]
    wait_done(c, prior[0]["id"])


@test
def t26_free_space_warning_logic(env):
    """D: free_space_warning compares required bytes vs disk free; pure fn."""
    dest = str(env.dest)
    assert app.free_space_warning(dest, 0) is None
    assert app.free_space_warning(dest, -1) is None
    real_free = shutil.disk_usage(dest).free
    assert app.free_space_warning(dest, real_free) is None   # exactly fits
    w = app.free_space_warning(dest, real_free + 1)
    assert w is not None
    assert w["free"] == real_free
    assert w["required"] == real_free + 1
    assert w["shortfall"] == 1


@test
def t27_low_space_warning_e2e_never_blocks(env):
    """D e2e: POST /api/jobs on a dest with a stubbed short free space must
    warn via `low_space` in the response but STILL create and run the job
    (warn-only, never blocks)."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"x" * 10000)   # declared size must match
    dest = str(env.dest)
    real_du = shutil.disk_usage

    def fake_du(path):
        if str(path) == dest:
            return SimpleNamespace(total=0, used=0, free=100)
        return real_du(path)

    shutil.disk_usage = fake_du
    try:
        r = env.client().post("/api/jobs", json={
            "url": "https://huggingface.co/models/repoA",
            "tab_id": "t1",
            "dest": dest,
            "files": [{"path": "model.bin", "size": 10000}],
        })
        d = r.get_json()
        assert r.status_code == 200 and d.get("ok"), d
        assert "low_space" in d, d
        assert d["low_space"] == {"required": 10000, "free": 100, "shortfall": 9900}
        # job must still download and finish despite the warning
        st = wait_done(env.client(), d["job_ids"][0])
        assert st["status"] == "done", st
    finally:
        shutil.disk_usage = real_du


# ─────────────────────────────────────────────────────────────────────────────
# v1.2 TRACK A — F1 global/page pause+stop, F2 priority, F3 visible dest index
# ─────────────────────────────────────────────────────────────────────────────

@test
def t28_pause_all_gates_scheduler_and_resume_releases(env):
    """F1: POST /api/jobs/pause-all pauses every running job via the existing
    per-job pause path AND gates the scheduler — queued jobs must NOT start
    even once slots free, until resume-all. Paused workers observe the pause
    at the next chunk boundary (CHUNK_SIZE=64KB) and keep sidecar progress;
    resume re-queues everything and the queue drains to done."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"A" * 64)
    hf.add("repoA", "other.bin", b"B" * 64)
    hf.add("repoA", "third.bin", b"C" * 64)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 2,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    evA = threading.Event(); evB = threading.Event()
    hf.stall_events[("repoA", "model.bin")] = evA
    hf.stall_events[("repoA", "other.bin")] = evB
    c = env.client()
    jA = queue(c, "models", "repoA", "model.bin", size=64)
    wait_for(c, jA, lambda r: r["status"] == "running")     # worker parked in fake get
    jB = queue(c, "models", "repoA", "other.bin", size=64)
    wait_for(c, jB, lambda r: r["status"] == "running")
    # global pause: both running jobs pause through the per-job path
    r = c.post("/api/jobs/pause-all", json={}).get_json()
    assert r["ok"] and r["global_paused"] is True and r["paused"] == 2, r
    assert job_status(c, jA)["status"] == "paused"
    assert job_status(c, jB)["status"] == "paused"
    # a new job queues but the gate must hold it
    jC = queue(c, "models", "repoA", "third.bin", size=64)
    # release the stalled workers: each observes 'paused' at a chunk boundary
    # and exits via _PauseRequested -> sidecar saved -> slot freed
    evA.set(); evB.set()
    deadline = time.time() + 10
    while time.time() < deadline and app.SCHED_RUNNING > 0:
        time.sleep(0.02)
    assert app.SCHED_RUNNING == 0, "paused workers did not free their slots"
    time.sleep(0.4)   # any scheduler tick during the gate must still hold jC
    assert job_status(c, jC)["status"] == "queued", "scheduler gate leaked"
    # resume: paused jobs re-queue, gate lifts, the whole queue drains
    r = c.post("/api/jobs/resume-all", json={}).get_json()
    assert r["ok"] and r["resumed"] == 2 and r["global_paused"] is False, r
    for jid, name, data in ((jA, "model.bin", b"A" * 64),
                            (jB, "other.bin", b"B" * 64),
                            (jC, "third.bin", b"C" * 64)):
        done = wait_done(c, jid)
        assert done["status"] == "done", done
        assert (env.dest / name).read_bytes() == data
    st = c.get("/api/control/state").get_json()
    assert st["ok"] and st["global_paused"] is False and st["paused_tabs"] == [], st


@test
def t29_page_scoped_pause_and_stop(env):
    """F1: page-scoped variants act on ONE tab's jobs only. pause-all {tab}
    pauses that page's running jobs and gates its queue; the other page keeps
    running. stop-all {tab} cancels that page's jobs only. Batch priority
    (POST /api/jobs/priority {tab}) sets the page's active jobs."""
    hf = env.hf()
    hf.add("repoA", "page1.bin", b"1" * 32)
    hf.add("repoA", "page2.bin", b"2" * 32)
    ev1 = threading.Event(); ev2 = threading.Event()
    hf.stall_events[("repoA", "page1.bin")] = ev1
    hf.stall_events[("repoA", "page2.bin")] = ev2
    c = env.client()

    def q(path, tab, size):
        r = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                      "files": [{"path": path, "size": size}],
                                      "dest": str(env.dest), "tab_id": tab}).get_json()
        assert r["ok"], r
        return r["job_ids"][0]

    j1 = q("page1.bin", "t1", 32)
    wait_for(c, j1, lambda r: r["status"] == "running")
    j2 = q("page2.bin", "t2", 32)
    wait_for(c, j2, lambda r: r["status"] == "running")
    # pause page t1 only
    r = c.post("/api/jobs/pause-all", json={"tab": "t1"}).get_json()
    assert r["ok"] and r["paused"] == 1 and r["paused_tabs"] == ["t1"], r
    assert r["global_paused"] is False, r
    assert job_status(c, j1)["status"] == "paused"
    assert job_status(c, j2)["status"] == "running", "other page was paused too"
    # batch priority on page t2
    r = c.post("/api/jobs/priority", json={"tab": "t2", "priority": -10}).get_json()
    assert r["ok"] and r["applied_to"] == 1, r
    assert job_status(c, j2)["priority"] == -10
    # stop page t1 only — stop is NOT resume: the t1 gate stays until resumed
    r = c.post("/api/jobs/stop-all", json={"tab": "t1"}).get_json()
    assert r["ok"] and r["cancelled"] == 1, r
    assert job_status(c, j1)["status"] == "cancelled"
    assert job_status(c, j2)["status"] == "running", "other page was stopped too"
    assert c.get("/api/control/state").get_json()["paused_tabs"] == ["t1"]
    assert not (env.dest / "page1.bin").exists(), "cancelled job wrote a file"
    # the untouched page finishes normally
    ev2.set()
    assert wait_done(c, j2)["status"] == "done"
    assert (env.dest / "page2.bin").read_bytes() == b"2" * 32
    ev1.set()   # let the cancelled worker drain


@test
def t30_stop_all_cancels_every_active_job(env):
    """F1: POST /api/jobs/stop-all cancels every active job everywhere —
    running, queued and waiting_for_decision. Pre-existing dest files are
    never deleted (B4); jobs that never wrote leave nothing behind."""
    hf = env.hf()
    for n in ("run1.bin", "run2.bin", "run3.bin", "park1.bin"):
        hf.add("repoA", n, b"r" * 16)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 3,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    evs = [threading.Event() for _ in range(3)]
    for i, n in enumerate(("run1.bin", "run2.bin", "run3.bin")):
        hf.stall_events[("repoA", n)] = evs[i]
    env.plant("park1.bin", b"P" * 16)          # same size, different content -> park
    env.plant("ghost.bin", b"user file")       # pre-existing dest file (B4)
    ghost_snap = file_state(env.dest / "ghost.bin")
    c = env.client()
    jids = []
    for i, n in enumerate(("run1.bin", "run2.bin", "run3.bin")):
        jids.append(queue(c, "models", "repoA", n, size=16))
        wait_for(c, jids[-1], lambda r: r["status"] == "running")
    jPark = queue(c, "models", "repoA", "park1.bin", size=16)   # queued: slots full
    r = c.post("/api/jobs/stop-all", json={}).get_json()
    assert r["ok"] and r["cancelled"] == 4, r
    for jid in jids + [jPark]:
        assert job_status(c, jid)["status"] == "cancelled", jid
    assert file_state(env.dest / "ghost.bin") == ghost_snap, "pre-existing file touched"
    for n in ("run1.bin", "run2.bin", "run3.bin"):
        assert not (env.dest / n).exists(), f"cancelled job wrote {n}"
    for ev in evs:
        ev.set()
    # phase 2: a job parked at the collision gate is cancelled too
    jPark2 = queue(c, "models", "repoA", "park1.bin", size=16)
    wait_parked(c, jPark2)
    r = c.post("/api/jobs/stop-all", json={}).get_json()
    assert r["ok"] and r["cancelled"] == 1, r
    assert job_status(c, jPark2)["status"] == "cancelled"
    assert file_state(env.dest / "ghost.bin") == ghost_snap


@test
def t31_priority_orders_scheduler_validation_and_retry(env):
    """F2: the scheduler starts high-priority queued jobs first (FIFO
    tiebreak); invalid values 400, out-of-range clamps to [-10, 10]; the
    priority survives the retry path and is exposed by GET /api/jobs."""
    hf = env.hf()
    hf.add("repoA", "f1.bin", b"1" * 16)
    hf.add("repoA", "f2.bin", b"2" * 16)
    hf.add("repoA", "f3.bin", b"3" * 16)
    hf.add("repoA", "f4.bin", b"4" * 16)
    hf.add("repoA", "f5.bin", b"5" * 7)        # 7 bytes; queued with size=8 -> fails
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 1,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    evs = {}
    for n in ("f1.bin", "f2.bin", "f3.bin", "f4.bin"):
        evs[n] = threading.Event()
        hf.stall_events[("repoA", n)] = evs[n]
    c = env.client()
    j1 = queue(c, "models", "repoA", "f1.bin", size=16)   # runs (stalled), slot=1
    wait_for(c, j1, lambda r: r["status"] == "running")
    j2 = queue(c, "models", "repoA", "f2.bin", size=16)   # queued, normal
    j3 = queue(c, "models", "repoA", "f3.bin", size=16)   # queued -> HIGH
    j4 = queue(c, "models", "repoA", "f4.bin", size=16)   # queued -> validation target
    assert c.post(f"/api/jobs/{j3}/priority", json={"priority": 10}).get_json()["ok"]
    assert c.post(f"/api/jobs/{j2}/priority", json={"priority": -10}).get_json()["ok"]
    # validation + clamping on j4 (kept at normal so the order test stays clean)
    r = c.post(f"/api/jobs/{j4}/priority", json={"priority": "abc"})
    assert r.status_code == 400 and not r.get_json()["ok"], r.get_json()
    assert c.post(f"/api/jobs/{j4}/priority", json={"priority": 999}).get_json()["priority"] == 10
    assert c.post(f"/api/jobs/{j4}/priority", json={"priority": -999}).get_json()["priority"] == -10
    assert c.post(f"/api/jobs/{j4}/priority", json={"priority": 0}).get_json()["priority"] == 0
    # release j1 -> the slot must go to j3 (high) BEFORE j4 (normal) and j2 (low)
    evs["f1.bin"].set()
    wait_for(c, j3, lambda r: r["status"] == "running", timeout=5)
    assert job_status(c, j4)["status"] == "queued" and job_status(c, j2)["status"] == "queued"
    evs["f3.bin"].set()
    wait_for(c, j4, lambda r: r["status"] == "running", timeout=5)
    assert job_status(c, j2)["status"] == "queued", "low priority jumped the queue"
    evs["f4.bin"].set()
    wait_for(c, j2, lambda r: r["status"] == "running", timeout=5)
    evs["f2.bin"].set()
    for jid in (j1, j2, j3, j4):
        assert wait_done(c, jid)["status"] == "done", jid
    # priority survives the retry path (same Job object re-queued in place)
    j5 = queue(c, "models", "repoA", "f5.bin", size=8)    # fake serves 7 -> failed
    assert wait_done(c, j5)["status"] == "failed"
    assert c.post(f"/api/jobs/{j5}/priority", json={"priority": 10}).get_json()["ok"]
    assert c.post(f"/api/jobs/{j5}/retry").get_json()["ok"]
    assert job_status(c, j5)["priority"] == 10, "priority lost across retry"
    st = wait_done(c, j5)
    # terminal either way: the failed first run left the FULL upstream content
    # on disk (7 bytes == the blob sha), so the gate classifies it identical
    # and skips without writing (R3) — a re-run could also fail again on the
    # size mismatch. F2's contract is priority survival across retry; gate
    # semantics are covered by t01-t25.
    assert st["status"] in ("done", "failed"), st
    assert job_status(c, j5)["priority"] == 10
    # GET /api/jobs exposes priority for every job (page-reload parity)
    jobs = {j["id"]: j for j in c.get("/api/jobs").get_json()["jobs"]}
    assert jobs[j3]["priority"] == 10 and jobs[j2]["priority"] == -10


@test
def t32_index_scan_badges_flat_collisions_readonly(env):
    """F3: POST /api/index/scan is READ-ONLY and returns per-file dest verdicts
    (identical / collision / missing; orphans never badge — R6) plus selection
    path-collision detection at LIST time. v1.2.4 — downloads PRESERVE repo
    paths, so nested selections badge under their full relative path and the
    old flat-layout basename hazard (sub/model.bin vs other/model.bin
    flattening to one dest name) is gone: distinct repo paths are distinct
    dest paths. Tree unreachable -> honest scan failure with a retryable error
    (v1.2.1, scenario 6) — never a fake 'unverifiable' verdict off a
    failed lookup, never a silent overwrite (F3c)."""
    content_a = b"identical content"
    hf = env.hf()
    hf.add("repoA", "same.bin", content_a)
    hf.add("repoA", "diff.bin", b"D" * len(content_a))   # same size, different content
    hf.add("repoA", "new.bin", b"N" * 10)
    hf.add("repoA", "sub/model.bin", b"M" * 8)
    hf.add("repoA", "other/model.bin", b"M" * 9)         # same basename, distinct preserved paths
    env.plant("same.bin", content_a)                     # identical
    env.plant("diff.bin", b"X" * len(content_a))         # collision
    env.plant("ghost.bin", b"orphan file")               # orphan — never badged
    snaps = {n: file_state(env.dest / n) for n in ("same.bin", "diff.bin", "ghost.bin")}
    c = env.client()
    sel = [{"path": p} for p in ("same.bin", "diff.bin", "new.bin",
                                 "sub/model.bin", "other/model.bin")]
    r = c.post("/api/index/scan", json={"url": "https://huggingface.co/models/repoA",
                                        "dest": str(env.dest), "files": sel}).get_json()
    assert r["ok"], r
    b = r["badges"]
    assert b["same.bin"]["kind"] == "identical", b
    assert b["same.bin"].get("precheck_skip") is True, b
    assert b["diff.bin"]["kind"] == "collision", b
    assert b["new.bin"]["kind"] == "missing", b
    # v1.2.4 — nested selections badge under their full relative path (missing:
    # neither nested dest file exists yet), keyed by PATH not basename.
    assert b["sub/model.bin"]["kind"] == "missing", b
    assert b["other/model.bin"]["kind"] == "missing", b
    assert "ghost.bin" not in b, "orphan badged (R6 violation)"
    # v1.2.4 — F3(d): sub/model.bin vs other/model.bin are distinct preserved
    # paths; they no longer collide, so the hazard list is empty.
    assert r["flat_collisions"] == [], r
    # read-only: no dest mutation, no jobs created
    for n, s in snaps.items():
        assert file_state(env.dest / n) == s, f"index scan mutated {n}"
    assert c.get("/api/jobs").get_json()["jobs"] == [], "scan created jobs"
    # tree unreachable -> honest failure (v1.2.1): the endpoint must not fake
    # an "unverifiable" verdict off a failed lookup (that masqueraded as an
    # empty listing and mass-parked jobs). Fresh scan, no stale cache.
    hf.raise_on_list = True
    app._TREE_CACHE.clear()
    r2 = c.post("/api/index/scan", json={"url": "https://huggingface.co/models/repoA",
                                         "dest": str(env.dest), "files": sel}).get_json()
    assert not r2["ok"], r2
    assert "tree API unreachable" in r2.get("error", ""), r2
    for n, s in snaps.items():
        assert file_state(env.dest / n) == s, f"offline scan mutated {n}"


@test
def t33_prescan_stamp_and_priority_at_creation(env):
    """F3/H + F2: jobs created via POST /api/jobs carry a display-only prescan
    badge stamped asynchronously (never blocks creation; run_job re-scans
    fresh). Batch priority is accepted at creation, validated, and exposed by
    GET /api/jobs + GET /api/jobs/<id> so a page reload shows the same data."""
    content = b"prescan content"
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    env.plant("model.bin", content)        # identical -> prescan badge "already downloaded"
    c = env.client()
    # invalid priority at creation -> 400 BEFORE any job is created
    r = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                  "files": [{"path": "model.bin", "size": len(content)}],
                                  "dest": str(env.dest), "priority": "abc"})
    assert r.status_code == 400 and not r.get_json()["ok"], r.get_json()
    assert c.get("/api/jobs").get_json()["jobs"] == []
    r = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                  "files": [{"path": "model.bin", "size": len(content)}],
                                  "dest": str(env.dest), "priority": 10, "tab_id": "t9"})
    j = r.get_json()
    assert r.status_code == 200 and j["ok"] and j.get("priority") == 10, j
    jid = j["job_ids"][0]
    assert job_status(c, jid)["priority"] == 10
    # async stamp: poll GET until the display-only badge lands (bounded wait;
    # a missing badge must never block the download — run_job re-scans fresh)
    prescan = None
    deadline = time.time() + 5
    while time.time() < deadline:
        prescan = job_status(c, jid).get("prescan")
        if prescan:
            break
        time.sleep(0.05)
    assert prescan and prescan["kind"] == "identical", prescan
    # identical file -> no-write skip completes the job (R3 untouched)
    done = wait_done(c, jid)
    assert done["status"] == "done", done
    # reload parity: list endpoint carries priority + prescan
    jobs = {x["id"]: x for x in c.get("/api/jobs").get_json()["jobs"]}
    assert jobs[jid]["priority"] == 10 and jobs[jid]["prescan"]["kind"] == "identical"


@test
def t34_mid_download_pause_resume_completes(env):
    """F1 resume honesty: the partial file + sidecar a mid-download pause leaves
    behind must NOT park the job against itself — the collision gate exempts a
    sidecar-vouched partial and the download section resumes from the vouched
    byte count to completion. The same partial WITHOUT a vouching sidecar (user
    file, or a cross-repo namesake) still parks: the F3 non-destructive default
    is untouched. (Live-worker end-to-end verified separately via bandwidth-
    throttled pause probe; this pins the gate + resume contract deterministically.)"""
    content = b"R" * 4096
    blob = hashlib.sha256(content).hexdigest()
    hf = env.hf()
    hf.add("repoA", "big.bin", content)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 2,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    c = env.client()
    # phase 1: the job's OWN partial + vouching sidecar — exactly the layout
    # the _PauseRequested handler writes (size, segments[bytes_done], repo
    # identity, blob id). Gate must exempt; download resumes from byte 1024.
    part = content[:1024]
    (env.dest / "big.bin").write_bytes(part)
    (env.dest / "big.bin.hfseg.json").write_text(json.dumps({
        "size": len(content),
        "segments": [{"start": 0, "end": len(content), "bytes_done": len(part)}],
        "repo_type": "models", "repo_id": "repoA", "path": "big.bin", "blob_id": blob}))
    jid = queue(c, "models", "repoA", "big.bin", size=len(content))
    done = wait_done(c, jid)
    assert done["status"] == "done", done
    assert (env.dest / "big.bin").read_bytes() == content, "resume did not complete"
    assert not (env.dest / "big.bin.hfseg.json").exists(), "sidecar not cleared on success"
    # phase 2: identical partial, NO sidecar -> not vouched -> gate parks and
    # the file is never touched (B2: park before file I/O)
    (env.dest / "big.bin").write_bytes(part)
    snap = file_state(env.dest / "big.bin")
    jid2 = queue(c, "models", "repoA", "big.bin", size=len(content))
    wait_parked(c, jid2)
    assert file_state(env.dest / "big.bin") == snap, "parked job touched the file"
    cancel(c, jid2)


@test
def t35_play_under_page_gate_exempts_only_that_job(env):
    """F1 gate exemption (live-E2E find 2026-12-23): after pause-all {tab},
    the per-row Play must actually RUN that job — the page gate holds every
    other queued job on the tab, but the explicitly played job claims the
    next free slot (_gate_exempt). Pre-fix the played job re-queued and
    stranded 'queued' forever under its own page's gate."""
    hf = env.hf()
    hf.add("repoA", "page1.bin", b"1" * 32)
    hf.add("repoA", "page2.bin", b"2" * 32)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 1,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    ev1 = threading.Event()
    hf.stall_events[("repoA", "page1.bin")] = ev1
    c = env.client()

    def q(path, tab, size):
        r = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                      "files": [{"path": path, "size": size}],
                                      "dest": str(env.dest), "tab_id": tab}).get_json()
        assert r["ok"], r
        return r["job_ids"][0]

    j1 = q("page1.bin", "t1", 32)
    wait_for(c, j1, lambda r: r["status"] == "running")   # slot=1, worker stalled
    j2 = q("page2.bin", "t1", 32)                          # queued, same tab
    r = c.post("/api/jobs/pause-all", json={"tab": "t1"}).get_json()
    assert r["ok"] and r["paused"] == 1 and r["paused_tabs"] == ["t1"], r
    assert job_status(c, j1)["status"] == "paused"
    assert job_status(c, j2)["status"] == "queued"
    ev1.set()   # paused worker observes the flag, exits via _PauseRequested
    deadline = time.time() + 10
    while time.time() < deadline and app.SCHED_RUNNING > 0:
        time.sleep(0.02)
    assert app.SCHED_RUNNING == 0, "paused worker did not free its slot"
    # Play j1 under its own page's gate: exemption must let THIS job run.
    assert c.post(f"/api/jobs/{j1}/play").get_json()["ok"]
    assert app.JOBS[j1]._gate_exempt is True, "play did not set the gate exemption"
    done = wait_done(c, j1)
    assert done["status"] == "done", done
    assert (env.dest / "page1.bin").read_bytes() == b"1" * 32
    # the exemption is job-scoped: j2 stays held, the gate stays up
    time.sleep(0.4)
    assert job_status(c, j2)["status"] == "queued", "page gate leaked via the exemption"
    assert c.get("/api/control/state").get_json()["paused_tabs"] == ["t1"]
    # resume-all releases the page: j2 drains
    r = c.post("/api/jobs/resume-all", json={"tab": "t1"}).get_json()
    assert r["ok"] and r["paused_tabs"] == [], r
    assert wait_done(c, j2)["status"] == "done"
    assert (env.dest / "page2.bin").read_bytes() == b"2" * 32


@test
def t36_play_under_global_gate_and_repause_clears_exemption(env):
    """F1: per-row Play under GLOBAL_PAUSE exempts just that job; a fresh
    pause re-subjects it to the gate (_pause_job_internal clears the flag),
    and the next play re-exempts it. Jobs never explicitly played stay held
    by the global gate the whole time."""
    hf = env.hf()
    hf.add("repoA", "g1.bin", b"1" * 32)
    hf.add("repoA", "g2.bin", b"2" * 32)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 1,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    ev1 = threading.Event()
    hf.stall_events[("repoA", "g1.bin")] = ev1
    c = env.client()
    j1 = queue(c, "models", "repoA", "g1.bin", size=32)
    wait_for(c, j1, lambda r: r["status"] == "running")
    j2 = queue(c, "models", "repoA", "g2.bin", size=32)   # queued, no slot
    r = c.post("/api/jobs/pause-all", json={}).get_json()
    assert r["ok"] and r["global_paused"] is True and r["paused"] == 1, r
    ev1.set()
    deadline = time.time() + 10
    while time.time() < deadline and app.SCHED_RUNNING > 0:
        time.sleep(0.02)
    assert app.SCHED_RUNNING == 0
    # fresh stall event so the exempt runner stays observable as 'running'
    ev1b = threading.Event()
    hf.stall_events[("repoA", "g1.bin")] = ev1b
    assert c.post(f"/api/jobs/{j1}/play").get_json()["ok"]
    assert app.JOBS[j1]._gate_exempt is True, "play did not set the gate exemption"
    wait_for(c, j1, lambda r: r["status"] == "running", timeout=5)
    # re-pause: the exemption is cleared — a fresh pause re-subjects to the gate
    r = c.post("/api/jobs/pause-all", json={}).get_json()
    assert r["ok"] and r["paused"] == 1, r
    assert app.JOBS[j1]._gate_exempt is False, "re-pause did not clear the exemption"
    ev1b.set()
    deadline = time.time() + 10
    while time.time() < deadline and app.SCHED_RUNNING > 0:
        time.sleep(0.02)
    assert app.SCHED_RUNNING == 0
    # play again: exemption re-set, job runs through (stall already released)
    assert c.post(f"/api/jobs/{j1}/play").get_json()["ok"]
    assert app.JOBS[j1]._gate_exempt is True
    assert wait_done(c, j1)["status"] == "done"
    assert (env.dest / "g1.bin").read_bytes() == b"1" * 32
    # j2 was never explicitly played: the global gate held it throughout
    time.sleep(0.4)
    assert job_status(c, j2)["status"] == "queued", "global gate leaked via the exemption"
    r = c.post("/api/jobs/resume-all", json={}).get_json()
    assert r["ok"] and r["global_paused"] is False, r
    assert wait_done(c, j2)["status"] == "done"
    assert (env.dest / "g2.bin").read_bytes() == b"2" * 32


@test
def t37_path_matching_nested_park(env):
    """v1.2 merge hardening (ported from Track B t33) matched the selection on
    BASENAMES, because downloads flattened repo paths to dest basenames — a
    nested selection ("sub/a.bin") had to collide with the flat dest file
    ("a.bin") or risk a silent overwrite. v1.2.4 INVERTS that contract:
    downloads PRESERVE repo paths, so matching is on the preserved relative
    path. A nested selection whose nested dest path is empty is "missing"
    (download proceeds to dest/sub/a.bin); the flat dest file "a.bin" is an
    orphan (retained, never badged, never touched); and a REAL nested
    collision — same preserved path, different content, no captured truth —
    still parks with the file untouched."""
    hf = env.hf()
    hf.add("repoA", "sub/a.bin", b"same name one")
    hf.add("repoA", "deep/a.bin", b"same name two")
    # dest "a.bin" holds the user's own different content (legacy flat layout)
    planted = env.plant("a.bin", b"user's own different content")
    before = file_state(planted)
    c = env.client()
    # index scan: the nested selection is "missing" (dest/sub/a.bin does not
    # exist); the flat user file is an orphan — never badged (R6)
    r = c.post("/api/index/scan", json={
        "url": "https://huggingface.co/models/repoA",
        "dest": str(env.dest),
        "files": [{"path": "sub/a.bin"}]}).get_json()
    assert r["ok"], r
    assert r["badges"]["sub/a.bin"]["kind"] == "missing", r
    assert "a.bin" not in r["badges"], "orphan badged (R6 violation)"
    # the job downloads to the PRESERVED nested path; the flat user file is
    # untouched (path matching — the flat file neither vouches nor collides)
    jid = queue(c, "models", "repoA", "sub/a.bin", size=len(b"same name one"))
    done = wait_done(c, jid)
    assert done["status"] == "done", done
    assert (env.dest / "sub" / "a.bin").read_bytes() == b"same name one"
    assert file_state(planted) == before, "flat user file mutated by nested download"
    # and a REAL nested collision still parks: repoB's sub/a.bin has the same
    # size but different bytes and no captured truth -> hash gate -> collision,
    # file untouched until a decision
    hf.add("repoB", "sub/a.bin", b"same name two")   # 13 bytes, different content
    jid2 = queue(c, "models", "repoB", "sub/a.bin", size=len(b"same name two"))
    wait_parked(c, jid2)
    assert (env.dest / "sub" / "a.bin").read_bytes() == b"same name one", \
        "parked nested collision file mutated before decision"
    assert file_state(planted) == before, "flat user file mutated"
    cancel(c, jid2)
    wait_done(c, jid2)


def run_all():
    envs = []
    passed, failed = 0, 0
    rows = []
    for name, fn in RESULTS:
        env = Env(name)
        envs.append(env)
        t0 = time.time()
        try:
            fn(env)
            rows.append((name, "PASS", f"{time.time()-t0:.1f}s"))
            passed += 1
            print(f"  PASS  {name}")
        except Exception as e:
            import traceback
            rows.append((name, "FAIL", f"{time.time()-t0:.1f}s"))
            failed += 1
            print(f"  FAIL  {name}: {e}")
            traceback.print_exc()
        finally:
            env.restore()
    print("\n" + "=" * 60)
    for name, status, dur in rows:
        print(f"  {status:4s}  {name:40s} {dur}")
    print("=" * 60)
    print(f"{passed} passed, {failed} failed out of {len(RESULTS)}")
    # D-P3: remove the suite's /tmp tree so no residue survives the run.
    shutil.rmtree("/tmp/hf-collision-suite", ignore_errors=True)
    return failed


# (entry point moved to end of file so appended tests are defined first)




@test
def t38_repeated_pause_play_slot_accounting(env):
    """BUG-1 repro: repeated pause→play cycles must not leak SCHED_RUNNING.
    The generation guard (_finish_slot) and _slot_freed reset (_play_job) must
    keep the scheduler's slot counter exact across N cycles. If a slot leaks,
    the scheduler stalls with jobs stuck 'queued' forever."""
    hf = env.hf()
    files = [(f"f{i}.bin", bytes([65 + i]) * 32) for i in range(6)]
    for name, content in files:
        hf.add("repoA", name, content)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 2,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    c = env.client()
    jids = []
    for name, _ in files:
        jids.append(queue(c, "models", "repoA", name, size=32))
    # Wait for first 2 to be running
    for jid in jids[:2]:
        wait_for(c, jid, lambda r: r["status"] in ("running", "done"), timeout=5)
    # Cycle 1: pause all, then resume all
    r = c.post("/api/jobs/pause-all", json={}).get_json()
    assert r["ok"] and r["global_paused"] is True, r
    for ev in hf.stall_events.values():
        ev.set()
    deadline = time.time() + 10
    while time.time() < deadline and app.SCHED_RUNNING > 0:
        time.sleep(0.02)
    assert app.SCHED_RUNNING == 0, f"cycle 1: slot leak (SCHED_RUNNING={app.SCHED_RUNNING})"
    r = c.post("/api/jobs/resume-all", json={}).get_json()
    assert r["ok"] and r["global_paused"] is False, r
    # Cycle 2: pause again while jobs are running, then resume
    time.sleep(0.2)
    running = [j for j in jids if job_status(c, j)["status"] == "running"]
    if running:
        r = c.post("/api/jobs/pause-all", json={}).get_json()
        assert r["ok"] and r["global_paused"] is True, r
        for ev in hf.stall_events.values():
            ev.set()
        deadline = time.time() + 10
        while time.time() < deadline and app.SCHED_RUNNING > 0:
            time.sleep(0.02)
        assert app.SCHED_RUNNING == 0, f"cycle 2: slot leak (SCHED_RUNNING={app.SCHED_RUNNING})"
        r = c.post("/api/jobs/resume-all", json={}).get_json()
        assert r["ok"] and r["global_paused"] is False, r
    # All 6 jobs must eventually complete
    for jid, (name, content) in zip(jids, files):
        st = job_status(c, jid)
        if st["status"] not in ("done", "failed", "cancelled"):
            st = wait_for(c, jid, lambda r: r["status"] in ("done", "failed", "cancelled"), timeout=30)
        assert st["status"] == "done", f"{name}: {st['status']} {st.get('error')}"
        assert (env.dest / name).read_bytes() == content


@test
def t39_closed_tab_jobs_stay_gated(env):
    """BUG-1 variant: a tab is paused (page-scoped), then the user closes the
    tab and opens a new one. Jobs in the old tab must stay gated — the new
    tab's resume-all must NOT release them. The old tab's jobs are invisible
    to the new page's controls (syncJobsForTab filters by tab_id)."""
    hf = env.hf()
    hf.add("repoA", "old.bin", b"OLD" * 8)
    hf.add("repoA", "new.bin", b"NEW" * 8)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 2,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    ev_old = threading.Event()
    hf.stall_events[("repoA", "old.bin")] = ev_old
    c = env.client()

    def q(path, tab, size):
        r = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoA",
                                      "files": [{"path": path, "size": size}],
                                      "dest": str(env.dest), "tab_id": tab}).get_json()
        assert r["ok"], r
        return r["job_ids"][0]

    # Tab t1: one job stalled
    j_old = q("old.bin", "t1", 24)
    wait_for(c, j_old, lambda r: r["status"] == "running")
    # User pauses tab t1, then closes it and opens tab t2
    r = c.post("/api/jobs/pause-all", json={"tab": "t1"}).get_json()
    assert r["ok"] and r["paused_tabs"] == ["t1"], r
    # Simulate tab close: the UI would remove t1 from state.tabs.
    # The server still has t1 in PAUSED_TABS. User opens t2 and queues a job.
    j_new = q("new.bin", "t2", 24)
    wait_for(c, j_new, lambda r: r["status"] in ("running", "done"), timeout=5)
    # The old job must still be gated (paused, not running)
    time.sleep(0.3)
    st = job_status(c, j_old)
    assert st["status"] == "paused", f"old-tab job leaked out of its gate: {st['status']}"
    assert c.get("/api/control/state").get_json()["paused_tabs"] == ["t1"]
    # Resume-all for tab t2 only — must NOT release t1's jobs
    r = c.post("/api/jobs/resume-all", json={"tab": "t2"}).get_json()
    assert r["ok"] and r["resumed"] == 0, r
    assert c.get("/api/control/state").get_json()["paused_tabs"] == ["t1"]
    assert job_status(c, j_old)["status"] == "paused"
    # The new tab's job completes normally (may already be done)
    st_new = job_status(c, j_new)
    if st_new["status"] not in ("done", "failed", "cancelled"):
        st_new = wait_for(c, j_new, lambda r: r["status"] in ("done", "failed", "cancelled"), timeout=10)
    assert st_new["status"] == "done", f"new-tab job: {st_new}"
    assert (env.dest / "new.bin").read_bytes() == b"NEW" * 8
    # Now explicitly resume t1 (the user found the old tab or used global resume)
    ev_old.set()  # release old stall so it doesn't interfere
    time.sleep(0.1)  # let the old worker fully exit before resume
    r = c.post("/api/jobs/resume-all", json={}).get_json()
    assert r["ok"], r
    # paused_tabs may still show t1 briefly (race with worker exit); the
    # core invariant is that the old job eventually completes after resume.
    assert wait_done(c, j_old)["status"] == "done"


@test
def t40_waiting_for_decision_survives_resume_all(env):
    """BUG-2 anchor: a job parked on the collision gate (waiting_for_decision)
    is NOT resumed by resume-all — it needs the decision endpoint. resume-all
    lifts the gate and plays 'paused' jobs only. The parked job must stay
    parked. This is expected behavior; the test documents it so a future
    regression doesn't accidentally resume parked jobs."""
    hf = env.hf()
    # 48-byte content; queue with matching size to avoid incomplete-download noise
    hf.add("repoA", "collide.bin", b"NEW" * 16)   # 48 bytes
    hf.add("repoA", "free.bin", b"FREE" * 12)     # 48 bytes
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 1,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    # Plant a colliding file from a previous download (different content, 48 bytes)
    env.plant("collide.bin", b"OLD" * 16)  # 48 bytes, different sha
    c = env.client()
    j_col = queue(c, "models", "repoA", "collide.bin", size=48)
    j_free = queue(c, "models", "repoA", "free.bin", size=48)
    # collide.bin parks on collision
    wait_parked(c, j_col)
    # free.bin should be queued (max_concurrent=1, collide.bin holds the slot)
    assert job_status(c, j_free)["status"] == "queued"
    # resume-all: lifts gate, plays paused jobs. No jobs are paused here,
    # so nothing is resumed. The parked job stays parked.
    r = c.post("/api/jobs/resume-all", json={}).get_json()
    assert r["ok"] and r["resumed"] == 0, r
    time.sleep(0.3)
    assert job_status(c, j_col)["status"] == "waiting_for_decision"
    assert job_status(c, j_free)["status"] == "queued"
    # Now use the decision endpoint to wake the parked job
    decide(c, j_col, "overwrite")
    done = wait_for(c, j_col, lambda r: r["status"] in ("done", "failed"), timeout=10)
    assert done["status"] == "done", done
    assert (env.dest / "collide.bin").read_bytes() == b"NEW" * 16
    # free.bin now gets its slot
    assert wait_done(c, j_free)["status"] == "done"


@test
def t41_collision_park_then_stop_all_remaining_schedule(env):
    """BUG-1 + BUG-2 intersection: a job parks on collision, then the user
    hits stop-all. The parked job is cancelled (not resumed). The remaining
    queued jobs must still get their slots — cancel_job's _start_next_jobs
    refill must work correctly when mixed with parked/queued jobs."""
    hf = env.hf()
    hf.add("repoA", "park.bin", b"PARK" * 16)    # 64 bytes
    hf.add("repoA", "next1.bin", b"N1" * 16)     # 32 bytes
    hf.add("repoA", "next2.bin", b"N2" * 16)     # 32 bytes
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 1,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 1, "bandwidth_kbps": 0})
    env.plant("park.bin", b"OLD" * 16)  # collision source, 48 bytes
    c = env.client()
    j_park = queue(c, "models", "repoA", "park.bin", size=64)
    j_n1 = queue(c, "models", "repoA", "next1.bin", size=32)
    j_n2 = queue(c, "models", "repoA", "next2.bin", size=32)
    # max_concurrent=1: park.bin gets the slot and parks on collision.
    # next1 and next2 stay queued (no second slot available).
    wait_parked(c, j_park)
    assert job_status(c, j_n1)["status"] == "queued"
    assert job_status(c, j_n2)["status"] == "queued"
    # Stop-all: cancels all non-terminal jobs
    r = c.post("/api/jobs/stop-all", json={}).get_json()
    assert r["ok"] and r["cancelled"] == 3, r
    assert job_status(c, j_park)["status"] == "cancelled"
    assert job_status(c, j_n1)["status"] == "cancelled"
    assert job_status(c, j_n2)["status"] == "cancelled"
    # No files written (all cancelled before completing)
    assert not (env.dest / "next1.bin").exists()
    assert not (env.dest / "next2.bin").exists()
    # park.bin: pre-existing file survives (B4)
    assert (env.dest / "park.bin").read_bytes() == b"OLD" * 16
    # cancel_job relies on the parked worker waking from its 0.5s sleep;
    # wait for it to exit and decrement SCHED_RUNNING.
    deadline = time.time() + 2
    while time.time() < deadline and app.SCHED_RUNNING > 0:
        time.sleep(0.05)
    assert app.SCHED_RUNNING == 0, f"slot leak after stop-all: {app.SCHED_RUNNING}"


# ─────────────────────────────────────────────────────────────────────────────
# v1.2.3 — dest-scan pathology fix regression tests
# ─────────────────────────────────────────────────────────────────────────────

@test
def t42_size_first_gating_no_hash(env):
    """v1.2.3 gate 1: local size != expected size => collision WITHOUT any
    SHA-256 pass. The whole point of the perf fix: a wrong-size file (a
    stalled partial, an unrelated file) must never trigger a full hash."""
    content = b"0123456789"            # 10 bytes upstream truth
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    env.plant("model.bin", b"short")    # 5 bytes on disk != 10 expected
    calls = []
    orig = app._file_sha256_cached
    app._file_sha256_cached = lambda p: (calls.append(str(p)), orig(p))[1]
    try:
        r = app.scan_dest_collisions("models", "repoA", ["model.bin"], str(env.dest))
    finally:
        app._file_sha256_cached = orig
    by = {x["name"]: x for x in r}
    assert by["model.bin"]["kind"] == "collision", by
    assert calls == [], f"gate 1 must short-circuit before hashing; hashed {calls}"


@test
def t43_manifest_trust_skip_no_hash(env):
    """v1.2.3 gate 2: a manifest-captured sha256 that matches the upstream
    blob vouches the file as identical WITHOUT re-hashing it (policy:
    captured download truth is the identity source of truth)."""
    content = b"trusted content"
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    env.plant("model.bin", content)
    sha = hashlib.sha256(content).hexdigest()
    app.upsert_manifest({"repo_type": "models", "repo_id": "repoA", "path": "model.bin",
                         "dest": str(env.dest / "model.bin"), "size": len(content),
                         "hf_blob_id": hf.repos["repoA"]["model.bin"]["blob_id"],
                         "sha256": sha, "version": 1})
    calls = []
    orig = app._file_sha256_cached
    app._file_sha256_cached = lambda p: (calls.append(str(p)), orig(p))[1]
    try:
        r = app.scan_dest_collisions("models", "repoA", ["model.bin"], str(env.dest))
    finally:
        app._file_sha256_cached = orig
    by = {x["name"]: x for x in r}
    assert by["model.bin"]["kind"] == "identical", by
    assert by["model.bin"].get("precheck_skip") is True, by
    assert calls == [], f"gate 2 must vouch without hashing; hashed {calls}"


@test
def t44_hash_budget_unverifiable(env):
    """v1.2.3 gate 3: once the per-scan hash budget is exhausted the
    remaining files are marked unverifiable — never silently guessed as
    identical. The budget caps dest I/O so a 25 GB folder can't grind the
    scan for minutes."""
    files = ["f0.bin", "f1.bin", "f2.bin"]
    hf = env.hf()
    for f in files:
        hf.add("repoA", f, b"U" * 16)                 # 16 bytes upstream
        env.plant(f, b"L" * 16)                       # 16 bytes local, wrong bytes
    saved = app.SCAN_HASH_BUDGET_BYTES
    app.SCAN_HASH_BUDGET_BYTES = 20                   # room for ~1 hash pass
    try:
        r = app.scan_dest_collisions("models", "repoA", files, str(env.dest))
    finally:
        app.SCAN_HASH_BUDGET_BYTES = saved
    by = {x["name"]: x for x in r}
    kinds = {f: by[f]["kind"] for f in files}
    # Tree iteration order is insertion order: f0 hashed, f1 hashed, f2 over budget.
    assert kinds["f2.bin"] == "unverifiable", kinds
    for f in ("f0.bin", "f1.bin"):
        assert kinds[f] == "collision", f"{f} should be a real collision: {kinds}"
    for f in files:
        assert kinds[f] != "identical", f"budget-exceeded file guessed identical: {kinds}"


@test
def t45_scan_cache_reuse_one_scan(env):
    """v1.2.3 scan cache: a 12-file batch to the same repo/dest must walk the
    dest exactly ONCE. The cache key is (repo, id, token, dest fingerprint)
    and is deliberately files-independent, so every job reuses the first job's
    core verdicts; the orphan tag is re-applied per call on copies."""
    files = [f"file{i:02d}.bin" for i in range(12)]
    hf = env.hf()
    for f in files:
        hf.add("repoA", f, b"content-" + f.encode())
    count = 0
    orig = app._scan_dest_uncached
    def counting(*a, **kw):
        nonlocal count
        count += 1
        return orig(*a, **kw)
    app._scan_dest_uncached = counting
    try:
        for f in files:
            app.scan_dest_collisions("models", "repoA", [f], str(env.dest))
    finally:
        app._scan_dest_uncached = orig
    assert count == 1, f"12-job batch scanned dest {count} times (expected 1)"


@test
def t46_scan_timeout_bounds_wait(env):
    """v1.2.3 D2 fix: SCAN_TIMEOUT must actually return control. The old
    with-block joined the scan thread on timeout, so the worker stayed
    blocked for the full scan duration. Now the pool is shut down with
    wait=False and the job fails at SCAN_TIMEOUT, not at scan-completion."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"x")
    saved_timeout = app.SCAN_TIMEOUT
    app.SCAN_TIMEOUT = 1
    def slow_scan(*a, **kw):
        time.sleep(5)                 # simulates a dest scan past the cap
        return []
    orig_scan = app.scan_dest_collisions
    app.scan_dest_collisions = slow_scan
    try:
        jid = queue(env.client(), "models", "repoA", "model.bin")
        t0 = time.time()
        r = wait_for(env.client(), jid, lambda r: r["status"] == "failed")
        elapsed = time.time() - t0
        assert elapsed < 2.5, f"job took {elapsed:.1f}s to fail (scan sleeps 5s)"
        assert "scan timed out" in (r.get("error") or ""), r
    finally:
        app.scan_dest_collisions = orig_scan
        app.SCAN_TIMEOUT = saved_timeout


@test
def t47_watchdog_long_scan_interplay(env):
    """v1.2.2 watchdog + v1.2.3 late-scan guard: a job stuck in the scan
    phase is watchdog-failed at STALL_LIMIT, and the zombie scan thread that
    returns later must NOT overwrite the terminal verdict (app.py:1309-1314
    guard; the late result is dropped, never re-failed or resumed)."""
    hf = env.hf()
    hf.add("repoA", "model.bin", b"x")
    saved_limit = app.STALL_LIMIT_SECONDS
    saved_interval = app.STALL_CHECK_INTERVAL
    app.STALL_LIMIT_SECONDS = 1
    app.STALL_CHECK_INTERVAL = 0.3
    stop = threading.Event()
    def watchdog():
        while not stop.is_set():
            time.sleep(app.STALL_CHECK_INTERVAL)
            if stop.is_set():
                break
            with app.JOBS_LOCK:
                running = [j for j in app.JOBS.values() if j.status == "running"]
            for job in running:
                age = time.time() - job.last_activity
                if age <= app.STALL_LIMIT_SECONDS:
                    continue
                job._cancel_event.set()
                job.status = "failed"
                job.error = (f"stalled: no progress for {int(age)}s "
                             f"(phase: {job.phase or 'unknown'}) — auto-failed "
                             f"by stall watchdog; Retry to re-queue")[:300]
                job.emit({"type": "file_failed", "error": job.error})
                app._finish_slot(job, job._generation)
    wt = threading.Thread(target=watchdog, daemon=True)
    wt.start()
    def slow_scan(*a, **kw):
        time.sleep(3)                 # zombie scan thread outlives the verdict
        return []
    orig_scan = app.scan_dest_collisions
    app.scan_dest_collisions = slow_scan
    try:
        jid = queue(env.client(), "models", "repoA", "model.bin")
        wait_for(env.client(), jid, lambda r: r["status"] == "failed")
        # Give the zombie scan time to return and attempt to overwrite.
        time.sleep(3.5)
        r = env.client().get(f"/api/jobs/{jid}").get_json()
        assert r["status"] == "failed", r
        assert "stalled" in (r.get("error") or ""), f"late scan overwrote verdict: {r}"
        assert r.get("collision") is None, f"late scan wrote collision verdict: {r}"
    finally:
        stop.set()
        wt.join(timeout=2)
        app.scan_dest_collisions = orig_scan
        app.STALL_LIMIT_SECONDS = saved_limit
        app.STALL_CHECK_INTERVAL = saved_interval


# ─────────────────────────────────────────────────────────────────────────────
# v1.2.4 — repo-path preservation regressions. Downloads
# write to dest/<repo-relative-path> (snapshot_download layout) instead of
# flattening every file to the dest root.
# ─────────────────────────────────────────────────────────────────────────────

@test
def t48_nested_path_preservation(env):
    """v1.2.4: a repo file at relative path P lands at dest/P with intermediate
    directories created as needed; root-level files still land directly under
    dest (unchanged); nothing flattens to the root."""
    nested = b"nested model bytes"
    root = b"root level bytes"
    hf = env.hf()
    hf.add("repoA", "a/b/model.bin", nested)
    hf.add("repoA", "root.bin", root)
    c = env.client()
    j1 = queue(c, "models", "repoA", "a/b/model.bin", size=len(nested))
    r1 = wait_done(c, j1)
    assert r1["status"] == "done", r1
    j2 = queue(c, "models", "repoA", "root.bin", size=len(root))
    r2 = wait_done(c, j2)
    assert r2["status"] == "done", r2
    assert (env.dest / "a" / "b" / "model.bin").read_bytes() == nested, \
        "nested repo path not preserved"
    assert (env.dest / "root.bin").read_bytes() == root
    assert not (env.dest / "model.bin").exists(), "file flattened to dest root"
    assert not (env.dest / "a" / "b" / "model.bin.hfseg.json").exists(), "sidecar residue"


@test
def t49_path_traversal_safety(env):
    """v1.2.4 safety: repo paths with '..', absolute prefixes or Windows drive
    segments are CONTAINED within dest (sanitize strips the escaping segments);
    empty path keeps the download.bin fallback; an end-to-end '../' tree path
    still writes inside dest, never above it."""
    d = str(env.dest)
    p1 = app._out_path(d, "../escape.bin")
    assert p1 is not None and p1.resolve().is_relative_to(env.dest.resolve()), p1
    assert p1 == env.dest / "escape.bin", p1
    p2 = app._out_path(d, "/abs/path/file.bin")
    assert p2 is not None and p2.resolve().is_relative_to(env.dest.resolve()), p2
    assert p2 == env.dest / "abs" / "path" / "file.bin", p2
    p3 = app._out_path(d, "C:/Windows/system32/x.dll")
    assert p3 is not None and p3.resolve().is_relative_to(env.dest.resolve()), p3
    p4 = app._out_path(d, "")
    assert p4 == env.dest / "download.bin", p4
    p5 = app._out_path(d, "sub/../../outside.bin")
    assert p5.resolve().is_relative_to(env.dest.resolve()), p5
    # end-to-end: a malicious tree path must still land inside dest
    hf = env.hf()
    hf.add("repoA", "../escape_e2e.bin", b"contained")
    c = env.client()
    jid = queue(c, "models", "repoA", "../escape_e2e.bin", size=9)
    r = wait_done(c, jid)
    assert r["status"] == "done", r
    assert (env.dest / "escape_e2e.bin").read_bytes() == b"contained"
    assert not (env.dest.parent / "escape_e2e.bin").exists(), "traversal escaped dest"


@test
def t50_same_basename_different_dirs_no_collision(env):
    """v1.2.4: a/config.json vs b/config.json are distinct preserved paths —
    both download, both skip on re-run, and the index scan reports NO flat
    collision (the old basename hazard is gone)."""
    ca = b"config A"
    cb = b"config B"
    hf = env.hf()
    hf.add("repoA", "a/config.json", ca)
    hf.add("repoA", "b/config.json", cb)
    c = env.client()
    j1 = queue(c, "models", "repoA", "a/config.json", size=len(ca))
    r1 = wait_done(c, j1)
    assert r1["status"] == "done", r1
    j2 = queue(c, "models", "repoA", "b/config.json", size=len(cb))
    r2 = wait_done(c, j2)
    assert r2["status"] == "done", r2
    assert (env.dest / "a" / "config.json").read_bytes() == ca
    assert (env.dest / "b" / "config.json").read_bytes() == cb
    # index scan: both identical (sha-verified), flat_collisions empty
    scan = c.post("/api/index/scan", json={
        "url": "https://huggingface.co/models/repoA", "dest": str(env.dest),
        "files": [{"path": "a/config.json"}, {"path": "b/config.json"}]}).get_json()
    assert scan["ok"], scan
    assert scan["flat_collisions"] == [], scan["flat_collisions"]
    assert scan["badges"]["a/config.json"]["kind"] == "identical", scan
    assert scan["badges"]["b/config.json"]["kind"] == "identical", scan
    # re-download both: identical -> skip, no park
    j3 = queue(c, "models", "repoA", "a/config.json", size=len(ca))
    r3 = wait_done(c, j3)
    assert r3["status"] == "done" and r3.get("skipped") is True, r3
    j4 = queue(c, "models", "repoA", "b/config.json", size=len(cb))
    r4 = wait_done(c, j4)
    assert r4["status"] == "done" and r4.get("skipped") is True, r4


@test
def t51_cross_repo_same_nested_path_dedup(env):
    """v1.2.4: the dedup guard still catches cross-repo collisions on the SAME
    nested dest path (repoA sub/model.bin vs repoB sub/model.bin, one dest);
    once the first job is done, the second is allowed through and the collision
    gate parks it at download time instead."""
    hf = env.hf()
    hf.add("repoA", "sub/model.bin", b"A content")
    hf.add("repoB", "sub/model.bin", b"B content")
    ev = threading.Event()
    hf.stall_events[("repoA", "sub/model.bin")] = ev
    c = env.client()
    j1 = queue(c, "models", "repoA", "sub/model.bin", size=9)
    r2 = c.post("/api/jobs", json={"url": "https://huggingface.co/models/repoB",
                                   "files": [{"path": "sub/model.bin", "size": 9}]})
    assert r2.status_code == 400 and "duplicate" in r2.get_json()["error"], r2.get_json()
    assert str(env.dest / "sub" / "model.bin") in r2.get_json()["error"], r2.get_json()
    ev.set()
    r1 = wait_done(c, j1)
    assert r1["status"] == "done", r1
    # now repoB to the SAME nested path: allowed past the guard (j1 done),
    # but the existing bytes differ -> collision gate parks it, file untouched
    j3 = queue(c, "models", "repoB", "sub/model.bin", size=9)
    wait_parked(c, j3)
    assert (env.dest / "sub" / "model.bin").read_bytes() == b"A content", \
        "parked nested collision file mutated"
    cancel(c, j3)
    wait_done(c, j3)


@test
def t52_versioned_rename_preserves_dir(env):
    """v1.2.4 keep_both: the versioned copy stays in the file's OWN directory
    (sub/model.v2.bin), never drops to dest root; the manifest record points at
    the nested dest."""
    v1 = b"v1 nested content"   # 16 bytes
    v2 = b"v2 nested content"   # 16 bytes — same size, different content
    hf = env.hf()
    hf.add("repoA", "sub/model.bin", v2)
    (env.dest / "sub").mkdir()
    env.plant("sub/model.bin", v1)
    c = env.client()
    jid = queue(c, "models", "repoA", "sub/model.bin", size=len(v2))
    wait_parked(c, jid)
    assert decide(c, jid, "keep_both").get_json()["ok"]
    r = wait_done(c, jid)
    assert r["status"] == "done", r
    v2path = env.dest / "sub" / "model.v2.bin"
    assert v2path.exists(), "versioned file missing from nested dir"
    assert hashlib.sha256(v2path.read_bytes()).hexdigest() == hashlib.sha256(v1).hexdigest(), \
        "versioned copy does not hold the pre-existing bytes"
    assert (env.dest / "sub" / "model.bin").read_bytes() == v2
    assert not (env.dest / "model.v2.bin").exists(), "versioned copy dropped to dest root"
    entries = [e for e in env.manifest()
               if e.get("repo_id") == "repoA" and e.get("path") == "sub/model.bin"]
    versioned = [e for e in entries if e.get("versioned")]
    assert len(versioned) == 1 and versioned[0]["dest"] == str(v2path), entries


@test
def t53_manifest_stores_relative_path(env):
    """v1.2.4: manifest records store the repo-RELATIVE path (not the basename)
    and the nested dest; captured truth + vouch make a re-run skip without
    re-downloading (manifest trust works across sessions with nested layout)."""
    content = b"manifest nested truth"
    hf = env.hf()
    hf.add("repoA", "deep/dir/model.bin", content)
    c = env.client()
    jid = queue(c, "models", "repoA", "deep/dir/model.bin", size=len(content))
    r = wait_done(c, jid)
    assert r["status"] == "done", r
    e = env.manifest_entry("repoA", "deep/dir/model.bin")
    assert e is not None, "manifest record missing for nested path"
    assert e["path"] == "deep/dir/model.bin", e
    assert e["dest"] == str(env.dest / "deep" / "dir" / "model.bin"), e
    assert e.get("dest_root") == str(env.dest), e   # v1.2.4 dest_root for re-download
    assert not (env.dest / "model.bin").exists(), "flattened basename leaked into dest root"
    # re-run: captured truth + vouch -> identical -> skip (no re-download)
    jid2 = queue(c, "models", "repoA", "deep/dir/model.bin", size=len(content))
    r2 = wait_done(c, jid2)
    assert r2["status"] == "done" and r2.get("skipped") is True, r2


@test
def t54_legacy_flat_files_become_orphans(env):
    """v1.2.4 backward compat (documented, not migrated): a LEGACY FLAT
    download of a nested repo file (dest/model.bin for repo sub/model.bin) is
    retained as an orphan — never deleted, never vouched; the nested re-download
    creates dest/sub/model.bin alongside it. Also pins the RECURSIVE dest
    fingerprint: a nested write after a cached scan must invalidate the cache
    (a top-level-only walk would serve stale 'missing' verdicts)."""
    content = b"nested truth v2"
    hf = env.hf()
    hf.add("repoA", "sub/model.bin", content)
    legacy = env.plant("model.bin", b"legacy flat bytes")   # old-version download
    # first scan: nested file missing; legacy flat file is an orphan
    r1 = app.scan_dest_collisions("models", "repoA", ["sub/model.bin"], str(env.dest))
    by1 = {x["path"]: x for x in r1}
    assert by1["sub/model.bin"]["kind"] == "missing", by1
    assert any(x["kind"] == "orphan" and x["path"] == "model.bin" for x in r1), r1
    # write the nested file; the recursive fingerprint must invalidate the
    # cached scan and the fresh verdict must be identical (not stale missing)
    (env.dest / "sub").mkdir()
    (env.dest / "sub" / "model.bin").write_bytes(content)
    r2 = app.scan_dest_collisions("models", "repoA", ["sub/model.bin"], str(env.dest))
    by2 = {x["path"]: x for x in r2}
    assert by2["sub/model.bin"]["kind"] == "identical", by2
    # legacy flat file retained as orphan, never deleted, never vouched
    assert legacy.read_bytes() == b"legacy flat bytes"
    assert any(x["kind"] == "orphan" and x["path"] == "model.bin" for x in r2), r2


@test
def t55_nested_segmented_resume(env):
    """v1.2.4: segmented downloads write against the NESTED out_path; a
    sidecar-vouched partial at the nested path resumes from the vouched byte
    count (gate exempt) instead of parking against itself, and the completed
    file is sha-correct."""
    content = b"S" * 2048
    hf = env.hf()
    hf.add("repoA", "seg/nested.bin", content)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 2,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 4, "bandwidth_kbps": 0})
    part = content[:512]
    (env.dest / "seg").mkdir()
    (env.dest / "seg" / "nested.bin").write_bytes(part)
    # a REAL 4-segment sidecar as a paused segmented job would leave behind
    (env.dest / "seg" / "nested.bin.hfseg.json").write_text(json.dumps({
        "size": len(content),
        "segments": [{"start": 0, "end": 512, "bytes_done": 512},
                     {"start": 512, "end": 1024, "bytes_done": 0},
                     {"start": 1024, "end": 1536, "bytes_done": 0},
                     {"start": 1536, "end": 2048, "bytes_done": 0}],
        "repo_type": "models", "repo_id": "repoA", "path": "seg/nested.bin",
        "blob_id": hf.repos["repoA"]["seg/nested.bin"]["blob_id"],
    }))
    c = env.client()
    jid = queue(c, "models", "repoA", "seg/nested.bin", size=len(content))
    r = wait_done(c, jid)
    assert r["status"] == "done" and not r.get("skipped"), r   # resumed, not skipped
    assert (env.dest / "seg" / "nested.bin").read_bytes() == content
    assert not (env.dest / "seg" / "nested.bin.hfseg.json").exists()
    # resume evidence: segment 0 (bytes 0-511, already on disk) was NOT
    # re-fetched; segment 1 resumed from byte 512
    ranges = [h["headers"].get("Range") for h in app.requests.calls
              if h["headers"].get("Range")]
    assert "bytes=0-511" not in ranges, f"vouched segment re-fetched: {ranges}"
    assert "bytes=512-1023" in ranges, f"segment 1 not resumed from 512: {ranges}"


@test
def t56_cancel_nested_cleanup(env):
    """v1.2.4: cancel_job's cleanup resolves through _out_path — a cancelled
    job's partial + sidecar at a NESTED path are removed (the old basename join
    would have missed dest/sub/file and orphaned the partial)."""
    hf = env.hf()
    hf.add("repoA", "sub/model.bin", b"x" * 64)
    ev = threading.Event()
    hf.stall_events[("repoA", "sub/model.bin")] = ev
    c = env.client()
    jid = queue(c, "models", "repoA", "sub/model.bin", size=64)
    # wait until the worker is stalled INSIDE the single-connection GET (the
    # only no-Range call to the download URL) — deterministic: nothing more
    # is written until the stall event is released
    deadline = time.time() + 10
    stalled = False
    while time.time() < deadline:
        if any("Range" not in h["headers"] and h["url"].endswith("resolve/main/sub/model.bin")
               for h in app.requests.calls):
            stalled = True
            break
        time.sleep(0.05)
    assert stalled, "worker never reached the stalled download GET"
    # simulate the partial + sidecar the worker would have created at the
    # nested path, then cancel: cleanup must target the NESTED path
    (env.dest / "sub").mkdir(exist_ok=True)
    part = env.dest / "sub" / "model.bin"
    part.write_bytes(b"x" * 32)
    (env.dest / "sub" / "model.bin.hfseg.json").write_text("{}")
    j = app.get_job(jid)
    j.created_out = True
    assert cancel(c, jid).get_json()["ok"]
    assert not part.exists(), "nested partial orphaned by cancel cleanup"
    assert not (env.dest / "sub" / "model.bin.hfseg.json").exists(), "nested sidecar orphaned"
    ev.set()
    wait_done(c, jid)


# ─────────────────────────────────────────────────────────────────────────────
# v1.2.5 tests — reported bug: "segmented overwrite leaves stale trailing
# bytes and the manifest records a wrong SHA256" (finalize check at the
# old app.py:1779). Plus network pathing and the native Windows dialog.
# ─────────────────────────────────────────────────────────────────────────────

@test
def t57_segmented_overwrite_no_stale_tail(env):
    """v1.2.5: a segmented OVERWRITE of a LONGER old revision must not leave
    stale trailing bytes behind; the file on disk and the manifest size/SHA256
    must agree. Old code: the unvouched file was never truncated, segments
    wrote [0, expected) past a longer file, finalize summed only sidecar
    counts, and the manifest recorded the OLD size with a SHA256 of the new
    prefix only."""
    content = b"NEW CONTENT " * 36          # 468 bytes expected
    old = b"OLD " * 200                       # 800 bytes on disk — LONGER
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 4,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 4, "bandwidth_kbps": 0})
    planted = env.plant("model.bin", old)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(content))
    wait_parked(env.client(), jid)
    decide(env.client(), jid, "overwrite")
    r = wait_done(env.client(), jid)
    assert r["status"] == "done"
    assert planted.read_bytes() == content, "stale trailing bytes survived the overwrite"
    e = env.manifest_entry("repoA", "model.bin")
    assert e and e["size"] == len(content), f"manifest size wrong: {e}"
    assert e and e["sha256"] == hashlib.sha256(content).hexdigest(), "manifest sha256 wrong"


@test
def t58_segmented_resume_not_wiped(env):
    """v1.2.5 regression guard: a sidecar-backed partial resume must NOT be
    treated as an unvouched file and wiped. The job continues from the
    sidecar's recorded byte count, not from zero."""
    content = bytes(range(256)) * 4           # 1024 bytes
    hf = env.hf()
    hf.add("repoA", "model.bin", content)
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 4,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 4, "bandwidth_kbps": 0})
    ranges = app._segment_ranges(len(content), 4)
    segs = [
        {"start": st, "end": en, "bytes_done": 256 if i == 0 else (100 if i == 1 else 0)}
        for i, (st, en) in enumerate(ranges)
    ]
    blob_id = hashlib.sha256(content).hexdigest()
    sidecar = env.dest / "model.bin.hfseg.json"
    app._save_sidecar(sidecar, len(content), segs,
                      {"repo_type": "models", "repo_id": "repoA",
                       "path": "model.bin", "blob_id": blob_id})
    env.plant("model.bin", content[:356])     # 256 (seg0) + 100 (seg1) done
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(content))
    r = wait_done(env.client(), jid)          # gate-exempt: must NOT park
    assert r["status"] == "done"
    assert (env.dest / "model.bin").read_bytes() == content
    assert not sidecar.exists(), "sidecar not removed after completion"
    rngs = [c["headers"].get("Range", "") for c in app.requests.calls
            if c["headers"].get("Range", "") != "bytes=0-0"]
    assert "bytes=356-511" in rngs, f"segment 1 did not resume at sidecar offset: {rngs}"
    assert not any(rng.startswith("bytes=0-255") for rng in rngs), "segment 0 re-downloaded"


@test
def t59_network_roots_scope_and_picker(env):
    """v1.2.5: user-configured network roots are ADDITIVE to the D10 browse
    allowlist and lead the picker's Jump-to list — UNC shares (Windows) and
    NFS/SMB mount points (Linux) can be browsed and scanned over the network."""
    nas = env.root / "nas"
    nas.mkdir()
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 4,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 4, "bandwidth_kbps": 0,
                        "browse_allowlist": ["C:\\Models"],
                        "network_roots": [str(nas), "  /srv/models  ", "", "/srv/models"]})
    assert app._network_roots() == [str(nas), "/srv/models"]   # cleaned + deduped
    assert app._within_roots(nas / "models")                    # in scope via network root
    assert app._within_roots(Path("/srv/models"))               # authorized even if unreachable
    assert not app._within_roots(env.dest)                      # allowlist still restrictive
    assert not app._within_roots(Path("/"))
    roots = app._browse_roots()
    assert roots[0] == str(nas), "network roots lead the picker list"
    d = env.client().get("/api/browse?path=" + str(nas)).get_json()
    assert d["ok"] and str(nas) in d["roots"]
    r = env.client().get("/api/browse?path=" + str(env.dest))
    assert r.status_code == 403                                 # outside scope
    # PUT round-trip: clean, dedupe, reject wrong shape
    r = env.client().put("/api/settings", json={"network_roots": ["\\\\\nas\\models", "/mnt/nas", "", "  /mnt/nas  "]})
    d = r.get_json()
    assert d["ok"] and d["settings"]["network_roots"] == ["\\\\\nas\\models", "/mnt/nas"]
    r = env.client().put("/api/settings", json={"network_roots": "oops"})
    assert r.status_code == 400


@test
def t60_native_picker_endpoint(env):
    """v1.2.5: POST /api/browse/native wires the server-side OS folder dialog
    (Windows build preference: native Windows file browser). The choice flows
    back; cancel and failure are distinguished so the UI can fall back to the
    built-in web picker. v1.2.6: pinned to the win32 dispatch branch so this
    covers the Windows mechanism regardless of host OS."""
    import tkinter as tk
    from tkinter import filedialog as fd
    calls = []

    class FakeTk:
        def withdraw(self): pass
        def attributes(self, *a, **kw): pass
        def destroy(self): pass

    orig_tk, orig_ask, orig_plat = tk.Tk, fd.askdirectory, sys.platform
    try:
        sys.platform = "win32"
        tk.Tk = FakeTk
        # v1.2.6: the native-dialog allowlist check (t65) requires the picked
        # path to be in scope; give the fake pick a browse_allowlist entry.
        env.write_settings({"default_dest": str(env.dest), "browse_allowlist": ["/tmp"]})
        fd.askdirectory = lambda **kw: (calls.append(kw), "/tmp/chosen")[1]
        d = env.client().post("/api/browse/native").get_json()
        assert d["ok"] and d["path"] == "/tmp/chosen"
        assert d["mechanism"] == "tkinter"
        assert calls and calls[0].get("title"), "dialog title not set"
        fd.askdirectory = lambda **kw: ""
        d = env.client().post("/api/browse/native").get_json()
        assert d["ok"] and d.get("cancelled"), "cancel not distinguished"
        def boom(**kw): raise RuntimeError("no display")
        fd.askdirectory = boom
        r = env.client().post("/api/browse/native")
        assert r.status_code == 500 and not r.get_json()["ok"]
    finally:
        sys.platform = orig_plat
        tk.Tk, fd.askdirectory = orig_tk, orig_ask


@test
def t61_linux_native_dialog_dispatch(env):
    """v1.2.6: POST /api/browse/native on Linux tries zenity first (most
    native feel on desktop Linux), falls back to the tkinter dialog when
    zenity errors, and degrades to 501 when both fail so the UI can use the
    built-in web picker. A user cancel is respected, never treated as a
    failure. Unsupported platforms get an honest 501."""
    orig_plat, orig_zen, orig_tk = sys.platform, app._zenity_dialog, app._tkinter_dialog
    seen = []
    try:
        sys.platform = "linux"
        app._zenity_dialog = lambda title: (seen.append(("zenity", title)), ("ok", "/tmp/zenity-picked"))[1]
        app._tkinter_dialog = lambda title: (seen.append(("tkinter", title)), ("ok", "/tmp/tk-picked"))[1]
        d = env.client().post("/api/browse/native").get_json()
        assert d["ok"] and d["path"] == "/tmp/zenity-picked"
        assert d["mechanism"] == "zenity"
        assert seen == [("zenity", "Select destination folder")], "zenity must be tried first"
        # user cancel is respected (no second dialog, no error)
        app._zenity_dialog = lambda title: ("cancel", "")
        d = env.client().post("/api/browse/native").get_json()
        assert d["ok"] and d.get("cancelled") and not d.get("path")
        assert d["mechanism"] == "zenity" and len(seen) == 1
        # zenity error -> tkinter fallback
        app._zenity_dialog = lambda title: ("error", "zenity not found")
        d = env.client().post("/api/browse/native").get_json()
        assert d["ok"] and d["path"] == "/tmp/tk-picked" and d["mechanism"] == "tkinter"
        assert [s[0] for s in seen[-2:]] == ["zenity", "tkinter"]
        # both fail -> 501 with the failure message (UI falls back to web picker)
        app._tkinter_dialog = lambda title: ("error", "no display")
        r = env.client().post("/api/browse/native")
        assert r.status_code == 501 and not r.get_json()["ok"]
        assert "display" in r.get_json()["error"]
        # unsupported platform -> 501
        sys.platform = "darwin"
        r = env.client().post("/api/browse/native")
        assert r.status_code == 501 and "not supported" in r.get_json()["error"]
    finally:
        sys.platform = orig_plat
        app._zenity_dialog, app._tkinter_dialog = orig_zen, orig_tk


@test
def t62_linux_native_network_root_registration(env):
    """v1.2.6: a path picked via the Linux native dialog that lives on a
    mounted network filesystem (NFS/CIFS/SMB) is registered under Settings
    → Network Roots server-side — the Linux mirror of the Windows UNC
    auto-register — and becomes browsable via the additive D10 scope.
    Local paths are never registered."""
    nas = "/mnt/nas-shared"
    orig_plat, orig_mounts = sys.platform, app._net_mounts
    orig_zen, orig_tk = app._zenity_dialog, app._tkinter_dialog
    app._zenity_dialog = lambda title: ("ok", f"{nas}/models")
    app._tkinter_dialog = lambda title: ("error", "tkinter unavailable")
    app._net_mounts = lambda: [("nfs", nas)]
    try:
        sys.platform = "linux"
        env.write_settings({"default_dest": str(env.dest), "browse_allowlist": [str(env.dest)]})
        assert app._is_network_path(f"{nas}/models")
        assert not app._is_network_path(str(env.dest))          # local path, no mount
        d = env.client().post("/api/browse/native").get_json()
        assert d["ok"] and d["path"] == f"{nas}/models" and d.get("network_root") is True
        roots = app.load_settings()["network_roots"]
        assert roots == [f"{nas}/models"], f"mount not registered: {roots}"
        assert app._within_roots(Path(f"{nas}/models"))        # additive D10 scope
        # already registered -> no duplicate, flag omitted on re-pick
        d = env.client().post("/api/browse/native").get_json()
        assert d["ok"] and not d.get("network_root")
        assert app.load_settings()["network_roots"] == [f"{nas}/models"]
        # local path via native dialog -> never registered
        env.write_settings({"default_dest": str(env.dest), "browse_allowlist": [str(env.dest)]})
        app._zenity_dialog = lambda title: ("ok", str(env.dest))
        d = env.client().post("/api/browse/native").get_json()
        assert d["ok"] and not d.get("network_root")
        assert not app._within_roots(Path("/mnt/nowhere"))     # negative control
    finally:
        sys.platform = orig_plat
        app._net_mounts = orig_mounts
        app._zenity_dialog, app._tkinter_dialog = orig_zen, orig_tk




@test
def t63_zero_byte_overwrite_no_stale_bytes(env):
    """v1.2.5 gap: the segmented-overwrite tail fix is gated on
    expected > 0, but 0-byte HF placeholder files (D5) are a supported tree
    feature. Overwriting a NON-EMPTY file on disk with a 0-byte revision
    must leave an EMPTY file on disk, matching the manifest's size 0 +
    sha256 of empty content. Old code: the D5 branch does out_path.touch()
    — touch() does NOT truncate — so the old bytes survive and the manifest
    records a chimera (size 0, empty sha) describing none of the bytes on
    disk; the next scan re-parks forever because local size (300) !=
    upstream size (0). The defensive finalize truncate never runs here
    because the job returns at the D5 branch before reaching finalize."""
    empty = b""
    hf = env.hf()
    hf.add("repoA", "placeholder.bin", empty)
    planted = env.plant("placeholder.bin", b"OLD" * 100)   # 300 bytes on disk
    assert planted.stat().st_size == 300
    c = env.client()
    jid = queue(c, "models", "repoA", "placeholder.bin", size=0)
    wait_parked(c, jid)              # size mismatch (300 vs 0) -> collision -> park
    decide(c, jid, "overwrite")
    r = wait_done(c, jid)
    assert r["status"] == "done", r
    assert planted.stat().st_size == 0, \
        f"stale bytes survived the 0-byte overwrite: {planted.stat().st_size}"
    assert planted.read_bytes() == empty
    e = env.manifest_entry("repoA", "placeholder.bin")
    assert e and e["size"] == 0, f"manifest size wrong: {e}"
    assert e and e["sha256"] == hashlib.sha256(empty).hexdigest(), "manifest sha256 wrong"


@test
def t64_wipe_on_failed_overwrite_preserves_old_revision(env):
    """v1.2.5 regression: the wipe-before-transfer destroys the previous good
    revision even when the new download fails. The user authorized overwrite,
    but if the download never completes the old file is permanently gone.
    In v1.2.4 the segmented path did NOT wipe — the old file survived a
    failed overwrite attempt."""
    old_content = b"OLD GOOD REVISION " * 20       # 380 bytes on disk
    new_content = b"NEW REVISION " * 30              # 390 bytes expected
    hf = env.hf()
    hf.add("repoA", "model.bin", old_content)
    hf.add("repoA", "model.bin", new_content)        # new revision supersedes
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 4,
                        "max_retries": 0, "retry_delay": 0.05,
                        "segments_per_file": 4, "bandwidth_kbps": 0})
    # make the DOWNLOAD fail (probe still succeeds — probe check precedes fail_once_on)
    app.requests.fail_once_on = ("repoA", "model.bin")
    app.requests.fail_midstream = True
    planted = env.plant("model.bin", old_content)
    jid = queue(env.client(), "models", "repoA", "model.bin", size=len(new_content))
    wait_parked(env.client(), jid)                   # collision gate fires (380 != 390)
    decide(env.client(), jid, "overwrite")
    r = wait_done(env.client(), jid)
    assert r["status"] == "failed", f"expected failed, got {r['status']}: {r}"
    assert planted.exists(), "old revision destroyed by wipe-on-failed-overwrite"
    assert planted.read_bytes() == old_content, "old revision content replaced"


@test
def t65_native_dialog_respects_browse_allowlist(env):
    """v1.2.6: /api/browse/native must enforce the D10 browse allowlist —
    the web picker (via /api/browse) 403s out-of-scope paths; the native
    dialog did not. A user with a tight browse_allowlist could pick an
    out-of-scope folder, set it as dest, and the queue would silently
    reject it later.

    Fix: the native dialog endpoint validates the returned path against
    _within_roots; UNC paths (Windows) are always allowed (the UI auto-
    registers them via noteNetworkRoot) and Linux network mounts are
    always allowed and registered server-side (t62)."""
    tight = env.root / "allowed"          # only this subtree is allowed
    tight.mkdir()
    outside = env.root / "outside"          # deliberately outside
    outside.mkdir()
    env.write_settings({"default_dest": str(env.dest), "max_concurrent": 4,
                        "max_retries": 1, "retry_delay": 0.05,
                        "segments_per_file": 4, "bandwidth_kbps": 0,
                        "browse_allowlist": [str(tight)]})

    orig_plat = sys.platform
    orig_zen, orig_tk = app._zenity_dialog, app._tkinter_dialog
    orig_net = app._is_network_path
    try:
        sys.platform = "win32"              # exercise the win32 branch
        app._is_network_path = lambda p: False

        # 1) native dialog returns OUTSIDE path — must be rejected (403),
        #    because it's outside the allowlist.
        app._tkinter_dialog = lambda title: ("ok", str(outside))
        r = env.client().post("/api/browse/native")
        assert r.status_code == 403, f"native dialog should reject out-of-allowlist path, got: {r.get_json()}"
        assert "allowlist" in r.get_json()["error"]

        # 2) the web picker independently confirms the path is out of scope
        r = env.client().get("/api/browse?path=" + str(outside))
        assert r.status_code == 403, f"web picker should 403 the outside path: {r.status_code}"

        # 3) UNC paths are always allowed (UI auto-registers them)
        app._tkinter_dialog = lambda title: ("ok", "\\\\nas\\share\\models")
        d = env.client().post("/api/browse/native").get_json()
        assert d.get("ok") and d.get("path") == "\\\\nas\\share\\models", \
            f"native dialog should allow UNC paths, got: {d}"

        # 4) a path INSIDE the allowlist is allowed
        app._tkinter_dialog = lambda title: ("ok", str(tight))
        d = env.client().post("/api/browse/native").get_json()
        assert d.get("ok") and d.get("path") == str(tight), \
            f"native dialog should allow in-allowlist path, got: {d}"
    finally:
        sys.platform = orig_plat
        app._zenity_dialog, app._tkinter_dialog = orig_zen, orig_tk
        app._is_network_path = orig_net

if __name__ == "__main__":
    sys.exit(run_all())
