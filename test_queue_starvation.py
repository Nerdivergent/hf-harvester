#!/usr/bin/env python3
"""B8 matrix test — queue starvation fix (2026-12-17).

Requires the real scheduler in app.py with zero user action after creation:
  - cap N, create N+M jobs that fail fast -> all auto-promote/drain to terminal
  - cancel path: cancelling a running job drains remaining queue without user action
Runs against an unreachable URL (127.0.0.1:9) so no network is needed; the real
run_job/finally/cancel code paths are exercised end-to-end in this process.
Exit 0 on pass, non-zero otherwise. Not part of any test framework — plain asserts.
"""
import sys, time, tempfile, shutil
import app as A

tmp = tempfile.mkdtemp(prefix="b8test_")
orig_load_settings = A.load_settings
orig_requests = A.requests
try:
    A.load_settings = lambda: {"max_concurrent": 2, "segments_per_file": 1, "max_retries": 0}
    # instant-fail transport (unreachable port) — real run_job path, no network I/O waits
    class _R:
        def get(self, *a, **k): raise ConnectionError("test unreachable")
    A.requests = _R()

    # --- Matrix 1: cap=2, create N+M=4 jobs -> all auto-promote and drain with zero user action
    job_ids = []
    for i in range(4):
        j = A.create_job(tab_id="t", repo_type="models", repo_id="owner/repo", path=f"file{i}.bin", size=1000, dest=tmp)
        job_ids.append(j.id)
    A._start_next_jobs()  # same trigger the create endpoint calls — zero further action needed
    deadline = time.time() + 15
    while time.time() < deadline:
        jobs = [A.get_job(i) for i in job_ids]
        if all(j and j.status in ("done", "failed", "cancelled") for j in jobs): break
        time.sleep(0.1)
    jobs = [A.get_job(i) for i in job_ids]
    statuses = [j.status for j in jobs]
    assert all(s in ("done", "failed", "cancelled") for s in statuses), f"Matrix 1: not drained — {statuses}"
    assert A.SCHED_RUNNING == 0, f"Matrix 1: SCHED_RUNNING={A.SCHED_RUNNING} leaked slots"
    print(f"matrix-1 PASS (cap=2, N+M=4): statuses={statuses}, SCHED_RUNNING=0")

    # --- Matrix 2: cancel path — cap=1, running job cancelled mid-flight drains queue with zero user action
    A.load_settings = lambda: {"max_concurrent": 1, "segments_per_file": 1, "max_retries": 0}
    blocker = {}   # keyed by url; test releases it to unblock the fake transport
    class _BlockingR:
        def get(self, url, *a, **k):
            ev = blocker.get(url)
            if ev is not None: ev.wait()
            raise ConnectionError("test unreachable")
    A.requests = _BlockingR()
    jA = A.create_job(tab_id="t2", repo_type="models", repo_id="owner/repo-a", path="fileA.bin", size=1000, dest=tmp)
    jB = A.create_job(tab_id="t2", repo_type="models", repo_id="owner/repo-b", path="fileB.bin", size=1000, dest=tmp)
    # block both jobs' transport deterministically; only A starts (cap 1)
    import threading as _t
    evA = _t.Event(); evB = _t.Event()
    url_a = f"https://huggingface.co/models/owner/repo-a/resolve/main/fileA.bin"
    blocker[url_a] = evA
    A._start_next_jobs()  # promotes A (cap=1); B stays queued — zero user action so far
    deadline = time.time() + 10
    while time.time() < deadline and jA.status != "running": time.sleep(0.05)
    assert jA.status == "running", f"Matrix 2: A never started ({jA.status})"
    # cancel the RUNNING job — this is the only user action; everything else must happen automatically
    A.cancel_job(jA.id)
    evA.set()   # unblock A's transport so its thread can notice cancellation and exit
    deadline = time.time() + 15
    while time.time() < deadline:
        if jB.status in ("done", "failed", "cancelled"): break
        time.sleep(0.1)
    assert jA.status == "cancelled", f"Matrix 2: A status={jA.status} (expected cancelled)"
    assert jB.status in ("done", "failed", "cancelled"), f"Matrix 2: B never drained — {jB.status}"
    assert A.SCHED_RUNNING == 0, f"Matrix 2: SCHED_RUNNING={A.SCHED_RUNNING} leaked slots"
    print(f"matrix-2 PASS (cancel path): A={jA.status} B={jB.status}, SCHED_RUNNING=0 — queue drained with zero user action beyond the cancel call")
finally:
    A.load_settings = orig_load_settings
    A.requests = orig_requests
    shutil.rmtree(tmp, ignore_errors=True)
print("ALL B8 MATRIX TESTS PASSED")
sys.exit(0)
