"""End-to-end tests for scripts/update_cache.py against a live server."""

from __future__ import annotations

import concurrent.futures
import hashlib
import importlib.util
import os
import random
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "update_cache.py"


def rnd(seed: int, n: int) -> bytes:
    return random.Random(seed).randbytes(n)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def load_script_module():
    spec = importlib.util.spec_from_file_location("update_cache", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    """A real uvicorn process, like a runner would talk to."""
    tmp_path = tmp_path_factory.mktemp("delta-server")
    port = free_port()
    env = dict(os.environ)
    env["CI_PACKAGER_DATA_DIR"] = str(tmp_path / "data")
    env["PYTHONPATH"] = str(ROOT)
    log = (tmp_path / "server.log").open("wb")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--no-access-log",
        ],
        cwd=str(ROOT),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        for _ in range(200):
            if proc.poll() is not None:
                raise RuntimeError("server exited during startup")
            try:
                with urllib.request.urlopen(base + "/healthz", timeout=1) as resp:
                    if resp.status == 200:
                        break
            except OSError:
                time.sleep(0.05)
        else:
            raise RuntimeError("server did not start")
        yield base
    finally:
        proc.terminate()
        proc.wait(timeout=10)
        log.close()


def publish(base: str, files: list[tuple[str, bytes]], **options) -> dict:
    with httpx.Client(base_url=base, timeout=30) as client:
        form = {
            k: str(v).lower() if isinstance(v, bool) else str(v)
            for k, v in options.items()
        }
        resp = client.post(
            "/jobs", files=[("files", (n, d)) for n, d in files], data=form
        )
        assert resp.status_code == 202, resp.text
        job_id = resp.json()["job_id"]
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            job = client.get(f"/jobs/{job_id}").json()
            if job["state"] != "running":
                return job
            time.sleep(0.05)
        raise AssertionError("job did not settle")


def download_artifact(base: str, job_id: str) -> bytes:
    with httpx.Client(base_url=base, timeout=30) as client:
        resp = client.get(f"/jobs/{job_id}/artifact")
        assert resp.status_code == 200
        return resp.content


def run_script(base: str, job_id: str, cache: Path) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            sys.executable,
            "-I",
            str(SCRIPT),
            "--server",
            base,
            "--job-id",
            job_id,
            "--cache",
            str(cache),
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_patch_update_end_to_end(server, tmp_path):
    old = publish(server, [("b.bin", rnd(2, 4000)), ("c.bin", rnd(3, 4000))])
    new = publish(
        server,
        [("a.bin", rnd(1, 1500)), ("b.bin", rnd(2, 4000)), ("c.bin", rnd(3, 4000))],
    )
    cache = tmp_path / "cache" / "pkg.zip"
    cache.parent.mkdir(parents=True)
    cache.write_bytes(download_artifact(server, old["job_id"]))

    result = run_script(server, new["job_id"], cache)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "applying patch" in result.stdout
    assert sha256(cache.read_bytes()) == new["artifact"]["sha256"]


def test_full_download_when_base_unknown(server, tmp_path):
    new = publish(server, [("x.bin", rnd(5, 3000))])
    cache = tmp_path / "pkg.zip"
    cache.write_bytes(b"some old package the server never published")

    result = run_script(server, new["job_id"], cache)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "falling back to a full download" in result.stdout
    assert sha256(cache.read_bytes()) == new["artifact"]["sha256"]


def test_bootstrap_download_into_empty_cache(server, tmp_path):
    new = publish(server, [("x.bin", rnd(6, 2000))])
    cache = tmp_path / "fresh" / "pkg.zip"  # does not exist yet
    result = run_script(server, new["job_id"], cache)
    assert result.returncode == 0, result.stdout + result.stderr
    assert sha256(cache.read_bytes()) == new["artifact"]["sha256"]


def test_already_current_is_a_noop(server, tmp_path):
    new = publish(server, [("x.bin", rnd(7, 2000))])
    cache = tmp_path / "pkg.zip"
    cache.write_bytes(download_artifact(server, new["job_id"]))
    before = cache.read_bytes()

    result = run_script(server, new["job_id"], cache)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "already current" in result.stdout
    assert cache.read_bytes() == before


def test_failure_preserves_cache(server, tmp_path):
    failed = publish(
        server, [("x.txt", b"x\n")], first_fail="true", retry_fail="true"
    )
    assert failed["state"] == "failed"
    cache = tmp_path / "pkg.zip"
    cache.write_bytes(b"previous good package")
    before = cache.read_bytes()

    result = run_script(server, failed["job_id"], cache)
    assert result.returncode == 1
    assert "cache left unchanged" in result.stdout
    assert cache.read_bytes() == before

    result = run_script(server, "0" * 32, cache)
    assert result.returncode == 1
    assert cache.read_bytes() == before


def test_concurrent_updates(server, tmp_path):
    """Many runners updating the same shared cache at once all succeed."""
    old = publish(server, [("b.bin", rnd(2, 4000)), ("c.bin", rnd(3, 4000))])
    new = publish(
        server,
        [("a.bin", rnd(1, 1500)), ("b.bin", rnd(2, 4000)), ("c.bin", rnd(3, 4000))],
    )
    cache = tmp_path / "shared" / "pkg.zip"
    cache.parent.mkdir(parents=True)
    cache.write_bytes(download_artifact(server, old["job_id"]))

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(
            pool.map(lambda _: run_script(server, new["job_id"], cache), range(8))
        )
    for result in results:
        assert result.returncode == 0, result.stdout + result.stderr
    assert sha256(cache.read_bytes()) == new["artifact"]["sha256"]
    # Losers of the race observe the winner's swap and report success too.
    assert any("already holds the target" in r.stdout for r in results)


# -- swap_cache unit tests (no server needed) ----------------------------------
def test_swap_cache_refuses_changed_cache(tmp_path):
    script = load_script_module()
    cache = tmp_path / "pkg.zip"
    cache.write_bytes(b"original")
    with pytest.raises(script.UpdateError, match="refusing to replace"):
        script.swap_cache(
            cache,
            b"new content",
            expect_sha=sha256(b"something else"),
            target_sha=sha256(b"new content"),
        )
    assert cache.read_bytes() == b"original"


def test_swap_cache_accepts_matching_base(tmp_path):
    script = load_script_module()
    cache = tmp_path / "pkg.zip"
    cache.write_bytes(b"original")
    outcome = script.swap_cache(
        cache,
        b"new content",
        expect_sha=sha256(b"original"),
        target_sha=sha256(b"new content"),
    )
    assert outcome == "swapped"
    assert cache.read_bytes() == b"new content"
    assert not list(tmp_path.glob("*.tmp"))


def test_swap_cache_noops_when_target_already_there(tmp_path):
    script = load_script_module()
    cache = tmp_path / "pkg.zip"
    cache.write_bytes(b"target content")
    outcome = script.swap_cache(
        cache,
        b"target content",
        expect_sha=sha256(b"stale base"),  # a concurrent update happened
        target_sha=sha256(b"target content"),
    )
    assert outcome == "already"
    assert cache.read_bytes() == b"target content"


def test_script_apply_patch_matches_app(tmp_path):
    script = load_script_module()
    from app import delta

    old_zip = _make_zip([("a.bin", rnd(1, 2000)), ("b.bin", rnd(2, 2000))])
    new_zip = _make_zip([("b.bin", rnd(2, 2000)), ("a.bin", rnd(1, 2000))])
    patch = delta.build_patch(old_zip, new_zip)
    assert script.apply_patch(old_zip, patch) == delta.apply_patch(old_zip, patch)
    with pytest.raises(script.UpdateError):
        script.apply_patch(b"wrong base", patch)


def _make_zip(entries):
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in entries:
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            zf.writestr(info, data)
    return buf.getvalue()
