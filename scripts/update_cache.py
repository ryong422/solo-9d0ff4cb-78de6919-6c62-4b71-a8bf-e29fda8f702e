#!/usr/bin/env python3
"""Incrementally update a CI runner's shared ZIP cache.

Given a cache file holding an older published package and the id of the job
whose package should be cached, this tool:

1. hashes the current cache (the *base*) and asks the packager for a delta
   to the job's published ZIP (``GET /jobs/{id}/delta?base_sha256=...``);
2. applies the returned patch to the local bytes -- or, when the server
   answers with its JSON fallback (unknown base, or the patch is not
   smaller than the full package), downloads the plain artifact URL;
3. verifies the result against the job's *published* SHA-256;
4. under an exclusive lock file, re-checks that the cache on disk still
   hashes to the digest the patch was built against, then swaps it in with
   ``os.replace`` (atomic on POSIX).

Any failure leaves the current cache untouched and exits non-zero.  Only
the standard library is used, so the script runs on a bare runner:

    python3 update_cache.py --server http://packager:8000 \
        --job-id <id> --cache /shared/cache/pkg.zip
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import struct
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Optional

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX runners
    fcntl = None

MAGIC = b"ZIPDELTA1\n"
FORMAT = "zipdelta/1"
PATCH_MIME = "application/x-zipdelta"
USER_AGENT = "ci-packager-update-cache/1.0"


class UpdateError(RuntimeError):
    """Fatal for this run; the current cache is left untouched."""


def log(message: str) -> None:
    print(f"update-cache: {message}", flush=True)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


# -- patch application (mirror of app/delta.py; keep this script self-contained)
def apply_patch(base: bytes, patch: bytes) -> bytes:
    """Rebuild the target ZIP; raises UpdateError on any inconsistency."""
    if not patch.startswith(MAGIC):
        raise UpdateError("not a zipdelta patch")
    if len(patch) < len(MAGIC) + 4:
        raise UpdateError("truncated patch")
    (hlen,) = struct.unpack_from(">I", patch, len(MAGIC))
    hstart = len(MAGIC) + 4
    if hlen == 0 or hstart + hlen > len(patch):
        raise UpdateError("bad patch header length")
    try:
        header = json.loads(patch[hstart : hstart + hlen])
    except json.JSONDecodeError as exc:
        raise UpdateError(f"bad patch header: {exc}") from exc
    if not isinstance(header, dict) or header.get("format") != FORMAT:
        raise UpdateError("unsupported patch format")
    ops = header.get("ops")
    if not isinstance(ops, list):
        raise UpdateError("patch header is missing ops")
    if sha256_bytes(base) != header.get("base_sha256"):
        raise UpdateError("cache does not match the patch's base digest")
    literals = patch[hstart + hlen :]
    out = bytearray()
    for op in ops:
        if not isinstance(op, dict) or len(op) != 1:
            raise UpdateError("malformed op")
        if "copy" in op:
            source, span = base, op["copy"]
        elif "lit" in op:
            source, span = literals, op["lit"]
        else:
            raise UpdateError("unknown op")
        try:
            offset, length = int(span[0]), int(span[1])
        except (TypeError, ValueError, IndexError) as exc:
            raise UpdateError("malformed op span") from exc
        if offset < 0 or length < 0 or offset + length > len(source):
            raise UpdateError("op outside its source")
        out += source[offset : offset + length]
    if len(out) != header.get("target_size"):
        raise UpdateError("rebuilt package has the wrong size")
    if sha256_bytes(bytes(out)) != header.get("target_sha256"):
        raise UpdateError("rebuilt package does not match the target digest")
    return bytes(out)


# -- HTTP helpers -------------------------------------------------------------
def http_get(url: str, timeout: float):
    """Return (status, headers, body); raise UpdateError on transport errors."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            return resp.status, resp.headers, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()
    except urllib.error.URLError as exc:
        raise UpdateError(f"GET {url} failed: {exc.reason}") from exc


def fetch_winner(server: str, job_id: str, timeout: float) -> tuple[str, str]:
    status, _, body = http_get(f"{server}/jobs/{job_id}/winner", timeout)
    if status == 404:
        raise UpdateError(f"job {job_id} has no published package")
    if status != 200:
        raise UpdateError(f"winner lookup failed with HTTP {status}")
    try:
        record = json.loads(body)
        return str(record["sha256"]), str(record["download_url"])
    except (ValueError, KeyError, TypeError) as exc:
        raise UpdateError(f"bad winner record: {exc}") from exc


# -- atomic cache swap --------------------------------------------------------
def _fsync_dir(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def swap_cache(
    cache: Path,
    new_bytes: bytes,
    *,
    expect_sha: Optional[str],
    target_sha: str,
) -> str:
    """Atomically replace *cache* with *new_bytes*.

    Under an exclusive lock the cache on disk must still hash to
    *expect_sha* (the base the update was built against); if it already
    holds the target there is nothing to do.  Anything else means a
    concurrent writer touched the cache and the update is refused, leaving
    the current cache in place.  ``os.replace`` makes the swap itself
    atomic for readers.
    """
    cache.parent.mkdir(parents=True, exist_ok=True)
    lock_path = cache.with_name(cache.name + ".lock")
    lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        if fcntl is not None:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
        current = sha256_file(cache) if cache.exists() else None
        if current == target_sha:
            log("cache already holds the target package")
            return "already"
        if expect_sha is not None and current != expect_sha:
            raise UpdateError(
                "cache changed while the update was prepared "
                f"(expected {expect_sha}, found {current}); refusing to replace it"
            )
        tmp = cache.with_name(f".{cache.name}.{os.getpid()}.tmp")
        try:
            with tmp.open("wb") as fh:
                fh.write(new_bytes)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, cache)
            _fsync_dir(cache.parent)
        finally:
            tmp.unlink(missing_ok=True)
        if sha256_file(cache) != target_sha:
            raise UpdateError("cache verification failed after the swap")
        return "swapped"
    finally:
        if fcntl is not None:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


# -- top-level flow -----------------------------------------------------------
def update(server: str, job_id: str, cache: Path, timeout: float) -> str:
    base_bytes = cache.read_bytes() if cache.exists() else None
    base_sha = sha256_bytes(base_bytes) if base_bytes is not None else None
    target_sha, download_url = fetch_winner(server, job_id, timeout)
    if base_sha == target_sha:
        log("cache is already current")
        return "current"

    new_bytes: Optional[bytes] = None
    if base_bytes is not None:
        status, headers, body = http_get(
            f"{server}/jobs/{job_id}/delta?base_sha256={base_sha}", timeout
        )
        content_type = (headers.get("Content-Type") or "").split(";")[0].strip()
        if status == 200 and content_type == PATCH_MIME:
            log(f"applying patch against base {base_sha[:12]}...")
            new_bytes = apply_patch(base_bytes, body)
            if sha256_bytes(new_bytes) != target_sha:
                raise UpdateError(
                    "patched package does not match the published digest"
                )
        elif status == 200:
            try:
                reason = json.loads(body).get("reason", "no patch offered")
            except ValueError:
                reason = "no patch offered"
            log(f"delta declined ({reason}); falling back to a full download")
        else:
            log(f"delta request failed (HTTP {status}); falling back to a full download")

    if new_bytes is None:
        url = download_url if "://" in download_url else server + download_url
        status, _, body = http_get(url, timeout)
        if status != 200:
            raise UpdateError(f"download failed with HTTP {status}")
        if sha256_bytes(body) != target_sha:
            raise UpdateError("downloaded package does not match the published digest")
        new_bytes = body

    outcome = swap_cache(cache, new_bytes, expect_sha=base_sha, target_sha=target_sha)
    if outcome == "swapped":
        log(f"cache updated to {target_sha[:12]}... ({len(new_bytes)} bytes)")
    return outcome


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Incrementally update a shared CI package cache."
    )
    parser.add_argument(
        "--server",
        default=os.environ.get("CI_PACKAGER_URL", "http://127.0.0.1:8000"),
        help="packager base URL (default: %(default)s, env CI_PACKAGER_URL)",
    )
    parser.add_argument("--job-id", required=True, help="target job id")
    parser.add_argument("--cache", required=True, type=Path, help="cache file path")
    parser.add_argument("--timeout", type=float, default=30.0, help="HTTP timeout (s)")
    args = parser.parse_args(argv)
    try:
        update(args.server.rstrip("/"), args.job_id, args.cache, args.timeout)
    except (UpdateError, OSError) as exc:
        log(f"failed: {exc}; cache left unchanged")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
