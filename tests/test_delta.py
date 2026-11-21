"""Delta patches: ZIP layout parsing, shifted-entry reuse, the /delta API."""

from __future__ import annotations

import concurrent.futures
import hashlib
import io
import random
import zipfile

import pytest
from conftest import submit, wait_for_state

from app import delta


def rnd(seed: int, n: int) -> bytes:
    # Incompressible bytes so compressed segments are as large as the input.
    return random.Random(seed).randbytes(n)


def make_zip(entries: list[tuple[str, bytes]]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in entries:
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            zf.writestr(info, data)
    return buf.getvalue()


def segments(data: bytes) -> dict[bytes, bytes]:
    return {
        e.name: data[e.data_offset : e.data_offset + e.data_length]
        for e in delta.parse_layout(data)
    }


def copy_ops(patch: bytes) -> list[list[int]]:
    header, _ = delta.parse_patch(patch)
    return [op["copy"] for op in header["ops"] if "copy" in op]


# -- unit: layout, reuse, shifting --------------------------------------------
def test_roundtrip_basic():
    base = make_zip([("a.txt", rnd(1, 2000)), ("b.txt", rnd(2, 2000))])
    target = make_zip([("a.txt", rnd(1, 2000)), ("b.txt", rnd(9, 2000))])
    patch = delta.build_patch(base, target)
    assert delta.apply_patch(base, patch) == target
    # a.txt is identical in both zips -> reused; b.txt differs -> literal.
    assert len(copy_ops(patch)) == 1


def test_shifted_entries_are_reused():
    shared = [("a.bin", rnd(1, 3000)), ("b.bin", rnd(2, 3000)), ("c.bin", rnd(3, 3000))]
    base = make_zip(shared)
    target = make_zip([shared[2], shared[0], shared[1]])  # reordered
    base_segs, target_segs = segments(base), segments(target)
    assert base_segs == target_segs  # same compressed data, different offsets
    assert base_segs.keys() == target_segs.keys()

    patch = delta.build_patch(base, target)
    assert delta.apply_patch(base, patch) == target
    copies = copy_ops(patch)
    assert len(copies) == 3
    # Every copy op lifts a real segment out of the base file...
    for offset, length in copies:
        assert bytes(base[offset : offset + length]) in set(target_segs.values())
    # ...and at least one entry moved, proving reuse works across shifts.
    base_layout = {e.name: e.data_offset for e in delta.parse_layout(base)}
    target_layout = {e.name: e.data_offset for e in delta.parse_layout(target)}
    assert any(base_layout[n] != target_layout[n] for n in base_layout)
    assert len(patch) < len(target)


def test_inserted_entry_shifts_followers():
    base = make_zip([("b.bin", rnd(2, 3000)), ("c.bin", rnd(3, 3000))])
    target = make_zip(
        [("a.bin", rnd(1, 3000)), ("b.bin", rnd(2, 3000)), ("c.bin", rnd(3, 3000))]
    )
    patch = delta.build_patch(base, target)
    assert delta.apply_patch(base, patch) == target
    assert len(copy_ops(patch)) == 2  # b.bin and c.bin shifted but reused
    assert len(patch) < len(target)


def test_changed_entry_is_not_reused():
    base = make_zip([("a.bin", rnd(1, 2000))])
    target = make_zip([("a.bin", rnd(9, 2000))])
    patch = delta.build_patch(base, target)
    assert copy_ops(patch) == []
    assert delta.apply_patch(base, patch) == target
    # All-literal patch is bigger than the target -> caller falls back.
    assert len(patch) > len(target)


def test_unparseable_target_becomes_one_literal():
    base = make_zip([("a.bin", rnd(1, 1000))])
    garbage = b"\x00" * 1000
    patch = delta.build_patch(base, garbage)
    header, _ = delta.parse_patch(patch)
    assert header["ops"] == [{"lit": [0, 1000]}]
    assert delta.apply_patch(base, patch) == garbage
    assert len(patch) > len(garbage)


def test_apply_rejects_wrong_base():
    base = make_zip([("a.bin", rnd(1, 1000))])
    target = make_zip([("a.bin", rnd(1, 1000)), ("b.bin", rnd(2, 1000))])
    patch = delta.build_patch(base, target)
    with pytest.raises(delta.DeltaError, match="base"):
        delta.apply_patch(make_zip([("other.bin", b"x")]), patch)


def test_apply_rejects_tampered_patch():
    base = make_zip([("a.bin", rnd(1, 1000))])
    target = make_zip([("a.bin", rnd(1, 1000)), ("b.bin", rnd(2, 1000))])
    patch = bytearray(delta.build_patch(base, target))
    patch[-1] ^= 0xFF  # flip a literal byte
    with pytest.raises(delta.DeltaError, match="target digest"):
        delta.apply_patch(base, bytes(patch))


def test_parse_rejects_garbage():
    with pytest.raises(delta.DeltaError):
        delta.parse_layout(b"not a zip at all")
    with pytest.raises(delta.DeltaError):
        delta.parse_patch(b"junk")
    with pytest.raises(delta.DeltaError):
        delta.parse_patch(delta.MAGIC + b"\x00")


# -- API: the /jobs/{id}/delta endpoint ----------------------------------------
def publish(client, files, **options) -> dict:
    job = wait_for_state(client, submit(client, files, **options)["job_id"])
    assert job["state"] == "succeeded"
    return job


def test_delta_endpoint_roundtrip_with_shift(client):
    old = publish(client, [("b.bin", rnd(2, 4000)), ("c.bin", rnd(3, 4000))])
    new = publish(
        client,
        [("a.bin", rnd(1, 1500)), ("b.bin", rnd(2, 4000)), ("c.bin", rnd(3, 4000))],
    )
    old_zip = client.get(f"/jobs/{old['job_id']}/artifact").content
    new_zip = client.get(f"/jobs/{new['job_id']}/artifact").content

    response = client.get(
        f"/jobs/{new['job_id']}/delta",
        params={"base_sha256": old["artifact"]["sha256"]},
    )
    assert response.status_code == 200
    assert response.headers["content-type"] == delta.MIME
    assert response.headers["x-base-sha256"] == old["artifact"]["sha256"]
    assert response.headers["x-target-sha256"] == new["artifact"]["sha256"]
    patch = response.content
    assert len(patch) < len(new_zip)
    rebuilt = delta.apply_patch(old_zip, patch)
    assert rebuilt == new_zip
    assert hashlib.sha256(rebuilt).hexdigest() == new["artifact"]["sha256"]
    # The shared entries were reused even though a.bin shifted them.
    assert len(copy_ops(patch)) == 2


def test_delta_fallback_when_base_unknown(client):
    new = publish(client, [("x.txt", b"hello\n")])
    response = client.get(
        f"/jobs/{new['job_id']}/delta", params={"base_sha256": "00" * 32}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["patched"] is False
    assert "no published package" in body["reason"]
    assert body["download_url"] == f"/jobs/{new['job_id']}/artifact"
    assert body["target_sha256"] == new["artifact"]["sha256"]
    assert client.get(body["download_url"]).status_code == 200


def test_delta_fallback_when_patch_not_smaller(client):
    old = publish(client, [("old.bin", rnd(21, 3000))])
    new = publish(client, [("new.bin", rnd(22, 3000))])  # nothing shared
    response = client.get(
        f"/jobs/{new['job_id']}/delta",
        params={"base_sha256": old["artifact"]["sha256"]},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["patched"] is False
    assert "not smaller" in body["reason"]
    assert body["download_url"] == f"/jobs/{new['job_id']}/artifact"


def test_delta_errors(client):
    job = wait_for_state(
        client,
        submit(client, [("x.txt", b"x\n")], first_fail="true", retry_fail="true")[
            "job_id"
        ],
    )
    assert job["state"] == "failed"
    assert (
        client.get(f"/jobs/{job}/delta", params={"base_sha256": "00" * 32}).status_code
        == 404
    )
    assert (
        client.get("/jobs/nope/delta", params={"base_sha256": "00" * 32}).status_code
        == 404
    )
    published = publish(client, [("y.txt", b"y\n")])
    assert (
        client.get(
            f"/jobs/{published['job_id']}/delta", params={"base_sha256": "xyz"}
        ).status_code
        == 422
    )
    assert (
        client.get(
            f"/jobs/{published['job_id']}/delta", params={"base_sha256": "aa"}
        ).status_code
        == 422
    )


def test_delta_in_openapi(client):
    spec = client.get("/openapi.json").json()
    operation = spec["paths"]["/jobs/{job_id}/delta"]["get"]
    content = operation["responses"]["200"]["content"]
    assert "application/json" in content
    assert delta.MIME in content


def test_delta_concurrent_requests_are_consistent(client):
    old = publish(client, [("b.bin", rnd(2, 4000)), ("c.bin", rnd(3, 4000))])
    new = publish(
        client,
        [("a.bin", rnd(1, 1500)), ("b.bin", rnd(2, 4000)), ("c.bin", rnd(3, 4000))],
    )
    old_zip = client.get(f"/jobs/{old['job_id']}/artifact").content
    new_zip = client.get(f"/jobs/{new['job_id']}/artifact").content

    def fetch(_):
        response = client.get(
            f"/jobs/{new['job_id']}/delta",
            params={"base_sha256": old["artifact"]["sha256"]},
        )
        assert response.status_code == 200
        assert response.headers["content-type"] == delta.MIME
        return response.content

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        patches = list(pool.map(fetch, range(8)))
    assert len(set(patches)) == 1
    assert delta.apply_patch(old_zip, patches[0]) == new_zip
