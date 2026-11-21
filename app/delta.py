"""ZIP-level delta patches between two published packages.

A patch describes how to rebuild the *target* ZIP from a *base* ZIP that a
CI runner already has cached.  Both archives are parsed at the entry level:
whenever the target holds an entry whose **path** and **compressed data**
both match an entry in the base, the patch copies that compressed segment
straight out of the base file -- even when the entry sits at a different
offset there (entries shift when files are added, removed or reordered).
Everything else (local headers, the central directory, new or changed entry
data) is carried as literals, so applying the ops rebuilds the target byte
for byte and the published SHA-256 is a complete integrity check.

The patch is self-describing::

    magic       b"ZIPDELTA1\\n" (10 bytes)
    header_len  uint32 big-endian
    header      JSON object (format, digests, sizes, ops)
    literals    concatenated literal bytes referenced by the "lit" ops

Only the standard library is used; ``scripts/update_cache.py`` carries a
mirror of the apply side so runners do not need this package installed.
"""

from __future__ import annotations

import hashlib
import json
import struct
from dataclasses import dataclass

MAGIC = b"ZIPDELTA1\n"
FORMAT = "zipdelta/1"
MIME = "application/x-zipdelta"

_LOC_SIG = b"PK\x03\x04"
_CEN_SIG = b"PK\x01\x02"
_EOCD_SIG = b"PK\x05\x06"
_EOCD_LEN = 22
_MAX_COMMENT = 65535
_U32_SENTINEL = 0xFFFFFFFF  # ZIP64 marker; such archives are not diffed


class DeltaError(RuntimeError):
    """A ZIP cannot be parsed or a patch cannot be applied."""


@dataclass
class Entry:
    """One ZIP member's compressed-data span, in file coordinates."""

    name: bytes  # raw path bytes from the central directory
    header_offset: int  # absolute offset of the local header
    data_offset: int  # absolute offset of the compressed data
    data_length: int  # compressed size in bytes


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def parse_layout(data: bytes) -> list[Entry]:
    """Return entry spans in file order; raise DeltaError for unusual ZIPs.

    The central directory is trusted for names, compressed sizes and local
    header offsets; each local header is then consulted for the exact data
    offset (its name/extra lengths may differ from the central record).
    """
    if len(data) < _EOCD_LEN:
        raise DeltaError("file too small to be a ZIP")
    window = data[-(_EOCD_LEN + _MAX_COMMENT) :]
    pos = window.rfind(_EOCD_SIG)
    while pos >= 0:
        if pos + _EOCD_LEN <= len(window):
            (comment_len,) = struct.unpack_from("<H", window, pos + 20)
            if pos + _EOCD_LEN + comment_len == len(window):
                break
        pos = window.rfind(_EOCD_SIG, 0, pos)
    if pos < 0:
        raise DeltaError("end of central directory not found")
    eocd = window[pos : pos + _EOCD_LEN]
    (count,) = struct.unpack_from("<H", eocd, 10)
    (cd_size,) = struct.unpack_from("<I", eocd, 12)
    (cd_offset,) = struct.unpack_from("<I", eocd, 16)
    if cd_offset + cd_size > len(data):
        raise DeltaError("central directory outside the file")

    entries: list[Entry] = []
    p = cd_offset
    for _ in range(count):
        if p + 46 > len(data) or data[p : p + 4] != _CEN_SIG:
            raise DeltaError("bad central directory entry")
        (csize,) = struct.unpack_from("<I", data, p + 20)
        (name_len,) = struct.unpack_from("<H", data, p + 28)
        (extra_len,) = struct.unpack_from("<H", data, p + 30)
        (comment_len,) = struct.unpack_from("<H", data, p + 32)
        (lh_offset,) = struct.unpack_from("<I", data, p + 42)
        if csize == _U32_SENTINEL or lh_offset == _U32_SENTINEL:
            raise DeltaError("ZIP64 archives are not supported")
        name = data[p + 46 : p + 46 + name_len]
        if lh_offset + 30 > len(data) or data[lh_offset : lh_offset + 4] != _LOC_SIG:
            raise DeltaError("bad local header")
        (l_name_len,) = struct.unpack_from("<H", data, lh_offset + 26)
        (l_extra_len,) = struct.unpack_from("<H", data, lh_offset + 28)
        data_offset = lh_offset + 30 + l_name_len + l_extra_len
        if data_offset + csize > len(data):
            raise DeltaError("entry data outside the file")
        entries.append(
            Entry(
                name=name,
                header_offset=lh_offset,
                data_offset=data_offset,
                data_length=csize,
            )
        )
        p += 46 + name_len + extra_len + comment_len

    entries.sort(key=lambda e: e.header_offset)
    prev_end = 0
    for entry in entries:
        if entry.header_offset < prev_end:
            raise DeltaError("overlapping entries")
        prev_end = entry.data_offset + entry.data_length
    return entries


def build_patch(
    base: bytes,
    target: bytes,
    *,
    base_job_id: str = "",
    target_job_id: str = "",
) -> bytes:
    """Build a self-describing patch that turns *base* into *target*.

    Reuse is keyed on (entry path, compressed-data digest): a target entry
    whose compressed bytes match a base entry with the same path becomes a
    ``copy`` op against the base file, wherever that entry lives in the
    base.  Unparseable inputs degrade to an all-literal patch, which the
    caller then rejects as "not smaller than the full package".
    """
    index: dict[tuple[bytes, str], tuple[int, int]] = {}
    try:
        for entry in parse_layout(base):
            seg = base[entry.data_offset : entry.data_offset + entry.data_length]
            index.setdefault(
                (entry.name, _sha256(seg)), (entry.data_offset, entry.data_length)
            )
    except DeltaError:
        index = {}
    try:
        layout = parse_layout(target)
    except DeltaError:
        layout = []

    ops: list[dict] = []
    literals = bytearray()

    def add_literal(span: bytes) -> None:
        if not span:
            return
        if ops and "lit" in ops[-1]:
            ops[-1]["lit"][1] += len(span)
        else:
            ops.append({"lit": [len(literals), len(span)]})
        literals.extend(span)

    pos = 0
    for entry in layout:
        # Local header (plus any gap, e.g. a previous data descriptor).
        add_literal(target[pos : entry.data_offset])
        seg = target[entry.data_offset : entry.data_offset + entry.data_length]
        hit = index.get((entry.name, _sha256(seg)))
        if hit is not None and base[hit[0] : hit[0] + hit[1]] == seg:
            ops.append({"copy": [hit[0], hit[1]]})
        else:
            add_literal(seg)
        pos = entry.data_offset + entry.data_length
    # Data descriptors of the last entry, central directory, EOCD, comment.
    add_literal(target[pos:])

    header = {
        "format": FORMAT,
        "base_sha256": _sha256(base),
        "target_sha256": _sha256(target),
        "target_size": len(target),
        "base_job_id": base_job_id,
        "target_job_id": target_job_id,
        "ops": ops,
    }
    encoded = json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return MAGIC + struct.pack(">I", len(encoded)) + encoded + bytes(literals)


def parse_patch(patch: bytes) -> tuple[dict, bytes]:
    """Split a patch into its JSON header and the literal block."""
    if not patch.startswith(MAGIC):
        raise DeltaError("not a zipdelta patch")
    if len(patch) < len(MAGIC) + 4:
        raise DeltaError("truncated patch")
    (hlen,) = struct.unpack_from(">I", patch, len(MAGIC))
    hstart = len(MAGIC) + 4
    if hlen == 0 or hstart + hlen > len(patch):
        raise DeltaError("bad patch header length")
    try:
        header = json.loads(patch[hstart : hstart + hlen])
    except json.JSONDecodeError as exc:
        raise DeltaError(f"bad patch header: {exc}") from exc
    if not isinstance(header, dict) or header.get("format") != FORMAT:
        raise DeltaError("unsupported patch format")
    if not isinstance(header.get("ops"), list):
        raise DeltaError("patch header is missing ops")
    return header, patch[hstart + hlen :]


def apply_patch(base: bytes, patch: bytes) -> bytes:
    """Rebuild the target ZIP from *base* and *patch*.

    The base must hash to the patch's ``base_sha256`` and the rebuilt bytes
    to its ``target_sha256``; anything else raises DeltaError.
    """
    header, literals = parse_patch(patch)
    if _sha256(base) != header.get("base_sha256"):
        raise DeltaError("base package does not match the patch")
    out = bytearray()
    for op in header["ops"]:
        if not isinstance(op, dict) or len(op) != 1:
            raise DeltaError("malformed op")
        if "copy" in op:
            source, span = base, op["copy"]
        elif "lit" in op:
            source, span = literals, op["lit"]
        else:
            raise DeltaError("unknown op")
        try:
            offset, length = int(span[0]), int(span[1])
        except (TypeError, ValueError, IndexError) as exc:
            raise DeltaError("malformed op span") from exc
        if offset < 0 or length < 0 or offset + length > len(source):
            raise DeltaError("op outside its source")
        out += source[offset : offset + length]
    if len(out) != header.get("target_size"):
        raise DeltaError("rebuilt package has the wrong size")
    if _sha256(bytes(out)) != header.get("target_sha256"):
        raise DeltaError("rebuilt package does not match the target digest")
    return bytes(out)
