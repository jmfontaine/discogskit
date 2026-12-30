"""Gzip framing and truncation cases shared with the production decompression tests."""

from __future__ import annotations

import gzip
import hashlib
import random
import zlib
from collections.abc import Iterator
from dataclasses import dataclass
from functools import cache
from pathlib import Path

# A complete header ending in eight zeros looks like the footer of an empty member.
HEADER_ZERO_EXTRA = bytes.fromhex("1f8b0804000000000000") + b"\x08\x00" + bytes(8)
HEADER_NAME_CUT = bytes.fromhex("1f8b0808000000000003") + b"test.x"
# rapidgzip's 0.16.0 Linux wheels aborted the interpreter at these cuts in labels().compressed.
ISAL_FAILING_CUTS = (88_082, 198_185, 616_578)
_REGRESSION_XML = b"<?xml version='1.0'?>\n<root>hello</root>" * 1000


@cache
def truncations() -> dict[str, bytes]:
    """Exact cuts exercised through both the isolated adapters and ensure_xml."""
    member = gzip.compress(_REGRESSION_XML, mtime=0)
    return {
        "header_only": member[:10],
        "payload_cut": member[:-20],
        "second_member_cut": member + member[:-20],
        "second_member_header_only": member + member[:10],
        "second_member_header_ending_in_zeros": member + HEADER_ZERO_EXTRA,
        "second_member_name_cut": member + HEADER_NAME_CUT,
    }


@cache
def labels() -> Case:
    """The original deterministic labels-like dump, about 880 KB compressed."""
    rng = random.Random(0)
    words = [
        "acid",
        "ambient",
        "bass",
        "blues",
        "dub",
        "electro",
        "folk",
        "funk",
        "house",
        "jazz",
        "punk",
        "soul",
        "techno",
    ]
    records = [b"<labels>"]
    for i in range(50_000):
        name = " ".join(rng.choices(words, k=rng.randint(1, 6)))
        records.append(
            f"<label><id>{i}</id><name>{name}</name>"
            f"<profile>{rng.random()}</profile></label>".encode()
        )
    records.append(b"</labels>")
    xml = b"\n".join(records)
    return Case("labels", gzip.compress(xml, mtime=0), xml, reject=False)


def requirement(case: str, valid: bool) -> str:
    """Distinguish local strictness from a malformed gzip stream."""
    if valid:
        return "valid"
    if case in ("zero-padding", "inter-member-padding") or case.startswith(
        "bad-header-crc"
    ):
        # RFC 1952 §2.3.1.2 permits skipping FHCRC. We require checking it.
        return "strict-policy"
    return "gzip-format"


def _optional(member: bytes) -> bytes:
    # RFC 1952 §2.3.1: FEXTRA with one subfield, FNAME, FCOMMENT, then FHCRC.
    header = (
        member[:3]
        + b"\x1e"
        + member[4:10]
        + b"\x06\0DK\x02\0ab"
        + b"test.xml\0comment\0"
    )
    return header + (zlib.crc32(header) & 0xFFFF).to_bytes(2, "little") + member[10:]


@dataclass(frozen=True)
class Case:
    """A damaged stream must be rejected even if it yields all the original bytes."""

    name: str
    compressed: bytes
    original: bytes | None = None
    reject: bool = True


def framing_cases() -> Iterator[Case]:
    """Small streams, without generating the large native crash regression fixture."""
    data = b"<label><id>1</id></label>" * 1000
    member = gzip.compress(data, mtime=0)
    empty = gzip.compress(b"", mtime=0)
    twice = data * 2
    yield Case("single", member, data, reject=False)
    yield Case("empty", empty, b"", reject=False)
    yield Case("concatenated", member + empty + member, twice, reject=False)
    yield Case("empty-last", member + empty, data, reject=False)
    yield Case("empty-first", empty + member, data, reject=False)
    optional = _optional(member)
    yield Case("optional-fields", optional, data, reject=False)
    yield Case("optional-later", member + optional, twice, reject=False)
    checksum = len(optional) - len(member[10:]) - 2
    bad_header = (
        optional[:checksum] + bytes([optional[checksum] ^ 1]) + optional[checksum + 1 :]
    )
    yield Case("bad-header-crc", bad_header, data)
    yield Case("bad-header-crc-later", member + bad_header, twice)
    yield Case("bad-header-crc-after-empty", empty + bad_header, data)
    yield Case("empty-last-truncated", member + empty[:-1], data)
    yield Case("inter-member-padding", member + bytes(16) + member, twice)
    yield Case("not-gzip", data)
    yield Case("short-header", member[:6], data)
    yield Case("short-body", member[: len(member) // 2], data)
    yield Case("short-footer", member[:-1], data)
    yield Case("trailing-junk", member + b"not gzip", data)
    yield Case("zero-padding", member + bytes(16), data)
    yield Case("raw-deflate", member[10:-8], data)
    yield Case("reserved-flags", member[:3] + b"\xe0" + member[4:], data)
    for flag in (0x20, 0x40, 0x80):
        malformed = member[:3] + bytes([flag]) + member[4:]
        yield Case(f"reserved-{flag:02x}", malformed, data)
        yield Case(f"reserved-later-{flag:02x}", member + malformed, twice)
        yield Case(f"reserved-after-empty-{flag:02x}", empty + malformed, data)
    yield Case("short-extra", member[:3] + b"\x04" + member[4:10] + b"\xff\xffabc")
    yield Case("short-comment", member[:3] + b"\x10" + member[4:10] + b"unfinished")
    for name, truncated in truncations().items():
        original = (
            _REGRESSION_XML * 2
            if name in ("second_member_cut", "second_member_header_only")
            else _REGRESSION_XML
        )
        if name in ("second_member_name_cut", "second_member_header_ending_in_zeros"):
            original = None
        yield Case(name, truncated, original)
    yield Case("next-payload", member + member[:-10], twice)
    yield Case("next-footer", member + member[:-1], twice)
    triple = data * 3
    for field, index in (("body", 10), ("crc", -8), ("size", -4)):
        damaged = bytearray(member)
        damaged[index] ^= 1
        for position in range(3):
            yield Case(
                f"bad-{field}-{position}",
                member * position + damaged + member * (2 - position),
                triple,
            )


def cases() -> Iterator[Case]:
    yield from framing_cases()
    full = labels()
    for cut in ISAL_FAILING_CUTS:
        yield Case(f"isal-{cut}", full.compressed[:cut], full.original)


def wrapped_size(path: Path, *, split: bool) -> tuple[int, str]:
    """Cross 4 GiB within one member or during a second, without allocating 4 GiB of XML.

    Keep the expansion ratio moderate even for readers that buffer by compressed size.
    """
    block = (random.Random(0).randbytes(4096) + bytes(60 * 1024)) * 16
    digest = hashlib.sha256()
    with path.open("xb") as raw:
        for count in (4095, 2) if split else (4097,):
            with gzip.GzipFile("", "wb", compresslevel=1, fileobj=raw, mtime=0) as out:
                for _ in range(count):
                    out.write(block)
                    digest.update(block)
    return 4097 * len(block), digest.hexdigest()
