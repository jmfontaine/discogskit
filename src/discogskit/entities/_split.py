"""Shared mmap-based XML split utility.

Splits a decompressed XML dump into byte-range chunks so that multiple processes can parse them independently
with no coordination.

One compiled regex walks a mmap of the file looking for every ``<tag>`` / ``<tag .../>`` / ``</tag>`` occurrence of
the record tag, so the per-byte work of locating candidate markup and parsing a start tag's attribute grammar runs in
C instead of a Python loop; it moves to a fresh mapping every ``_REMAP_BYTES``, so the file's pages don't pile up in
the process's resident set (issue #83). A record's own markup can contain further elements with the *same* tag
name (e.g. a label's ``<sublabels>`` holds more ``<label>`` elements), so Python only has to track nesting depth
from the events the regex yields: an opening tag increments it, a closing tag decrements it, and a self-closing
``<tag .../>`` doesn't change it unless it's at depth zero, in which case it's a complete record on its own. A
closing tag only ends a complete top-level record when it brings the depth back to zero. We make no assumption
about formatting — indentation, line endings, a separator between records, or ``>`` inside a quoted attribute
value — depth is what defines a boundary, not surrounding bytes. Comments, CDATA sections, processing
instructions and DOCTYPE declarations are matched and skipped whole, since they can contain tag-like text that
isn't a real element. Anything that starts like one of those constructs but doesn't close — an unterminated
comment, a malformed start tag, a stray or missing closing tag — is a hard error, as is anything before the first
record other than XML whitespace, an XML 1.0 UTF-8 declaration at byte 0 and the container's bare start tag, and
anything after the last record other than whitespace, well-formed comments and processing instructions, and exactly
one occurrence of the container's own closing tag: we fail loudly instead of guessing what unrecognized content means
or silently dropping it. Between two records, markup that could hide the container's end or the start of another
document is an error here too (see ``_find_misplaced_markup``); the workers reject any other stray content.
Each returned chunk ``[start, end)`` is guaranteed to contain only complete top-level elements, so workers can wrap
the bytes in an XML envelope and parse them as a document.
"""

from __future__ import annotations

import codecs
import mmap
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

# Zero or more "name=value" attributes (double- or single-quoted), consuming the quotes so a literal ">" or "/>"
# inside a value is never mistaken for the end of the tag.
_ATTRS = rb"(?:\s+[^\s=/>]+\s*=\s*(?:\"[^\"]*\"|'[^']*'))*\s*"

# XML's own whitespace production (S ::= (#x20 | #x9 | #xD | #xA)+), not Python's broader \s (which also matches
# \f and \v, neither of which XML allows).
_XML_WS = rb"[\x20\x09\x0d\x0a]"

# How much of a comment or processing instruction after the last record is copied out of the mapping and decoded at a
# time. At least 4, the longest UTF-8 character.
_CHECK_BYTES = 64 * 1024

# What XML 1.0's Char production leaves out of the characters valid UTF-8 can encode.
_NOT_CHAR = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]")

# XML 1.0's NameStartChar production, and the characters outside its NameChar production.
_NAME_START_CHARS = (
    ":A-Z_a-z\xc0-\xd6\xd8-\xf6\xf8-\u02ff\u0370-\u037d\u037f-\u1fff\u200c\u200d\u2070-\u218f\u2c00-\u2fef"
    "\u3001-\ud7ff\uf900-\ufdcf\ufdf0-\ufffd\U00010000-\U000effff"
)
_NAME_START = re.compile(f"[{_NAME_START_CHARS}]")
_NOT_NAME_CHAR = re.compile(
    f"[^{_NAME_START_CHARS}\\-.0-9\xb7\u0300-\u036f\u203f\u2040]"
)

# How far the record scan reads through one mapping of the file before it unmaps it and goes on through a fresh one.
# A mapping's pages count towards the process's resident set (RSS) until it's unmapped, so scanning the 62.7 GB
# releases dump through one mapping put up to 7 GiB of the file in the main process's RSS, how much depending on the
# memory the machine had free, not on any option (issue #83). Those pages are the file's cached contents, not memory
# the scan allocated, but /usr/bin/time and other RSS-based measures count them.
_REMAP_BYTES = 256 * 1024 * 1024


# Every "<" between two records: comments and processing instructions, matched whole so that nothing inside them counts
# as a tag, then an end tag's name, a start tag's name, or, for anything else, ``bad``. One cut short swallows the
# document after it up to that document's own "-->" or "?>", so a comment with another "--" in it is ``bad_comment``,
# and a processing instruction needs a name. A CDATA section can do the same, and may only hold whitespace here. An XML
# declaration isn't a processing instruction: it starts another document.
_GAP_MARKUP = re.compile(
    rb"<(?:!--(?s:.*?)--(?:>|(?P<bad_comment>))|!\[CDATA\[" + _XML_WS + rb"*\]\]>"
    rb"|\?(?![xX][mM][lL][\s?])(?P<pi>[^\s<>?]+)(?:\s(?s:.*?))?\?>"
    rb"|/(?P<end>[^\s<>/]+)\s*>|(?P<start>[^\s<>/!?]+)|(?P<bad>))"
)

# The rest of a start tag after its name: one attribute at a time, then the end. Neither runs past a "<", which XML
# doesn't allow in a tag, so a gap full of broken tags is still read in linear time.
_ATTR = re.compile(rb"\s+[^\s=/<>\"']+\s*=\s*(?:\"[^<\"]*\"|'[^<']*')")
_TAG_END = re.compile(rb"\s*(?P<empty>/)?>")

# How deep stray elements may nest between two records, and how long their names may be, before the scan rejects them
# itself instead of leaving them to the workers. This bounds the memory it takes to match their tags. A processing
# instruction's name isn't checked when it's longer.
_MAX_STRAY_DEPTH = 256
_MAX_NAME = 1024


def _compile_pattern(tag: bytes) -> re.Pattern[bytes]:
    """Compile a pattern matching every ``<tag>``, ``<tag .../>`` and ``</tag>`` occurrence of ``tag``, plus every
    comment, CDATA section, processing instruction and DOCTYPE declaration, each matched whole or not at all.

    A tag name that only shares ``tag`` as a prefix (``<label`` inside ``<labelfoo>`` or the container
    ``<labels>``) fails every branch below and is silently skipped, the same way a plain non-matching byte is.
    A `bad_*` group fires when a construct recognizably starts (the tag name boundary is right, or the construct
    opener matched) but doesn't close properly — an unterminated comment/CDATA/PI, or a malformed start or end
    tag — so the caller can raise instead of guessing where it actually ends.

    Comments and processing instructions are matched with ``.*?``, in constant memory: a repeated group would make the
    regex engine keep a state for every "-" or "?" in them, about 70 bytes each. Don't make such a group possessive
    instead: with a lookahead in it, CPython 3.11.4 fails to match valid markup
    (https://github.com/python/cpython/issues/100061).
    """
    t = re.escape(tag)
    return re.compile(
        rb"<(?:"
        + t
        + rb"(?:"
        + _ATTRS
        + rb"(?:(?P<open>>)|(?P<empty>/>))|(?P<bad_open>(?![^\s/>])))"
        + rb"|/"
        + t
        + rb"(?:\s*(?P<close>>)|(?P<bad_close>(?![^\s>])))"
        + rb"|!(?:--(?:(?s:.*?)-->|(?P<bad_comment>))"
        + rb"|\[CDATA\[(?:[^\]]*(?:\](?!\]>)[^\]]*)*\]\]>|(?P<bad_cdata>))"
        + rb"|DOCTYPE(?:[^\[>]*(?:\[[^\]]*\]\s*)?>|(?P<bad_doctype>)))"
        + rb"|\?(?:(?s:.*?)\?>|(?P<bad_pi>))"
        + rb")"
    )


def _is_name(name: bytes) -> bool:
    """Whether ``name`` is a Name in XML 1.0's grammar."""
    try:
        text = name.decode()
    except UnicodeDecodeError:
        return False
    return bool(_NAME_START.match(text)) and not _NOT_NAME_CHAR.search(text)


def _find_misplaced_markup(
    mm: mmap.mmap, start: int, end: int, container: bytes
) -> int | None:
    """Return the offset of the first markup in ``[start, end)``, the gap between two records, that may end the
    container or start another document, or None.

    That is any markup but comments, processing instructions, blank CDATA sections and complete stray elements: a
    ``<`` that starts none of them (a DOCTYPE or an XML declaration included), an end tag that doesn't match the last
    open start tag, a ``<container>`` outside any stray element, and a start tag that isn't shaped like one or is still
    open at the next record, as a broken closing tag can look like. The workers reject what is left, such as text,
    complete stray elements and what only they check: characters in text and comments, attribute names and duplicates,
    entity references.

    Some documents cut short still hide the next one's start. A processing instruction cut after its name and a space
    runs to the next "?>", and a comment runs to the next "-->", which may be in an attribute value: both can then be
    well-formed. The workers reject what follows if it isn't, such as the rest of that attribute.
    """
    # Where each open stray element's tag starts, and its name.
    open_elements: list[tuple[int, bytes]] = []
    for match in _GAP_MARKUP.finditer(mm, start, end):
        kind = match.lastgroup
        if kind is None:
            continue
        pos = match.start()
        name_start, name_end = match.span(kind)
        if kind in ("bad", "bad_comment"):
            return pos
        if name_end - name_start > _MAX_NAME:
            if kind == "pi":
                # Valid in XML, so left to the workers like the rest of a processing instruction.
                continue
            return pos
        name = mm[name_start:name_end]
        if kind == "end":
            if not open_elements or open_elements.pop()[1] != name:
                return pos
            continue
        if not _is_name(name):
            return pos
        if kind == "pi":
            continue
        if name == container and not open_elements:
            return pos
        while attr := _ATTR.match(mm, name_end, end):
            name_end = attr.end()
        tag_end = _TAG_END.match(mm, name_end, end)
        if tag_end is None or len(open_elements) == _MAX_STRAY_DEPTH:
            return pos
        if tag_end["empty"] is None:
            open_elements.append((pos, name))
    return open_elements[0][0] if open_elements else None


def _markup(
    fileno: int, pattern: re.Pattern[bytes]
) -> Iterator[tuple[int | None, int, int, mmap.mmap]]:
    """Yield ``(lastindex, start, end, mapping)`` for each match of ``pattern`` in the file, in order, as ``finditer``
    over one mapping of the whole file would. ``mapping`` is the one being scanned, open until the next match.

    Once a mapping has scanned ``_REMAP_BYTES``, the scan closes it and resumes in a fresh mapping at the end of the
    last match, which is where ``finditer`` itself would resume: no match is empty, and the pattern doesn't look
    behind its start.
    """
    pos = 0
    while True:
        mm = mmap.mmap(fileno, 0, access=mmap.ACCESS_READ)
        # Held by name so the finally below releases it: close() refuses to unmap while the iterator holds the buffer.
        matches = pattern.finditer(mm, pos)
        resume = None
        try:
            for match in matches:
                lastindex, (start, end) = match.lastindex, match.span()
                yield lastindex, start, end, mm
                if end - pos >= _REMAP_BYTES:
                    resume = end
                    break
        finally:
            del matches
            mm.close()
        if resume is None:
            return
        pos = resume


def _scan_records(
    mm: mmap.mmap,
    fileno: int,
    tag: bytes,
    container: bytes,
    target_chunk_bytes: int,
) -> tuple[list[tuple[int, int]], int]:
    """Scan the whole file for ``<tag>`` records, tracking nesting depth, and split them into byte ranges.

    A complete top-level record ends at a closing tag that brings the depth back to zero, or at a self-closing tag
    found at depth zero. Each range starts at the first record or where the previous range ended, and ends at the
    first record end at least ``target_chunk_bytes`` past its start, except the last, which ends after the last
    record. Only the open range's start is kept, not every record's end: the releases dump has tens of millions
    of records (issue #122). The scan reads the file at ``fileno`` through mappings of its own (see ``_markup``), and
    so do the checks between records, which would otherwise keep most of the file resident; ``mm``, a mapping of the
    same file, only serves the other checks and error messages, which read a few bytes each.

    Returns the ranges and the byte offset right after the last record. Raises ``ValueError`` for unsupported
    content before the first record (checked as soon as the scan reaches it, see ``_check_leading_content``), a
    closing tag with no matching opener, markup between two records that may end the container or start another
    document, an unclosed element at end of file, malformed or unterminated markup, or no ``<tag>`` elements at all.
    """
    pattern = _compile_pattern(tag)
    group_index = pattern.groupindex
    open_group = group_index["open"]
    empty_group = group_index["empty"]
    close_group = group_index["close"]
    bad_groups = frozenset(v for k, v in group_index.items() if k.startswith("bad_"))

    whitespace = re.compile(_XML_WS + rb"*")

    depth = 0
    range_start = -1
    data_end = -1
    splits: list[tuple[int, int]] = []
    for g, start, end, window in _markup(fileno, pattern):
        if range_start < 0:
            # Validate what precedes the first record before reading further (issue #79): a releases file is
            # tens of GB, and a record tag inside unsupported content (e.g. a container attribute value) must be
            # reported as that content, not as whatever structural error it causes later.
            if g == open_group or g == empty_group:
                range_start = start
                _check_leading_content(mm, range_start, tag, container)
            elif (g == close_group or g in bad_groups) and start > 0:
                _check_leading_content(mm, start, tag, container)
        elif (
            depth == 0
            and start != data_end
            and (g == open_group or g == empty_group)
            and not whitespace.fullmatch(window, data_end, start)
            and (pos := _find_misplaced_markup(window, data_end, start, container))
        ):
            # Such as two dumps in one file. A range would hold the markup, and the worker that rejects it only runs
            # once a load with --overwrite has dropped the existing tables (issue #328).
            raise ValueError(
                f"Unexpected markup at byte {pos}, before the <{tag.decode()}> record at byte {start}: "
                f"{mm[pos : min(pos + 40, start)]!r}"
            )
        if g == open_group:
            depth += 1
            continue
        if g == close_group:
            depth -= 1
            if depth < 0:
                raise ValueError(
                    f"</{tag.decode()}> at byte {start} has no matching <{tag.decode()}>"
                )
        elif g != empty_group:
            if g in bad_groups:
                raise ValueError(
                    f"Malformed or unterminated markup at byte {start}: "
                    f"{mm[start : start + 40]!r}"
                )
            # A comment, CDATA section, processing instruction or DOCTYPE matched whole: no depth change.
            continue
        if depth == 0:
            data_end = end
            if data_end - range_start >= target_chunk_bytes:
                splits.append((range_start, data_end))
                range_start = data_end

    if depth != 0:
        # The end of the last complete record, or the start of the first record when none is complete.
        raise ValueError(
            f"{depth} unclosed <{tag.decode()}> element(s) at end of file, at or after byte {max(range_start, data_end)}"
        )
    if range_start < 0:
        raise ValueError(f"No <{tag.decode()}> elements found")
    if range_start < data_end:
        splits.append((range_start, data_end))
    return splits, data_end


# What the worker's injected envelope reproduces exactly before the first record (issue #79): XML whitespace, at most
# an XML declaration for version 1.0 in UTF-8 (the one the envelope itself injects), and the container's start tag
# without attributes. Anything else (a byte-order mark, comments, processing instructions, a DOCTYPE, attributes on
# the container) would be dropped or reinterpreted by the envelope, so it's rejected rather than silently lost.
_EQ = _XML_WS + rb"*=" + _XML_WS + rb"*"
_XML_DECL = (
    rb"<\?xml"
    + _XML_WS
    + rb"+version"
    + _EQ
    + rb"(?:'1\.0'|\"1\.0\")"
    + rb"(?:"
    + _XML_WS
    + rb"+encoding"
    + _EQ
    + rb"(?:'(?i:utf-8)'|\"(?i:utf-8)\"))?"
    + rb"(?:"
    + _XML_WS
    + rb"+standalone"
    + _EQ
    + rb"(?:'(?:yes|no)'|\"(?:yes|no)\"))?"
    + _XML_WS
    + rb"*\?>"
)


def _describe_leading(mm: mmap.mmap, pos: int, container: bytes) -> str:
    """Name the unsupported construct starting at ``pos`` for the error message."""
    head = mm[pos : pos + 64]
    # Only a UTF-8 byte-order mark can get here: a UTF-16 or UTF-32 file has no ASCII ``<tag>`` for the record scan
    # to find, so it already failed with "No <tag> elements found".
    if head[:3] == b"\xef\xbb\xbf":
        return "a byte-order mark"
    if re.match(rb"<\?[xX][mM][lL](?:" + _XML_WS + rb"|\?>)", head):
        return "an XML declaration other than version 1.0 in UTF-8 at the start of the file"
    if head.startswith(b"<!DOCTYPE"):
        return "a DOCTYPE"
    if head.startswith(b"<!--"):
        return "a comment"
    if head.startswith(b"<?"):
        return "a processing instruction"
    # An attribute must be preceded by whitespace; ``<container/>`` or ``<containerx>`` aren't attribute lists.
    if re.match(
        rb"<" + re.escape(container) + _XML_WS + rb"+[^\x20\x09\x0d\x0a>]", head
    ):
        return f"attributes on <{container.decode()}> (e.g. a namespace declaration)"
    return f"unexpected content {head[:40]!r}"


def _check_leading_content(
    mm: mmap.mmap, data_start: int, tag: bytes, container: bytes
) -> None:
    """Raise unless everything before the first record is something the worker's injected envelope reproduces.

    Workers parse each chunk inside their own ``<?xml version='1.0' encoding='UTF-8'?><container>`` envelope, so a
    different encoding, a DOCTYPE, or attributes on the container (namespace declarations included) would be
    misread or silently dropped. Fail before any parsing instead, naming what was found.
    """
    parts = (
        # XML only allows the declaration at byte 0, so whitespace may follow it but not precede it.
        re.compile(rb"(?:" + _XML_DECL + rb")?" + _XML_WS + rb"*"),
        re.compile(rb"<" + re.escape(container) + _XML_WS + rb"*>"),
        re.compile(_XML_WS + rb"*"),
    )
    # Every part must match, in order, and together cover exactly [0, data_start). Checking only the final position
    # would accept a missing container tag when the first record starts at byte 0.
    pos = 0
    complete = True
    for part in parts:
        match = part.match(mm, pos, data_start)
        if match is None:
            complete = False
            break
        pos = match.end()
    if not complete or pos != data_start:
        what = (
            f"missing <{container.decode()}> start tag before the first record"
            if pos == data_start
            else _describe_leading(mm, pos, container)
        )
        raise ValueError(
            f"Unsupported content before the first <{tag.decode()}> record at byte {pos}: {what}"
        )


def _trailing_error(tag: bytes, pos: int, what: str) -> ValueError:
    return ValueError(
        f"Malformed XML after the last <{tag.decode()}> record at byte {pos}: {what}"
    )


def _find_char(
    mm: mmap.mmap, start: int, end: int, tag: bytes, pattern: re.Pattern[str]
) -> tuple[int, str] | None:
    """Return the byte offset and value of the first character in ``[start, end)`` that ``pattern``, which matches
    one character, matches, or None. Raises if it reaches bytes that aren't UTF-8 first."""
    while start < end:
        piece = mm[start : min(start + _CHECK_BYTES, end)]
        try:
            # Unless this is the last piece, a character cut by its end is left for the next one.
            text, used = codecs.utf_8_decode(piece, "strict", start + len(piece) == end)
        except UnicodeDecodeError as exc:
            raise _trailing_error(tag, start + exc.start, "invalid UTF-8") from exc
        if match := pattern.search(text):
            return start + len(text[: match.start()].encode()), match.group()
        start += used
    return None


def _check_chars(mm: mmap.mmap, start: int, end: int, tag: bytes) -> None:
    """Raise unless ``[start, end)`` is UTF-8 and holds only characters XML allows."""
    if found := _find_char(mm, start, end, tag, _NOT_CHAR):
        pos, char = found
        raise _trailing_error(
            tag, pos, f"character U+{ord(char):04X}, which XML doesn't allow"
        )


def _check_comment(mm: mmap.mmap, start: int, tag: bytes) -> int:
    """Raise unless the comment at ``start`` is well-formed; return the offset right after it."""
    # The main scan found its "-->", so there is a "--"; the first one must be that "-->".
    close = mm.find(b"--", start + 4)
    if mm[close : close + 3] != b"-->":
        raise _trailing_error(tag, close, "'--' inside a comment")
    _check_chars(mm, start + 4, close, tag)
    return close + 3


def _check_pi(mm: mmap.mmap, start: int, tag: bytes) -> int:
    """Raise unless the processing instruction at ``start`` is well-formed; return the offset right after it."""
    name = start + 2
    # The main scan found this "?>".
    close = mm.find(b"?>", name)
    _check_chars(mm, name, close, tag)
    space = re.compile(_XML_WS).search(mm, name, close)
    name_end = close if space is None else space.start()
    if re.compile(rb"[xX][mM][lL]").fullmatch(mm, name, name_end):
        raise _trailing_error(
            tag,
            name,
            f"the name '{mm[name:name_end].decode()}' is reserved for the XML declaration, which is only allowed at"
            " the start of the file",
        )
    # The name is valid UTF-8, so only a character cut by the slice's end is ignored.
    first = mm[name : min(name + 4, name_end)].decode(errors="ignore")
    bad = None if _NAME_START.match(first) else name
    if bad is None and (found := _find_char(mm, name, name_end, tag, _NOT_NAME_CHAR)):
        bad = found[0]
    if bad is not None:
        raise _trailing_error(tag, bad, "a processing instruction without a valid name")
    return close + 2


def _check_trailing_content(
    mm: mmap.mmap, data_end: int, tag: bytes, container: bytes
) -> None:
    """Raise unless what follows the last record is exactly the container's closing tag, once, with nothing around it
    but whitespace and well-formed comments and processing instructions.

    After the closer that's XML's ``Misc`` production; before it, a CDATA section or DOCTYPE would be content no
    chunk carries or markup XML doesn't allow there. No chunk carries the comments and processing instructions
    either, so no worker's parser ever checks them: this does, against XML 1.0's grammar (issue #328). It reads the
    mapping in place and decodes it in slices of ``_CHECK_BYTES``, where expat and libxml2 would each buffer a whole
    comment however small the pieces they are fed.

    A missing closer looks like a file truncated right at a record boundary — the likeliest and most dangerous
    way this check can be wrong, since nothing else here would catch it. A different or repeated tag name, or
    anything else this scan doesn't recognize, is rejected the same way: this is never a guess at what valid
    content would mean, only at what the splitter can and cannot classify.
    """
    length = len(mm)
    closer = re.compile(rb"</" + re.escape(container) + _XML_WS + rb"*>")
    whitespace = re.compile(_XML_WS + rb"+")
    closed = False
    pos = data_end
    while pos < length:
        if match := whitespace.match(mm, pos):
            pos = match.end()
        elif mm[pos : pos + 4] == b"<!--":
            pos = _check_comment(mm, pos, tag)
        elif mm[pos : pos + 2] == b"<?":
            pos = _check_pi(mm, pos, tag)
        elif not closed and (match := closer.match(mm, pos)):
            closed = True
            pos = match.end()
        else:
            break
    if pos != length or not closed:
        trailing = mm[data_end : min(length, data_end + 40)]
        raise ValueError(
            f"Expected </{container.decode()}> after the last <{tag.decode()}> record at byte {data_end}, "
            f"found: {trailing!r}"
        )


def find_split_points(
    file_path: str, target_chunk_bytes: int, tag: str, container: str
) -> list[tuple[int, int]]:
    """Split the ``<tag>`` records in ``file_path`` into byte ranges of about ``target_chunk_bytes``.

    ``container`` is the enclosing element (``<container>...<tag/>...</container>``): its closing tag is the
    only thing that may follow the last record.
    """
    # Zero or less would silently put every record in a range of its own.
    if target_chunk_bytes <= 0:
        raise ValueError(
            f"target_chunk_bytes must be positive, got {target_chunk_bytes}"
        )
    tag_bytes = tag.encode()
    container_bytes = container.encode()
    try:
        with open(file_path, "rb") as f:
            mm = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
            try:
                splits, data_end = _scan_records(
                    mm, f.fileno(), tag_bytes, container_bytes, target_chunk_bytes
                )
                _check_trailing_content(mm, data_end, tag_bytes, container_bytes)
                return splits
            finally:
                mm.close()
    except ValueError as exc:
        # Callers pass only a path, and mmap's own errors (an empty file) don't name it.
        raise ValueError(f"{file_path}: {exc}") from exc
