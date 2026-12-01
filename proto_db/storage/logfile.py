"""Framed append-only log files (8.3d re-review 10, R2; ruling R58).

Every append-only log of the local tier -- the acceptor log (``roots.log`` and the per-node
``*.roots`` files of a shared storage), ``ranges.log`` and ``segments.log`` -- uses this file
format and opens through :func:`open_log`.

File layout (format versions 2 and 3, D46 fix round 13; 3 differs only in what an acceptor log
may hold)::

    header  LOG_MAGIC (8 bytes) | format version (u16 LE) | kind (4 ASCII bytes)
    frame   FRAME_MAGIC (2 bytes) | length (u32 LE, > 0) | payload_crc (u32 LE) | header_crc (u32 LE)
            | payload (``length`` bytes)

``payload_crc`` is the CRC32 of the payload and ``header_crc`` the CRC32 of the ten bytes
before it, so a frame header is self-validating: its length is trusted only when its own CRC
matches, without reading the payload.  The kind names the log (``b"ROOT"``, ``b"RANG"``,
``b"SEGS"``), so one log is never read as another.  (Version 1 framed ``length | crc32 over
the length and the payload | payload``: a damaged length was detected, but only by reading
the extent it claimed, which made the search below quadratic in the worst case.)

Reading a log (:func:`scan`) walks the frames from the header.  At the first position ``pos``
that does not hold a valid frame it decides, framing first, between two cases:

* **a torn tail**: what an interrupted append left (a failed ``write``, a ``SIGKILL`` or a
  power loss before the bytes were synced): it is dropped, and every frame before it is
  valid.  It is one when fewer bytes than a frame header remain, or when the frame header at
  ``pos`` is valid and its frame extends past the end of the file (the writer stopped inside
  it), or otherwise when no valid frame starts after it: after the frame's extent when its
  header is valid (only the payload is damaged), at any offset after ``pos`` when the header
  itself is invalid (its extent is unknown);
* **mid-log corruption**: such a search finds a valid frame.  The log lost or damaged bytes
  that later entries were written after; nothing silently drops those later entries,
  :class:`~proto_db.errors.ProtoCorruptionError` is raised instead.

The search is exact (the answer of trying every offset) and linear in the bytes searched, with
no cap: the regular-expression engine finds the candidate offsets (the frame magic), each costs
a 10-byte header CRC, and only a candidate with a valid header whose extent fits has its
payload checked.  A payload of at most 16 KiB gets a direct CRC; a longer one's CRC is derived
from prefix CRCs of the searched region kept at 4 KiB checkpoints, with zlib's
``crc32_combine`` arithmetic (:mod:`proto_db.storage.crc`), so even crafted header-valid
frames cost at most 16 KiB of CRC each (8.3d re-review 13, N1: round 13 checked every such
payload in full, which was quadratic).

A header that is only partly there (a prefix of the expected header, possibly followed by
zero bytes, and nothing else) is a torn tail too: the log is new.  Any other header (a
different magic, kind or a file of another format) raises ``ProtoCorruptionError``, a
different version ``ProtoNotSupportedError``.

Opening a log for appends (:func:`open_log`) truncates a torn tail to the last valid frame
and ``fsync``-s the file before it returns the descriptor, so an append never lands after
torn bytes (where the next reader would stop before it).  This covers the recovery of a
handle poisoned by a failed append (close and reopen) and a crash or power loss in the
middle of an append alike.  A trim is logged at warning level.
"""
import errno
import logging
import os
import re
import struct
import zlib
from typing import NamedTuple

from ..errors import ProtoCorruptionError, ProtoLockingError, ProtoNotSupportedError, attach_secondary_errors
from .crc import PrefixCrc

__all__ = ["LOG_MAGIC", "LOG_FORMAT_VERSION", "LOG_WRITE_VERSION", "READABLE_LOG_VERSIONS", "FRAME_MAGIC",
           "HEADER_SIZE", "FRAME_OVERHEAD", "ScanResult", "encode_header", "header_version", "set_header_version",
           "encode_frame", "scan", "read_fd", "read_log", "open_log", "log_contents", "write_all",
           "prepare_replacement", "fsync_dir"]

logger = logging.getLogger(__name__)

LOG_MAGIC = b"PDB2LOG\0"
#: Version of the framed log format (the highest one read); bump it when the header, the framing
#: or the acceptor log's entry kinds change.
#: 2: self-validating frame headers (D46 fix round 13).
#: 3: the acceptor log's versioned entry (kind 7), which carries a root or records of a storage
#: format above 4 (runtime registry, ruling R151 fix round 1).
LOG_FORMAT_VERSION = 3
#: The version written in the header of a log that holds nothing of a later version: a log
#: whose entries need version 3 (:mod:`proto_db.cluster.rootlog`) is written as 3, every other
#: log keeps 2, byte for byte, so a reader of the previous revision keeps opening it.
LOG_WRITE_VERSION = 2
#: Versions this code reads.
READABLE_LOG_VERSIONS = frozenset({2, 3})
#: First two bytes of every frame (a search candidate marker; the header CRC decides).
FRAME_MAGIC = b"\xc1\xf7"
_HEADER = struct.Struct("<8sH4s")
_FRAME = struct.Struct("<2sIII")                # magic, length, payload crc, header crc
_FRAME_BODY = _FRAME.size - 4                   # the bytes the header CRC covers
HEADER_SIZE = _HEADER.size
FRAME_OVERHEAD = _FRAME.size
_CANDIDATE = re.compile(re.escape(FRAME_MAGIC), re.DOTALL)
_CRC_CHECKPOINT = 4 * 1024                      # bytes between prefix-CRC checkpoints of a search
_CRC_DIRECT = 4 * _CRC_CHECKPOINT               # payloads up to this size get a direct CRC
_O_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_O_BINARY = getattr(os, "O_BINARY", 0)


class ScanResult(NamedTuple):
    """What :func:`scan` found: the ``payloads`` of the valid frames, in order, ``valid_end``
    the offset just past the last valid frame (0 when even the header is missing or torn),
    and ``torn`` True when bytes past ``valid_end`` form a torn tail to drop."""

    payloads: list
    valid_end: int
    torn: bool


def encode_header(kind: bytes, version: int = None) -> bytes:
    """The header of a log of ``kind`` (4 ASCII bytes) and format ``version`` (default
    :data:`LOG_WRITE_VERSION`)."""
    return _HEADER.pack(LOG_MAGIC, LOG_WRITE_VERSION if version is None else version, kind)


def header_version(data) -> int:
    """The format version in the (valid, complete) log header at the start of ``data``."""
    return _HEADER.unpack_from(data)[1]


def set_header_version(path: str, kind: bytes, version: int) -> None:
    """Rewrite the header of the log at ``path`` with format ``version`` in place and ``fsync``
    it (the header is the first ``HEADER_SIZE`` bytes; the frames are untouched).  A separate
    descriptor is used: a positioned write through an ``O_APPEND`` descriptor appends on some
    systems.  ``OSError`` propagates."""
    fd = os.open(path, os.O_WRONLY | _O_BINARY | _O_CLOEXEC)
    try:
        view = memoryview(encode_header(kind, version))
        offset = 0
        while view:
            n = os.pwrite(fd, view, offset)
            if n <= 0:
                raise OSError(errno.EIO, f"pwrite returned {n}")
            view, offset = view[n:], offset + n
        os.fsync(fd)
    finally:
        os.close(fd)


def encode_frame(payload: bytes) -> bytes:
    """Frame ``payload`` (non-empty) for appending to a log."""
    body = _FRAME.pack(FRAME_MAGIC, len(payload), zlib.crc32(payload), 0)[:_FRAME_BODY]
    return body + zlib.crc32(body).to_bytes(4, "little") + payload


def _frame_header(data, pos: int, size: int):
    """The payload length of a valid frame header at ``pos`` of ``data`` (``size`` bytes) and
    its payload CRC, as ``(length, crc)``, or ``None`` (truncated or invalid header)."""
    if pos + FRAME_OVERHEAD > size:
        return None
    magic, length, crc, header_crc = _FRAME.unpack_from(data, pos)
    if magic != FRAME_MAGIC or length == 0 or zlib.crc32(data[pos:pos + _FRAME_BODY]) != header_crc:
        return None
    return length, crc


def _frame_at(data, pos: int, size: int):
    """The payload of a valid frame at ``pos`` of ``data`` (``size`` bytes), or ``None``."""
    header = _frame_header(data, pos, size)
    if header is None:
        return None
    length, crc = header
    end = pos + FRAME_OVERHEAD + length
    if end > size:
        return None
    payload = data[pos + FRAME_OVERHEAD:end]
    if zlib.crc32(payload) != crc:
        return None
    return payload


def _first_valid_frame(data, start: int, size: int):
    """The offset of the first valid frame starting at or after ``start``, or ``None``.  Exact
    (the answer of trying :func:`_frame_at` at every offset) and linear in ``size - start``
    with no cap: a candidate costs its 10-byte header CRC, and one whose header is valid and
    whose extent fits at most ``_CRC_DIRECT`` bytes of CRC (a longer payload's CRC comes from
    prefix CRCs, :class:`~proto_db.storage.crc.PrefixCrc`; 8.3d re-review 13, N1)."""
    last = size - FRAME_OVERHEAD
    if start > last:
        return None
    prefix = PrefixCrc(data, start, _CRC_CHECKPOINT)
    for match in _CANDIDATE.finditer(data, start, last + len(FRAME_MAGIC)):
        pos = match.start()
        header = _frame_header(data, pos, size)
        if header is None:
            continue
        length, crc = header
        payload = pos + FRAME_OVERHEAD
        end = payload + length
        if end > size:
            continue
        if length <= _CRC_DIRECT:
            actual = zlib.crc32(data[payload:end])
        else:
            actual = prefix.payload_crc(payload, end)
        if actual == crc:
            return pos
    return None


def scan(data: bytes, kind: bytes, path: str) -> ScanResult:
    """Decode the log ``data`` of ``kind`` read from ``path`` (see the module docstring).

    Raises ``ProtoCorruptionError`` for mid-log corruption or a foreign header and
    ``ProtoNotSupportedError`` for another format version.
    """
    view = memoryview(data)
    size = len(data)
    expected = encode_header(kind)
    if size >= HEADER_SIZE:
        magic, version, found = _HEADER.unpack_from(data)
        if magic == LOG_MAGIC and found == kind and version in READABLE_LOG_VERSIONS:
            expected = encode_header(kind, version)          # a readable header of a later version
    if size < HEADER_SIZE or bytes(view[:HEADER_SIZE]) != expected:
        head = bytes(view[:HEADER_SIZE])
        keep = 0
        while keep < len(head) and head[keep] == expected[keep]:
            keep += 1
        if not any(view[keep:]):
            return ScanResult([], 0, size > 0)       # a new log, or its header torn
        magic, version, found = _HEADER.unpack(head) if size >= HEADER_SIZE else (None, None, None)
        if magic == LOG_MAGIC and version not in READABLE_LOG_VERSIONS:
            raise ProtoNotSupportedError(
                f"The log {path} has format version {version}; this version reads "
                f"{sorted(READABLE_LOG_VERSIONS)}")
        if magic == LOG_MAGIC and found != kind:
            raise ProtoCorruptionError(f"The log {path} is a {found!r} log, not a {kind!r} log")
        raise ProtoCorruptionError(
            f"The log {path} does not start with a valid {kind!r} log header but holds other data (no entry "
            f"offset applies: the operator procedure is to wipe the node and rejoin)")
    payloads = []
    pos = HEADER_SIZE
    while pos < size:
        payload = _frame_at(view, pos, size)
        if payload is None:
            header = _frame_header(view, pos, size)
            if header is None:
                later = _first_valid_frame(data, pos + 1, size)
            elif pos + FRAME_OVERHEAD + header[0] > size:
                later = None                        # the writer's frame, cut short
            else:
                later = _first_valid_frame(data, pos + FRAME_OVERHEAD + header[0], size)
            if later is not None:
                raise ProtoCorruptionError(
                    f"The log {path} is corrupt: the entry at offset {pos} is invalid but a valid entry "
                    f"follows at offset {later} (not a torn tail; nothing was truncated)")
            return ScanResult(payloads, pos, True)
        payloads.append(bytes(payload))
        pos += FRAME_OVERHEAD + len(payload)
    return ScanResult(payloads, pos, False)


def read_fd(fd: int) -> bytes:
    """The whole contents of the file open on ``fd`` (positioned reads)."""
    size = os.fstat(fd).st_size
    parts = []
    offset = 0
    while offset < size:
        chunk = os.pread(fd, size - offset, offset)
        if not chunk:
            break
        parts.append(chunk)
        offset += len(chunk)
    return b"".join(parts)


def read_log(path: str, kind: bytes) -> list:
    """The payloads of the valid frames of the log at ``path`` (``[]`` when it does not exist);
    a torn tail is ignored (not trimmed), mid-log corruption raises ``ProtoCorruptionError``.
    ``OSError`` propagates."""
    try:
        with open(path, "rb") as f:
            data = f.read()
    except FileNotFoundError:
        return []
    return scan(data, kind, path).payloads


def write_all(fd: int, data) -> None:
    """Write every byte of ``data`` to the descriptor ``fd`` (opened with ``O_APPEND``): a
    short write is continued, a write that makes no progress raises ``OSError``."""
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        if n <= 0:
            raise OSError(errno.EIO, f"write returned {n}")
        view = view[n:]


def fsync_dir(directory: str) -> None:
    """Make the entries of ``directory`` durable (no-op where directories cannot be synced)."""
    if os.name == "nt":  # pragma: no cover - directories cannot be fsynced on Windows
        return
    fd = os.open(directory, os.O_RDONLY | _O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def log_contents(kind: bytes, payloads, version: int = None) -> bytes:
    """The complete contents of a log of ``kind`` and format ``version`` (default
    :data:`LOG_WRITE_VERSION`) holding ``payloads`` (a compaction's file)."""
    return encode_header(kind, version) + b"".join(encode_frame(p) for p in payloads)


def open_log(path: str, kind: bytes, *, durability: str) -> tuple:
    """Open the log of ``kind`` at ``path`` for appends; return ``(fd, payloads)``.

    The file (and its directory) is created when missing; a new log gets its header.  A torn
    tail is truncated to the last valid frame and the file ``fsync``-ed before the descriptor
    is returned (module docstring), whatever ``durability``; the header of a new log and the
    directory entries of a new file are synced under ``"fsync"`` durability.  Raises
    ``ProtoCorruptionError`` (mid-log corruption, foreign header), ``ProtoNotSupportedError``
    (another format version), ``ProtoLockingError`` (the file has more than one hard link,
    checked before anything is read or repaired) or ``OSError``; the descriptor is closed on
    every failure.
    """
    directory = os.path.dirname(path)
    created_dir = not os.path.isdir(directory)
    os.makedirs(directory, exist_ok=True)
    existed = os.path.exists(path)
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND | _O_BINARY | _O_CLOEXEC, 0o644)
    try:
        links = os.fstat(fd).st_nlink
        if links > 1:
            # A second name for the file would name a second lock file, so the owner lock could
            # not exclude an instance opened through it (8.3d re-review 12, M3); a compaction
            # would also split the names into two diverging logs.  Refused before any repair.
            raise ProtoLockingError(
                f"The log {path} has {links} hard links; a log must have exactly one name (remove the "
                f"other links) because opening repairs the file and its lock is named after the path")
        result = scan(read_fd(fd), kind, path)
        if result.torn:
            size = os.fstat(fd).st_size
            logger.warning("The log %s ends in a torn tail of %d bytes (an interrupted append); truncated "
                           "to its last valid entry at offset %d", path, size - result.valid_end,
                           result.valid_end)
            os.ftruncate(fd, result.valid_end)
            os.fsync(fd)
        if result.valid_end == 0:
            write_all(fd, encode_header(kind))
            if durability == "fsync" or result.torn:
                os.fsync(fd)
        if durability == "fsync" and not existed:
            fsync_dir(directory)
            if created_dir:
                fsync_dir(os.path.dirname(directory))
    except BaseException as e:
        try:
            os.close(fd)
        except OSError as close_error:
            attach_secondary_errors(e, [close_error])
        raise
    return fd, result.payloads


def prepare_replacement(path: str, data: bytes, flags: int) -> int:
    """Replace the file ``path`` by one holding ``data`` and return a descriptor open on the
    new file (``flags`` plus ``O_APPEND``), ready for appends.

    ``data`` is written to ``path + ".tmp"`` through the descriptor returned, ``fsync``-ed,
    and only then renamed over ``path``; the descriptor follows the file through the rename.
    On any failure the descriptor is closed and the error raised: ``path`` is either intact
    or replaced by the complete new contents, and the caller's descriptor on the old file is
    untouched.  The caller swaps its descriptor attribute to the one returned before it closes
    the old one (8.3d re-review 9, B1), then makes the directory entry durable."""
    tmp = path + ".tmp"
    fd = os.open(tmp, flags | os.O_CREAT | os.O_TRUNC | os.O_APPEND, 0o644)
    try:
        write_all(fd, data)
        os.fsync(fd)
        os.replace(tmp, path)
    except BaseException as e:
        try:
            os.close(fd)
        except OSError as close_error:
            attach_secondary_errors(e, [close_error])
        raise
    return fd
