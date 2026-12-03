"""PostgreSQL WAL/LSN primitives.

LSNs are handled as integers internally and rendered in the usual
``XXXXXXXX/XXXXXXXX`` hexadecimal text form at the API boundary.
"""

from __future__ import annotations

import re

LSN_RE = re.compile(r"^[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}$")

#: PostgreSQL allows WAL segment sizes that are powers of two in 1MB..1GB.
XLOG_ID_BITS = 32


class LSNError(ValueError):
    """Raised when an LSN string cannot be parsed."""


def parse_lsn(text: str) -> int:
    """Parse ``'X/Y'`` hexadecimal LSN text into a 64-bit integer."""
    if not isinstance(text, str) or not LSN_RE.match(text.strip()):
        raise LSNError(f"invalid LSN format: {text!r} (expected e.g. '0/500A00')")
    high, low = text.strip().split("/")
    return (int(high, 16) << XLOG_ID_BITS) | int(low, 16)


def format_lsn(value: int) -> str:
    """Render an integer LSN in PostgreSQL text form."""
    if value < 0:
        raise LSNError(f"negative LSN: {value}")
    return f"{value >> XLOG_ID_BITS:X}/{value & 0xFFFFFFFF:X}"


def is_valid_seg_size(size: int) -> bool:
    """WAL segment size must be a power of two between 1MB and 1GB (initdb rules)."""
    return 0x100000 <= size <= 0x40000000 and (size & (size - 1)) == 0


def segment_name(timeline: int, lsn: int, seg_size: int) -> str:
    """Return the WAL segment file name covering ``lsn`` on ``timeline``.

    Mirrors PostgreSQL's XLogFileName(): 8 hex digits of timeline, then the
    upper and lower parts of the segment number within a 4GB "xlog id" space.
    """
    if timeline <= 0:
        raise ValueError(f"timeline must be positive, got {timeline}")
    if not is_valid_seg_size(seg_size):
        raise ValueError(f"invalid WAL segment size: {seg_size}")
    segs_per_xlogid = 0x100000000 // seg_size
    segno = lsn // seg_size
    return f"{timeline:08X}{segno // segs_per_xlogid:08X}{segno % segs_per_xlogid:08X}"
