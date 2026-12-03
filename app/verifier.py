"""Coverage verification along a target timeline's fork history.

Given a target (timeline, LSN), pick the newest *verified* base backup whose
replay start lies on the target's ancestor path, then walk WAL segment files
from the two local archives, checking each file's actual SHA-256 against its
manifest entry, until the target LSN is covered or the walk breaks.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from pathlib import Path

from .catalog import BaseBackup, Catalog, TimelineRec, WalFileRec
from .pgwal import format_lsn

# Reason codes for break points (also used by the API layer).
NO_BASE_BACKUP = "no_base_backup"
HISTORY_INCOMPLETE = "timeline_history_incomplete"
SEGMENT_NOT_FOUND = "segment_not_found"
NO_VALID_COPY = "no_valid_copy"

_HASH_CHUNK = 1024 * 1024
_MAX_SEGMENTS = 1_000_000  # safety bound against manifest loops


class UnknownTimeline(Exception):
    """Target timeline is not present in the fork history records."""


@dataclass(frozen=True)
class SegmentUse:
    """One archive file consumed by the walk, in replay order."""

    name: str
    timeline: int
    lsn_start: int
    lsn_end: int
    archive_id: str
    sha256: str
    size: int


@dataclass(frozen=True)
class SkippedCopy:
    """A candidate copy that was read/rejected during verification."""

    name: str
    archive_id: str
    reason: str  # "file_missing" | "sha256_mismatch"
    detail: str


@dataclass(frozen=True)
class BreakPoint:
    """Where and why the walk stopped short of the target."""

    timeline: int
    lsn: int
    reason: str
    detail: str


@dataclass
class VerifyResult:
    reachable: bool
    target_timeline: int
    target_lsn: int
    base_backup: BaseBackup | None
    verified_timeline: int | None  # furthest verified replay position
    verified_lsn: int | None
    segments: list[SegmentUse] = field(default_factory=list)
    bytes_read: dict[str, int] = field(default_factory=dict)
    skipped_copies: list[SkippedCopy] = field(default_factory=list)
    break_point: BreakPoint | None = None

    @property
    def total_bytes_read(self) -> int:
        return sum(self.bytes_read.values())


def ancestor_path(catalog: Catalog, target_timeline: int) -> list[TimelineRec]:
    """Return the fork chain from the root timeline down to ``target_timeline``.

    Raises UnknownTimeline if the target or any ancestor is missing from the
    records (broken history means we cannot prove the fork path).
    """
    if target_timeline not in catalog.timelines:
        raise UnknownTimeline(f"timeline {target_timeline} not found in fork history records")
    chain: list[TimelineRec] = []
    seen: set[int] = set()
    rec = catalog.timelines[target_timeline]
    while True:
        if rec.timeline in seen:
            raise UnknownTimeline(f"cycle detected in timeline history at {rec.timeline}")
        seen.add(rec.timeline)
        chain.append(rec)
        if rec.parent is None:
            break
        parent = catalog.timelines.get(rec.parent)
        if parent is None:
            raise UnknownTimeline(
                f"timeline {rec.timeline} forks from missing parent timeline {rec.parent}"
            )
        rec = parent
    chain.reverse()
    return chain


def _ranges(path: list[TimelineRec], target_lsn: int) -> list[tuple[TimelineRec, int, int]]:
    """(record, range_start, range_end) per timeline on the path.

    The range end is the fork LSN toward the child, or the target LSN for the
    final (target) timeline.
    """
    out: list[tuple[TimelineRec, int, int]] = []
    for i, rec in enumerate(path):
        lo = rec.fork_lsn if rec.fork_lsn is not None else 0
        hi = path[i + 1].fork_lsn if i + 1 < len(path) else target_lsn
        out.append((rec, lo, hi))  # type: ignore[arg-type]
    return out


def select_base_backup(
    catalog: Catalog, ranges: list[tuple[TimelineRec, int, int]]
) -> BaseBackup | None:
    """Pick the verified base backup with the newest replay start that still
    lies on the target's ancestor path (replay_start inside its timeline's
    range). Returns None if no verified backup qualifies."""
    best: tuple[int, int, BaseBackup] | None = None  # (replay_start, path depth, backup)
    for idx, (rec, lo, hi) in enumerate(ranges):
        for bb in catalog.base_backups:
            if not bb.verified or bb.timeline != rec.timeline:
                continue
            if not (lo <= bb.replay_start <= hi):
                continue
            key = (bb.replay_start, idx)
            if best is None or key > (best[0], best[1]):
                best = (bb.replay_start, idx, bb)
    return best[2] if best else None


def _hash_file(path: Path) -> tuple[str, int]:
    """Return (hex sha256, bytes read) for ``path``."""
    h = hashlib.sha256()
    total = 0
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(_HASH_CHUNK)
            if not chunk:
                break
            h.update(chunk)
            total += len(chunk)
    return h.hexdigest(), total


def _find_verified_copy(
    candidates: list[WalFileRec], pos: int, result: VerifyResult
) -> WalFileRec | None:
    """Try candidate manifest entries (possibly from both archives) for a file
    covering ``pos``; return the first entry whose on-disk bytes hash to the
    digest stated in its own archive's manifest. All attempts (bytes read,
    rejected copies) are recorded on ``result``."""
    # Group by file name; a group = the same segment offered by one or both archives.
    groups: dict[str, list[WalFileRec]] = {}
    for e in candidates:
        groups.setdefault(e.name, []).append(e)
    # Prefer the copy set that reaches furthest; deterministic archive order.
    ordered = sorted(groups.values(), key=lambda g: (-max(e.lsn_end for e in g), g[0].name))
    for group in ordered:
        for entry in sorted(group, key=lambda e: e.archive_id):
            if entry.lsn_end <= pos:
                continue  # cannot advance the walk
            if not entry.path.is_file():
                result.skipped_copies.append(
                    SkippedCopy(entry.name, entry.archive_id, "file_missing",
                                f"listed in manifest but not found at {entry.path}")
                )
                continue
            digest, nread = _hash_file(entry.path)
            result.bytes_read[entry.archive_id] = result.bytes_read.get(entry.archive_id, 0) + nread
            if digest == entry.sha256:
                return entry
            result.skipped_copies.append(
                SkippedCopy(entry.name, entry.archive_id, "sha256_mismatch",
                            f"manifest {entry.sha256[:16]}… actual {digest[:16]}…")
            )
    return None


def verify(catalog: Catalog, target_timeline: int, target_lsn: int) -> VerifyResult:
    """Verify continuous WAL coverage from the best verified base backup to
    (target_timeline, target_lsn) along the target's fork history."""
    path = ancestor_path(catalog, target_timeline)
    ranges = _ranges(path, target_lsn)
    backup = select_base_backup(catalog, ranges)

    result = VerifyResult(
        reachable=False,
        target_timeline=target_timeline,
        target_lsn=target_lsn,
        base_backup=backup,
        verified_timeline=None,
        verified_lsn=None,
    )
    if backup is None:
        result.break_point = BreakPoint(
            timeline=target_timeline,
            lsn=target_lsn,
            reason=NO_BASE_BACKUP,
            detail="no verified base backup has its replay start on the target's "
                   "ancestor timeline path at or before the target LSN",
        )
        return result

    by_timeline = catalog.entries_by_timeline()

    # Locate the range holding the backup's replay start.
    start_idx = next(
        i for i, (rec, lo, hi) in enumerate(ranges)
        if rec.timeline == backup.timeline and lo <= backup.replay_start <= hi
    )
    pos = backup.replay_start
    result.verified_timeline, result.verified_lsn = backup.timeline, pos

    for idx in range(start_idx, len(ranges)):
        rec, lo, hi = ranges[idx]
        is_final_range = idx == len(ranges) - 1
        while pos < hi:
            if len(result.segments) >= _MAX_SEGMENTS:
                raise RuntimeError("segment walk exceeded safety bound")
            candidates = [
                e for e in by_timeline.get(rec.timeline, [])
                if e.lsn_start <= pos < e.lsn_end
            ]
            if not candidates:
                result.break_point = BreakPoint(
                    timeline=rec.timeline,
                    lsn=pos,
                    reason=SEGMENT_NOT_FOUND,
                    detail=f"no manifest entry in either archive covers timeline "
                           f"{rec.timeline} at {format_lsn(pos)}",
                )
                return result
            entry = _find_verified_copy(candidates, pos, result)
            if entry is None:
                result.break_point = BreakPoint(
                    timeline=rec.timeline,
                    lsn=pos,
                    reason=NO_VALID_COPY,
                    detail="manifest entries exist but every physical copy is "
                           "missing or fails SHA-256 verification",
                )
                return result
            result.segments.append(
                SegmentUse(entry.name, entry.timeline, entry.lsn_start, entry.lsn_end,
                           entry.archive_id, entry.sha256, entry.size)
            )
            # On ancestor timelines never carry the position past the fork
            # LSN: bytes beyond it belong to a diverged branch of that timeline.
            pos = entry.lsn_end if is_final_range else min(entry.lsn_end, hi)
            result.verified_timeline, result.verified_lsn = rec.timeline, pos

    result.reachable = pos >= target_lsn
    if not result.reachable:
        result.break_point = BreakPoint(
            timeline=path[-1].timeline,
            lsn=pos,
            reason=SEGMENT_NOT_FOUND,
            detail="walk ended before reaching the target LSN",
        )
    return result
