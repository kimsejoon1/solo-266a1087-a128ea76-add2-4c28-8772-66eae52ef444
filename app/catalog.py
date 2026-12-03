"""Catalog loading: verified base backups, timeline fork history, WAL archive manifests.

On-disk layout under DATA_DIR (default ./data)::

    cluster.json                 # {"wal_segment_size": 16777216, ...}
    basebackups.json             # {"base_backups": [...]}
    timelines.json               # {"timelines": [...]}
    archive_a/manifest.json      # {"archive_id": "archive_a", "files": [...]}
    archive_a/<wal segment files>
    archive_b/manifest.json
    archive_b/<wal segment files>

Every ``archive_*`` directory that contains a manifest.json is loaded, so the
verifier can mix copies from both local archives.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

from .pgwal import format_lsn, is_valid_seg_size, parse_lsn, segment_name

DEFAULT_SEG_SIZE = 0x1000000  # 16 MiB, PostgreSQL initdb default
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class CatalogError(Exception):
    """Raised when the on-disk catalog is missing or malformed."""


@dataclass(frozen=True)
class BaseBackup:
    """A base backup record. Only ``verified`` ones are trusted replay bases."""

    backup_id: str
    timeline: int
    replay_start: int  # redo LSN: replay must start here
    verified: bool
    taken_at: str = ""
    note: str = ""

    @property
    def replay_start_lsn(self) -> str:
        return format_lsn(self.replay_start)


@dataclass(frozen=True)
class TimelineRec:
    """One timeline fork record.

    ``parent``/``fork_lsn`` are None for the root timeline. A non-root
    timeline begins at ``fork_lsn`` on its parent (the WAL switchpoint).
    """

    timeline: int
    parent: int | None
    fork_lsn: int | None
    reason: str = ""


@dataclass(frozen=True)
class WalFileRec:
    """One manifest entry: a WAL file expected in one archive directory."""

    archive_id: str
    name: str
    timeline: int
    lsn_start: int
    lsn_end: int  # exclusive
    sha256: str
    size: int
    path: Path

    @property
    def lsn_start_text(self) -> str:
        return format_lsn(self.lsn_start)

    @property
    def lsn_end_text(self) -> str:
        return format_lsn(self.lsn_end)


@dataclass
class Catalog:
    """Everything the verifier needs, loaded from disk."""

    data_dir: Path
    seg_size: int
    base_backups: list[BaseBackup]
    timelines: dict[int, TimelineRec]
    archives: dict[str, list[WalFileRec]]  # archive_id -> entries
    warnings: list[str] = field(default_factory=list)

    def entries_by_timeline(self) -> dict[int, list[WalFileRec]]:
        by_tli: dict[int, list[WalFileRec]] = {}
        for entries in self.archives.values():
            for e in entries:
                by_tli.setdefault(e.timeline, []).append(e)
        return by_tli


def _load_json(path: Path) -> dict:
    if not path.is_file():
        raise CatalogError(f"required file missing: {path}")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CatalogError(f"cannot read {path}: {exc}") from exc


def _load_cluster(data_dir: Path) -> int:
    cfg = _load_json(data_dir / "cluster.json")
    size = cfg.get("wal_segment_size", DEFAULT_SEG_SIZE)
    if not isinstance(size, int) or not is_valid_seg_size(size):
        raise CatalogError(
            f"cluster.json: wal_segment_size {size!r} is not a power of two in 1MB..1GB"
        )
    return size


def _load_base_backups(data_dir: Path) -> list[BaseBackup]:
    raw = _load_json(data_dir / "basebackups.json").get("base_backups", [])
    backups: list[BaseBackup] = []
    for i, item in enumerate(raw):
        try:
            backups.append(
                BaseBackup(
                    backup_id=str(item["id"]),
                    timeline=int(item["timeline"]),
                    replay_start=parse_lsn(str(item["replay_start_lsn"])),
                    verified=bool(item.get("verified", False)),
                    taken_at=str(item.get("taken_at", "")),
                    note=str(item.get("note", "")),
                )
            )
        except (KeyError, ValueError) as exc:
            raise CatalogError(f"basebackups.json entry #{i}: {exc}") from exc
    return backups


def _load_timelines(data_dir: Path) -> dict[int, TimelineRec]:
    raw = _load_json(data_dir / "timelines.json").get("timelines", [])
    timelines: dict[int, TimelineRec] = {}
    for i, item in enumerate(raw):
        try:
            tli = int(item["timeline"])
            parent = item.get("parent")
            fork = item.get("fork_lsn")
            rec = TimelineRec(
                timeline=tli,
                parent=int(parent) if parent is not None else None,
                fork_lsn=parse_lsn(str(fork)) if fork is not None else None,
                reason=str(item.get("reason", "")),
            )
        except (KeyError, ValueError) as exc:
            raise CatalogError(f"timelines.json entry #{i}: {exc}") from exc
        if (rec.parent is None) != (rec.fork_lsn is None):
            raise CatalogError(
                f"timelines.json entry #{i}: parent and fork_lsn must both be set or both absent"
            )
        if rec.parent is not None and rec.parent == rec.timeline:
            raise CatalogError(f"timelines.json entry #{i}: timeline cannot be its own parent")
        timelines[tli] = rec
    if not timelines:
        raise CatalogError("timelines.json: no timeline records")
    return timelines


def _load_archive(manifest_path: Path, seg_size: int, warnings: list[str]) -> list[WalFileRec]:
    archive_dir = manifest_path.parent
    raw = _load_json(manifest_path)
    archive_id = str(raw.get("archive_id") or archive_dir.name)
    entries: list[WalFileRec] = []
    for i, item in enumerate(raw.get("files", [])):
        where = f"{manifest_path} entry #{i}"
        try:
            name = str(item["name"])
            timeline = int(item["timeline"])
            lsn_start = parse_lsn(str(item["lsn_start"]))
            lsn_end = parse_lsn(str(item["lsn_end"]))
            sha256 = str(item["sha256"]).lower()
            size = int(item.get("size", lsn_end - lsn_start))
        except (KeyError, ValueError) as exc:
            raise CatalogError(f"{where}: {exc}") from exc
        if lsn_end <= lsn_start:
            raise CatalogError(f"{where}: lsn_end must be greater than lsn_start")
        if not SHA256_RE.match(sha256):
            raise CatalogError(f"{where}: sha256 must be 64 lowercase hex chars")
        expected = segment_name(timeline, lsn_start, seg_size)
        if name != expected:
            # The manifest claims a file name that does not match the segment
            # covering its start LSN: never trust it for replay.
            warnings.append(
                f"{where}: name {name} does not match segment {expected} "
                f"for timeline {timeline} @ {format_lsn(lsn_start)}; entry ignored"
            )
            continue
        entries.append(
            WalFileRec(
                archive_id=archive_id,
                name=name,
                timeline=timeline,
                lsn_start=lsn_start,
                lsn_end=lsn_end,
                sha256=sha256,
                size=size,
                path=archive_dir / name,
            )
        )
    return entries


def load_catalog(data_dir: str | Path) -> Catalog:
    """Load the full catalog from ``data_dir`` (two or more ``archive_*`` dirs)."""
    root = Path(data_dir)
    if not root.is_dir():
        raise CatalogError(f"data directory not found: {root}")
    seg_size = _load_cluster(root)
    backups = _load_base_backups(root)
    timelines = _load_timelines(root)

    warnings: list[str] = []
    archives: dict[str, list[WalFileRec]] = {}
    for manifest in sorted(root.glob("archive_*/manifest.json")):
        entries = _load_archive(manifest, seg_size, warnings)
        archive_id = entries[0].archive_id if entries else manifest.parent.name
        archives[archive_id] = entries
    if len(archives) < 2:
        raise CatalogError(
            f"expected at least two archive_* directories with manifest.json under {root}, "
            f"found {len(archives)}"
        )
    return Catalog(
        data_dir=root,
        seg_size=seg_size,
        base_backups=backups,
        timelines=timelines,
        archives=archives,
        warnings=warnings,
    )
