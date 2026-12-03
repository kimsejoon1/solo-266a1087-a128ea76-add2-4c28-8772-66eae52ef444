"""Self-tests: cross-fork replay, bad-replica fallback, missing segments,
base-backup selection, and the HTTP API."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from app.catalog import load_catalog
from app.pgwal import format_lsn, parse_lsn, segment_name
from app.verifier import (
    NO_BASE_BACKUP,
    NO_VALID_COPY,
    SEGMENT_NOT_FOUND,
    ancestor_path,
    select_base_backup,
    verify,
    _ranges,
)

SEG = 0x100000  # 1 MiB test segments
FORK12 = 0x500A00
FORK23 = 0xA00800


def _content(name: str, length: int) -> bytes:
    out = bytearray()
    i = 0
    while len(out) < length:
        out += hashlib.sha256(f"test:{name}:{i}".encode()).digest()
        i += 1
    return bytes(out[:length])


def _write_seg(archive: Path, timeline: int, start: int, end: int, corrupt: bool = False) -> dict:
    name = segment_name(timeline, start, SEG)
    data = _content(name, end - start)
    sha = hashlib.sha256(data).hexdigest()
    if corrupt:
        data = bytes([data[0] ^ 0xFF]) + data[1:]
    (archive / name).write_bytes(data)
    return {"name": name, "timeline": timeline, "lsn_start": format_lsn(start),
            "lsn_end": format_lsn(end), "sha256": sha, "size": end - start}


def build_dataset(tmp_path: Path, *, corrupt_a: set[int] | None = None,
                  corrupt_b: set[int] | None = None, drop: set[int] | None = None,
                  extra_backups: list[dict] | None = None) -> Path:
    """Standard 3-timeline dataset.

    corrupt_a/corrupt_b: TLI2 segment-start LSNs corrupted on disk in that archive.
    drop: TLI3 segment-start LSNs omitted from BOTH archives.
    """
    corrupt_a = corrupt_a or set()
    corrupt_b = corrupt_b or set()
    drop = drop or set()
    root = tmp_path / "data"
    root.mkdir()
    (root / "cluster.json").write_text(json.dumps({"wal_segment_size": SEG}))
    (root / "timelines.json").write_text(json.dumps({"timelines": [
        {"timeline": 1, "parent": None, "fork_lsn": None, "reason": "root"},
        {"timeline": 2, "parent": 1, "fork_lsn": format_lsn(FORK12), "reason": "promotion"},
        {"timeline": 3, "parent": 2, "fork_lsn": format_lsn(FORK23), "reason": "switchover"},
    ]}))
    backups = [
        {"id": "bb-t1", "timeline": 1, "replay_start_lsn": "0/200028", "verified": True},
        {"id": "bb-t2", "timeline": 2, "replay_start_lsn": "0/700100", "verified": True},
        {"id": "bb-t3-unverified", "timeline": 3, "replay_start_lsn": "0/B00080",
         "verified": False},
    ] + (extra_backups or [])
    (root / "basebackups.json").write_text(json.dumps({"base_backups": backups}))

    tli1 = [(1, s, s + SEG) for s in range(0x100000, 0x500000, SEG)] + [(1, 0x500000, FORK12)]
    tli2 = [(2, s, s + SEG) for s in range(0x500000, 0xA00000, SEG)] + [(2, 0xA00000, FORK23)]
    tli3 = [(3, s, s + SEG) for s in (0xA00000, 0xB00000, 0xC00000) if s not in drop]

    for aid, corrupt in (("archive_a", corrupt_a), ("archive_b", corrupt_b)):
        adir = root / aid
        adir.mkdir()
        files = []
        # archive_a: all of TLI1, TLI2 seg5-8, all TLI3; archive_b: TLI1 seg3-4,
        # TLI2 seg7..end, all TLI3  (overlapping, mixable coverage)
        segs = [s for s in tli1] + [s for s in tli2 if s[1] < 0x900000] + tli3 \
            if aid == "archive_a" else \
            [s for s in tli1 if 0x300000 <= s[1] < 0x500000] + \
            [s for s in tli2 if s[1] >= 0x700000] + tli3
        for t, a, b in segs:
            files.append(_write_seg(adir, t, a, b, corrupt=(t == 2 and a in corrupt)))
        (adir / "manifest.json").write_text(json.dumps({"archive_id": aid, "files": files}))
    return root


# --------------------------------------------------------------------------
# LSN primitives
# --------------------------------------------------------------------------

def test_lsn_roundtrip():
    assert parse_lsn("0/500A00") == 0x500A00
    assert parse_lsn("1/0") == 0x100000000
    assert format_lsn(0x500A00) == "0/500A00"
    with pytest.raises(Exception):
        parse_lsn("not-an-lsn")


def test_segment_name_matches_postgres_layout():
    # 16 MiB segments: 256 segments per 4GB xlog id
    assert segment_name(3, 0x1000000, 0x1000000) == "000000030000000000000001"
    assert segment_name(2, 256 * 0x1000000, 0x1000000) == "000000020000000100000000"
    # 1 MiB segments: 4096 per xlog id
    assert segment_name(1, 0x700000, SEG) == "000000010000000000000007"


# --------------------------------------------------------------------------
# Fork history
# --------------------------------------------------------------------------

def test_ancestor_path(tmp_path):
    cat = load_catalog(build_dataset(tmp_path))
    path = ancestor_path(cat, 3)
    assert [r.timeline for r in path] == [1, 2, 3]
    ranges = _ranges(path, 0xB80000)
    assert ranges[0][1:] == (0, FORK12)
    assert ranges[1][1:] == (FORK12, FORK23)
    assert ranges[2][1:] == (FORK23, 0xB80000)


def test_backup_selection_prefers_newest_verified_on_path(tmp_path):
    cat = load_catalog(build_dataset(tmp_path))
    path = ancestor_path(cat, 3)
    bb = select_base_backup(cat, _ranges(path, 0xB80000))
    assert bb and bb.backup_id == "bb-t2"  # newest verified; unverified TLI3 ignored


def test_backup_selection_rejects_diverged_branch(tmp_path):
    # A verified backup on TLI2 *after* the fork to TLI3 is on a diverged
    # branch and must not serve a TLI3 target.
    extra = [{"id": "bb-diverged", "timeline": 2, "replay_start_lsn": "0/B50000",
              "verified": True}]
    cat = load_catalog(build_dataset(tmp_path, extra_backups=extra))
    path = ancestor_path(cat, 3)
    bb = select_base_backup(cat, _ranges(path, 0xB80000))
    assert bb and bb.backup_id == "bb-t2"


# --------------------------------------------------------------------------
# Coverage walks
# --------------------------------------------------------------------------

def test_cross_fork_reachable_mixed_archives(tmp_path):
    cat = load_catalog(build_dataset(tmp_path))
    res = verify(cat, 3, 0xB80000)
    assert res.reachable
    assert res.base_backup and res.base_backup.backup_id == "bb-t2"
    # replay order: TLI2 seg7..seg9, TLI2 partial segA, TLI3 segA, TLI3 segB
    names = [s.name for s in res.segments]
    assert names == [
        "000000020000000000000007", "000000020000000000000008",
        "000000020000000000000009", "00000002000000000000000A",
        "00000003000000000000000A", "00000003000000000000000B",
    ]
    # both archives were actually used (mixed sources)
    assert set(res.bytes_read) == {"archive_a", "archive_b"}
    assert res.total_bytes_read == sum(s.size for s in res.segments)
    assert res.verified_lsn == 0xC00000  # whole last segment verified
    assert res.break_point is None


def test_cross_fork_from_older_backup(tmp_path):
    # Target below bb-t2's replay start forces the walk to start on TLI1 and
    # cross the TLI1->TLI2 fork at the mid-segment switchpoint.
    cat = load_catalog(build_dataset(tmp_path))
    res = verify(cat, 2, 0x650000)
    assert res.reachable
    assert res.base_backup and res.base_backup.backup_id == "bb-t1"
    tls = [(s.timeline, s.name) for s in res.segments]
    assert tls[0][0] == 1 and tls[-1][0] == 2
    # partial TLI1 segment ends exactly at the fork LSN, then TLI2 takes over
    assert any(s.lsn_end == FORK12 for s in res.segments if s.timeline == 1)


def test_bad_replica_falls_back_to_other_archive(tmp_path):
    cat = load_catalog(build_dataset(tmp_path, corrupt_a={0x700000}))
    res = verify(cat, 3, 0xB80000)
    assert res.reachable
    seg7 = next(s for s in res.segments if s.name.endswith("0000007"))
    assert seg7.archive_id == "archive_b"  # corrupt copy in archive_a rejected
    assert any(s.reason == "sha256_mismatch" and s.archive_id == "archive_a"
               for s in res.skipped_copies)
    # bytes of the corrupt copy still count as actually read
    assert res.bytes_read["archive_a"] >= SEG


def test_all_copies_corrupt_breaks_with_no_valid_copy(tmp_path):
    cat = load_catalog(build_dataset(tmp_path, corrupt_a={0x700000}, corrupt_b={0x700000}))
    res = verify(cat, 3, 0xB80000)
    assert not res.reachable
    assert res.break_point and res.break_point.reason == NO_VALID_COPY
    assert res.break_point.timeline == 2 and res.break_point.lsn == 0x700100
    assert res.verified_lsn == 0x700100  # nothing beyond the backup start verified


def test_missing_segment_break_point(tmp_path):
    cat = load_catalog(build_dataset(tmp_path, drop={0xC00000}))
    res = verify(cat, 3, 0xC80000)
    assert not res.reachable
    assert res.break_point and res.break_point.reason == SEGMENT_NOT_FOUND
    assert (res.break_point.timeline, res.break_point.lsn) == (3, 0xC00000)
    assert res.verified_lsn == 0xC00000  # verified up to the gap


def test_no_usable_base_backup(tmp_path):
    cat = load_catalog(build_dataset(tmp_path))
    res = verify(cat, 1, 0x150000)  # before bb-t1's replay start 0/200028
    assert not res.reachable
    assert res.break_point and res.break_point.reason == NO_BASE_BACKUP
    assert res.verified_lsn is None and res.segments == []


def test_target_at_replay_start_needs_no_wal(tmp_path):
    cat = load_catalog(build_dataset(tmp_path))
    res = verify(cat, 2, 0x700100)
    assert res.reachable and res.segments == [] and res.total_bytes_read == 0


def test_unknown_timeline_raises(tmp_path):
    from app.verifier import UnknownTimeline
    cat = load_catalog(build_dataset(tmp_path))
    with pytest.raises(UnknownTimeline):
        verify(cat, 9, 0x100000)
