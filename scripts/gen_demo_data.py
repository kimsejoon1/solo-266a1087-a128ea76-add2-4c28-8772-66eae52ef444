#!/usr/bin/env python3
"""Generate the demo dataset for the WAL recovery coverage verifier.

Scenario (1 MiB WAL segments to keep the demo small; the verifier handles any
legal segment size):

    timeline 1 (root)
      ├─ timeline 2  forked at 0/500A00  (mid-segment promotion)
      │     └─ timeline 3  forked at 0/A00800 (mid-segment promotion)
      └─ timeline 4  forked at 0/600000 (split-brain side branch, no WAL
                     archived) — used by the commit-reconciliation demo to
                     show side-branch orders handed to the business side

  * verified base backups on timelines 1 and 2, one UNverified backup on 3
  * two local archives (archive_a, archive_b) with overlapping coverage
  * archive_a holds a CORRUPT copy of timeline 2's segment 7 (archive_b's
    copy is good) to demonstrate bad-replica fallback
  * timeline 3's segment C is missing from BOTH archives, so targets at or
    beyond 0/C00000 cannot be reached (missing-segment break point)

Usage: gen_demo_data.py [output_dir]   (default: ./data)
"""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

SEG_SIZE = 0x100000  # 1 MiB
SEED = "wal-verifier-demo-v1"

# (timeline, seg_start_lsn, seg_end_lsn) — end is exclusive; partial segments
# at fork points model PostgreSQL's copied partial WAL files.
TLI1_SEGS = [(1, s, s + SEG_SIZE) for s in range(0x100000, 0x500000, SEG_SIZE)]
TLI1_SEGS.append((1, 0x500000, 0x500A00))  # partial up to the fork into TLI2

TLI2_SEGS = [(2, s, s + SEG_SIZE) for s in range(0x500000, 0xA00000, SEG_SIZE)]
TLI2_SEGS.append((2, 0xA00000, 0xA00800))  # partial up to the fork into TLI3

TLI3_SEGS = [(3, 0xA00000, 0xB00000), (3, 0xB00000, 0xC00000)]
# NOTE: timeline 3 segment [0/C00000, 0/D00000) exists on the production
# system but is intentionally absent from both archives.

FORK_1_2 = 0x500A00
FORK_2_3 = 0xA00800
FORK_1_4 = 0x600000  # split-brain side branch; no WAL for TLI4 is archived

# Which archive holds which segment; seg 7 of TLI2 is corrupt in archive_a.
ARCHIVE_A = (
    [(t, a, b) for (t, a, b) in TLI1_SEGS]
    + [(t, a, b) for (t, a, b) in TLI2_SEGS if a < 0x900000]   # seg5..seg8
    + [(t, a, b) for (t, a, b) in TLI3_SEGS]
)
ARCHIVE_B = (
    [(t, a, b) for (t, a, b) in TLI1_SEGS if 0x300000 <= a < 0x500000]  # seg3, seg4
    + [(t, a, b) for (t, a, b) in TLI2_SEGS if a >= 0x700000]           # seg7..segA-partial
    + [(t, a, b) for (t, a, b) in TLI3_SEGS]
)
CORRUPT_IN_A = {(2, 0x700000)}  # (timeline, seg_start) corrupted on disk in archive_a


def fmt(lsn: int) -> str:
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"


def seg_name(timeline: int, lsn: int) -> str:
    segno = lsn // SEG_SIZE
    per_id = 0x100000000 // SEG_SIZE
    return f"{timeline:08X}{segno // per_id:08X}{segno % per_id:08X}"


def content_for(name: str, length: int) -> bytes:
    """Deterministic pseudo-random WAL bytes (stable across regenerations)."""
    out = bytearray()
    counter = 0
    while len(out) < length:
        out += hashlib.sha256(f"{SEED}:{name}:{counter}".encode()).digest()
        counter += 1
    return bytes(out[:length])


def write_archive(root: Path, archive_id: str, segs: list[tuple[int, int, int]]) -> None:
    adir = root / archive_id
    adir.mkdir(parents=True, exist_ok=True)
    files = []
    for timeline, start, end in segs:
        name = seg_name(timeline, start)
        data = content_for(name, end - start)
        sha = hashlib.sha256(data).hexdigest()
        on_disk = data
        if (timeline, start) in CORRUPT_IN_A and archive_id == "archive_a":
            # Bit-rot on the archived copy: manifest keeps the true digest.
            on_disk = bytes([data[0] ^ 0xFF]) + data[1:]
        (adir / name).write_bytes(on_disk)
        files.append({
            "name": name,
            "timeline": timeline,
            "lsn_start": fmt(start),
            "lsn_end": fmt(end),
            "sha256": sha,
            "size": len(data),
        })
    manifest = {"archive_id": archive_id, "files": files}
    (adir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def main() -> None:
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "data")
    out.mkdir(parents=True, exist_ok=True)

    (out / "cluster.json").write_text(json.dumps({
        "cluster": "demo-pg",
        "wal_segment_size": SEG_SIZE,
        "note": "1 MiB segments keep the demo small; production is usually 16 MiB",
    }, indent=2) + "\n", encoding="utf-8")

    (out / "timelines.json").write_text(json.dumps({
        "timelines": [
            {"timeline": 1, "parent": None, "fork_lsn": None,
             "reason": "original primary"},
            {"timeline": 2, "parent": 1, "fork_lsn": fmt(FORK_1_2),
             "reason": "promoted after primary failure"},
            {"timeline": 3, "parent": 2, "fork_lsn": fmt(FORK_2_3),
             "reason": "promoted during datacenter switchover"},
            {"timeline": 4, "parent": 1, "fork_lsn": fmt(FORK_1_4),
             "reason": "split-brain side branch after primary failure"},
        ]
    }, indent=2) + "\n", encoding="utf-8")

    (out / "basebackups.json").write_text(json.dumps({
        "base_backups": [
            {"id": "bb-2026-11-30", "timeline": 1, "replay_start_lsn": "0/200028",
             "verified": True, "taken_at": "2026-11-30T02:00:00Z",
             "note": "weekly pg_basebackup, checksum verified"},
            {"id": "bb-2026-12-02", "timeline": 2, "replay_start_lsn": "0/700100",
             "verified": True, "taken_at": "2026-12-02T02:00:00Z",
             "note": "weekly pg_basebackup, checksum verified"},
            {"id": "bb-2026-12-03", "timeline": 3, "replay_start_lsn": "0/B00080",
             "verified": False, "taken_at": "2026-12-03T02:00:00Z",
             "note": "fresh backup, verification still pending - must be ignored"},
        ]
    }, indent=2) + "\n", encoding="utf-8")

    write_archive(out, "archive_a", ARCHIVE_A)
    write_archive(out, "archive_b", ARCHIVE_B)

    n_a = len(ARCHIVE_A)
    n_b = len(ARCHIVE_B)
    print(f"demo dataset written to {out}/ "
          f"(archive_a: {n_a} files, archive_b: {n_b} files, seg size {SEG_SIZE})")


if __name__ == "__main__":
    main()
