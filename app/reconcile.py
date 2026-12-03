"""Commit reconciliation across timeline forks.

After a primary failure the on-call engineer must find the orders that were
confirmed (committed) but are stranded on branches the chosen recovery target
will not replay. This module owns that bookkeeping:

* **Receipts** — registered commits, keyed by serial number, each recording the
  timeline and commit-end LSN it was reported on. Re-registering the same
  serial at the same position is idempotent; the same serial at a different
  position is a conflict and is refused.
* **Rounds** — one recovery round at a time, opened with a target timeline and
  an initial replay position. The fork history (timeline records) is snapshotted
  at open time, so later catalog reloads cannot rewrite the round's branches.
* **Progress** — the recovery program reports, per round, how far replay has
  advanced. Only forward movement along the target branch is accepted.

Conclusions are *derived*, never stored: given the active round and its current
progress, every receipt is either kept on the target branch (already recovered
once replay reaches its commit-end LSN, otherwise still pending replay) or
handed to the business side for manual re-investigation (side branches, or
ancestor-timeline commits ending after the fork point). When the target changes
and a new round opens, old receipts are simply re-judged under the new round.
"""

from __future__ import annotations

import threading
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .pgwal import format_lsn

# Conclusion codes (also used by the API layer and the demo).
RECOVERED = "recovered"
PENDING_REPLAY = "pending_replay"
BUSINESS_REVIEW = "business_review"

# Why a receipt is handed to the business side.
SIDE_BRANCH = "side_branch"
ANCESTOR_AFTER_FORK = "ancestor_after_fork"

# Per-item registration statuses.
ITEM_ACCEPTED = "accepted"
ITEM_DUPLICATE = "duplicate"
ITEM_CONFLICT = "conflict"
ITEM_INVALID = "invalid"


class ReconcileError(Exception):
    """Base class for reconciliation rule violations."""

    code = "reconcile_error"


class ConflictError(ReconcileError):
    """The same serial was already registered at a different position."""

    code = "serial_position_conflict"


class NoActiveRound(ReconcileError):
    """No recovery round has been opened yet."""

    code = "no_active_round"


class StaleProgress(ReconcileError):
    """A query/result set was computed against outdated progress."""

    code = "stale_progress"


class ProgressRejected(ReconcileError):
    """A progress report is not valid for the round."""

    code = "progress_rejected"


class SnapshotError(ReconcileError):
    """The fork history cannot support the requested target timeline."""

    code = "snapshot_error"


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


# --------------------------------------------------------------------------
# Persisted records
# --------------------------------------------------------------------------

@dataclass(frozen=True)
class CommitReceipt:
    """A registered confirmed order (commit)."""

    serial: str
    timeline: int
    commit_end_lsn: int
    registered_at: str

    @property
    def commit_end_lsn_text(self) -> str:
        return format_lsn(self.commit_end_lsn)


@dataclass(frozen=True)
class TimelineSnapshotRec:
    """One fork record captured when a round was opened."""

    timeline: int
    parent: int | None
    fork_lsn: int | None
    reason: str = ""


@dataclass
class Round:
    """A recovery round: target branch, initial replay position, fork snapshot."""

    round_id: int
    target_timeline: int
    initial_timeline: int
    initial_lsn: int
    opened_at: str
    timeline_snapshot: list[TimelineSnapshotRec]
    # Accepted progress reports, in order; position 0 is implicit (the initial
    # replay position given at open time, progress_version 0).
    progress: list[dict] = field(default_factory=list)

    @property
    def progress_version(self) -> int:
        return len(self.progress)

    def current_position(self) -> tuple[int, int]:
        if self.progress:
            last = self.progress[-1]
            return last["timeline"], last["lsn"]
        return self.initial_timeline, self.initial_lsn

    def initial_position_text(self) -> str:
        return f"{self.initial_timeline}:{format_lsn(self.initial_lsn)}"


@dataclass
class Conclusion:
    """Derived verdict for one receipt under the active round."""

    serial: str
    timeline: int
    commit_end_lsn: int
    conclusion: str
    reason: str | None
    detail: str
    round_id: int
    progress_version: int
    replay_timeline: int
    replay_lsn: int
    registered_at: str

    @property
    def commit_end_lsn_text(self) -> str:
        return format_lsn(self.commit_end_lsn)


# --------------------------------------------------------------------------
# Fork-path helpers over an immutable snapshot
# --------------------------------------------------------------------------

def ancestor_path_from_snapshot(
    snapshot: list[TimelineSnapshotRec], target_timeline: int
) -> list[TimelineSnapshotRec]:
    """Fork chain root -> target from the round's immutable snapshot."""
    by_tli = {r.timeline: r for r in snapshot}
    if target_timeline not in by_tli:
        raise SnapshotError(
            f"target timeline {target_timeline} is absent from the round's fork snapshot"
        )
    chain: list[TimelineSnapshotRec] = []
    seen: set[int] = set()
    rec = by_tli[target_timeline]
    while True:
        if rec.timeline in seen:
            raise SnapshotError(f"cycle detected in fork snapshot at timeline {rec.timeline}")
        seen.add(rec.timeline)
        chain.append(rec)
        if rec.parent is None:
            break
        parent = by_tli.get(rec.parent)
        if parent is None:
            raise SnapshotError(
                f"timeline {rec.timeline} forks from missing parent timeline {rec.parent}"
            )
        rec = parent
    chain.reverse()
    return chain


def _ranges_from_path(
    path: list[TimelineSnapshotRec],
) -> list[tuple[TimelineSnapshotRec, int, int]]:
    """(record, range_start, range_end) per timeline on the target path.

    The target timeline's range is open-ended (its end is unknown at open
    time), so its upper bound is None.
    """
    out: list[tuple[TimelineSnapshotRec, int, int]] = []
    for i, rec in enumerate(path):
        lo = rec.fork_lsn if rec.fork_lsn is not None else 0
        hi = path[i + 1].fork_lsn if i + 1 < len(path) else None
        out.append((rec, lo, hi))  # type: ignore[arg-type]
    return out


def _on_target_path(
    ranges: list[tuple[TimelineSnapshotRec, int, int]], timeline: int, lsn: int
) -> bool:
    for rec, lo, hi in ranges:
        if rec.timeline != timeline:
            continue
        return lsn >= lo and (hi is None or lsn < hi)
    return False


# --------------------------------------------------------------------------
# The store (in-memory state + durable JSON state file)
# --------------------------------------------------------------------------

class ReconcileStore:
    """Thread-safe holder of receipts, rounds and progress, persisted to JSON."""

    STATE_VERSION = 1

    def __init__(self, state_path: str | Path):
        self._lock = threading.RLock()
        self.state_path = Path(state_path)
        self.receipts: dict[str, CommitReceipt] = {}
        self.rounds: list[Round] = []
        self._load()

    # ----- persistence ----------------------------------------------------

    def _load(self) -> None:
        if not self.state_path.is_file():
            return
        import json

        try:
            doc = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ReconcileError(f"cannot read state file {self.state_path}: {exc}") from exc
        if doc.get("version") != self.STATE_VERSION:
            raise ReconcileError(
                f"state file {self.state_path} has unsupported version {doc.get('version')!r}"
            )
        self.receipts = {
            item["serial"]: CommitReceipt(
                serial=item["serial"],
                timeline=int(item["timeline"]),
                commit_end_lsn=int(item["commit_end_lsn"]),
                registered_at=item["registered_at"],
            )
            for item in doc.get("receipts", [])
        }
        self.rounds = []
        for r in doc.get("rounds", []):
            self.rounds.append(
                Round(
                    round_id=int(r["round_id"]),
                    target_timeline=int(r["target_timeline"]),
                    initial_timeline=int(r["initial_timeline"]),
                    initial_lsn=int(r["initial_lsn"]),
                    opened_at=r["opened_at"],
                    timeline_snapshot=[
                        TimelineSnapshotRec(
                            timeline=int(t["timeline"]),
                            parent=t["parent"] if t["parent"] is None else int(t["parent"]),
                            fork_lsn=t["fork_lsn"] if t["fork_lsn"] is None
                            else int(t["fork_lsn"]),
                            reason=t.get("reason", ""),
                        )
                        for t in r["timeline_snapshot"]
                    ],
                    progress=[dict(p) for p in r.get("progress", [])],
                )
            )

    def _persist_locked(self) -> None:
        import json

        doc = {
            "version": self.STATE_VERSION,
            "saved_at": _utc_now(),
            "receipts": [asdict(r) for r in self.receipts.values()],
            "rounds": [
                {
                    "round_id": r.round_id,
                    "target_timeline": r.target_timeline,
                    "initial_timeline": r.initial_timeline,
                    "initial_lsn": r.initial_lsn,
                    "opened_at": r.opened_at,
                    "timeline_snapshot": [asdict(t) for t in r.timeline_snapshot],
                    "progress": r.progress,
                }
                for r in self.rounds
            ],
        }
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        tmp.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
        tmp.replace(self.state_path)  # atomic on POSIX

    # ----- receipts -------------------------------------------------------

    def register(
        self, serial: str, timeline: int, commit_end_lsn: int
    ) -> tuple[CommitReceipt, str]:
        """Register one commit.

        Returns (receipt, status) where status is ``accepted`` or ``duplicate``.
        Raises ConflictError when the serial is known at a different position.
        """
        with self._lock:
            existing = self.receipts.get(serial)
            if existing is not None:
                if (existing.timeline, existing.commit_end_lsn) == (timeline, commit_end_lsn):
                    return existing, ITEM_DUPLICATE
                raise ConflictError(
                    f"serial {serial!r} already registered at timeline "
                    f"{existing.timeline} LSN {format_lsn(existing.commit_end_lsn)}; "
                    f"refusing conflicting position timeline {timeline} "
                    f"LSN {format_lsn(commit_end_lsn)}"
                )
            receipt = CommitReceipt(
                serial=serial,
                timeline=timeline,
                commit_end_lsn=commit_end_lsn,
                registered_at=_utc_now(),
            )
            self.receipts[serial] = receipt
            self._persist_locked()
            return receipt, ITEM_ACCEPTED

    def get_receipt(self, serial: str) -> CommitReceipt | None:
        with self._lock:
            return self.receipts.get(serial)

    # ----- rounds ---------------------------------------------------------

    def open_round(
        self,
        target_timeline: int,
        initial_timeline: int,
        initial_lsn: int,
        timeline_records: list,
    ) -> Round:
        """Open a new round against the catalog's current fork history.

        ``timeline_records`` are catalog TimelineRec-like objects (attributes
        ``timeline``/``parent``/``fork_lsn``/``reason``); they are copied into
        an immutable snapshot so the round keeps using the fork history that
        existed at open time.
        """
        with self._lock:
            snapshot = [
                TimelineSnapshotRec(
                    timeline=int(r.timeline),
                    parent=None if r.parent is None else int(r.parent),
                    fork_lsn=None if r.fork_lsn is None else int(r.fork_lsn),
                    reason=getattr(r, "reason", "") or "",
                )
                for r in timeline_records
            ]
            path = ancestor_path_from_snapshot(snapshot, target_timeline)
            ranges = _ranges_from_path(path)
            if not _on_target_path(ranges, initial_timeline, initial_lsn):
                raise SnapshotError(
                    f"initial replay position timeline {initial_timeline} "
                    f"LSN {format_lsn(initial_lsn)} is not on the ancestor path "
                    f"leading to target timeline {target_timeline}"
                )
            round_id = (self.rounds[-1].round_id + 1) if self.rounds else 1
            round_ = Round(
                round_id=round_id,
                target_timeline=target_timeline,
                initial_timeline=initial_timeline,
                initial_lsn=initial_lsn,
                opened_at=_utc_now(),
                timeline_snapshot=snapshot,
            )
            self.rounds.append(round_)
            self._persist_locked()
            return round_

    def active_round(self) -> Round | None:
        with self._lock:
            return self.rounds[-1] if self.rounds else None

    def require_active_round(self) -> Round:
        round_ = self.active_round()
        if round_ is None:
            raise NoActiveRound("open a recovery round before querying conclusions")
        return round_

    def get_round(self, round_id: int) -> Round | None:
        with self._lock:
            return next((r for r in self.rounds if r.round_id == round_id), None)

    # ----- progress -------------------------------------------------------

    def report_progress(
        self, round_id: int, timeline: int, lsn: int
    ) -> tuple[Round, dict]:
        """Accept a replay-position report for a round.

        Only reports for the currently active round, positioned on the target
        ancestor path and strictly forward of the round's current position, are
        accepted. Returns (round, stored_entry).
        """
        with self._lock:
            round_ = self.get_round(round_id)
            if round_ is None:
                raise ProgressRejected(f"round {round_id} does not exist")
            active = self.active_round()
            assert active is not None
            if round_id != active.round_id:
                raise ProgressRejected(
                    f"round {round_id} is no longer active (active round is "
                    f"{active.round_id}); report progress for the current round"
                )
            ranges = _ranges_from_path(
                ancestor_path_from_snapshot(round_.timeline_snapshot, round_.target_timeline)
            )
            if not _on_target_path(ranges, timeline, lsn):
                raise ProgressRejected(
                    f"position timeline {timeline} LSN {format_lsn(lsn)} is not on "
                    f"the target branch (target timeline {round_.target_timeline})"
                )
            cur_tli, cur_lsn = round_.current_position()
            if (timeline, lsn) <= (cur_tli, cur_lsn):
                raise ProgressRejected(
                    f"position timeline {timeline} LSN {format_lsn(lsn)} does not "
                    f"advance the round past current position timeline {cur_tli} "
                    f"LSN {format_lsn(cur_lsn)}"
                )
            entry = {
                "timeline": timeline,
                "lsn": lsn,
                "reported_at": _utc_now(),
                "progress_version": round_.progress_version + 1,
            }
            round_.progress.append(entry)
            self._persist_locked()
            return round_, entry

    # ----- conclusions ----------------------------------------------------

    def classify(self, receipt: CommitReceipt, round_: Round) -> Conclusion:
        """Derive the verdict for one receipt under ``round_`` and its progress."""
        replay_tli, replay_lsn = round_.current_position()
        version = round_.progress_version
        path = ancestor_path_from_snapshot(round_.timeline_snapshot, round_.target_timeline)
        ranges = _ranges_from_path(path)
        path_tlis = {rec.timeline for rec in path}
        base = dict(
            serial=receipt.serial,
            timeline=receipt.timeline,
            commit_end_lsn=receipt.commit_end_lsn,
            round_id=round_.round_id,
            progress_version=version,
            replay_timeline=replay_tli,
            replay_lsn=replay_lsn,
            registered_at=receipt.registered_at,
        )
        if receipt.timeline not in path_tlis:
            return Conclusion(
                conclusion=BUSINESS_REVIEW,
                reason=SIDE_BRANCH,
                detail=(
                    f"commit ended on timeline {receipt.timeline}, which is not on the "
                    f"ancestor path of target timeline {round_.target_timeline}; the "
                    "commit lives on a side branch and must be re-investigated"
                ),
                **base,
            )
        # On the target path: locate this timeline's responsibility range.
        idx = next(i for i, item in enumerate(ranges) if item[0].timeline == receipt.timeline)
        rec, lo, hi = ranges[idx]
        if hi is not None and receipt.commit_end_lsn >= hi:
            child_tli = ranges[idx + 1][0].timeline
            return Conclusion(
                conclusion=BUSINESS_REVIEW,
                reason=ANCESTOR_AFTER_FORK,
                detail=(
                    f"commit ends at {format_lsn(receipt.commit_end_lsn)} on ancestor "
                    f"timeline {receipt.timeline}, at or after the fork point "
                    f"{format_lsn(hi)} toward timeline {child_tli}; "
                    "those bytes belong to a diverged branch"
                ),
                **base,
            )
        # Kept on the target branch. Replay only "reaches" a commit once its
        # position along the path is at or past the commit-end point:
        #   * replay on a deeper timeline has crossed this commit's fork, or
        #   * replay on the same timeline has reached its commit-end LSN.
        depth = {rec.timeline: i for i, rec in enumerate(path)}
        reached = (
            depth[replay_tli] > idx
            or (depth[replay_tli] == idx and replay_lsn >= receipt.commit_end_lsn)
        )
        if reached:
            if receipt.timeline == round_.target_timeline:
                detail = (
                    "replay on the target branch has reached the commit-end LSN; "
                    "the commit is included in the recovered database"
                )
            else:
                detail = (
                    f"commit ended on ancestor timeline {receipt.timeline} before its "
                    "fork point; replay has crossed that fork, so it is included"
                )
            return Conclusion(
                conclusion=RECOVERED, reason=None, detail=detail, **base
            )
        if receipt.timeline == round_.target_timeline:
            detail = (
                "commit is kept on the target branch but replay has not reached "
                "its commit-end LSN yet"
            )
        else:
            detail = (
                f"commit is kept on ancestor timeline {receipt.timeline} but replay "
                f"is still at timeline {replay_tli} LSN {format_lsn(replay_lsn)}, "
                "before its commit-end LSN"
            )
        return Conclusion(
            conclusion=PENDING_REPLAY, reason=None, detail=detail, **base
        )

    def query(
        self,
        conclusion: str | None = None,
        progress_version: int | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        """Page through derived conclusions in a deterministic serial order."""
        with self._lock:
            round_ = self.require_active_round()
            current_version = round_.progress_version
            if progress_version is not None and progress_version != current_version:
                raise StaleProgress(
                    f"query based on progress_version {progress_version} but the round "
                    f"is now at {current_version}; re-run the query with the new progress"
                )
            items = [
                self.classify(self.receipts[serial], round_)
                for serial in sorted(self.receipts)
            ]
            if conclusion is not None:
                items = [c for c in items if c.conclusion == conclusion]
            total = len(items)
            page = items[offset:offset + limit]
            replay_tli, replay_lsn = round_.current_position()
            return {
                "round_id": round_.round_id,
                "target_timeline": round_.target_timeline,
                "progress_version": current_version,
                "replay_position": {"timeline": replay_tli, "lsn": format_lsn(replay_lsn)},
                "filter_conclusion": conclusion,
                "limit": limit,
                "offset": offset,
                "total": total,
                "items": page,
            }

    def conclude_serial(self, serial: str) -> Conclusion:
        with self._lock:
            receipt = self.receipts.get(serial)
            if receipt is None:
                raise KeyError(serial)
            return self.classify(receipt, self.require_active_round())
