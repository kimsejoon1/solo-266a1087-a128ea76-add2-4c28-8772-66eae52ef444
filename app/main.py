"""FastAPI surface for the WAL recovery coverage verifier and commit reconciliation."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field, field_validator

from . import __version__
from .catalog import Catalog, CatalogError, load_catalog
from .pgwal import LSNError, format_lsn, parse_lsn
from .reconcile import ReconcileError, ReconcileStore
from .reconcile_api import router as reconcile_router
from .verifier import UnknownTimeline, VerifyResult, verify

DEFAULT_DATA_DIR = Path(__file__).resolve().parent.parent / "data"
DEFAULT_STATE_DIR = Path(__file__).resolve().parent.parent / "state"


# --------------------------------------------------------------------------
# Schemas
# --------------------------------------------------------------------------

class RecoveryCheckRequest(BaseModel):
    target_timeline: int = Field(..., ge=1, description="timeline to restore to")
    target_lsn: str = Field(..., description="target LSN, e.g. '0/B80000'")

    @field_validator("target_lsn")
    @classmethod
    def _lsn_ok(cls, v: str) -> str:
        try:
            parse_lsn(v)
        except LSNError as exc:
            raise ValueError(str(exc)) from exc
        return v


class Position(BaseModel):
    timeline: int
    lsn: str


class BaseBackupView(BaseModel):
    id: str
    timeline: int
    replay_start_lsn: str
    verified: bool
    taken_at: str
    note: str


class SegmentView(BaseModel):
    order: int
    file: str
    timeline: int
    lsn_start: str
    lsn_end: str
    archive: str
    sha256: str
    bytes: int


class SkippedCopyView(BaseModel):
    file: str
    archive: str
    reason: str
    detail: str


class BreakPointView(BaseModel):
    timeline: int
    lsn: str
    reason: str
    detail: str


class RecoveryCheckResponse(BaseModel):
    reachable: bool
    target: Position
    base_backup: BaseBackupView | None
    verified_position: Position | None
    segments: list[SegmentView]
    archives_bytes_read: dict[str, int]
    total_bytes_read: int
    skipped_copies: list[SkippedCopyView]
    break_point: BreakPointView | None


class TimelineView(BaseModel):
    timeline: int
    parent: int | None
    fork_lsn: str | None
    reason: str


class ArchiveSummary(BaseModel):
    archive_id: str
    files: int
    timelines: list[int]


class CatalogView(BaseModel):
    data_dir: str
    wal_segment_size: int
    base_backups: list[BaseBackupView]
    timelines: list[TimelineView]
    archives: list[ArchiveSummary]
    warnings: list[str]


# --------------------------------------------------------------------------
# App state
# --------------------------------------------------------------------------

def _data_dir() -> Path:
    return Path(os.environ.get("DATA_DIR", DEFAULT_DATA_DIR))


def _state_file() -> Path:
    return Path(os.environ.get("STATE_FILE", Path(_state_dir()) / "reconcile-state.json"))


def _state_dir() -> Path:
    return Path(os.environ.get("STATE_DIR", DEFAULT_STATE_DIR))


def _get_catalog(request: Request) -> Catalog:
    catalog = getattr(request.app.state, "catalog", None)
    if catalog is None:
        raise HTTPException(status_code=503, detail="catalog not loaded")
    return catalog


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        app.state.catalog = load_catalog(_data_dir())
        app.state.catalog_error = None
    except CatalogError as exc:
        app.state.catalog = None
        app.state.catalog_error = str(exc)
    # Receipts, rounds and progress survive restarts via the durable state file.
    try:
        app.state.store = ReconcileStore(_state_file())
        app.state.state_error = None
    except ReconcileError as exc:
        app.state.store = None
        app.state.state_error = str(exc)
    yield


app = FastAPI(
    title="WAL Recovery Coverage Verifier",
    version=__version__,
    description="Checks how far verified base backups + the two local WAL "
                "archives can replay PostgreSQL along a target timeline's "
                "fork history, and reconciles confirmed commits across forks.",
    lifespan=lifespan,
)
app.include_router(reconcile_router)


# --------------------------------------------------------------------------
# Endpoints
# --------------------------------------------------------------------------

@app.get("/healthz")
def healthz(request: Request) -> dict:
    cat_err = getattr(request.app.state, "catalog_error", None)
    state_err = getattr(request.app.state, "state_error", None)
    degraded = bool(cat_err or state_err)
    return {
        "status": "degraded" if degraded else "ok",
        "catalog_error": cat_err,
        "state_error": state_err,
    }


@app.post("/v1/reload")
def reload_catalog(request: Request) -> dict:
    try:
        request.app.state.catalog = load_catalog(_data_dir())
        request.app.state.catalog_error = None
    except CatalogError as exc:
        request.app.state.catalog = None
        request.app.state.catalog_error = str(exc)
        raise HTTPException(status_code=500, detail=f"catalog reload failed: {exc}")
    return {"status": "reloaded", "warnings": request.app.state.catalog.warnings}


@app.get("/v1/catalog", response_model=CatalogView)
def show_catalog(request: Request) -> CatalogView:
    cat = _get_catalog(request)
    return CatalogView(
        data_dir=str(cat.data_dir),
        wal_segment_size=cat.seg_size,
        base_backups=[
            BaseBackupView(
                id=b.backup_id, timeline=b.timeline,
                replay_start_lsn=b.replay_start_lsn, verified=b.verified,
                taken_at=b.taken_at, note=b.note,
            )
            for b in sorted(cat.base_backups, key=lambda b: (b.replay_start, b.backup_id))
        ],
        timelines=[
            TimelineView(
                timeline=t.timeline, parent=t.parent,
                fork_lsn=format_lsn(t.fork_lsn) if t.fork_lsn is not None else None,
                reason=t.reason,
            )
            for t in sorted(cat.timelines.values(), key=lambda t: t.timeline)
        ],
        archives=[
            ArchiveSummary(
                archive_id=aid,
                files=len(entries),
                timelines=sorted({e.timeline for e in entries}),
            )
            for aid, entries in sorted(cat.archives.items())
        ],
        warnings=cat.warnings,
    )


def _to_response(result: VerifyResult) -> RecoveryCheckResponse:
    bb = result.base_backup
    return RecoveryCheckResponse(
        reachable=result.reachable,
        target=Position(timeline=result.target_timeline, lsn=format_lsn(result.target_lsn)),
        base_backup=BaseBackupView(
            id=bb.backup_id, timeline=bb.timeline,
            replay_start_lsn=bb.replay_start_lsn, verified=bb.verified,
            taken_at=bb.taken_at, note=bb.note,
        ) if bb else None,
        verified_position=Position(
            timeline=result.verified_timeline, lsn=format_lsn(result.verified_lsn)
        ) if result.verified_lsn is not None else None,
        segments=[
            SegmentView(
                order=i + 1, file=s.name, timeline=s.timeline,
                lsn_start=format_lsn(s.lsn_start), lsn_end=format_lsn(s.lsn_end),
                archive=s.archive_id, sha256=s.sha256, bytes=s.size,
            )
            for i, s in enumerate(result.segments)
        ],
        archives_bytes_read=dict(sorted(result.bytes_read.items())),
        total_bytes_read=result.total_bytes_read,
        skipped_copies=[
            SkippedCopyView(file=s.name, archive=s.archive_id, reason=s.reason, detail=s.detail)
            for s in result.skipped_copies
        ],
        break_point=BreakPointView(
            timeline=result.break_point.timeline, lsn=format_lsn(result.break_point.lsn),
            reason=result.break_point.reason, detail=result.break_point.detail,
        ) if result.break_point else None,
    )


@app.post("/v1/recovery-check", response_model=RecoveryCheckResponse)
def recovery_check(req: RecoveryCheckRequest, request: Request) -> RecoveryCheckResponse:
    cat = _get_catalog(request)
    target_lsn = parse_lsn(req.target_lsn)
    try:
        result = verify(cat, req.target_timeline, target_lsn)
    except UnknownTimeline as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return _to_response(result)
