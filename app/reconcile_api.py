"""HTTP surface for commit reconciliation and recovery rounds.

Mounted under /v1 by ``app.main``. All durable state lives in a single
:class:`~app.reconcile.ReconcileStore` held on ``app.state.store``.
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field

from .pgwal import LSNError, format_lsn, parse_lsn
from .reconcile import (
    ITEM_CONFLICT,
    ITEM_DUPLICATE,
    ITEM_INVALID,
    CommitReceipt,
    Conclusion,
    ConflictError,
    NoActiveRound,
    ProgressRejected,
    ReconcileError,
    Round,
    SnapshotError,
    StaleProgress,
)
from .verifier import UnknownTimeline, ancestor_path

router = APIRouter(prefix="/v1", tags=["reconciliation"])

_CONCLUSIONS = ("recovered", "pending_replay", "business_review")
_MAX_BATCH = 1000


# --------------------------------------------------------------------------
# Schemas
# --------------------------------------------------------------------------

class PositionIn(BaseModel):
    timeline: int
    lsn: str


class PositionOut(BaseModel):
    timeline: int
    lsn: str


class CommitRegistration(BaseModel):
    serial: str = Field(..., description="order/transaction serial number")
    timeline: int = Field(..., description="timeline the commit was reported on")
    commit_end_lsn: str = Field(..., description="commit-end LSN, e.g. '0/B80000'")


class RegisterCommitsRequest(BaseModel):
    commits: list[CommitRegistration] = Field(..., min_length=1, max_length=_MAX_BATCH)


class ReceiptView(BaseModel):
    serial: str
    timeline: int
    commit_end_lsn: str
    registered_at: str


class RegistrationResultView(BaseModel):
    serial: str
    status: str
    timeline: int | None
    commit_end_lsn: str | None
    reason: str | None
    receipt: ReceiptView | None


class RegisterCommitsResponse(BaseModel):
    total: int
    accepted: list[str]
    duplicates: list[str]
    conflicts: list[str]
    invalid: list[str]
    has_conflict: bool
    results: list[RegistrationResultView]


class ConclusionView(BaseModel):
    serial: str
    timeline: int
    commit_end_lsn: str
    conclusion: str
    reason: str | None
    detail: str
    round_id: int
    progress_version: int
    replay_position: PositionOut
    registered_at: str


class ConclusionPage(BaseModel):
    round_id: int
    target_timeline: int
    progress_version: int
    replay_position: PositionOut
    filter_conclusion: str | None
    limit: int
    offset: int
    total: int
    items: list[ConclusionView]


class TimelineSnapshotView(BaseModel):
    timeline: int
    parent: int | None
    fork_lsn: str | None
    reason: str


class RoundView(BaseModel):
    round_id: int
    target_timeline: int
    opened_at: str
    progress_version: int
    initial_position: PositionOut
    replay_position: PositionOut
    timeline_snapshot: list[TimelineSnapshotView]


class OpenRoundRequest(BaseModel):
    target_timeline: int = Field(..., ge=1)
    initial: PositionIn


class ProgressRequest(BaseModel):
    timeline: int = Field(..., ge=1)
    lsn: str


class ProgressResponse(BaseModel):
    round: RoundView
    accepted_report: dict


class RoundSummary(BaseModel):
    round_id: int
    target_timeline: int
    opened_at: str
    progress_version: int
    active: bool


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------

def _get_store(request: Request):
    store = getattr(request.app.state, "store", None)
    if store is None:
        raise HTTPException(status_code=503, detail="reconciliation state not available")
    return store


def _get_catalog(request: Request):
    catalog = getattr(request.app.state, "catalog", None)
    if catalog is None:
        raise HTTPException(status_code=503, detail="catalog not loaded")
    return catalog


def _receipt_view(r: CommitReceipt) -> ReceiptView:
    return ReceiptView(
        serial=r.serial,
        timeline=r.timeline,
        commit_end_lsn=format_lsn(r.commit_end_lsn),
        registered_at=r.registered_at,
    )


def _conclusion_view(c: Conclusion) -> ConclusionView:
    return ConclusionView(
        serial=c.serial,
        timeline=c.timeline,
        commit_end_lsn=format_lsn(c.commit_end_lsn),
        conclusion=c.conclusion,
        reason=c.reason,
        detail=c.detail,
        round_id=c.round_id,
        progress_version=c.progress_version,
        replay_position=PositionOut(timeline=c.replay_timeline, lsn=format_lsn(c.replay_lsn)),
        registered_at=c.registered_at,
    )


def _round_view(r: Round) -> RoundView:
    replay_tli, replay_lsn = r.current_position()
    return RoundView(
        round_id=r.round_id,
        target_timeline=r.target_timeline,
        opened_at=r.opened_at,
        progress_version=r.progress_version,
        initial_position=PositionOut(
            timeline=r.initial_timeline, lsn=format_lsn(r.initial_lsn)
        ),
        replay_position=PositionOut(timeline=replay_tli, lsn=format_lsn(replay_lsn)),
        timeline_snapshot=[
            TimelineSnapshotView(
                timeline=t.timeline,
                parent=t.parent,
                fork_lsn=format_lsn(t.fork_lsn) if t.fork_lsn is not None else None,
                reason=t.reason,
            )
            for t in r.timeline_snapshot
        ],
    )


# --------------------------------------------------------------------------
# Commit registration
# --------------------------------------------------------------------------

@router.post(
    "/reconciliation/commits/register",
    response_model=RegisterCommitsResponse,
    summary="Batch-register confirmed commits (idempotent, conflict-checked)",
)
def register_commits(req: RegisterCommitsRequest, request: Request, response: Response):
    store = _get_store(request)
    results: list[RegistrationResultView] = []
    accepted: list[str] = []
    duplicates: list[str] = []
    conflicts: list[str] = []
    invalid: list[str] = []

    for item in req.commits:
        serial = item.serial.strip()
        if not serial:
            invalid.append(item.serial)
            results.append(RegistrationResultView(
                serial=item.serial, status=ITEM_INVALID, timeline=None,
                commit_end_lsn=None, reason="serial must be a non-empty string",
                receipt=None,
            ))
            continue
        if item.timeline < 1:
            invalid.append(serial)
            results.append(RegistrationResultView(
                serial=serial, status=ITEM_INVALID, timeline=item.timeline,
                commit_end_lsn=item.commit_end_lsn,
                reason="timeline must be a positive integer", receipt=None,
            ))
            continue
        try:
            lsn = parse_lsn(item.commit_end_lsn)
        except LSNError as exc:
            invalid.append(serial)
            results.append(RegistrationResultView(
                serial=serial, status=ITEM_INVALID, timeline=item.timeline,
                commit_end_lsn=item.commit_end_lsn, reason=str(exc), receipt=None,
            ))
            continue
        try:
            receipt, status = store.register(serial, item.timeline, lsn)
        except ConflictError as exc:
            conflicts.append(serial)
            results.append(RegistrationResultView(
                serial=serial, status=ITEM_CONFLICT, timeline=item.timeline,
                commit_end_lsn=item.commit_end_lsn, reason=str(exc),
                receipt=_receipt_view(store.get_receipt(serial)),
            ))
            continue
        if status == ITEM_DUPLICATE:
            duplicates.append(serial)
        else:
            accepted.append(serial)
        results.append(RegistrationResultView(
            serial=serial, status=status, timeline=item.timeline,
            commit_end_lsn=item.commit_end_lsn, reason=None,
            receipt=_receipt_view(receipt),
        ))

    body = RegisterCommitsResponse(
        total=len(req.commits),
        accepted=accepted,
        duplicates=duplicates,
        conflicts=conflicts,
        invalid=invalid,
        has_conflict=bool(conflicts),
        results=results,
    )
    if conflicts:
        response.status_code = 409
    elif invalid:
        response.status_code = 422
    return body


# --------------------------------------------------------------------------
# Conclusions / queries
# --------------------------------------------------------------------------

@router.get(
    "/reconciliation/commits",
    response_model=ConclusionPage,
    summary="Page through receipts with their conclusion under the active round",
)
def list_conclusions(
    request: Request,
    conclusion: str | None = Query(None, description="filter by conclusion"),
    progress_version: int | None = Query(None, ge=0),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    store = _get_store(request)
    if conclusion is not None and conclusion not in _CONCLUSIONS:
        raise HTTPException(
            status_code=422,
            detail=f"unknown conclusion {conclusion!r}; expected one of {list(_CONCLUSIONS)}",
        )
    try:
        page = store.query(
            conclusion=conclusion,
            progress_version=progress_version,
            limit=limit,
            offset=offset,
        )
    except StaleProgress as exc:
        round_ = store.require_active_round()
        tli, lsn = round_.current_position()
        raise HTTPException(
            status_code=409,
            detail={
                "code": exc.code,
                "message": str(exc),
                "current_progress_version": round_.progress_version,
                "current_replay_position": {
                    "timeline": tli, "lsn": format_lsn(lsn),
                },
            },
        ) from exc
    except NoActiveRound as exc:
        raise HTTPException(status_code=409, detail={"code": exc.code, "message": str(exc)}) from exc
    return ConclusionPage(
        round_id=page["round_id"],
        target_timeline=page["target_timeline"],
        progress_version=page["progress_version"],
        replay_position=PositionOut(
            timeline=page["replay_position"]["timeline"],
            lsn=page["replay_position"]["lsn"],
        ),
        filter_conclusion=page["filter_conclusion"],
        limit=page["limit"],
        offset=page["offset"],
        total=page["total"],
        items=[_conclusion_view(c) for c in page["items"]],
    )


@router.get(
    "/reconciliation/commits/{serial}",
    response_model=ConclusionView,
    summary="One receipt with its conclusion under the active round",
)
def get_commit(serial: str, request: Request):
    store = _get_store(request)
    if store.get_receipt(serial) is None:
        raise HTTPException(status_code=404, detail=f"serial {serial!r} is not registered")
    try:
        conclusion = store.conclude_serial(serial)
    except NoActiveRound as exc:
        raise HTTPException(status_code=409, detail={"code": exc.code, "message": str(exc)}) from exc
    return _conclusion_view(conclusion)


# --------------------------------------------------------------------------
# Recovery rounds and progress
# --------------------------------------------------------------------------

@router.post(
    "/recovery-rounds",
    response_model=RoundView,
    status_code=201,
    summary="Open a recovery round (target timeline + initial replay position)",
)
def open_round(req: OpenRoundRequest, request: Request):
    store = _get_store(request)
    catalog = _get_catalog(request)
    # Validate the target against the live catalog first: unknown timeline is
    # a 404, mirroring /v1/recovery-check.
    try:
        ancestor_path(catalog, req.target_timeline)
    except UnknownTimeline as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    try:
        initial_lsn = parse_lsn(req.initial.lsn)
    except LSNError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    try:
        round_ = store.open_round(
            target_timeline=req.target_timeline,
            initial_timeline=req.initial.timeline,
            initial_lsn=initial_lsn,
            timeline_records=catalog.timelines.values(),
        )
    except SnapshotError as exc:
        raise HTTPException(status_code=400, detail={"code": exc.code, "message": str(exc)}) from exc
    return _round_view(round_)


@router.get("/recovery-rounds", response_model=list[RoundSummary], summary="List recovery rounds")
def list_rounds(request: Request):
    store = _get_store(request)
    active = store.active_round()
    active_id = active.round_id if active else None
    return [
        RoundSummary(
            round_id=r.round_id,
            target_timeline=r.target_timeline,
            opened_at=r.opened_at,
            progress_version=r.progress_version,
            active=(r.round_id == active_id),
        )
        for r in store.rounds
    ]


@router.get(
    "/recovery-rounds/active",
    response_model=RoundView,
    summary="The active (latest) recovery round with its current progress",
)
def active_round(request: Request):
    store = _get_store(request)
    round_ = store.active_round()
    if round_ is None:
        raise HTTPException(
            status_code=409,
            detail={"code": "no_active_round", "message": "no recovery round has been opened"},
        )
    return _round_view(round_)


@router.post(
    "/recovery-rounds/{round_id}/progress",
    response_model=ProgressResponse,
    summary="Report replay progress for a round (forward-only, target branch only)",
)
def report_progress(round_id: int, req: ProgressRequest, request: Request):
    store = _get_store(request)
    try:
        lsn = parse_lsn(req.lsn)
    except LSNError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    try:
        round_, entry = store.report_progress(round_id, req.timeline, lsn)
    except ProgressRejected as exc:
        raise HTTPException(
            status_code=409, detail={"code": exc.code, "message": str(exc)}
        ) from exc
    except ReconcileError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return ProgressResponse(round=_round_view(round_), accepted_report=entry)
