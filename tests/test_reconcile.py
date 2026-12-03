"""Domain-level tests for commit reconciliation across timeline forks.

Uses the standard 3-timeline dataset from test_verifier plus an optional side
timeline (TLI4 forked directly off TLI1) to exercise branch classification.
"""

from __future__ import annotations

import json

import pytest

from app.catalog import TimelineRec, load_catalog
from app.pgwal import parse_lsn
from app.reconcile import (
    ANCESTOR_AFTER_FORK,
    BUSINESS_REVIEW,
    ConflictError,
    ITEM_ACCEPTED,
    ITEM_DUPLICATE,
    NoActiveRound,
    PENDING_REPLAY,
    ProgressRejected,
    RECOVERED,
    ReconcileStore,
    SIDE_BRANCH,
    SnapshotError,
    StaleProgress,
)
from tests.test_verifier import FORK12, build_dataset


@pytest.fixture()
def store(tmp_path) -> ReconcileStore:
    return ReconcileStore(tmp_path / "state" / "reconcile-state.json")


@pytest.fixture()
def catalog(tmp_path):
    return load_catalog(build_dataset(tmp_path))


def _snapshot(catalog) -> list[TimelineRec]:
    return list(catalog.timelines.values())


def _open_tli3_round(store: ReconcileStore, catalog) -> None:
    # Initial position on TLI2 inside its [0/500A00, 0/A00800) range.
    store.open_round(3, 2, parse_lsn("0/700100"), _snapshot(catalog))


# --------------------------------------------------------------------------
# Registration: idempotency and conflicts
# --------------------------------------------------------------------------

def test_register_accepts_then_dedupes_same_position(store):
    r1, s1 = store.register("ORD-1", 2, parse_lsn("0/800000"))
    r2, s2 = store.register("ORD-1", 2, parse_lsn("0/800000"))
    assert s1 == ITEM_ACCEPTED and s2 == ITEM_DUPLICATE
    assert r1 == r2  # same object/identity, recorded once
    assert len(store.receipts) == 1


def test_register_same_serial_different_position_conflicts(store):
    store.register("ORD-1", 2, parse_lsn("0/800000"))
    with pytest.raises(ConflictError):
        store.register("ORD-1", 3, parse_lsn("0/800000"))
    with pytest.raises(ConflictError):
        store.register("ORD-1", 2, parse_lsn("0/800001"))
    # conflicting report must not have overwritten the original receipt
    got = store.get_receipt("ORD-1")
    assert got.timeline == 2 and got.commit_end_lsn == parse_lsn("0/800000")


# --------------------------------------------------------------------------
# Round opening and fork snapshot
# --------------------------------------------------------------------------

def test_open_round_rejects_initial_position_off_target_path(store, catalog):
    # TLI2 @ 0/B00000 is beyond the TLI2->TLI3 fork (0/A00800): diverged branch.
    with pytest.raises(SnapshotError):
        store.open_round(3, 2, parse_lsn("0/B00000"), _snapshot(catalog))
    assert store.active_round() is None


def test_open_round_rejects_unknown_target_in_snapshot(store, catalog):
    with pytest.raises(SnapshotError):
        store.open_round(9, 1, parse_lsn("0/200000"), _snapshot(catalog))


def test_open_round_accepts_initial_position_on_any_ancestor(store, catalog):
    r = store.open_round(3, 1, parse_lsn("0/300000"), _snapshot(catalog))
    assert r.round_id == 1
    assert r.current_position() == (1, parse_lsn("0/300000"))
    assert r.progress_version == 0
    # snapshot copied as independent records
    assert {t.timeline for t in r.timeline_snapshot} == {1, 2, 3}


def test_round_keeps_fork_snapshot_from_open_time(store, catalog):
    _open_tli3_round(store, catalog)
    round_ = store.active_round()
    # Mutate the live catalog records afterwards; the round must be unaffected.
    catalog.timelines[2] = TimelineRec(2, 1, parse_lsn("0/999999"), "rewritten history")
    snap = {t.timeline: t for t in round_.timeline_snapshot}
    assert snap[2].fork_lsn == FORK12
    # A side timeline absent at open time stays absent from the snapshot.
    assert 4 not in snap


# --------------------------------------------------------------------------
# Progress reporting: active round, target branch, forward only
# --------------------------------------------------------------------------

def test_progress_only_advances_forward_on_target_branch(store, catalog):
    _open_tli3_round(store, catalog)
    # forward within TLI2
    _, e1 = store.report_progress(1, 2, parse_lsn("0/900000"))
    assert e1["progress_version"] == 1
    # equal position is a late/stale report -> rejected
    with pytest.raises(ProgressRejected):
        store.report_progress(1, 2, parse_lsn("0/900000"))
    # backward -> rejected
    with pytest.raises(ProgressRejected):
        store.report_progress(1, 2, parse_lsn("0/8FFFFF"))
    # crossing the fork onto TLI3 at a position within TLI3's range -> accepted
    _, e2 = store.report_progress(1, 3, parse_lsn("0/B00000"))
    assert e2["progress_version"] == 2
    assert store.active_round().current_position() == (3, parse_lsn("0/B00000"))


def test_progress_off_target_branch_rejected(store, catalog):
    _open_tli3_round(store, catalog)
    # TLI2 position at/after the TLI3 fork is on the diverged part of TLI2.
    with pytest.raises(ProgressRejected):
        store.report_progress(1, 2, parse_lsn("0/A00800"))
    with pytest.raises(ProgressRejected):
        store.report_progress(1, 2, parse_lsn("0/B00000"))


def test_progress_for_old_round_rejected_after_target_change(store, catalog):
    _open_tli3_round(store, catalog)
    # Retarget onto TLI2: round 1 becomes inactive.
    store.open_round(2, 2, parse_lsn("0/700100"), _snapshot(catalog))
    assert store.active_round().round_id == 2
    with pytest.raises(ProgressRejected):
        store.report_progress(1, 2, parse_lsn("0/900000"))
    # new round accepts its own forward progress
    store.report_progress(2, 2, parse_lsn("0/900000"))


def test_unknown_round_progress_rejected(store, catalog):
    _open_tli3_round(store, catalog)
    with pytest.raises(ProgressRejected):
        store.report_progress(99, 2, parse_lsn("0/900000"))


# --------------------------------------------------------------------------
# Classification
# --------------------------------------------------------------------------

def _reg(store, serial, tli, lsn_text):
    store.register(serial, tli, parse_lsn(lsn_text))


def test_target_branch_commit_pending_until_commit_end_reached(store, catalog):
    _open_tli3_round(store, catalog)  # replay at TLI2 0/700100
    _reg(store, "ORD-T3-A", 3, "0/B50000")
    c = store.conclude_serial("ORD-T3-A")
    assert c.conclusion == PENDING_REPLAY
    # advance onto TLI3 but stop short of the commit-end LSN
    store.report_progress(1, 3, parse_lsn("0/B00000"))
    c = store.conclude_serial("ORD-T3-A")
    assert c.conclusion == PENDING_REPLAY
    # reach the commit-end point -> recovered
    store.report_progress(1, 3, parse_lsn("0/B50000"))
    c = store.conclude_serial("ORD-T3-A")
    assert c.conclusion == RECOVERED and c.reason is None


def test_ancestor_commit_before_fork_is_recovered(store, catalog):
    _open_tli3_round(store, catalog)  # replay starts on TLI2 0/700100
    # TLI1 commit ending before the TLI1->TLI2 fork point 0/500A00; replay is
    # already on a deeper timeline (TLI2), so the fork has been crossed.
    _reg(store, "ORD-OLD", 1, "0/400000")
    assert store.conclude_serial("ORD-OLD").conclusion == RECOVERED
    # TLI2 commit ending before the TLI2->TLI3 fork point 0/A00800 is kept, but
    # replay on TLI2 (0/700100) has not reached its end 0/900000 yet.
    _reg(store, "ORD-T2-KEPT", 2, "0/900000")
    assert store.conclude_serial("ORD-T2-KEPT").conclusion == PENDING_REPLAY
    # once replay reaches its commit-end point it is recovered; moving onto the
    # deeper TLI3 keeps it recovered.
    store.report_progress(1, 2, parse_lsn("0/900000"))
    assert store.conclude_serial("ORD-T2-KEPT").conclusion == RECOVERED
    store.report_progress(1, 3, parse_lsn("0/B00000"))
    assert store.conclude_serial("ORD-T2-KEPT").conclusion == RECOVERED


def test_kept_commit_ahead_of_replay_stays_pending_until_reached(store, catalog):
    # Round starts on TLI1: a same-timeline commit whose end is ahead of the
    # initial replay position must stay pending, not count as recovered early.
    store.open_round(3, 1, parse_lsn("0/300000"), _snapshot(catalog))
    _reg(store, "ORD-AHEAD", 1, "0/400000")  # before fork 0/500A00, but ahead
    assert store.conclude_serial("ORD-AHEAD").conclusion == PENDING_REPLAY
    # forward on the same timeline, still short of the commit end
    store.report_progress(1, 1, parse_lsn("0/3FFFFF"))
    assert store.conclude_serial("ORD-AHEAD").conclusion == PENDING_REPLAY
    # reach the commit-end point on the same timeline -> recovered
    store.report_progress(1, 1, parse_lsn("0/400000"))
    assert store.conclude_serial("ORD-AHEAD").conclusion == RECOVERED
    # crossing the fork onto TLI2 keeps it recovered
    store.report_progress(1, 2, parse_lsn("0/700100"))
    assert store.conclude_serial("ORD-AHEAD").conclusion == RECOVERED


def test_ancestor_commit_ending_after_fork_goes_to_business(store, catalog):
    _open_tli3_round(store, catalog)
    _reg(store, "ORD-DIVERGED", 1, "0/500A00")    # exactly at the TLI1->TLI2 fork
    c = store.conclude_serial("ORD-DIVERGED")
    assert c.conclusion == BUSINESS_REVIEW
    assert c.reason == ANCESTOR_AFTER_FORK
    _reg(store, "ORD-DIVERGED2", 2, "0/A00800")    # at the TLI2->TLI3 fork
    c2 = store.conclude_serial("ORD-DIVERGED2")
    assert c2.conclusion == BUSINESS_REVIEW and c2.reason == ANCESTOR_AFTER_FORK
    _reg(store, "ORD-DIVERGED3", 2, "0/B00000")    # well past the fork
    assert store.conclude_serial("ORD-DIVERGED3").conclusion == BUSINESS_REVIEW


def test_side_branch_commit_goes_to_business(tmp_path):
    # Add TLI4 forking off TLI1: with target TLI3, TLI4 is a side branch.
    data_root = build_dataset(tmp_path)
    tl_path = data_root / "timelines.json"
    doc = json.loads(tl_path.read_text())
    doc["timelines"].append(
        {"timeline": 4, "parent": 1, "fork_lsn": "0/600000", "reason": "split brain"}
    )
    tl_path.write_text(json.dumps(doc))
    cat = load_catalog(data_root)
    store = ReconcileStore(tmp_path / "state" / "s.json")
    store.open_round(3, 2, parse_lsn("0/700100"), list(cat.timelines.values()))
    _reg(store, "ORD-SIDE", 4, "0/700000")
    c = store.conclude_serial("ORD-SIDE")
    assert c.conclusion == BUSINESS_REVIEW and c.reason == SIDE_BRANCH


def test_retarget_rejudges_old_receipts_under_new_round(store, catalog):
    _open_tli3_round(store, catalog)
    # On the TLI3 target this TLI2 post-fork commit is business review.
    _reg(store, "ORD-X", 2, "0/B00000")
    assert store.conclude_serial("ORD-X").conclusion == BUSINESS_REVIEW
    # Retarget to TLI2: the same commit is now on the target branch.
    store.open_round(2, 2, parse_lsn("0/700100"), _snapshot(catalog))
    c = store.conclude_serial("ORD-X")
    assert c.round_id == 2
    assert c.conclusion == PENDING_REPLAY  # replay still at 0/700100 < 0/B00000
    store.report_progress(2, 2, parse_lsn("0/B00000"))
    assert store.conclude_serial("ORD-X").conclusion == RECOVERED


# --------------------------------------------------------------------------
# Paged queries and the stale-progress guard
# --------------------------------------------------------------------------

def test_query_pages_filtered_and_annotated(store, catalog):
    _open_tli3_round(store, catalog)
    _reg(store, "ORD-1", 3, "0/B50000")    # pending
    _reg(store, "ORD-2", 1, "0/400000")    # recovered (ancestor before fork)
    _reg(store, "ORD-3", 2, "0/B00000")    # business review
    page = store.query(limit=10, offset=0)
    assert page["round_id"] == 1 and page["progress_version"] == 0
    assert page["total"] == 3
    assert [i.serial for i in page["items"]] == ["ORD-1", "ORD-2", "ORD-3"]
    pending = store.query(conclusion=PENDING_REPLAY)
    assert [i.serial for i in pending["items"]] == ["ORD-1"]
    review = store.query(conclusion=BUSINESS_REVIEW)
    assert [i.serial for i in review["items"]] == ["ORD-3"]
    # deterministic order + offset paging
    p1 = store.query(limit=2, offset=0)
    p2 = store.query(limit=2, offset=2)
    assert [i.serial for i in p1["items"]] == ["ORD-1", "ORD-2"]
    assert [i.serial for i in p2["items"]] == ["ORD-3"]


def test_query_requires_active_round(store):
    store.register("ORD-1", 1, 1)
    with pytest.raises(NoActiveRound):
        store.query()


def test_query_rejects_stale_progress_version(store, catalog):
    _open_tli3_round(store, catalog)
    _reg(store, "ORD-1", 3, "0/B50000")
    # baseline query at version 0
    page = store.query(progress_version=0)
    assert page["progress_version"] == 0
    # progress moves the round to version 1
    store.report_progress(1, 3, parse_lsn("0/B00000"))
    with pytest.raises(StaleProgress):
        store.query(progress_version=0)
    # query with the fresh version works
    assert store.query(progress_version=1)["progress_version"] == 1


# --------------------------------------------------------------------------
# Restart persistence
# --------------------------------------------------------------------------

def test_state_survives_restart(store, catalog):
    _open_tli3_round(store, catalog)
    _reg(store, "ORD-1", 3, "0/B50000")
    _reg(store, "ORD-2", 2, "0/B00000")
    store.report_progress(1, 3, parse_lsn("0/B50000"))
    path = store.state_path

    reopened = ReconcileStore(path)
    assert set(reopened.receipts) == {"ORD-1", "ORD-2"}
    r = reopened.active_round()
    assert r.round_id == 1 and r.target_timeline == 3
    assert r.progress_version == 1
    assert r.current_position() == (3, parse_lsn("0/B50000"))
    # snapshot survived too, so classification still works
    assert reopened.conclude_serial("ORD-2").conclusion == BUSINESS_REVIEW
    assert reopened.conclude_serial("ORD-1").conclusion == RECOVERED
    # and the store keeps appending rather than resetting counters
    reopened.open_round(2, 2, parse_lsn("0/700100"), _snapshot(catalog))
    assert reopened.active_round().round_id == 2
    assert [x.round_id for x in reopened.rounds] == [1, 2]


def test_state_file_is_valid_json_document(store, catalog):
    _open_tli3_round(store, catalog)
    store.register("ORD-1", 2, parse_lsn("0/800000"))
    doc = json.loads(store.state_path.read_text())
    assert doc["version"] == ReconcileStore.STATE_VERSION
    assert doc["receipts"][0]["serial"] == "ORD-1"
    assert doc["rounds"][0]["target_timeline"] == 3
