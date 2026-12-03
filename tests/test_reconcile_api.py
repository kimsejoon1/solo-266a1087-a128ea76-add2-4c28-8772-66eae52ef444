"""HTTP-level tests for the reconciliation endpoints.

Each test gets an isolated DATA_DIR (catalog) and STATE_FILE (durable
reconciliation state), so runs never touch the demo data or each other.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import app
from tests.test_verifier import build_dataset


@pytest.fixture()
def client(tmp_path, monkeypatch):
    data_dir = build_dataset(tmp_path)
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("STATE_FILE", str(tmp_path / "state" / "reconcile.json"))
    with TestClient(app) as c:
        yield c


def _open_round(c: TestClient, target=3, tli=2, lsn="0/700100"):
    return c.post("/v1/recovery-rounds", json={
        "target_timeline": target,
        "initial": {"timeline": tli, "lsn": lsn},
    })


def _register(c: TestClient, commits):
    return c.post("/v1/reconciliation/commits/register", json={"commits": commits})


# --------------------------------------------------------------------------
# Health / no-round behavior
# --------------------------------------------------------------------------

def test_healthz_reports_ok(client):
    r = client.get("/healthz")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok" and body["state_error"] is None


def test_query_without_round_is_409(client):
    _register(client, [{"serial": "ORD-1", "timeline": 1, "commit_end_lsn": "0/400000"}])
    r = client.get("/v1/reconciliation/commits")
    assert r.status_code == 409 and r.json()["detail"]["code"] == "no_active_round"


def test_get_unregistered_serial_404(client):
    _open_round(client)
    r = client.get("/v1/reconciliation/commits/NOPE")
    assert r.status_code == 404


# --------------------------------------------------------------------------
# Registration: accepted / duplicate / conflict / invalid
# --------------------------------------------------------------------------

def test_batch_register_mixed_results_and_conflict_status(client):
    _open_round(client)
    body = [
        {"serial": "ORD-1", "timeline": 3, "commit_end_lsn": "0/B50000"},
        {"serial": "ORD-2", "timeline": 1, "commit_end_lsn": "0/400000"},
        {"serial": "ORD-3", "timeline": 2, "commit_end_lsn": "0/B00000"},
    ]
    r = _register(client, body)
    assert r.status_code == 200
    data = r.json()
    assert data["accepted"] == ["ORD-1", "ORD-2", "ORD-3"]
    assert data["has_conflict"] is False

    # Same serial at the same position -> recorded once (duplicate, still 200).
    r = _register(client, [{"serial": "ORD-1", "timeline": 3, "commit_end_lsn": "0/B50000"}])
    assert r.status_code == 200 and r.json()["duplicates"] == ["ORD-1"]
    assert r.json()["results"][0]["receipt"]["commit_end_lsn"] == "0/B50000"

    # Same serial at a different position -> 409 conflict, original kept.
    r = _register(client, [{"serial": "ORD-1", "timeline": 3, "commit_end_lsn": "0/B99999"}])
    assert r.status_code == 409 and r.json()["has_conflict"] is True
    assert r.json()["conflicts"] == ["ORD-1"]
    got = client.get("/v1/reconciliation/commits/ORD-1").json()
    assert got["commit_end_lsn"] == "0/B50000"  # conflicting report refused


def test_invalid_items_422_but_valid_ones_stored(client):
    r = _register(client, [
        {"serial": " ", "timeline": 1, "commit_end_lsn": "0/400000"},
        {"serial": "ORD-BAD-LSN", "timeline": 1, "commit_end_lsn": "bogus"},
        {"serial": "ORD-GOOD", "timeline": 1, "commit_end_lsn": "0/400000"},
    ])
    assert r.status_code == 422
    data = r.json()
    assert set(data["invalid"]) == {" ", "ORD-BAD-LSN"}
    assert data["accepted"] == ["ORD-GOOD"]
    # valid item was persisted despite the invalid siblings
    assert client.app.state.store.get_receipt("ORD-GOOD") is not None
    assert client.app.state.store.get_receipt("ORD-BAD-LSN") is None


def test_empty_batch_rejected_by_schema(client):
    r = client.post("/v1/reconciliation/commits/register", json={"commits": []})
    assert r.status_code == 422


# --------------------------------------------------------------------------
# Rounds
# --------------------------------------------------------------------------

def test_open_round_validates_target_and_initial_position(client):
    r = _open_round(client, target=99)
    assert r.status_code == 404  # unknown target timeline

    # initial position off the target's ancestor path -> 400
    r = client.post("/v1/recovery-rounds", json={
        "target_timeline": 3,
        "initial": {"timeline": 2, "lsn": "0/B00000"},  # past the TLI2->TLI3 fork
    })
    assert r.status_code == 400 and r.json()["detail"]["code"] == "snapshot_error"

    r = _open_round(client)
    assert r.status_code == 201
    data = r.json()
    assert data["round_id"] == 1 and data["target_timeline"] == 3
    assert data["progress_version"] == 0
    assert data["initial_position"] == {"timeline": 2, "lsn": "0/700100"}
    assert {t["timeline"] for t in data["timeline_snapshot"]} == {1, 2, 3}


def test_round_snapshot_isolated_from_catalog_reload(client, tmp_path):
    r = _open_round(client)
    assert r.status_code == 201
    # Rewrite the live fork history on disk and reload the catalog.
    tl = tmp_path / "data" / "timelines.json"
    import json
    doc = json.loads(tl.read_text())
    for rec in doc["timelines"]:
        if rec["timeline"] == 2:
            rec["fork_lsn"] = "0/999999"
    tl.write_text(json.dumps(doc))
    assert client.post("/v1/reload").status_code == 200
    # The open round still judges against the snapshot taken at open time.
    _register(client, [{"serial": "ORD-D", "timeline": 2, "commit_end_lsn": "0/A00800"}])
    got = client.get("/v1/reconciliation/commits/ORD-D").json()
    # old snapshot fork is 0/A00800 -> commit at the fork is business review
    assert got["conclusion"] == "business_review"


# --------------------------------------------------------------------------
# Progress: forward-only on the target branch; late reports rejected
# --------------------------------------------------------------------------

def test_progress_forward_only_and_late_report(client):
    _open_round(client)
    r = client.post("/v1/recovery-rounds/1/progress",
                    json={"timeline": 2, "lsn": "0/900000"})
    assert r.status_code == 200 and r.json()["accepted_report"]["progress_version"] == 1

    # late/equal report -> 409
    r = client.post("/v1/recovery-rounds/1/progress",
                    json={"timeline": 2, "lsn": "0/900000"})
    assert r.status_code == 409 and r.json()["detail"]["code"] == "progress_rejected"

    # backward -> 409
    r = client.post("/v1/recovery-rounds/1/progress",
                    json={"timeline": 2, "lsn": "0/8FFFFF"})
    assert r.status_code == 409

    # off target branch (TLI2 at/past fork 0/A00800) -> 409
    r = client.post("/v1/recovery-rounds/1/progress",
                    json={"timeline": 2, "lsn": "0/A00800"})
    assert r.status_code == 409

    # valid cross-fork advance onto TLI3
    r = client.post("/v1/recovery-rounds/1/progress",
                    json={"timeline": 3, "lsn": "0/B00000"})
    assert r.status_code == 200 and r.json()["accepted_report"]["progress_version"] == 2
    active = client.get("/v1/recovery-rounds/active").json()
    assert active["replay_position"] == {"timeline": 3, "lsn": "0/B00000"}


def test_progress_on_retargeted_old_round_rejected(client):
    _open_round(client, target=3)
    _open_round(client, target=2, tli=2, lsn="0/700100")
    rounds = client.get("/v1/recovery-rounds").json()
    assert [x["round_id"] for x in rounds] == [1, 2]
    assert rounds[1]["active"] is True and rounds[0]["active"] is False
    r = client.post("/v1/recovery-rounds/1/progress",
                    json={"timeline": 2, "lsn": "0/900000"})
    assert r.status_code == 409
    r = client.post("/v1/recovery-rounds/2/progress",
                    json={"timeline": 2, "lsn": "0/900000"})
    assert r.status_code == 200


# --------------------------------------------------------------------------
# End-to-end classification across a fork
# --------------------------------------------------------------------------

def test_full_classification_lifecycle(client):
    _open_round(client)  # target TLI3, replay starts TLI2 0/700100
    _register(client, [
        {"serial": "ORD-T3-FAR", "timeline": 3, "commit_end_lsn": "0/B50000"},  # pending
        {"serial": "ORD-OLD", "timeline": 1, "commit_end_lsn": "0/400000"},     # recovered
        {"serial": "ORD-FORK", "timeline": 2, "commit_end_lsn": "0/A00800"},    # business
        {"serial": "ORD-SIDE", "timeline": 9, "commit_end_lsn": "0/100000"},    # business (side)
    ])
    page = client.get("/v1/reconciliation/commits").json()
    assert page["round_id"] == 1 and page["progress_version"] == 0
    assert page["replay_position"] == {"timeline": 2, "lsn": "0/700100"}
    by_serial = {i["serial"]: i for i in page["items"]}
    assert by_serial["ORD-T3-FAR"]["conclusion"] == "pending_replay"
    assert by_serial["ORD-OLD"]["conclusion"] == "recovered"
    assert by_serial["ORD-FORK"]["conclusion"] == "business_review"
    assert by_serial["ORD-FORK"]["reason"] == "ancestor_after_fork"
    assert by_serial["ORD-SIDE"]["reason"] == "side_branch"

    # filter + pagination
    review = client.get("/v1/reconciliation/commits",
                        params={"conclusion": "business_review"}).json()
    assert {i["serial"] for i in review["items"]} == {"ORD-FORK", "ORD-SIDE"}
    p1 = client.get("/v1/reconciliation/commits", params={"limit": 2, "offset": 0}).json()
    p2 = client.get("/v1/reconciliation/commits", params={"limit": 2, "offset": 2}).json()
    assert len(p1["items"]) == 2 and len(p2["items"]) == 2
    assert p1["total"] == p2["total"] == 4

    # every item annotates the round and replay position
    assert all(i["round_id"] == 1 for i in page["items"])

    # advance replay onto TLI3 up to the commit-end point
    client.post("/v1/recovery-rounds/1/progress",
                json={"timeline": 3, "lsn": "0/B50000"})
    got = client.get("/v1/reconciliation/commits/ORD-T3-FAR").json()
    assert got["conclusion"] == "recovered" and got["progress_version"] == 1


def test_stale_progress_version_rejected_then_fresh_query_works(client):
    _open_round(client)
    _register(client, [{"serial": "ORD-1", "timeline": 3, "commit_end_lsn": "0/B50000"}])
    ok = client.get("/v1/reconciliation/commits", params={"progress_version": 0})
    assert ok.status_code == 200
    client.post("/v1/recovery-rounds/1/progress",
                json={"timeline": 3, "lsn": "0/B50000"})
    stale = client.get("/v1/reconciliation/commits", params={"progress_version": 0})
    assert stale.status_code == 409
    detail = stale.json()["detail"]
    assert detail["code"] == "stale_progress"
    assert detail["current_progress_version"] == 1
    fresh = client.get("/v1/reconciliation/commits", params={"progress_version": 1})
    assert fresh.status_code == 200 and fresh.json()["progress_version"] == 1


def test_bad_conclusion_filter_422(client):
    _open_round(client)
    r = client.get("/v1/reconciliation/commits", params={"conclusion": "nope"})
    assert r.status_code == 422


# --------------------------------------------------------------------------
# Restart persistence
# --------------------------------------------------------------------------

def test_state_survives_application_restart(client):
    _open_round(client)
    _register(client, [
        {"serial": "ORD-1", "timeline": 3, "commit_end_lsn": "0/B50000"},
        {"serial": "ORD-2", "timeline": 2, "commit_end_lsn": "0/B00000"},
    ])
    client.post("/v1/recovery-rounds/1/progress",
                json={"timeline": 3, "lsn": "0/B50000"})

    # Simulate a process restart: a brand-new TestClient re-runs the lifespan
    # and reloads the same state file from disk.
    with TestClient(app) as restarted:
        active = restarted.get("/v1/recovery-rounds/active").json()
        assert active["round_id"] == 1 and active["progress_version"] == 1
        assert active["replay_position"] == {"timeline": 3, "lsn": "0/B50000"}
        page = restarted.get("/v1/reconciliation/commits").json()
        by_serial = {i["serial"]: i for i in page["items"]}
        assert by_serial["ORD-1"]["conclusion"] == "recovered"
        assert by_serial["ORD-2"]["conclusion"] == "business_review"
        # receipts are still deduped after restart
        r = restarted.post("/v1/reconciliation/commits/register", json={"commits": [
            {"serial": "ORD-1", "timeline": 3, "commit_end_lsn": "0/B50000"}]})
        assert r.status_code == 200 and r.json()["duplicates"] == ["ORD-1"]
