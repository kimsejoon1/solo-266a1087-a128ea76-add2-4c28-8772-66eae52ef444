"""API-level tests using FastAPI's TestClient against a temp dataset."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import app
from tests.test_verifier import build_dataset


@pytest.fixture()
def client(tmp_path, monkeypatch):
    data_dir = build_dataset(tmp_path, corrupt_a={0x700000}, drop={0xC00000})
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    with TestClient(app) as c:
        yield c


def test_healthz(client):
    r = client.get("/healthz")
    assert r.status_code == 200 and r.json()["status"] == "ok"


def test_catalog_summary(client):
    r = client.get("/v1/catalog")
    assert r.status_code == 200
    body = r.json()
    assert body["wal_segment_size"] == 0x100000
    assert [a["archive_id"] for a in body["archives"]] == ["archive_a", "archive_b"]
    assert any(b["id"] == "bb-t3-unverified" and not b["verified"]
               for b in body["base_backups"])


def test_recovery_check_reachable_cross_fork(client):
    r = client.post("/v1/recovery-check", json={"target_timeline": 3, "target_lsn": "0/B80000"})
    assert r.status_code == 200
    body = r.json()
    assert body["reachable"] is True
    assert body["base_backup"]["id"] == "bb-t2"
    assert body["verified_position"] == {"timeline": 3, "lsn": "0/C00000"}
    assert [s["order"] for s in body["segments"]] == list(range(1, len(body["segments"]) + 1))
    # corrupt copy in archive_a was skipped, archive_b's copy used
    assert any(s["reason"] == "sha256_mismatch" for s in body["skipped_copies"])
    assert body["total_bytes_read"] == sum(body["archives_bytes_read"].values())
    assert body["break_point"] is None


def test_recovery_check_missing_segment(client):
    r = client.post("/v1/recovery-check", json={"target_timeline": 3, "target_lsn": "0/C80000"})
    assert r.status_code == 200
    body = r.json()
    assert body["reachable"] is False
    assert body["break_point"]["reason"] == "segment_not_found"
    assert body["break_point"]["timeline"] == 3
    assert body["break_point"]["lsn"] == "0/C00000"


def test_recovery_check_unknown_timeline(client):
    r = client.post("/v1/recovery-check", json={"target_timeline": 9, "target_lsn": "0/100000"})
    assert r.status_code == 404


def test_recovery_check_bad_lsn(client):
    r = client.post("/v1/recovery-check", json={"target_timeline": 3, "target_lsn": "bogus"})
    assert r.status_code == 422
