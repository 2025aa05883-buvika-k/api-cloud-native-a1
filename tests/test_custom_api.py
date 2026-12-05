"""Custom API (api/custom_api.py): endpoints, auth and error codes, with Prefect faked out."""
import sys
from pathlib import Path

import pytest
import requests
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
import custom_api  # noqa: E402
import prefect_api  # noqa: E402

FLOW = {"id": "f-1", "name": "api-cloud-native-a1-pipeline", "created": "2026-12-05T10:00:00Z"}
DEPLOYMENT = {"id": "d-1", "name": "every-2-min", "status": "READY", "paused": False,
              "tags": ["assignment-1"], "entrypoint": "pipeline.py:ds_pipeline",
              "schedules": [{"schedule": {"interval": 120.0}, "active": True}]}
RUN = {"id": "11111111-1111-1111-1111-111111111111", "name": "cherry-bat", "tags": ["auto-scheduled"],
       "state": {"name": "Completed", "type": "COMPLETED"}, "start_time": "2026-12-05T10:02:00Z",
       "total_run_time": 17.5}
KNOWN_RUN = RUN["id"]


def fake_prefect(method, path, body=None, key=None):
    if path == "/flows/filter":
        return 200, [FLOW]
    if path == "/deployments/filter":
        return 200, [DEPLOYMENT]
    if path == "/flow_runs/filter":
        return 200, [RUN]
    if path == "/flow_runs/count":
        return 200, 42
    if path == f"/flow_runs/{KNOWN_RUN}":
        return 200, RUN
    if path.startswith("/flow_runs/"):
        return 404, {"detail": "not found"}
    if path == "/logs/filter":
        return 200, [{"timestamp": "t", "level": 20, "message": "Pipeline started"}]
    return 404, {}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(prefect_api, "API_URL", "http://prefect.test/api")
    monkeypatch.setattr(prefect_api, "request", fake_prefect)
    monkeypatch.delenv("CUSTOM_API_KEY", raising=False)
    return TestClient(custom_api.app)


def test_core_endpoints_return_pipeline_details(client):
    assert client.get("/health").json()["status"] == "ok"
    assert client.get("/flow").json()["name"] == "api-cloud-native-a1-pipeline"
    dep = client.get("/deployment").json()
    assert dep["schedule"] == "every 120 seconds" and dep["status"] == "READY"
    runs = client.get("/runs?limit=3").json()
    assert runs[0]["state"] == "Completed" and runs[0]["duration_seconds"] == 17.5
    assert client.get("/runs/count").json()["total_runs"] == 42
    logs = client.get(f"/runs/{KNOWN_RUN}/logs").json()
    assert logs["count"] == 1 and logs["logs"][0]["message"] == "Pipeline started"


def test_summary_combines_at_least_four_details(client):
    body = client.get("/summary").json()
    assert {"flow", "deployment", "total_runs", "last_20_runs_by_state", "latest_run"} <= body.keys()


def test_error_codes(client):
    assert client.get("/runs/00000000-0000-0000-0000-000000000000/logs").status_code == 404
    assert client.get("/runs/not-a-uuid/logs").status_code == 422
    assert client.get("/runs?limit=0").status_code == 422
    assert client.get("/reports/does-not-exist.png").status_code == 404


def test_api_key_is_enforced_when_configured(client, monkeypatch):
    monkeypatch.setenv("CUSTOM_API_KEY", "secret")
    assert client.get("/health").status_code == 200  # health stays open
    assert client.get("/flow").status_code == 401
    assert client.get("/flow", headers={"X-API-Key": "wrong"}).status_code == 401
    assert client.get("/flow", headers={"X-API-Key": "secret"}).status_code == 200


def test_prefect_problems_become_clean_http_errors(client, monkeypatch):
    monkeypatch.setattr(prefect_api, "request", lambda *a, **k: (401, {}))
    assert client.get("/flow").status_code == 502  # Prefect rejected our key
    def unreachable(*a, **k):
        raise requests.ConnectionError
    monkeypatch.setattr(prefect_api, "request", unreachable)
    assert client.get("/flow").status_code == 502
    monkeypatch.setattr(prefect_api, "API_URL", "")
    assert client.get("/flow").status_code == 503
    assert client.get("/health").status_code == 200  # still up without Prefect


def test_charts_are_listed_and_served(client):
    import config
    (config.REPORTS_DIR / "demo.png").write_bytes(b"\x89PNG fake")
    assert client.get("/reports").json()["files"] == ["demo.png"]
    assert client.get("/reports/demo.png").status_code == 200
    assert client.get("/reports/..%2Fsecret.txt").status_code == 404  # no path traversal
