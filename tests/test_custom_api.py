"""Custom API (api/custom_api.py): serves the pipeline's EDA / pre-processing results."""
import json
import sys
from pathlib import Path

import pytest
import requests
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
import custom_api  # noqa: E402
import prefect_api  # noqa: E402

import config  # noqa: E402

TARGET = "EngagementLevel"


@pytest.fixture
def client(pipeline_results, monkeypatch):
    monkeypatch.setattr(config, "REPORTS_DIR", pipeline_results[0])
    monkeypatch.delenv("CUSTOM_API_KEY", raising=False)
    return TestClient(custom_api.app)


@pytest.fixture
def empty_client(monkeypatch):
    """Pipeline has not run: the (autouse) temporary reports folder is empty."""
    monkeypatch.delenv("CUSTOM_API_KEY", raising=False)
    return TestClient(custom_api.app)


def test_results_endpoints_serve_the_pipeline_output(client):
    dataset = client.get("/dataset").json()
    assert dataset["rows"] == 600 and dataset["columns"] == 12 and dataset["target"] == TARGET
    assert dataset["missing_values"]["Age"] == 0 and "SessionsPerWeek" in dataset["numeric_summary"]

    prep = client.get("/preprocessing").json()
    assert prep["imputation"]["missing_after"] == 0
    assert prep["normalization"]["feature_ranges"]["Age"]["raw_min"] >= 15

    corr = client.get("/eda/correlation").json()
    pair = corr["strongest_pairs"][0]
    assert {pair["feature_1"], pair["feature_2"]} == {"SessionsPerWeek", TARGET}
    one = client.get("/eda/correlation?feature=SessionsPerWeek").json()
    assert list(one["correlations"])[0] == TARGET

    chi = client.get("/eda/categorical").json()["results"]
    assert {"Gender", "Location", "GameGenre", "GameDifficulty", "InGamePurchases", "SessionsPerWeek_bin"} \
        <= {r["feature"] for r in chi}
    anova = client.get("/eda/numeric").json()
    assert anova["results"][0]["feature"] == "SessionsPerWeek" and "Low" in anova["group_means"]

    bins = client.get("/eda/bins?feature=Age").json()["bins"]
    assert len(bins) == 4 and sum(b["count"] for b in bins) == 600

    top = client.get("/eda/feature-importance?top=3").json()
    values = [f["importance"] for f in top["top_features"]]
    assert len(values) == 3 and values == sorted(values, reverse=True)
    assert top["top_features"][0]["feature"] in {"SessionsPerWeek", "AvgSessionDurationMinutes"}


def test_summary_gives_the_key_findings_in_one_call(client):
    body = client.get("/eda/summary").json()
    assert body["rows"] == 600 and body["missing_values"] == 0
    assert body["strongest_correlation"]["r"] > 0.5
    assert body["most_associated_categorical_feature"]["feature"]
    assert body["most_associated_numeric_feature"]["feature"] == "SessionsPerWeek"
    assert len(body["top_features_by_importance"]) == 3
    assert body["model_test_accuracy"] > body["majority_class_baseline"]
    assert body["charts_saved"] >= 6 and body["last_pipeline_update"]


def test_preprocess_matches_what_the_pipeline_produced(client, pipeline_results):
    """The API applies exactly the same scaling + encoding as the pipeline does to the whole dataset."""
    _, raw, encoded = pipeline_results
    for row in (0, 5, 123):
        player = json.loads(raw.drop(columns=[TARGET]).iloc[[row]].to_json(orient="records",
                                                                          double_precision=15))[0]
        response = client.post("/preprocess", json=player)
        assert response.status_code == 200
        result = response.json()["preprocessed"]
        expected = encoded.drop(columns=[TARGET]).iloc[row]
        assert list(result) == list(expected.index)  # same columns, same order
        for column, value in expected.items():
            assert result[column] == pytest.approx(float(value), abs=1e-9), column


def test_preprocess_rejects_bad_input_with_422(client):
    good = dict(custom_api.EXAMPLE_PLAYER)
    assert client.post("/preprocess", json=good).status_code == 200
    assert client.post("/preprocess", json={k: v for k, v in good.items() if k != "Age"}).status_code == 422
    assert client.post("/preprocess", json={**good, "Gender": "Robot"}).status_code == 422
    assert client.post("/preprocess", json={**good, "Age": "twenty"}).status_code == 422
    assert client.post("/preprocess", json={**good, "Nickname": "x"}).status_code == 422
    assert client.post("/preprocess", json=[1, 2]).status_code == 422


def test_preprocess_warns_about_values_outside_the_training_range(client):
    response = client.post("/preprocess", json={**custom_api.EXAMPLE_PLAYER, "Age": 90})
    assert response.status_code == 200 and "Age=90" in response.json()["warnings"][0]
    assert response.json()["preprocessed"]["Age"] > 1


def test_error_codes(client):
    assert client.get("/eda/correlation?feature=Nope").status_code == 404
    assert client.get("/eda/bins?feature=Nope").status_code == 404
    assert client.get("/eda/feature-importance?top=0").status_code == 422
    assert client.get("/eda/feature-importance?method=magic").status_code == 422
    assert client.get("/charts/does-not-exist.png").status_code == 404


def test_before_the_first_pipeline_run(empty_client):
    health = empty_client.get("/health").json()
    assert health["status"] == "ok" and health["results_available"] is False
    for path in ("/dataset", "/eda/summary", "/eda/categorical"):
        response = empty_client.get(path)
        assert response.status_code == 404 and "pipeline" in response.json()["detail"].lower()
    assert empty_client.post("/preprocess", json=custom_api.EXAMPLE_PLAYER).status_code == 404


def test_api_key_is_enforced_when_configured(client, monkeypatch):
    monkeypatch.setenv("CUSTOM_API_KEY", "secret")
    assert client.get("/health").status_code == 200  # health stays open
    assert client.get("/dataset").status_code == 401
    assert client.post("/preprocess", json=custom_api.EXAMPLE_PLAYER).status_code == 401
    assert client.get("/dataset", headers={"X-API-Key": "wrong"}).status_code == 401
    assert client.get("/dataset", headers={"X-API-Key": "secret"}).status_code == 200


def test_charts_are_listed_and_served(client):
    listing = client.get("/charts").json()
    assert "feature_importance.png" in listing["files"]
    image = client.get("/charts/feature_importance.png")
    assert image.status_code == 200 and image.headers["content-type"] == "image/png"
    assert client.get("/charts/..%2Fpipeline_results.json").status_code == 404  # no path traversal


# ---------------------------------------------------------------- /pipeline/* (Prefect, faked)
FLOW = {"id": "f-1", "name": "api-cloud-native-a1-pipeline", "created": "2026-12-05T10:00:00Z"}
DEPLOYMENT = {"id": "d-1", "name": "every-2-min", "status": "READY", "paused": False,
              "tags": ["assignment-1"], "entrypoint": "pipeline.py:ds_pipeline",
              "schedules": [{"schedule": {"interval": 120.0}, "active": True}]}
RUN = {"id": "11111111-1111-1111-1111-111111111111", "name": "cherry-bat",
       "state": {"name": "Completed", "type": "COMPLETED"}, "start_time": "2026-12-05T10:02:00Z",
       "total_run_time": 17.5}


def fake_prefect(method, path, body=None, key=None):
    if path == "/flows/filter":
        return 200, [FLOW]
    if path == "/deployments/filter":
        return 200, [DEPLOYMENT]
    if path == "/flow_runs/filter":
        return 200, [RUN]
    if path == "/flow_runs/count":
        return 200, 42
    if path == f"/flow_runs/{RUN['id']}":
        return 200, RUN
    if path == "/logs/filter":
        return 200, [{"timestamp": "t", "level": 20, "message": "Pipeline started"}]
    return 404, {}


@pytest.fixture
def prefect_client(monkeypatch):
    monkeypatch.setattr(prefect_api, "API_URL", "http://prefect.test/api")
    monkeypatch.setattr(prefect_api, "request", fake_prefect)
    monkeypatch.delenv("CUSTOM_API_KEY", raising=False)
    return TestClient(custom_api.app)


def test_pipeline_endpoints_return_the_prefect_details(prefect_client):
    assert prefect_client.get("/pipeline/flow").json()["name"] == "api-cloud-native-a1-pipeline"
    deployment = prefect_client.get("/pipeline/deployment").json()
    assert deployment["schedule"] == "every 120 seconds" and deployment["status"] == "READY"
    runs = prefect_client.get("/pipeline/runs?limit=3").json()
    assert runs["total_runs"] == 42 and runs["runs"][0]["state"] == "Completed"
    assert runs["runs"][0]["duration_seconds"] == 17.5
    logs = prefect_client.get(f"/pipeline/runs/{RUN['id']}/logs").json()
    assert logs["count"] == 1 and logs["logs"][0]["message"] == "Pipeline started"


def test_pipeline_status_gives_at_least_four_details(prefect_client):
    body = prefect_client.get("/pipeline/status").json()
    assert {"flow", "deployment", "total_runs", "last_20_runs_by_state", "latest_run"} <= body.keys()
    assert body["last_20_runs_by_state"] == {"Completed": 1}


def test_pipeline_error_codes(prefect_client):
    assert prefect_client.get("/pipeline/runs/00000000-0000-0000-0000-000000000000/logs").status_code == 404
    assert prefect_client.get("/pipeline/runs/not-a-uuid/logs").status_code == 422
    assert prefect_client.get("/pipeline/runs?limit=0").status_code == 422


def test_prefect_problems_become_clean_http_errors(prefect_client, monkeypatch):
    monkeypatch.setattr(prefect_api, "request", lambda *a, **k: (401, {}))
    assert prefect_client.get("/pipeline/flow").status_code == 502  # Prefect rejected our key

    def unreachable(*args, **kwargs):
        raise requests.ConnectionError

    monkeypatch.setattr(prefect_api, "request", unreachable)
    assert prefect_client.get("/pipeline/flow").status_code == 502
    monkeypatch.setattr(prefect_api, "API_URL", "")
    assert prefect_client.get("/pipeline/flow").status_code == 503


def test_eda_endpoints_work_without_prefect_access(client, monkeypatch):
    """Only /pipeline/* needs Prefect; the EDA results are served from the saved pipeline output."""
    monkeypatch.setattr(prefect_api, "API_URL", "")
    assert client.get("/pipeline/status").status_code == 503
    assert client.get("/eda/summary").status_code == 200
    assert client.post("/preprocess", json=custom_api.EXAMPLE_PLAYER).status_code == 200
    health = client.get("/health").json()
    assert health["status"] == "ok" and health["prefect_configured"] is False


def test_pipeline_endpoints_need_the_api_key_when_configured(prefect_client, monkeypatch):
    monkeypatch.setenv("CUSTOM_API_KEY", "secret")
    assert prefect_client.get("/pipeline/status").status_code == 401
    assert prefect_client.get("/pipeline/status", headers={"X-API-Key": "secret"}).status_code == 200
