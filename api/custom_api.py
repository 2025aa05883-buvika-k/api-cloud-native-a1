"""
API ACCESS + TESTING (assignment 3.1 - 3.3)  -  APPROACH B: OUR OWN (CUSTOM) API

A FastAPI service with one entry point for the whole application. It exposes
  * /pipeline/*  the Prefect application details (flow, deployment, runs, logs), retrieved live
                 through Prefect's built-in REST API (the same calls as approach A, api/prefect_api.py)
  * /eda/*, /dataset, /preprocessing, /preprocess  what OUR pipeline produces: the pre-processing and
                 exploratory analysis (EDA) results of the latest run, and the pre-processing itself
                 as a service

Every pipeline run saves its results to reports/pipeline_results.json (results_store.py); the EDA
endpoints read that file, so they always serve the output of the most recent scheduled run. They need
no Prefect access; only /pipeline/* needs the Prefect credentials (PREFECT_API_KEY / PREFECT_API_URL
in .env, or `prefect cloud login`).

Run:      python api/custom_api.py            -> http://127.0.0.1:8000
Docs UI:  http://127.0.0.1:8000/docs          (interactive Swagger page - good for screenshots)
Needs:    at least one pipeline run on this machine (python pipeline.py, or python deploy.py);
          /pipeline/* also needs a deployed flow on your Prefect workspace (python deploy.py).
Auth:     optional. Set CUSTOM_API_KEY in .env and send it as header  X-API-Key: <value>
          (/health stays open). Unset = no auth, easiest for the demo.

Endpoints                              Returns
  GET  /health                         service status, last pipeline update
  GET  /pipeline/status                flow, deployment + schedule, total runs, recent runs by state   (3.1, 3.2)
  GET  /pipeline/flow                  flow id, name, created                                        (3.1)
  GET  /pipeline/deployment            deployment name, status, schedule, tags, entrypoint           (3.1)
  GET  /pipeline/runs?limit=5          total runs + latest runs with state and duration              (3.1)
  GET  /pipeline/runs/{run_id}/logs    log lines of one run                                          (1.5)
  GET  /eda/summary                    key findings of the analysis in one call
  GET  /dataset                        shape, column types, missing values, summary statistics   (1.2, 1.3)
  GET  /preprocessing                  imputation done + min-max ranges used for normalization  (1.3)
  GET  /eda/correlation[?feature=]     Pearson matrix, strongest pairs, or one feature's row     (1.4)
  GET  /eda/categorical                chi-square + Cramer's V of each categorical feature vs target
  GET  /eda/numeric                    ANOVA + group means of each numeric feature vs target
  GET  /eda/bins[?feature=]            equal-width bin edges and counts                          (1.4)
  GET  /eda/feature-importance         top-N features (?top=10&method=impurity|permutation)      (1.4)
  POST /preprocess                     a raw player record -> scaled + one-hot features, exactly as
                                       the pipeline prepares them (the data-preparation counterpart
                                       of a model's /predict)
  GET  /charts, /charts/{file}         list / download the chart PNGs saved by the pipeline
Errors: 401 bad/missing key, 404 no results yet / unknown feature, chart or run, 422 invalid input,
        502 Prefect unreachable or rejected the key, 503 Prefect API not configured.
"""
import os
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import requests
import uvicorn
from fastapi import Body, Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import config  # noqa: E402
import prefect_api  # noqa: E402  (approach A helper: Prefect REST requests)
import results_store  # noqa: E402

app = FastAPI(
    title="Player engagement pipeline API (custom)",
    description="One entry point for the player-engagement data pipeline: the Prefect application details "
                "(flow, deployment, runs, logs), the pre-processing and EDA results, and the same "
                "pre-processing applied to new player records.",
    version="3.0",
)

EXAMPLE_PLAYER = {"Age": 29, "Gender": "Female", "Location": "USA", "GameGenre": "Strategy",
                  "PlayTimeHours": 5.5, "InGamePurchases": 0, "GameDifficulty": "Medium",
                  "SessionsPerWeek": 5, "AvgSessionDurationMinutes": 144, "PlayerLevel": 11,
                  "AchievementsUnlocked": 10}


def require_key(x_api_key: str | None = Header(default=None)) -> None:
    expected = os.getenv("CUSTOM_API_KEY", "")
    if expected and x_api_key != expected:
        raise HTTPException(status_code=401, detail="Missing or invalid X-API-Key header")


protected = [Depends(require_key)]


def _all_results() -> dict:
    results = results_store.load_results()
    if results is None:
        raise HTTPException(404, "No pipeline results yet. Run `python pipeline.py` (or let a scheduled "
                                 "run finish) and try again.")
    return results


def section(name: str) -> dict:
    results = _all_results()
    if name not in results:
        raise HTTPException(404, f"Results for {name!r} are not available yet (the stage has not run).")
    return results[name]


def prefect(method: str, path: str, body: dict | None = None):
    """Call Prefect's built-in REST API; failures become clean HTTP errors."""
    if not prefect_api.API_URL:
        raise HTTPException(503, "Prefect API is not configured (set PREFECT_API_URL / PREFECT_API_KEY in "
                                 ".env, or run `prefect cloud login`).")
    try:
        status, payload = prefect_api.request(method, path, body)
    except requests.RequestException as exc:
        raise HTTPException(502, f"Could not reach the Prefect API: {type(exc).__name__}") from exc
    if status == 404:
        raise HTTPException(404, "Not found in Prefect")
    if status in (401, 403):
        raise HTTPException(502, "Prefect rejected our credentials (check PREFECT_API_KEY)")
    if status >= 400:
        raise HTTPException(502, f"Prefect API returned {status}")
    return payload


def find_flow() -> dict:
    found = prefect("POST", "/flows/filter", {"flows": {"name": {"any_": [config.FLOW_NAME]}}, "limit": 1})
    if not found:
        raise HTTPException(404, f"Flow {config.FLOW_NAME!r} is not registered yet. Run deploy.py first.")
    return found[0]


def flow_view(flow: dict) -> dict:
    return {"id": flow["id"], "name": flow["name"], "created": flow.get("created"), "updated": flow.get("updated")}


def deployment_view(flow_id: str) -> dict:
    found = prefect("POST", "/deployments/filter", {"flows": {"id": {"any_": [flow_id]}}, "limit": 5})
    dep = next((d for d in found if d.get("name") == config.DEPLOYMENT_NAME), found[0] if found else None)
    if not dep:
        raise HTTPException(404, "No deployment found. Start `python deploy.py` first.")
    return {"id": dep["id"], "name": dep["name"], "status": dep.get("status"), "paused": dep.get("paused"),
            "schedule": prefect_api.schedule_text(dep), "tags": dep.get("tags"),
            "entrypoint": dep.get("entrypoint"), "work_pool": dep.get("work_pool_name")}


def run_view(run: dict) -> dict:
    state = run.get("state") or {}
    return {"id": run["id"], "name": run["name"], "state": state.get("name"), "state_type": state.get("type"),
            "start_time": run.get("start_time"), "duration_seconds": run.get("total_run_time")}


def recent_runs(flow_id: str, limit: int) -> list:
    return prefect("POST", "/flow_runs/filter",
                   {**prefect_api.runs_filter(flow_id), "sort": "START_TIME_DESC", "limit": limit})


def total_runs(flow_id: str) -> int:
    return prefect("POST", "/flow_runs/count", prefect_api.runs_filter(flow_id))


@app.get("/pipeline/flow", dependencies=protected)
def pipeline_flow():
    return flow_view(find_flow())


@app.get("/pipeline/deployment", dependencies=protected)
def pipeline_deployment():
    return deployment_view(find_flow()["id"])


@app.get("/pipeline/runs", dependencies=protected)
def pipeline_runs(limit: int = Query(5, ge=1, le=50)):
    flow_id = find_flow()["id"]
    return {"total_runs": total_runs(flow_id), "runs": [run_view(r) for r in recent_runs(flow_id, limit)],
            "note": "finished or running runs only; future scheduled runs are excluded"}


@app.get("/pipeline/runs/{run_id}/logs", dependencies=protected)
def pipeline_run_logs(run_id: UUID, limit: int = Query(100, ge=1, le=500)):
    prefect("GET", f"/flow_runs/{run_id}")  # 404 if the run does not exist
    logs = prefect("POST", "/logs/filter", {"logs": {"flow_run_id": {"any_": [str(run_id)]}},
                                            "sort": "TIMESTAMP_ASC", "limit": limit})
    return {"run_id": str(run_id), "count": len(logs),
            "logs": [{"time": x.get("timestamp"), "level": x.get("level"), "message": x.get("message")}
                     for x in logs]}


@app.get("/pipeline/status", dependencies=protected)
def pipeline_status():
    """Prefect application details in one call: flow, deployment, run totals, latest run."""
    flow_ = find_flow()
    latest = recent_runs(flow_["id"], 20)
    states = Counter((r.get("state") or {}).get("name", "Unknown") for r in latest)
    stamps = [s["updated_at"] for s in (results_store.load_results() or {}).values() if "updated_at" in s]
    return {"flow": flow_view(flow_), "deployment": deployment_view(flow_["id"]),
            "total_runs": total_runs(flow_["id"]), "last_20_runs_by_state": dict(states),
            "latest_run": run_view(latest[0]) if latest else None,
            "last_results_update": max(stamps) if stamps else None}


@app.get("/health")
def health():
    results = results_store.load_results() or {}
    stamps = [s["updated_at"] for s in results.values() if isinstance(s, dict) and "updated_at" in s]
    return {"status": "ok", "service": "player-engagement-pipeline-api",
            "results_available": bool(results), "sections": list(results),
            "last_pipeline_update": max(stamps) if stamps else None,
            "prefect_configured": bool(prefect_api.API_URL),
            "auth_required": bool(os.getenv("CUSTOM_API_KEY"))}


@app.get("/dataset", dependencies=protected)
def dataset():
    return section("dataset")


@app.get("/preprocessing", dependencies=protected)
def preprocessing():
    return {"imputation": section("imputation"), "normalization": section("normalization")}


@app.get("/eda/correlation", dependencies=protected)
def correlation(feature: str | None = Query(None, description="Return only this feature's correlations")):
    data = section("correlation")
    if feature is None:
        return data
    if feature not in data["matrix"]:
        raise HTTPException(404, f"Unknown feature {feature!r}. Known: {list(data['matrix'])}")
    row = {other: r for other, r in data["matrix"][feature].items() if other != feature}
    return {"feature": feature, "method": data["method"],
            "correlations": dict(sorted(row.items(), key=lambda kv: abs(kv[1] or 0), reverse=True))}


@app.get("/eda/categorical", dependencies=protected)
def categorical():
    return section("chi_square")


@app.get("/eda/numeric", dependencies=protected)
def numeric():
    return section("anova")


@app.get("/eda/bins", dependencies=protected)
def bins(feature: str | None = Query(None, description="Return only this feature's bins")):
    data = section("binning")
    if feature is None:
        return data
    if feature not in data["features"]:
        raise HTTPException(404, f"Unknown feature {feature!r}. Known: {list(data['features'])}")
    return {"feature": feature, "method": data["method"], "bins": data["features"][feature]}


@app.get("/eda/feature-importance", dependencies=protected)
def feature_importance(top: int = Query(10, ge=1, le=50),
                       method: Literal["impurity", "permutation"] = "impurity"):
    data = section("feature_importance")
    ranked = sorted(data[method].items(), key=lambda kv: kv[1], reverse=True)[:top]
    return {"model": data["model"], "method": method, "test_accuracy": data["test_accuracy"],
            "majority_baseline": data["majority_baseline"],
            "top_features": [{"feature": name, "importance": value} for name, value in ranked]}


@app.get("/eda/summary", dependencies=protected)
def summary():
    """The key findings of the latest run in one response."""
    results = _all_results()
    first = lambda name, key: (results.get(name, {}).get(key) or [None])[0]
    dataset_ = results.get("dataset", {})
    importance = results.get("feature_importance", {})
    top_features = list(importance.get("impurity", {}))[:3]
    stamps = [s["updated_at"] for s in results.values() if "updated_at" in s]
    return {
        "rows": dataset_.get("rows"), "columns": dataset_.get("columns"), "target": dataset_.get("target"),
        "missing_values": sum((dataset_.get("missing_values") or {}).values()),
        "strongest_correlation": first("correlation", "strongest_pairs"),
        "most_associated_categorical_feature": first("chi_square", "results"),
        "most_associated_numeric_feature": first("anova", "results"),
        "top_features_by_importance": top_features,
        "model_test_accuracy": importance.get("test_accuracy"),
        "majority_class_baseline": importance.get("majority_baseline"),
        "charts_saved": len(_charts()),
        "last_pipeline_update": max(stamps) if stamps else None,
    }


@app.post("/preprocess", dependencies=protected)
def preprocess(player: dict[str, Any] = Body(..., examples=[EXAMPLE_PLAYER])):
    """Apply the pipeline's pre-processing to one raw player record.

    Numeric features are min-max scaled with the ranges found on the full dataset; categorical
    features are one-hot encoded with the same columns the feature-importance model was trained on."""
    ranges = section("normalization")["feature_ranges"]
    encoding = section("encoding")
    levels, columns = encoding["categorical_levels"], encoding["feature_columns"]

    expected = list(ranges) + list(levels)
    problems = []
    if missing := [c for c in expected if c not in player]:
        problems.append(f"missing fields: {missing}")
    if unknown := [c for c in player if c not in expected]:
        problems.append(f"unknown fields: {unknown}")

    values, out_of_range = {}, []
    for column, span in ranges.items():
        if column not in player:
            continue
        raw = player[column]
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            problems.append(f"{column} must be a number")
            continue
        low, high = span["raw_min"], span["raw_max"]
        values[column] = 0.0 if high == low else (raw - low) / (high - low)
        if not low <= raw <= high:
            out_of_range.append(f"{column}={raw} is outside the range seen in the data ({low:g} to {high:g})")
    for column, allowed in levels.items():
        if column not in player:
            continue
        if str(player[column]) not in allowed:
            problems.append(f"{column} must be one of {allowed}")
            continue
        for level in allowed:
            values[f"{column}_{level}"] = int(str(player[column]) == level)
    if problems:
        raise HTTPException(422, detail=problems)

    return {"input": player, "preprocessed": {c: values[c] for c in columns if c in values},
            "warnings": out_of_range}


def _charts() -> list[Path]:
    return sorted(config.REPORTS_DIR.glob("*.png"))


@app.get("/charts", dependencies=protected)
def charts():
    return {"count": len(_charts()), "files": [p.name for p in _charts()]}


@app.get("/charts/{name}", dependencies=protected)
def chart_file(name: str):
    match = next((p for p in _charts() if p.name == name), None)  # only files we listed: no path tricks
    if not match:
        raise HTTPException(404, f"No chart named {name!r}")
    return FileResponse(match, media_type="image/png")


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("CUSTOM_API_PORT", "8000")))
