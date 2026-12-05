"""
API ACCESS + TESTING (assignment 3.1 - 3.3)  -  APPROACH B: OUR OWN (CUSTOM) API

A small FastAPI service that exposes the pipeline's key details through endpoints we designed.
It reads Prefect through the same REST API as api/prefect_api.py (so it always shows the live
deployment) and also serves the charts the pipeline writes to reports/.

Run:      python api/custom_api.py            -> http://127.0.0.1:8000
Docs UI:  http://127.0.0.1:8000/docs          (interactive Swagger page - good for screenshots)
Auth:     optional. Set CUSTOM_API_KEY in .env and send it as header  X-API-Key: <value>
          (/health stays open). Unset = no auth, easiest for the demo.

Endpoints (all GET)                       Returns
  /health                                 service status (no Prefect call)
  /flow                                   flow name, id, created
  /deployment                             deployment name, schedule, tags, status, paused
  /runs?limit=5                           latest runs: name, state, start time, duration
  /runs/count                             total number of runs
  /runs/{run_id}/logs                     log lines of one run
  /summary                                flow + deployment + counts of the last 20 runs in one call
  /reports, /reports/{file}               list / download the chart PNGs from the latest run
Errors: 401 bad/missing key, 404 unknown run or file, 422 invalid input, 502 Prefect unreachable,
        503 Prefect API not configured.
"""
import os
import sys
from collections import Counter
from pathlib import Path
from uuid import UUID

import requests
import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse

sys.path.insert(0, str(Path(__file__).resolve().parent))
import prefect_api  # noqa: E402  (our built-in-API helper, also loads .env)
import config  # noqa: E402

app = FastAPI(
    title="Pipeline details API (custom)",
    description="Custom API over the Prefect Cloud data pipeline: flow, deployment, runs, logs, charts.",
    version="1.0",
)


def require_key(x_api_key: str | None = Header(default=None)) -> None:
    expected = os.getenv("CUSTOM_API_KEY", "")
    if expected and x_api_key != expected:
        raise HTTPException(status_code=401, detail="Missing or invalid X-API-Key header")


protected = [Depends(require_key)]


def prefect(method: str, path: str, body: dict | None = None):
    """Call Prefect's REST API and translate failures into clean HTTP errors."""
    if not prefect_api.API_URL:
        raise HTTPException(503, "Prefect API is not configured (set PREFECT_API_URL / PREFECT_API_KEY in .env)")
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
        raise HTTPException(404, f"Flow {config.FLOW_NAME!r} has not been registered yet. Run deploy.py first.")
    return found[0]


def run_view(run: dict) -> dict:
    state = run.get("state") or {}
    return {"id": run["id"], "name": run["name"], "state": state.get("name"), "state_type": state.get("type"),
            "start_time": run.get("start_time"), "duration_seconds": run.get("total_run_time"),
            "auto_scheduled": "auto-scheduled" in (run.get("tags") or [])}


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


def recent_runs(flow_id: str, limit: int) -> list:
    return prefect("POST", "/flow_runs/filter",
                   {**prefect_api.runs_filter(flow_id), "sort": "START_TIME_DESC", "limit": limit})


@app.get("/health")
def health():
    return {"status": "ok", "service": "pipeline-details-api", "prefect_configured": bool(prefect_api.API_URL),
            "auth_required": bool(os.getenv("CUSTOM_API_KEY"))}


@app.get("/flow", dependencies=protected)
def flow():
    return flow_view(find_flow())


@app.get("/deployment", dependencies=protected)
def deployment():
    return deployment_view(find_flow()["id"])


@app.get("/runs", dependencies=protected)
def runs(limit: int = Query(5, ge=1, le=50)):
    return [run_view(r) for r in recent_runs(find_flow()["id"], limit)]


@app.get("/runs/count", dependencies=protected)
def runs_count():
    total = prefect("POST", "/flow_runs/count", prefect_api.runs_filter(find_flow()["id"]))
    return {"flow": config.FLOW_NAME, "total_runs": total, "note": "excludes future scheduled runs"}


@app.get("/runs/{run_id}/logs", dependencies=protected)
def run_logs(run_id: UUID, limit: int = Query(100, ge=1, le=500)):
    prefect("GET", f"/flow_runs/{run_id}")  # 404 if the run does not exist
    logs = prefect("POST", "/logs/filter", {"logs": {"flow_run_id": {"any_": [str(run_id)]}},
                                            "sort": "TIMESTAMP_ASC", "limit": limit})
    return {"run_id": str(run_id), "count": len(logs),
            "logs": [{"time": x.get("timestamp"), "level": x.get("level"), "message": x.get("message")}
                     for x in logs]}


@app.get("/summary", dependencies=protected)
def summary():
    flow_ = find_flow()
    latest = recent_runs(flow_["id"], 20)
    states = Counter((r.get("state") or {}).get("name", "Unknown") for r in latest)
    total = prefect("POST", "/flow_runs/count", prefect_api.runs_filter(flow_["id"]))
    return {"flow": flow_view(flow_), "deployment": deployment_view(flow_["id"]), "total_runs": total,
            "last_20_runs_by_state": dict(states), "latest_run": run_view(latest[0]) if latest else None}


def _charts() -> list[Path]:
    return sorted(config.REPORTS_DIR.glob("*.png"))


@app.get("/reports", dependencies=protected)
def reports():
    return {"count": len(_charts()), "files": [p.name for p in _charts()]}


@app.get("/reports/{name}", dependencies=protected)
def report_file(name: str):
    match = next((p for p in _charts() if p.name == name), None)  # only files we listed: no path tricks
    if not match:
        raise HTTPException(404, f"No chart named {name!r}")
    return FileResponse(match, media_type="image/png")


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("CUSTOM_API_PORT", "8000")))
