"""
API ACCESS + TESTING (assignment 3.1 - 3.3)  -  APPROACH A: Prefect's BUILT-IN REST API

Calls the REST API that Prefect Cloud already exposes for everything on the dashboard (flows,
deployments, flow runs, logs). Approach B (our own API) is api/custom_api.py.

What it does
  3.1 retrieve: flow, deployment, recent flow runs (+ total count), run logs
  3.2 display : prints a "details" table with 4+ application details
  3.3 test    : prints method / path / status code for every call, runs negative tests (404, 401/403,
                422), saves each request + response as JSON in api/samples/ (use them in the report)

Setup:  .env needs PREFECT_API_KEY and PREFECT_API_URL (or PREFECT_ACCOUNT_ID + PREFECT_WORKSPACE_ID).
        If .env has none of them, the values from `prefect cloud login` are used.
Run:    python api/prefect_api.py
"""
import json
import os
import sys
import uuid
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import config  # noqa: E402  (also loads .env)

SAMPLES = Path(__file__).parent / "samples"
SAMPLES.mkdir(exist_ok=True)

FLOW_NAME = config.FLOW_NAME
DEPLOYMENT_NAME = config.DEPLOYMENT_NAME


def _prefect_profile(setting: str) -> str:
    """Fallback: the value stored by `prefect cloud login` (empty string if unavailable)."""
    try:
        from prefect import settings
        value = getattr(settings, setting).value()
        return value.get_secret_value() if hasattr(value, "get_secret_value") else (value or "")
    except Exception:
        return ""


def _base_url() -> str:
    url = os.getenv("PREFECT_API_URL", "").rstrip("/")
    if url:
        return url
    acc, ws = os.getenv("PREFECT_ACCOUNT_ID", ""), os.getenv("PREFECT_WORKSPACE_ID", "")
    if acc and ws:
        return f"https://api.prefect.cloud/api/accounts/{acc}/workspaces/{ws}"
    return _prefect_profile("PREFECT_API_URL").rstrip("/")


API_URL = _base_url()
API_KEY = os.getenv("PREFECT_API_KEY", "") or _prefect_profile("PREFECT_API_KEY")
IS_CLOUD = "api.prefect.cloud" in API_URL


def request(method, path, body=None, key=None):
    """Quiet request helper (also used by custom_api.py). Returns (status_code, parsed_json)."""
    token = API_KEY if key is None else key
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    resp = requests.request(method, f"{API_URL}{path}", headers=headers, json=body, timeout=30)
    try:
        return resp.status_code, resp.json()
    except ValueError:
        return resp.status_code, resp.text


def call(method, path, body=None, name="", key=None):
    """Send a request, print the status code, save request+response to api/samples/<name>.json."""
    status, payload = request(method, path, body, key)
    print(f"[{status}] {method} {path}")
    if name:
        (SAMPLES / f"{name}.json").write_text(json.dumps(
            {"request": {"method": method, "path": path, "body": body},
             "status_code": status, "response": payload}, indent=2, default=str))
    return status, payload


def schedule_text(deployment: dict) -> str:
    """Human-readable schedule of a deployment (Prefect 3 'schedules' list or Prefect 2 'schedule')."""
    found = []
    for item in deployment.get("schedules") or []:
        sched = item.get("schedule") or {}
        found.append(sched)
    if deployment.get("schedule"):
        found.append(deployment["schedule"])
    parts = []
    for sched in found:
        if "interval" in sched:
            parts.append(f"every {int(float(sched['interval']))} seconds")
        elif "cron" in sched:
            parts.append(f"cron {sched['cron']}")
    return ", ".join(parts) or "none"


# --------------------------------------------------------------------------- 3.1 retrieve
def get_flow() -> dict:
    """POST /flows/filter (find by name) -> GET /flows/{id}."""
    status, found = call("POST", "/flows/filter",
                         {"flows": {"name": {"any_": [FLOW_NAME]}}, "limit": 1}, "01_flows_filter")
    if status != 200 or not found:
        sys.exit(f"Flow {FLOW_NAME!r} not found (status {status}). Run deploy.py or pipeline.py against "
                 "this workspace at least once, and check .env points at the right workspace.")
    _, flow = call("GET", f"/flows/{found[0]['id']}", name="02_flow_by_id")
    return flow


def get_deployment(flow_id: str) -> dict:
    """POST /deployments/filter (by flow) -> GET /deployments/{id}."""
    status, found = call("POST", "/deployments/filter",
                         {"flows": {"id": {"any_": [flow_id]}}, "limit": 5}, "03_deployments_filter")
    match = next((d for d in found if d.get("name") == DEPLOYMENT_NAME), found[0] if found else None) \
        if status == 200 else None
    if not match:
        sys.exit(f"No deployment found for flow {FLOW_NAME!r}. Start `python deploy.py` first.")
    _, deployment = call("GET", f"/deployments/{match['id']}", name="04_deployment_by_id")
    return deployment


def runs_filter(flow_id: str) -> dict:
    """Runs of our flow that have started or finished. While the deployment is live Prefect also
    pre-creates FUTURE 'Scheduled' runs (no start time); they would sort first and hide real runs."""
    return {"flows": {"id": {"any_": [flow_id]}},
            "flow_runs": {"state": {"type": {"not_any_": ["SCHEDULED"]}}}}


def get_flow_runs(flow_id: str, limit: int = 5):
    """POST /flow_runs/filter (latest first) + POST /flow_runs/count."""
    flt = runs_filter(flow_id)
    _, runs = call("POST", "/flow_runs/filter", {**flt, "sort": "START_TIME_DESC", "limit": limit},
                   "05_flow_runs_filter")
    _, total = call("POST", "/flow_runs/count", flt, "06_flow_runs_count")
    return runs, total


def get_run_logs(flow_run_id: str, limit: int = 200) -> list:
    """POST /logs/filter - the log lines the dashboard shows for one run."""
    _, logs = call("POST", "/logs/filter",
                   {"logs": {"flow_run_id": {"any_": [flow_run_id]}}, "sort": "TIMESTAMP_ASC", "limit": limit},
                   "07_run_logs")
    return logs if isinstance(logs, list) else []


# --------------------------------------------------------------------------- 3.3 negative tests
def negative_tests() -> list:
    """Error responses must be correct too. Returns [(description, expected, actual)]."""
    results = []
    status, _ = call("GET", f"/flows/{uuid.uuid4()}", name="08_negative_unknown_flow")
    results.append(("GET /flows/<random uuid>", "404", status))
    status, _ = call("POST", "/flows/filter", {"limit": "not-a-number"}, "09_negative_bad_body")
    results.append(("POST /flows/filter with invalid body", "422", status))
    if IS_CLOUD:  # a local Prefect server has no authentication, so this only makes sense on Cloud
        status, _ = call("POST", "/flows/filter", {"limit": 1}, "10_negative_wrong_key", key="pnu_wrong_key")
        results.append(("POST /flows/filter with a wrong API key", "401/403", status))
    return results


# --------------------------------------------------------------------------- 3.2 display
def main() -> None:
    if not API_URL:
        sys.exit("No Prefect API URL. Set PREFECT_API_URL (or PREFECT_ACCOUNT_ID + PREFECT_WORKSPACE_ID) "
                 "and PREFECT_API_KEY in .env, or run `prefect cloud login` (see .env.example).")
    print(f"Prefect API: {API_URL}\n")
    try:
        flow = get_flow()
        deployment = get_deployment(flow["id"])
        runs, total = get_flow_runs(flow["id"])
    except requests.RequestException as exc:
        sys.exit(f"Could not reach the Prefect API: {exc}")

    logs = get_run_logs(runs[0]["id"]) if runs else []
    print("\n" + "=" * 70 + "\nAPPLICATION DETAILS (retrieved via the Prefect REST API)\n" + "=" * 70)
    print(f"1. Flow             : {flow['name']}  (id {flow['id']}, created {flow.get('created')})")
    print(f"2. Deployment       : {deployment['name']}  status={deployment.get('status')}  "
          f"paused={deployment.get('paused')}  tags={deployment.get('tags')}")
    print(f"3. Schedule         : {schedule_text(deployment)}   entrypoint={deployment.get('entrypoint')}")
    print(f"4. Total flow runs  : {total}")
    for run in runs:
        state = run.get("state") or {}
        print(f"   - {run['name']:<24} {state.get('name', '?'):<10} start={run.get('start_time')}  "
              f"run_time={run.get('total_run_time')}s")
    print(f"5. Log lines of the latest run: {len(logs)}")
    for line in logs[:8]:
        print(f"   [{line.get('level')}] {str(line.get('message'))[:90]!r}")

    print("\n" + "=" * 70 + "\nNEGATIVE TESTS\n" + "=" * 70)
    failed = 0
    for description, expected, actual in negative_tests():
        ok = str(actual) in expected.split("/")
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {description}: expected {expected}, got {actual}")
    print(f"\nRequest/response JSON saved in {SAMPLES} (use for the report screenshots).")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
