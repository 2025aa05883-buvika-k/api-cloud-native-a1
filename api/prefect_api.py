"""
API ACCESS + TESTING (assignment 3.1 - 3.3)                Owner: Member 4

SKELETON. The plumbing is done (env handling, `call()` helper that prints the status code and
saves request/response JSON to api/samples/ for the report). Your job: implement the functions
below using Prefect Cloud's REST API, then show >= 4 application details (3.2) and test them
in Postman/Bruno with screenshots (3.3). See api/README.md for the endpoint list.

Setup:  copy .env.example -> .env and fill in PREFECT_API_KEY and either PREFECT_API_URL or
        PREFECT_ACCOUNT_ID + PREFECT_WORKSPACE_ID (from YOUR Prefect Cloud account).
Run:    python api/prefect_api.py
"""
import json
import os
import sys
from pathlib import Path

import requests
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")
SAMPLES = Path(__file__).parent / "samples"
SAMPLES.mkdir(exist_ok=True)

FLOW_NAME = os.getenv("FLOW_NAME", "ds-pipeline")
API_KEY = os.getenv("PREFECT_API_KEY", "")


def _base_url() -> str:
    url = os.getenv("PREFECT_API_URL", "").rstrip("/")
    if url:
        return url
    acc, ws = os.getenv("PREFECT_ACCOUNT_ID", ""), os.getenv("PREFECT_WORKSPACE_ID", "")
    if acc and ws:
        return f"https://api.prefect.cloud/api/accounts/{acc}/workspaces/{ws}"
    return ""


API_URL = _base_url()


def call(method, path, body=None, name="", key=None):
    """Send a request, print the status code, save request+response as api/samples/<name>.json.
    Returns (status_code, parsed_json)."""
    headers = {"Authorization": f"Bearer {API_KEY if key is None else key}",
               "Content-Type": "application/json"}
    resp = requests.request(method, f"{API_URL}{path}", headers=headers, json=body, timeout=30)
    print(f"\n[{resp.status_code}] {method} {path}")
    try:
        payload = resp.json()
    except ValueError:
        payload = resp.text
    if name:
        (SAMPLES / f"{name}.json").write_text(json.dumps(
            {"request": {"method": method, "path": path, "body": body},
             "status_code": resp.status_code, "response": payload}, indent=2))
    return resp.status_code, payload


# ------------------------------- TODO (Member 4) -------------------------------
def get_flow():
    """TODO 3.1: POST /flows/filter (body: {"flows": {"name": {"any_": [FLOW_NAME]}}}) to find the flow,
    then GET /flows/{id}. Print name, id, created."""
    raise NotImplementedError("TODO (Member 4): get_flow")


def get_deployment(flow_id: str):
    """TODO 3.1: POST /deployments/filter (filter by flow_id) then GET /deployments/{id}.
    Print name, schedule(s), tags, work pool, paused."""
    raise NotImplementedError("TODO (Member 4): get_deployment")


def get_flow_runs(flow_id: str):
    """TODO 3.1: POST /flow_runs/filter (sort START_TIME_DESC, limit 5) and POST /flow_runs/count.
    Print run name, state, start time, total count."""
    raise NotImplementedError("TODO (Member 4): get_flow_runs")


def get_run_logs(flow_run_id: str):
    """TODO (optional): POST /logs/filter with {"logs": {"flow_run_id": {"any_": [flow_run_id]}}}."""
    raise NotImplementedError("TODO (Member 4): get_run_logs")


def negative_tests():
    """TODO 3.3: show error codes - GET /flows/<random uuid> -> 404; request with a wrong key -> 401/403."""
    raise NotImplementedError("TODO (Member 4): negative_tests")


def main() -> None:
    if not API_URL or not API_KEY:
        sys.exit("Set PREFECT_API_KEY and (PREFECT_API_URL or PREFECT_ACCOUNT_ID + "
                 "PREFECT_WORKSPACE_ID) in .env first (see .env.example).")
    # TODO (Member 4): call the functions above, e.g. flow = get_flow(); get_deployment(flow["id"]); ...
    get_flow()


if __name__ == "__main__":
    main()
