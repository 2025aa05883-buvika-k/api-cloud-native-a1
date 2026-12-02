"""
API ACCESS + TESTING (starter)                             Owner: Person 4

Calls Prefect Cloud's built-in REST API, prints the status code and key
details for each endpoint, and saves every response to api/samples/*.json
(use these for the "sample request/response" part of the report).

Setup:  copy .env.example -> .env and fill PREFECT_API_KEY + PREFECT_API_URL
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

API_URL = os.getenv("PREFECT_API_URL", "").rstrip("/")
API_KEY = os.getenv("PREFECT_API_KEY", "")
HEADERS = {"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"}


def call(method: str, path: str, body: dict | None = None, name: str = "") -> requests.Response:
    """Make a request, print status, save request+response as a sample file."""
    url = f"{API_URL}{path}"
    resp = requests.request(method, url, headers=HEADERS, json=body, timeout=30)
    print(f"\n[{resp.status_code}] {method} {path}")
    sample = {"request": {"method": method, "path": path, "body": body},
              "status_code": resp.status_code,
              "response": resp.json() if resp.content else None}
    if name:
        (SAMPLES / f"{name}.json").write_text(json.dumps(sample, indent=2))
    return resp


def main() -> None:
    if not API_URL or not API_KEY:
        sys.exit("Set PREFECT_API_URL and PREFECT_API_KEY in .env first (see .env.example).")

    # 1. Flows
    flows = call("POST", "/flows/filter", {"limit": 5}, "01_flows").json()
    for f in flows:
        print(f"  flow: {f['name']}  id={f['id']}  created={f['created']}")

    # 2. Deployments (schedule, tags, status)
    deps = call("POST", "/deployments/filter", {"limit": 5}, "02_deployments").json()
    for d in deps:
        print(f"  deployment: {d['name']}  schedules={d.get('schedules')}  tags={d.get('tags')}")

    # 3. Flow runs (latest first)
    runs = call("POST", "/flow_runs/filter",
                {"limit": 5, "sort": "START_TIME_DESC"}, "03_flow_runs").json()
    for r in runs:
        print(f"  run: {r['name']}  state={r['state_type']}  start={r.get('start_time')}")

    # 4. Run counts / success rate
    count = call("POST", "/flow_runs/count", {}, "04_flow_run_count").json()
    print(f"  total flow runs: {count}")

    # 5. Logs of the latest run
    if runs:
        logs = call("POST", "/logs/filter",
                    {"logs": {"flow_run_id": {"any_": [runs[0]["id"]]}}, "limit": 5},
                    "05_logs").json()
        for l in logs:
            print(f"  log: {l['message'][:80]!r}")

    # 6. Negative test: wrong path -> expect 404 (document in report)
    call("GET", "/flows/00000000-0000-0000-0000-000000000000", name="06_not_found_404")

    print(f"\nSamples saved in {SAMPLES}")


if __name__ == "__main__":
    main()
