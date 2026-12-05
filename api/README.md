# API access (assignment 3.1 - 3.3)

Two approaches, so either is covered whichever the grader expects ("use built-in APIs" / "custom API"):

| | A. Prefect built-in REST API | B. Custom API |
|---|---|---|
| What | Prefect Cloud's own REST API (what the dashboard uses) | Our FastAPI service with endpoints we designed |
| Code | `prefect_api.py` | `custom_api.py` |
| Run | `python api/prefect_api.py` | `python api/custom_api.py` -> http://127.0.0.1:8000/docs |
| Needs | API key + workspace URL | same (it reads Prefect for you) |
| Client | script + Postman folder **A** | Swagger UI (`/docs`) + Postman folder **B** |

Setup: `PREFECT_API_KEY` + `PREFECT_API_URL` (or `PREFECT_ACCOUNT_ID` + `PREFECT_WORKSPACE_ID`) in `.env`,
or just run `prefect cloud login` first. Base URL:
`https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>`, header
`Authorization: Bearer <PREFECT_API_KEY>`. The pipeline must have run on that workspace (`python deploy.py`).

## A. Prefect built-in API

| # | Call | Returns | Status |
|---|------|---------|--------|
| 1 | `POST /flows/filter` then `GET /flows/{id}` | flow name, id, created | 200 |
| 2 | `POST /deployments/filter` then `GET /deployments/{id}` | deployment name, status, paused, tags, schedule (every 120 s), entrypoint | 200 |
| 3 | `POST /flow_runs/filter` | latest runs: name, state, start time, duration | 200 |
| 4 | `POST /flow_runs/count` | total number of runs | 200 |
| 5 | `POST /logs/filter` | log lines of a run (the EDA findings) | 200 |
| 6 | `GET /flows/<random uuid>` | negative test | 404 |
| 7 | `POST /flows/filter` with body `{"limit": "abc"}` | negative test | 422 |
| 8 | `POST /flows/filter` with a wrong key | negative test (Cloud only) | 401/403 |

Runs are filtered with `state.type not_any_ [SCHEDULED]`: while `deploy.py` is running, Prefect pre-creates
*future* scheduled runs (no start time) that would otherwise appear first and hide the real runs.

`python api/prefect_api.py` prints the details (flow, deployment + schedule, run count, latest runs, log
lines), every method/path/status code, and PASS/FAIL for the negative tests. Each request and response is
saved to `api/samples/*.json` (git-ignored) for the report.

## B. Custom API

`python api/custom_api.py` starts it on port 8000; open http://127.0.0.1:8000/docs for the interactive page.

| Endpoint (GET) | Returns | Status |
|----------------|---------|--------|
| `/health` | service status | 200 |
| `/flow` | flow id, name, created | 200 |
| `/deployment` | name, status, paused, schedule, tags, entrypoint | 200 |
| `/runs?limit=5` | latest runs with state and duration | 200 |
| `/runs/count` | total runs | 200 |
| `/runs/{run_id}/logs` | log lines of one run | 200 |
| `/summary` | flow + deployment + totals + last-20-runs-by-state in one call | 200 |
| `/reports`, `/reports/{file}` | list / download the chart PNGs written by the pipeline | 200 |
| unknown run or chart | | 404 |
| invalid run id, `limit=0` | | 422 |
| wrong/missing key (only if `CUSTOM_API_KEY` is set) | | 401 |
| Prefect unreachable / key rejected / not configured | | 502 / 502 / 503 |

```bash
curl http://127.0.0.1:8000/summary
curl -H "X-API-Key: <CUSTOM_API_KEY>" http://127.0.0.1:8000/runs?limit=3     # when a key is set
```
`/reports` reads the local `reports/` folder, so it shows charts when the API runs on the same machine as the pipeline.

## Postman (the "API client" for 3.3)
1. Import `api/postman_collection.json`.
2. Collection **Variables**: set `base_url` (workspace URL above) and `api_key`; `custom_url` defaults to
   `http://127.0.0.1:8000`.
3. Run folder **A** in order (requests 1-5 fill `flow_id`, `deployment_id`, `flow_run_id` automatically).
   Start `python api/custom_api.py`, then run folder **B**.
4. Each request has a test that checks the status code (Test Results tab). Screenshot the request, the
   response and the passing tests. The "wrong API key" request only passes on Cloud (a local Prefect server
   has no authentication).

## Report checklist
- [ ] Screenshot of each request + response + status code, for A and B
- [ ] Table of endpoint / method / status code (the tables above)
- [ ] At least one 404 and one 401/403 negative test (plus 422)
- [ ] One or two sentences on what each detail means
- [ ] Say that B wraps A: the custom API calls Prefect's REST API and exposes a simpler, tailored interface

Do **not** reuse the faculty example's `.env` (someone else's key and workspace); use your own Prefect account.
