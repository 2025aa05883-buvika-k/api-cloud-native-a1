# API access guide (Person 4)

Prefect Cloud exposes a REST API for everything you see on the dashboard.

**Base URL** (from `.env`):
`https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>`
**Auth header:** `Authorization: Bearer <PREFECT_API_KEY>`

Find `<ACCOUNT_ID>` and `<WORKSPACE_ID>` in the Prefect Cloud URL when you open your workspace,
or run `prefect config view` after `prefect cloud login` (shows `PREFECT_API_URL`).
Create the API key in Prefect Cloud -> profile -> API Keys.

## Endpoints to test (assignment 3.1 - 3.3)

| # | Method + path | What it returns | Expected status |
|---|---------------|-----------------|-----------------|
| 1 | `POST /flows/filter` + `GET /flows/<id>` | Flow name, id, created time | 200 |
| 2 | `POST /deployments/filter` + `GET /deployments/<id>` | Deployment name, schedule (120 s), tags, work pool | 200 |
| 3 | `POST /flow_runs/filter` | Recent runs with state (Completed/Failed) | 200 |
| 4 | `POST /flow_runs/count` | Total number of runs | 200 |
| 5 | `POST /logs/filter` | Log lines of a run | 200 |
| 6 | `GET /flows/<bad-uuid>` | Error (negative test) | 404 |
| 7 | `POST /flows/filter` with a wrong key | Error (negative test) | 401/403 |

The assignment needs **at least four** details displayed, so 1-4 is enough; 5 and 6 are a bonus.

## Two ways to do it

**A. Script (fast):** implement the TODO functions in `api/prefect_api.py` (skeleton provided, with the
`call()` helper that prints status codes and saves request/response JSON into `api/samples/`).

**B. Postman / Bruno / Insomnia (for screenshots - "API client"):**
1. New request -> method + `<BASE_URL><path>`
2. Authorization tab -> Bearer Token -> paste API key
3. For `POST` endpoints: Body -> raw -> JSON -> `{"limit": 5}`
4. Send, then screenshot request, status code and response.

## Report checklist
- [ ] Screenshot of each request + response + status code (Postman)
- [ ] Table of endpoint / method / status code
- [ ] At least one 404 or 401 (wrong key) negative test
- [ ] Short explanation of what each detail means

## Reference
The faculty example (`04_dataops_pipeline/flows/flowAPI.py` and `deploymentAPI.py`) uses the same
endpoints. Do **not** reuse its `.env` (it contains someone else's key and workspace IDs); create your own
Prefect account and keys, as the professor instructed.
