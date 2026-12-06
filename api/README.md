# API access (assignment 3.1 - 3.3)

Two approaches, so either is covered whichever the grader expects ("use built-in APIs" / "custom API"):

| | A. Prefect built-in REST API | B. Custom API |
|---|---|---|
| What it exposes | Prefect objects: flow, deployment, schedule, runs, logs | The same Prefect details (`/pipeline/*`, via the built-in API) **plus our pipeline's output**: pre-processing and EDA results, and pre-processing as a service |
| Code | `prefect_api.py` | `custom_api.py` (+ `results_store.py`) |
| Run | `python api/prefect_api.py` | `python api/custom_api.py` -> http://127.0.0.1:8000/docs |
| Needs | Prefect API key + workspace URL, a few completed runs | `/pipeline/*`: the same Prefect credentials as A. EDA endpoints: one pipeline run on the same machine, no Prefect access |
| Client | script + Postman folder **A** | Swagger UI (`/docs`) + Postman folder **B** |

## A. Prefect built-in API

Setup: `PREFECT_API_KEY` + `PREFECT_API_URL` (or `PREFECT_ACCOUNT_ID` + `PREFECT_WORKSPACE_ID`) in `.env`,
or just run `prefect cloud login` first. Base URL:
`https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>`, header
`Authorization: Bearer <PREFECT_API_KEY>`. The pipeline must have run on that workspace (`python deploy.py`).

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

## B. Custom API: Prefect details + EDA results + pre-processing as a service

One entry point for the whole application. `/pipeline/*` retrieves the Prefect details live, calling Prefect's
built-in REST API underneath (the same calls as approach A). The other endpoints serve what our pipeline produces.

Every pipeline run saves the key result of each stage (data profile, imputation, normalization ranges,
correlation, chi-square / ANOVA, bins, encoding, feature importance) to `reports/pipeline_results.json`
(`results_store.py`). The custom API serves that file, so it always shows the **latest scheduled run**,
and applies the same pre-processing to new records, the data-preparation counterpart of a model's `/predict`.

Start it with `python api/custom_api.py` and open http://127.0.0.1:8000/docs (interactive page).

| Endpoint | Returns | Assignment item | Status |
|----------|---------|-----------------|--------|
| `GET /health` | service status, last pipeline update | | 200 |
| `GET /pipeline/status` | Prefect details in one call: flow, deployment + schedule, total runs, recent runs by state, latest run | 3.1, 3.2 | 200 |
| `GET /pipeline/flow` | flow id, name, created | 3.1 | 200 |
| `GET /pipeline/deployment` | deployment name, status, paused, schedule (every 120 s), tags, entrypoint | 3.1 | 200 |
| `GET /pipeline/runs?limit=5` | total runs + latest runs with state and duration | 3.1 | 200 |
| `GET /pipeline/runs/{run_id}/logs` | log lines of one run | 1.5 | 200 |
| `GET /eda/summary` | key findings in one call: size, missing values, strongest correlation, most associated features, top features, model accuracy vs baseline | 1.4 | 200 |
| `GET /dataset` | rows, columns, data types, missing values, summary statistics | 1.2, 1.3 | 200 |
| `GET /preprocessing` | missing values imputed, min-max ranges used for normalization | 1.3 | 200 |
| `GET /eda/correlation[?feature=]` | Pearson matrix + strongest pairs, or one feature's correlations | 1.4 | 200 |
| `GET /eda/categorical` | chi-square, Cramer's V, p-value of every categorical / binned feature vs the target | 1.4 | 200 |
| `GET /eda/numeric` | ANOVA + group means of every numeric feature vs the target | 1.4 | 200 |
| `GET /eda/bins[?feature=]` | equal-width bin intervals and counts | 1.4 | 200 |
| `GET /eda/feature-importance?top=10&method=impurity\|permutation` | top-N features, model accuracy, majority baseline | 1.4 | 200 |
| `POST /preprocess` | a raw player record -> the scaled + one-hot features the model uses | 1.3, 1.4 | 200 |
| `GET /charts`, `GET /charts/{file}` | list / download the chart PNGs | 1.4 | 200 |
| unknown feature, chart or run, or no pipeline run yet | | | 404 |
| invalid `top` / `method` / run id, missing or invalid field in `/preprocess` | | | 422 |
| wrong/missing key (only if `CUSTOM_API_KEY` is set) | | | 401 |
| Prefect unreachable or rejected the key (`/pipeline/*` only) | | | 502 |
| Prefect API not configured (`/pipeline/*` only) | | | 503 |

Example (`POST /preprocess`, body = one raw player; unknown categories, missing or non-numeric fields give 422):
```bash
curl -X POST http://127.0.0.1:8000/preprocess -H "Content-Type: application/json" -d '{"Age":29,"Gender":"Female","Location":"USA","GameGenre":"Strategy","PlayTimeHours":5.5,"InGamePurchases":0,"GameDifficulty":"Medium","SessionsPerWeek":5,"AvgSessionDurationMinutes":144,"PlayerLevel":11,"AchievementsUnlocked":10}'
curl "http://127.0.0.1:8000/eda/feature-importance?top=5&method=permutation"
curl -H "X-API-Key: <CUSTOM_API_KEY>" http://127.0.0.1:8000/eda/summary      # when a key is set
```
The scaling uses the min/max found on the full dataset, so `/preprocess` returns exactly what the
pipeline would produce for that player (a test checks this against the real pipeline output). A value outside
the observed range is still scaled, and reported in `warnings`.
The EDA endpoints read the local `reports/` folder, so run the API on the machine that runs the pipeline. If the
Prefect credentials are missing, only `/pipeline/*` returns an error (503); the EDA endpoints keep working.

## Postman (the "API client" for 3.3)
1. Import `api/postman_collection.json`.
2. Collection **Variables**: set `base_url` (workspace URL above) and `api_key` for folder A; `custom_url`
   defaults to `http://127.0.0.1:8000` for folder B.
3. Run folder **A** in order (requests 1-5 fill `flow_id`, `deployment_id`, `flow_run_id` automatically).
   Start `python api/custom_api.py`, then run folder **B**.
4. Each request has a test that checks the status code (Test Results tab). Screenshot the request, the
   response and the passing tests. The "wrong API key" request in folder A only passes on Cloud (a local
   Prefect server has no authentication).

## Report checklist
- [ ] Screenshot of each request + response + status code, for A and B
- [ ] Table of endpoint / method / status code (the tables above)
- [ ] At least one 404 and one 401/403 negative test (plus 422) in A; 404 and 422 in B
- [ ] One or two sentences on what each detail means
- [ ] Explain the split: A calls Prefect's built-in API directly (flow, deployment, runs, logs); B is our own
      service that returns those Prefect details through the built-in API and also exposes what the pipeline
      produces (EDA results, pre-processing on demand)

Use your own Prefect account and API key, and never commit `.env`.
