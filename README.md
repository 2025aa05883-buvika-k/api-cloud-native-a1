# AIMLCZG549 - Assignment I: Cloud-native Data Pipeline (Prefect)

A Prefect flow that runs **ingest -> pre-process -> EDA** every **2 minutes** on Prefect Cloud, with all
logs on the Cloud dashboard, plus **two ways of API access** to the deployed flow (Prefect's built-in
REST API and our own custom API).

Dataset: *Predict Online Gaming Behavior* (Kaggle, 40,034 players). Target: `EngagementLevel` (Low / Medium / High).

## Status

| Assignment item | Files | Status |
|-----------------|-------|--------|
| 1.1 - 1.2 Business problem, ingestion | `stages/ingestion.py`, `docs/MEMBER1_DATA_AND_PREPROCESSING.md` | Done |
| 1.3 Pre-processing (stats, missing values, imputation, normalization) | `stages/preprocessing.py` | Done |
| 1.4 EDA (correlation, chi-square/ANOVA, binning, encoding, feature importance, charts) | `stages/eda.py` | Done |
| 1.5 DataOps: flow, 2-min schedule, Cloud dashboard logs | `pipeline.py`, `deploy.py` | Done |
| 3.1 - 3.3 API access **A: Prefect built-in API** | `api/prefect_api.py`, `api/postman_collection.json` | Done |
| 3.1 - 3.3 API access **B: custom API** | `api/custom_api.py`, `api/postman_collection.json` | Done |
| Tests | `tests/` (22 tests, no network needed) | Passing |
| Report + demo video | `docs/REPORT_CHECKLIST.md` | Team |

```
api-cloud-native-a1/
├── stages/
│   ├── ingestion.py       ingest_data() -> DataFrame (Kaggle download, local cache fallback)
│   ├── preprocessing.py   show_basic_stats, impute_missing, normalize_data
│   └── eda.py             correlation, chi-square + ANOVA, charts, binning, encoding, feature importance
├── pipeline.py            Prefect flow, one task per step
├── deploy.py              2-minute schedule on Prefect Cloud
├── api/
│   ├── prefect_api.py     Approach A: Prefect built-in REST API (script)
│   ├── custom_api.py      Approach B: our own FastAPI service
│   ├── postman_collection.json   both approaches, with status-code tests
│   └── README.md
├── tests/                 pytest (stages, flow end to end, custom API)
├── docs/                  member docs + report checklist
├── config.py, utils.py    shared settings / logger
└── .env.example
```

## Setup (everyone)
```bash
git clone <repo-url> && cd api-cloud-native-a1
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                  # Windows: copy .env.example .env
python pipeline.py                                    # downloads the Kaggle dataset and runs locally
pytest -q                                             # should pass
```
`python pipeline.py` needs **no Prefect account** (Prefect starts a temporary local server).
Unimplemented steps log a `[TODO - Member X]` warning and pass the data through, so the pipeline
always runs end to end while parts are still being written.

## The one rule: keep the function signatures
Each stage takes/returns a DataFrame. Replace the body of **your** function; don't rename it or
change its arguments, and the pipeline keeps working. Delete the `todo(...)` line once you've
implemented it.

| Function | Signature | Owner |
|----------|-----------|-------|
| `ingest_data` | `() -> DataFrame` | M1 |
| `show_basic_stats` | `(df) -> None` | M1 |
| `impute_missing` | `(df) -> DataFrame` | M1 |
| `normalize_data` | `(df) -> DataFrame` | M1 |
| `correlation_analysis`, `categorical_analysis`, `visualize` | `(df) -> None` | M2 |
| `bin_features`, `encode_features` | `(df) -> DataFrame` | M2 |
| `feature_importance` | `(encoded_df) -> None` | M2 |

Order in the flow: ingest -> basic stats -> impute -> normalize -> correlation -> chi-square ->
visualization -> binning -> encoding -> feature importance. Each function is its own Prefect task,
so each appears separately on the dashboard. Want another step? Tell Member 3 and it gets wired in.

- Use `log = get_logger(); log.info(...)` (not `print`) so output shows on the Prefect dashboard.
- Save charts with `_save(fig, "name.png")` in `eda.py` (goes to `reports/`).
- The flow downloads the selected Kaggle dataset and keeps an ignored local CSV at
  `data/raw/dataset.csv` for offline runs. Set `USE_TOY_DATA=true` to run on toy data.
  See [Member 1 data setup](docs/MEMBER1_DATA_AND_PREPROCESSING.md).

## The pipeline (what runs, in order)

Every function is its own Prefect task, so each step is a separate entry on the dashboard.

| # | Task | Function | Input | What it does |
|---|------|----------|-------|--------------|
| 1 | `ingest` | `ingest_data()` | - | Kaggle download (cache fallback), drops `PlayerID` |
| 2 | `basic-stats` | `show_basic_stats` | raw | shape, dtypes, missing counts, numeric + categorical summary |
| 3 | `impute-missing` | `impute_missing` | raw | median (numeric) / mode (categorical) -> **clean** |
| 4 | `normalize` | `normalize_data` | clean | min-max scaling of numeric features -> **scaled** |
| 5 | `correlation` | `correlation_analysis` | scaled | Pearson matrix + heatmap (target coded Low=0, Medium=1, High=2) |
| 6 | `binning` | `bin_features` | clean | 4 equal-width bins per numeric feature (`*_bin`, real units) |
| 7 | `chi-square` | `categorical_analysis` | binned | chi-square + Cramer's V for every categorical and binned feature vs target; ANOVA + eta-squared for numeric features |
| 8 | `visualization` | `visualize` | clean | univariate histograms/counts, bivariate boxplots, stacked bars, scatter |
| 9 | `encoding` | `encode_features` | scaled | target -> 0/1/2, one-hot for other categoricals (bins are dropped) |
| 10 | `feature-importance` | `feature_importance` | encoded | random forest: held-out accuracy, impurity + permutation importance, chart |

*clean* = after imputation (original units). *scaled* = after normalization. Charts, bins and chi-square use
the clean data so axes and bin edges read in hours / minutes / years; correlation, encoding and feature
importance use the scaled data (Pearson correlation and random forests do not change under scaling).
The `*_bin` columns exist only for EDA and never reach feature importance.

Rules for stage code: keep the function signatures, never modify the DataFrame you receive (copy first),
and get the logger **inside** the function (`log = get_logger()`), otherwise the messages never reach the
Prefect dashboard.

## Run the 2-minute schedule on Prefect Cloud

**Account + keys** (the professor asked everyone to use their own, never the shared example project's):
1. Sign up (free) at https://app.prefect.cloud and create a workspace.
2. Profile menu -> **API Keys** -> create one and copy it (shown once).
3. `prefect cloud login -k <API_KEY>` (or `prefect cloud login` for browser login).
4. Optional, for the API scripts: put `PREFECT_API_KEY` and `PREFECT_API_URL` (or `PREFECT_ACCOUNT_ID` +
   `PREFECT_WORKSPACE_ID`) in `.env` (git-ignored). `prefect config view` shows `PREFECT_API_URL`.
   Without them the API scripts reuse the `prefect cloud login` values.

```bash
python deploy.py     # deployment "api-cloud-native-a1-pipeline/every-2-min"; leave it running
```
A run starts every 2 minutes (a run takes roughly 15-30 s). Runs, per-task states and logs appear in
the Cloud dashboard. Stop with Ctrl+C: stopping pauses the deployment, and starting `deploy.py` again
resumes it. `prefect.yaml` is an optional, untested alternative (`prefect deploy` + a worker).

## API access (two approaches, both documented in [`api/README.md`](api/README.md))

```bash
python api/prefect_api.py     # A: Prefect built-in REST API -> prints flow, deployment, runs, logs, negative tests
python api/custom_api.py      # B: our own API on http://127.0.0.1:8000  (interactive docs at /docs)
```
Both need at least a few completed runs on the workspace. For screenshots import
`api/postman_collection.json` into Postman (each request has a status-code test).

## Demo checklist
1. Run `python pipeline.py` once beforehand (creates the Kaggle cache, confirms the install works).
2. Terminal 1: `python deploy.py`. Wait for 3+ runs. Show the Cloud dashboard: deployment + schedule,
   run list, one run's 10 task runs and its logs (chi-square table, feature importance).
3. Terminal 2: `python api/prefect_api.py`, then Postman folder **A**.
4. Terminal 3: `python api/custom_api.py`, open http://127.0.0.1:8000/docs, then Postman folder **B**.
5. Show `reports/` (charts) and `pytest -q`.

## Git workflow
Work on a branch (`git checkout -b m2-eda`), commit only your file(s), run `pytest -q`, push, open a PR.
