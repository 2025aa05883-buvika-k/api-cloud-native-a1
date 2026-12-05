# AIMLCZG549 - Assignment I: Cloud-native Data Pipeline (Prefect)

A Prefect flow that runs **ingest -> pre-process -> EDA** every **2 minutes** on Prefect Cloud,
with logs on the dashboard, plus REST API access to the deployed flow.

## Status

| Part | Files | Owner | Status |
|------|-------|-------|--------|
| Pipeline, 2-min schedule, Cloud dashboard | `pipeline.py`, `deploy.py`, `prefect.yaml` | Member 3 | Implemented |
| Dataset + pre-processing (1.1-1.3) | `stages/ingestion.py`, `stages/preprocessing.py` | Member 1 | **Skeleton - TODO** |
| EDA (1.4) | `stages/eda.py` | Member 2 | **Skeleton - TODO** |
| API access + testing (3.1-3.3) | `api/prefect_api.py` | Member 4 | **Skeleton - TODO** |
| Report + demo video | `docs/REPORT_CHECKLIST.md` | Member 4 (report), Member 1 (video) | TODO |

```
api-cloud-native-a1/
├── stages/
│   ├── ingestion.py       <- Member 1: ingest_data() -> DataFrame
│   ├── preprocessing.py   <- Member 1: show_basic_stats, impute_missing, normalize_data
│   └── eda.py             <- Member 2: correlation, chi-square, visualize, binning, encoding, feature importance
├── pipeline.py            <- Member 3: Prefect flow, one task per step
├── deploy.py              <- Member 3: 2-minute schedule on Prefect Cloud
├── prefect.yaml           <- optional declarative deployment (untested)
├── api/                   <- Member 4: prefect_api.py (skeleton) + README
├── tests/test_stages.py   <- contract tests (run before you push)
├── docs/REPORT_CHECKLIST.md
├── config.py, utils.py    <- shared settings / logger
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

## Git workflow
- Work on a branch (`git checkout -b m2-eda`), commit only **your** file(s), push, tell Member 3.
- Everyone owns different files, so merge conflicts should be rare.
- Run `pytest -q` before pushing.

## Prefect Cloud: account + keys (each person who needs it)
Our professor's instruction: **create your own Prefect account and generate your own keys**; never
use keys/IDs from the shared example project.
1. Sign up (free) at https://app.prefect.cloud and create a workspace.
2. **API key:** in the Cloud UI open your profile/account menu -> **API Keys** -> create one and copy it
   (it is shown once). The course document will show the exact clicks.
3. **Account ID + Workspace ID:** they appear in the dashboard URL, which looks like
   `app.prefect.cloud/account/<ACCOUNT_ID>/workspace/<WORKSPACE_ID>/dashboard`. After logging in,
   `prefect config view` also prints `PREFECT_API_URL`, which contains both.
4. Log in from the terminal: `prefect cloud login -k <API_KEY>` (or plain `prefect cloud login`
   for browser login).
5. Put the values in `.env` (git-ignored): `PREFECT_API_KEY` and either `PREFECT_API_URL` or
   `PREFECT_ACCOUNT_ID` + `PREFECT_WORKSPACE_ID`. Flow and deployment IDs are not needed; the API
   script finds them by name.

## Run the 2-minute schedule (Member 3)
```bash
python deploy.py     # creates deployment "ds-pipeline/every-2-min"; leave it running
```
Runs, per-task states and logs appear in the Prefect Cloud dashboard every 2 minutes. Stop with Ctrl+C.
(`prefect.yaml` is an optional alternative via `prefect deploy` + a work pool/worker; the course
material will say whether it is needed.)

## API access (Member 4)
See [`api/README.md`](api/README.md). Needs your own Prefect values in `.env` and at least a few
completed runs. Tip: since the pipeline runs with placeholders, you can run `python deploy.py` yourself
in your own Prefect account and test against it right away; just point `.env` at the group's final
workspace for the final screenshots.
