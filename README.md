# AIMLCZG549 - Assignment I: Cloud-native Data Pipeline (Prefect)

A Prefect flow that runs **ingest -> preprocess -> EDA** every **2 minutes** on Prefect Cloud,
with logs on the dashboard, plus REST API access to the deployed flow.

```
ds-pipeline-assignment/
├── stages/
│   ├── ingestion.py       <- Person 1: ingest_data() -> DataFrame
│   ├── preprocessing.py   <- Person 1: preprocess_data(df) -> DataFrame
│   └── eda.py             <- Person 2: run_eda(df) -> None
├── pipeline.py            <- Person 3: Prefect flow wiring the stages
├── deploy.py              <- Person 3: 2-minute schedule on Prefect Cloud
├── api/                   <- Person 4: prefect_api.py + README
├── tests/test_stages.py   <- smoke tests (run before you push)
├── docs/REPORT_CHECKLIST.md
├── config.py, utils.py    <- shared settings / logger
└── .env.example
```

## Setup (everyone)
```bash
git clone <repo-url> && cd ds-pipeline-assignment
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                  # Windows: copy .env.example .env
python pipeline.py                                    # runs once locally with the toy dataset
pytest -q                                             # should pass
```

## The one rule: keep the function signatures
Each stage takes/returns a DataFrame. Replace the body of **your** function; don't rename it or
change its arguments, and the pipeline keeps working.

| Function | Signature | Owner |
|----------|-----------|-------|
| `ingest_data` | `() -> DataFrame` | P1 |
| `preprocess_data` | `(df) -> DataFrame` | P1 |
| `run_eda` | `(df) -> None` | P2 |

- Use `log = get_logger(); log.info(...)` (not `print`) so output shows on the Prefect dashboard.
- Save charts with `_save(fig, "name.png")` in `eda.py` (goes to `reports/`).
- Switch to the real dataset: put CSV at `data/raw/dataset.csv`, set `USE_TOY_DATA=false` and
  `TARGET_COL=<column>` in `.env`.

## Git workflow
- Work on a branch: `git checkout -b p2-eda`, commit only **your** file(s), open a PR / push.
- Everyone owns different files, so merge conflicts should be rare.
- Run `pytest -q` before pushing.

## Prefect Cloud + 2-minute schedule (Person 3)
```bash
pip install -U prefect
prefect cloud login            # browser login (free account)
python deploy.py               # creates deployment "ds-pipeline/every-2-min" and keeps running
```
Leave `deploy.py` running; the runs execute in that process and appear in the Cloud dashboard
(Runs / Deployments / Logs) every 2 minutes. Stop with Ctrl+C.

## API access (Person 4)
See [`api/README.md`](api/README.md). Needs `PREFECT_API_KEY` and `PREFECT_API_URL` in `.env`,
and at least a few completed runs from `deploy.py` to query.
