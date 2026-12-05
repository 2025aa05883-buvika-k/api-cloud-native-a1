# Report + video checklist

Submission: `<groupid>.docx` or `<groupid>.pdf` + Google Drive video link
(share access: "Anyone with the link"). Due **10 Dec**. Late = -1 mark/day.
**Confirm with Ankita whether each member uploads or only one** (PDF says one, her email says each).

## Screenshots to collect
| Section | Screenshot | Who |
|---------|-----------|-----|
| 1.1 | Problem statement (text) | P1 |
| 1.2 | Dataset source page + ingest log (`Input shape`, preview) | P1 |
| 1.3 | Log output: dtypes, summary stats, missing before/after, normalization | P1 |
| 1.4 | From `reports/`: `pearson_correlation_heatmap`, `univariate_*`, `bivariate_*`, `feature_importance`. From the run logs: chi-square + ANOVA tables, binning, encoding, top features | P2 |
| 1.5 | Prefect Cloud: deployment with 2-min schedule, run list, one run's task runs + logs (open the `chi-square` and `feature-importance` tasks) | P3 |
| 3.x A | Postman folder A: requests + responses + status codes + passing tests; `python api/prefect_api.py` output | P4 |
| 3.x B | Swagger page (`/docs`), Postman folder B: requests + responses + status codes; 404 / 422 negative tests | P4 |

## Contribution table (required)
| Member | Student ID | Task | What they did |
|--------|-----------|------|---------------|
|        |           |      |               |

## Video (demo everything, ~5-8 min)
1. Business problem + dataset (30 s)
2. Code walk-through: pre-processing, EDA, pipeline
3. Prefect Cloud: deployment, schedule, runs appearing every 2 min, logs
4. API approach A (built-in) and B (custom) in Postman with status codes
