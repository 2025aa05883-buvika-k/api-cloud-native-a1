# Report + video checklist (assignment submission)

Submit `<groupid>.docx` or `<groupid>.pdf` (project details, screenshots with explanations, and the
contribution of each group member) plus the demo video on Google Drive (share access: "Anyone with the
link"). Submissions after the due date lose marks and there is no extension.

## Screenshots to collect
| Assignment item | Screenshot |
|-----------------|-----------|
| 1.1 | Business problem statement (text, see `docs/DATA_AND_PREPROCESSING.md`) |
| 1.2 | Dataset source page + ingest log (`Input shape`, preview) |
| 1.3 | Log output: data types, summary statistics, missing values before/after, normalization |
| 1.4 | From `reports/`: `pearson_correlation_heatmap`, `univariate_*`, `bivariate_*`, `feature_importance`. From the run logs: chi-square + ANOVA tables, binning, encoding, top features |
| 1.5 | Prefect Cloud: deployment with the 2-minute schedule, run list, one run's task runs + logs (open the `chi-square` and `feature-importance` tasks) |
| 3.1 - 3.3 (A) | `python api/prefect_api.py` output; Postman folder A: requests + responses + status codes + passing tests |
| 3.1 - 3.3 (B) | Swagger page (`/docs`); `/pipeline/status`, `/eda/summary`, `/eda/feature-importance`, `POST /preprocess` (request + response); Postman folder B with status codes; 404 / 422 negative tests |

## Contribution table (required in the report)
| Member | Student ID | Contribution |
|--------|-----------|--------------|
|        |           |              |

## Video (demo the entire project, ~5-8 min)
1. Business problem + dataset (1.1, 1.2)
2. Code walk-through: pre-processing (1.3), EDA (1.4), pipeline (1.5)
3. Prefect Cloud: deployment, 2-minute schedule, runs appearing every 2 min, logs
4. API access (3.1 - 3.3): approach A (Prefect built-in, called directly) and B (custom: Prefect details, EDA results, `/preprocess`) with status codes
