# Player engagement data and preprocessing

## 1.1 Business problem

A game product team wants to understand which gameplay behaviors are associated with low, medium, and high player engagement. Comparing session frequency, average session duration, and player progression across the three groups can help the team choose onboarding or progression changes to test. The dataset is a snapshot, so the analysis can describe associations between behaviors and engagement levels.

## 1.2 Dataset and ingestion

The dataset used is `online_gaming_behavior_dataset.csv`, as listed in the notebook’s Input tab. [Player Engagement Analysis & Prediction on Kaggle](https://www.kaggle.com/code/sulaniishara/player-engagement-analysis-prediction/input)

Rabie El Kharoua published the source data as *Predict Online Gaming Behavior Dataset*, version 1, under CC BY 4.0. The pipeline downloads this file itself; it keeps an unmodified local copy at `data/raw/dataset.csv` (git-ignored). [Original Kaggle dataset](https://www.kaggle.com/datasets/rabieelkharoua/predict-online-gaming-behavior-dataset) · [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)

The source has 40,034 rows, 13 columns, 40,034 unique player IDs, and zero duplicate rows or missing values. The engagement labels are Low (10,324), Medium (19,374), and High (10,336). Ingestion checks that the configured target exists and has no missing labels. It removes the configured identifier, `PlayerID`, and passes 40,034 rows and 12 columns to preprocessing.

Real-data runs download version 1 from Kaggle first. A valid download refreshes
`data/raw/dataset.csv`, which is used if the network request fails or returns an
invalid archive. A fresh clone with internet access can start without a CSV.
For a first run offline, put a copy of the Kaggle CSV at that path.

The repository uses these defaults. Add them to an existing `.env` if it still
has the toy settings, or set `USE_TOY_DATA=true` for an explicit toy run.

```dotenv
USE_TOY_DATA=false
DATA_PATH=data/raw/dataset.csv
TARGET_COL=EngagementLevel
DROP_COLS=PlayerID
```

The repo's `.gitignore` excludes both `.env` and the local CSV.

## 1.3 Preprocessing

1. **Profile.** Log the dataset shape, data types, missing counts by column, numeric summary statistics, and the most frequent value and its count for each categorical column.
2. **Impute.** Fill missing numeric feature values with the median and categorical feature values with the mode. This file required zero replacements. A small test case exercises both rules. A feature with no observed values raises an error because there is no statistic to use.
3. **Normalize.** Apply `(value − minimum) / (maximum − minimum)` to numeric features and map constant numeric features to zero. Seven numeric features in this file scale to [0, 1]. For example, `SessionsPerWeek` goes from [0, 19] to [0, 1]. Keep the categorical features and `EngagementLevel` labels as supplied for EDA.

Run `python -m pytest -q` for the contract and preprocessing tests, and run `python pipeline.py` for the local Prefect flow. The `ingest`, `basic-stats`, `impute-missing`, and `normalize` task logs show the work for this section.
