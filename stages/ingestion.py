"""
STAGE 1 - DATA INGESTION                                   Owner: Person 1

CONTRACT (do not change the signature):
    ingest_data() -> pandas.DataFrame

Replace the toy generator with the real Kaggle dataset:
    1. Download the CSV into data/raw/dataset.csv   (it is git-ignored)
    2. Set USE_TOY_DATA=false and TARGET_COL=<your target> in .env
The rest of the pipeline then picks it up automatically.
"""
import numpy as np
import pandas as pd

import config
from utils import get_logger


def _make_toy_data(n: int = 500, seed: int = 42) -> pd.DataFrame:
    """Synthetic customer-churn-like data, with a few missing values on purpose."""
    rng = np.random.default_rng(seed)
    df = pd.DataFrame({
        "age": rng.integers(18, 70, n).astype(float),
        "income": rng.normal(50_000, 15_000, n).round(2),
        "tenure_months": rng.integers(1, 72, n).astype(float),
        "monthly_charges": rng.normal(70, 20, n).round(2),
        "plan": rng.choice(["basic", "standard", "premium"], n),
        "region": rng.choice(["north", "south", "east", "west"], n),
    })
    # target depends (noisily) on a few features so feature importance is meaningful
    score = -0.04 * df["tenure_months"] + 0.02 * df["monthly_charges"] + rng.normal(0, 0.5, n)
    df[config.TARGET_COL] = (score > score.median()).astype(int)
    # inject missing values
    for col in ["age", "income", "monthly_charges"]:
        df.loc[rng.choice(n, size=n // 20, replace=False), col] = np.nan
    return df


def ingest_data() -> pd.DataFrame:
    log = get_logger()
    if config.USE_TOY_DATA:
        log.info("Ingesting TOY dataset (set USE_TOY_DATA=false to use the real one)")
        df = _make_toy_data()
    else:
        log.info(f"Ingesting dataset from {config.DATA_PATH}")
        df = pd.read_csv(config.DATA_PATH)
    log.info(f"Ingested {df.shape[0]} rows x {df.shape[1]} columns")
    return df
