"""
STAGE 1 - DATA INGESTION (assignment 1.1 + 1.2)            Owner: Member 1

CONTRACT (do not change the signature):
    ingest_data() -> pandas.DataFrame

TODO (Member 1):
    1. Pick the business problem + dataset (>= several thousand rows; e.g. Kaggle player engagement).
    2. Put the CSV at data/raw/dataset.csv (git-ignored).
    3. In .env set USE_TOY_DATA=false, TARGET_COL=<target column>, DROP_COLS=<id columns>.
    4. Adjust loading below if needed (separator, encoding, parsing dates, ...).
Until then the pipeline runs on the tiny placeholder dataset below.
"""
import numpy as np
import pandas as pd

import config
from utils import get_logger


def _placeholder_data() -> pd.DataFrame:
    """Tiny placeholder so the pipeline runs end to end before the real data exists."""
    rng = np.random.default_rng(42)
    n = 100
    return pd.DataFrame({
        "age": rng.integers(18, 70, n).astype(float),
        "income": rng.normal(50_000, 15_000, n).round(2),
        "plan": rng.choice(["basic", "premium"], n),
        config.TARGET_COL: rng.integers(0, 2, n),
    })


def ingest_data() -> pd.DataFrame:
    log = get_logger()
    if config.USE_TOY_DATA:
        log.info("Ingesting PLACEHOLDER dataset (set USE_TOY_DATA=false to use the real one)")
        df = _placeholder_data()
    else:
        log.info(f"Ingesting dataset from {config.DATA_PATH}")
        df = pd.read_csv(config.DATA_PATH)
    drop = [c for c in config.DROP_COLS if c in df.columns]
    if drop:
        df = df.drop(columns=drop)
        log.info(f"Dropped ID/unused columns: {drop}")
    log.info(f"Ingested {df.shape[0]} rows x {df.shape[1]} columns")
    return df
