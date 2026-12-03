"""
STAGE 2 - PRE-PROCESSING (assignment 1.3)                  Owner: Member 1

Each function is its own Prefect task in pipeline.py (shows separately on the dashboard).
KEEP THE SIGNATURES; replace the bodies. Log with `log.info(...)`, not print().
Remove the `todo(...)` line once you've implemented a function.

    show_basic_stats(df) -> None        TODO: shape, dtypes, summary statistics, missing values
    impute_missing(df)   -> DataFrame   TODO: fill missing numeric values (median/mean); categorical (mode)
    normalize_data(df)   -> DataFrame   TODO: scale numeric features (min-max or z-score), leave target alone
"""
import pandas as pd

import config
from utils import get_logger, todo


def show_basic_stats(df: pd.DataFrame) -> None:
    log = get_logger()
    log.info(f"Dataset shape: {df.shape[0]} rows x {df.shape[1]} columns")
    todo("Member 1", "show_basic_stats")  # TODO: dtypes, df.describe(), missing counts


def impute_missing(df: pd.DataFrame) -> pd.DataFrame:
    todo("Member 1", "impute_missing")  # TODO: impute missing numeric (and categorical) values
    return df


def normalize_data(df: pd.DataFrame) -> pd.DataFrame:
    todo("Member 1", "normalize_data")  # TODO: normalize numeric columns except config.TARGET_COL
    return df


def preprocess_data(df: pd.DataFrame) -> pd.DataFrame:
    """Convenience wrapper (used by tests / standalone runs)."""
    show_basic_stats(df)
    return normalize_data(impute_missing(df))
