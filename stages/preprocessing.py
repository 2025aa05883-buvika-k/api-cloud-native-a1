"""
STAGE 2 - PRE-PROCESSING                                   Owner: Person 1

CONTRACT (do not change the signature):
    preprocess_data(df: DataFrame) -> DataFrame

Assignment checklist (1.3): summary statistics, missing values check,
impute missing numeric values, display data types, normalize data.
Log everything with `log.info(...)` - it shows up on the Prefect dashboard.
"""
import pandas as pd

import config
from utils import get_logger


def preprocess_data(df: pd.DataFrame) -> pd.DataFrame:
    log = get_logger()
    df = df.copy()

    # 1. Data types
    log.info(f"Data types:\n{df.dtypes.to_string()}")

    # 2. Summary statistics
    log.info(f"Summary statistics:\n{df.describe(include='all').T.to_string()}")

    # 3. Missing values (before)
    missing = df.isna().sum()
    log.info(f"Missing values BEFORE imputation:\n{missing[missing > 0].to_string() or 'none'}")

    # 4. Impute: median for numeric, mode for categorical
    num_cols = df.select_dtypes(include="number").columns.drop(config.TARGET_COL, errors="ignore")
    cat_cols = df.select_dtypes(exclude="number").columns
    for col in num_cols:
        df[col] = df[col].fillna(df[col].median())
    for col in cat_cols:
        if df[col].isna().any():
            df[col] = df[col].fillna(df[col].mode().iloc[0])
    log.info(f"Missing values AFTER imputation: {int(df.isna().sum().sum())}")

    # 5. Normalize numeric features (min-max to [0, 1]); target is left untouched
    for col in num_cols:
        lo, hi = df[col].min(), df[col].max()
        df[col] = (df[col] - lo) / (hi - lo) if hi > lo else 0.0
    log.info(f"Normalized {len(num_cols)} numeric columns (min-max)")

    return df
