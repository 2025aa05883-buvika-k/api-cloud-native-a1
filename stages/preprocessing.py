"""Data pre-processing (assignment item 1.3): summary statistics, data types, missing values,
imputation of missing data, and normalization."""

import pandas as pd

import config
from utils import get_logger


def show_basic_stats(df: pd.DataFrame) -> None:
    log = get_logger()
    log.info(f"Dataset shape: {df.shape[0]} rows x {df.shape[1]} columns")
    profile = pd.DataFrame({"dtype": df.dtypes.astype(str), "missing": df.isna().sum()})
    log.info(f"Data types and missing counts before imputation:\n{profile.to_string()}")

    numeric = df.select_dtypes(include="number")
    if not numeric.empty:
        log.info(f"Numeric summary:\n{numeric.describe().T.round(3).to_string()}")
    categorical = df.select_dtypes(exclude="number")
    if not categorical.empty:
        log.info(f"Categorical summary:\n{categorical.describe().T.to_string()}")


def impute_missing(df: pd.DataFrame) -> pd.DataFrame:
    """Use medians for numeric features and modes for categorical features."""
    log = get_logger()
    result = df.copy()
    features = result.drop(columns=[config.TARGET_COL], errors="ignore")
    numeric_cols = features.select_dtypes(include="number").columns
    missing_before = features.isna().sum()
    for column, count in missing_before[missing_before > 0].items():
        values = features[column]
        observed = values.dropna()
        if observed.empty:
            raise ValueError(f"Feature {column!r} is entirely missing and cannot be imputed.")

        if column in numeric_cols:
            fill_value = observed.median()
            # A nullable integer column may have a fractional median.
            if pd.api.types.is_integer_dtype(values.dtype) and fill_value % 1:
                values = values.astype("float64")
            method = "median"
        else:
            fill_value = observed.mode().iloc[0]
            method = "mode"
        result[column] = values.fillna(fill_value)
        log.info(f"Imputed {count} values in {column} with {method} {fill_value!r}")

    log.info(
        f"Missing feature values: {int(missing_before.sum())} before imputation, "
        f"{int(result[features.columns].isna().sum().sum())} after imputation"
    )
    return result


def normalize_data(df: pd.DataFrame) -> pd.DataFrame:
    """Min-max scale numeric features, mapping constant features to zero."""
    log = get_logger()
    result = df.copy()
    numeric = df.select_dtypes(include="number").drop(columns=[config.TARGET_COL], errors="ignore")
    if numeric.shape[1] == 0:
        log.info("No numeric features to normalize.")
        return result

    numeric = numeric.astype("float64")
    minimums = numeric.min()
    spans = numeric.max() - minimums
    scaled = (numeric - minimums) / spans.mask(spans.eq(0), 1.0)
    result[scaled.columns] = scaled

    bounds = pd.DataFrame({
        "raw_min": minimums,
        "raw_max": numeric.max(),
        "scaled_min": scaled.min(),
        "scaled_max": scaled.max(),
    })
    log.info(f"Min-max scaling for {len(scaled.columns)} numeric features:\n{bounds.round(4).to_string()}")
    return result


def preprocess_data(df: pd.DataFrame) -> pd.DataFrame:
    """Run the preprocessing stages outside the Prefect flow."""
    show_basic_stats(df)
    return normalize_data(impute_missing(df))
