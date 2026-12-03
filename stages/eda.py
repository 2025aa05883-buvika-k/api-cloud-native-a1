"""
STAGE 3 - EXPLORATORY DATA ANALYSIS (assignment 1.4)       Owner: Member 2

Each function is its own Prefect task in pipeline.py, run in this order:
    correlation_analysis -> categorical_analysis -> visualize
    -> bin_features -> encode_features -> feature_importance

KEEP THE SIGNATURES; replace the bodies. Log findings with `log.info(...)`, save charts with
`_save(fig, "name.png")` (goes to reports/, git-ignored). Remove the `todo(...)` line once done.

    correlation_analysis(df) -> None       TODO: correlation coefficients (Pearson matrix + heatmap)
    categorical_analysis(df) -> None       TODO: numeric-vs-categorical relations, chi-square tests
    visualize(df)            -> None       TODO: univariate + bivariate charts
    bin_features(df)         -> DataFrame  TODO: binning (equal-width and/or equal-frequency)
    encode_features(df)      -> DataFrame  TODO: encode categoricals (e.g. one-hot), keep the target column
    feature_importance(df)   -> None       TODO: feature importance (e.g. RandomForest); df is the ENCODED frame
"""
import matplotlib

matplotlib.use("Agg")  # headless: no display needed inside the pipeline
import matplotlib.pyplot as plt  # noqa: E402,F401
import pandas as pd  # noqa: E402

import config  # noqa: E402,F401
from utils import get_logger, todo  # noqa: E402,F401


def _save(fig, name: str) -> None:
    fig.tight_layout()
    fig.savefig(config.REPORTS_DIR / name, dpi=120)
    plt.close(fig)


def correlation_analysis(df: pd.DataFrame) -> None:
    todo("Member 2", "correlation_analysis")


def categorical_analysis(df: pd.DataFrame) -> None:
    todo("Member 2", "categorical_analysis")


def visualize(df: pd.DataFrame) -> None:
    todo("Member 2", "visualize")


def bin_features(df: pd.DataFrame) -> pd.DataFrame:
    todo("Member 2", "bin_features")
    return df


def encode_features(df: pd.DataFrame) -> pd.DataFrame:
    todo("Member 2", "encode_features")
    return df


def feature_importance(df: pd.DataFrame) -> None:
    todo("Member 2", "feature_importance")


def run_eda(df: pd.DataFrame) -> None:
    """Convenience wrapper (used by tests / standalone runs)."""
    correlation_analysis(df)
    categorical_analysis(df)
    visualize(df)
    feature_importance(encode_features(bin_features(df)))
