"""Contract tests: each stage keeps its signature/return type, so the pipeline never breaks.
Run:  pytest -q
Owners: once you implement your functions, add stricter checks for them below.
"""
import pandas as pd

import config
from stages import (bin_features, categorical_analysis, correlation_analysis, encode_features,
                    feature_importance, impute_missing, ingest_data, normalize_data,
                    show_basic_stats, visualize)


def test_ingest_returns_dataframe_with_target():
    df = ingest_data()
    assert isinstance(df, pd.DataFrame) and len(df) > 0
    assert config.TARGET_COL in df.columns


def test_stage_contracts_chain():
    df = ingest_data()
    assert show_basic_stats(df) is None
    df = impute_missing(df)
    assert isinstance(df, pd.DataFrame)
    df = normalize_data(df)
    assert isinstance(df, pd.DataFrame)
    assert correlation_analysis(df) is None
    assert categorical_analysis(df) is None
    assert visualize(df) is None
    df = bin_features(df)
    assert isinstance(df, pd.DataFrame)
    df = encode_features(df)
    assert isinstance(df, pd.DataFrame)
    assert config.TARGET_COL in df.columns
    assert feature_importance(df) is None
