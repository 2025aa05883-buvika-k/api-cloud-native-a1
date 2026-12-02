"""Smoke tests so teammates can check they didn't break the contract.
Run:  pytest -q
"""
import pandas as pd

from stages import ingest_data, preprocess_data, run_eda


def test_ingest_returns_dataframe():
    df = ingest_data()
    assert isinstance(df, pd.DataFrame) and len(df) > 0


def test_preprocess_returns_dataframe_without_missing_numeric():
    df = preprocess_data(ingest_data())
    assert isinstance(df, pd.DataFrame)
    assert df.select_dtypes(include="number").isna().sum().sum() == 0


def test_eda_runs_and_returns_none():
    assert run_eda(preprocess_data(ingest_data())) is None
