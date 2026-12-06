"""Contract + regression tests for the stages (no network needed).  Run:  pytest -q"""
import pandas as pd
import pytest

import config
from stages import (bin_features, categorical_analysis, correlation_analysis, encode_features,
                    feature_importance, impute_missing, normalize_data, run_eda, show_basic_stats,
                    visualize)
from stages import eda


class RecordingLogger:
    def __init__(self):
        self.messages = []

    def _add(self, msg, *args):
        self.messages.append(str(msg))

    info = warning = error = _add


@pytest.fixture
def recorder(monkeypatch):
    rec = RecordingLogger()
    monkeypatch.setattr(eda, "get_logger", lambda: rec)
    return rec


def test_stage_contracts_follow_pipeline_order(player_df):
    assert show_basic_stats(player_df) is None
    clean = impute_missing(player_df)
    scaled = normalize_data(clean)
    assert correlation_analysis(scaled) is None
    binned = bin_features(clean)
    assert isinstance(binned, pd.DataFrame)
    assert categorical_analysis(binned) is None
    assert visualize(clean) is None
    encoded = encode_features(scaled)
    assert isinstance(encoded, pd.DataFrame) and config.TARGET_COL in encoded.columns
    assert feature_importance(encoded) is None


def test_eda_stages_do_not_modify_their_input(player_df):
    clean = impute_missing(player_df)
    before = clean.copy()
    for stage in (correlation_analysis, categorical_analysis, visualize, bin_features, encode_features):
        stage(clean)
        pd.testing.assert_frame_equal(clean, before)


def test_bins_are_eda_only_and_never_reach_feature_importance(player_df):
    clean = impute_missing(player_df)
    binned = bin_features(clean)
    assert len([c for c in binned.columns if c.endswith("_bin")]) == 6  # 6 continuous features
    encoded = encode_features(binned)  # even if bins are passed in, they are dropped
    assert not any("_bin" in c for c in encoded.columns)
    assert not any(pd.api.types.is_string_dtype(t) or t == object for t in encoded.dtypes)


def test_encoding_keeps_target_as_ordered_integers(player_df):
    encoded = encode_features(impute_missing(player_df))
    assert set(encoded[config.TARGET_COL].unique()) <= {0, 1, 2}
    assert "Gender_Male" in encoded.columns and "Gender" not in encoded.columns


def test_binning_uses_real_units_when_given_clean_data(player_df):
    binned = bin_features(impute_missing(player_df))
    edges = binned["Age_bin"].cat.categories
    assert edges[0].left < 16 and edges[-1].right == 49  # years, not 0-1


def test_eda_findings_go_through_the_run_logger(player_df, recorder):
    """Regression: a module-level logger sent EDA output nowhere on the Prefect dashboard."""
    clean = impute_missing(player_df)
    run_eda(clean)
    text = "\n".join(recorder.messages)
    for expected in ("Pearson correlation matrix", "Chi-square test", "One-way ANOVA",
                     "Equal-width binning", "Saved", "Top 10 features by impurity"):
        assert expected in text, f"missing log message: {expected}"


def test_chi_square_reports_every_categorical_feature_and_binned_numeric(player_df, recorder):
    categorical_analysis(bin_features(impute_missing(player_df)))
    table = next(m for m in recorder.messages if m.startswith("Chi-square"))
    for feature in ("Gender", "Location", "GameGenre", "GameDifficulty", "InGamePurchases",
                    "SessionsPerWeek_bin"):
        assert feature in table
    assert "EngagementLevel_bin" not in table


def test_charts_are_written(player_df):
    visualize(impute_missing(player_df))
    names = {p.name for p in config.REPORTS_DIR.glob("*.png")}
    assert {"univariate_numeric_histograms.png", "univariate_categorical_counts.png",
            "bivariate_boxplots_by_target.png", "bivariate_categorical_vs_target.png"} <= names


def test_stages_also_work_on_the_toy_dataset(monkeypatch):
    """USE_TOY_DATA=true must still run end to end (different column names, numeric target)."""
    from stages.ingestion import _toy_data
    monkeypatch.setattr(config, "TARGET_COL", "churn")
    toy = impute_missing(_toy_data())
    run_eda(toy)


def test_stages_save_their_results_as_valid_json(player_df):
    import json
    import results_store
    clean = impute_missing(player_df)
    scaled = normalize_data(clean)
    show_basic_stats(player_df)
    run_eda(clean)
    encode_features(scaled)
    raw = results_store.results_path().read_text(encoding="utf8")
    assert "NaN" not in raw and "Infinity" not in raw
    saved = json.loads(raw)
    assert {"dataset", "imputation", "normalization", "correlation", "binning", "chi_square", "anova",
            "encoding", "feature_importance"} <= set(saved)
    assert saved["encoding"]["target_mapping"] == {"Low": 0, "Medium": 1, "High": 2}


def test_a_problem_saving_results_never_breaks_a_stage(player_df, monkeypatch):
    import results_store

    def locked(*args, **kwargs):
        raise PermissionError("file is locked")  # e.g. a cloud-sync client holding the file on Windows

    monkeypatch.setattr(results_store.os, "replace", locked)
    scaled = normalize_data(impute_missing(player_df))
    assert scaled.shape == player_df.shape
