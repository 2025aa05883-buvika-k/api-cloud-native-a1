from io import BytesIO
from unittest.mock import Mock
from zipfile import ZipFile

import pandas as pd
import pytest
import requests

import config
from stages import impute_missing, ingest_data, normalize_data
from stages import ingestion


@pytest.fixture
def cache_path(tmp_path, monkeypatch):
    path = tmp_path / "data" / "dataset.csv"
    monkeypatch.setattr(config, "USE_TOY_DATA", False)
    monkeypatch.setattr(config, "DATA_PATH", path)
    monkeypatch.setattr(config, "TARGET_COL", "EngagementLevel")
    monkeypatch.setattr(config, "DROP_COLS", ["PlayerID"])
    return path


CSV = b"PlayerID,SessionsPerWeek,EngagementLevel\n1,3,Low\n"


def test_kaggle_download_creates_cache_and_drops_identifier(cache_path, monkeypatch):
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr(ingestion.KAGGLE_CSV, CSV)
    download = Mock(return_value=Mock(content=buffer.getvalue()))
    monkeypatch.setattr(ingestion.requests, "get", download)

    expected = pd.DataFrame({"SessionsPerWeek": [3], "EngagementLevel": ["Low"]})
    pd.testing.assert_frame_equal(ingest_data(), expected)
    download.assert_called_once_with(
        ingestion.KAGGLE_URL, headers=ingestion.KAGGLE_HEADERS, timeout=(5, 15)
    )
    assert cache_path.read_bytes() == CSV


@pytest.mark.parametrize("download", [
    Mock(side_effect=requests.ConnectionError),
    Mock(return_value=Mock(content=b"Not a ZIP")),
])
def test_unavailable_or_invalid_download_uses_cache(cache_path, monkeypatch, download):
    cache_path.parent.mkdir()
    cache_path.write_bytes(CSV)
    monkeypatch.setattr(ingestion.requests, "get", download)

    assert ingest_data().to_dict("records") == [{"SessionsPerWeek": 3, "EngagementLevel": "Low"}]
    assert cache_path.read_bytes() == CSV


def test_missing_cache_explains_how_to_recover(cache_path, monkeypatch):
    monkeypatch.setattr(ingestion.requests, "get", Mock(side_effect=requests.Timeout))
    with pytest.raises(RuntimeError, match=r"fallback.*Restore internet access"):
        ingest_data()


def test_imputation_and_scaling_preserve_engagement_labels(monkeypatch):
    monkeypatch.setattr(config, "TARGET_COL", "EngagementLevel")
    raw = pd.DataFrame({
        "SessionsPerWeek": pd.Series([2, pd.NA, 7], dtype="Int64"),
        "GameGenre": ["Action", None, "Action"],
        "Constant": [5, 5, 5],
        "EngagementLevel": ["Low", "Medium", "High"],
    })

    imputed = impute_missing(raw)
    assert imputed["SessionsPerWeek"].tolist() == [2, 4.5, 7]
    assert imputed["GameGenre"].tolist() == ["Action"] * 3
    assert raw.isna().sum().sum() == 2

    scaled = normalize_data(imputed)
    assert scaled["SessionsPerWeek"].tolist() == [0, 0.5, 1]
    assert scaled["Constant"].tolist() == [0, 0, 0]
    pd.testing.assert_series_equal(scaled["GameGenre"], imputed["GameGenre"])
    pd.testing.assert_series_equal(scaled["EngagementLevel"], raw["EngagementLevel"])


def test_imputation_explains_feature_with_no_observed_values(monkeypatch):
    monkeypatch.setattr(config, "TARGET_COL", "EngagementLevel")
    raw = pd.DataFrame({"SessionsPerWeek": [None], "EngagementLevel": ["Low"]})

    with pytest.raises(ValueError, match="SessionsPerWeek.*entirely missing"):
        impute_missing(raw)
