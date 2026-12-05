"""End-to-end: run the real Prefect flow (temporary local Prefect server), offline."""
from unittest.mock import Mock

import requests
from prefect.testing.utilities import prefect_test_harness

import config
from pipeline import ds_pipeline
from stages import ingestion
from tests.conftest import make_player_frame


def test_flow_runs_end_to_end_offline(tmp_path, monkeypatch):
    csv = tmp_path / "dataset.csv"
    make_player_frame().to_csv(csv, index=False)
    monkeypatch.setattr(config, "DATA_PATH", csv)
    monkeypatch.setattr(ingestion.requests, "get", Mock(side_effect=requests.ConnectionError))

    with prefect_test_harness():
        state = ds_pipeline(return_state=True)

    assert state.is_completed()
    assert len(list(config.REPORTS_DIR.glob("*.png"))) >= 6
