"""Shared fixtures: a small synthetic copy of the player dataset so tests never touch the network."""
import numpy as np
import pandas as pd
import pytest

import config


def make_player_frame(n: int = 600, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    df = pd.DataFrame({
        "PlayerID": np.arange(n),
        "Age": rng.integers(15, 50, n),
        "Gender": rng.choice(["Male", "Female"], n),
        "Location": rng.choice(["USA", "Europe", "Asia", "Other"], n),
        "GameGenre": rng.choice(["Sports", "Action", "Strategy", "Simulation", "RPG"], n),
        "PlayTimeHours": rng.uniform(0, 24, n),
        "InGamePurchases": rng.binomial(1, 0.2, n),
        "GameDifficulty": rng.choice(["Easy", "Medium", "Hard"], n),
        "SessionsPerWeek": rng.integers(0, 20, n),
        "AvgSessionDurationMinutes": rng.integers(10, 180, n),
        "PlayerLevel": rng.integers(1, 100, n),
        "AchievementsUnlocked": rng.integers(0, 50, n),
    })
    score = df.SessionsPerWeek / 19 * 0.6 + df.AvgSessionDurationMinutes / 179 * 0.4 + rng.normal(0, 0.1, n)
    df["EngagementLevel"] = pd.cut(score, [-9, 0.38, 0.62, 9], labels=["Low", "Medium", "High"]).astype(str)
    return df


@pytest.fixture(autouse=True)
def player_settings(monkeypatch, tmp_path):
    """Real-dataset settings + charts written to a temp folder."""
    monkeypatch.setattr(config, "USE_TOY_DATA", False)
    monkeypatch.setattr(config, "TARGET_COL", "EngagementLevel")
    monkeypatch.setattr(config, "DROP_COLS", ["PlayerID"])
    reports = tmp_path / "reports"
    reports.mkdir()
    monkeypatch.setattr(config, "REPORTS_DIR", reports)


@pytest.fixture
def player_df() -> pd.DataFrame:
    """What the pipeline sees after ingestion: 12 columns, PlayerID already dropped."""
    return make_player_frame().drop(columns=["PlayerID"])
