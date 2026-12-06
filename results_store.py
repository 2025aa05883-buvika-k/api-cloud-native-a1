"""Saves the key results of every pipeline stage as JSON (reports/pipeline_results.json).

The Prefect flow writes these results on each run; the custom API (api/custom_api.py) reads and
serves them. Saving never raises: a problem writing the file must not fail the pipeline.
"""
import json
import math
import os
from datetime import datetime, timezone

import numpy as np
import pandas as pd

import config
from utils import get_logger

RESULTS_FILE = "pipeline_results.json"


def results_path():
    return config.REPORTS_DIR / RESULTS_FILE


def _plain(obj):
    """Convert numpy / pandas values to plain JSON types (NaN and infinity become null)."""
    if obj is pd.NA:
        return None
    if isinstance(obj, dict):
        return {str(k): _plain(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [_plain(v) for v in obj]
    if isinstance(obj, pd.Series):
        return _plain(obj.to_dict())
    if isinstance(obj, pd.DataFrame):
        return _plain(obj.to_dict(orient="records"))
    if isinstance(obj, np.generic):
        obj = obj.item()
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if obj is None or isinstance(obj, (str, int, bool)):
        return obj
    return str(obj)  # e.g. pandas Interval / Timestamp


def load_results() -> dict | None:
    """All saved results, or None if the pipeline has not produced any yet."""
    try:
        return json.loads(results_path().read_text(encoding="utf8"))
    except (OSError, ValueError):
        return None


def record(section: str, data: dict) -> None:
    """Store `data` under `section` (replacing the previous run's section) with a timestamp."""
    try:
        current = load_results() or {}
        current[section] = {"updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                            **_plain(data)}
        temporary = results_path().with_suffix(".tmp")
        temporary.write_text(json.dumps(current, indent=2), encoding="utf8")
        os.replace(temporary, results_path())  # atomic: the API never reads a half-written file
    except OSError as exc:
        get_logger().warning(f"Could not save the {section!r} results: {exc}")
