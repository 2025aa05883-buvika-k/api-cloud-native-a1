"""Data ingestion (assignment item 1.2): load the Kaggle dataset, with a local CSV fallback."""
from io import BytesIO
from pathlib import Path
from tempfile import NamedTemporaryFile
from zipfile import BadZipFile, ZipFile

import numpy as np
import pandas as pd
import requests

import config
from utils import get_logger


KAGGLE_URL = (
    "https://www.kaggle.com/api/v1/datasets/download/"
    "rabieelkharoua/predict-online-gaming-behavior-dataset?datasetVersionNumber=1"
)
KAGGLE_CSV = "online_gaming_behavior_dataset.csv"
KAGGLE_HEADERS = {"User-Agent": "api-cloud-native-a1/1.0", "Accept": "application/zip"}


def _toy_data() -> pd.DataFrame:
    """Small synthetic dataset for quick offline smoke tests (USE_TOY_DATA=true)."""
    rng = np.random.default_rng(42)
    n = 100
    return pd.DataFrame({
        "age": rng.integers(18, 70, n).astype(float),
        "income": rng.normal(50_000, 15_000, n).round(2),
        "plan": rng.choice(["basic", "premium"], n),
        config.TARGET_COL: rng.integers(0, 2, n),
    })


def _validate_input(df: pd.DataFrame) -> None:
    if df.empty:
        raise ValueError("The input dataset must contain at least one row.")
    if config.TARGET_COL not in df.columns:
        raise ValueError(f"Target column {config.TARGET_COL!r} is missing. Check TARGET_COL.")
    if df[config.TARGET_COL].isna().any():
        raise ValueError(f"Target column {config.TARGET_COL!r} contains missing labels.")


def _save_cache(csv_bytes: bytes, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # Write beside the cache so replacing it never exposes a partial download.
    with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp_path = Path(temp.name)
    try:
        temp_path.write_bytes(csv_bytes)
        temp_path.replace(path)
    finally:
        temp_path.unlink(missing_ok=True)


def _load_kaggle_or_cache() -> pd.DataFrame:
    log = get_logger()
    path = config.DATA_PATH
    log.info("Downloading the player engagement dataset from Kaggle (version 1)")
    try:
        response = requests.get(KAGGLE_URL, headers=KAGGLE_HEADERS, timeout=(5, 15))
        response.raise_for_status()
        with ZipFile(BytesIO(response.content)) as archive:
            csv_bytes = archive.read(KAGGLE_CSV)
        df = pd.read_csv(BytesIO(csv_bytes))
        _validate_input(df)
    except (requests.RequestException, BadZipFile, KeyError, ValueError) as download_error:
        log.warning("Kaggle download failed (%s). Using local fallback at %s.",
                    type(download_error).__name__, path)
        try:
            df = pd.read_csv(path)
            _validate_input(df)
        except (OSError, ValueError) as cache_error:
            raise RuntimeError(
                f"Kaggle download failed ({type(download_error).__name__}) and the "
                f"fallback at {path} could not be loaded. Restore internet access "
                f"or place {KAGGLE_CSV} at that path."
            ) from cache_error
        return df

    log.info("Loaded the dataset from Kaggle")
    try:
        _save_cache(csv_bytes, path)
    except OSError as cache_error:
        log.warning("Could not refresh the local fallback at %s: %s", path, cache_error)
    return df


def ingest_data() -> pd.DataFrame:
    log = get_logger()
    if config.TARGET_COL in config.DROP_COLS:
        raise ValueError(f"Remove the target column {config.TARGET_COL!r} from DROP_COLS.")

    if config.USE_TOY_DATA:
        log.info("Ingesting the small synthetic test dataset (set USE_TOY_DATA=false to use the real one)")
        df = _toy_data()
    else:
        df = _load_kaggle_or_cache()

    log.info(f"Input shape: {df.shape[0]} rows x {df.shape[1]} columns")
    drop = [c for c in config.DROP_COLS if c in df.columns]
    if drop:
        df = df.drop(columns=drop)
        log.info(f"Dropped ID/unused columns: {drop}")
    log.info(f"Ingested {df.shape[0]} rows x {df.shape[1]} columns")
    log.info(f"Input preview (first 3 rows):\n{df.head(3).to_string(index=False)}")
    return df
