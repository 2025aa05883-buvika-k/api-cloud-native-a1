"""Central settings (dataset, target column, output folder, Prefect names). All modules import from here."""
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).parent
load_dotenv(ROOT / ".env")

# ---- Data -----------------------------------------------------------------
USE_TOY_DATA = os.getenv("USE_TOY_DATA", "false").lower() == "true"
DATA_PATH = Path(os.getenv("DATA_PATH", ROOT / "data" / "raw" / "dataset.csv"))
TARGET_COL = os.getenv("TARGET_COL", "churn" if USE_TOY_DATA else "EngagementLevel")
# comma-separated columns to drop at ingestion (IDs etc.), e.g. DROP_COLS=player_id,user_id
DROP_COLS = [c.strip() for c in os.getenv("DROP_COLS", "PlayerID").split(",") if c.strip()]

# ---- Outputs --------------------------------------------------------------
REPORTS_DIR = ROOT / "reports"
REPORTS_DIR.mkdir(exist_ok=True)

# ---- Prefect --------------------------------------------------------------
FLOW_NAME = "api-cloud-native-a1-pipeline"
DEPLOYMENT_NAME = "every-2-min"
SCHEDULE_SECONDS = 120  # assignment item 1.5: run every 2 minutes
