"""Compatibility re-export cho notebooks/forecasting/01_forecast_summary.ipynb."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from forecasting.metrics import *  # noqa: E402,F403
