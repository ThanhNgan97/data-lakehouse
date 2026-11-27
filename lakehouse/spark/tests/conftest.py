"""Make Spark runtime modules importable regardless of pytest working directory."""

from __future__ import annotations

import os
import sys
from pathlib import Path


SPARK_DIR = Path(__file__).resolve().parents[1]
if str(SPARK_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_DIR))

sys.path.insert(0, str(SPARK_DIR.parent))
os.environ.setdefault("API_MODELS_DIR", str(SPARK_DIR / "contracts" / "demo"))
