import os
import sys
from pathlib import Path

# src.database builds its engine on import; it never connects in these tests
os.environ.setdefault("DB_USER", "test")
os.environ.setdefault("DB_PASS", "test")
os.environ.setdefault("MAPBOX_TOKEN", "test")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
