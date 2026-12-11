import os
import sys
from pathlib import Path

# src.database builds its engine on import; it never connects in these tests
os.environ.setdefault("DB_USER", "test")
os.environ.setdefault("DB_PASS", "test")
os.environ.setdefault("MAPBOX_TOKEN", "test")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


import json  # noqa: E402
from unittest import mock  # noqa: E402

import pandas as pd  # noqa: E402
import pytest  # noqa: E402

from src import classes, extract  # noqa: E402
from src.classes import ZapNeighborhood, ZapPage  # noqa: E402

FIXTURE = Path(__file__).parent / "fixtures" / "zap_listing_2026_12.json"


@pytest.fixture
def listing():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


@pytest.fixture
def zap_page():
    neighborhood = ZapNeighborhood(
        "Rio de Janeiro", "Rio de Janeiro", "Botafogo",
        extract.get_unit_type("APARTMENT"), extract.get_unit_type_v3("APARTMENT"),
        extract.get_unit_subtype("APARTMENT"), "RENTAL", 20000, 2000, 30, 1,
    )
    empty_cells = pd.DataFrame(columns=["min_lat", "max_lat", "min_lon", "max_lon"])
    neighborhood.existing_image_analysis = empty_cells
    neighborhood.existing_traffic_analysis = empty_cells
    neighborhood.existing_zip_codes = pd.DataFrame(columns=["complement"])
    return ZapPage(0, neighborhood)


@pytest.fixture(autouse=True)
def no_network():
    # Satellite image, parks and bus lines all come from external APIs
    with mock.patch.object(extract, "get_sat_image", return_value=None), \
         mock.patch.object(extract, "is_next_to_park", return_value=True), \
         mock.patch.object(extract, "get_n_bus_lines", return_value=3):
        yield


@pytest.fixture(autouse=True)
def no_request_spacing(monkeypatch):
    # The spacing between ZAP requests would only slow the tests down
    monkeypatch.setattr(classes, "MIN_SECONDS_BETWEEN_REQUESTS", 0)
