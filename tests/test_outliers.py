"""Outliers by price per m², and the map's colour range."""
import pandas as pd
import pytest

from src.app_classes import colour_range
from src.classes import price_per_area_fences


def test_fences_are_the_1st_and_99th_percentile_of_priced_listings():
    prices = pd.Series(list(range(1, 101)) + [0, 0])
    low, high = price_per_area_fences(prices)
    assert (low, high) == (pytest.approx(1.99), pytest.approx(99.01))


def test_colour_range_leaves_out_the_extremes():
    prices = [0, 1] + list(range(8000, 16001, 100)) + [90000]
    low, high = colour_range(prices)
    assert 8000 <= low < 9000 and 15000 < high <= 16000
    assert colour_range([]) == (0.0, 1.0)
    assert colour_range([50, 50]) == (50.0, 51.0)
