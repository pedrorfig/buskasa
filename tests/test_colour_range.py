"""The map's colour range."""
from src.app_classes import colour_range


def test_colour_range_leaves_out_the_extremes():
    prices = [0, 1] + list(range(8000, 16001, 40)) + [90000]
    low, high = colour_range(prices)
    assert 8000 <= low < 9000 and 15000 < high <= 16000
    assert colour_range([]) == (0.0, 1.0)
    assert colour_range([50, 50]) == (50.0, 51.0)
