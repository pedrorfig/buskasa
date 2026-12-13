"""Outliers by price per m², and the map's colour range."""
import pandas as pd

from src.app_classes import colour_range
from src.classes import price_per_area_fences


def test_fences_catch_listings_far_too_cheap_for_their_neighbours():
    # Rentals: skewed, so 1.5 IQR below the first quartile on a linear scale
    # is below zero and would keep a flat at R$ 5/m²
    rentals = pd.Series([40, 60, 70, 80, 90, 100, 120, 150, 200, 260, 5])
    linear_low = rentals.quantile(0.25) - 1.5 * (rentals.quantile(0.75) - rentals.quantile(0.25))
    low, high = price_per_area_fences(rentals)
    assert linear_low < 0 < low
    assert low > 5 and low < 40 and high > 260


def test_fences_ignore_listings_without_a_price():
    sales = pd.Series([9000, 10000, 11000, 12000, 13000, 0, 0])
    low, high = price_per_area_fences(sales)
    assert 0 < low < 9000 and high > 13000


def test_colour_range_leaves_out_the_extremes():
    prices = [0, 1] + list(range(8000, 16001, 100)) + [90000]
    low, high = colour_range(prices)
    assert 8000 <= low < 9000 and 15000 < high <= 16000
    assert colour_range([]) == (0.0, 1.0)
    assert colour_range([50, 50]) == (50.0, 51.0)
