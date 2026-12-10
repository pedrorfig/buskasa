"""Parsing of ZAP listings, against a fake listing in the API's current format."""
import datetime
import json
from pathlib import Path
from unittest import mock

import pandas as pd
import pytest

from src import extract
from src.classes import ZapItem, ZapNeighborhood, ZapPage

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


def test_parses_current_format(listing, zap_page):
    item = ZapItem(listing, zap_page)
    assert item.listing_id == "2700000001"
    # The title moved from listing.title to link.title
    assert item.description == "Apartamento reformado com 2 quartos em Botafogo"
    # updatedAt is no longer sent: fall back to createdAt
    assert item.listing_date == datetime.date(2026, 11, 20)
    assert item.updated_at == datetime.date(2026, 11, 20)
    assert item.price == 5500
    assert item.condo_fee == 900
    assert item.total_area_m2 == 80
    assert item.price_per_area == pytest.approx(68.75)
    assert (item.bedrooms, item.bathrooms, item.vacancies, item.floor) == (2, 2, 1, 5)
    assert item.unit_type == "APARTMENT"
    assert (item.city, item.neighborhood, item.state) == ("Rio de Janeiro", "Botafogo", "RJ")
    assert (item.street_address, item.street_number, item.location_type) == ("Rua Exemplo", 123, "Rua")
    assert item.latitude == pytest.approx(-22.95, abs=1e-3)
    assert item.longitude == pytest.approx(-43.18, abs=1e-3)
    assert item.url.startswith("https://www.zapimoveis.com.br/imovel/")
    assert item.n_nearby_bus_lanes == 3
    assert item.account_is_unlicensed is False


def test_still_reads_title_from_old_location(listing, zap_page):
    listing["listing"]["title"] = "Título antigo"
    assert ZapItem(listing, zap_page).description == "Título antigo"


def test_missing_coordinates_do_not_crash(listing, zap_page):
    del listing["listing"]["address"]["point"]
    item = ZapItem(listing, zap_page)
    assert item.n_nearby_bus_lanes is None


@pytest.mark.parametrize(
    "created", ["2025-11-30T21:13:44.416Z", "2020-01-01T00:00:00Z"]
)
def test_account_date_with_or_without_milliseconds(listing, zap_page, created):
    listing["account"]["createdDate"] = created
    item = ZapItem(listing, zap_page)
    assert item.recent_account is False


def test_recent_account(listing, zap_page):
    created = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=3)
    listing["account"]["createdDate"] = created.strftime("%Y-%m-%dT%H:%M:%S.123Z")
    assert ZapItem(listing, zap_page).recent_account is True


@pytest.mark.parametrize(
    "complement, low, high",
    [
        ("de 1001 a 99999 - lado ímpar", 1001, 1101),  # 99999 means "to the end"
        ("até 99999", 1, 1),  # no usable bound left
        ("de 200 a 400", 200, 400),
    ],
)
def test_placeholder_street_number_is_estimated(listing, zap_page, complement, low, high):
    listing["link"]["data"]["streetNumber"] = "99999"
    zap_page.zap_search.existing_zip_codes = pd.DataFrame(
        {"complement": [complement]}, index=[listing["listing"]["address"]["zipCode"]]
    )
    for _ in range(20):
        assert low <= ZapItem(listing, zap_page).street_number <= high
