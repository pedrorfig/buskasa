"""Parsing of ZAP listings, against a fake listing in the API's current format."""
import copy
import datetime

import pandas as pd
import pytest

from src.classes import ZapItem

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


def test_precision_is_kept(listing, zap_page):
    assert ZapItem(listing, zap_page).precision == "exact"


def with_areas(listing, usable, total=None, description=None):
    listing = copy.deepcopy(listing)
    listing["listing"]["usableAreas"] = [usable]
    listing["listing"]["totalAreas"] = [total] if total else []
    if description is not None:
        listing["listing"]["description"] = description
    return listing


def test_smaller_area_in_description_is_used(listing, zap_page):
    item = ZapItem(with_areas(listing, 400, description="Lindo apto de 40m²."), zap_page)
    assert (item.total_area_m2, item.advertised_area_m2, item.area_source) == (40, 400, "description")
    assert item.price_per_area == round(item.price / 40, 2)


def test_area_without_description_is_the_advertised_one(listing, zap_page):
    item = ZapItem(with_areas(listing, 198, description="Apartamento amplo"), zap_page)
    assert (item.total_area_m2, item.area_source) == (198, "listing")


def test_smaller_total_area_is_used(listing, zap_page):
    item = ZapItem(with_areas(listing, 198, total=150), zap_page)
    assert (item.total_area_m2, item.area_source) == (150, "total_areas")


def test_description_is_not_saved(listing, zap_page):
    from src import transform
    item = ZapItem(with_areas(listing, 198, description="Apartamento de 98m²"), zap_page)
    columns = transform.convert_to_dataframe([item]).columns
    assert "_description" not in columns
    assert {"advertised_area_m2", "area_source"} <= set(columns)
