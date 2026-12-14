"""Parsing of ZAP listings, against a fake listing in the API's current format."""
import datetime
from unittest import mock

import pandas as pd
import pytest

from src.classes import ZapItem, ZipLookupUnavailable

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


@pytest.mark.parametrize(
    "given, estimated",
    [("120", False), ("99999", True), ("", True), ("s/n", True)],
)
def test_street_number_is_flagged_when_estimated(listing, zap_page, given, estimated):
    listing["link"]["data"]["streetNumber"] = given
    zap_page.zap_search.existing_zip_codes = pd.DataFrame(
        {"complement": ["de 200 a 400"]}, index=[listing["listing"]["address"]["zipCode"]]
    )
    assert ZapItem(listing, zap_page).street_number_is_estimated is estimated


def test_listings_with_estimated_numbers_are_deduplicated(zap_page):
    """Two ads of one home, each given a different random number, are one."""
    same_home = dict(bedrooms=2, bathrooms=1, total_area_m2=70,
                     street_address="Rua X", floor=3)
    zap_page.zap_search.listings_to_add = pd.DataFrame([
        dict(same_home, listing_id="a", price=1000, street_number=210, street_number_is_estimated=True),
        dict(same_home, listing_id="b", price=900, street_number=380, street_number_is_estimated=True),
        # Real, different numbers are different buildings
        dict(same_home, listing_id="c", price=950, street_number=10, street_number_is_estimated=False),
        dict(same_home, listing_id="d", price=950, street_number=12, street_number_is_estimated=False),
    ])
    zap_page.zap_search.remove_duplicated_listings()
    kept = zap_page.zap_search.listings_to_add
    assert sorted(kept["listing_id"]) == ["b", "c", "d"]
    assert "_number_key" not in kept.columns


def test_map_cell_figures_ignore_the_coordinate_noise(listing, zap_page):
    """
    The point sits on the edge of a bus-lane cell. The noise added to the
    shown coordinates must not move it into the next cell, or its figures
    (and so its row) would change from run to run.
    """
    search = zap_page.zap_search
    search.existing_traffic_analysis = pd.DataFrame(
        [{"min_lat": -22.951, "max_lat": -22.95, "min_lon": -43.181, "max_lon": -43.18,
          "n_nearby_bus_lanes": 7}]
    )
    search.existing_image_analysis = pd.DataFrame(
        [{"min_lat": -22.96, "max_lat": -22.95, "min_lon": -43.19, "max_lon": -43.18,
          "green_density": 0.4, "is_next_to_park": False}]
    )
    for _ in range(20):
        item = ZapItem(listing, zap_page)
        assert (item.n_nearby_bus_lanes, item.green_density, item.is_next_to_park) == (7, 0.4, False)
    assert (item.latitude, item.longitude) != (-22.95, -43.18)  # the shown point still moves


def test_same_duplicate_is_kept_whatever_the_order(zap_page):
    """Two ads of one home at one price: the same one must win every run."""
    same_home = dict(bedrooms=2, bathrooms=1, total_area_m2=70, street_address="Rua X",
                     floor=3, price=900, street_number=10, street_number_is_estimated=False)
    rows = [dict(same_home, listing_id=i) for i in ("2900000002", "2900000001", "2900000003")]
    kept = set()
    for order in (rows, rows[::-1], rows[1:] + rows[:1]):
        zap_page.zap_search.listings_to_add = pd.DataFrame(order)
        zap_page.zap_search.remove_duplicated_listings()
        kept.update(zap_page.zap_search.listings_to_add["listing_id"])
    assert kept == {"2900000001"}


def test_ads_counting_bathrooms_differently_are_duplicates(zap_page):
    """Two agencies' ads of one house: same street, number, size and rooms."""
    same_home = dict(bedrooms=3, total_area_m2=240, street_address="Rua X", floor=0,
                     street_number=487, street_number_is_estimated=False)
    zap_page.zap_search.listings_to_add = pd.DataFrame([
        dict(same_home, listing_id="a", bathrooms=3, price=1325000),
        dict(same_home, listing_id="b", bathrooms=1, price=1200000),
        # Another size at the same address is another home
        dict(same_home, listing_id="c", bathrooms=1, price=1200000, total_area_m2=180),
    ])
    zap_page.zap_search.remove_duplicated_listings()
    kept = zap_page.zap_search.listings_to_add.set_index("listing_id")
    assert sorted(kept.index) == ["b", "c"]
    # The kept ad knows the home had two, and what the dearer one asked
    assert (kept.loc["b", "n_ads"], kept.loc["b", "highest_ad_price"]) == (2, 1325000)
    assert kept.loc["c", "n_ads"] == 1 and pd.isna(kept.loc["c", "highest_ad_price"])


def test_photo_url_is_the_first_image_at_card_size(listing, zap_page):
    template = ("https://resizedimgs.zapimoveis.com.br/img/vr-listing/abc/{description}.jpg"
                "?action={action}&dimension={width}x{height}")
    listing["medias"] = [
        {"id": "v", "url": "https://example.com/tour", "type": "VIDEO"},
        {"id": "1", "url": template, "type": "IMAGE"},
        {"id": "2", "url": "https://example.com/second.jpg", "type": "IMAGE"},
    ]
    assert ZapItem(listing, zap_page).photo_url == (
        "https://resizedimgs.zapimoveis.com.br/img/vr-listing/abc/foto.jpg"
        "?action=crop&dimension=360x240"
    )


def test_listing_without_photos_has_no_photo_url(listing, zap_page):
    listing["medias"] = []
    assert ZapItem(listing, zap_page).photo_url is None


def test_street_number_without_the_zip_lookup(listing, zap_page):
    """When ViaCEP cannot be reached, the number is a placeholder and the ZIP is not saved"""
    listing["link"]["data"]["streetNumber"] = ""
    zap_page.zap_search.existing_zip_codes = pd.DataFrame(columns=["complement"])
    with mock.patch("src.classes.street_complement",
                    side_effect=ZipLookupUnavailable("HTTP 403")):
        item = ZapItem(listing, zap_page)
    assert item.street_number == 13 and item.street_number_is_estimated
    assert zap_page.zip_code_to_add == {}


def test_rental_without_a_monthly_total_adds_up_its_parts(listing, zap_page):
    del listing["listing"]["pricingInfos"][0]["rentalInfo"]["monthlyRentalTotalPrice"]
    # Rent 4500, condo fee 900, IPTU 1200 a year
    assert ZapItem(listing, zap_page).price == 4500 + 900 + 100


def test_a_listing_without_a_price_fails_to_parse(listing, zap_page):
    pricing = listing["listing"]["pricingInfos"][0]
    pricing["rentalInfo"]["monthlyRentalTotalPrice"] = 0
    pricing.update(price=0, monthlyCondoFee=0, yearlyIptu=0)
    with pytest.raises(AssertionError, match="no price"):
        ZapItem(listing, zap_page)


def test_a_search_keeps_only_its_own_neighbourhoods_listings():
    from src.classes import ZapNeighborhood

    search = ZapNeighborhood("São Paulo", "São Paulo", "Jardim Paulista", "APARTMENT", "APARTMENT",
                             "UnitSubType_NONE,DUPLEX,TRIPLEX", "SALE", 2000000, 200000, 30, 1)
    search.listings_to_add = pd.DataFrame({
        "listing_id": ["1", "2", "3"],
        "neighborhood": ["Jardim Paulista", "jardim paulísta ", "Santo Amaro"],
    })
    search.keep_own_neighborhood()
    # Saved as the search spells it, so its stale removal finds them
    assert list(search.listings_to_add.listing_id) == ["1", "2"]
    assert set(search.listings_to_add.neighborhood) == {"Jardim Paulista"}


@pytest.mark.parametrize("complement, parity, low, high", [
    ("de 612 a 1510 - lado par", 0, 612, 1510),
    ("até 609 - lado ímpar", 1, 1, 609),
    ("de 3253 ao fim - lado ímpar", 1, 3253, 3354),
])
def test_an_estimated_street_number_is_on_its_side_of_the_street(
        listing, zap_page, complement, parity, low, high):
    listing["link"]["data"]["streetNumber"] = ""
    zap_page.zap_search.existing_zip_codes = pd.DataFrame(columns=["complement"])
    with mock.patch("src.classes.street_complement", return_value=complement):
        numbers = {ZapItem(listing, zap_page).street_number for _ in range(40)}
    assert all(n % 2 == parity and low <= n <= high for n in numbers)
