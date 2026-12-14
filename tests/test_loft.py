"""
Loft as a third source: reading its search pages, splitting big searches,
parsing a card, and linking the homes also on ZAP or QuintoAndar.

The database tests rebuild the tables, so like test_database.py they only
run against a throwaway Postgres (BUSKASA_TEST_DB=1 and DB_*).
"""
import json
import os
from pathlib import Path
from unittest import mock

import pandas as pd
import pytest
from sqlalchemy import text

import etl
from src import database, loft
from src.loft import LoftBlockedError, LoftItem, LoftNeighborhood

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))
needs_db = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)
SEARCH = {"id": "sp-apartment-sale", "state": "São Paulo", "city": "São Paulo",
          "unit_type": "APARTMENT", "business_type": "SALE",
          "neighborhoods": ["Pinheiros", "Butantã"]}


def card(id_="ab12cd34", group_prices=(800000,), rents=(), **changes):
    """A fake card in the shape of Loft's search results"""
    listing = {
        "id": id_, "price": 850000, "rentalPrice": None, "complexFee": 900,
        "propertyTax": 200, "monthlyExpenses": 1100, "area": 80, "bedrooms": 2,
        "restrooms": 2, "parkingSpots": 1, "floor": 5,
        "createdAt": "2026-11-02T10:00:00.000Z", "updatedAt": "2026-12-01T09:00:00Z",
        "address": {"streetName": "Rua dos Pinheiros", "neighborhood": "Pinheiros",
                    "city": "São Paulo", "state": "SP"},
        "_geoloc": {"lat": -23.5636, "lng": -46.6916},
        "photos": ["sala.jpg"], "image": "banner.jpg", "homeType": "apartment",
        "transactionType": "FOR_SALE", "agencyName": "Imobiliária X",
        "listingGroupKey": f"group-{id_}",
    }
    listing.update(changes)
    grouped = [{"id": f"g{n}", "price": price, "rentalPrice": None}
               for n, price in enumerate(group_prices)]
    for n, rent in enumerate(rents):
        grouped.append({"id": f"r{n}", "price": None, "rentalPrice": rent})
    return {"listing": listing, "listingsCount": len(grouped), "groupedListings": grouped}


def neighborhood(business_type="SALE", unit_type="APARTMENT", name="Pinheiros"):
    prices = (200000, 2000000) if business_type == "SALE" else (2000, 20000)
    found = LoftNeighborhood("São Paulo", "São Paulo", name, unit_type,
                             business_type, prices[1], prices[0], 30)
    empty_cells = pd.DataFrame(columns=["min_lat", "max_lat", "min_lon", "max_lon"])
    found.existing_image_analysis = empty_cells
    found.existing_traffic_analysis = empty_cells
    return found


def page(cards, total_cards=None, total_pages=1):
    """A Loft search page carrying `cards`"""
    data = {"listings": cards, "pagination": {
        "totalCards": len(cards) if total_cards is None else total_cards,
        "totalPages": total_pages, "hitsPerPage": 38}}
    next_data = {"props": {"pageProps": {"dehydratedState": {
        "queries": [{"state": {"data": data}}]}}}}
    return (f'<html><script id="__NEXT_DATA__" type="application/json">'
            f"{json.dumps(next_data)}</script></html>")


def response(status, body=""):
    return mock.Mock(status_code=status, text=body,
                     raise_for_status=mock.Mock(side_effect=Exception(f"HTTP {status}")))


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    monkeypatch.setattr(loft, "MIN_SECONDS_BETWEEN_REQUESTS", 0)
    monkeypatch.setattr(loft, "RETRY_WAIT_SECONDS", 0)


# ---- Search pages -----------------------------------------------------------

def test_search_url_follows_lofts_addresses():
    assert neighborhood().search_url() == (
        "https://loft.com.br/venda/apartamentos/sp/sao-paulo/pinheiros_sao-paulo_sp")
    assert neighborhood("RENTAL", "HOME", "Vila Madalena").search_url() == (
        "https://loft.com.br/aluguel/casas/sp/sao-paulo/vila-madalena_sao-paulo_sp")


def test_sales_are_searched_by_price_and_rentals_are_not():
    assert neighborhood().band_params(200000, 900000) == {
        "areaMin": 30, "precoMin": 200000, "precoMax": 900000}
    assert neighborhood("RENTAL").band_params(2000, 20000) == {"areaMin": 30}


def test_reads_every_page_of_a_search():
    found = neighborhood()
    pages = [page([card(f"a{n}") for n in range(38)], total_cards=40, total_pages=2),
             page([card("b1"), card("b2")])]
    with mock.patch.object(found.session, "get",
                           side_effect=[response(200, p) for p in pages]) as get:
        cards = found.fetch_results()
    assert len(cards) == 40
    assert get.call_args_list[1].kwargs["params"]["pagina"] == 1


def test_splits_a_band_with_more_homes_than_lofts_pages_show():
    found = neighborhood()
    too_many = loft.MAX_PAGES * loft.HOMES_PER_PAGE + 1
    answers = {
        (200000, 2000000): page([], total_cards=too_many),
        (200000, 1100000): page([card("low")]),
        (1100001, 2000000): page([card("high")]),
    }

    def get(url, params, timeout):
        return response(200, answers[(params["precoMin"], params["precoMax"])])

    with mock.patch.object(found.session, "get", side_effect=get):
        cards = found.fetch_results()
    assert sorted(c["listing"]["id"] for c in cards) == ["high", "low"]
    assert not found.search_was_truncated


def test_a_band_too_narrow_to_split_is_read_as_far_as_it_goes():
    found = neighborhood()
    found.min_price, found.max_price = 500000, 505000
    too_many = loft.MAX_PAGES * loft.HOMES_PER_PAGE + 1
    with mock.patch.object(found.session, "get",
                           return_value=response(200, page([card()], total_cards=too_many))):
        found.fetch_results()
    assert found.search_was_truncated


def test_a_home_shown_twice_is_kept_once():
    found = neighborhood()
    with mock.patch.object(found.session, "get",
                           return_value=response(200, page([card("a"), card("a")]))):
        assert len(found.fetch_results()) == 1


def test_retries_when_loft_is_busy_and_stops_when_blocked():
    found = neighborhood()
    with mock.patch.object(found.session, "get",
                           side_effect=[response(502), response(200, page([card()]))]):
        assert len(found.fetch_results()) == 1
    with mock.patch.object(found.session, "get", return_value=response(403)):
        with pytest.raises(LoftBlockedError):
            found.fetch_results()


def test_keeps_the_neighbourhoods_homes_within_the_search_limits():
    found = neighborhood()
    cards = [
        card("in"),
        card("elsewhere", address={"neighborhood": "Butantã"}),
        card("small", area=25),
        card("dear", group_prices=(2500000,)),
        card("accents", address={"neighborhood": "PINHEIROS "}),
    ]
    with mock.patch.object(found, "fetch_results", return_value=cards):
        kept = found.results_to_parse()
    assert [c["listing"]["id"] for c in kept] == ["in", "accents"]


# ---- One home ---------------------------------------------------------------

def test_a_sale_is_priced_at_its_cheapest_ad():
    item = LoftItem(card(group_prices=(820000, 790000, 805000)), neighborhood())
    assert item.listing_id == "loft-group-ab12cd34"
    assert item.source == "loft"
    assert item.price == 790000
    assert item.price_per_area == pytest.approx(790000 / 80)
    assert item.condo_fee == 900
    assert (item.bedrooms, item.bathrooms, item.vacancies, item.floor) == (2, 2, 1, 5)
    assert item.url == "https://loft.com.br/imovel/ab12cd34"
    assert item.photo_url == "https://static.loft.com.br/portais/homes/ab12cd34/desktop_banner.jpg"
    assert item.advertizer == "Imobiliária X"
    assert str(item.listing_date) == "2026-11-02"
    assert item.unit_type == "APARTMENT" and item.state == "SP"
    assert abs(item.latitude - -23.5636) < 0.001 and item.precision == "exact"


def test_a_rental_is_priced_at_its_monthly_total():
    item = LoftItem(card(group_prices=(), rents=(5000, 4800), rentalPrice=5200),
                    neighborhood("RENTAL"))
    assert item.listing_id == "loft-group-ab12cd34-aluguel"
    assert item.price == 4800 + 1100


def test_a_home_without_a_price_is_refused():
    with pytest.raises(AssertionError):
        LoftItem(card(group_prices=(), price=None), neighborhood())


def test_falls_back_to_the_first_photo_and_the_ads_own_id():
    item = LoftItem(card(image=None, listingGroupKey=None), neighborhood())
    assert item.listing_id == "loft-ab12cd34"
    assert item.photo_url.endswith("/desktop_sala.jpg")


def test_loft_neighbourhoods_come_from_the_config(tmp_path):
    config = tmp_path / "searches.yaml"
    config.write_text("loft:\n  neighborhoods: [Pinheiros]\n")
    assert etl.load_source_neighborhoods(config, "loft") == ["Pinheiros"]
    assert etl.load_source_neighborhoods(config, "quintoandar") == []
    assert etl.source_neighborhoods(SEARCH, ["pinheiros"]) == ["Pinheiros"]


def test_the_shipped_config_searches_pinheiros_on_loft():
    assert "Pinheiros" in etl.load_source_neighborhoods(ROOT / "config" / "searches.yaml", "loft")


# ---- Against the database ---------------------------------------------------

@pytest.fixture
def db():
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
    database._reflect_table.cache_clear()
    database.data_cache.clear()
    yield database.db_manager


def insert(db, listing_id, source, price=800000, area=80, lat=-23.5636, lon=-46.6916):
    with db.get_transaction() as conn:
        conn.execute(text(
            "INSERT INTO fact_listings (listing_id, source, city, state, business_type,"
            " neighborhood, unit_type, bedrooms, total_area_m2, price, price_per_area,"
            " latitude, longitude, price_per_area_in_first_quartile, is_active, url)"
            " VALUES (:id, :source, 'São Paulo', 'SP', 'SALE', 'Pinheiros', 'APARTMENT', 2,"
            " :area, :price, :price / :area, :lat, :lon, true, true, :url)"),
            {"id": listing_id, "source": source, "price": price, "area": area,
             "lat": lat, "lon": lon, "url": f"https://example.com/{listing_id}"})


def rows(db):
    with db.get_connection() as conn:
        return {r["listing_id"]: r for r in conn.execute(text(
            "SELECT listing_id, source, is_active, duplicate_of FROM fact_listings")).mappings()}


def run_loft(cards):
    """The ETL's Loft step for Pinheiros, with the search answering `cards`"""
    stats = etl.SearchStats()
    original = LoftNeighborhood.__init__

    def init(self, *args, **kwargs):
        original(self, *args, **kwargs)
        empty = pd.DataFrame(columns=["min_lat", "max_lat", "min_lon", "max_lon"])
        self.existing_image_analysis = empty
        self.existing_traffic_analysis = empty

    with mock.patch.object(LoftNeighborhood, "fetch_results", return_value=cards), \
         mock.patch.object(LoftNeighborhood, "get_image_analysis"), \
         mock.patch.object(LoftNeighborhood, "get_traffic_analysis"), \
         mock.patch.object(LoftNeighborhood, "__init__", init):
        etl.run_loft(SEARCH, {"min_area": 30, "min_price": 200000, "max_price": 2000000},
                     ["Pinheiros"], stats)
    return stats


@needs_db
def test_links_homes_also_on_zap_or_quintoandar(db):
    insert(db, "Z1", "zap")
    insert(db, "qa-7", "quintoandar", price=1000000, area=100, lat=-23.5640)
    stats = run_loft([
        card("a", group_prices=(800000,)),                  # Z1's twin
        card("b", group_prices=(1010000,), area=100),       # qa-7's twin
        card("c", group_prices=(600000,), area=60),         # only on Loft
    ])
    saved = rows(db)
    assert saved["loft-group-a"]["duplicate_of"] == "Z1"
    assert saved["loft-group-b"]["duplicate_of"] == "qa-7"
    assert saved["loft-group-c"]["duplicate_of"] is None
    assert saved["loft-group-c"]["source"] == "loft"
    assert (stats.neighborhoods, stats.scraped, stats.saved) == (1, 3, 3)

    # Loft deactivates only its own listings
    stats = run_loft([card("a", group_prices=(800000,))])
    saved = rows(db)
    assert stats.deactivated == 2
    assert not saved["loft-group-c"]["is_active"]
    assert saved["Z1"]["is_active"] and saved["qa-7"]["is_active"]


@needs_db
def test_app_names_the_twins_portal(db):
    from src.app_classes import get_listings

    insert(db, "Z1", "zap")
    run_loft([card("a", group_prices=(800000,))])
    get_listings.clear()
    listings = get_listings("SALE", "São Paulo")
    assert "loft-group-a" not in listings.index
    assert listings.loc["Z1", "twin_source"] == "loft"
    assert listings.loc["Z1", "twin_url"] == "https://loft.com.br/imovel/a"
