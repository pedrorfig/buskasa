"""
QuintoAndar as a second source: parsing its results, paging its search,
keeping its listings apart from ZAP's, and linking the homes on both portals.

The database tests rebuild the tables, so like test_database.py they only
run against a throwaway Postgres (BUSKASA_TEST_DB=1 and DB_*).
"""
import os
from pathlib import Path
from unittest import mock

import pandas as pd
import pytest
from sqlalchemy import text

import etl
from src import database, quintoandar, transform
from src.quintoandar import QuintoAndarItem, QuintoAndarNeighborhood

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


def result(id_=1, **changes):
    """A fake result in the shape QuintoAndar's search returns"""
    base = {
        "id": id_, "salePrice": 800000, "rent": None, "totalCost": 5200,
        "iptuPlusCondominium": 1100, "area": 80, "address": "Rua dos Pinheiros",
        "regionName": "Pinheiros", "city": "São Paulo", "type": "Apartamento",
        "bedrooms": 2, "bathrooms": 2, "parkingSpaces": 1,
        "coverImage": "original123.jpg", "location": {"lat": -23.5636, "lon": -46.6916},
    }
    base.update(changes)
    return base


def neighborhood(business_type="SALE", unit_type="APARTMENT", name="Pinheiros"):
    prices = (200000, 2000000) if business_type == "SALE" else (2000, 20000)
    qa = QuintoAndarNeighborhood("São Paulo", "São Paulo", name, unit_type,
                                 business_type, prices[1], prices[0], 30)
    empty_cells = pd.DataFrame(columns=["min_lat", "max_lat", "min_lon", "max_lon"])
    qa.existing_image_analysis = empty_cells
    qa.existing_traffic_analysis = empty_cells
    return qa


@pytest.fixture(autouse=True)
def fresh_cache_and_no_waiting(monkeypatch):
    quintoandar._results_cache.clear()
    monkeypatch.setattr(quintoandar, "MIN_SECONDS_BETWEEN_REQUESTS", 0)
    monkeypatch.setattr(quintoandar, "RETRY_WAIT_SECONDS", 0)


# ---- Parsing ----------------------------------------------------------------

def test_parses_a_sale():
    item = QuintoAndarItem(result(), neighborhood())
    assert item.listing_id == "qa-1" and item.source == "quintoandar"
    assert (item.price, item.condo_fee, item.total_area_m2) == (800000, 1100, 80)
    assert item.price_per_area == 10000
    assert (item.bedrooms, item.bathrooms, item.vacancies) == (2, 2, 1)
    assert item.unit_type == "APARTMENT"
    assert (item.state, item.city, item.neighborhood) == ("SP", "São Paulo", "Pinheiros")
    assert (item.street_address, item.street_number, item.location_type) == (
        "Rua dos Pinheiros", None, "Rua")
    assert item.url == "https://www.quintoandar.com.br/imovel/1/comprar"
    assert item.photo_url == "https://www.quintoandar.com.br/img/med/original123.jpg"
    assert item.latitude == pytest.approx(-23.5636, abs=1e-3)
    assert item.n_nearby_bus_lanes == 3
    assert item.description == "Apartamento com 2 quartos e 80 m² em Rua dos Pinheiros"
    assert item.advertizer == "QuintoAndar" and item.account_is_unlicensed is False


def test_rentals_use_the_monthly_total_like_zap():
    item = QuintoAndarItem(result(rent=4000, totalCost=5200), neighborhood("RENTAL"))
    assert item.price == 5200
    assert item.url.endswith("/alugar")


def test_a_home_for_sale_and_for_rent_is_two_listings():
    sale = QuintoAndarItem(result(7, rent=4000), neighborhood())
    rental = QuintoAndarItem(result(7, rent=4000), neighborhood("RENTAL"))
    assert (sale.listing_id, rental.listing_id) == ("qa-7", "qa-7-aluguel")


def test_studios_are_apartments_and_houses_homes():
    assert QuintoAndarItem(result(type="StudioOuKitchenette"), neighborhood()).unit_type == "APARTMENT"
    assert QuintoAndarItem(result(type="Casa"), neighborhood(unit_type="HOME")).unit_type == "HOME"


@pytest.mark.parametrize("changes", [{"salePrice": None}, {"area": 5000}, {"bedrooms": None}])
def test_listings_missing_essentials_fail_to_parse(changes):
    with pytest.raises((AssertionError, TypeError)):
        QuintoAndarItem(result(**changes), neighborhood())


def test_items_become_rows_with_the_table_columns():
    rows = transform.convert_to_dataframe([QuintoAndarItem(result(), neighborhood())])
    assert {"listing_id", "source", "duplicate_of", "price", "photo_url"} <= set(rows.columns)
    assert not any(column.startswith("_") for column in rows.columns)


# ---- Searching --------------------------------------------------------------

def test_keeps_its_neighbourhood_type_and_area():
    qa = neighborhood()
    results = [
        result(1),
        result(2, regionName="Alto de Pinheiros"),  # another neighbourhood
        result(3, type="Casa"),                     # the home search's
        result(4, type="Galpão"),                   # unknown type
        result(5, area=20),                         # under the minimum area
        result(6, regionName="pinheiros "),         # same name, other spelling
    ]
    with mock.patch.object(QuintoAndarNeighborhood, "fetch_results", return_value=results):
        kept = qa.results_to_parse()
    assert [r["id"] for r in kept] == [1, 6]
    assert qa.n_other_types == 1


class Response:
    def __init__(self, status, hits=0):
        self.status_code = status
        self._hits = hits

    def json(self):
        return {"hits": {"hits": [{"_source": result(i)} for i in range(self._hits)]}}

    def raise_for_status(self):
        raise RuntimeError(f"HTTP {self.status_code}")


def test_pages_until_a_short_page_and_reads_each_neighbourhood_once():
    pages = [Response(200, 100), Response(200, 100), Response(200, 30)]
    box = {"bounds_north": 0}
    with mock.patch.object(QuintoAndarNeighborhood, "search_box", return_value=box):
        first = neighborhood()
        with mock.patch.object(first.session, "post", side_effect=pages) as post:
            assert len(first.fetch_results()) == 230
        assert [c.kwargs["json"]["filters"]["offset"] for c in post.call_args_list] == [0, 100, 200]
        # The home search of the same neighbourhood reads the same results
        second = neighborhood(unit_type="HOME")
        with mock.patch.object(second.session, "post") as post:
            assert len(second.fetch_results()) == 230
        post.assert_not_called()


def test_rentals_search_the_monthly_total():
    body = neighborhood("RENTAL").request_body({}, 0)
    assert body["business_context"] == "RENT"
    assert body["filters"]["cost"] == {"cost_type": "total_cost", "min_value": 2000, "max_value": 20000}


def test_retries_when_busy_and_stops_when_blocked():
    qa = neighborhood()
    with mock.patch.object(qa.session, "post", side_effect=[Response(429), Response(200, 1)]):
        assert len(qa.post({})["hits"]["hits"]) == 1
    with mock.patch.object(qa.session, "post", return_value=Response(403)):
        with pytest.raises(quintoandar.QuintoAndarBlockedError):
            qa.post({})


def test_runs_only_on_the_neighbourhoods_enabled():
    assert etl.quintoandar_neighborhoods(SEARCH, ["pinheiros"]) == ["Pinheiros"]
    assert etl.quintoandar_neighborhoods(SEARCH, ["Pinheiros"], ["Butantã"]) == []
    assert etl.quintoandar_neighborhoods(SEARCH, []) == []


def test_the_config_enables_it(tmp_path):
    config = tmp_path / "searches.yaml"
    config.write_text("quintoandar:\n  neighborhoods: [Pinheiros]\nsearches: []\n")
    assert etl.load_quintoandar_neighborhoods(config) == ["Pinheiros"]
    config.write_text("searches: []\n")
    assert etl.load_quintoandar_neighborhoods(config) == []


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


def insert_zap(db, listing_id, price=800000, area=80, lat=-23.5636, lon=-46.6916,
               bedrooms=2, active=True):
    with db.get_transaction() as conn:
        conn.execute(text(
            "INSERT INTO fact_listings (listing_id, city, state, business_type, neighborhood,"
            " unit_type, bedrooms, total_area_m2, price, price_per_area, latitude, longitude,"
            " price_per_area_in_first_quartile, is_active, url)"
            " VALUES (:id, 'São Paulo', 'SP', 'SALE', 'Pinheiros', 'APARTMENT', :bedrooms,"
            " :area, :price, :price / :area, :lat, :lon, true, :active, :url)"),
            {"id": listing_id, "price": price, "area": area, "lat": lat, "lon": lon,
             "bedrooms": bedrooms, "active": active,
             "url": f"https://www.zapimoveis.com.br/imovel/{listing_id}/"})


def rows(db):
    with db.get_connection() as conn:
        return {r["listing_id"]: r for r in conn.execute(text(
            "SELECT listing_id, source, is_active, duplicate_of FROM fact_listings")).mappings()}


def run_quintoandar(db, results):
    """The ETL's QuintoAndar step for Pinheiros, with the search answering `results`"""
    stats = etl.SearchStats()
    with mock.patch.object(QuintoAndarNeighborhood, "fetch_results", return_value=results):
        with mock.patch.object(QuintoAndarNeighborhood, "get_image_analysis"), \
             mock.patch.object(QuintoAndarNeighborhood, "get_traffic_analysis"):
            original = QuintoAndarNeighborhood.__init__

            def init(self, *args, **kwargs):
                original(self, *args, **kwargs)
                empty = pd.DataFrame(columns=["min_lat", "max_lat", "min_lon", "max_lon"])
                self.existing_image_analysis = empty
                self.existing_traffic_analysis = empty

            with mock.patch.object(QuintoAndarNeighborhood, "__init__", init):
                etl.run_quintoandar(SEARCH, {"min_area": 30, "min_price": 200000,
                                             "max_price": 2000000}, ["Pinheiros"], stats)
    return stats


@needs_db
def test_saves_listings_and_links_twins_on_zap(db):
    insert_zap(db, "Z1")                                    # the twin of qa-1
    insert_zap(db, "Z2", price=900000, lat=-23.5600)        # same flat, 10% dearer
    insert_zap(db, "Z3", lat=-23.5700)                      # 700 m away
    stats = run_quintoandar(db, [result(1), result(2, salePrice=820000, bedrooms=3)])
    saved = rows(db)
    assert saved["qa-1"]["source"] == "quintoandar" and saved["qa-1"]["duplicate_of"] == "Z1"
    assert saved["qa-2"]["duplicate_of"] is None            # 3 bedrooms: no twin
    assert saved["Z1"]["source"] == "zap"
    assert (stats.neighborhoods, stats.scraped, stats.saved) == (1, 2, 2)


@needs_db
def test_each_source_only_deactivates_its_own_listings(db):
    insert_zap(db, "Z1")
    run_quintoandar(db, [result(1), result(2, area=90)])
    # QuintoAndar no longer lists qa-2: only it goes, ZAP's Z1 stays
    stats = run_quintoandar(db, [result(1)])
    saved = rows(db)
    assert stats.deactivated == 1
    assert not saved["qa-2"]["is_active"] and saved["qa-1"]["is_active"] and saved["Z1"]["is_active"]

    # A ZAP search of Pinheiros that no longer sees Z1 leaves QuintoAndar's alone
    zap = etl.ZapNeighborhood("São Paulo", "São Paulo", "Pinheiros", "APARTMENT", "APARTMENT",
                              "UnitSubType_NONE,DUPLEX,TRIPLEX", "SALE", 2000000, 200000, 30, 1)
    zap.listings_to_add = pd.DataFrame({"listing_id": ["Z9"]})
    zap.remove_stale_listings()
    saved = rows(db)
    assert not saved["Z1"]["is_active"] and saved["qa-1"]["is_active"]


@needs_db
def test_app_shows_one_listing_per_home(db):
    from src.app_classes import get_listings

    def shown():
        get_listings.clear()
        return get_listings("SALE", "São Paulo")

    insert_zap(db, "Z1")
    run_quintoandar(db, [result(1), result(2, area=120, salePrice=900000)])
    # Whether each is a good deal is not what this test is about
    with db.get_transaction() as conn:
        conn.execute(text("UPDATE fact_listings SET price_per_area_in_first_quartile = true"))
    listings = shown()
    # qa-1 is shown as Z1, with a link to it; qa-2 is only on QuintoAndar
    assert "qa-1" not in listings.index and {"Z1", "qa-2"} <= set(listings.index)
    assert listings.loc["Z1", "twin_url"] == "https://www.quintoandar.com.br/imovel/1/comprar"
    assert listings.loc["qa-2", "source"] == "quintoandar"
    assert pd.isna(listings.loc["qa-2", "twin_url"])

    # Once the ZAP ad is gone, the QuintoAndar one shows instead
    with db.get_transaction() as conn:
        conn.execute(text("UPDATE fact_listings SET is_active = false WHERE listing_id = 'Z1'"))
    assert "qa-1" in shown().index


# ---- Twin matching ----------------------------------------------------------

def qa_listings(*rows_):
    return pd.DataFrame(rows_, columns=["listing_id", "bedrooms", "total_area_m2", "price",
                                        "latitude", "longitude"])


zap_listings = qa_listings
LAT, LON = -23.5636, -46.6916


def test_twins_need_close_area_price_and_place():
    zap = zap_listings(
        ("Z-area", 2, 83, 800000, LAT, LON),          # area 3.75% off
        ("Z-price", 2, 80, 840000, LAT, LON),         # price 5% off
        ("Z-far", 2, 80, 800000, LAT + 0.0018, LON),  # 200 m north
        ("Z-beds", 3, 80, 800000, LAT, LON),
    )
    assert quintoandar.match_twins(qa_listings(("qa-1", 2, 80, 800000, LAT, LON)), zap) == [None]

    # Just inside every limit: area 1.25%, price 2.5%, about 100 m
    zap = zap_listings(("Z1", 2, 81, 820000, LAT + 0.0009, LON))
    assert quintoandar.match_twins(qa_listings(("qa-1", 2, 80, 800000, LAT, LON)), zap) == ["Z1"]


def test_each_zap_listing_is_the_twin_of_one_quintoandar_listing():
    # Two QuintoAndar flats fit one ZAP ad: the one with the same area gets it
    zap = zap_listings(("Z1", 3, 126, 1350000, LAT, LON))
    listings = qa_listings(
        ("qa-1", 3, 125, 1380000, LAT, LON),          # area 0.8%, price 2.2% off
        ("qa-2", 3, 126, 1390000, LAT + 0.0005, LON),  # same area, price 2.9% off
    )
    assert quintoandar.match_twins(listings, zap) == [None, "Z1"]

    # A second ZAP ad that fits the first flat better: each gets its own
    zap = zap_listings(("Z1", 3, 126, 1350000, LAT, LON), ("Z2", 3, 125, 1370000, LAT, LON))
    assert quintoandar.match_twins(listings, zap) == ["Z2", "Z1"]


def test_listings_without_a_location_have_no_twin():
    zap = zap_listings(("Z1", 2, 80, 800000, LAT, LON))
    assert quintoandar.match_twins(qa_listings(("qa-1", 2, 80, 800000, None, None)), zap) == [None]


@needs_db
def test_app_leaves_price_outliers_out_of_the_deals(db):
    from src.app_classes import get_listings

    insert_zap(db, "Z1")
    insert_zap(db, "Z2", price=900000, lat=-23.5700)
    with db.get_transaction() as conn:
        conn.execute(text("UPDATE fact_listings SET is_price_outlier = (listing_id = 'Z2')"))
    get_listings.clear()
    assert set(get_listings("SALE", "São Paulo").index) == {"Z1"}
