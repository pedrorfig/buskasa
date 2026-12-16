"""
Saving listings against a real Postgres: upserts, soft deletes, purge and
the analysis caches.

These tests rebuild the tables, so they only run against a throwaway
database, chosen with DB_HOST/DB_PORT/DB_USER/DB_PASS and enabled with
BUSKASA_TEST_DB=1. Never point them at the production database.
"""
import copy
import os
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text

from src import database, transform
from src.classes import ZapItem

pytestmark = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))


@pytest.fixture(autouse=True)
def fresh_schema():
    """The production schema before the migrations, then every migration."""
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
    database._reflect_table.cache_clear()
    database.data_cache.clear()
    yield


def query(sql, **params):
    with database.db_manager.get_connection() as conn:
        return conn.execute(text(sql), params).mappings().all()


def parse(listing, zap_page, listing_id, **changes):
    """Parse a copy of the fixture listing with another id and some changes."""
    listing = copy.deepcopy(listing)
    listing["listing"]["sourceId"] = listing_id
    for key, value in changes.items():
        listing["listing"][key] = value
    return ZapItem(listing, zap_page)


def save(zap_page, items):
    """Run the ETL's save path for one neighbourhood."""
    neighborhood = zap_page.zap_search
    neighborhood.listings_to_add = transform.convert_to_dataframe(items)
    neighborhood.calculate_price_per_area_first_quartile()
    neighborhood.save_listings_to_db()


def written_count(caplog):
    """Number of new or changed rows from the last save's log line."""
    line = [r.message for r in caplog.records if "listings to the DB" in r.message][-1]
    return int(line.split(": ")[1].split(" new")[0])


def test_unchanged_listings_are_not_rewritten(listing, zap_page, caplog):
    caplog.set_level("INFO")
    save(zap_page, [parse(listing, zap_page, "A"), parse(listing, zap_page, "B")])
    assert written_count(caplog) == 2
    first = {r["listing_id"]: r for r in query("select * from fact_listings")}
    assert first["A"]["first_seen_at"] is not None
    assert first["A"]["is_remodeled"] is True  # "reformado" in the title
    assert first["A"]["content_hash"]

    # Same listings scraped again: coordinates get new random noise, but
    # nothing real changed, so nothing is written
    save(zap_page, [parse(listing, zap_page, "A"), parse(listing, zap_page, "B")])
    assert written_count(caplog) == 0
    second = {r["listing_id"]: r for r in query("select * from fact_listings")}
    assert second["A"]["latitude"] == first["A"]["latitude"]

    # A real change rewrites only that listing
    cheaper = parse(listing, zap_page, "B")
    cheaper.price = 5000
    save(zap_page, [parse(listing, zap_page, "A"), cheaper])
    assert written_count(caplog) == 1
    assert query("select price from fact_listings where listing_id = 'B'")[0]["price"] == 5000


def test_stale_listings_are_deactivated_then_purged(listing, zap_page):
    neighborhood = zap_page.zap_search
    save(zap_page, [parse(listing, zap_page, "A"), parse(listing, zap_page, "B")])

    # B is no longer on the website
    neighborhood.listings_to_add = transform.convert_to_dataframe([parse(listing, zap_page, "A")])
    neighborhood.remove_stale_listings()
    rows = {r["listing_id"]: r for r in query("select * from fact_listings")}
    assert rows["A"]["is_active"] and rows["A"]["deactivated_at"] is None
    assert not rows["B"]["is_active"] and rows["B"]["deactivated_at"] is not None

    # Recently deactivated rows survive the purge...
    assert transform.purge_inactive_listings() == 0
    # ...but not once they are old enough
    with database.db_manager.get_transaction() as conn:
        conn.execute(text(
            "update fact_listings set deactivated_at = now() - interval '61 days' "
            "where listing_id = 'B'"
        ))
    assert transform.purge_inactive_listings() == 1
    assert [r["listing_id"] for r in query("select listing_id from fact_listings")] == ["A"]


def test_listing_that_comes_back_is_reactivated(listing, zap_page):
    neighborhood = zap_page.zap_search
    save(zap_page, [parse(listing, zap_page, "A"), parse(listing, zap_page, "B")])
    neighborhood.listings_to_add = transform.convert_to_dataframe([parse(listing, zap_page, "A")])
    neighborhood.remove_stale_listings()

    save(zap_page, [parse(listing, zap_page, "A"), parse(listing, zap_page, "B")])
    row = query("select * from fact_listings where listing_id = 'B'")[0]
    assert row["is_active"] and row["deactivated_at"] is None


def test_stale_detection_skips_empty_searches(listing, zap_page):
    neighborhood = zap_page.zap_search
    save(zap_page, [parse(listing, zap_page, "A")])
    neighborhood.listings_to_add = pd.DataFrame()
    neighborhood.remove_stale_listings()
    assert query("select is_active from fact_listings")[0]["is_active"]


def test_analysis_cells_are_not_duplicated(zap_page):
    neighborhood = zap_page.zap_search
    database.bulk_ops.bulk_get_analysis_data()  # load the cache, like a run does
    cell = {"min_lat": -22.96, "max_lat": -22.95, "min_lon": -43.19, "max_lon": -43.18,
            "green_density": 0.2, "is_next_to_park": True}
    neighborhood.image_analysis_to_add = pd.DataFrame([cell])
    neighborhood.save_image_analysis_to_db()
    neighborhood.save_image_analysis_to_db()  # e.g. a later neighbourhood
    assert query("select count(*) as n from fact_image_analysis")[0]["n"] == 1
    # The cache sees the new cell without rereading the table
    assert len(database.bulk_ops.bulk_get_analysis_data()["image_analysis"]) == 1

    traffic = {"min_lat": -22.951, "max_lat": -22.95, "min_lon": -43.181, "max_lon": -43.18,
               "n_nearby_bus_lanes": 4}
    neighborhood.traffic_analysis_to_add = pd.DataFrame([traffic, traffic])
    neighborhood.save_traffic_analysis_to_db()
    assert query("select count(*) as n from fact_traffic_analysis")[0]["n"] == 1


def test_groupings_only_write_changed_rows(listing, zap_page):
    save(zap_page, [parse(listing, zap_page, str(i)) for i in range(6)])
    with database.db_manager.get_transaction() as conn:
        conn.execute(text(
            "update fact_listings set green_density = listing_id::int, "
            "n_nearby_bus_lanes = listing_id::int"
        ))
    assert transform.group_green_density("Rio de Janeiro") == 6
    assert transform.group_n_bus_lanes("Rio de Janeiro") == 6
    # Nothing changed since: a second pass writes nothing
    assert transform.group_green_density("Rio de Janeiro") == 0
    assert transform.group_n_bus_lanes("Rio de Janeiro") == 0


def test_zip_codes_are_saved_once(zap_page):
    neighborhood = zap_page.zap_search
    neighborhood.zip_codes_to_add = pd.DataFrame({"complement": ["até 500"]}, index=["22250040"])
    neighborhood.save_zip_codes_to_db()
    neighborhood.save_zip_codes_to_db()
    assert query("select complement from dim_zip_code") == [{"complement": "até 500"}]


def test_hash_ignores_int_versus_float():
    columns = ["a", "b", "c"]
    assert database.content_hash({"a": 2, "b": 0, "c": True}, columns) == \
        database.content_hash({"a": 2.0, "b": 0.0, "c": True}, columns)
    assert database.content_hash({"a": 2, "b": 0, "c": True}, columns) != \
        database.content_hash({"a": 3, "b": 0, "c": True}, columns)


def test_stale_removal_covers_flats_and_penthouses(listing, zap_page):
    # An APARTMENT search also returns flats and penthouses: they are
    # deactivated with the apartments when gone, but houses are left alone
    neighborhood = zap_page.zap_search
    save(zap_page, [
        parse(listing, zap_page, "A"),
        parse(listing, zap_page, "F", unitTypes=["FLAT"]),
        parse(listing, zap_page, "P", unitTypes=["PENTHOUSE"]),
        parse(listing, zap_page, "H", unitTypes=["HOME"]),
    ])
    neighborhood.listings_to_add = transform.convert_to_dataframe([parse(listing, zap_page, "A")])
    neighborhood.remove_stale_listings()
    active = {r["listing_id"]: r["is_active"] for r in query("select * from fact_listings")}
    assert active == {"A": True, "F": False, "P": False, "H": True}


def test_quartile_compares_against_flats_too(listing, zap_page):
    neighborhood = zap_page.zap_search
    flats = []
    for i, price in enumerate([1000, 2000, 3000]):
        item = parse(listing, zap_page, f"F{i}", unitTypes=["FLAT"])
        item.price_per_area = price
        flats.append(item)
    save(zap_page, flats)
    apartment = parse(listing, zap_page, "A")
    apartment.price_per_area = 4000
    neighborhood.listings_to_add = transform.convert_to_dataframe([apartment])
    neighborhood.calculate_price_per_area_first_quartile()
    assert neighborhood.neighborhood_price_per_area_first_quartile == pd.Series(
        [1000, 2000, 3000, 4000]
    ).quantile(0.25)


def insert_priced(listing_id, price_per_area, neighborhood="Pinheiros", business_type="RENTAL",
                  unit_type="APARTMENT", active=True, duplicate_of=None):
    with database.db_manager.get_transaction() as conn:
        conn.execute(text(
            "INSERT INTO fact_listings (listing_id, city, business_type, neighborhood, unit_type,"
            " price, total_area_m2, price_per_area, is_active, duplicate_of)"
            " VALUES (:id, 'São Paulo', :business_type, :neighborhood, :unit_type,"
            " :price_per_area * 100, 100, :price_per_area, :active, :duplicate_of)"),
            {"id": listing_id, "price_per_area": price_per_area, "neighborhood": neighborhood,
             "business_type": business_type, "unit_type": unit_type, "active": active,
             "duplicate_of": duplicate_of})


def flagged():
    return {r["listing_id"] for r in query(
        "SELECT listing_id FROM fact_listings WHERE is_price_outlier")}


def test_price_outliers_are_far_from_their_neighbourhood_median():
    # Pinheiros rentals around R$ 100/m²: the limits are about 58 and 180
    for i, price in enumerate(range(80, 125, 1)):
        insert_priced(f"P{i}", price)
    insert_priced("cheap", 40)
    insert_priced("pricey", 260)
    insert_priced("low-but-fine", 65)
    insert_priced("free", 0)
    # Twins are left out: the app hides them anyway
    insert_priced("twin", 30, duplicate_of="P0")
    # Other groups and inactive rows are judged apart or not at all
    insert_priced("sale", 9000, business_type="SALE")
    insert_priced("gone", 1, active=False)
    assert transform.flag_price_outliers("São Paulo") == 3
    assert flagged() == {"cheap", "pricey", "free"}
    # Nothing changes, nothing is written; a price back in line is unflagged
    assert transform.flag_price_outliers("São Paulo") == 0
    with database.db_manager.get_transaction() as conn:
        conn.execute(text("UPDATE fact_listings SET price_per_area = 95 WHERE listing_id = 'cheap'"))
    assert transform.flag_price_outliers("São Paulo") == 1
    assert flagged() == {"pricey", "free"}


def test_small_neighbourhoods_use_the_city_spread():
    for i, price in enumerate(range(80, 125, 1)):
        insert_priced(f"P{i}", price)
    # Five listings spread so widely that their own MAD would flag nothing
    for price in (20, 60, 100, 160, 500):
        insert_priced(f"B{price}", price, neighborhood="Butantã")
    transform.flag_price_outliers("São Paulo")
    assert flagged() == {"B20", "B500"}


def test_houses_and_apartments_are_judged_apart():
    for i, price in enumerate(range(80, 125, 1)):
        insert_priced(f"P{i}", price)
    for i, price in enumerate(range(30, 53, 1)):
        insert_priced(f"H{i}", price, unit_type="TWO_STORY_HOUSE")
    transform.flag_price_outliers("São Paulo")
    assert flagged() == set()


def test_run_summary_is_recorded():
    from datetime import datetime, timezone

    import etl

    now = datetime.now(timezone.utc)
    row = {"run_id": "123", "search_id": "rj", "neighborhood_filter": None,
           "started_at": now, "finished_at": now, "outcome": "ok",
           **etl.asdict(etl.SearchStats(scraped=5, saved=4, written=1))}
    etl.record_runs([row])
    assert [dict(r) for r in query("SELECT search_id, scraped, saved, written FROM etl_runs")] == [
        {"search_id": "rj", "scraped": 5, "saved": 4, "written": 1}
    ]


def test_recording_a_bad_summary_does_not_raise():
    import etl

    etl.record_runs([{"search_id": "rj"}])  # missing columns: logged, not raised
    assert query("SELECT * FROM etl_runs") == []


def test_photo_is_filled_in_without_rewriting_unchanged_rows(listing, zap_page, caplog):
    caplog.set_level("INFO")
    # Saved before the ETL stored photos
    no_photo = parse(listing, zap_page, "A")
    no_photo.photo_url = None
    save(zap_page, [no_photo, parse(listing, zap_page, "B")])
    assert written_count(caplog) == 2

    # Next run: A gets its photo once; B already had it, so is not rewritten
    save(zap_page, [parse(listing, zap_page, "A"), parse(listing, zap_page, "B")])
    assert written_count(caplog) == 1
    assert query("select photo_url from fact_listings where listing_id = 'A'")[0]["photo_url"]

    # And a new photo alone does not rewrite a row that has one
    other_photo = parse(listing, zap_page, "A")
    other_photo.photo_url = "https://example.com/other.jpg"
    save(zap_page, [other_photo, parse(listing, zap_page, "B")])
    assert written_count(caplog) == 0


def test_price_changes_are_recorded_and_ads_counted_without_a_rewrite(listing, zap_page, caplog):
    caplog.set_level("INFO")
    save(zap_page, [parse(listing, zap_page, "A"), parse(listing, zap_page, "B")])
    prices = query("select listing_id, price from fact_listing_prices order by listing_id")
    assert [p["listing_id"] for p in prices] == ["A", "B"]

    # Seen again unchanged: no new price, nothing written
    save(zap_page, [parse(listing, zap_page, "A"), parse(listing, zap_page, "B")])
    assert len(query("select * from fact_listing_prices")) == 2

    # B's price comes down: one more price for B
    cheaper = parse(listing, zap_page, "B")
    cheaper.price = 5000
    save(zap_page, [parse(listing, zap_page, "A"), cheaper])
    history = query("select price from fact_listing_prices where listing_id = 'B' order by seen_at")
    assert [p["price"] for p in history][-1] == 5000 and len(history) == 2

    # A turns out to have a second, dearer ad: only A is written
    neighborhood = zap_page.zap_search
    neighborhood.listings_to_add = transform.convert_to_dataframe(
        [parse(listing, zap_page, "A"), cheaper])
    neighborhood.calculate_price_per_area_first_quartile()
    neighborhood.listings_to_add["n_ads"] = [2, 1]
    neighborhood.listings_to_add["highest_ad_price"] = pd.array([9_000_000, None], dtype="Int64")
    neighborhood.save_listings_to_db()
    assert written_count(caplog) == 1
    row = query("select n_ads, highest_ad_price from fact_listings where listing_id = 'A'")[0]
    assert (row["n_ads"], row["highest_ad_price"]) == (2, 9_000_000)
