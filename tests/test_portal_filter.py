"""
The portal filter (?portal=zap|quintoandar|loft): a home on several portals is
shown once, as one of its ads, and is kept when any of its portals is chosen.

The database test rebuilds the tables, so like test_database.py it only runs
against a throwaway Postgres (BUSKASA_TEST_DB=1 and DB_*).
"""
import os
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text

from src import database, filters, listings

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))
needs_db = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)


def shown():
    return pd.DataFrame(
        {"portals": [["zap"], ["zap", "quintoandar"], ["quintoandar"], ["loft"],
                     ["zap", "loft", "quintoandar"]]},
        index=["zap only", "zap and qa", "qa only", "loft only", "all three"],
    )


@pytest.mark.parametrize("chosen, kept", [
    ([], ["zap only", "zap and qa", "qa only", "loft only", "all three"]),
    (["quintoandar"], ["zap and qa", "qa only", "all three"]),
    (["zap"], ["zap only", "zap and qa", "all three"]),
    (["loft", "quintoandar"], ["zap and qa", "qa only", "loft only", "all three"]),
    # Words the app doesn't know filter nothing
    (["olx"], ["zap only", "zap and qa", "qa only", "loft only", "all three"]),
])
def test_a_home_is_kept_when_any_of_its_portals_is_chosen(chosen, kept):
    listings_ = shown()
    assert list(listings_.index[filters.matches(listings_, {"portal": chosen})]) == kept


@pytest.fixture
def db():
    rows = [
        # id, source, twin of
        ("z1", "zap", None),
        ("q1", "quintoandar", "z1"),   # the same home on QuintoAndar
        ("l1", "loft", "z1"),          # and on Loft
        ("z2", "zap", None),
        ("q2", "quintoandar", None),   # only on QuintoAndar
    ]
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
        for listing_id, source, twin_of in rows:
            conn.execute(
                text(
                    "INSERT INTO fact_listings (listing_id, source, duplicate_of, city,"
                    " business_type, neighborhood, unit_type, price, price_per_area,"
                    " total_area_m2, price_per_area_in_first_quartile, is_active, url)"
                    " VALUES (:id, :source, :twin_of, 'São Paulo', 'SALE', 'Pinheiros',"
                    " 'APARTMENT', 500000, 10000, 50, true, true, :url)"
                ),
                {"id": listing_id, "source": source, "twin_of": twin_of,
                 "url": f"https://example.com/{listing_id}"},
            )
    yield database.db_manager


@needs_db
def test_the_deals_know_every_portal_a_home_is_on(db):
    with db.get_connection() as conn:
        found = listings.deals(conn, "SALE", "São Paulo")
    # The twins show as their ZAP ad, which carries their portals
    assert found["portals"].to_dict() == {
        "z1": ["zap", "loft", "quintoandar"],
        "z2": ["zap"],
        "q2": ["quintoandar"],
    }
    assert set(found.index[filters.matches(found, {"portal": "quintoandar"})]) == {"z1", "q2"}
