"""
What the city's registered sales say about a listing's card: finding its
building (by street and number, or CEP and number) or its stretch of
street, comparing the asking price, and the words shown.

The fetch test reads the real tables, so like test_database.py it only runs
against a throwaway Postgres (BUSKASA_TEST_DB=1 and DB_*).
"""
import json
import os
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text

from src import database, registry

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))
needs_db = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)


def listings(*rows):
    defaults = {
        "street_address": "Avenida Vereador José Diniz", "street_number": "3834",
        "street_number_is_estimated": False, "zip_code": "04604-007",
        "unit_type": "APARTMENT", "neighborhood": "Campo Belo", "price_per_area": 12000.0,
        "price": 1_200_000, "total_area_m2": 100.0,
    }
    frame = pd.DataFrame([{**defaults, **r} for r in rows])
    frame.index = [f"id{i}" for i in range(len(frame))]
    return frame


def building(**values):
    return {
        "street_key": "JOSE DINIZ", "street_number": 3834, "zip_code": "04604007",
        "unit_type": "APARTMENT", "n_sales": 7, "median_price": 1_200_000,
        "median_built_area": 150.0, "median_price_per_built_area": 8000.0, "first_sale_date": date(2024, 1, 10),
        "last_sale_date": date(2026, 8, 3), "year_built": 1978,
        "standard": "Residencial vertical, padrão B",
        "recent_sales": [{"date": "2026-08-03", "price": 850000, "built_area": 120.0}],
        **values,
    }


def stretch(**values):
    return {
        "street_key": "JOSE DINIZ", "stretch": 19, "unit_type": "APARTMENT", "n_buildings": 4,
        "n_sales": 12, "median_price": 900_000, "median_price_per_built_area": 7000.0,
        "first_sale_date": date(2024, 2, 1), "last_sale_date": date(2026, 9, 1), **values,
    }


FACTORS = pd.DataFrame([
    {"neighborhood": "", "unit_type": "APARTMENT", "factor": 1.5},
    {"neighborhood": "Campo Belo", "unit_type": "APARTMENT", "factor": 1.25},
])


def found(rows, buildings=(), stretches=(), is_sale=True, factors=FACTORS):
    return registry.insights(rows, pd.DataFrame(list(buildings), columns=list(building())),
                             pd.DataFrame(list(stretches), columns=list(stretch())),
                             factors, is_sale)


def test_keys_ignore_estimated_numbers_and_bad_ceps():
    keys = registry.listing_keys(listings(
        {}, {"street_number_is_estimated": True, "zip_code": "04604000x", "unit_type": "FLAT"},
        {"street_number": None, "zip_code": None},
    ))
    assert list(keys.street_key) == ["JOSE DINIZ"] * 3
    assert keys.street_number.iloc[0] == 3834 and pd.isna(keys.street_number.iloc[1])
    assert keys.zip_code.iloc[0] == "04604007" and pd.isna(keys.zip_code.iloc[2])
    # The stretch only needs the street, so an estimated number still counts
    assert keys.stretch.iloc[1] == 19 and keys.family.iloc[1] == "APARTMENT"
    assert pd.isna(keys.stretch.iloc[2])


def test_the_building_comes_first_and_is_compared_after_the_area_factor():
    insight = found(listings({}), [building()], [stretch()])["id0"]
    assert insight.level == "building" and insight.factor == 1.25
    # 12,000 / 1.25 = 9,600 against 8,000: 20% above
    assert insight.gap_pct == 20


ONE_PLAN_SALES = [
    {"date": "2026-08-03", "price": 330000, "built_area": 96.0},
    {"date": "2026-06-10", "price": 375000, "built_area": 98.0},
    {"date": "2026-06-02", "price": 420000, "built_area": 98.0},
    {"date": "2025-02-20", "price": 400000, "built_area": 96.0},
]


def test_a_one_plan_building_compares_the_total_price():
    # Ipiranga: 85 m² at R$ 390 mil in a building whose 4 sales were all
    # 96 to 98 m² built, median R$ 388 mil. The neighbourhood factor (1.55)
    # made it look 26% below; against the sales' prices it is in line
    rows = listings({"neighborhood": "Ipiranga", "price": 390_000, "total_area_m2": 85.0,
                     "price_per_area": 4588.0})
    one_plan = building(n_sales=4, median_price=388_000, median_built_area=97.0,
                        median_price_per_built_area=4000.0, recent_sales=ONE_PLAN_SALES)
    factors = pd.DataFrame([{"neighborhood": "Ipiranga", "unit_type": "APARTMENT",
                             "factor": 1.55}])
    insight = found(rows, [one_plan], factors=factors)["id0"]
    assert insight.gap_pct == 1
    assert registry.gap_badge(insight)[1] == "gray"


def test_a_flat_unlike_the_buildings_sales_falls_back_to_the_price_per_m2():
    # A 200 m² penthouse in that building is not its usual flat
    rows = listings({"price": 1_000_000, "total_area_m2": 200.0, "price_per_area": 5000.0})
    one_plan = building(median_built_area=97.0, median_price_per_built_area=4000.0,
                        recent_sales=ONE_PLAN_SALES)
    # 5,000 / 1.25 = 4,000 against 4,000
    assert found(rows, [one_plan])["id0"].gap_pct == 0
    # Sales of mixed sizes: no single plan, so the price per m² too
    mixed = ONE_PLAN_SALES[:3] + [{"date": "2025-01-01", "price": 900000, "built_area": 180.0}]
    rows = listings({"price": 400_000, "total_area_m2": 85.0, "price_per_area": 5000.0})
    insight = found(rows, [building(median_built_area=97.0, median_price_per_built_area=4000.0,
                                    recent_sales=mixed)])["id0"]
    assert insight.gap_pct == 0


def test_a_building_is_found_by_cep_when_the_street_is_written_otherwise():
    insight = found(listings({"street_address": "R. Ver. José Diniz Jr"}), [building()])["id0"]
    assert insight.level == "building"


def test_the_stretch_stands_in_for_an_estimated_number():
    rows = listings({"street_number_is_estimated": True, "neighborhood": "Moema"})
    insight = found(rows, [building()], [stretch()])["id0"]
    assert insight.level == "stretch" and insight.n_buildings == 4
    # No factor for Moema: the city's. 12,000 / 1.5 = 8,000 against 7,000
    assert insight.factor == 1.5 and insight.gap_pct == 14


def test_too_few_sales_or_another_family_show_facts_but_no_comparison():
    assert found(listings({}), [], [stretch(n_sales=4)]) == {}
    few = found(listings({}), [building(n_sales=2)])["id0"]
    assert few.gap_pct is None and few.year_built == 1978
    house = found(listings({"unit_type": "HOME"}), [building()])["id0"]
    assert house.gap_pct is None


def test_rentals_and_missing_factors_are_not_compared():
    assert found(listings({}), [building()], is_sale=False)["id0"].gap_pct is None
    no_factors = FACTORS.iloc[0:0]
    assert found(listings({}), [building()], factors=no_factors)["id0"].gap_pct is None


def test_card_words():
    insight = found(listings({}), [building()])["id0"]
    assert registry.summary_line(insight) == (
        "7 vendas registradas neste prédio desde jan/2024 · mediana R$ 1,2 mi")
    assert registry.building_line(insight) == (
        "Construído em 1978 · Residencial vertical, padrão B")
    assert registry.gap_badge(insight) == (
        "Pedido 20% acima das vendas registradas do prédio", "orange")
    assert registry.recent_sales_lines(insight) == ["ago/2026 · R$ 850 mil · 120 m² construídos"]
    insight.gap_pct = -3
    assert registry.gap_badge(insight)[1] == "gray"
    insight.gap_pct = -12
    assert registry.gap_badge(insight) == (
        "Pedido 12% abaixo das vendas registradas do prédio", "green")
    stretch_insight = found(listings({"street_number_is_estimated": True}), [], [stretch()])["id0"]
    # On a stretch, homes differ in size: the median per m², in the ad's
    # terms (7,000 per built m² × Campo Belo's 1.25)
    assert registry.summary_line(stretch_insight) == (
        "12 vendas registradas neste trecho da rua (4 prédios ou casas) desde fev/2024"
        " · mediana R$ 8.750/m²")
    # Without a factor, per built m², said so
    no_factor = found(listings({"street_number_is_estimated": True}), [], [stretch()],
                      factors=FACTORS.iloc[0:0])["id0"]
    assert registry.summary_line(no_factor).endswith("mediana R$ 7.000/m² construído")


def test_rentals_keep_the_factor_for_the_stretch_median():
    rental = found(listings({"street_number_is_estimated": True}), [], [stretch()],
                   is_sale=False)["id0"]
    assert rental.gap_pct is None and rental.factor == 1.25


@needs_db
def test_fetch_reads_buildings_stretches_and_factors():
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
        conn.execute(text("""
            INSERT INTO ref_itbi_buildings (city, street_key, street_number, street_name, zip_code,
                unit_type, n_sales, median_price, median_price_per_built_area, first_sale_date,
                last_sale_date, recent_sales, content_hash)
            VALUES ('São Paulo', 'JOSE DINIZ', 3834, 'AV VER JOSE DINIZ', '04604007', 'APARTMENT',
                7, 1200000, 8000, '2024-01-10', '2026-08-03',
                '[{"date": "2026-08-03", "price": 850000, "built_area": 120.0}]', 'h'),
                ('São Paulo', 'OUTRA', 1, 'R OUTRA', '01000000', 'APARTMENT',
                3, 500000, 5000, '2024-01-10', '2026-08-03', '[]', 'h')
        """))
        conn.execute(text("""
            INSERT INTO ref_itbi_stretches (city, street_key, stretch, unit_type, n_buildings,
                n_sales, median_price, median_price_per_built_area, first_sale_date,
                last_sale_date, content_hash)
            VALUES ('São Paulo', 'JOSE DINIZ', 19, 'APARTMENT', 4, 12, 900000, 7000,
                '2024-02-01', '2026-09-01', 'h'),
                ('São Paulo', 'JOSE DINIZ', 19, 'HOME', 2, 6, 900000, 7000,
                '2024-02-01', '2026-09-01', 'h')
        """))
        conn.execute(text("""
            INSERT INTO ref_itbi_area_factors (city, neighborhood, unit_type, factor, n_buildings)
            VALUES ('São Paulo', '', 'APARTMENT', 1.5, 100)
        """))
    database._reflect_table.cache_clear()
    rows = listings({}, {"street_address": "Rua Sem Nome", "street_number": "1",
                         "zip_code": "01000-000"})
    with database.db_manager.get_connection() as conn:
        buildings, stretches, factors = registry.fetch(conn, registry.listing_keys(rows))
    # One by its street, one by its CEP alone; only the apartments' stretch
    assert sorted(buildings.street_key) == ["JOSE DINIZ", "OUTRA"]
    assert list(stretches.unit_type) == ["APARTMENT"]
    insight = registry.insights(rows, buildings, stretches, factors, True)
    assert insight["id0"].recent_sales[0]["price"] == 850000
    assert insight["id0"].gap_pct == 0


@needs_db
def test_refresh_reads_what_a_one_plan_building_needs():
    """The stored gap of a building's usual flat is by price, as on the card"""
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
        conn.execute(text("""
            INSERT INTO ref_itbi_buildings (city, street_key, street_number, street_name, zip_code,
                unit_type, n_sales, median_price, median_built_area, median_price_per_built_area,
                first_sale_date, last_sale_date, recent_sales, content_hash)
            VALUES ('São Paulo', 'RICARDO JAFET', 406, 'AV DR RICARDO JAFET', '04260000',
                'APARTMENT', 4, 388000, 97, 4000, '2025-02-20', '2026-08-03', CAST(:sales AS jsonb), 'h')
        """), {"sales": json.dumps(ONE_PLAN_SALES)})
        conn.execute(text("""
            INSERT INTO ref_itbi_area_factors (city, neighborhood, unit_type, factor, n_buildings)
            VALUES ('São Paulo', 'Ipiranga', 'APARTMENT', 1.55, 100)
        """))
        conn.execute(text("""
            INSERT INTO fact_listings (listing_id, city, neighborhood, business_type, unit_type,
                price, total_area_m2, price_per_area, street_address, street_number,
                street_number_is_estimated, zip_code, is_active)
            VALUES ('ipiranga', 'São Paulo', 'Ipiranga', 'SALE', 'APARTMENT', 390000, 85, 4588.24,
                'Avenida Doutor Ricardo Jafet', 406, false, '04260-000', true)
        """))
    database._reflect_table.cache_clear()
    assert registry.refresh_listing_gaps(database.db_manager)["written"] == 1
    with database.db_manager.get_connection() as conn:
        gap = conn.execute(text(
            "SELECT gap_pct FROM fact_listing_registry WHERE listing_id = 'ipiranga'")).scalar()
    assert gap == 1


def test_listing_gaps_keep_only_comparable_sales():
    rows = listings({}, {"street_number_is_estimated": True, "neighborhood": "Moema"},
                    {"unit_type": "HOME"})
    gaps = registry.listing_gaps(rows, pd.DataFrame([building()]), pd.DataFrame([stretch()]),
                                 FACTORS)
    assert gaps == {"id0": ("building", 7, 20), "id1": ("stretch", 12, 14)}


@needs_db
def test_refresh_listing_gaps_writes_only_changes(monkeypatch):
    fake = {"id0": ("building", 7, 20), "id1": ("stretch", 12, 14)}
    monkeypatch.setattr(registry, "listing_gaps", lambda *args: dict(fake))
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
    database._reflect_table.cache_clear()
    db = database.db_manager
    assert registry.refresh_listing_gaps(db) == {"compared": 2, "written": 2, "deleted": 0}
    assert registry.refresh_listing_gaps(db) == {"compared": 2, "written": 0, "deleted": 0}
    fake.pop("id1")
    fake["id0"] = ("building", 8, 18)
    assert registry.refresh_listing_gaps(db) == {"compared": 1, "written": 1, "deleted": 1}
    with db.get_connection() as conn:
        rows = conn.execute(text("SELECT listing_id, gap_pct FROM fact_listing_registry")).all()
    assert [tuple(r) for r in rows] == [("id0", 18)]
