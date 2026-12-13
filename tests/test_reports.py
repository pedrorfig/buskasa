"""
Listing reports: storing them, emailing only the first, reviewing with the
emailed code, and hiding confirmed listings from the app.

The database tests rebuild the tables, so like test_database.py they only
run against a throwaway Postgres (BUSKASA_TEST_DB=1 and DB_*).
"""
import json
import os
from pathlib import Path

import pytest
from sqlalchemy import text

from src import database, reports

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))
needs_db = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)
LISTING = {"listing_id": "111", "price": 500000, "neighborhood": "Pinheiros",
           "url": "https://www.zapimoveis.com.br/imovel/111/"}


@pytest.fixture
def db():
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
        for listing_id in ("111", "222"):
            conn.execute(
                text(
                    "INSERT INTO fact_listings (listing_id, city, business_type,"
                    " neighborhood, unit_type, price, price_per_area, total_area_m2,"
                    " price_per_area_in_first_quartile, is_active, url)"
                    " VALUES (:id, 'São Paulo', 'SALE', 'Pinheiros', 'APARTMENT',"
                    " 500000, 10000, 50, true, true, :url)"
                ),
                {"id": listing_id, "url": f"https://www.zapimoveis.com.br/imovel/{listing_id}/"},
            )
    yield database.db_manager


def statuses(db):
    with db.get_connection() as conn:
        return dict(conn.execute(text(
            "SELECT id, status FROM listing_reports ORDER BY id")).all())


@needs_db
def test_only_the_first_pending_report_on_a_listing_is_emailed(db):
    with db.get_transaction() as conn:
        _, first = reports.create_report(conn, "111", "fraud", "golpe")
        _, second = reports.create_report(conn, "111", "wrong_info")
        _, other_listing = reports.create_report(conn, "222", "other")
    assert (first, second, other_listing) == (True, False, True)


@needs_db
def test_the_code_is_stored_only_as_a_hash(db):
    with db.get_transaction() as conn:
        token, _ = reports.create_report(conn, "111", "fraud")
    with db.get_connection() as conn:
        stored = conn.execute(text("SELECT review_token_hash FROM listing_reports")).scalar()
    assert stored == reports.hash_token(token) and token not in stored


@needs_db
def test_confirming_reviews_every_pending_report_on_the_listing_once(db):
    with db.get_transaction() as conn:
        token, _ = reports.create_report(conn, "111", "fraud")
        reports.create_report(conn, "111", "wrong_info")
        reports.create_report(conn, "222", "other")
    with db.get_transaction() as conn:
        assert reports.review_report(conn, token, confirm=True) == "111"
    assert list(statuses(db).values()) == ["confirmed", "confirmed", "pending"]
    # The link can't be used again, to confirm or to undo
    with db.get_transaction() as conn:
        assert reports.review_report(conn, token, confirm=False) is None
    assert list(statuses(db).values()) == ["confirmed", "confirmed", "pending"]


@needs_db
def test_review_page_data_and_unknown_codes(db):
    with db.get_transaction() as conn:
        token, _ = reports.create_report(conn, "111", "unavailable", "vendido")
        reports.create_report(conn, "111", "fraud")
    with db.get_connection() as conn:
        report = reports.get_report(conn, token)
        assert reports.get_report(conn, "not-a-code") is None
    assert report["listing_id"] == "111" and report["comment"] == "vendido"
    assert report["n_reports"] == 2 and report["status"] == "pending"
    assert report["url"].endswith("/111/")


@needs_db
def test_confirmed_listings_are_hidden_from_the_app_and_rejected_stay(db):
    from src.app_classes import get_listings

    def shown():
        get_listings.clear()
        return set(get_listings("SALE", "São Paulo").index)

    with db.get_transaction() as conn:
        confirmed, _ = reports.create_report(conn, "111", "fraud")
        rejected, _ = reports.create_report(conn, "222", "fraud")
    assert shown() == {"111", "222"}  # pending reports hide nothing
    with db.get_transaction() as conn:
        reports.review_report(conn, confirmed, confirm=True)
        reports.review_report(conn, rejected, confirm=False)
    assert shown() == {"222"}


def test_report_email_escapes_the_comment_and_links_to_the_review():
    subject, body = reports.report_email(
        LISTING, "fraud", "<script>x</script>", "abc", app_url="https://app.test/")
    assert "Possível fraude" in subject
    assert "&lt;script&gt;" in body and "<script>" not in body
    assert 'href="https://app.test/?revisar=abc"' in body
    assert "R$ 500.000" in body and LISTING["url"] in body


def test_report_email_with_blank_listing_fields():
    _, body = reports.report_email(
        {"listing_id": "1", "price": float("nan"), "neighborhood": float("nan"),
         "url": float("nan")}, "other", None, "abc")
    assert "Ver o anúncio" not in body and "?" in body


def test_email_is_skipped_without_settings(monkeypatch):
    monkeypatch.delenv("RESEND_API_KEY", raising=False)
    assert reports.send_email("s", "b") is False


def test_email_is_sent_through_resend(monkeypatch):
    sent = {}

    class Response:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *args): return False

    def urlopen(request, timeout):
        sent.update(url=request.full_url, auth=request.get_header("Authorization"),
                    payload=json.loads(request.data))
        return Response()

    monkeypatch.setenv("RESEND_API_KEY", "test-key")
    monkeypatch.setenv("REPORTS_EMAIL_TO", "owner@example.com")
    monkeypatch.setattr(reports.urllib.request, "urlopen", urlopen)
    assert reports.send_email("Assunto", "<p>corpo</p>") is True
    assert sent["url"] == reports.RESEND_URL and sent["auth"] == "Bearer test-key"
    assert sent["payload"]["to"] == ["owner@example.com"]
    assert sent["payload"]["subject"] == "Assunto"


def test_a_failed_email_does_not_raise(monkeypatch):
    def urlopen(request, timeout):
        raise OSError("down")

    monkeypatch.setenv("RESEND_API_KEY", "test-key")
    monkeypatch.setenv("REPORTS_EMAIL_TO", "owner@example.com")
    monkeypatch.setattr(reports.urllib.request, "urlopen", urlopen)
    assert reports.send_email("s", "b") is False


def test_unknown_reason_is_refused():
    with pytest.raises(ValueError):
        reports.create_report(None, "1", "spam")
