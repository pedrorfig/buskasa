"""
Saved searches' email alerts: which listings are new for a search, the
email, and a run that sends it (with a fake SMTP server).
"""
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from src import alerts, filters

NOW = datetime(2026, 12, 21, 12, tzinfo=timezone.utc)
SAVED_AT = NOW - timedelta(days=10)
TOKEN = "11111111-2222-3333-4444-555555555555"


def deals():
    rows = [
        # id, neighbourhood, bedrooms, price, below, first seen
        ("old", "Pinheiros", 2, 900_000, 40, SAVED_AT - timedelta(days=1)),
        ("new", "Pinheiros", 2, 800_000, 35, NOW - timedelta(days=1)),
        ("better", "Pinheiros", 3, 850_000, 45, NOW - timedelta(days=2)),
        ("small", "Pinheiros", 1, 500_000, 50, NOW - timedelta(days=1)),
        ("elsewhere", "Perdizes", 2, 700_000, 38, NOW - timedelta(days=1)),
    ]
    frame = pd.DataFrame(rows, columns=["listing_id", "neighborhood", "bedrooms", "price",
                                        "below_median_pct", "first_seen_at"])
    frame["total_area_m2"] = 80.0
    frame["url"] = "https://example.com/" + frame["listing_id"]
    frame["photo_url"] = None
    frame["source"] = "zap"
    return frame.set_index("listing_id")


def search(**changes):
    return {"search_id": 1, "user_id": "u1", "name": "2 quartos em Pinheiros",
            "params": {"cidade": "sao-paulo", "negocio": "comprar", "bairro": "Pinheiros",
                       "quartos": "2"},
            "created_at": SAVED_AT, "last_notified_at": None, "email": "ana@example.com",
            "user_name": "Ana Maria", "alerts_token": TOKEN, "city": "São Paulo",
            "business_type": "SALE", **changes}


def test_new_matches_are_those_first_seen_since_the_last_alert_best_first():
    found = alerts.new_matches(deals(), search())
    assert list(found.index) == ["better", "new"]
    # Since the last alert, not since the search was saved
    found = alerts.new_matches(deals(), search(last_notified_at=NOW - timedelta(days=1, hours=12)))
    assert list(found.index) == ["new"]
    # Hidden or already opened listings are left out
    assert list(alerts.new_matches(deals(), search(), {"better"}).index) == ["new"]


def test_links_open_the_search_and_stop_the_alerts():
    url = alerts.search_url({"bairro": ["Pinheiros", "Vila Madalena"], "negocio": "comprar",
                             "cidade": "sao-paulo"})
    assert url == ("https://buskasa.streamlit.app/?cidade=sao-paulo&negocio=comprar"
                   "&bairro=Pinheiros&bairro=Vila+Madalena")
    assert alerts.stop_url(TOKEN).endswith(f"/?parar_alertas={TOKEN}")


def test_the_digest_lists_each_search_with_a_link_to_the_rest(monkeypatch):
    monkeypatch.setattr(alerts, "MAX_PER_SEARCH", 1)
    user = search()
    found = alerts.new_matches(deals(), user)
    subject, body, plain = alerts.digest(user, [(user, found)])
    assert subject == "2 imóveis novos em “2 quartos em Pinheiros”"
    assert "Olá, Ana!" in body and "R$ 850.000" in body and "R$ 800.000" not in body
    assert "45% abaixo do bairro" in body and "e mais 1 na busca" in body
    assert f"parar_alertas={TOKEN}" in body and f"parar_alertas={TOKEN}" in plain
    other = search(search_id=2, name="Perdizes <b>", params={
        "cidade": "sao-paulo", "negocio": "comprar", "bairro": "Perdizes"})
    subject, body, _ = alerts.digest(user, [(user, found), (other, deals().loc[["elsewhere"]])])
    assert subject == "3 imóveis novos nas suas buscas"
    assert "Perdizes &lt;b&gt;" in body


def test_rentals_show_a_monthly_price():
    user = search(business_type="RENTAL")
    _, body, _ = alerts.digest(user, [(user, deals().loc[["new"]])])
    assert "R$ 800.000 /mês" in body


def test_no_gmail_secrets_sends_nothing(monkeypatch):
    monkeypatch.delenv("GMAIL_USER", raising=False)
    monkeypatch.delenv("GMAIL_APP_PASSWORD", raising=False)
    assert alerts.run(db=None)["emails"] == 0


def test_the_filters_read_a_saved_searchs_words():
    keep = filters.matches(deals(), {"bairro": ["Pinheiros"], "quartos": "2", "preco_max": "880000"})
    assert list(deals().index[keep]) == ["new", "better"]


# --- A run against a throwaway Postgres -------------------------------------

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))
needs_db = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)


class FakeSMTP:
    def __init__(self, fail_for=()):
        self.sent, self.fail_for, self.quit_called = [], set(fail_for), False

    def login(self, user, password):
        self.login_as = user

    def send_message(self, message):
        if message["To"] in self.fail_for:
            raise OSError("refused")
        self.sent.append(message)

    def quit(self):
        self.quit_called = True


@pytest.fixture
def db(monkeypatch):
    from src import database, listings, users

    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
        users.remember_user(conn, "u1", "ana@example.com", "Ana")
        users.remember_user(conn, "u2", "bia@example.com", "Bia")
        users.remember_user(conn, "u3", "caio@example.com", "Caio")
        params = {"cidade": "sao-paulo", "negocio": "comprar", "bairro": "Pinheiros",
                  "quartos": "2"}
        users.save_search(conn, "u1", "Pinheiros", params)
        users.save_search(conn, "u2", "Pinheiros", params)
        users.save_search(conn, "u3", "Perdizes", {**params, "bairro": "Morumbi"})
        users.set_mark(conn, "u2", "better", users.HIDDEN)
        users.record_seen(conn, "u2", "new")
        conn.exec_driver_sql("UPDATE user_saved_searches SET created_at = %s", (SAVED_AT,))
    database._reflect_table.cache_clear()
    calls = []

    def fake_deals(conn, business_type, city):
        calls.append((city, business_type))
        return deals()

    monkeypatch.setattr(listings, "deals", fake_deals)
    monkeypatch.setenv("GMAIL_USER", "buskasa@example.com")
    monkeypatch.setenv("GMAIL_APP_PASSWORD", "app-password")
    database.db_manager.deals_calls = calls
    return database.db_manager


def notified(db):
    with db.get_connection() as conn:
        rows = conn.exec_driver_sql("""
            SELECT u.email, s.last_notified_at FROM user_saved_searches s JOIN app_users u
            USING (user_id) ORDER BY 1
        """).all()
    return {email: at for email, at in rows}


@needs_db
def test_a_run_emails_each_user_once_and_moves_their_searches_on(db):
    smtp = FakeSMTP()
    counts = alerts.run(db, now=NOW, smtp_factory=lambda: smtp)
    # Ana gets both new listings; Bia hid one and opened the other; Caio's
    # neighbourhood has none, so his search moves on without an email
    assert counts["emails"] == 1 and counts["listings"] == 2 and counts["failed"] == 0
    assert [m["To"] for m in smtp.sent] == ["ana@example.com"]
    assert smtp.sent[0]["List-Unsubscribe"].startswith("<https://")
    assert smtp.quit_called and db.deals_calls == [("São Paulo", "SALE")]
    assert all(at == NOW for at in notified(db).values())
    # Nothing new since: nothing sent
    assert alerts.run(db, now=NOW + timedelta(days=7), smtp_factory=FakeSMTP)["emails"] == 0


@needs_db
def test_a_failed_email_keeps_the_search_for_the_next_run(db):
    counts = alerts.run(db, now=NOW, smtp_factory=lambda: FakeSMTP({"ana@example.com"}))
    assert counts["failed"] == 1
    assert notified(db)["ana@example.com"] is None


@needs_db
def test_a_dry_run_changes_nothing(db, monkeypatch):
    monkeypatch.delenv("GMAIL_APP_PASSWORD")
    counts = alerts.run(db, now=NOW, dry_run=True, smtp_factory=None)
    assert counts["emails"] == 1
    assert all(at is None for at in notified(db).values())


@needs_db
def test_users_past_the_cap_wait_for_the_next_run(db):
    from src import users
    with db.get_transaction() as conn:
        users.set_mark(conn, "u2", "better", None)
    smtp = FakeSMTP()
    counts = alerts.run(db, now=NOW, smtp_factory=lambda: smtp, max_emails=1)
    assert counts["emails"] == 1 and counts["deferred"] == 1
    waiting = [email for email, at in notified(db).items() if at is None]
    assert len(waiting) == 1 and waiting[0] != smtp.sent[0]["To"]


@needs_db
def test_a_test_email_goes_to_the_sender_only_and_marks_nothing(db):
    smtp = FakeSMTP()
    counts = alerts.send_test(db, smtp_factory=lambda: smtp)
    assert counts["test_emails"] == 1
    assert [m["To"] for m in smtp.sent] == ["buskasa@example.com"]
    assert smtp.sent[0]["Subject"].startswith("[Teste]")
    assert alerts.TEST_TOKEN in smtp.sent[0]["List-Unsubscribe"]
    assert all(at is None for at in notified(db).values())


def test_pasted_secrets_are_cleaned(monkeypatch):
    monkeypatch.setenv("GMAIL_USER", " buskasa@example.com\n")
    monkeypatch.setenv("GMAIL_APP_PASSWORD", "abcd efgh ijkl mnop\n")
    assert alerts.gmail_credentials() == ("buskasa@example.com", "abcdefghijklmnop")
    monkeypatch.setenv("GMAIL_APP_PASSWORD", "  ")
    assert alerts.gmail_credentials() == (None, None)
