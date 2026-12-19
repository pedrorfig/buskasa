"""
What a signed-in user keeps: marks (saved or hidden), seen listings and
saved searches, each user's apart from the others'.

Runs only against a throwaway Postgres (BUSKASA_TEST_DB=1 and DB_*), like
test_database.py.
"""
import os
from pathlib import Path

import pytest

from src import database, users

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))
pytestmark = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)


@pytest.fixture
def conn():
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
    database._reflect_table.cache_clear()
    with database.db_manager.get_transaction() as conn:
        users.remember_user(conn, "u1", "ana@example.com", "Ana")
        users.remember_user(conn, "u2", "bia@example.com", None)
        yield conn


def test_a_user_is_remembered_once(conn):
    users.remember_user(conn, "u1", "ana@example.com", "Ana Maria")
    rows = conn.exec_driver_sql("SELECT user_id, name FROM app_users ORDER BY 1").all()
    assert [tuple(r) for r in rows] == [("u1", "Ana Maria"), ("u2", None)]


def test_marks_replace_each_other_and_stay_per_user(conn):
    users.set_mark(conn, "u1", "L1", users.SAVED)
    users.set_mark(conn, "u1", "L2", users.HIDDEN)
    users.set_mark(conn, "u2", "L1", users.HIDDEN)
    # Saving a hidden listing unhides it
    users.set_mark(conn, "u1", "L2", users.SAVED)
    assert users.marks(conn, "u1") == {"L1": "saved", "L2": "saved"}
    users.set_mark(conn, "u1", "L1", None)
    assert users.marks(conn, "u1") == {"L2": "saved"}
    assert users.marks(conn, "u2") == {"L1": "hidden"}
    with pytest.raises(ValueError):
        users.set_mark(conn, "u1", "L1", "liked")


def test_seen_is_recorded_once(conn):
    users.record_seen(conn, "u1", "L1")
    users.record_seen(conn, "u1", "L1")
    users.record_seen(conn, "u1", "L2")
    assert users.seen(conn, "u1") == {"L1", "L2"} and users.seen(conn, "u2") == set()


def test_saved_searches(conn, monkeypatch):
    params = {"cidade": "sao-paulo", "negocio": "comprar", "bairro": ["Pinheiros", "Perdizes"]}
    assert users.save_search(conn, "u1", "  2 quartos   Pinheiros ", params)
    # The same name replaces it
    assert users.save_search(conn, "u1", "2 quartos Pinheiros", {**params, "quartos": "2"})
    found = users.saved_searches(conn, "u1")
    assert len(found) == 1 and found[0]["name"] == "2 quartos Pinheiros"
    assert found[0]["params"]["quartos"] == "2" and found[0]["params"]["bairro"][1] == "Perdizes"
    with pytest.raises(ValueError):
        users.save_search(conn, "u1", "   ", params)

    # Another user cannot delete it
    users.delete_search(conn, "u2", found[0]["search_id"])
    assert len(users.saved_searches(conn, "u1")) == 1
    users.delete_search(conn, "u1", found[0]["search_id"])
    assert users.saved_searches(conn, "u1") == []

    # A limit per user, though an existing name can still be replaced
    monkeypatch.setattr(users, "MAX_SAVED_SEARCHES", 2)
    assert users.save_search(conn, "u1", "a", params) and users.save_search(conn, "u1", "b", params)
    assert not users.save_search(conn, "u1", "c", params)
    assert users.save_search(conn, "u1", "a", {"cidade": "rio-de-janeiro"})


def test_alerts_can_be_turned_off_per_search_and_by_the_email_link(conn):
    params = {"cidade": "sao-paulo", "negocio": "comprar"}
    users.save_search(conn, "u1", "A", params)
    users.save_search(conn, "u1", "B", params, notify=False)
    users.save_search(conn, "u2", "C", params)
    by_name = {s["name"]: s for s in users.saved_searches(conn, "u1")}
    assert by_name["A"]["notify"] and not by_name["B"]["notify"]

    users.set_notify(conn, "u1", by_name["B"]["search_id"], True)
    # Another user cannot change it
    users.set_notify(conn, "u2", by_name["A"]["search_id"], False)
    assert all(s["notify"] for s in users.saved_searches(conn, "u1"))

    token = conn.exec_driver_sql("SELECT alerts_token FROM app_users WHERE user_id = 'u1'").scalar()
    assert users.stop_alerts(conn, token) == 2
    assert not any(s["notify"] for s in users.saved_searches(conn, "u1"))
    assert users.saved_searches(conn, "u2")[0]["notify"]
    assert users.stop_alerts(conn, "not-a-token") is None
    assert users.stop_alerts(conn, "00000000-0000-0000-0000-000000000000") is None
