"""
What a signed-in user keeps: listings saved, hidden and seen, and saved
searches. Users sign in with Google through Streamlit's st.login; the app
keys everything on the identity token's subject.

Every function takes an open connection, so the app decides the
transaction and the tests can use their own database.
"""
import json
import uuid

from sqlalchemy import text

SAVED, HIDDEN = "saved", "hidden"
MARKS = (SAVED, HIDDEN)
# Searches one user can keep
MAX_SAVED_SEARCHES = 20
MAX_NAME_LENGTH = 60


def remember_user(conn, user_id, email, name=None):
    """Record the user on sign-in, or note they are back"""
    conn.execute(text("""
        INSERT INTO app_users (user_id, email, name) VALUES (:user_id, :email, :name)
        ON CONFLICT (user_id) DO UPDATE SET email = EXCLUDED.email, name = EXCLUDED.name,
            last_seen_at = now()
    """), {"user_id": user_id, "email": email, "name": name})


def marks(conn, user_id):
    """{listing id: 'saved' or 'hidden'}"""
    rows = conn.execute(text(
        "SELECT listing_id, mark FROM user_listing_marks WHERE user_id = :user_id"
    ), {"user_id": user_id})
    return {row.listing_id: row.mark for row in rows}


def set_mark(conn, user_id, listing_id, mark):
    """Save or hide a listing, or clear its mark with None"""
    if mark is None:
        conn.execute(text("""
            DELETE FROM user_listing_marks WHERE user_id = :user_id AND listing_id = :listing_id
        """), {"user_id": user_id, "listing_id": listing_id})
        return
    if mark not in MARKS:
        raise ValueError(f"Unknown mark: {mark}")
    conn.execute(text("""
        INSERT INTO user_listing_marks (user_id, listing_id, mark)
        VALUES (:user_id, :listing_id, :mark)
        ON CONFLICT (user_id, listing_id) DO UPDATE SET mark = EXCLUDED.mark, created_at = now()
    """), {"user_id": user_id, "listing_id": listing_id, "mark": mark})


def seen(conn, user_id):
    """The ids of the listings the user has opened"""
    rows = conn.execute(text(
        "SELECT listing_id FROM user_listing_views WHERE user_id = :user_id"
    ), {"user_id": user_id})
    return {row.listing_id for row in rows}


def record_seen(conn, user_id, listing_id):
    """Note that the user opened a listing; once is enough"""
    conn.execute(text("""
        INSERT INTO user_listing_views (user_id, listing_id) VALUES (:user_id, :listing_id)
        ON CONFLICT DO NOTHING
    """), {"user_id": user_id, "listing_id": listing_id})


def saved_searches(conn, user_id):
    """[{search_id, name, params, notify}], newest first"""
    rows = conn.execute(text("""
        SELECT search_id, name, params, notify FROM user_saved_searches
        WHERE user_id = :user_id ORDER BY created_at DESC, search_id DESC
    """), {"user_id": user_id}).mappings()
    return [dict(row) for row in rows]


def save_search(conn, user_id, name, params, notify=True):
    """
    Keep the search's link parameters under a name; the same name again
    replaces it. Returns False when the user already has the most searches
    allowed and this is a new name. With notify, its new listings are
    emailed after each weekly run (see src/alerts.py).
    """
    name = " ".join(name.split())[:MAX_NAME_LENGTH]
    if not name:
        raise ValueError("A saved search needs a name")
    count, exists = conn.execute(text("""
        SELECT count(*), count(*) FILTER (WHERE name = :name)
        FROM user_saved_searches WHERE user_id = :user_id
    """), {"user_id": user_id, "name": name}).one()
    if not exists and count >= MAX_SAVED_SEARCHES:
        return False
    conn.execute(text("""
        INSERT INTO user_saved_searches (user_id, name, params, notify)
        VALUES (:user_id, :name, CAST(:params AS jsonb), :notify)
        ON CONFLICT (user_id, name) DO UPDATE SET params = EXCLUDED.params,
            notify = EXCLUDED.notify, created_at = now(), last_notified_at = NULL
    """), {"user_id": user_id, "name": name, "notify": notify,
           "params": json.dumps(params, ensure_ascii=False)})
    return True


def delete_search(conn, user_id, search_id):
    """Forget one of the user's searches (another user's is left alone)"""
    conn.execute(text("""
        DELETE FROM user_saved_searches WHERE user_id = :user_id AND search_id = :search_id
    """), {"user_id": user_id, "search_id": search_id})


def set_notify(conn, user_id, search_id, notify):
    """Turn a search's email alerts on or off (another user's is left alone)"""
    conn.execute(text("""
        UPDATE user_saved_searches SET notify = :notify
        WHERE user_id = :user_id AND search_id = :search_id
    """), {"user_id": user_id, "search_id": search_id, "notify": notify})


def stop_alerts(conn, token):
    """
    Turn off every alert of the user an email's link names. Returns how many
    searches were turned off, or None when the link names no user.
    """
    try:
        uuid.UUID(str(token))
    except ValueError:
        return None
    user_id = conn.execute(text(
        "SELECT user_id FROM app_users WHERE alerts_token = CAST(:token AS uuid)"
    ), {"token": str(token)}).scalar()
    if user_id is None:
        return None
    return conn.execute(text("""
        UPDATE user_saved_searches SET notify = false WHERE user_id = :user_id AND notify
    """), {"user_id": user_id}).rowcount
