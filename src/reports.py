"""
Listings reported by visitors as fraud or wrong information.

A report is stored in listing_reports. The first pending report on a listing
emails the owner (through Resend) a link with a one-time code; opening it in
the app shows the report with buttons to confirm or reject it. A confirmed
report hides the listing from the app for good.
"""
import hashlib
import html
import json
import logging
import os
import secrets
import urllib.request
from urllib.parse import urlencode

from sqlalchemy import text

logger = logging.getLogger(__name__)

REASONS = {
    "fraud": "Possível fraude",
    "wrong_info": "Informação incorreta",
    "unavailable": "Já vendido ou alugado",
    "other": "Outro",
}
MAX_COMMENT_LENGTH = 1000
DEFAULT_APP_URL = "https://buskasa.streamlit.app"
RESEND_URL = "https://api.resend.com/emails"
# Resend's shared sender: it delivers to the Resend account's own address
# without a domain of our own
DEFAULT_FROM = "Buskasa <onboarding@resend.dev>"


def hash_token(token):
    return hashlib.sha256(token.encode()).hexdigest()


def create_report(conn, listing_id, reason, comment=None):
    """
    Store a report. Returns (review code, whether to email): only the first
    pending report on a listing is emailed, so repeats don't flood the inbox.
    """
    if reason not in REASONS:
        raise ValueError(f"unknown reason {reason!r}")
    comment = (comment or "").strip()[:MAX_COMMENT_LENGTH] or None
    already_pending = conn.execute(
        text(
            "SELECT 1 FROM listing_reports"
            " WHERE listing_id = :listing_id AND status = 'pending' LIMIT 1"
        ),
        {"listing_id": listing_id},
    ).first()
    token = secrets.token_urlsafe(32)
    conn.execute(
        text(
            "INSERT INTO listing_reports"
            " (listing_id, reason, comment, review_token_hash)"
            " VALUES (:listing_id, :reason, :comment, :hash)"
        ),
        {"listing_id": listing_id, "reason": reason, "comment": comment,
         "hash": hash_token(token)},
    )
    return token, already_pending is None


def mark_emailed(conn, token):
    conn.execute(
        text("UPDATE listing_reports SET emailed_at = now() WHERE review_token_hash = :hash"),
        {"hash": hash_token(token)},
    )


def get_report(conn, token):
    """The report a review code belongs to, with its listing, or None"""
    row = conn.execute(
        text(
            """
            SELECT r.id, r.listing_id, r.reason, r.comment, r.status,
                   r.created_at, r.reviewed_at,
                   (SELECT count(*) FROM listing_reports o
                    WHERE o.listing_id = r.listing_id) AS n_reports,
                   l.url, l.price, l.neighborhood, l.city, l.business_type
            FROM listing_reports r
            LEFT JOIN fact_listings l ON l.listing_id = r.listing_id
            WHERE r.review_token_hash = :hash
            """
        ),
        {"hash": hash_token(token)},
    ).mappings().first()
    return dict(row) if row else None


def review_report(conn, token, confirm):
    """
    Confirm or reject a pending report, and with it every other pending
    report on the same listing. Returns the listing id, or None when the code
    is unknown or the report was already reviewed.
    """
    report = conn.execute(
        text(
            "SELECT listing_id FROM listing_reports"
            " WHERE review_token_hash = :hash AND status = 'pending'"
        ),
        {"hash": hash_token(token)},
    ).first()
    if report is None:
        return None
    conn.execute(
        text(
            "UPDATE listing_reports SET status = :status, reviewed_at = now()"
            " WHERE listing_id = :listing_id AND status = 'pending'"
        ),
        {"status": "confirmed" if confirm else "rejected",
         "listing_id": report.listing_id},
    )
    return report.listing_id


def review_url(token, app_url=None):
    app_url = (app_url or os.getenv("APP_URL") or DEFAULT_APP_URL).rstrip("/")
    return f"{app_url}/?{urlencode({'revisar': token})}"


def report_email(listing, reason, comment, token, app_url=None):
    """Subject and HTML body of the email about a new report"""
    price = listing.get("price")
    price = f"R$ {price:,.0f}".replace(",", ".") if price == price and price else "?"
    subject = f"Buskasa: anúncio reportado ({REASONS[reason]})"
    rows = [
        ("Motivo", REASONS[reason]),
        ("Comentário", comment or "—"),
        ("Anúncio", listing.get("listing_id")),
        ("Bairro", listing.get("neighborhood") if isinstance(listing.get("neighborhood"), str) else "?"),
        ("Preço", price),
    ]
    table = "".join(
        f"<tr><td><b>{html.escape(str(k))}</b></td><td>{html.escape(str(v))}</td></tr>"
        for k, v in rows
    )
    link = listing.get("url")
    ad = (
        f'<p><a href="{html.escape(link)}">Ver o anúncio no ZAP</a></p>'
        if isinstance(link, str) else ""
    )
    body = (
        f"<p>Um visitante reportou um anúncio.</p><table>{table}</table>{ad}"
        f'<p><a href="{html.escape(review_url(token, app_url))}">'
        "Revisar: confirmar e esconder, ou rejeitar</a></p>"
    )
    return subject, body


def send_email(subject, body):
    """
    Send an email to REPORTS_EMAIL_TO through Resend. Returns False, without
    raising, when it is not set up or Resend refuses: the report is kept.
    """
    api_key = os.getenv("RESEND_API_KEY")
    to = os.getenv("REPORTS_EMAIL_TO")
    if not api_key or not to:
        logger.warning("RESEND_API_KEY or REPORTS_EMAIL_TO not set: report not emailed")
        return False
    request = urllib.request.Request(
        RESEND_URL,
        data=json.dumps({
            "from": os.getenv("REPORTS_EMAIL_FROM") or DEFAULT_FROM,
            "to": [to],
            "subject": subject,
            "html": body,
        }).encode(),
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "User-Agent": "buskasa",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return 200 <= response.status < 300
    except Exception as error:  # a failed email must not lose the report
        logger.warning(f"Report email not sent: {error}")
        return False
