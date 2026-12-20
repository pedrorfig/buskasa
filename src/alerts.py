"""
Email alerts for saved searches. After each weekly listings run, every
signed-in user with alerts on gets one email with the deals that appeared
since their last alert in each of their searches: the same listings the
search's link shows (src/filters.py), first seen since then, leaving out
those they hid or already opened.

Emails go out through Gmail's SMTP server with an app password:
GMAIL_USER and GMAIL_APP_PASSWORD. Without them nothing is sent and no
search moves on, so the next run with them sends what was missed.

Run: python -m src.alerts [--dry-run]
"""
import argparse
import html
import json
import logging
import os
import smtplib
import ssl
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import formataddr
from urllib.parse import urlencode

import pandas as pd
from sqlalchemy import text

from src import filters, listings
from src.cross_source import PORTAL_NAMES

logger = logging.getLogger(__name__)

# An unset GitHub secret arrives as an empty string
APP_URL = (os.getenv("APP_URL") or "https://buskasa.streamlit.app").rstrip("/")
SMTP_HOST, SMTP_PORT = "smtp.gmail.com", 465
# Gmail lets an account send about 500 emails a day; leave room for others.
# Users past this keep their place and get theirs the next week.
MAX_EMAILS_PER_RUN = 300
# Listings shown per search in an email; the link shows the rest
MAX_PER_SEARCH = 6
PARAM_ORDER = ("cidade", "negocio")


def due_searches(conn):
    """The searches with alerts on, with their user's email and alerts token"""
    rows = conn.execute(text("""
        SELECT s.search_id, s.user_id, s.name, s.params, s.created_at, s.last_notified_at,
            u.email, u.name AS user_name, u.alerts_token
        FROM user_saved_searches s JOIN app_users u USING (user_id)
        WHERE s.notify
        ORDER BY s.user_id, s.created_at, s.search_id
    """)).mappings().all()
    searches = []
    for row in rows:
        params = row["params"] if isinstance(row["params"], dict) else json.loads(row["params"])
        city = filters.CITY_PARAMS.get(first(params, "cidade"))
        business_type = filters.BUSINESS_PARAMS.get(first(params, "negocio"))
        if not city or not business_type:
            continue  # a search from before the link named both
        searches.append({**row, "params": params, "city": city, "business_type": business_type})
    return searches


def first(params, name):
    found = filters.values(params, name)
    return found[0] if found else None


def user_marks(conn, user_ids):
    """{user id: listing ids to leave out}: those hidden or already opened"""
    if not user_ids:
        return {}
    rows = conn.execute(text("""
        SELECT user_id, listing_id FROM user_listing_marks
        WHERE mark = 'hidden' AND user_id = ANY(:ids)
        UNION
        SELECT user_id, listing_id FROM user_listing_views WHERE user_id = ANY(:ids)
    """), {"ids": list(user_ids)})
    left_out = {}
    for user_id, listing_id in rows:
        left_out.setdefault(user_id, set()).add(listing_id)
    return left_out


def new_matches(deals, search, left_out=()):
    """
    The search's deals first seen since its last alert (or since it was
    saved), best discount first
    """
    since = pd.Timestamp(search["last_notified_at"] or search["created_at"])
    since = since.tz_localize("UTC") if since.tzinfo is None else since.tz_convert("UTC")
    seen_at = pd.to_datetime(deals["first_seen_at"], utc=True)
    keep = (
        filters.matches(deals, search["params"])
        & (seen_at > since)
        & ~deals.index.isin(list(left_out))
    )
    return deals.loc[keep].sort_values("below_median_pct", ascending=False)


def search_url(params):
    """The app's link for a search, city and business first"""
    ordered = {k: params[k] for k in PARAM_ORDER if k in params}
    ordered.update({k: v for k, v in params.items() if k not in ordered})
    return f"{APP_URL}/?{urlencode(ordered, doseq=True)}"


def stop_url(token):
    return f"{APP_URL}/?{urlencode({'parar_alertas': str(token)})}"


def brl(value):
    return "R$ " + f"{value:,.0f}".replace(",", ".")


def facts(listing):
    parts = [str(listing["neighborhood"])]
    if pd.notna(listing.get("total_area_m2")):
        parts.append(f"{listing['total_area_m2']:.0f} m²")
    if pd.notna(listing.get("bedrooms")):
        n = listing["bedrooms"]
        parts.append(f"{n:.0f} quarto{'' if n == 1 else 's'}")
    return " · ".join(parts)


def subject_for(sections):
    total = sum(len(found) for _, found in sections)
    noun = "imóvel novo" if total == 1 else "imóveis novos"
    if len(sections) == 1:
        return f"{total} {noun} em “{sections[0][0]['name']}”"
    return f"{total} {noun} nas suas buscas"


def listing_html(listing, is_sale):
    esc = html.escape
    price = brl(listing["price"]) + ("" if is_sale else " /mês")
    below = listing.get("below_median_pct")
    deal = (f'<span style="color:#0c5a4b;background:#e3f3ee;border-radius:6px;padding:2px 8px;'
            f'font-size:13px;font-weight:600">{below:.0f}% abaixo do bairro</span>'
            if pd.notna(below) and below > 0 else "")
    photo = ""
    if isinstance(listing.get("photo_url"), str):
        photo = (f'<img src="{esc(listing["photo_url"])}" width="120" height="80" alt="" '
                 'style="display:block;width:120px;height:80px;object-fit:cover;border-radius:8px">')
    link = ""
    if isinstance(listing.get("url"), str):
        portal = PORTAL_NAMES.get(listing.get("source"), "ZAP")
        link = (f'<a href="{esc(listing["url"])}" style="color:#127a64;font-weight:600;'
                f'text-decoration:none">Ver no {esc(portal)} →</a>')
    return f"""
<tr><td style="padding:10px 0;border-top:1px solid #e3eae7">
  <table role="presentation" cellpadding="0" cellspacing="0" width="100%"><tr>
    <td width="132" valign="top">{photo}</td>
    <td valign="top" style="font-family:Arial,sans-serif;color:#1d2b2a">
      <div style="font-size:18px;font-weight:700">{esc(price)}</div>
      <div style="font-size:14px;color:#5d6b68;margin:2px 0 6px">{esc(facts(listing))}</div>
      {deal}<div style="margin-top:6px;font-size:14px">{link}</div>
    </td>
  </tr></table>
</td></tr>"""


def digest(user, sections):
    """(subject, html, plain text) of a user's email: [(search, matches)]"""
    esc = html.escape
    first_name = (user["user_name"] or user["email"]).split()[0]
    blocks, lines = [], [f"Olá, {first_name}!", ""]
    for search, found in sections:
        is_sale = search["business_type"] == "SALE"
        shown = found.head(MAX_PER_SEARCH)
        more = len(found) - len(shown)
        url = search_url(search["params"])
        count = f"{len(found)} novo{'' if len(found) == 1 else 's'}"
        rows = "".join(listing_html(listing, is_sale) for _, listing in shown.iterrows())
        more_html = (f'<p style="font-family:Arial,sans-serif;font-size:14px;margin:8px 0 0">'
                     f'<a href="{esc(url)}" style="color:#127a64">e mais {more} na busca →</a></p>'
                     if more > 0 else "")
        blocks.append(f"""
<h2 style="font-family:Arial,sans-serif;font-size:17px;color:#1d2b2a;margin:28px 0 4px">
  {esc(search['name'])} <span style="font-weight:400;color:#5d6b68">· {count}</span></h2>
<table role="presentation" cellpadding="0" cellspacing="0" width="100%">{rows}</table>
{more_html}
<p style="font-family:Arial,sans-serif;font-size:14px;margin:10px 0 0">
  <a href="{esc(url)}" style="color:#127a64">Abrir a busca no Buskasa</a></p>""")
        lines.append(f"{search['name']} ({count})")
        for _, listing in shown.iterrows():
            price = brl(listing["price"]) + ("" if is_sale else " /mês")
            lines.append(f"- {price} · {facts(listing)} · {listing.get('url') or ''}")
        lines += [f"Abrir a busca: {url}", ""]

    stop = stop_url(user["alerts_token"])
    body = f"""<!DOCTYPE html>
<html lang="pt-BR"><body style="margin:0;background:#f2f6f5">
<table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="background:#f2f6f5">
<tr><td align="center" style="padding:24px 12px">
<table role="presentation" cellpadding="0" cellspacing="0" width="600"
  style="max-width:600px;background:#ffffff;border-radius:14px;padding:28px">
<tr><td>
  <div style="font-family:Arial,sans-serif;font-size:22px;font-weight:800;color:#127a64">Buskasa</div>
  <p style="font-family:Arial,sans-serif;font-size:16px;color:#1d2b2a;margin:16px 0 0">
    Olá, {esc(first_name)}! Apareceram imóveis novos abaixo do preço do bairro nas suas buscas.</p>
  {''.join(blocks)}
  <p style="font-family:Arial,sans-serif;font-size:12px;color:#7a8784;margin:32px 0 0;line-height:1.5">
    Você recebe este e-mail porque ativou alertas nas suas buscas salvas do Buskasa.
    Escolha quais buscas avisam em Minhas buscas, ou
    <a href="{esc(stop)}" style="color:#7a8784">pare todos os alertas</a>.</p>
</td></tr></table>
</td></tr></table>
</body></html>"""
    lines += ["Você recebe este e-mail porque ativou alertas nas suas buscas salvas do Buskasa.",
              f"Parar todos os alertas: {stop}"]
    return subject_for(sections), body, "\n".join(lines)


def message(sender, user, subject, body, plain):
    email = EmailMessage()
    email["From"] = formataddr(("Buskasa", sender))
    email["To"] = user["email"]
    email["Subject"] = subject
    email["List-Unsubscribe"] = f"<{stop_url(user['alerts_token'])}>"
    email.set_content(plain)
    email.add_alternative(body, subtype="html")
    return email


def run(db, now=None, dry_run=False, smtp_factory=None, max_emails=MAX_EMAILS_PER_RUN):
    """
    Send the alerts due. A user's searches move on to `now` once their email
    is sent, or when nothing new matched; a failed send keeps them for the
    next run. Returns counts, never listing details (the logs are public).
    """
    now = now or datetime.now(timezone.utc)
    sender, password = gmail_credentials()
    if not dry_run and not (sender and password):
        logger.warning("GMAIL_USER or GMAIL_APP_PASSWORD not set: no alerts sent")
        return {"searches": 0, "emails": 0, "skipped": "not configured"}

    with db.get_connection() as conn:
        searches = due_searches(conn)
        left_out = user_marks(conn, {s["user_id"] for s in searches})
        deals = {
            key: listings.deals(conn, key[1], key[0])
            for key in {(s["city"], s["business_type"]) for s in searches}
        }

    by_user = {}
    for search in searches:
        by_user.setdefault(search["user_id"], []).append(search)

    counts = {"searches": len(searches), "users": len(by_user), "emails": 0, "failed": 0,
              "listings": 0, "deferred": 0}
    done = []  # search ids that move on to now
    smtp = None
    try:
        for user_id, user_searches in by_user.items():
            sections = []
            for search in user_searches:
                found = new_matches(deals[(search["city"], search["business_type"])], search,
                                    left_out.get(user_id, ()))
                if len(found):
                    sections.append((search, found))
            if not sections:
                done += [s["search_id"] for s in user_searches]
                continue
            if counts["emails"] >= max_emails:
                counts["deferred"] += 1
                continue
            subject, body, plain = digest(user_searches[0], sections)
            counts["listings"] += sum(len(found) for _, found in sections)
            if dry_run:
                counts["emails"] += 1
                continue
            try:
                if smtp is None:
                    smtp = (smtp_factory or default_smtp)()
                    sign_in(smtp, sender, password)
                smtp.send_message(message(sender, user_searches[0], subject, body, plain))
            except Exception as error:  # one bad address must not stop the rest
                logger.warning(f"Alert email not sent: {type(error).__name__}")
                counts["failed"] += 1
                continue
            counts["emails"] += 1
            done += [s["search_id"] for s in user_searches]
    finally:
        if smtp is not None:
            try:
                smtp.quit()
            except Exception:
                pass

    if done and not dry_run:
        with db.get_transaction() as conn:
            conn.execute(text("""
                UPDATE user_saved_searches SET last_notified_at = :now
                WHERE search_id = ANY(:ids)
            """), {"now": now, "ids": done})
    return counts


def gmail_credentials():
    """
    GMAIL_USER and GMAIL_APP_PASSWORD, without what pasting them may add:
    spaces and line ends around them, and the spaces Google shows inside an
    app password. (None, None) when either is missing.
    """
    sender = (os.getenv("GMAIL_USER") or "").strip()
    password = "".join((os.getenv("GMAIL_APP_PASSWORD") or "").split())
    return (sender, password) if sender and password else (None, None)


# The stop link of a test email names no user, so clicking it changes nothing
TEST_TOKEN = "00000000-0000-0000-0000-000000000000"


def send_test(db, smtp_factory=None):
    """
    Check the Gmail secrets: send one email to GMAIL_USER itself, shaped like
    an alert, from the newest saved search's deals of the past week (alerts
    on or off). Nothing is marked as sent. Returns counts only.
    """
    sender, password = gmail_credentials()
    if not (sender and password):
        raise SystemExit("GMAIL_USER or GMAIL_APP_PASSWORD is not set")
    with db.get_connection() as conn:
        row = conn.execute(text("""
            SELECT search_id, name, params, created_at FROM user_saved_searches
            ORDER BY created_at DESC, search_id DESC LIMIT 1
        """)).mappings().first()
        sections = []
        if row is not None:
            params = row["params"] if isinstance(row["params"], dict) else json.loads(row["params"])
            city = filters.CITY_PARAMS.get(first(params, "cidade"))
            business_type = filters.BUSINESS_PARAMS.get(first(params, "negocio"))
            if city and business_type:
                search = {**row, "params": params, "city": city,
                          "business_type": business_type,
                          "last_notified_at": datetime.now(timezone.utc) - timedelta(days=7)}
                found = new_matches(listings.deals(conn, business_type, city), search)
                if len(found):
                    sections.append((search, found))
    user = {"email": sender, "user_name": "Buskasa", "alerts_token": TEST_TOKEN}
    if sections:
        subject, body, plain = digest(user, sections)
        subject = "[Teste] " + subject
    else:
        subject = "[Teste] Alertas do Buskasa"
        plain = "Os segredos do Gmail funcionam: este e-mail foi enviado pelo GitHub Actions."
        body = f"<p>{html.escape(plain)}</p>"
    smtp = (smtp_factory or default_smtp)()
    step = "signing in"
    try:
        sign_in(smtp, sender, password)
        step = "sending"
        smtp.send_message(message(sender, user, subject, body, plain))
    except smtplib.SMTPAuthenticationError as error:
        raise SystemExit(
            f"Gmail refused the sign-in ({error.smtp_code}): check GMAIL_USER is the full "
            "address and GMAIL_APP_PASSWORD is an app password of that account (16 letters, "
            "2-step verification on), not the account's own password"
        ) from None
    except smtplib.SMTPException as error:
        raise SystemExit(f"Gmail stopped while {step}: {type(error).__name__} "
                         f"{getattr(error, 'smtp_code', '')}") from None
    finally:
        try:
            smtp.quit()
        except smtplib.SMTPException:
            pass
    return {"test_emails": 1, "searches_shown": len(sections),
            "listings": sum(len(found) for _, found in sections)}


def check_gmail():
    """
    Sign in to Gmail on both its ports, step by step, and report how far
    each got with Gmail's own replies (they never hold the password). Sends
    nothing. Returns [(port, step reached, outcome)].
    """
    sender, password = gmail_credentials()
    if not sender:
        return [(None, "secrets", "GMAIL_USER or GMAIL_APP_PASSWORD is not set")]
    found = [(None, "secrets", "user has "
              f"{'an @' if '@' in sender else 'no @'}, ascii {sender.isascii()}; "
              f"password has {len(password)} characters, letters only "
              f"{password.isalpha()}")]
    for port in (465, 587):
        step, smtp = "connecting", None
        try:
            if port == 465:
                smtp = smtplib.SMTP_SSL(SMTP_HOST, port, timeout=30,
                                        context=ssl.create_default_context())
            else:
                smtp = smtplib.SMTP(SMTP_HOST, port, timeout=30)
                step = "starting TLS"
                smtp.starttls(context=ssl.create_default_context())
            step = "greeting"
            code, _ = smtp.ehlo()
            auth = smtp.esmtp_features.get("auth", "none")
            step = f"signing in (greeting {code}, sign-in methods: {auth})"
            sign_in(smtp, sender, password)
            found.append((port, step, "signed in"))
        except Exception as error:
            reply = getattr(error, "smtp_error", b"")
            reply = reply.decode(errors="replace") if isinstance(reply, bytes) else str(reply)
            detail = str(error) if isinstance(error, smtplib.SMTPServerDisconnected) else reply
            found.append((port, step, f"{type(error).__name__} "
                          f"{getattr(error, 'smtp_code', '')} {detail}".strip()))
        finally:
            if smtp is not None:
                try:
                    smtp.quit()
                except Exception:
                    pass
    return found


def sign_in(smtp, sender, password):
    """
    Sign in with AUTH PLAIN only. smtplib's login() tries each method in
    turn, and Gmail closes the connection after refusing the first, so
    login() would report a dropped connection instead of Gmail's reply.
    """
    if not hasattr(smtp, "auth"):  # a test's fake server
        return smtp.login(sender, password)
    smtp.ehlo_or_helo_if_needed()
    smtp.user, smtp.password = sender, password
    smtp.auth("PLAIN", smtp.auth_plain)


def default_smtp():
    return smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, context=ssl.create_default_context(),
                            timeout=30)


def main():
    from dotenv import load_dotenv
    from src.database import db_manager

    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Email saved searches' new listings")
    parser.add_argument("--dry-run", action="store_true",
                        help="Count what would be sent, send nothing, change nothing")
    parser.add_argument("--test", action="store_true",
                        help="Send one sample email to GMAIL_USER itself, change nothing")
    args = parser.parse_args()
    if args.test:
        for port, step, outcome in check_gmail():
            print(f"::notice::Gmail port {port}, {step}: {outcome}")
        try:
            print(json.dumps(send_test(db_manager)))
        except SystemExit as error:
            print(f"::error::{error}")  # shown on the GitHub run's page
            raise
        except Exception as error:  # the type only: a message could name a host
            print(f"::error::The test email failed: {type(error).__name__}")
            raise SystemExit(1) from None
        return
    counts = run(db_manager, dry_run=args.dry_run)
    print(json.dumps(counts))
    if counts.get("failed"):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
