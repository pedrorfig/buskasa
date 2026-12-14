"""
How much room a listing seems to leave for negotiation, from what we see of
it: how long it has been on the market, whether its price has come down,
whether the same home is on several ads at different prices, and, for São
Paulo sales, how its asking price compares with the sales registered in its
building or stretch of street (src/registry.py).

Each sign scores points; their sum gives "Alto" or "Médio" potential, or
none. No sign is not a sign of no room: it may only mean we know too little,
so listings without points are labelled nothing rather than "Baixo".
"""
from datetime import date

import pandas as pd

HIGH, MEDIUM = "Alto", "Médio"
LEVELS = (HIGH, MEDIUM)
# Points for each level, at least
LEVEL_POINTS = {HIGH: 4, MEDIUM: 2}
# Days on the market for one point and for two. About the oldest third and
# sixth of the deals shown in December 2026: sales sit far longer than rentals
DAYS_ON_MARKET = {"SALE": (365, 730), "RENTAL": (90, 180)}
# A price cut counts from 2% down, from the highest price we saw
MIN_PRICE_CUT = 0.02
# Other ads of the same home dearer by this much show the price is soft;
# beyond the maximum, one of them is more likely a typo
AD_SPREAD = (0.05, 0.5)
# The asking price per m² this far above the registered sales, in %, for one
# point and for two
REGISTRY_GAP = (15, 30)


def months_text(days):
    """'há 8 meses', 'há 1 ano e 3 meses', 'há 2 anos'"""
    months = int(days // 30.4)
    years, months = divmod(months, 12)
    parts = []
    if years:
        parts.append(f"{years} ano{'s' if years > 1 else ''}")
    if months:
        parts.append(f"{months} {'mês' if months == 1 else 'meses'}")
    return "há " + " e ".join(parts) if parts else "há menos de um mês"


def short_brl(value):
    """R$ 850 mil, R$ 1,25 mi"""
    if value >= 1_000_000:
        return f"R$ {value / 1_000_000:.2f} mi".replace(".", ",").replace(",00 mi", " mi")
    if value >= 10_000:
        return f"R$ {value / 1000:.0f} mil"
    return f"R$ {value:,.0f}".replace(",", ".")


def present(value):
    return value is not None and not pd.isna(value)


def signs(listing, business_type, today):
    """
    [(points, reason)] for one listing (a row of the app's listings), most
    telling first
    """
    found = []
    price = listing.get("price")
    if not present(price) or price <= 0:
        return found

    # A cut from the highest price we have seen it at
    highest = listing.get("highest_price")
    if present(highest) and highest >= price * (1 + MIN_PRICE_CUT):
        cut = 1 - price / highest
        found.append((2, f"Preço já baixou {cut:.0%} (era {short_brl(highest)})"))

    # The same home asked for more elsewhere: the portal's other ads, and
    # its twin on another portal
    n_ads = int(listing.get("n_ads") or 1) + (1 if present(listing.get("twin_url")) else 0)
    if n_ads > 1:
        others = [p for p in (listing.get("highest_ad_price"), listing.get("twin_price"))
                  if present(p)]
        spread = max(others) / price - 1 if others else 0
        if AD_SPREAD[0] <= spread <= AD_SPREAD[1]:
            found.append((2, f"Mesmo imóvel em {n_ads} anúncios, com preço até {spread:.0%} maior"))
        else:
            found.append((1, f"Mesmo imóvel em {n_ads} anúncios"))

    # Asking well above what homes there sold for
    gap = listing.get("registry_gap_pct")
    if business_type == "SALE" and present(gap) and gap >= REGISTRY_GAP[0]:
        where = "do prédio" if listing.get("registry_level") == "building" else "do trecho"
        found.append((2 if gap >= REGISTRY_GAP[1] else 1,
                      f"Pedido {gap:.0f}% acima das vendas registradas {where}"))

    # Long on the market. The portal's creation date, else when we first saw
    # it: either way at least this long, as a re-listed ad starts over
    since = listing.get("listing_date")
    if not present(since):
        since = listing.get("first_seen_at")
    if present(since):
        days = (today - pd.Timestamp(since).date()).days
        one, two = DAYS_ON_MARKET.get(business_type, DAYS_ON_MARKET["SALE"])
        if days >= one:
            found.append((2 if days >= two else 1, f"Anunciado {months_text(days)}"))
    return found


def level(points):
    for name in LEVELS:
        if points >= LEVEL_POINTS[name]:
            return name
    return None


def assess(listings, business_type, today=None):
    """
    The listings' negotiation points, level and reasons, as three columns
    on the listings' index
    """
    today = today or date.today()
    found = [signs(row, business_type, today) for row in listings.to_dict("records")]
    points = [sum(p for p, _ in f) for f in found]
    return pd.DataFrame({
        "negotiation_points": points,
        "negotiation_level": [level(p) for p in points],
        "negotiation_reasons": [[reason for _, reason in f] for f in found],
    }, index=listings.index)
