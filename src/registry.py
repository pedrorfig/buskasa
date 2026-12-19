"""
What São Paulo's registered sales (ITBI, loaded by itbi.py) say about a
listing, for its card: the sales in its building, or on its stretch of
street when the building has none or its street number is only estimated,
and how the asking price compares with them.

Comparing needs care: the registry's area is the IPTU built area, which
includes the unit's share of common areas, so the ad's price per m² is first
divided by the neighbourhood's measured factor (ref_itbi_area_factors).
Rentals get the building's facts but no comparison: the registry has sales.
"""
from dataclasses import dataclass, field
from datetime import date
from typing import Optional

import pandas as pd
from sqlalchemy import text

from src.street_names import STRETCH_NUMBERS, street_key
from src.unit_types import UNIT_TYPE_FAMILIES

CITY = "São Paulo"
# Sales needed to compare a listing with them
MIN_BUILDING_SALES = 3
MIN_STRETCH_SALES = 5
# A building whose recent sales are all within this share of its median
# built area has, in effect, one floor plan
ONE_PLAN_SPREAD = 0.15
ONE_PLAN_MIN_SALES = 3
# An ad of such a building is its usual flat when the building's built
# area over the ad's area is in this range (built includes common areas)
SAME_PLAN_RATIO = (0.95, 2.0)
FAMILY = {t: family for family, types in UNIT_TYPE_FAMILIES.items() for t in types}
MONTHS = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]


@dataclass
class Insight:
    """What the registry says about one listing"""
    level: str                      # "building" or "stretch"
    n_sales: int
    first_sale_date: date
    last_sale_date: date
    median_price: int
    median_price_per_built_area: float
    year_built: Optional[int] = None
    standard: Optional[str] = None
    n_buildings: Optional[int] = None
    recent_sales: list = field(default_factory=list)
    # The asking price against the sales, in %: +15 is 15% above
    gap_pct: Optional[float] = None
    factor: Optional[float] = None


def listing_keys(listings):
    """
    How to find each listing in the registry: its street key, its number
    when it is the ad's own (an estimated one would point at a random
    building of the block), its CEP, stretch and unit family.
    """
    number = pd.to_numeric(listings["street_number"], errors="coerce")
    zip_code = listings["zip_code"].astype(str).str.replace(r"\D", "", regex=True)
    return pd.DataFrame({
        "street_key": listings["street_address"].map(street_key),
        "street_number": number.where(listings["street_number_is_estimated"].eq(False)),
        "zip_code": zip_code.where(zip_code.str.len() == 8),
        "stretch": number // STRETCH_NUMBERS,
        "family": listings["unit_type"].map(FAMILY),
    }, index=listings.index)


def fetch(conn, keys):
    """The buildings, stretches and area factors the listings may need"""
    buildings = keys.dropna(subset=["street_number"])
    by_name = buildings[buildings.street_key != ""]
    by_zip = buildings.dropna(subset=["zip_code"])
    stretches = keys.dropna(subset=["stretch", "family"])
    stretches = stretches[stretches.street_key != ""]
    found_buildings = pd.read_sql(text("""
        SELECT b.* FROM ref_itbi_buildings b
        JOIN unnest(CAST(:keys AS text[]), CAST(:numbers AS integer[])) AS w(k, n)
            ON b.street_key = w.k AND b.street_number = w.n
        WHERE b.city = :city
        UNION
        SELECT b.* FROM ref_itbi_buildings b
        JOIN unnest(CAST(:zips AS text[]), CAST(:zip_numbers AS integer[])) AS w(z, n)
            ON b.zip_code = w.z AND b.street_number = w.n
        WHERE b.city = :city
    """), conn, params={
        "city": CITY,
        "keys": list(by_name.street_key), "numbers": [int(n) for n in by_name.street_number],
        "zips": list(by_zip.zip_code), "zip_numbers": [int(n) for n in by_zip.street_number],
    })
    found_stretches = pd.read_sql(text("""
        SELECT s.* FROM ref_itbi_stretches s
        JOIN unnest(CAST(:keys AS text[]), CAST(:stretches AS integer[]), CAST(:families AS text[]))
            AS w(k, s, f)
            ON s.street_key = w.k AND s.stretch = w.s AND s.unit_type = w.f
        WHERE s.city = :city
    """), conn, params={
        "city": CITY, "keys": list(stretches.street_key),
        "stretches": [int(s) for s in stretches.stretch], "families": list(stretches.family),
    })
    factors = pd.read_sql(text(
        "SELECT neighborhood, unit_type, factor FROM ref_itbi_area_factors WHERE city = :city"
    ), conn, params={"city": CITY})
    return found_buildings, found_stretches, factors


def area_factor(factors, neighborhood, family):
    """The neighbourhood's factor, else the city's, else None"""
    for place in (neighborhood, ""):
        match = factors[(factors.neighborhood == place) & (factors.unit_type == family)]
        if not match.empty:
            return float(match.factor.iloc[0])
    return None


def insights(listings, buildings, stretches, factors, is_sale):
    """
    {listing id: Insight} for the listings the registry knows something
    about: their building when it has sales, else their stretch of street.
    """
    keys = listing_keys(listings)
    by_name = {(b.street_key, b.street_number): b for b in buildings.itertuples()}
    by_zip = {(b.zip_code, b.street_number): b for b in buildings.itertuples()}
    by_stretch = {(s.street_key, s.stretch, s.unit_type): s for s in stretches.itertuples()}
    found = {}
    for listing_id, key in keys.iterrows():
        listing = listings.loc[listing_id]
        building = None
        if pd.notna(key.street_number):
            number = int(key.street_number)
            building = by_name.get((key.street_key, number)) or by_zip.get((key.zip_code, number))
        stretch = None
        if pd.notna(key.stretch) and isinstance(key.family, str):
            stretch = by_stretch.get((key.street_key, int(key.stretch), key.family))
        if building is not None:
            insight = Insight(
                level="building", n_sales=int(building.n_sales),
                first_sale_date=building.first_sale_date, last_sale_date=building.last_sale_date,
                median_price=int(building.median_price),
                median_price_per_built_area=float(building.median_price_per_built_area),
                year_built=int(building.year_built) if pd.notna(building.year_built) else None,
                standard=building.standard if isinstance(building.standard, str) else None,
                recent_sales=list(building.recent_sales or []),
            )
            comparable = (building.n_sales >= MIN_BUILDING_SALES
                          and building.unit_type == key.family)
        elif stretch is not None and stretch.n_sales >= MIN_STRETCH_SALES:
            insight = Insight(
                level="stretch", n_sales=int(stretch.n_sales),
                first_sale_date=stretch.first_sale_date, last_sale_date=stretch.last_sale_date,
                median_price=int(stretch.median_price),
                median_price_per_built_area=float(stretch.median_price_per_built_area),
                n_buildings=int(stretch.n_buildings),
            )
            comparable = True
        else:
            continue
        insight.factor = area_factor(factors, listing["neighborhood"], key.family)
        if not (is_sale and comparable):
            pass
        elif building is not None and same_plan(building, listing):
            # The building's usual flat: its price against theirs. The
            # neighbourhood's area factor can be far from this building's
            # own (an ad of 85 m² in a building of 97 m² built, where the
            # neighbourhood says 1.55 x 85 = 132 m²)
            insight.gap_pct = round((listing["price"] / insight.median_price - 1) * 100)
        elif insight.factor and listing["price_per_area"] > 0:
            asked = listing["price_per_area"] / insight.factor
            insight.gap_pct = round((asked / insight.median_price_per_built_area - 1) * 100)
        found[listing_id] = insight
    return found


def same_plan(building, listing):
    """
    Whether the listing is the building's usual flat: the building's sales
    are all about one size, and the ad's area fits it
    """
    median = getattr(building, "median_built_area", None)
    areas = [sale.get("built_area") for sale in (building.recent_sales or [])]
    areas = [a for a in areas if a]
    if not median or pd.isna(median) or len(areas) < ONE_PLAN_MIN_SALES:
        return False
    if any(abs(a / median - 1) > ONE_PLAN_SPREAD for a in areas):
        return False
    area, price = listing.get("total_area_m2"), listing.get("price")
    if not area or pd.isna(area) or not price or pd.isna(price) or area <= 0:
        return False
    low, high = SAME_PLAN_RATIO
    return low <= median / area <= high


# ---- Words for the card ---------------------------------------------------------

def month_year(day):
    return f"{MONTHS[day.month - 1]}/{day.year}"


def short_brl(value):
    """R$ 850 mil, R$ 1,2 mi"""
    if value >= 1_000_000:
        return f"R$ {value / 1_000_000:.1f} mi".replace(".", ",")
    return f"R$ {value / 1000:.0f} mil"


def brl_per_area(value):
    """R$ 9.600/m²"""
    return f"R$ {value:,.0f}/m²".replace(",", ".")


def median_line(insight):
    """
    The sales' median: the total price in a building, whose homes are much
    alike; on a stretch of street, whose homes differ in size, the price per
    m², in the ad's terms (times the area factor) when there is a factor
    """
    if insight.level == "building":
        return f"mediana {short_brl(insight.median_price)}"
    if insight.factor:
        return f"mediana {brl_per_area(insight.median_price_per_built_area * insight.factor)}"
    return f"mediana {brl_per_area(insight.median_price_per_built_area)} construído"


def summary_line(insight):
    """'7 vendas registradas neste prédio desde jan/2024 · mediana R$ 1,2 mi'"""
    plural = "s" if insight.n_sales != 1 else ""
    where = ("neste prédio" if insight.level == "building"
             else f"neste trecho da rua ({insight.n_buildings} prédios ou casas)")
    return (f"{insight.n_sales} venda{plural} registrada{plural} {where} desde "
            f"{month_year(insight.first_sale_date)} · {median_line(insight)}")


def building_line(insight):
    """'Construído em 1978 · Residencial vertical, padrão B', or None"""
    parts = []
    if insight.year_built:
        parts.append(f"Construído em {insight.year_built}")
    if insight.standard:
        parts.append(insight.standard)
    return " · ".join(parts) or None


def gap_badge(insight):
    """(text, colour) comparing the asking price with the sales, or None"""
    if insight.gap_pct is None:
        return None
    gap = insight.gap_pct
    if abs(gap) < 5:
        return "Pedido em linha com as vendas registradas", "gray"
    where = "do prédio" if insight.level == "building" else "do trecho"
    if gap > 0:
        return f"Pedido {gap:.0f}% acima das vendas registradas {where}", "orange"
    return f"Pedido {-gap:.0f}% abaixo das vendas registradas {where}", "green"


def recent_sales_lines(insight):
    """'ago/2026 · R$ 850 mil · 120 m² construídos', newest first"""
    return [
        f"{month_year(date.fromisoformat(sale['date']))} · {short_brl(sale['price'])} · "
        f"{sale['built_area']:.0f} m² construídos"
        for sale in insight.recent_sales
    ]


# ---- Stored for the negotiation filter -------------------------------------------

def listing_gaps(listings, buildings, stretches, factors):
    """
    {listing id: (level, n_sales, gap_pct)} for the sale listings the
    registry can compare
    """
    return {
        listing_id: (insight.level, insight.n_sales, int(insight.gap_pct))
        for listing_id, insight in insights(listings, buildings, stretches, factors, True).items()
        if insight.gap_pct is not None
    }


def refresh_listing_gaps(db):
    """
    Compare every active São Paulo sale listing with the registered sales
    and keep fact_listing_registry in step: only new and changed rows are
    written, and listings no longer comparable are removed.

    Args:
        db: The database manager (src.database.db_manager)

    Returns:
        dict: Counts of compared, written and deleted rows
    """
    with db.get_connection() as conn:
        listings = pd.read_sql(text("""
            -- Price and area too: a building's usual flat is compared by its
            -- price (see same_plan)
            SELECT listing_id, neighborhood, unit_type, price, total_area_m2, price_per_area,
                street_address, street_number, street_number_is_estimated, zip_code
            FROM fact_listings
            WHERE is_active AND city = :city AND business_type = 'SALE' AND price_per_area > 0
        """), conn, params={"city": CITY}, index_col="listing_id")
        stored = {row.listing_id: (row.level, row.n_sales, row.gap_pct) for row in conn.execute(
            text("SELECT listing_id, level, n_sales, gap_pct FROM fact_listing_registry"))}
        buildings, stretches, factors = fetch(conn, listing_keys(listings))
    gaps = listing_gaps(listings, buildings, stretches, factors)
    changed = [
        {"listing_id": listing_id, "level": level, "n_sales": n_sales, "gap_pct": gap}
        for listing_id, (level, n_sales, gap) in gaps.items()
        if stored.get(listing_id) != (level, n_sales, gap)
    ]
    gone = [listing_id for listing_id in stored if listing_id not in gaps]
    with db.get_transaction() as conn:
        # One statement for all the rows: one per row would wait on a round
        # trip to the database each, which took most of an hour
        if changed:
            conn.execute(text("""
                INSERT INTO fact_listing_registry (listing_id, level, n_sales, gap_pct)
                SELECT * FROM unnest(CAST(:ids AS text[]), CAST(:levels AS text[]),
                    CAST(:n_sales AS integer[]), CAST(:gaps AS smallint[]))
                ON CONFLICT (listing_id) DO UPDATE SET level = EXCLUDED.level,
                    n_sales = EXCLUDED.n_sales, gap_pct = EXCLUDED.gap_pct, updated_at = now()
            """), {
                "ids": [row["listing_id"] for row in changed],
                "levels": [row["level"] for row in changed],
                "n_sales": [row["n_sales"] for row in changed],
                "gaps": [row["gap_pct"] for row in changed],
            })
        if gone:
            conn.execute(text("DELETE FROM fact_listing_registry WHERE listing_id = ANY(:ids)"),
                         {"ids": gone})
    return {"compared": len(gaps), "written": len(changed), "deleted": len(gone)}
