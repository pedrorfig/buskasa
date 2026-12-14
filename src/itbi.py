"""
São Paulo's ITBI open data: every property transfer the city taxed, published
by its Finance department as one spreadsheet per year, updated monthly.

Only home sales are kept: "Compra e venda" of a whole apartment or house,
with a declared price of at least half the city's reference value (lower
declarations are often not at market) and a plausible price per built m².
They are summed up per building (street and number) and per stretch of 200
street numbers, for the app to compare listings with actual sales.

The files carry no names of buyers or sellers; nothing here stores unit
numbers either.
"""
import hashlib
import io
import json
import logging
import re
import unicodedata
from datetime import date
from urllib.parse import urljoin

import numpy as np
import pandas as pd
import requests
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from src import registry
from src.database import _reflect_table, db_manager
from src.street_names import STRETCH_NUMBERS, IGNORED_WORDS, street_key, words  # noqa: F401
from src.unit_types import UNIT_TYPE_FAMILIES

logger = logging.getLogger(__name__)

CITY = "São Paulo"
PAGE = "https://prefeitura.sp.gov.br/web/fazenda/w/acesso_a_informacao/31501"
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; Buskasa/1.0; +https://github.com/pedrorfig/buskasa)"}
# Sales from the start of this many calendar years ago, this one included
YEARS = 3
RECENT_SALES = 5
# Fewer home sales than this means the files changed format: nothing is saved,
# rather than wipe the summaries (about 50,000 a year are expected)
MIN_SALES = 20_000
# Declared prices below this share of the city's reference value are left out
MIN_SHARE_OF_REFERENCE = 0.5
MIN_PRICE_PER_BUILT_AREA = 300
MAX_PRICE_PER_BUILT_AREA = 60_000

# Columns used, found by a piece of their header (the files' headers vary a
# little between years and sheets)
COLUMNS = {
    "street": "nome do logradouro",
    "number": "número",
    "zip_code": "cep",
    "nature": "natureza de transa",
    "price": "valor de transação",
    "date": "data de transa",
    "reference": "valor venal de referência (proporcional)",
    "share": "proporção transmitida",
    "built_area": "área construída",
    "use": "descrição do uso",
    # One sheet of 2026 spells it "Descrição do pardão"
    "standard": "descrição do pa",
    # The IPTU standard's code: type in the tens, grade in the units (22 is
    # vertical residential, grade B)
    "standard_code": "padr",
    "year_built": "acc",
}

# Details a sheet can go without
OPTIONAL_COLUMNS = {"standard", "standard_code", "year_built"}


# ---- Files ----------------------------------------------------------------------

def file_links(html, page=PAGE, first_year=None):
    """
    The spreadsheets (.xlsx) linked from the page, for the years from
    `first_year`. File names give a year ("...-2024.xlsx") or the date they
    were made ("(28012026)" holds 2025's sales), so a file is taken when any
    year in its name is `first_year` or later; its sheets' own months decide.
    """
    links = []
    for href in re.findall(r'href="([^"]+)"', html):
        name = href.rsplit("/", 1)[-1]
        if not re.search(r"itbi", href, re.I) or not name.lower().endswith(".xlsx"):
            continue
        years = [int(y) for y in re.findall(r"(20\d\d)", name)]
        if first_year is None or any(y >= first_year for y in years):
            link = urljoin(page, href)
            if link not in links:
                links.append(link)
    return links


def file_version(session, url):
    """
    Size, Last-Modified and ETag of a file, to tell whether it changed.
    Unknown (always reloaded) when the server will not say.
    """
    try:
        response = session.head(url, timeout=60, allow_redirects=True)
        response.raise_for_status()
    except requests.RequestException as error:
        logger.warning(f"Could not check {url.rsplit('/', 1)[-1]}: {error!r}")
        return {"size": None, "last_modified": None, "etag": None}
    size = response.headers.get("Content-Length")
    return {
        "size": int(size) if size and size.isdigit() else None,
        "last_modified": response.headers.get("Last-Modified"),
        "etag": response.headers.get("ETag"),
    }


def sheet_month(name):
    """(year, month) of a sheet named like "JAN-2025", or None"""
    months = ["JAN", "FEV", "MAR", "ABR", "MAI", "JUN", "JUL", "AGO", "SET", "OUT", "NOV", "DEZ"]
    match = re.match(r"\s*([A-Z]{3})\W*(20\d\d)", unicodedata.normalize("NFKD", name.upper()))
    if not match or match.group(1) not in months:
        return None
    return int(match.group(2)), months.index(match.group(1)) + 1


def find_columns(headers):
    """Our column name for each header used, or a ValueError naming what is missing"""
    found = {}
    lowered = {h: str(h).strip().lower() for h in headers}
    for column, piece in COLUMNS.items():
        matches = [h for h, low in lowered.items() if piece in low]
        if column == "built_area":
            matches = [h for h in matches if "terreno" not in lowered[h]]
        elif column == "standard_code":
            matches = [h for h in matches if lowered[h].startswith("padr")]
        elif column == "year_built":
            matches = [h for h in matches if lowered[h].startswith("acc")]
        if matches:
            found[matches[0]] = column
        elif column not in OPTIONAL_COLUMNS:
            raise ValueError(f"No column for {column!r} ('{piece}') in {list(headers)}")
    return found


def read_sales(content, first_year):
    """Every row of a year's spreadsheet from `first_year` on, with our column names"""
    try:
        sheets = pd.read_excel(io.BytesIO(content), sheet_name=None, engine="calamine")
    except ImportError:
        sheets = pd.read_excel(io.BytesIO(content), sheet_name=None)
    sheets = {name: sheet for name, sheet in sheets.items()
              if (month := sheet_month(name)) is not None and month[0] >= first_year}
    # Headers of a sheet that has them, for one that starts straight with
    # data (JAN-2024 does): its columns are in the same order
    headers = None
    for sheet in sheets.values():
        try:
            find_columns(sheet.columns)
        except ValueError:
            continue
        headers = list(sheet.columns)
        break
    frames = []
    for name, sheet in sheets.items():
        try:
            columns = find_columns(sheet.columns)
        except ValueError:
            if headers is None or len(sheet.columns) > len(headers):
                raise
            # Its first row was read as headers, and mangled: it is lost
            logger.warning(f"Sheet {name} has no headers: reading it with another sheet's")
            sheet = sheet.set_axis(headers[:len(sheet.columns)], axis=1)
            columns = find_columns(sheet.columns)
        frame = sheet[list(columns)].rename(columns=columns)
        for column in OPTIONAL_COLUMNS - set(frame.columns):
            frame[column] = None
        frames.append(frame)
    if not frames:
        return pd.DataFrame(columns=list(COLUMNS))
    return pd.concat(frames, ignore_index=True)


# ---- Cleaning -------------------------------------------------------------------

def to_number(value):
    """A number from a cell: 1234.5, "1.234,50", "R$ 1.234", or NaN"""
    if isinstance(value, (int, float, np.number)) and not isinstance(value, bool):
        return float(value)
    text_value = re.sub(r"[^\d,.-]", "", str(value or ""))
    if not text_value:
        return np.nan
    if "," in text_value:
        text_value = text_value.replace(".", "").replace(",", ".")
    elif text_value.count(".") > 1 or re.search(r"\.\d{3}$", text_value):
        # "1.234.567" or "850.000": dots between thousands, as written in Brazil
        text_value = text_value.replace(".", "")
    try:
        return float(text_value)
    except ValueError:
        return np.nan


def to_date(value):
    if isinstance(value, (pd.Timestamp, date)):
        return pd.Timestamp(value)
    return pd.to_datetime(str(value).strip(), dayfirst=True, errors="coerce")


def standard(description, code):
    """
    "Residencial vertical, padrão B" from the IPTU standard's description
    and code; the city grades buildings from A, the simplest, up
    """
    description = " ".join(str(description).split()).capitalize() if pd.notna(description) else ""
    code = to_number(code)
    grade = int(code) % 10 if pd.notna(code) else 0
    if description and 1 <= grade <= 6:
        return f"{description}, padrão {'ABCDEF'[grade - 1]}"
    return description or None


def unit_type(use):
    """APARTMENT, HOME, or None for anything that is not a home"""
    use = " ".join(words(use))
    if use.startswith("APARTAMENTO"):
        return "APARTMENT"
    if use.startswith("RESIDENCIA") and "COLETIVA" not in use:
        return "HOME"
    return None


def home_sales(rows, first_date):
    """
    The rows that are sales of a whole home at a believable price, from
    `first_date` on, cleaned. Other transfers (inheritance, auctions,
    payment in kind...), parts of a property, land, garages and shops go.
    """
    if rows.empty:
        return pd.DataFrame(columns=["street_key", "street_number", "street_name", "zip_code",
                                     "unit_type", "date", "price", "built_area",
                                     "year_built", "standard"])
    sales = pd.DataFrame({
        "street_name": rows["street"].astype(str).str.strip(),
        "street_number": pd.to_numeric(rows["number"], errors="coerce"),
        "zip_code": pd.to_numeric(rows["zip_code"].map(to_number), errors="coerce"),
        "unit_type": rows["use"].map(unit_type),
        "is_sale": rows["nature"].astype(str).str.match(r"\s*1\s*[.)-]"),
        "date": rows["date"].map(to_date),
        "price": rows["price"].map(to_number),
        "reference": rows["reference"].map(to_number),
        "share": rows["share"].map(to_number),
        "built_area": rows["built_area"].map(to_number),
        "year_built": pd.to_numeric(rows["year_built"].map(to_number), errors="coerce"),
        "standard": [standard(d, c) for d, c in zip(rows["standard"], rows["standard_code"])],
    })
    price_per_area = sales.price / sales.built_area
    keep = (
        sales.is_sale
        & sales.unit_type.notna()
        & (sales.share >= 99.99)
        & (sales.street_number > 0)
        & (sales.built_area > 0)
        & (sales.price > 0)
        & (sales.price >= MIN_SHARE_OF_REFERENCE * sales.reference.fillna(0))
        & price_per_area.between(MIN_PRICE_PER_BUILT_AREA, MAX_PRICE_PER_BUILT_AREA)
        & (sales.date >= pd.Timestamp(first_date))
    )
    sales = sales[keep].copy()
    sales["street_key"] = sales.street_name.map(street_key)
    sales["street_number"] = sales.street_number.astype(int)
    sales["zip_code"] = sales.zip_code.map(
        lambda z: f"{int(z):08d}" if pd.notna(z) and z > 0 else None)
    this_year = date.today().year
    sales["year_built"] = sales.year_built.where(sales.year_built.between(1850, this_year))
    return sales.drop(columns=["is_sale", "reference", "share"]).reset_index(drop=True)


# ---- Summaries ------------------------------------------------------------------

def most_common(sales, keys, column):
    """Each group's most frequent value of `column` (the smallest on a tie), or None"""
    counts = (sales.dropna(subset=[column]).groupby(keys + [column]).size()
              .rename("n").reset_index()
              .sort_values(keys + ["n", column], ascending=[True] * len(keys) + [False, True]))
    return counts.drop_duplicates(keys).set_index(keys)[column]


def summaries(sales, keys):
    """Statistics of the sales of each group of `keys`, one row per group"""
    sales = sales.assign(price_per_area=sales.price / sales.built_area)
    grouped = sales.groupby(keys)
    stats = pd.DataFrame({
        "n_sales": grouped.size(),
        "median_price": grouped.price.median().round().astype("int64"),
        "median_built_area": grouped.built_area.median().round(1),
        "median_price_per_built_area": grouped.price_per_area.median().round().astype("int64"),
        "p25_price_per_built_area": grouped.price_per_area.quantile(0.25).round().astype("int64"),
        "p75_price_per_built_area": grouped.price_per_area.quantile(0.75).round().astype("int64"),
        "first_sale_date": grouped.date.min().dt.date,
        "last_sale_date": grouped.date.max().dt.date,
    })
    stats["street_name"] = most_common(sales, keys, "street_name")
    return stats


def records(frame):
    """Plain Python rows, with None for missing values"""
    frame = frame.astype(object).where(frame.notna(), None)
    return [{k: (v.item() if isinstance(v, np.generic) else v) for k, v in row.items()}
            for row in frame.to_dict("records")]


def buildings(sales):
    """One row per building (street and number) with its sales' statistics"""
    keys = ["street_key", "street_number"]
    stats = summaries(sales, keys)
    for column in ("zip_code", "unit_type", "year_built", "standard"):
        stats[column] = most_common(sales, keys, column)
    stats["year_built"] = stats.year_built.astype("Int64")
    latest = (sales.sort_values(keys + ["date", "price"], ascending=[True, True, False, False])
              .groupby(keys).head(RECENT_SALES))
    stats["recent_sales"] = pd.Series({
        key: [{"date": d.date().isoformat(), "price": int(round(p)), "built_area": round(float(a), 1)}
              for d, p, a in zip(group.date, group.price, group.built_area)]
        for key, group in latest.groupby(keys)
    })
    rows = records(stats.reset_index())
    for row in rows:
        row["city"] = CITY
    return rows


def stretches(sales):
    """
    One row per stretch of STRETCH_NUMBERS street numbers and unit family:
    houses and flats on the same stretch sell for very different prices per m²
    """
    sales = sales.assign(stretch=sales.street_number // STRETCH_NUMBERS)
    keys = ["street_key", "stretch", "unit_type"]
    stats = summaries(sales, keys)
    stats["n_buildings"] = sales.groupby(keys).street_number.nunique()
    rows = records(stats.reset_index())
    for row in rows:
        row["city"] = CITY
    return rows


# ---- Area factors ---------------------------------------------------------------

# Buildings needed to measure a neighbourhood's factor; fewer use the city's
MIN_FACTOR_BUILDINGS = 15
# Ratios outside this range are mismatched buildings, not a unit's common areas
FACTOR_RANGE = (0.8, 3.0)


def area_factors(listings, building_rows):
    """
    The built-area factor per neighbourhood and unit family, and the city's.

    Args:
        listings (pd.DataFrame): Active listings with a real street number:
            neighborhood, unit_type, street_address, street_number, total_area_m2
        building_rows (pd.DataFrame): street_key, street_number, unit_type,
            median_built_area
    """
    family = {t: f for f, types in UNIT_TYPE_FAMILIES.items() for t in types}
    listings = listings.assign(
        family=listings.unit_type.map(family),
        street_key=listings.street_address.map(street_key),
        street_number=pd.to_numeric(listings.street_number, errors="coerce"),
    ).dropna(subset=["family", "street_number"])
    per_building = (listings.groupby(["street_key", "street_number", "family"])
                    .agg(neighborhood=("neighborhood", "first"), area=("total_area_m2", "median"))
                    .reset_index())
    matched = per_building.merge(
        building_rows, left_on=["street_key", "street_number", "family"],
        right_on=["street_key", "street_number", "unit_type"])
    matched["ratio"] = matched.median_built_area / matched.area
    matched = matched[matched.ratio.between(*FACTOR_RANGE)]
    rows = []
    for unit, group in matched.groupby("family"):
        if len(group) >= MIN_FACTOR_BUILDINGS:
            rows.append({"neighborhood": "", "unit_type": unit,
                         "factor": round(float(group.ratio.median()), 3), "n_buildings": len(group)})
        for neighborhood, local in group.groupby("neighborhood"):
            if len(local) >= MIN_FACTOR_BUILDINGS:
                rows.append({"neighborhood": neighborhood, "unit_type": unit,
                             "factor": round(float(local.ratio.median()), 3),
                             "n_buildings": len(local)})
    return rows


def refresh_area_factors():
    """Measure the factors on the current listings and buildings, and replace them"""
    with db_manager.get_connection() as conn:
        listings = pd.read_sql(text("""
            SELECT neighborhood, unit_type, street_address, street_number, total_area_m2
            FROM fact_listings
            WHERE is_active AND city = :city AND street_number_is_estimated = false
            AND total_area_m2 > 0
        """), conn, params={"city": CITY})
        building_rows = pd.read_sql(text("""
            SELECT street_key, street_number, unit_type, median_built_area
            FROM ref_itbi_buildings WHERE city = :city
        """), conn, params={"city": CITY})
    rows = area_factors(listings, building_rows)
    with db_manager.get_transaction() as conn:
        conn.execute(text("DELETE FROM ref_itbi_area_factors WHERE city = :city"), {"city": CITY})
        if rows:
            conn.execute(text("""
                INSERT INTO ref_itbi_area_factors (city, neighborhood, unit_type, factor, n_buildings)
                VALUES (:city, :neighborhood, :unit_type, :factor, :n_buildings)
            """), [{"city": CITY, **row} for row in rows])
    city = {r["unit_type"]: r["factor"] for r in rows if r["neighborhood"] == ""}
    logger.info(f"Area factors: {len(rows)} rows; city {city}")
    return rows


# ---- Saving ---------------------------------------------------------------------

def row_hash(row):
    payload = json.dumps({k: v for k, v in row.items() if k != "content_hash"},
                         sort_keys=True, default=str)
    return hashlib.md5(payload.encode("utf-8")).hexdigest()


def save(conn, table_name, rows, key):
    """
    Make the city's rows of `table_name` exactly `rows`: insert new ones,
    rewrite only those that changed, delete those gone. The stored hashes are
    read first, so only new and changed rows travel to the database.

    Returns:
        tuple: (rows written, rows deleted)
    """
    table = _reflect_table(table_name)
    other = [k for k in key if k != "city"]
    stored = {
        tuple(r[:-1]): r[-1]
        for r in conn.execute(
            text(f"SELECT {', '.join(other)}, content_hash FROM {table_name} WHERE city = :city"),
            {"city": CITY},
        )
    }
    rows = [{**row, "content_hash": row_hash(row)} for row in rows]
    changed = [row for row in rows if stored.get(tuple(row[k] for k in other)) != row["content_hash"]]
    if changed:
        statement = pg_insert(table)
        update = {c: statement.excluded[c] for c in changed[0] if c not in key}
        update["updated_at"] = text("now()")
        statement = statement.on_conflict_do_update(index_elements=key, set_=update)
        for start in range(0, len(changed), 1000):
            conn.execute(statement.values(changed[start:start + 1000]))
    gone = set(stored) - {tuple(row[k] for k in other) for row in rows}
    if gone:
        types = {"street_key": "text", "street_number": "integer", "stretch": "integer",
                 "unit_type": "text"}
        conn.execute(
            text(f"""
                DELETE FROM {table_name} t
                USING unnest({', '.join(f'CAST(:{k} AS {types[k]}[])' for k in other)})
                    AS gone({', '.join(other)})
                WHERE t.city = :city AND {' AND '.join(f'gone.{k} = t.{k}' for k in other)}
            """),
            {"city": CITY, **{k: [g[i] for g in gone] for i, k in enumerate(other)}},
        )
    return len(changed), len(gone)


def known_versions(conn):
    return {row.url: {"size": row.size, "last_modified": row.last_modified, "etag": row.etag}
            for row in conn.execute(text("SELECT url, size, last_modified, etag FROM ref_itbi_files"))}


def load(force=False, today=None, session=None, dry_run=False):
    """
    Download the latest years' files and refresh the summaries, unless no
    file changed since the last load. A dry run reads and sums up the files
    without touching the database.

    Returns:
        dict: What was done, for the log
    """
    today = today or date.today()
    first_year = today.year - YEARS + 1
    session = session or requests.Session()
    session.headers.update(HEADERS)
    page = session.get(PAGE, timeout=60)
    page.raise_for_status()
    links = file_links(page.text, PAGE, first_year)
    if not links:
        raise RuntimeError("Found no ITBI spreadsheets on the city's page")
    versions = {url: file_version(session, url) for url in links}
    if dry_run:
        known = {}
    else:
        with db_manager.get_connection() as conn:
            known = known_versions(conn)
    changed = [url for url in links if known.get(url) != versions[url]]
    if not changed and not force:
        logger.info(f"No ITBI file changed since the last load ({len(links)} files)")
        # The listings change every week: measure the factors again anyway
        return {"files": len(links), "changed": 0, "area_factors": len(refresh_area_factors()),
                "listing_gaps": registry.refresh_listing_gaps(db_manager)}

    per_file, all_sales = {}, []
    for url in links:
        response = session.get(url, timeout=600)
        response.raise_for_status()
        sales = home_sales(read_sales(response.content, first_year), date(first_year, 1, 1))
        per_file[url] = len(sales)
        logger.info(f"{url.rsplit('/', 1)[-1]}: {len(response.content) / 1e6:.1f} MB, "
                    f"{len(sales)} home sales")
        all_sales.append(sales)
    sales = pd.concat(all_sales, ignore_index=True)
    # A month can be republished in the next year's file
    sales = sales.drop_duplicates()
    if len(sales) < MIN_SALES:
        raise RuntimeError(f"Only {len(sales)} home sales read from {len(links)} files: "
                           "has the format changed? Nothing was saved")
    building_rows, stretch_rows = buildings(sales), stretches(sales)
    if dry_run:
        n_sales = pd.Series([b["n_sales"] for b in building_rows])
        done = {
            "files": len(links), "sales": len(sales),
            "apartments": int((sales.unit_type == "APARTMENT").sum()),
            "buildings": len(building_rows), "buildings_with_3_sales": int((n_sales >= 3).sum()),
            "stretches": len(stretch_rows),
            "median_price_per_built_area": int((sales.price / sales.built_area).median()),
            "with_year_built": int(sales.year_built.notna().sum()),
            "first_sale": str(sales.date.min().date()), "last_sale": str(sales.date.max().date()),
        }
        logger.info(f"ITBI dry run: {done}")
        return done
    with db_manager.get_transaction() as conn:
        b_written, b_deleted = save(conn, "ref_itbi_buildings", building_rows,
                                    ["city", "street_key", "street_number"])
        s_written, s_deleted = save(conn, "ref_itbi_stretches", stretch_rows,
                                    ["city", "street_key", "stretch", "unit_type"])
        conn.execute(text("DELETE FROM ref_itbi_files WHERE NOT (url = ANY(:urls))"),
                     {"urls": links})
        for url in links:
            conn.execute(text("""
                INSERT INTO ref_itbi_files (url, size, last_modified, etag, n_sales, loaded_at)
                VALUES (:url, :size, :last_modified, :etag, :n_sales, now())
                ON CONFLICT (url) DO UPDATE SET size = EXCLUDED.size,
                    last_modified = EXCLUDED.last_modified, etag = EXCLUDED.etag,
                    n_sales = EXCLUDED.n_sales, loaded_at = now()
            """), {"url": url, **versions[url], "n_sales": per_file[url]})
    n_factors = len(refresh_area_factors())
    done = {
        "files": len(links), "changed": len(changed), "sales": len(sales),
        "area_factors": n_factors, "listing_gaps": registry.refresh_listing_gaps(db_manager),
        "buildings": len(building_rows), "buildings_written": b_written,
        "buildings_deleted": b_deleted, "stretches": len(stretch_rows),
        "stretches_written": s_written, "stretches_deleted": s_deleted,
    }
    logger.info(f"ITBI loaded: {done}")
    return done
