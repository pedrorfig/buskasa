"""Temporary: match ITBI sales to listings by CEP + number vs street name + number (counts only)"""
import sys
from datetime import date

import pandas as pd
import requests
from sqlalchemy import text

sys.path.insert(0, ".")
from src import itbi  # noqa: E402
from src.database import db_manager  # noqa: E402

session = requests.Session()
session.headers.update(itbi.HEADERS)
first_year = date.today().year - itbi.YEARS + 1
links = itbi.file_links(session.get(itbi.PAGE, timeout=60).text, itbi.PAGE, first_year)
sales = pd.concat([itbi.home_sales(itbi.read_sales(session.get(u, timeout=600).content, first_year),
                                   date(first_year, 1, 1)) for u in links], ignore_index=True)
print(f"sales {len(sales)}, with CEP {sales.zip_code.notna().sum()}")
by_street = set(zip(sales.street_key, sales.street_number))
by_cep = set(zip(sales.zip_code, sales.street_number))
# How consistent is each key? CEPs per building, buildings per CEP+number
ceps_per_building = sales.groupby(["street_key", "street_number"]).zip_code.nunique()
streets_per_cep_number = sales.groupby(["zip_code", "street_number"]).street_key.nunique()
print(f"buildings by street {len(by_street)}, by CEP {len(by_cep)}")
print(f"buildings (street) with more than one CEP: {(ceps_per_building > 1).sum()}")
print(f"CEP+number shared by more than one street name: {(streets_per_cep_number > 1).sum()}")
ceps_per_street = sales.groupby("street_key").zip_code.nunique()
print(f"streets with 1 CEP {(ceps_per_street == 1).sum()}, 2-5 {ceps_per_street.between(2, 5).sum()}, "
      f"6+ {(ceps_per_street >= 6).sum()}")

with db_manager.get_connection() as conn:
    listings = pd.read_sql(text(
        "SELECT source, business_type, street_address, street_number, street_number_is_estimated,"
        " zip_code FROM fact_listings WHERE is_active AND city = 'São Paulo'"), conn)
listings["zip8"] = listings.zip_code.astype(str).str.replace(r"\D", "", regex=True).where(
    lambda z: z.str.len() == 8)
listings["n"] = pd.to_numeric(listings.street_number, errors="coerce")
listings["skey"] = listings.street_address.map(itbi.street_key)
print("\nlisting CEPs: filled", listings.zip8.notna().sum(), "of", len(listings),
      "| ending in 000:", listings.zip8.str.endswith("000").sum())
for (source, business), g in listings.groupby(["source", "business_type"]):
    for label, part in (("real number", g[g.street_number_is_estimated == False]),  # noqa: E712
                        ("unflagged", g[g.street_number_is_estimated.isna()]),
                        ("estimated", g[g.street_number_is_estimated == True])):  # noqa: E712
        part = part[part.n.notna()]
        s = pd.Series([k in by_street for k in zip(part.skey, part.n)], index=part.index, dtype=bool)
        c = pd.Series([k in by_cep for k in zip(part.zip8, part.n)], index=part.index, dtype=bool)
        print(f"{source} {business} {label}: {len(part)} | street {s.sum()} | CEP {c.sum()} | "
              f"both {(s & c).sum()} | street only {(s & ~c).sum()} | CEP only {(c & ~s).sum()} | "
              f"either {(s | c).sum()}")
    # Street-level: any sale on the same CEP (a CEP is a street or one side of a stretch)
    cep_sales = sales.zip_code.value_counts()
    print(f"  {source} {business}: CEP with 10+ sales {(g.zip8.map(cep_sales).fillna(0) >= 10).sum()} "
          f"of {len(g)}")
