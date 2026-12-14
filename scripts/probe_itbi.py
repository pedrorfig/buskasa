"""
Temporary probe: São Paulo's ITBI open data (yearly spreadsheets of paid
transfer-tax returns). Prints file names, structure, counts and match rates
against our active SP listings. No listing values are printed.
"""
import io
import re
import sys
import unicodedata
from urllib.parse import urljoin

import pandas as pd
import requests

sys.path.insert(0, ".")
UA = {"User-Agent": "Mozilla/5.0 (compatible; BuskasaProbe/0.1; open-data survey)"}
PAGES = [
    "https://prefeitura.sp.gov.br/web/fazenda/w/acesso_a_informacao/31501",
    "https://www.prefeitura.sp.gov.br/cidade/secretarias/fazenda/acesso_a_informacao/index.php?p=31501",
]
PREFIXES = {"R", "RUA", "AV", "AVENIDA", "AL", "ALAMEDA", "PC", "PCA", "PRACA", "TV", "TRAVESSA",
            "EST", "ESTRADA", "LGO", "LARGO", "VD", "VIADUTO", "PQ", "PARQUE", "VL", "VILA",
            "DR", "DOUTOR", "PROF", "PROFESSOR", "GEN", "GENERAL", "CEL", "CORONEL", "DES",
            "DESEMBARGADOR", "ENG", "ENGENHEIRO", "MAL", "MARECHAL", "PRES", "PRESIDENTE",
            "SEN", "SENADOR", "DEP", "DEPUTADO", "VER", "VEREADOR", "BRIG", "BRIGADEIRO",
            "CAP", "CAPITAO", "MIN", "MINISTRO", "D", "DOM", "DONA", "STA", "SANTA", "STO",
            "SANTO", "S", "SAO", "DE", "DA", "DO", "DAS", "DOS", "E"}


def norm(text):
    text = unicodedata.normalize("NFKD", str(text or "").upper())
    text = "".join(c for c in text if not unicodedata.combining(c))
    return re.sub(r"[^A-Z0-9 ]", " ", text).split()


def street_key(name):
    return " ".join(w for w in norm(name) if w not in PREFIXES)


links = set()
for page in PAGES:
    try:
        html = requests.get(page, headers=UA, timeout=60).text
    except Exception as error:
        print(f"page {page}: {type(error).__name__}")
        continue
    hrefs = re.findall(r'href="([^"]+)"', html)
    hits = [urljoin(page, h) for h in hrefs
            if re.search(r"itbi", h, re.I) and re.search(r"\.(xlsx|ods|csv|zip)", h, re.I)]
    print(f"page {page}: {len(html)} bytes, {len(hits)} ITBI file links")
    links.update(hits)
for link in sorted(links):
    print("  link:", link[:160])

xlsx = sorted(link for link in links if link.lower().split("?")[0].endswith(".xlsx"))
wanted = [link for link in xlsx if re.search(r"202[56]", link)] or xlsx[-2:]
frames = []
for link in wanted[-2:]:
    response = requests.get(link, headers=UA, timeout=600)
    print(f"\nfile {link.rsplit('/', 1)[-1][:80]}: HTTP {response.status_code}, "
          f"{len(response.content) / 1e6:.1f} MB")
    if not response.ok:
        continue
    sheets = pd.read_excel(io.BytesIO(response.content), sheet_name=None)
    for name, sheet in sheets.items():
        print(f"  sheet {name!r}: {len(sheet)} rows, {len(sheet.columns)} columns")
    data = [sheet for sheet in sheets.values() if len(sheet.columns) > 15]
    if not data:
        continue
    df = pd.concat(data, ignore_index=True)
    print("  columns:")
    for c in df.columns:
        print(f"    {c!r}: {df[c].dtype}, {df[c].notna().mean():.0%} filled")
    frames.append(df)

if not frames:
    sys.exit("no data read")
df = pd.concat(frames, ignore_index=True)


def col(*names):
    for c in df.columns:
        if all(n.lower() in str(c).lower() for n in names):
            return c
    return None


nat, uso, valor = col("natureza"), col("descri", "uso"), col("valor de transa")
area, cep, logr, num = col("rea constru"), col("cep"), col("nome do logradouro"), col("mero")
compl, venal, padrao, acc = col("complemento"), col("venal de refer"), col("padr"), col("acc")
print("\npicked:", dict(nat=nat, uso=uso, valor=valor, area=area, cep=cep, logr=logr, num=num,
                         compl=compl, venal=venal, padrao=padrao, acc=acc))
print(f"\nrows: {len(df)}")
for c in (nat, uso, padrao):
    if c:
        print(f"top {c}:")
        for k, v in df[c].value_counts().head(12).items():
            print(f"   {v:7d}  {str(k)[:70]}")
if logr:
    print("logradouro samples:", [str(x)[:40] for x in df[logr].dropna().sample(8, random_state=1)])
if compl:
    print("complemento samples:", [str(x)[:30] for x in df[compl].dropna().sample(8, random_state=1)])

res = df[df[uso].astype(str).str.contains("apartamento|residen", case=False, na=False)] if uso else df
sales = res[res[nat].astype(str).str.contains("compra", case=False, na=False)] if nat else res
print(f"\nresidential rows: {len(res)}, of which purchase/sale: {len(sales)}")
ok = sales[(pd.to_numeric(sales[valor], errors="coerce") > 0)
           & (pd.to_numeric(sales[area], errors="coerce") > 0)]
ppm = pd.to_numeric(ok[valor], errors="coerce") / pd.to_numeric(ok[area], errors="coerce")
print(f"with value and built area: {len(ok)}; price per built m² p10/p50/p90: "
      f"{ppm.quantile(.1):.0f} / {ppm.median():.0f} / {ppm.quantile(.9):.0f}")
if venal:
    ratio = pd.to_numeric(ok[valor], errors="coerce") / pd.to_numeric(ok[venal], errors="coerce")
    print(f"declared value / reference value p10/p50/p90: {ratio.quantile(.1):.2f} / "
          f"{ratio.median():.2f} / {ratio.quantile(.9):.2f}")

# Match rates against our active SP listings (counts only)
from sqlalchemy import text  # noqa: E402
from src.database import db_manager  # noqa: E402

with db_manager.get_connection() as conn:
    listings = pd.read_sql(text(
        "SELECT source, business_type, street_address, street_number, street_number_is_estimated,"
        " zip_code FROM fact_listings WHERE is_active AND city = 'São Paulo'"), conn)
print(f"\nactive SP listings: {len(listings)}")
ok = ok.assign(
    cep8=ok[cep].astype(str).str.replace(r"\D", "", regex=True).str.zfill(8),
    n=pd.to_numeric(ok[num], errors="coerce"),
    skey=ok[logr].map(street_key),
)
by_cep_num = ok.groupby(["cep8", "n"]).size().to_dict()
by_street_num = ok.groupby(["skey", "n"]).size().to_dict()
by_street = ok.groupby("skey").size().to_dict()
listings = listings.assign(
    cep8=listings.zip_code.astype(str).str.replace(r"\D", "", regex=True).str.zfill(8),
    n=pd.to_numeric(listings.street_number, errors="coerce"),
    skey=listings.street_address.map(street_key),
)
for (source, business), group in listings.groupby(["source", "business_type"]):
    real = group[(group.street_number_is_estimated == False) & group.n.notna()]  # noqa: E712
    cep_hits = sum(by_cep_num.get(k, 0) >= 1 for k in zip(real.cep8, real.n))
    street_hits = sum(by_street_num.get(k, 0) >= 1 for k in zip(real.skey, real.n))
    street3 = sum(by_street_num.get(k, 0) >= 3 for k in zip(real.skey, real.n))
    either = sum(by_cep_num.get(a, 0) >= 1 or by_street_num.get(b, 0) >= 1
                 for a, b in zip(zip(real.cep8, real.n), zip(real.skey, real.n)))
    street10 = sum(by_street.get(k, 0) >= 10 for k in group.skey)
    print(f"{source} {business}: {len(group)} listings, {len(real)} with a real number; "
          f"building by CEP+number {cep_hits}, by street+number {street_hits}, either {either} "
          f"({street3} with 3+ sales); street with 10+ sales {street10}")
