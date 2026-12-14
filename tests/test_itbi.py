"""
São Paulo's ITBI open data: finding the files, reading their sheets, keeping
home sales only, summing them up per building and stretch of street, and
saving the summaries without rewriting what did not change.

The database tests rebuild the tables, so like test_database.py they only
run against a throwaway Postgres (BUSKASA_TEST_DB=1 and DB_*).
"""
import io
import os
from datetime import date, datetime
from pathlib import Path
from unittest import mock

import pandas as pd
import pytest
from sqlalchemy import text

from src import database, itbi

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))
needs_db = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)
HEADERS = [
    "N° do Cadastro (SQL)", "Nome do Logradouro", "Número", "Complemento", "Bairro", "Referência",
    "CEP", "Natureza de Transação", "Valor de Transação (declarado pelo contribuinte)",
    "Data de Transação", "Valor Venal de Referência", "Proporção Transmitida (%)",
    "Valor Venal de Referência (proporcional)", "Base de Cálculo adotada",
    "Tipo de Financiamento", "Valor Financiado", "Cartório de Registro", "Matrícula do Imóvel",
    "Situação do SQL", "Área do Terreno (m2)", "Testada (m)", "Fração Ideal",
    "Área Construída (m2)", "Uso (IPTU)", "Descrição do uso (IPTU)", "Padrão (IPTU)",
    "Descrição do padrão (IPTU)", "ACC (IPTU)",
]


def row(street="AV VER JOSE DINIZ", number=3834, price=800000, area=120, day="2025-03-10",
        nature="1.Compra e venda", use="APARTAMENTO EM CONDOMÍNIO (EXIGE FRAÇÃO IDEAL)",
        share=100.0, reference=700000, year_built="1978", cep=4604007.0):
    """One row as the city's spreadsheets have it"""
    values = {
        "N° do Cadastro (SQL)": 1, "Nome do Logradouro": street, "Número": number,
        "Complemento": "AP 12", "Bairro": None, "Referência": None, "CEP": cep,
        "Natureza de Transação": nature,
        "Valor de Transação (declarado pelo contribuinte)": price,
        "Data de Transação": datetime.fromisoformat(day),
        "Valor Venal de Referência": reference, "Proporção Transmitida (%)": share,
        "Valor Venal de Referência (proporcional)": reference * share / 100,
        "Base de Cálculo adotada": price, "Tipo de Financiamento": None, "Valor Financiado": 0,
        "Cartório de Registro": "11", "Matrícula do Imóvel": "1", "Situação do SQL": "Ativo",
        "Área do Terreno (m2)": "1000", "Testada (m)": 10.0, "Fração Ideal": 0.01,
        "Área Construída (m2)": area, "Uso (IPTU)": 64, "Descrição do uso (IPTU)": use,
        "Padrão (IPTU)": "22", "Descrição do padrão (IPTU)": "Residencial vertical - padrão B",
        "ACC (IPTU)": year_built,
    }
    return [values[h] for h in HEADERS]


def spreadsheet(sheets):
    """An .xlsx like the city's: one sheet per month, plus explanations"""
    buffer = io.BytesIO()
    with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
        for name, rows in sheets.items():
            pd.DataFrame(rows, columns=HEADERS).to_excel(writer, sheet_name=name, index=False)
        pd.DataFrame({"a": [1]}).to_excel(writer, sheet_name="LEGENDA", index=False)
    return buffer.getvalue()


# ---- Names and files ----------------------------------------------------------

@pytest.mark.parametrize("city, ad", [
    ("AV VER JOSE DINIZ", "Avenida Vereador José Diniz"),
    ("R DR ANTONIO BENTO", "Rua Doutor Antônio Bento"),
    ("AL CAMPINAS", "Alameda Campinas"),
    ("AV BRIG LUIS ANTONIO", "Avenida Brigadeiro Luís Antônio"),
    ("R STA CRUZ", "Rua Santa Cruz"),
    ("AV CDSSA ELISABETH DE ROBIANO", "Avenida Condessa Elisabeth de Robiano"),
])
def test_the_citys_abbreviations_match_the_ads_names(city, ad):
    assert itbi.street_key(city) == itbi.street_key(ad)


def test_different_streets_keep_different_keys():
    assert itbi.street_key("R AUGUSTA") != itbi.street_key("R HADDOCK LOBO")
    # A name of only ignored words is kept whole rather than emptied
    assert itbi.street_key("PC DA SE") == "SE"
    assert itbi.street_key("R DONA") == "R DONA"


def test_finds_the_recent_years_spreadsheets():
    base = "/cidade/secretarias/upload/fazenda/arquivos/itbi/"
    html = "".join(f'<a href="{base}{name}">x</a>' for name in [
        "GUIAS DE ITBI PAGAS %2828012026%29 XLS.xlsx",       # 2025's sales, made in 2026
        "GUIAS DE ITBI PAGAS %2828012026%29 ODS.ods",
        "GUIAS%20DE%20ITBI%20PAGAS%20%2826112026%29.xlsx",   # 2026
        "GUIAS-DE-ITBI-PAGAS-2024.xlsx",
        "GUIAS-DE-ITBI-PAGAS-2023.xlsx",
        "guias_de_itbi_pagas_2018.xlsx",
    ]) + '<a href="/outro/arquivo-2025.xlsx">x</a>'
    links = itbi.file_links(html, "https://prefeitura.sp.gov.br/web/fazenda/x", 2024)
    assert [link.rsplit("/", 1)[-1] for link in links] == [
        "GUIAS DE ITBI PAGAS %2828012026%29 XLS.xlsx",
        "GUIAS%20DE%20ITBI%20PAGAS%20%2826112026%29.xlsx",
        "GUIAS-DE-ITBI-PAGAS-2024.xlsx",
    ]
    assert links[0].startswith("https://prefeitura.sp.gov.br/cidade/")


def test_tolerates_misspelt_or_missing_details():
    headers = [h.replace("padrão", "pardão") for h in HEADERS if h != "ACC (IPTU)"]
    columns = itbi.find_columns(headers)
    assert columns["Descrição do pardão (IPTU)"] == "standard"
    assert "year_built" not in columns.values()
    with pytest.raises(ValueError, match="price"):
        itbi.find_columns([h for h in HEADERS if "Valor de Transação" not in h])


def test_reads_a_sheet_without_headers_with_another_sheets():
    buffer = io.BytesIO()
    with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
        # January starts straight with data, as in the 2024 file
        pd.DataFrame([row(number=1), row(number=2), row(number=3)]).to_excel(
            writer, sheet_name="JAN-2024", index=False, header=False)
        pd.DataFrame([row(number=4)], columns=HEADERS).to_excel(
            writer, sheet_name="FEV-2024", index=False)
    rows = itbi.read_sales(buffer.getvalue(), 2024)
    # The first row went to the headers: the two after it are read
    assert sorted(rows.number) == [2, 3, 4]


def test_reads_month_sheets_from_the_first_year():
    content = spreadsheet({"DEZ-2023": [row()], "JAN-2025": [row(), row(number=10)],
                           "FEV-2025": [row()]})
    rows = itbi.read_sales(content, 2024)
    assert len(rows) == 3
    assert {"street", "number", "price", "built_area", "use", "year_built"} <= set(rows.columns)


@pytest.mark.parametrize("value, expected", [
    (1234.5, 1234.5), ("1.234.567,89", 1234567.89), ("R$ 850.000", 850000.0),
    ("850000", 850000.0), ("", None), (None, None),
])
def test_reads_numbers_written_either_way(value, expected):
    result = itbi.to_number(value)
    assert (pd.isna(result) if expected is None else result == expected)


def test_sheet_names_give_their_month():
    assert itbi.sheet_month("JAN-2025") == (2025, 1)
    assert itbi.sheet_month("SET-2026") == (2026, 9)
    assert itbi.sheet_month("LEGENDA") is None
    assert itbi.sheet_month("Tabela de USOS") is None


# ---- Cleaning and summaries ---------------------------------------------------

def rows_of(*rows):
    content = spreadsheet({"JAN-2025": list(rows)})
    return itbi.read_sales(content, 2024)


def test_keeps_only_whole_homes_sold_at_a_believable_price():
    sales = itbi.home_sales(rows_of(
        row(),                                                    # kept
        row(use="RESIDÊNCIA", number=10),                         # a house: kept
        row(nature="12.Dação em pagamento por escritura pública"),
        row(nature="4.Arrematação (em leilão ou hasta pública)"),
        row(use="GARAGEM (UNIDADE AUTÔNOMA) EM EDIFÍCIO EM CONDOMÍNIO"),
        row(use="TERRENO", area=0),
        row(use="RESIDÊNCIA COLETIVA, EXCLUSIVE CORTIÇO"),
        row(share=50.0),                                          # half a flat
        row(price=200000),                                        # under half the reference
        row(price=800000, area=5),                                # R$ 160k/m²
        row(day="2023-12-20"),                                    # before the window
    ), date(2024, 1, 1))
    assert sorted(sales.unit_type) == ["APARTMENT", "HOME"]
    first = sales[sales.unit_type == "APARTMENT"].iloc[0]
    assert first.street_key == "JOSE DINIZ" and first.street_number == 3834
    assert first.zip_code == "04604007" and first.year_built == 1978


def test_sums_up_buildings_and_stretches():
    sales = itbi.home_sales(rows_of(
        row(price=800000, area=100, day="2025-01-10"),
        row(price=900000, area=100, day="2025-06-10"),
        row(price=1000000, area=100, day="2025-03-10"),
        row(number=3900, price=600000, area=100),
        row(number=4100, price=700000, area=100),
    ), date(2024, 1, 1))
    built = {b["street_number"]: b for b in itbi.buildings(sales)}
    building = built[3834]
    assert building["n_sales"] == 3 and building["median_price"] == 900000
    assert building["median_price_per_built_area"] == 9000
    assert building["last_sale_date"] == date(2025, 6, 10)
    assert [s["price"] for s in building["recent_sales"]] == [900000, 1000000, 800000]
    assert building["year_built"] == 1978 and building["unit_type"] == "APARTMENT"
    assert building["street_name"] == "AV VER JOSE DINIZ"
    stretch = {s["stretch"]: s for s in itbi.stretches(sales)}
    # 3834 and 3900 share the stretch 3800–3999; 4100 starts the next one
    assert (stretch[19]["n_buildings"], stretch[19]["n_sales"]) == (2, 4)
    assert stretch[20]["n_sales"] == 1


def test_standard_keeps_the_grade():
    assert itbi.standard("RESIDENCIAL VERTICAL", 22) == "Residencial vertical, padrão B"
    assert itbi.standard("RESIDENCIAL HORIZONTAL", "14") == "Residencial horizontal, padrão D"
    assert itbi.standard("RESIDENCIAL VERTICAL", None) == "Residencial vertical"
    assert itbi.standard(None, None) is None


def test_stretches_are_split_by_unit_family():
    sales = itbi.home_sales(rows_of(
        row(number=3834), row(number=3900, use="RESIDÊNCIA"),
    ), date(2024, 1, 1))
    stretch = {(s["stretch"], s["unit_type"]): s for s in itbi.stretches(sales)}
    assert set(stretch) == {(19, "APARTMENT"), (19, "HOME")}


def test_area_factor_is_the_median_ratio_of_matched_buildings(monkeypatch):
    monkeypatch.setattr(itbi, "MIN_FACTOR_BUILDINGS", 2)
    listings = pd.DataFrame({
        "neighborhood": ["Moema", "Moema", "Moema", "Pinheiros"],
        "unit_type": ["APARTMENT", "FLAT", "APARTMENT", "APARTMENT"],
        "street_address": ["Avenida Vereador José Diniz", "Rua Bahia", "Rua Tabapuã", "Rua Lisboa"],
        "street_number": ["10", "20", "30", "40"],
        "total_area_m2": [100, 50, 100, 10],
    })
    buildings = pd.DataFrame({
        "street_key": ["JOSE DINIZ", "BAHIA", "TABAPUA", "LISBOA"],
        "street_number": [10, 20, 30, 40],
        "unit_type": ["APARTMENT"] * 4,
        # ratios 1.5, 1.4, 1.6 and 9 (out of range, dropped)
        "median_built_area": [150, 70, 160, 90],
    })
    rows = {(r["neighborhood"], r["unit_type"]): r for r in itbi.area_factors(listings, buildings)}
    assert rows[("", "APARTMENT")]["factor"] == 1.5
    assert rows[("Moema", "APARTMENT")]["n_buildings"] == 3
    assert ("Pinheiros", "APARTMENT") not in rows


# ---- Against the database -------------------------------------------------------

@pytest.fixture
def db():
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql("DROP TABLE IF EXISTS ref_itbi_buildings, ref_itbi_stretches,"
                             " ref_itbi_files, ref_itbi_area_factors")
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
    database._reflect_table.cache_clear()
    yield database.db_manager


def site(files, versions=None):
    """A fake session answering the city's page and its files"""
    base = "https://prefeitura.sp.gov.br/cidade/secretarias/upload/fazenda/arquivos/itbi/"
    page = "".join(f'<a href="{base}{name}">x</a>' for name in files)
    versions = versions or {}

    def get(url, timeout):
        if url == itbi.PAGE:
            return mock.Mock(text=page, raise_for_status=mock.Mock())
        return mock.Mock(content=files[url.rsplit("/", 1)[-1]], raise_for_status=mock.Mock())

    def head(url, timeout, allow_redirects):
        name = url.rsplit("/", 1)[-1]
        return mock.Mock(headers={"Content-Length": str(len(files[name])),
                                  "ETag": versions.get(name, "v1")},
                         raise_for_status=mock.Mock())

    session = mock.Mock(get=mock.Mock(side_effect=get), head=mock.Mock(side_effect=head),
                        headers={})
    return session


def table(db, name):
    with db.get_connection() as conn:
        return conn.execute(text(f"SELECT * FROM {name}")).mappings().all()


@needs_db
def test_loads_once_and_rewrites_only_what_changed(db, monkeypatch):
    monkeypatch.setattr(itbi, "MIN_SALES", 1)
    sales_2025 = spreadsheet({"JAN-2025": [row(), row(number=10, price=500000)]})
    files = {"GUIAS-DE-ITBI-PAGAS-2025.xlsx": sales_2025}
    done = itbi.load(today=date(2026, 12, 14), session=site(files))
    assert (done["sales"], done["buildings"], done["buildings_written"]) == (2, 2, 2)
    buildings = {b["street_number"]: b for b in table(db, "ref_itbi_buildings")}
    assert buildings[3834]["recent_sales"][0]["price"] == 800000
    assert table(db, "ref_itbi_files")[0]["n_sales"] == 2

    # Nothing changed on the city's side: nothing is downloaded
    session = site(files)
    assert itbi.load(today=date(2026, 12, 14), session=session)["changed"] == 0
    assert session.get.call_count == 1

    # A new month: one building gains a sale, the other is unchanged
    files["GUIAS-DE-ITBI-PAGAS-2025.xlsx"] = spreadsheet({
        "JAN-2025": [row(), row(number=10, price=500000)],
        "FEV-2025": [row(price=820000, day="2025-02-10")],
    })
    done = itbi.load(today=date(2026, 12, 14), session=site(files, {
        "GUIAS-DE-ITBI-PAGAS-2025.xlsx": "v2"}))
    assert (done["buildings_written"], done["buildings_deleted"]) == (1, 0)

    # A building whose sales left the window is deleted
    files["GUIAS-DE-ITBI-PAGAS-2025.xlsx"] = spreadsheet({"JAN-2025": [row()]})
    done = itbi.load(today=date(2026, 12, 14), session=site(files, {
        "GUIAS-DE-ITBI-PAGAS-2025.xlsx": "v3"}), force=True)
    assert done["buildings_deleted"] == 1
    assert [b["street_number"] for b in table(db, "ref_itbi_buildings")] == [3834]


@needs_db
def test_a_file_in_another_format_saves_nothing(db):
    files = {"GUIAS-DE-ITBI-PAGAS-2025.xlsx": spreadsheet({"JAN-2025": [row()]})}
    with pytest.raises(RuntimeError, match="format"):
        itbi.load(today=date(2026, 12, 14), session=site(files))
    assert table(db, "ref_itbi_buildings") == [] and table(db, "ref_itbi_files") == []
