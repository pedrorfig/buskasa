"""Choosing which searches and neighbourhoods a run covers."""
import pytest

import etl

SEARCHES = [
    {"id": "sp-apartment-sale", "city": "São Paulo", "neighborhoods": ["Bela Vista", "Pinheiros"]},
    {"id": "rj-apartment-sale", "city": "Rio de Janeiro", "neighborhoods": ["Botafogo"]},
]


def test_names_match_without_case_or_accents():
    assert etl.same_name("Jardim Botânico", " jardim botanico ")
    assert not etl.same_name("Bela Vista", "Vila Mariana")


def test_only_searches_covering_the_neighbourhood_run():
    kept = etl.searches_with_neighborhoods(SEARCHES, ["bela vista"])
    assert [s["id"] for s in kept] == ["sp-apartment-sale"]


def test_unknown_neighbourhood_is_refused():
    with pytest.raises(ValueError, match="Bela Vsta"):
        etl.searches_with_neighborhoods(SEARCHES, ["Bela Vsta"])


def test_run_search_scrapes_only_the_chosen_neighbourhood(monkeypatch):
    scraped = []
    monkeypatch.setattr(etl, "scrape_neighborhood", lambda search, n, *a: scraped.append(n) or 1)
    search = dict(SEARCHES[0], business_type="SALE")
    defaults = {"min_area": 30, "min_price": 1, "max_price": 2}
    assert etl.run_search(search, defaults, 1, ["Bela Vista"]) == 1
    assert scraped == ["Bela Vista"]
