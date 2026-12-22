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


def test_each_search_gets_its_city_address_point(tmp_path):
    config = tmp_path / "searches.yaml"
    config.write_text(
        "address_points:\n  Rio de Janeiro: [-22.9, -43.1]\n"
        "searches:\n"
        "  - {id: rj, city: Rio de Janeiro, unit_type: APARTMENT, business_type: SALE, neighborhoods: [Botafogo]}\n"
        "  - {id: bh, city: Belo Horizonte, unit_type: HOME, business_type: RENTAL, neighborhoods: [Savassi]}\n"
    )
    _, searches = etl.load_searches(config)
    assert searches[0]["address_point"] == [-22.9, -43.1]
    assert searches[1]["address_point"] is None  # falls back to the default


def test_run_summary_is_a_markdown_table():
    from datetime import datetime, timedelta
    start = datetime(2026, 12, 11, 6)
    stats = etl.SearchStats(neighborhoods=2, scraped=100, parse_failed=3, saved=90,
                            written=10, deactivated=4)
    row = {"search_id": "rj", "outcome": "ok", "started_at": start,
           "finished_at": start + timedelta(minutes=12), **etl.asdict(stats)}
    lines = etl.summary_markdown([row]).splitlines()
    assert lines[0].startswith("| search_id | outcome | minutes | neighborhoods")
    assert lines[2] == "| rj | ok | 12.0 | 2 | 0 | 100 | 3 | 90 | 10 | 4 |"
    assert stats.parsed == 97


def test_each_search_is_recorded_as_it_ends(monkeypatch):
    # A run stopped part way, as by the job's time limit, keeps the rows of
    # the searches it finished
    recorded = []
    monkeypatch.setattr(etl, "load_searches", lambda config, only: ({}, SEARCHES))
    monkeypatch.setattr(etl, "load_source_neighborhoods", lambda config, source: {})
    monkeypatch.setattr(etl, "source_neighborhoods", lambda *a: [])
    monkeypatch.setattr(etl, "record_runs", lambda rows: recorded.extend(rows))

    def run_search(search, *args):
        if search["id"] == "rj-apartment-sale":
            raise KeyboardInterrupt  # stopped here
        return 10

    monkeypatch.setattr(etl, "run_search", run_search)
    with pytest.raises(KeyboardInterrupt):
        etl.main([])
    assert [(r["search_id"], r["outcome"]) for r in recorded] == [("sp-apartment-sale", "ok")]


DEFAULTS = {"min_area": 30, "min_price": 200_000, "max_price": 2_000_000}
SP_SALE = {"id": "sp-apartment-sale", "business_type": "SALE"}


def test_a_neighbourhood_a_source_fails_on_does_not_cost_the_others(monkeypatch):
    done = []

    def scrape(source, search, neighborhood, *args):
        if neighborhood == "Bela Vista":
            raise ValueError("Loft's page carries no search data")
        done.append(neighborhood)
        return 5

    monkeypatch.setattr(etl, "scrape_source_neighborhood", scrape)
    stats = etl.SearchStats()
    n = etl.run_source("loft", SP_SALE, DEFAULTS, ["Pinheiros", "Bela Vista", "Perdizes"], stats)
    assert n == 10
    assert done == ["Pinheiros", "Perdizes"]


def test_a_source_search_fails_when_every_neighbourhood_does(monkeypatch):
    def scrape(*args):
        raise ValueError("no search data")

    monkeypatch.setattr(etl, "scrape_source_neighborhood", scrape)
    with pytest.raises(ValueError):
        etl.run_source("loft", SP_SALE, DEFAULTS, ["Pinheiros", "Perdizes"], etl.SearchStats())


def test_a_block_stops_the_source_at_once(monkeypatch):
    done = []

    def scrape(source, search, neighborhood, *args):
        done.append(neighborhood)
        raise etl.LoftBlockedError("Loft answered HTTP 403")

    monkeypatch.setattr(etl, "scrape_source_neighborhood", scrape)
    with pytest.raises(etl.LoftBlockedError):
        etl.run_source("loft", SP_SALE, DEFAULTS, ["Pinheiros", "Perdizes"], etl.SearchStats())
    assert done == ["Pinheiros"]


def test_failures_become_annotations_on_github_only(monkeypatch, capsys):
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    etl.annotate("warning", "x")
    assert capsys.readouterr().out == ""
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    etl.annotate("warning", "Search a failed:\n" + "x" * 400)
    out = capsys.readouterr().out
    assert out.startswith("::warning::Search a failed: x")
    assert len(out.strip()) == len("::warning::") + 300
