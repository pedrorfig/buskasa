"""
Filters from a sentence: the schema Claude answers to, how its answer becomes
link words, and the cache and limits. Claude is never called: a fake client
stands in, recording each request.
"""
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from src import filters, nl_filters

NEIGHBORHOODS = ["Perdizes", "Pinheiros", "Vila Madalena"]
LOCATION_TYPES = ["Avenida", "Rua"]


def answer(**changes):
    """An empty answer, as the schema requires, with some filters set"""
    empty = {
        "bairros": [], "tipo_via": [], "imovel": None, "quartos_min": None,
        "area_min_m2": None, "area_max_m2": None, "preco_max": None, "preco_m2_max": None,
        "verde": [], "movimento": [], "negociacao": None, "reformado": False,
        "cidade": None, "negocio": None, "nao_atendido": [],
    }
    return {**empty, **changes}


class FakeClient:
    """Stands in for anthropic.Anthropic(): answers with the given JSON"""

    def __init__(self, reply, stop_reason="end_turn"):
        self.reply, self.stop_reason, self.requests = reply, stop_reason, []
        self.beta = SimpleNamespace(messages=SimpleNamespace(create=self.create))

    def create(self, **request):
        self.requests.append(request)
        return SimpleNamespace(
            stop_reason=self.stop_reason,
            content=[SimpleNamespace(type="text", text=json.dumps(self.reply))],
        )


def test_the_schema_offers_only_the_citys_choices_and_requires_every_filter():
    schema = nl_filters.schema(NEIGHBORHOODS, LOCATION_TYPES)
    assert schema["properties"]["bairros"]["items"]["enum"] == NEIGHBORHOODS
    assert set(schema["properties"]["verde"]["items"]["enum"]) == set(filters.GREEN_DENSITY_PARAMS)
    assert set(schema["required"]) == set(schema["properties"])
    assert schema["additionalProperties"] is False
    assert set(answer()) == set(schema["properties"])


def test_an_answer_becomes_the_links_words():
    params, unmet = nl_filters.to_params(answer(
        bairros=["Pinheiros"], quartos_min=2, preco_max=900000.0, verde=["arborizado"],
        imovel="apartamentos", negociacao="medio", reformado=True,
        nao_atendido=["perto do metrô"],
    ), NEIGHBORHOODS, LOCATION_TYPES)
    assert params == {
        "bairro": ["Pinheiros"], "quartos": 2, "preco_max": 900000, "verde": ["arborizado"],
        "imovel": ["apartamentos"], "negociacao": "medio", "reformado": "sim",
    }
    assert unmet == ["perto do metrô"]


def test_values_outside_the_choices_are_dropped():
    params, _ = nl_filters.to_params(answer(
        bairros=["Pinheiros", "Atlantis", 3], verde=["roxo"], imovel="castelo",
        quartos_min=-1, preco_max="muito", area_min_m2=120, area_max_m2=80,
        negociacao="talvez", reformado="sim", cidade="paris",
    ), NEIGHBORHOODS, LOCATION_TYPES)
    # An area range that ends below its start keeps only the start
    assert params == {"bairro": ["Pinheiros"], "area_min": 120}


def test_the_link_words_pick_the_same_listings_as_the_sidebar():
    import pandas as pd
    listings = pd.DataFrame({
        "neighborhood": ["Pinheiros", "Pinheiros", "Perdizes"],
        "bedrooms": [2, 1, 3], "price": [800_000, 500_000, 700_000],
    }, index=["a", "b", "c"])
    params, _ = nl_filters.to_params(answer(bairros=["Pinheiros"], quartos_min=2),
                                     NEIGHBORHOODS, LOCATION_TYPES)
    assert list(listings.index[filters.matches(listings, params)]) == ["a"]


def test_the_request_holds_claude_to_the_schema():
    client = FakeClient(answer(quartos_min=2))
    found = nl_filters.ask_claude("2 quartos", "São Paulo", "SALE", NEIGHBORHOODS,
                                  LOCATION_TYPES, nl_filters.DEFAULT_MODEL, client)
    assert found["quartos_min"] == 2
    request = client.requests[0]
    assert request["model"] == "claude-haiku-5-5"
    assert request["output_config"]["format"]["type"] == "json_schema"
    # Haiku has no refusal fallback to ask for
    assert "fallbacks" not in request and "betas" not in request
    assert "comprar em São Paulo" in request["messages"][0]["content"]


def test_models_that_allow_it_ask_for_a_refusal_fallback():
    client = FakeClient(answer(quartos_min=2))
    nl_filters.ask_claude("2 quartos", "São Paulo", "SALE", NEIGHBORHOODS,
                          LOCATION_TYPES, "claude-opus-5-6", client)
    request = client.requests[0]
    assert request["fallbacks"] == "default"
    assert "server-side-fallback-2026-07-01" in request["betas"]


@pytest.mark.parametrize("stop_reason", ["refusal", "max_tokens", "schema_enforcement_failed"])
def test_an_answer_that_did_not_finish_is_not_used(stop_reason):
    client = FakeClient(answer(quartos_min=2), stop_reason=stop_reason)
    with pytest.raises(nl_filters.InterpretError, match="unclear"):
        nl_filters.ask_claude("2 quartos", "São Paulo", "SALE", NEIGHBORHOODS,
                              LOCATION_TYPES, "claude-opus-5-6", client)


def test_the_cache_ignores_case_accents_and_spaces():
    key = nl_filters.cache_key("2 Quartos  em Pinheiros", "São Paulo", "SALE", "m")
    assert key == nl_filters.cache_key("2 quartos em pinheiros ", "São Paulo", "SALE", "m")
    assert key != nl_filters.cache_key("2 quartos em pinheiros", "São Paulo", "RENTAL", "m")
    # The sentence itself is not what is stored
    assert "pinheiros" not in key


# --- Cache and limits, against a throwaway Postgres --------------------------

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "tests" / "fixtures" / "schema_before_20261210.sql"
MIGRATIONS = sorted((ROOT / "migrations").glob("*.sql"))
needs_db = pytest.mark.skipif(
    os.getenv("BUSKASA_TEST_DB") != "1",
    reason="set BUSKASA_TEST_DB=1 and DB_* to a throwaway Postgres to run",
)


@pytest.fixture
def db():
    from src import database
    with database.db_manager.get_transaction() as conn:
        conn.exec_driver_sql(SCHEMA.read_text())
        for migration in MIGRATIONS:
            conn.exec_driver_sql(migration.read_text())
        # The migration keeps rows already there; start each test with none
        conn.exec_driver_sql("TRUNCATE nl_filter_queries")
    database._reflect_table.cache_clear()
    return database.db_manager


def interpret(db, query, client, **kwargs):
    return nl_filters.interpret(db, query, "São Paulo", "SALE", NEIGHBORHOODS,
                                LOCATION_TYPES, client=client, **kwargs)


@needs_db
def test_a_sentence_asked_again_comes_from_the_cache(db):
    client = FakeClient(answer(bairros=["Pinheiros"], quartos_min=2,
                               nao_atendido=["perto do metrô"]))
    first = interpret(db, "2 quartos em Pinheiros perto do metrô", client)
    again = interpret(db, "2 Quartos em  pinheiros perto do metro", client)
    assert first == ({"bairro": ["Pinheiros"], "quartos": 2}, ["perto do metrô"], True)
    assert again == (first[0], first[1], False)
    assert len(client.requests) == 1


@needs_db
def test_the_limits_stop_new_calls_but_not_cached_ones(db, monkeypatch):
    client = FakeClient(answer(quartos_min=2))
    interpret(db, "2 quartos", client)
    with pytest.raises(nl_filters.InterpretError, match="limit"):
        interpret(db, "3 quartos", client, session_calls=nl_filters.MAX_PER_SESSION)
    monkeypatch.setattr(nl_filters, "MAX_PER_USER_PER_DAY", 1)
    interpret(db, "1 quarto", client, user_id="u1")
    with pytest.raises(nl_filters.InterpretError, match="limit"):
        interpret(db, "4 quartos", client, user_id="u1")
    monkeypatch.setattr(nl_filters, "MAX_PER_DAY", 2)
    with pytest.raises(nl_filters.InterpretError, match="limit"):
        interpret(db, "4 quartos", client, user_id="u2")
    # A cached sentence is free, so it passes every limit
    assert interpret(db, "2 quartos", client, session_calls=99)[2] is False
    assert len(client.requests) == 2


@needs_db
def test_another_city_drops_this_citys_neighbourhoods(db):
    client = FakeClient(answer(bairros=["Pinheiros"], cidade="rio-de-janeiro"))
    params, unmet, _ = interpret(db, "Pinheiros no Rio", client)
    assert params == {"cidade": "rio-de-janeiro"}
    assert unmet == ["bairros: escolha de novo na nova cidade"]
