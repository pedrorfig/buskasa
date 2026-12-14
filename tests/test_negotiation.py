"""
The negotiation potential: each sign's points and words, the levels, and
listings we know too little about getting no label at all.
"""
from datetime import date

import pandas as pd

from src import negotiation

TODAY = date(2026, 12, 14)


def listing(**values):
    return {"price": 1_000_000, "listing_date": None, "first_seen_at": None, "n_ads": 1,
            "highest_ad_price": None, "twin_url": None, "twin_price": None,
            "highest_price": None, "registry_gap_pct": None, "registry_level": None, **values}


def signs(business_type="SALE", **values):
    return negotiation.signs(listing(**values), business_type, TODAY)


def test_nothing_known_is_no_sign():
    assert signs() == []
    assert signs(price=0, highest_price=2_000_000) == []


def test_time_on_market_depends_on_the_business():
    assert signs(listing_date=date(2026, 6, 1)) == []
    assert signs(listing_date=date(2025, 9, 1)) == [(1, "Anunciado há 1 ano e 3 meses")]
    assert signs(listing_date=date(2024, 9, 1)) == [(2, "Anunciado há 2 anos e 3 meses")]
    # Rentals move faster
    assert signs("RENTAL", listing_date=date(2026, 8, 1)) == [(1, "Anunciado há 4 meses")]
    # Without the portal's date, when we first saw it
    first_seen = pd.Timestamp("2025-10-01T10:00:00+00:00")
    assert signs(first_seen_at=first_seen)[0][0] == 1


def test_a_price_cut_counts_from_two_percent():
    assert signs(highest_price=1_015_000) == []
    assert signs(highest_price=1_250_000) == [(2, "Preço já baixou 20% (era R$ 1,25 mi)")]


def test_several_ads_and_their_spread():
    assert signs(n_ads=3, highest_ad_price=1_020_000) == [(1, "Mesmo imóvel em 3 anúncios")]
    assert signs(n_ads=2, highest_ad_price=1_120_000) == [
        (2, "Mesmo imóvel em 2 anúncios, com preço até 12% maior")]
    # The twin on another portal is one more ad
    assert signs(twin_url="https://q", twin_price=1_100_000) == [
        (2, "Mesmo imóvel em 2 anúncios, com preço até 10% maior")]
    # An ad at twice the price is more likely a typo than a soft price
    assert signs(n_ads=2, highest_ad_price=2_500_000)[0][0] == 1


def test_asking_above_the_registered_sales_counts_for_sales_only():
    assert signs(registry_gap_pct=10, registry_level="building") == []
    assert signs(registry_gap_pct=20, registry_level="building") == [
        (1, "Pedido 20% acima das vendas registradas do prédio")]
    assert signs(registry_gap_pct=35, registry_level="stretch")[0] == (
        2, "Pedido 35% acima das vendas registradas do trecho")
    assert signs("RENTAL", registry_gap_pct=35) == []


def test_levels_from_the_points():
    rows = pd.DataFrame([
        listing(),
        listing(listing_date=date(2025, 9, 1), registry_gap_pct=20),         # 2
        listing(highest_price=1_250_000, listing_date=date(2024, 9, 1)),   # 4
    ], index=["a", "b", "c"])
    assessed = negotiation.assess(rows, "SALE", TODAY)
    assert list(assessed.negotiation_points) == [0, 2, 4]
    assert list(assessed.negotiation_level) == [None, "Médio", "Alto"]
    assert assessed.loc["c", "negotiation_reasons"][0].startswith("Preço já baixou")


def test_words():
    assert negotiation.months_text(10) == "há menos de um mês"
    assert negotiation.months_text(31) == "há 1 mês"
    assert negotiation.months_text(731) == "há 2 anos"
    assert negotiation.short_brl(850_000) == "R$ 850 mil"
    assert negotiation.short_brl(2_000_000) == "R$ 2 mi"
