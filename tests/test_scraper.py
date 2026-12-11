"""Responses from ZAP's search API that are not listings."""
from unittest import mock

import pytest

from src.classes import ScraperBlockedError, ZapPage

CLOUDFLARE_PAGE = "<html><title>Attention Required! | Cloudflare</title></html>"


def response(status, body):
    return mock.Mock(status_code=status, text=body, json=mock.Mock(side_effect=ValueError))


def test_cloudflare_block_raises_without_retrying(zap_page):
    session = zap_page.zap_search.session
    with mock.patch.object(session, "get", return_value=response(403, CLOUDFLARE_PAGE)) as get:
        with pytest.raises(ScraperBlockedError):
            zap_page.get_page()
    assert get.call_count == 1


def test_pagination_cap_marks_page_capped(zap_page):
    session = zap_page.zap_search.session
    body = '{"message": "Size is above acceptable limit"}'
    with mock.patch.object(session, "get", return_value=response(404, body)):
        zap_page.get_page()
    assert zap_page.hit_pagination_cap
    assert zap_page.page_data == {}


def fake_api(prices, report_total=True):
    """
    A stand-in for ZAP's search API over listings with the given prices: it
    filters by price, pages 30 at a time and refuses to page past 1500.
    """
    calls = []

    def get(url, params, **kwargs):
        calls.append(params)
        low, high = params["priceMin"], params["priceMax"]
        start, size = params["from"], params["size"]
        if start + size > 1500:
            return response(404, '{"message": "Size is above acceptable limit"}')
        matching = [p for p in prices if low <= p <= high]
        listings = [{"price": p} for p in matching[start:start + size]]
        search = {"result": {"listings": listings}}
        if report_total:
            search["totalCount"] = len(matching)
        return mock.Mock(status_code=200, text="", json=mock.Mock(return_value={"search": search}))

    return get, calls


def fetched_prices(pages):
    return sorted(listing["price"] for page in pages for listing in page.listings)


@pytest.mark.parametrize("report_total", [True, False])
def test_large_search_is_split_into_price_bands(zap_page, report_total):
    search = zap_page.zap_search  # R$2000 to R$20000
    prices = [2000 + i for i in range(4000)]  # 4000 listings, too many for one search
    get, calls = fake_api(prices, report_total)
    with mock.patch.object(search.session, "get", side_effect=get):
        pages = search.fetch_pages()
    assert fetched_prices(pages) == prices
    assert not search.search_was_truncated
    # With the total on the first page, an oversized band costs one request
    if report_total:
        assert len(calls) < 4000 / 30 + 20


def test_small_search_is_not_split(zap_page):
    search = zap_page.zap_search
    get, calls = fake_api([3000, 4000, 5000])
    with mock.patch.object(search.session, "get", side_effect=get):
        pages = search.fetch_pages()
    assert fetched_prices(pages) == [3000, 4000, 5000]
    assert len(calls) == 1
    assert (calls[0]["priceMin"], calls[0]["priceMax"]) == (2000, 20000)


def test_band_too_narrow_to_split_leaves_search_truncated(zap_page):
    search = zap_page.zap_search
    # 1600 listings at the same price cannot be split by price
    get, _ = fake_api([5000] * 1600)
    with mock.patch.object(search.session, "get", side_effect=get):
        pages = search.fetch_pages()
    assert search.search_was_truncated
    assert len(fetched_prices(pages)) <= 1500


def test_rate_limit_is_waited_out(zap_page):
    session = zap_page.zap_search.session
    ok = mock.Mock(status_code=200, text="", json=mock.Mock(return_value={"search": {}}))
    responses = [response(429, "<title>Just a moment...</title>")] * 2 + [ok]
    with mock.patch.object(session, "get", side_effect=responses) as get, \
         mock.patch("time.sleep") as sleep:
        zap_page.get_page()
    assert get.call_count == 3
    # Two long waits, not the quick exponential retries
    assert [c.args[0] for c in sleep.call_args_list if c.args[0] >= 60] == [60, 60]


def test_requests_are_spaced(monkeypatch):
    from src import classes
    monkeypatch.setattr(classes, "MIN_SECONDS_BETWEEN_REQUESTS", 0.6)
    with mock.patch("time.sleep") as sleep, \
         mock.patch("time.monotonic", side_effect=[100.0, 100.0, 100.1, 100.6]):
        classes._last_request_at = 0.0
        classes.wait_for_request_slot()  # first request: no wait
        classes.wait_for_request_slot()  # 0.1s later: waits the remaining 0.5s
    assert sleep.call_count == 1
    assert abs(sleep.call_args.args[0] - 0.5) < 1e-9


def test_search_asks_for_descriptions(zap_page):
    session = zap_page.zap_search.session
    ok = mock.Mock(status_code=200, text="", json=mock.Mock(return_value={"search": {}}))
    with mock.patch.object(session, "get", return_value=ok) as get:
        zap_page.get_page()
    assert "description" in get.call_args.kwargs["params"]["includeFields"]


def test_rejected_field_list_falls_back_to_default_fields(zap_page, monkeypatch):
    from src import classes
    monkeypatch.setattr(classes, "_include_fields_supported", True)
    session = zap_page.zap_search.session
    ok = mock.Mock(status_code=200, text="", json=mock.Mock(return_value={"search": {}}))
    with mock.patch.object(session, "get", side_effect=[response(400, "bad"), ok]) as get:
        zap_page.get_page()
    first, second = (c.kwargs["params"] for c in get.call_args_list)
    assert "includeFields" in first and "includeFields" not in second
    assert classes._include_fields_supported is False
