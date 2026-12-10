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


def test_pagination_cap_marks_search_truncated(zap_page):
    session = zap_page.zap_search.session
    body = '{"message": "Size is above acceptable limit"}'
    with mock.patch.object(session, "get", return_value=response(404, body)):
        zap_page.get_page()
    assert zap_page.zap_search.search_was_truncated
    assert zap_page.page_data == {}
