"""Calls to OpenStreetMap's Overpass API."""
from unittest import mock

import pytest
import requests

from src import extract
from src.unit_types import UNIT_TYPE_FAMILIES

EMPTY_RESULT = '{"version": 0.6, "elements": []}'


def http_response(status, body=EMPTY_RESULT):
    response = requests.Response()
    response.status_code = status
    response._content = body.encode()
    return response


@pytest.fixture(autouse=True)
def no_waiting():
    with mock.patch("time.sleep"):
        yield


def test_overpass_is_retried_when_busy():
    responses = [http_response(502), http_response(429), http_response(200)]
    with mock.patch.object(extract.r, "post", side_effect=responses) as post:
        extract.query_overpass("node(1,2,3,4);out;")
    assert post.call_count == 3


def test_overpass_bad_query_is_not_retried():
    with mock.patch.object(extract.r, "post", return_value=http_response(400)) as post:
        with pytest.raises(requests.HTTPError):
            extract.query_overpass("not a query")
    assert post.call_count == 1


@pytest.mark.parametrize("unit_type", ["APARTMENT", "HOME"])
def test_families_are_what_the_search_asks_for(unit_type):
    asked = set(extract.get_unit_type_v3(unit_type).split(","))
    assert set(UNIT_TYPE_FAMILIES[unit_type]) <= asked
    assert extract.get_unit_type_family(unit_type)[0] == unit_type
