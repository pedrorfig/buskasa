"""
ZIP code lookups only estimate missing street numbers: they must fail fast,
ask each ZIP once per run, and stop when the API keeps refusing.
"""
from unittest import mock

import pytest
import requests

from src import classes
from src.classes import ZipLookupUnavailable, street_complement


@pytest.fixture(autouse=True)
def fresh_lookup(monkeypatch):
    monkeypatch.setattr(classes, "_street_complements", {})
    monkeypatch.setattr(classes, "_zip_lookup", {"failures": 0, "disabled": False})
    monkeypatch.setattr(classes.time, "sleep", lambda seconds: None)


def answer(status, body=None):
    response = mock.Mock(status_code=status, ok=200 <= status < 300)
    if body is None:
        response.json.side_effect = ValueError("not JSON")
    else:
        response.json.return_value = body
    return response


def test_reads_the_complement_and_asks_each_zip_once():
    ok = answer(200, {"cep": "05422-000", "complemento": "de 1001 a 1999 - lado ímpar"})
    with mock.patch.object(classes.r, "get", return_value=ok) as get:
        assert street_complement("05422000") == "de 1001 a 1999 - lado ímpar"
        assert street_complement("05422000") == "de 1001 a 1999 - lado ímpar"
    assert get.call_count == 1
    assert get.call_args.kwargs["timeout"] == classes.ZIP_LOOKUP_TIMEOUT_SECONDS
    assert get.call_args.args[0] == "https://viacep.com.br/ws/05422000/json/"


def test_an_unknown_or_malformed_zip_has_no_complement():
    # ViaCEP answers an unknown ZIP with {"erro": true}, a malformed one with HTTP 400
    with mock.patch.object(classes.r, "get", return_value=answer(200, {"erro": True})):
        assert street_complement("00000001") == ""
    with mock.patch.object(classes.r, "get", return_value=answer(400)):
        assert street_complement("0000") == ""


def test_retries_a_busy_api_a_few_times_only():
    with mock.patch.object(classes.r, "get", return_value=answer(429, {})) as get:
        with pytest.raises(ZipLookupUnavailable):
            street_complement("05422000")
    assert get.call_count == classes.ZIP_LOOKUP_TRIES


def test_a_refusal_is_not_retried_and_a_failed_zip_not_asked_again():
    with mock.patch.object(classes.r, "get", return_value=answer(403)) as get:
        for _ in range(2):
            with pytest.raises(ZipLookupUnavailable):
                street_complement("05422000")
    assert get.call_count == 1


def test_stops_asking_once_the_api_keeps_failing():
    with mock.patch.object(classes.r, "get",
                           side_effect=requests.exceptions.ConnectTimeout()) as get:
        for zip_code in ("05422001", "05422002", "05422003", "05422004", "05422005"):
            with pytest.raises(ZipLookupUnavailable):
                street_complement(zip_code)
    assert get.call_count == classes.ZIP_LOOKUP_MAX_FAILURES * classes.ZIP_LOOKUP_TRIES
