"""Temporary: how BrasilAberto answers each way of sending the key (status and headers only)"""
import os
import requests

ZIP = "01310100"  # Avenida Paulista, a public ZIP code
URL = f"https://api.brasilaberto.com/v1/zipcode/{ZIP}.json"
SHOWN = ("content-type", "x-ratelimit-limit", "x-ratelimit-remaining", "x-ratelimit-reset",
         "retry-after", "server", "cf-ray", "cf-mitigated")


def probe(label, key_name, how):
    key = os.environ.get(key_name) if key_name else None
    if not key and how != "none":
        print(f"{label}: {key_name} is not set")
        return
    headers = {"User-Agent": "Buskasa/1.0"}
    if how == "bearer-header":
        headers["Bearer"] = key
    elif how == "authorization":
        headers["Authorization"] = f"Bearer {key}"
    try:
        response = requests.get(URL, headers=headers, timeout=15)
    except requests.RequestException as error:
        print(f"{label}: {type(error).__name__}")
        return
    shown = {k: v for k, v in response.headers.items() if k.lower() in SHOWN}
    body = response.text
    kind = "json" if body.lstrip().startswith("{") else ("html" if "<html" in body.lower() else "other")
    has_result = '"complement"' in body
    print(f"{label}: HTTP {response.status_code}, {kind}, {len(body)} bytes, "
          f"has complement field: {has_result}, headers: {shown}")
    if response.status_code != 200 and kind == "json":
        # Error messages only, no listing data involved
        print(f"   error body: {body[:300]}")


probe("no key", None, "none")
for name in ("BRASIL_ABERTO_API_KEY_FREE", "BRASIL_ABERTO_API_KEY_PAID"):
    probe(f"{name} as 'Bearer' header (current code)", name, "bearer-header")
    probe(f"{name} as Authorization: Bearer", name, "authorization")
