"""
One-off probe: the shape of ZAP's photo URLs. Prints the pattern of the
first photo URL of a few listings, with ids masked (the repo is public).
"""
import re

import cloudscraper
import requests

session = cloudscraper.create_scraper(
    browser={"browser": "chrome", "platform": "windows", "mobile": False},
    sess=requests.Session(),
)
params = {
    "user": "a521d36e-4582-4b70-8162-41d661323a54", "portal": "ZAP",
    "categoryPage": "RESULT", "developmentsSize": "0", "superPremiumSize": "0",
    "business": "SALE", "parentId": "null", "listingType": "USED",
    "priceMin": 200000, "priceMax": 2000000,
    "unitTypesV3": "APARTMENT,UnitType_NONE,PENTHOUSE,FLAT,LOFT", "unitTypes": "APARTMENT",
    "addressCity": "São Paulo", "addressState": "São Paulo",
    "addressNeighborhood": "Pinheiros", "usableAreasMin": 30,
    "page": "1", "from": 0, "size": 10, "usageTypes": "RESIDENTIAL",
    "levels": "NEIGHBORHOOD", "addressPointLat": "-23.563579",
    "addressPointLon": "-46.691607", "__zt": "mtc:deduplication2023",
}
headers = {
    "Accept": "*/*", "Authorization": "Bearer undefined",
    "Origin": "https://www.zapimoveis.com.br", "Referer": "https://www.zapimoveis.com.br/",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/116.0.0.0 Safari/537.36",
    "x-domain": ".zapimoveis.com.br",
}
response = session.get("https://glue-api.zapimoveis.com.br/v2/listings",
                       params=params, headers=headers, timeout=30)
print("HTTP", response.status_code)
listings = response.json()["search"]["result"]["listings"]


def mask(url):
    return re.sub(r"[0-9a-f]{8,}|[A-Za-z0-9_-]{20,}", "<id>", url or "")


for item in listings[:6]:
    medias = item.get("medias") or []
    processed = (item["listing"].get("mediaProcessed") or {}).get("success") or []
    print("medias", len(medias), "types", sorted({m.get("type") for m in medias}),
          "| first:", mask(medias[0].get("url")) if medias else None)
    print("  processed first:", mask(processed[0].get("originalUrl")) if processed else None)
