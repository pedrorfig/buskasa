"""
One-off probe: how many listings VivaReal has that ZAP does not.

Both portals are served by the same glue-api. For a few neighbourhoods it
fetches up to MAX_LISTINGS listings from each and compares their ids.
It prints counts only: the repository is public, so no listing details.
"""
import time

import cloudscraper
import requests

PORTALS = {
    "ZAP": ("https://glue-api.zapimoveis.com.br/v2/listings", "zapimoveis.com.br"),
    "VIVAREAL": ("https://glue-api.vivareal.com/v2/listings", "vivareal.com.br"),
}
SEARCHES = [
    # (city, state, neighbourhood, business, unitTypes, unitTypesV3, lat, lon)
    ("São Paulo", "São Paulo", "Vila Mariana", "SALE", "APARTMENT",
     "APARTMENT,UnitType_NONE,PENTHOUSE,FLAT,LOFT", -23.563579, -46.691607),
    ("São Paulo", "São Paulo", "Vila Mariana", "SALE", "HOME",
     "HOME,TWO_STORY_HOUSE,CONDOMINIUM,VILLAGE_HOUSE", -23.563579, -46.691607),
    ("Rio de Janeiro", "Rio de Janeiro", "Botafogo", "SALE", "APARTMENT",
     "APARTMENT,UnitType_NONE,PENTHOUSE,FLAT,LOFT", -22.906847, -43.172896),
    ("São Paulo", "São Paulo", "Pinheiros", "RENTAL", "APARTMENT",
     "APARTMENT,UnitType_NONE,PENTHOUSE,FLAT,LOFT", -23.563579, -46.691607),
]
PAGE_SIZE = 30
MAX_LISTINGS = 600


def headers(domain):
    return {
        "Accept": "*/*",
        "Authorization": "Bearer undefined",
        "Origin": f"https://www.{domain}",
        "Referer": f"https://www.{domain}/",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/116.0.0.0 Safari/537.36",
        "x-domain": f".{domain}",
    }


def fetch(session, portal, search):
    url, domain = PORTALS[portal]
    city, state, neighborhood, business, unit_type, unit_type_v3, lat, lon = search
    listings, total, status = [], None, None
    for start in range(0, MAX_LISTINGS, PAGE_SIZE):
        params = {
            "user": "a521d36e-4582-4b70-8162-41d661323a54", "portal": portal,
            "categoryPage": "RESULT", "developmentsSize": "0", "superPremiumSize": "0",
            "business": business, "parentId": "null", "listingType": "USED",
            "priceMin": 200000 if business == "SALE" else 2000,
            "priceMax": 2000000 if business == "SALE" else 20000,
            "unitTypesV3": unit_type_v3, "unitTypes": unit_type,
            "addressCity": city, "addressState": state,
            "addressNeighborhood": neighborhood, "usableAreasMin": 30,
            "page": "1", "from": start, "size": PAGE_SIZE,
            "usageTypes": "RESIDENTIAL", "levels": "NEIGHBORHOOD",
            "addressPointLat": str(lat), "addressPointLon": str(lon),
            "__zt": "mtc:deduplication2023",
        }
        response = session.get(url, params=params, headers=headers(domain), timeout=30)
        status = response.status_code
        if status != 200:
            break
        result = response.json().get("search", {})
        total = result.get("totalCount", total)
        page = result.get("result", {}).get("listings", [])
        listings.extend(page)
        time.sleep(0.8)
        if len(page) < PAGE_SIZE:
            break
    return listings, total, status


def ids(listings, key):
    return {item.get("listing", {}).get(key) for item in listings} - {None}


def main():
    session = cloudscraper.create_scraper(
        browser={"browser": "chrome", "platform": "windows", "mobile": False},
        sess=requests.Session(),
    )
    for search in SEARCHES:
        label = f"{search[2]} {search[3]} {search[4]}"
        got = {portal: fetch(session, portal, search) for portal in PORTALS}
        for portal, (listings, total, status) in got.items():
            print(f"{label}: {portal} HTTP {status}, totalCount {total}, fetched {len(listings)}")
        if all(listings for listings, _, _ in got.values()):
            for key in ("sourceId", "id", "externalId"):
                zap, viva = ids(got["ZAP"][0], key), ids(got["VIVAREAL"][0], key)
                print(f"  by {key}: ZAP {len(zap)}, VivaReal {len(viva)}, "
                      f"both {len(zap & viva)}, only VivaReal {len(viva - zap)}")


if __name__ == "__main__":
    main()
