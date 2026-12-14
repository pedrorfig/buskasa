"""
QuintoAndar as a second listing source.

QuintoAndar's website searches through a JSON API that answers without a
login. A neighbourhood is searched as a map rectangle around the ZAP listings
we already hold there, and only results QuintoAndar itself places in that
neighbourhood are kept. Listings then go through the same cleaning, greenery
and bus-lane lookups, quartile flag and upsert as ZAP's.

Many QuintoAndar listings are also on ZAP. A QuintoAndar listing whose ZAP
twin is found (same bedrooms, area within 2%, price within 3%, within 150 m,
each ZAP listing claimed at most once) records it in `duplicate_of`; the app
then shows only the ZAP one, with a link to QuintoAndar.
"""
import logging
import math
import time
import unicodedata
from types import SimpleNamespace

import numpy as np
import pandas as pd
import requests
from sqlalchemy import text

from src.classes import ZapItem, ZapNeighborhood

logger = logging.getLogger(__name__)

SOURCE = "quintoandar"
SITE = "https://www.quintoandar.com.br"
SEARCH_URL = f"{SITE}/api/yellow-pages/v2/search"
HEADERS = {
    "accept": "application/p_click_version.V3.4+p_click_sale_version.V1+json",
    "content-type": "text/plain;charset=UTF-8",
    "origin": SITE,
    "user-agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
}
RETURN_FIELDS = [
    "id", "salePrice", "rent", "totalCost", "iptuPlusCondominium", "area",
    "address", "regionName", "city", "type", "bedrooms", "bathrooms",
    "parkingSpaces", "coverImage", "location",
]
PAGE_SIZE = 100
# Stop paging a neighbourhood here, whatever the total says
MAX_RESULTS = 5000
# One request a second; the website itself makes several per search
MIN_SECONDS_BETWEEN_REQUESTS = 1.0
RETRY_WAIT_SECONDS = 30
MAX_RETRIES = 3
# Margin added around the ZAP listings' rectangle, in degrees (about 200 m)
BOX_MARGIN = 0.002

# QuintoAndar's property types, by the unit type family of our searches
TYPE_FAMILIES = {
    "apartamento": "APARTMENT",
    "studiooukitchenette": "APARTMENT",
    "kitnet": "APARTMENT",
    "studio": "APARTMENT",
    "cobertura": "APARTMENT",
    "flat": "APARTMENT",
    "casa": "HOME",
    "casacondominio": "HOME",
    "casaemcondominio": "HOME",
    "sobrado": "HOME",
}
STATE_ACRONYMS = {"São Paulo": "SP", "Rio de Janeiro": "RJ"}

# A twin on ZAP: same bedrooms, area and price within these, this close.
# Kept strict: a home shown twice is a nuisance, a home hidden is lost. ZAP's
# map points are often a block off, hence the distance.
TWIN_AREA_TOLERANCE = 0.02
TWIN_PRICE_TOLERANCE = 0.03
TWIN_MAX_METRES = 150


class QuintoAndarBlockedError(Exception):
    """QuintoAndar refused the requests (HTTP 403)"""


def normalise(name):
    """Lower case, no accents, no spaces: how names are compared"""
    name = unicodedata.normalize("NFKD", (name or "").casefold())
    return "".join(c for c in name if not unicodedata.combining(c) and not c.isspace())


def metres_between(lat_a, lon_a, lat_b, lon_b):
    """Distance in metres, accurate enough at city scale"""
    dy = (lat_a - lat_b) * 111_320
    dx = (lon_a - lon_b) * 111_320 * math.cos(math.radians(lat_a))
    return math.hypot(dx, dy)


# Each neighbourhood's results, per business type, for the rest of the run:
# the apartment and home searches of a city read the same results
_results_cache = {}


class QuintoAndarNeighborhood(ZapNeighborhood):
    """One neighbourhood searched on QuintoAndar, for one search of the config"""

    SOURCE = SOURCE

    def __init__(self, state, city, neighborhood, unit_type, business_type,
                 max_price, min_price, min_area):
        super().__init__(
            state, city, neighborhood, unit_type, None, None, business_type,
            max_price, min_price, min_area, session_number=0,
        )
        self.unit_type_family = unit_type
        self.session = requests.Session()
        self.session.headers.update(HEADERS)
        self._last_request = 0.0
        self.n_twins = 0
        self.n_other_types = 0

    # ---- Fetching -----------------------------------------------------------

    def search_box(self):
        """
        Rectangle around the active ZAP listings of the neighbourhood, or None
        when there are none to place it with
        """
        with self._db_manager.get_connection() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT
                        percentile_cont(0.01) WITHIN GROUP (ORDER BY latitude) AS south,
                        percentile_cont(0.99) WITHIN GROUP (ORDER BY latitude) AS north,
                        percentile_cont(0.01) WITHIN GROUP (ORDER BY longitude) AS west,
                        percentile_cont(0.99) WITHIN GROUP (ORDER BY longitude) AS east
                    FROM fact_listings
                    WHERE is_active AND source = 'zap'
                    AND city = :city AND neighborhood = :neighborhood
                    AND latitude IS NOT NULL AND longitude IS NOT NULL
                    """
                ),
                {"city": self.city, "neighborhood": self.neighborhood},
            ).mappings().first()
        if row is None or row["south"] is None:
            return None
        south, north = float(row["south"]) - BOX_MARGIN, float(row["north"]) + BOX_MARGIN
        west, east = float(row["west"]) - BOX_MARGIN, float(row["east"]) + BOX_MARGIN
        return {
            "bounds_north": north, "bounds_south": south,
            "bounds_east": east, "bounds_west": west,
            "center_lat": (north + south) / 2, "center_lng": (east + west) / 2,
        }

    def request_body(self, box, offset):
        if self.business_type == "SALE":
            cost = {"cost_type": "sale_price", "min_value": self.min_price,
                    "max_value": self.max_price}
            business, sorting = "SALE", "relevance_sale"
        else:
            # ZAP's rental price is the monthly total, rent and fees
            cost = {"cost_type": "total_cost", "min_value": self.min_price,
                    "max_value": self.max_price}
            business, sorting = "RENT", "relevance_rent"
        return {
            "filters": {
                "map": box, "cost": cost, "availability": "any", "occupancy": "any",
                "country_code": "BR", "page_size": PAGE_SIZE, "offset": offset,
                "sorting": {"criteria": sorting, "order": "desc"},
            },
            "return": RETURN_FIELDS,
            "business_context": business,
            "relax_query": False,
            "force_raw_search": False,
        }

    def post(self, body):
        """One search request, spaced from the last and retried when refused"""
        for attempt in range(MAX_RETRIES + 1):
            wait = self._last_request + MIN_SECONDS_BETWEEN_REQUESTS - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last_request = time.monotonic()
            response = self.session.post(SEARCH_URL, json=body, timeout=30)
            if response.status_code == 200:
                return response.json()
            if response.status_code == 403:
                raise QuintoAndarBlockedError("QuintoAndar answered HTTP 403")
            if attempt < MAX_RETRIES and (response.status_code == 429 or response.status_code >= 500):
                logger.warning(f"\tQuintoAndar answered HTTP {response.status_code}, retrying")
                time.sleep(RETRY_WAIT_SECONDS)
                continue
            response.raise_for_status()
        raise RuntimeError("unreachable")

    def fetch_results(self):
        """
        Every QuintoAndar result in the neighbourhood's rectangle, any type.
        Read once per run for each neighbourhood and business type.
        """
        key = (self.city, self.neighborhood, self.business_type)
        if key in _results_cache:
            return _results_cache[key]
        box = self.search_box()
        if box is None:
            logger.info(f"\tNo ZAP listings in {self.neighborhood} to place the search with")
            _results_cache[key] = []
            return []
        results, offset = [], 0
        while offset < MAX_RESULTS:
            body = self.post(self.request_body(box, offset))
            page = [hit["_source"] for hit in body.get("hits", {}).get("hits", [])]
            results.extend(page)
            offset += PAGE_SIZE
            if len(page) < PAGE_SIZE:
                break
        else:
            self.search_was_truncated = True
        logger.info(f"\tQuintoAndar returned {len(results)} listings around {self.neighborhood}")
        _results_cache[key] = results
        return results

    def results_to_parse(self):
        """The results in this neighbourhood, of this search's unit type family"""
        kept = []
        for result in self.fetch_results():
            if normalise(result.get("regionName")) != normalise(self.neighborhood):
                continue
            # The search can't filter on area; ZAP's does
            if (result.get("area") or 0) < self.min_area:
                continue
            if TYPE_FAMILIES.get(normalise(result.get("type"))) != self.unit_type_family:
                if normalise(result.get("type")) not in TYPE_FAMILIES:
                    self.n_other_types += 1
                continue
            kept.append(result)
        if self.n_other_types:
            logger.info(f"\tSkipped {self.n_other_types} listings of unknown types")
        return kept

    # ---- Cleaning -----------------------------------------------------------

    def remove_duplicated_listings(self):
        """
        QuintoAndar lists each home once, and its addresses carry no street
        number, so the ZAP rule (same street, area, bedrooms) would merge
        different flats of the same building. Nothing to do here.
        """

    def mark_cross_source_duplicates(self):
        """
        Record in duplicate_of the active ZAP listing each QuintoAndar listing
        duplicates, if any (see match_twins)
        """
        listings = self.listings_to_add
        if listings.empty:
            return
        with self._db_manager.get_connection() as conn:
            zap = pd.read_sql(
                text(
                    """
                    SELECT listing_id, bedrooms, total_area_m2, price, latitude, longitude
                    FROM fact_listings
                    WHERE is_active AND source = 'zap'
                    AND city = :city AND neighborhood = :neighborhood
                    AND business_type = :business_type
                    AND unit_type = ANY(:unit_types)
                    AND latitude IS NOT NULL
                    """
                ),
                conn,
                params={
                    "city": self.city, "neighborhood": self.neighborhood,
                    "business_type": self.business_type, "unit_types": self.unit_types,
                },
            )
        twins = match_twins(listings, zap)
        self.listings_to_add = listings.assign(duplicate_of=twins)
        self.n_twins = sum(t is not None for t in twins)
        logger.info(f"\t{self.n_twins} of {len(twins)} QuintoAndar listings are also on ZAP")


def match_twins(listings, zap):
    """
    The ZAP twin of each QuintoAndar listing, or None, in the listings' order.

    A pair needs the same bedrooms, area and price within the tolerances and
    the two points within TWIN_MAX_METRES. Each ZAP listing is the twin of at
    most one QuintoAndar listing and the other way round: the closest pairs
    are taken first, by area gap, then price gap, then distance, then ids.

    Args:
        listings (pd.DataFrame): QuintoAndar listings
        zap (pd.DataFrame): Active ZAP listings of the same search
    """
    pairs = []
    for position, listing in enumerate(listings.itertuples()):
        lat, lon = listing.latitude, listing.longitude
        if pd.isna(lat) or pd.isna(lon):
            continue
        area, price = float(listing.total_area_m2), float(listing.price)
        candidates = zap[
            (zap.bedrooms == listing.bedrooms)
            & ((zap.total_area_m2.astype(float) - area).abs() <= TWIN_AREA_TOLERANCE * area)
            & ((zap.price.astype(float) - price).abs() <= TWIN_PRICE_TOLERANCE * price)
        ]
        for zap_listing in candidates.itertuples():
            distance = metres_between(
                lat, lon, float(zap_listing.latitude), float(zap_listing.longitude))
            if distance <= TWIN_MAX_METRES:
                pairs.append((
                    abs(float(zap_listing.total_area_m2) - area) / area,
                    abs(float(zap_listing.price) - price) / price,
                    distance, zap_listing.listing_id, listing.listing_id, position,
                ))
    twins = [None] * len(listings)
    claimed = set()
    for *_, zap_id, _, position in sorted(pairs):
        if twins[position] is None and zap_id not in claimed:
            twins[position] = zap_id
            claimed.add(zap_id)
    return twins


class QuintoAndarItem(ZapItem):
    """
    One QuintoAndar listing in the shape of a ZAP one. The greenery and
    bus-lane lookups are ZapItem's own.
    """

    def __init__(self, result, neighborhood):
        # ZapItem's lookups reach the search through a page
        self._zap_page = SimpleNamespace(zap_search=neighborhood,
                                         business_type=neighborhood.business_type)
        self._db_manager = neighborhood._db_manager
        self._listing_data = result
        is_sale = neighborhood.business_type == "SALE"
        # A home offered for both sale and rent has one id on QuintoAndar;
        # each offer is its own listing here, so the rental one gets a suffix
        self.listing_id = f"qa-{result['id']}" + ("" if is_sale else "-aluguel")
        self.source = SOURCE
        self.duplicate_of = None
        # QuintoAndar sends no dates; first_seen_at records when we saw it
        self.listing_date = None
        self.updated_at = None
        self.new_listing = None
        self.unit_type = TYPE_FAMILIES[normalise(result.get("type"))]
        self.bedrooms = int(result["bedrooms"])
        self.bathrooms = int(result.get("bathrooms") or 0)
        self.vacancies = int(result.get("parkingSpaces") or 0)
        self.floor = None
        self.construction_year = None
        self.total_area_m2 = float(result["area"])
        assert 0 < self.total_area_m2 <= 1000, "Area must be between 0 and 1000"
        self.business_type = neighborhood.business_type
        self.country = "Brasil"
        self.state = STATE_ACRONYMS.get(neighborhood.state, neighborhood.state)
        self.city = neighborhood.city
        self.neighborhood = neighborhood.neighborhood
        self.zip_code = None
        # Street name only: QuintoAndar never shows the number
        self.street_address = (result.get("address") or "").strip()
        self.street_number = None
        self.street_number_is_estimated = None
        self.location_type = self.get_location_type()
        self.address = ", ".join(
            part for part in (self.street_address, self.neighborhood, self.city, self.state) if part
        )
        self.latitude, self.longitude = self.get_longitude_latitude()
        self.green_density, self.is_next_to_park = self.get_sat_image_analysis_metrics()
        self.n_nearby_bus_lanes = self.get_number_of_nearby_bus_lines()
        self.is_quiet = False
        price = result.get("salePrice") if is_sale else result.get("totalCost")
        assert price, "Listing has no price"
        self.price = int(price)
        self.condo_fee = int(result.get("iptuPlusCondominium") or 0)
        self.price_per_area = self.calculate_price_per_area()
        self.description = self.get_listing_title()
        self.url = f"{SITE}/imovel/{result['id']}/{'comprar' if is_sale else 'alugar'}"
        self.link = self.create_html_link()
        cover = result.get("coverImage")
        self.photo_url = f"{SITE}/img/med/{cover}" if cover else None
        self.advertizer = "QuintoAndar"
        self.primary_phone = None
        self.recent_account = False
        self.account_is_unlicensed = False
        self.is_remodeled = False

    def get_listing_title(self):
        kind = "Casa" if self.unit_type == "HOME" else "Apartamento"
        rooms = f"{self.bedrooms} quarto{'s' if self.bedrooms != 1 else ''}"
        place = self.street_address or self.neighborhood
        return f"{kind} com {rooms} e {self.total_area_m2:.0f} m² em {place}"

    def get_longitude_latitude(self):
        """QuintoAndar's exact point, with the same small noise as ZAP's"""
        location = self._listing_data.get("location") or {}
        latitude = location.get("lat") or np.nan
        longitude = location.get("lon") or np.nan
        self._point = (latitude, longitude)
        if np.isnan(latitude) or np.isnan(longitude):
            self.precision = "approximate"
            return latitude, longitude
        self.precision = "exact"
        return (latitude + np.random.random() / 10000,
                longitude + np.random.random() / 10000)
