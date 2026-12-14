"""
Loft as a listing source.

Loft's site shows each neighbourhood's homes on server-rendered search pages
whose data comes in the page as JSON (__NEXT_DATA__), 38 homes a page.
Loft groups the ads of every agency selling the same home into one card; we
keep one listing per card, at the cheapest ad's price. Searches are by
neighbourhood and unit type (apartments or houses), and for sales by price
band too. A search shows at most 264 pages, so a band with more homes than
that is split in two until each fits, as ZAP's searches are.

A Loft home already held from ZAP or QuintoAndar is linked to it in
`duplicate_of` (see src/cross_source.py); the app then shows only that one,
with a link to Loft.
"""
import json
import logging
import re
import time
from datetime import datetime
from types import SimpleNamespace

import numpy as np
import requests

from src.classes import ZapItem, ZapNeighborhood
from src.cross_source import SecondarySource, normalise

logger = logging.getLogger(__name__)

SOURCE = "loft"
SITE = "https://loft.com.br"
PHOTO_URL = "https://static.loft.com.br/portais/homes/{id}/desktop_{file}"
# An honest name: Loft's pages answer it, and robots.txt allows the searches
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; Buskasa/1.0; +https://github.com/pedrorfig/buskasa)"}
BUSINESS_PATHS = {"SALE": "venda", "RENTAL": "aluguel"}
UNIT_PATHS = {"APARTMENT": "apartamentos", "HOME": "casas"}
STATE_ACRONYMS = {"São Paulo": "SP", "Rio de Janeiro": "RJ"}
HOMES_PER_PAGE = 38
MAX_PAGES = 264
# Bands narrower than this are read as far as they go instead of split
MIN_BAND = 10_000
# The pages are heavy to build: one every three seconds
MIN_SECONDS_BETWEEN_REQUESTS = 3.0
RETRY_WAIT_SECONDS = 20
MAX_RETRIES = 3


class LoftBlockedError(Exception):
    """Loft refused the requests (HTTP 403)"""


def slug(name):
    """'Vila Mariana' -> 'vila-mariana', as in Loft's addresses"""
    words = [normalise(word) for word in (name or "").split()]
    return "-".join(word for word in words if word)


def search_data(html):
    """The search results in a Loft search page"""
    match = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', html, re.S)
    if not match:
        raise ValueError("Loft's page carries no search data")
    page = json.loads(match.group(1))
    return page["props"]["pageProps"]["dehydratedState"]["queries"][0]["state"]["data"]


class LoftNeighborhood(SecondarySource, ZapNeighborhood):
    """One neighbourhood searched on Loft, for one search of the config"""

    SOURCE = SOURCE
    TWIN_SOURCES = ("zap", "quintoandar")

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
        self.n_pages = 0

    # ---- Fetching -----------------------------------------------------------

    def search_url(self):
        state = STATE_ACRONYMS.get(self.state, self.state).lower()
        place = f"{slug(self.neighborhood)}_{slug(self.city)}_{state}"
        return (f"{SITE}/{BUSINESS_PATHS[self.business_type]}/"
                f"{UNIT_PATHS[self.unit_type_family]}/{state}/{slug(self.city)}/{place}")

    def get(self, params):
        """One search page, spaced from the last and retried when busy"""
        for attempt in range(MAX_RETRIES + 1):
            wait = self._last_request + MIN_SECONDS_BETWEEN_REQUESTS - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last_request = time.monotonic()
            response = self.session.get(self.search_url(), params=params, timeout=60)
            if response.status_code == 200:
                self.n_pages += 1
                return search_data(response.text)
            if response.status_code == 403:
                raise LoftBlockedError("Loft answered HTTP 403")
            if attempt < MAX_RETRIES and (response.status_code == 429 or response.status_code >= 500):
                logger.warning(f"\tLoft answered HTTP {response.status_code}, retrying")
                time.sleep(RETRY_WAIT_SECONDS * (attempt + 1))
                continue
            response.raise_for_status()
        raise RuntimeError("unreachable")

    def band_params(self, low, high):
        params = {"areaMin": self.min_area}
        # Sales are searched by price; rentals, a few thousand homes at most
        # per neighbourhood, are filtered on their monthly total once read
        if self.business_type == "SALE":
            params.update(precoMin=low, precoMax=high)
        return params

    def fetch_band(self, low, high):
        """Every card of one price band, split in two while it has too many"""
        params = self.band_params(low, high)
        first = self.get(params)
        pagination = first.get("pagination") or {}
        n_cards = pagination.get("totalCards") or 0
        if (n_cards > MAX_PAGES * HOMES_PER_PAGE and self.business_type == "SALE"
                and high - low > MIN_BAND):
            middle = (low + high) // 2
            logger.info(f"\t{n_cards} homes between R$ {low:,} and R$ {high:,}: splitting")
            return self.fetch_band(low, middle) + self.fetch_band(middle + 1, high)
        cards = list(first.get("listings") or [])
        n_pages = min(pagination.get("totalPages") or 1, MAX_PAGES)
        if n_cards > MAX_PAGES * HOMES_PER_PAGE:
            self.search_was_truncated = True
        for page in range(1, n_pages):
            listings = self.get({**params, "pagina": page}).get("listings") or []
            cards.extend(listings)
            if len(listings) < HOMES_PER_PAGE:
                break
        return cards

    def fetch_results(self):
        """Every Loft card of this search, each once"""
        cards = self.fetch_band(self.min_price, self.max_price)
        unique = {}
        for card in cards:
            listing = card.get("listing") or {}
            key = card_key(card)
            if key and key not in unique and listing:
                unique[key] = card
        logger.info(f"\tLoft returned {len(unique)} homes in {self.neighborhood} "
                    f"({self.n_pages} pages)")
        return list(unique.values())

    def results_to_parse(self):
        """The cards Loft places in this neighbourhood, within the search's limits"""
        kept = []
        for card in self.fetch_results():
            listing = card["listing"]
            address = listing.get("address") or {}
            if normalise(address.get("neighborhood")) != normalise(self.neighborhood):
                continue
            if (listing.get("area") or 0) < self.min_area:
                continue
            price = card_price(card, self.business_type)
            if price is None or not self.min_price <= price <= self.max_price:
                continue
            kept.append(card)
        return kept


def card_key(card):
    """The card's home: Loft's group key, or its ad's id when alone"""
    listing = card.get("listing") or {}
    return (card.get("groupSummary") or {}).get("listingGroupKey") or listing.get(
        "listingGroupKey") or listing.get("id")


def card_price(card, business_type):
    """
    The cheapest ad's price: for sales the asking price, for rentals the
    monthly total (rent, condo fee and IPTU), like ZAP's
    """
    listing = card.get("listing") or {}
    grouped = card.get("groupedListings") or []
    if business_type == "SALE":
        prices = [g.get("price") for g in grouped if g.get("price")]
        price = min(prices) if prices else listing.get("price")
        return int(price) if price else None
    rents = [g.get("rentalPrice") for g in grouped if g.get("rentalPrice")]
    rent = min(rents) if rents else listing.get("rentalPrice")
    if not rent:
        return None
    return int(rent) + int(listing.get("monthlyExpenses") or 0)


class LoftItem(ZapItem):
    """
    One Loft home in the shape of a ZAP listing. The greenery and bus-lane
    lookups are ZapItem's own.
    """

    def __init__(self, card, neighborhood):
        # ZapItem's lookups reach the search through a page
        self._zap_page = SimpleNamespace(zap_search=neighborhood,
                                         business_type=neighborhood.business_type)
        self._db_manager = neighborhood._db_manager
        listing = card["listing"]
        self._listing_data = listing
        is_sale = neighborhood.business_type == "SALE"
        # A home for sale and for rent is two listings here, as on ZAP
        self.listing_id = f"loft-{card_key(card)}" + ("" if is_sale else "-aluguel")
        self.source = SOURCE
        self.duplicate_of = None
        self.listing_date = self.get_date("createdAt")
        self.updated_at = self.get_date("updatedAt") or self.listing_date
        self.new_listing = None
        self.unit_type = neighborhood.unit_type_family
        self.bedrooms = int(listing["bedrooms"])
        self.bathrooms = int(listing.get("restrooms") or 0)
        self.vacancies = int(listing.get("parkingSpots") or 0)
        self.floor = listing.get("floor") if isinstance(listing.get("floor"), int) else None
        self.construction_year = None
        self.total_area_m2 = float(listing["area"])
        assert 0 < self.total_area_m2 <= 1000, "Area must be between 0 and 1000"
        self.business_type = neighborhood.business_type
        self.country = "Brasil"
        self.state = STATE_ACRONYMS.get(neighborhood.state, neighborhood.state)
        self.city = neighborhood.city
        self.neighborhood = neighborhood.neighborhood
        self.zip_code = None
        address = listing.get("address") or {}
        # Street name only: Loft does not show the number
        self.street_address = (address.get("streetName") or "").strip()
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
        price = card_price(card, self.business_type)
        assert price, "Listing has no price"
        self.price = price
        self.condo_fee = int(listing.get("complexFee") or 0)
        self.price_per_area = self.calculate_price_per_area()
        self.description = self.get_listing_title()
        self.url = f"{SITE}/imovel/{listing['id']}"
        self.link = self.create_html_link()
        photo = listing.get("image") or (listing.get("photos") or [None])[0]
        self.photo_url = PHOTO_URL.format(id=listing["id"], file=photo) if photo else None
        self.advertizer = listing.get("agencyName") or "Loft"
        self.primary_phone = None
        self.recent_account = False
        self.account_is_unlicensed = False
        self.is_remodeled = False

    def get_date(self, field):
        value = self._listing_data.get(field)
        if not value:
            return None
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).date()
        except ValueError:
            return None

    def get_listing_title(self):
        kind = "Casa" if self.unit_type == "HOME" else "Apartamento"
        rooms = f"{self.bedrooms} quarto{'s' if self.bedrooms != 1 else ''}"
        place = self.street_address or self.neighborhood
        return f"{kind} com {rooms} e {self.total_area_m2:.0f} m² em {place}"

    def get_longitude_latitude(self):
        """Loft's point, with the same small noise as ZAP's"""
        point = self._listing_data.get("_geoloc") or {}
        latitude = float(point.get("lat") or np.nan)
        longitude = float(point.get("lng") or np.nan)
        self._point = (latitude, longitude)
        if np.isnan(latitude) or np.isnan(longitude):
            self.precision = "approximate"
            return latitude, longitude
        self.precision = "exact"
        return (latitude + np.random.random() / 10000,
                longitude + np.random.random() / 10000)
