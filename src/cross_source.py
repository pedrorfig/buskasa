"""
What the sources after ZAP share: comparing names, and linking a listing to
its twin already held from another source, so a home on several portals is
shown once.

A pair needs the same bedrooms, area within 2%, price within 3% and the two
points within 150 m. Each listing is the twin of at most one other, and the
closest pairs are taken first. The match is strict on purpose: a home shown
twice is a nuisance, a home hidden is lost. ZAP's map points are often a
block off, hence the distance.
"""
import logging
import math
import unicodedata

import pandas as pd
from sqlalchemy import text

logger = logging.getLogger(__name__)

TWIN_AREA_TOLERANCE = 0.02
TWIN_PRICE_TOLERANCE = 0.03
TWIN_MAX_METRES = 150
PORTAL_NAMES = {"zap": "ZAP", "quintoandar": "QuintoAndar", "loft": "Loft"}


def normalise(name):
    """Lower case, no accents, no spaces: how names are compared"""
    name = unicodedata.normalize("NFKD", (name or "").casefold())
    return "".join(c for c in name if not unicodedata.combining(c) and not c.isspace())


def metres_between(lat_a, lon_a, lat_b, lon_b):
    """Distance in metres, accurate enough at city scale"""
    dy = (lat_a - lat_b) * 111_320
    dx = (lon_a - lon_b) * 111_320 * math.cos(math.radians(lat_a))
    return math.hypot(dx, dy)


def match_twins(listings, held):
    """
    The twin among `held` of each of `listings`, or None, in the listings'
    order. Each held listing is the twin of at most one listing and the other
    way round: the closest pairs are taken first, by area gap, then price
    gap, then distance, then ids.

    Args:
        listings (pd.DataFrame): Listings of the source being saved
        held (pd.DataFrame): Active listings of the other sources, same search
    """
    pairs = []
    for position, listing in enumerate(listings.itertuples()):
        lat, lon = listing.latitude, listing.longitude
        if pd.isna(lat) or pd.isna(lon):
            continue
        area, price = float(listing.total_area_m2), float(listing.price)
        candidates = held[
            (held.bedrooms == listing.bedrooms)
            & ((held.total_area_m2.astype(float) - area).abs() <= TWIN_AREA_TOLERANCE * area)
            & ((held.price.astype(float) - price).abs() <= TWIN_PRICE_TOLERANCE * price)
        ]
        for other in candidates.itertuples():
            distance = metres_between(lat, lon, float(other.latitude), float(other.longitude))
            if distance <= TWIN_MAX_METRES:
                pairs.append((
                    abs(float(other.total_area_m2) - area) / area,
                    abs(float(other.price) - price) / price,
                    distance, other.listing_id, listing.listing_id, position,
                ))
    twins = [None] * len(listings)
    claimed = set()
    for *_, other_id, _, position in sorted(pairs):
        if twins[position] is None and other_id not in claimed:
            twins[position] = other_id
            claimed.add(other_id)
    return twins


class SecondarySource:
    """
    Mixin for a ZapNeighborhood subclass that reads another portal. Its
    listings are linked to their twins among TWIN_SOURCES, and the app then
    shows only the twin, with a link to this portal.
    """

    SOURCE = None
    # The sources whose listings this one's are matched against
    TWIN_SOURCES = ("zap",)

    def remove_duplicated_listings(self):
        """
        These portals list each home once and give no street number, so the
        ZAP rule (same street, area, bedrooms) would merge different flats of
        the same building. Nothing to do here.
        """

    def mark_cross_source_duplicates(self):
        """Record in duplicate_of each listing's twin from TWIN_SOURCES, if any"""
        listings = self.listings_to_add
        if listings.empty:
            return
        with self._db_manager.get_connection() as conn:
            held = pd.read_sql(
                text(
                    """
                    SELECT listing_id, bedrooms, total_area_m2, price, latitude, longitude
                    FROM fact_listings
                    WHERE is_active AND source = ANY(:sources)
                    -- A twin of a twin points at the home shown
                    AND duplicate_of IS NULL
                    AND city = :city AND neighborhood = :neighborhood
                    AND business_type = :business_type
                    AND unit_type = ANY(:unit_types)
                    AND latitude IS NOT NULL
                    """
                ),
                conn,
                params={
                    "sources": list(self.TWIN_SOURCES), "city": self.city,
                    "neighborhood": self.neighborhood, "business_type": self.business_type,
                    "unit_types": self.unit_types,
                },
            )
        twins = match_twins(listings, held)
        self.listings_to_add = listings.assign(duplicate_of=twins)
        self.n_twins = sum(t is not None for t in twins)
        portal = PORTAL_NAMES.get(self.SOURCE, self.SOURCE)
        logger.info(f"\t{self.n_twins} of {len(twins)} {portal} listings are also on "
                    + " or ".join(PORTAL_NAMES.get(s, s) for s in self.TWIN_SOURCES))
