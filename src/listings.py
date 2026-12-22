"""
The deals Buskasa shows for a city and business type: active listings in
their neighbourhood's cheapest quarter by R$/m², with what the cards and
filters need. Read by the app (cached) and by the email alerts.
"""
import pandas as pd

from src import negotiation
from src.unit_types import UNIT_TYPE_FAMILIES


def deals(conn, business_type, city):
    """The deals of a city and business type, indexed by listing id"""
    listings = pd.read_sql(
        """
        -- Median R$/m² of every active listing of the same kind (home or
        -- apartment) in the neighbourhood, not only the ones shown
        WITH medians AS (
            SELECT
                neighborhood,
                unit_type = ANY(%(homes)s) AS is_home,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY price_per_area)
                    AS neighborhood_median_price_per_area
            FROM fact_listings
            WHERE is_active
            AND business_type = %(business_type)s
            AND city = %(city)s
            -- A home on two portals counts once
            AND duplicate_of IS NULL
            GROUP BY 1, 2
        ),
        -- The same home on another portal, for a second link on the card.
        -- Read once from the few rows with a twin (a partial index), not
        -- looked up per listing
        twins AS (
            SELECT DISTINCT ON (duplicate_of) duplicate_of, url AS twin_url,
                source AS twin_source, price AS twin_price
            FROM fact_listings
            WHERE duplicate_of IS NOT NULL AND is_active
            ORDER BY duplicate_of, price
        ),
        -- Every other portal the home is on, for the portal filter
        twin_portals AS (
            SELECT duplicate_of, array_agg(DISTINCT source) AS twin_sources
            FROM fact_listings
            WHERE duplicate_of IS NOT NULL AND is_active
            GROUP BY duplicate_of
        ),
        -- The highest price each listing was seen at, for those whose
        -- price has changed (see the negotiation filter)
        price_history AS (
            SELECT listing_id, max(price) AS highest_price
            FROM fact_listing_prices
            GROUP BY listing_id
            HAVING count(*) > 1
        )
        SELECT
            l.listing_id, l.city, l.neighborhood, l.location_type, l.unit_type,
            l.bedrooms, l.total_area_m2, l.price, l.condo_fee, l.price_per_area,
            l.green_density_grouped, l.n_nearby_bus_lanes_grouped, l.is_remodeled,
            l.latitude, l.longitude, l.link, l.url, l.photo_url, l.source,
            l.street_address, l.street_number, l.street_number_is_estimated, l.zip_code,
            m.neighborhood_median_price_per_area, tw.twin_url, tw.twin_source,
            tw.twin_price, tp.twin_sources, l.listing_date, l.first_seen_at, l.n_ads, l.highest_ad_price,
            ph.highest_price, r.gap_pct AS registry_gap_pct, r.level AS registry_level
        FROM fact_listings l
        LEFT JOIN medians m
            ON m.neighborhood = l.neighborhood
            AND m.is_home = (l.unit_type = ANY(%(homes)s))
        LEFT JOIN twins tw ON tw.duplicate_of = l.listing_id
        LEFT JOIN twin_portals tp ON tp.duplicate_of = l.listing_id
        LEFT JOIN price_history ph ON ph.listing_id = l.listing_id
        LEFT JOIN fact_listing_registry r ON r.listing_id = l.listing_id
        WHERE l.price_per_area_in_first_quartile = True
        AND l.is_active
        -- Ads without a price, or priced far from their neighbours,
        -- are not deals (see transform.flag_price_outliers)
        AND l.price > 0
        AND NOT l.is_price_outlier
        AND l.business_type = %(business_type)s
        AND l.city = %(city)s
        -- A listing also held from another portal shows as that one,
        -- while that one is online
        AND NOT EXISTS (
            SELECT 1 FROM fact_listings d
            WHERE d.listing_id = l.duplicate_of AND d.is_active
        )
        -- Listings a report showed to be fraud or wrong stay hidden
        AND NOT EXISTS (
            SELECT 1 FROM listing_reports r
            WHERE r.listing_id = l.listing_id AND r.status = 'confirmed'
        )
        AND l.unit_type not in ('BUILDING', 'BUSINESS', 'COMMERCIAL_BUILDING', 'COMMERCIAL_PROPERTY', 'FARM', 'RESIDENTIAL_ALLOTMENT_LAND', 'OFFICE', 'SHED_DEPOSIT_WAREHOUSE')
        """,
        con=conn,
        index_col="listing_id",
        params={
            "business_type": business_type,
            "city": city,
            "homes": list(UNIT_TYPE_FAMILIES["HOME"]),
        },
    )
    # Every portal the home is on: its own ad's, then its twins'
    listings["portals"] = [
        [source, *sorted(set(twins) - {source})] if isinstance(twins, (list, tuple))
        else [source]
        for source, twins in zip(listings["source"], listings["twin_sources"])
    ]
    listings = listings.drop(columns="twin_sources")
    # How far below its neighbourhood's median R$/m² each listing is, in %
    listings["below_median_pct"] = (
        (1 - listings["price_per_area"] / listings["neighborhood_median_price_per_area"]) * 100
    ).round()

    # How much room each seems to leave for negotiation
    listings = listings.join(negotiation.assess(listings, business_type))

    return listings
