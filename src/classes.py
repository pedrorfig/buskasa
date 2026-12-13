import logging
import os
import random
import re
from datetime import datetime, timedelta, timezone
from typing import Generator, Optional, Dict, Any
import time

import backoff
import cloudscraper

import numpy as np
import pandas as pd
import requests as r
import urllib3

from sqlalchemy import text

import src.extract as extract
import src.transform as transform

from src.database import (
    bulk_ops,
    content_hash,
    data_cache,
    dataframe_to_records,
    db_manager,
    insert_ignoring_duplicates,
    upsert_listings,
)

# Configure logging
logging.basicConfig(
    format="%(asctime)s %(name)-12s %(levelname)-8s %(message)s", level=logging.INFO
)
# Create logger object
logger = logging.getLogger(__name__)

urllib3.disable_warnings()

# Highest street number considered real; larger ones are placeholders
MAX_STREET_NUMBER = 15000

# The search API refuses to page past from + size = 1500
API_RESULT_CAP = 1500
# Price bands narrower than this are not split any further (R$)
MIN_PRICE_BAND_WIDTH = 100
# ZAP's Cloudflare answers HTTP 429 after about 150 requests in a minute, so
# page requests are spaced to stay well under that (about 100 a minute)
MIN_SECONDS_BETWEEN_REQUESTS = 0.6
# How long to wait before asking again once rate limited
RATE_LIMIT_WAIT_SECONDS = 60

# Point the search API is given as the user's location. It seems to be
# required; each city sets its own in config/searches.yaml. This is the one
# every search used before, in São Paulo.
DEFAULT_ADDRESS_POINT = (-23.563579, -46.691607)

# How far beyond the quartiles (in interquartile ranges, on a log scale) a
# price per m² is an outlier
OUTLIER_IQR_MULTIPLIER = 1.5

# Listing columns that differ on every scrape even when the listing did not
# change: coordinates get random noise, estimated street numbers are random,
# and the flags depend on today's date. They are set when the row is first
# inserted, and are neither hashed nor overwritten afterwards.
VOLATILE_LISTING_COLUMNS = (
    "latitude",
    "longitude",
    # Derived from the coordinates; hashing it would rewrite every row once
    # now that it is actually set
    "precision",
    "street_number",
    # Goes with street_number, which it describes
    "street_number_is_estimated",
    "address",
    "new_listing",
    "recent_account",
)

# Listing columns left out of the hash but filled in on rows that lack them,
# so adding one does not rewrite every listing: the photo for the app's cards
BACKFILLED_LISTING_COLUMNS = ("photo_url",)

# ZAP sends photo URLs as templates; this fills them in at card size
PHOTO_TEMPLATE_VALUES = {
    "{action}": "crop",
    "{width}": "360",
    "{height}": "240",
    "{description}": "foto",
}





class RateLimitedError(Exception):
    """
    ZAP's Cloudflare answered HTTP 429: too many requests in a short time.
    Unlike a block, this lifts after a short wait.
    """


_last_request_at = 0.0


def wait_for_request_slot():
    """
    Sleep as needed so that requests to ZAP are at least
    MIN_SECONDS_BETWEEN_REQUESTS apart. The limit applies to the machine's IP
    address, so it is shared by every search in the process.
    """
    global _last_request_at
    wait = _last_request_at + MIN_SECONDS_BETWEEN_REQUESTS - time.monotonic()
    if wait > 0:
        time.sleep(wait)
    _last_request_at = time.monotonic()


class ScraperBlockedError(Exception):
    """
    Cloudflare refused the request (its "Attention Required" page). The block
    is tied to the machine's IP address, so retrying from the same machine is
    pointless; the workflow retries from a fresh one instead.
    """


class ZapNeighborhood:
    """
    Object containing attributes for a search query on a complete neighborhood
    """

    # The portal the listings come from (fact_listings.source). Each source
    # only deactivates its own listings.
    SOURCE = "zap"

    def __init__(
        self,
        state: str,
        city: str,
        neighborhood: str,
        unit_type: str,
        unit_type_v3: str,
        unit_subtype: str,
        business_type: str,
        max_price: int,
        min_price: int,
        min_area: int,
        session_number: int,
        address_point: Optional[tuple] = None,
    ):
        # Use the shared database manager instead of creating individual engines
        self._db_manager = db_manager
        # Define filters used on the search
        self.state = state
        self.city = city
        self.neighborhood = neighborhood
        self.business_type = business_type
        self.unit_type = unit_type
        self.unit_type_v3 = unit_type_v3
        # Flats, penthouses... come back from an APARTMENT search and are
        # compared and deactivated together with the apartments
        self.unit_types = extract.get_unit_type_family(unit_type)
        self.unit_subtype = unit_subtype
        self.usage_type = "RESIDENTIAL"
        self.max_price = max_price
        self.min_price = min_price
        self.min_area = min_area
        self.session_number = session_number
        self.address_point = tuple(address_point or DEFAULT_ADDRESS_POINT)
        # The API rejects anything above 30 with
        # "Size is above acceptable limit" (HTTP 400)
        self.number_of_listings_per_page = 30

        # Placeholder to save results from pages
        self.zap_pages = []
        # Save all listings from search to check if any was deleted on the web,
        # so it is also deleted on the DB
        self.all_listing_from_search = []
        # Set when the API refuses to paginate any further, meaning the search
        # only saw part of the matching listings
        self.search_was_truncated = False
        # Counts for the run summary
        self.n_saved = 0
        self.n_written = 0
        self.n_deactivated = 0
        # Placeholder for retrieving records on the DB
        self.existing_zip_codes = pd.DataFrame()
        self.listing_ids_to_remove = []
        self.existing_image_analysis = pd.DataFrame()
        self.existing_traffic_analysis = pd.DataFrame()
        # Placeholder for saving records that aren't currently on the DB
        self.zip_codes_to_add = pd.DataFrame()
        self.listings_to_add = pd.DataFrame()
        self.image_analysis_to_add = pd.DataFrame()
        self.traffic_analysis_to_add = pd.DataFrame()
        self.session = self.create_scraper_session()



    def create_scraper_session(self):
        """
        Create a scraper session
        """

        session = cloudscraper.create_scraper(
            browser={"browser": "chrome", "platform": "windows", "mobile": False},
            sess=r.Session(),
        )
        # Ignore HTTP_PROXY/HTTPS_PROXY from the environment so the proxy is
        # only ever the one selected explicitly via ZAP_PROXY_URL in get_page
        session.trust_env = False
        return session

    def fetch_pages(self):
        """
        Fetch every page of the search, without parsing the listings.

        The API only pages through the first API_RESULT_CAP results, so a
        price range holding more listings than that is split in two halves,
        recursively, until each half fits. Only a band that cannot be split
        any further leaves the search truncated.

        Returns:
            list of ZapPage: Pages with their raw listings, cheapest band first
        """
        bands = [(self.min_price, self.max_price)]
        pages = []
        while bands:
            low, high = bands.pop(0)
            band_pages, capped = self.fetch_price_band(low, high)
            if capped and high - low > MIN_PRICE_BAND_WIDTH:
                middle = (low + high) // 2
                logger.info(
                    f"\tMore than {API_RESULT_CAP} listings between R${low} and "
                    f"R${high}: splitting at R${middle}"
                )
                bands[0:0] = [(low, middle), (middle + 1, high)]
                continue
            if capped:
                self.search_was_truncated = True
            pages.extend(band_pages)
        return pages

    def fetch_price_band(self, low, high):
        """
        Fetch the pages of one price band.

        Returns:
            tuple: The pages fetched, and whether the band holds more listings
            than the API pages through (its pages are then incomplete)
        """
        pages = []
        page_number = 0
        while True:
            logger.info(
                f"\tGetting page {page_number} on {self.neighborhood} "
                f"(R${low} to R${high})"
            )
            zap_page = ZapPage(page_number, self, min_price=low, max_price=high)
            zap_page.get_page()
            if zap_page.hit_pagination_cap:
                return pages, True
            zap_page.get_listings()
            pages.append(zap_page)
            # Read the total on the first page when the API gives one, so an
            # oversized band is split before paging through all of it
            if page_number == 0:
                total = zap_page.get_total_count()
                if total is not None and total > API_RESULT_CAP:
                    return pages, True
            if zap_page.check_if_search_ended():
                return pages, False
            page_number += 1

    def concat_zip_codes(self):
        """
        Concatenate zip codes from all pages searched
        """
        zip_codes = self.zip_codes_to_add
        if self.zap_pages:
            for zap_page in self.zap_pages:
                zap_page.convert_zap_page_zip_code_to_df()
                zip_codes = pd.concat([zip_codes, zap_page.zip_code_df])
            zip_codes = zip_codes.drop_duplicates()
            self.zip_codes_to_add = zip_codes

    def concat_listings(self):
        """
        Concatenate listings from all pages searched
        """
        listings = pd.DataFrame()
        for zap_page in self.zap_pages:
            zap_page.convert_zap_page_listing_to_df()
            listings = pd.concat([listings, zap_page.zap_page_listings])
        listings = listings.drop_duplicates(subset="listing_id")
        logger.info(f"Found {listings.shape[0]} listings")
        self.listings_to_add = listings

    def append_zap_page(self, zap_page):
        """
        Append ZapPage object to other ZapPage objects in a ZapSearch
        Args:
            zap_page:
        """
        self.zap_pages.append(zap_page)

    def remove_fraudsters(self):
        """
        Remove possible fraudsters from house listings
        Args:
            search_results:

        Returns:

        """
        listings = self.listings_to_add
        # Listing users known to be fraudsters
        known_fraudsters = [
            "Camila Damaceno Bispo",
            "Lucas Antônio",
            "Imóveis São Caetano",
            "São Caetano Imóveis",
            "Alex Matheus  Moura",
            "Claudia Cristina Ribeiro de Almeida",
        ]
        listings_from_known_fraudsters = pd.Series()
        listings_with_total_area_typos = pd.Series()
        listings_with_unlicensed_accounts = pd.Series()
        listings_with_inconsistent_areas_and_numbers_of_bedrooms = pd.Series()

        if not listings.empty:
            # Known fraudster
            listings_from_known_fraudsters = listings[
                listings["advertizer"].isin(known_fraudsters)
            ]["listing_id"]
            logger.info(f"\tFound {len(listings_from_known_fraudsters)} known fraudster listings")
            # Total area typos
            listings_with_total_area_typos = listings[listings["total_area_m2"] >= 700][
                "listing_id"
            ]
            logger.info(f"\tFound {len(listings_with_total_area_typos)} listings with total area typos")
            # Listings that don't have a complete account
            listings_with_unlicensed_accounts = listings[
                listings["account_is_unlicensed"]
            ]["listing_id"]
            logger.info(f"\tFound {len(listings_with_unlicensed_accounts)} listings with unlicensed accounts")
            # Listings with inconsistent areas and numbers of bedrooms
            listings_with_inconsistent_areas_and_numbers_of_bedrooms = listings[
                (listings["total_area_m2"] >= 150)
                & (listings["bedrooms"] <= 1)
            ]["listing_id"]
            logger.info(f"\tFound {len(listings_with_inconsistent_areas_and_numbers_of_bedrooms)} listings with inconsistent areas and numbers of bedrooms")
            # Populating series of listings to be removed
            listing_ids_to_remove = pd.concat(
                [
                    listings_from_known_fraudsters,
                    listings_with_total_area_typos,
                    listings_with_unlicensed_accounts,
                    listings_with_inconsistent_areas_and_numbers_of_bedrooms,
                ]
            )
            self.listing_ids_to_remove = listing_ids_to_remove.to_list()
            # Remove listings
            cleaned_listings = listings.loc[
                ~listings["listing_id"].isin(listing_ids_to_remove), :
            ]
            logger.info(f"\tRemoved {len(listing_ids_to_remove)} fraudster listings")
            self.listings_to_add = cleaned_listings

    def calculate_price_per_area_first_quartile(self):
        """Calculate price per area first quartile with optimized database access"""
        with self._db_manager.get_connection() as conn:
            filter_conditions = {
                "neighborhood": self.neighborhood,
                "city": self.city,
                "business_type": self.business_type,
                "min_area": self.min_area,
                "min_price": self.min_price,
                "max_price": self.max_price,
                "unit_types": self.unit_types,
            }
            # Only select necessary columns for quartile calculation
            listingd_on_db_sql_statement = """
            SELECT price_per_area
                    from fact_listings
            WHERE
                    city = %(city)s and
                    neighborhood = %(neighborhood)s and
                    business_type = %(business_type)s and
                    unit_type = ANY(%(unit_types)s) and
                    is_active
            """
            listings_on_db = pd.read_sql(
                listingd_on_db_sql_statement, con=conn, params=filter_conditions
            )
        if (not self.listings_to_add.empty) and (not listings_on_db.empty):
            all_listings = pd.concat([self.listings_to_add, listings_on_db])
        elif not self.listings_to_add.empty:
            all_listings = self.listings_to_add
        elif not listings_on_db.empty:
            all_listings = listings_on_db
        else:
            return "No listings to add"
        # Calculate first quartile on price per area
        q_low = all_listings["price_per_area"].quantile(0.25)
        self.neighborhood_price_per_area_first_quartile = q_low
        if not self.listings_to_add.empty:
            self.listings_to_add["price_per_area_in_first_quartile"] = (
                self.listings_to_add["price_per_area"] <= q_low
            )

    def remove_outliers(self):
        """
        Removing outlier on assigned feature with optimized database access

        Args:
            feature:
            data_with_outliers:
        """
        # Nothing scraped (or nothing parsed): there is nothing to clean
        if self.listings_to_add.empty:
            return "No listings to clean"
        with self._db_manager.get_connection() as conn:
            filter_conditions = {
                "neighborhood": self.neighborhood,
                "city": self.city,
                "business_type": self.business_type,
                "min_area": self.min_area,
                "min_price": self.min_price,
                "max_price": self.max_price,
                "unit_types": self.unit_types,
            }
            # Only select price_per_area for outlier detection
            listings_on_db_sql_statement = """
                SELECT price_per_area
                    from fact_listings
                WHERE
                    city = %(city)s and
                    neighborhood = %(neighborhood)s and
                    business_type = %(business_type)s and
                    unit_type = ANY(%(unit_types)s) and
                    price >= %(min_price)s and
                    price <= %(max_price)s and
                    total_area_m2 >= %(min_area)s and
                    is_active
                """
            listings_on_db = pd.read_sql(
                listings_on_db_sql_statement, con=conn, params=filter_conditions
            )
        search_listings = self.listings_to_add

        if search_listings.empty and listings_on_db.empty:
            all_listings = pd.DataFrame()
        elif search_listings.empty:
            all_listings = listings_on_db
        elif listings_on_db.empty:
            all_listings = search_listings
        else:
            all_listings = pd.concat([listings_on_db, search_listings])

        if all_listings.shape[0] >= 4:
            threshold_low, threshold_high = price_per_area_fences(
                all_listings["price_per_area"]
            )
            outlier_listings = search_listings[
                (search_listings["price_per_area"] > threshold_high)
                | (search_listings["price_per_area"] < threshold_low)
                | ~(search_listings["price_per_area"] > 0)
            ]["listing_id"]
            # Removing price_per_area outlier listings
            cleaned_listings = search_listings.loc[
                ~search_listings["listing_id"].isin(outlier_listings), :
            ]
            self.listings_to_add = cleaned_listings
            # Saving listings removed
            listing_ids_to_remove = self.listing_ids_to_remove
            listing_ids_to_remove.extend(outlier_listings.to_list())
            logger.info(f"\tRemoved {len(outlier_listings)} outliers")
        else:
            self.listings_to_add = search_listings
        return "Outliers removed"

    def remove_duplicated_listings(self):
        """
        Remove listings that are already on the DB
        """
        listings = self.listings_to_add
        try:
            # An estimated street number is random, so two ads of the same
            # home would get different ones: compare those without a number
            number_key = listings["street_number"].where(
                ~listings["street_number_is_estimated"].fillna(False).astype(bool)
            )
            deduplucated_listings = (
                listings.assign(_number_key=number_key)
                # Cheapest first; among equal prices the lowest id, so the
                # same ad is kept every run whatever order ZAP returns them in
                .sort_values(["price", "listing_id"], kind="stable")
                # Bathrooms are left out: agencies count them differently
                # for the same home (one ad says 1, another 3)
                .drop_duplicates(
                    subset=[
                        "bedrooms",
                        "total_area_m2",
                        "street_address",
                        "_number_key",
                        "floor",
                    ],
                    keep="first",
                )
                .drop(columns="_number_key")
            )
            self.listings_to_add = deduplucated_listings
            logger.info(
                f"\tRemoved {listings.shape[0] - deduplucated_listings.shape[0]} duplicated listings"
            )
        except KeyError:
            logger.info("\t\tNo listings to deduplicate")

    def remove_stale_listings(self):
        """
        Deactivate listings that are on the DB but that this search no longer
        keeps, because they are gone from the website or were filtered out as
        junk. They are marked inactive rather than deleted, which writes far
        less; etl.py purges long-inactive rows at the end of the run.

        Must run after the search has finished, so that a failed scrape leaves
        the existing rows untouched instead of wiping them.
        """
        logger.info("\tRemoving stale listings")
        # Listings past the pagination cap were never seen by this search, so
        # missing rows cannot be told apart from listings that are still online
        if self.search_was_truncated:
            logger.info(
                "\t\tSkipped: the search was truncated by the API pagination cap"
            )
            return
        listings_to_keep = (
            self.listings_to_add["listing_id"].tolist()
            if not self.listings_to_add.empty
            else []
        )
        # An empty search would match every row, so never delete on one
        if not listings_to_keep:
            logger.info("\t\tSkipped: the search returned no listings")
            return
        with self._db_manager.get_transaction() as conn:
            result = conn.execute(
                text(
                    """
                    UPDATE fact_listings
                    SET is_active = false, deactivated_at = now()
                    WHERE
                        is_active
                        and neighborhood ilike :neighborhood
                        and business_type ilike :business_type
                        and city ilike :city
                        and unit_type = ANY(:unit_types)
                        and source = :source
                        and listing_id <> ALL(:listings_to_keep)
                    """
                ),
                {
                    "source": self.SOURCE,
                    "neighborhood": self.neighborhood,
                    "business_type": self.business_type,
                    "city": self.city,
                    "unit_types": self.unit_types,
                    "listings_to_keep": listings_to_keep,
                },
            )
            self.n_deactivated = result.rowcount
            logger.info(f"\t\tDeactivated {result.rowcount} stale listings")
        return

    def get_request_headers(self):
        """

        Returns:

        """
        headers = {
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9,pt-BR;q=0.8,pt;q=0.7",
            "Authorization": "Bearer undefined",
            "Connection": "keep-alive",
            "DNT": "1",
            "Origin": "https://www.zapimoveis.com.br",
            "Referer": "https://www.zapimoveis.com.br/",
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-site",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/116.0.0.0 Safari/537.36",
            # "X-DeviceId": "0d645541-36ea-45b4-9c59-deb2d736595c",
            "sec-ch-ua": '"Chromium";v="116", "Not)A;Brand";v="24", "Google Chrome";v="116"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": '"Windows"',
            "x-domain": ".zapimoveis.com.br",
        }

        return headers

    def save_zip_codes_to_db(self):
        """Save new zip codes to the database, skipping any already there"""
        logger.info("\tSaving zip codes to database")
        zip_to_add = self.zip_codes_to_add
        # Only new zip codes will be added
        zip_to_add = zip_to_add[~zip_to_add.index.isin(self.existing_zip_codes.index)]
        if zip_to_add.empty:
            return
        zip_to_add = zip_to_add[~zip_to_add.index.duplicated()]
        records = dataframe_to_records(
            zip_to_add.rename_axis("zip_code").reset_index()[["zip_code", "complement"]]
        )
        with self._db_manager.get_transaction() as conn:
            insert_ignoring_duplicates(conn, "dim_zip_code", records, ["zip_code"])
        # Keep the cached zip codes current for the rest of the run
        cached = data_cache.get("all_zip_codes")
        if cached is not None:
            data_cache.set(
                "all_zip_codes", pd.concat([cached, zip_to_add[["complement"]]]), ttl=7200
            )

    def save_traffic_analysis_to_db(self):
        """Save new traffic analysis cells, skipping cells already stored"""
        logger.info("\tSaving traffic analysis to database")
        rows = self.traffic_analysis_to_add
        if rows.empty:
            return
        with self._db_manager.get_transaction() as conn:
            inserted = insert_ignoring_duplicates(
                conn, "fact_traffic_analysis", dataframe_to_records(rows), ["min_lat", "min_lon"]
            )
        logger.info(f"\t\tSaved {inserted} traffic analysis cells")
        bulk_ops.add_to_cached_analysis("traffic_analysis", rows)

    def save_image_analysis_to_db(self):
        """Save new image analysis cells, skipping cells already stored"""
        logger.info("\tSaving image analysis to database")
        rows = self.image_analysis_to_add
        if rows.empty:
            return
        with self._db_manager.get_transaction() as conn:
            inserted = insert_ignoring_duplicates(
                conn, "fact_image_analysis", dataframe_to_records(rows), ["min_lat", "min_lon"]
            )
        logger.info(f"\t\tSaved {inserted} image analysis cells")
        bulk_ops.add_to_cached_analysis("image_analysis", rows)

    def save_listings_to_db(self):
        """
        Upsert the listings: insert new ones, and rewrite an existing row only
        when its content changed. Unchanged listings cost no writes.
        """
        logger.info("\tSaving records to database")
        if self.listings_to_add.empty:
            return
        records = dataframe_to_records(self.listings_to_add)
        hashed_columns = [
            column for column in self.listings_to_add.columns
            if column not in ("listing_id", *VOLATILE_LISTING_COLUMNS,
                              *BACKFILLED_LISTING_COLUMNS)
        ]
        for record in records:
            record["content_hash"] = content_hash(record, hashed_columns)
        backfilled = [c for c in BACKFILLED_LISTING_COLUMNS if c in self.listings_to_add.columns]
        with self._db_manager.get_transaction() as conn:
            written = upsert_listings(conn, records, hashed_columns, backfilled)
        self.n_saved, self.n_written = len(records), written
        logger.info(
            f"Saved {len(records)} listings to the DB: {written} new or changed, "
            f"{len(records) - written} unchanged"
        )

    def get_existing_zip_codes(self):
        """
        Read db table with optimized database access and caching
        Returns:

        """
        logger.info("\tGetting existing zip codes")
        # Use bulk operations with caching for better performance
        self.existing_zip_codes = bulk_ops.bulk_get_zip_codes()

    def get_image_analysis(self):
        """
        Read image analysis db table with optimized database access and caching
        Returns:

        """
        logger.info("\tGetting image analysis")
        # Use bulk operations to get both image and traffic analysis in one call
        analysis_data = bulk_ops.bulk_get_analysis_data()
        self.existing_image_analysis = analysis_data["image_analysis"]

    def get_traffic_analysis(self):
        """
        Read traffic analysis db table with optimized database access and caching
        Returns:

        """
        logger.info("\tGetting traffic analysis")
        # Use bulk operations to get both image and traffic analysis in one call
        analysis_data = bulk_ops.bulk_get_analysis_data()
        self.existing_traffic_analysis = analysis_data["traffic_analysis"]

    def close_engine(self):
        """Close database connections - now handled by DatabaseManager"""
        # The DatabaseManager handles connection pooling and cleanup
        # Individual instances no longer need to dispose engines
        pass


class ZapPage:
    """
    Zap Imoveis page object
    """

    def __init__(self, page_number, zap_search, min_price=None, max_price=None):

        self.page_number = page_number
        self.zap_search = zap_search
        self.business_type = zap_search.business_type
        self.state = zap_search.state
        self.city = zap_search.city
        self.neighborhood = zap_search.neighborhood
        self.usage_type = zap_search.usage_type
        self.unit_type = zap_search.unit_type
        self.unit_subtype = zap_search.unit_subtype
        self.unit_type_v3 = zap_search.unit_type_v3
        self.min_area = zap_search.min_area
        # A page can cover only part of the search's price range, see
        # ZapNeighborhood.fetch_pages
        self.min_price = zap_search.min_price if min_price is None else min_price
        self.max_price = zap_search.max_price if max_price is None else max_price
        self.page_data = {}
        # Set when the API refuses to page this far
        self.hit_pagination_cap = False
        self.zip_code_to_add = {}
        self.zap_items_to_add = []
        self.listings_to_check = []
        self.zap_page_listings = None
        self.existing_listing_ids_in_db = None
        self.existing_zip_codes = None
        self.listings = []

    @backoff.on_exception(
        backoff.constant,
        RateLimitedError,
        interval=RATE_LIMIT_WAIT_SECONDS,
        jitter=None,
        max_tries=5,
    )
    @backoff.on_exception(
        backoff.expo,
        (r.exceptions.RequestException, r.exceptions.JSONDecodeError),
        max_tries=8,
    )
    def get_page(self):
        """
        Get results from a house search at Zap Imoveis

        Returns:

        """
        number_of_listings_per_page = self.zap_search.number_of_listings_per_page
        initial_listing = number_of_listings_per_page * self.page_number

        headers = self.zap_search.get_request_headers()

        # proxies = {
        #     "http": f"http://scraperapi.session_number={self.zap_search.session_number}.keep_headers=true:{os.getenv('SCRAPER_APIKEY')}@proxy-server.scraperapi.com:8001"
        # }

        # proxies = {
        #     "https": f"https://user-{os.getenv('OX_USERNAME')}-country-US:{os.getenv('OX_PASSWORD')}@{os.getenv('OX_PROXY')}"
        # }

        params = {
            "user": "a521d36e-4582-4b70-8162-41d661323a54",
            "portal": "ZAP",
            "categoryPage": "RESULT",
            "developmentsSize": "0",
            "superPremiumSize": "0",
            "business": self.business_type,
            "parentId": "null",
            "listingType": "USED",
            "priceMin": self.min_price,
            "priceMax": self.max_price,
            "unitTypesV3": self.unit_type_v3,
            "unitTypes": self.unit_type,
            "unitSubTypes": self.unit_subtype,
            "addressCity": self.city,
            "addressState": self.state,
            "addressNeighborhood": self.neighborhood,
            "usableAreasMin": self.min_area,
            "page": "1",
            "from": initial_listing,
            "size": number_of_listings_per_page,
            "usageTypes": self.usage_type,
            "levels": "NEIGHBORHOOD",
            "addressPointLat": str(self.zap_search.address_point[0]),
            "addressPointLon": str(self.zap_search.address_point[1]),
            "__zt": "mtc:deduplication2023",
        }

        # Only route through a proxy when one is configured. Hardcoding it meant
        # that once the proxy went offline every request failed with an SSL EOF.
        proxy_url = os.getenv("ZAP_PROXY_URL")
        proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else {}

        wait_for_request_slot()
        response = self.zap_search.session.get(
            "https://glue-api.zapimoveis.com.br/v2/listings",
            params=params,
            headers=headers,
            proxies=proxies,
            # verify=False,
        )
        # Not retried here: see ScraperBlockedError
        if response.status_code == 403 and "cloudflare" in response.text.lower():
            raise ScraperBlockedError(
                f"Cloudflare blocked the request (HTTP 403) on page {self.page_number} "
                f"of {self.neighborhood}"
            )
        if response.status_code == 429:
            logger.info(
                f"\t\tRate limited (HTTP 429) on page {self.page_number}: "
                f"waiting {RATE_LIMIT_WAIT_SECONDS}s"
            )
            raise RateLimitedError(
                f"HTTP 429 on page {self.page_number} of {self.neighborhood}"
            )
        # The API refuses to page past from + size = 1500. That is the end of
        # what the search can reach, not a failure, but the caller has to know
        # the results are incomplete before it deletes anything.
        if response.status_code == 404 and "above acceptable limit" in response.text:
            logger.info(
                f"\t\tReached the API pagination cap at offset {initial_listing}"
            )
            self.hit_pagination_cap = True
            self.page_data = {}
            return
        try:
            page_data = response.json()
            self.page_data = page_data
        except r.exceptions.JSONDecodeError:
            print(f"Response status code: {response.status_code}")
            print(f"Response content: {response.text}...")
            raise

    def get_listings(self):
        """
        Get only listings from a ZapImoveis page API response

        """

        listings = (
            self.page_data.get("search", {}).get("result", {}).get("listings", None)
        )
        if listings is not None:
            self.listings = listings

    def get_total_count(self):
        """
        Number of listings matching the search, when the API reports it
        """
        total = self.page_data.get("search", {}).get("totalCount")
        return total if isinstance(total, int) else None

    def add_zip_code(self, zip_code, complement):
        """
        Create new item on dictionary for zip codes
        Args:
            zip_code:
            complement:
        """
        self.zip_code_to_add[zip_code] = complement

    def check_if_search_ended(self):
        """Check if the page has less listings than the maximum allowed"""
        number_of_page_listings_less_than_maximum = (
            len(self.listings) < self.zap_search.number_of_listings_per_page
        )
        no_listings_found = len(self.listings) == 0
        # If there are no listings or the number of listings is less than the maximum
        # allowed, the search has ended
        return no_listings_found or number_of_page_listings_less_than_maximum

    def convert_zap_page_zip_code_to_df(self):
        """
        Convert zip code dict to df
        """
        zip_code_df = pd.DataFrame.from_dict(
            self.zip_code_to_add, columns=["complement"], orient="index"
        )
        self.zip_code_df = zip_code_df

    def create_zap_items(self):
        """
        Create new zap items only for lthos listings ids that aren't already
        in the DB
        """
        for listing in self.listings:
            item = ZapItem(listing, self)
            self.add_zap_item(item)

    def add_zap_item(self, zap_item):
        """
        Append ZapItem to other listings that will be added to the DB
        Args:
            zap_item:
        """
        self.zap_items_to_add.append(zap_item)

    def convert_zap_page_listing_to_df(self):
        """
        Convert all items ZapPage item into pandas Dataframe
        """
        items = self.zap_items_to_add
        page_listings = transform.convert_to_dataframe(items)
        self.zap_page_listings = page_listings


def price_per_area_fences(prices_per_area):
    """
    The lowest and highest price per m² that are not outliers: 1.5 times the
    interquartile range beyond the quartiles, on a log scale. Prices are
    skewed, so on a linear scale the lower fence often falls below zero and
    lets through listings priced at a fraction of their neighbours', which
    then top the best deals. Works the same for sales and rentals.

    Args:
        prices_per_area (pd.Series): Price per m² of comparable listings
    """
    logs = np.log(prices_per_area[prices_per_area > 0].astype(float))
    q_low, q_high = logs.quantile(0.25), logs.quantile(0.75)
    spread = (q_high - q_low) * OUTLIER_IQR_MULTIPLIER
    return float(np.exp(q_low - spread)), float(np.exp(q_high + spread))


# ZIP code lookups (BrasilAberto) only estimate missing street numbers, which
# are neither hashed nor used to find duplicates, so they must never hold up
# a run: a short timeout, few retries, each ZIP asked once per run, and no
# more asking once the API keeps failing (quota used up, key refused).
ZIP_LOOKUP_TIMEOUT_SECONDS = 10
ZIP_LOOKUP_TRIES = 3
ZIP_LOOKUP_MAX_FAILURES = 3
_street_complements = {}
_zip_lookup = {"failures": 0, "disabled": False}


class ZipLookupUnavailable(Exception):
    """The ZIP code could not be looked up"""


def street_complement(zip_code):
    """
    The range of street numbers a ZIP code covers, e.g. "de 1001 a 1999"
    ("" if unknown). Raises ZipLookupUnavailable when it cannot be looked up.
    Args:
        zip_code (str): Zip code for location
    """
    if zip_code in _street_complements:
        if _street_complements[zip_code] is None:
            raise ZipLookupUnavailable(f"{zip_code} failed earlier this run")
        return _street_complements[zip_code]
    if _zip_lookup["disabled"]:
        raise ZipLookupUnavailable("ZIP code lookups are off for this run")
    problem = None
    for attempt in range(ZIP_LOOKUP_TRIES):
        if attempt:
            time.sleep(2 ** attempt)
        try:
            response = r.get(
                f"https://api.brasilaberto.com/v1/zipcode/{zip_code}.json",
                headers={"Bearer": os.environ["BRASIL_ABERTO_API_KEY_FREE"]},
                timeout=ZIP_LOOKUP_TIMEOUT_SECONDS,
            )
        except r.exceptions.RequestException as error:
            problem = type(error).__name__
            continue
        if response.status_code == 429 or response.status_code >= 500:
            problem = f"HTTP {response.status_code}"
            continue
        if response.status_code == 404:
            _street_complements[zip_code] = ""
            return ""
        if response.ok:
            try:
                result = response.json().get("result") or {}
            except ValueError:
                problem = "an answer that is not JSON"
                break
            complement = result.get("complement") or ""
            _street_complements[zip_code] = complement
            _zip_lookup["failures"] = 0
            return complement
        # Another 4xx (key refused, quota used up): retrying will not help
        problem = f"HTTP {response.status_code}"
        break
    _street_complements[zip_code] = None
    _zip_lookup["failures"] += 1
    if _zip_lookup["failures"] >= ZIP_LOOKUP_MAX_FAILURES:
        _zip_lookup["disabled"] = True
        logger.warning(f"ZIP code lookups failed {ZIP_LOOKUP_MAX_FAILURES} times in a row "
                       f"(last: {problem}); street numbers are estimated without them "
                       "for the rest of the run")
    raise ZipLookupUnavailable(problem)


class ZapItem:
    """
    Zap Imoveis listing object
    """

    def __init__(self, listing, zap_page):
        # Getting ZapPage object
        self._zap_page = zap_page
        self._db_manager = zap_page.zap_search._db_manager
        # Getting listing data
        self._listing_data = listing
        self.listing_id = self.get_listing_id()
        self.description = self.get_listing_title()
        # Getting time related info
        self.listing_date = self.get_listing_date()
        self.updated_at = self.get_update_date()
        self.new_listing = self.is_new_listing()
        # Getting house attributes
        self.unit_type = self.get_unit_type()
        self.bedrooms = self.get_number_of_bedrooms()
        self.bathrooms = self.get_number_of_bathrooms()
        self.vacancies = self.get_number_of_parking_spaces()
        self.floor = self.get_floor_number()
        self.construction_year = self.get_construction_year()
        self.total_area_m2 = self.get_usable_area()
        self.business_type = self._zap_page.business_type
        # Getting location data
        self.country = self.get_listing_country()
        self.state = self.get_state_acronym()
        self.city = self.get_city()
        self.neighborhood = self.get_neighborhood()
        self.zip_code = self.get_zip_code()
        self.street_address = self.get_street_address()
        self.street_number = self.get_street_number()
        self.location_type = self.get_location_type()
        self.address = self.get_complete_address()
        self.latitude, self.longitude = self.get_longitude_latitude()
        self.green_density, self.is_next_to_park = self.get_sat_image_analysis_metrics()
        self.n_nearby_bus_lanes = self.get_number_of_nearby_bus_lines()
        self.is_quiet = self.is_quiet_location()
        # Getting cost data
        self.price = self.get_listing_price()
        self.condo_fee = self.get_condo_fee()
        self.price_per_area = self.calculate_price_per_area()
        # Getting reference data
        self.url = self.create_listing_url()
        self.link = self.create_html_link()
        self.photo_url = self.get_photo_url()
        # Advertizer info
        self.advertizer = self.get_advitizer_name()
        self.primary_phone = self.get_primary_phone()
        self.recent_account = self.is_recent_account()
        self.account_is_unlicensed = self.account_is_unlicensed()
        self.is_remodeled = self.is_remodeled_listing()

    def is_remodeled_listing(self):
        """Whether the listing says the property was remodeled"""
        description = (self.description or "").lower()
        return "reformado" in description or "reformada" in description

    def account_is_unlicensed(self):
        no_license_number = (
            self._listing_data.get("account", {}).get("licenseNumber") == ""
        )
        return no_license_number

    def is_quiet_location(self) -> bool:
        """
        Determines if a property is considered quiet based on location type and floor number.

        Returns:
            bool: True if the property is not on an avenue and is on the 8th floor or higher,
                 False otherwise.
        """
        is_quiet = False
        try:
            # Check both conditions and return a boolean result
            is_quiet = (self.location_type != "Avenida") and (self.floor >= 8)
            return is_quiet
        except (ValueError, TypeError):
            # Return False if there's any error in conversion
            return is_quiet

    def get_number_of_nearby_bus_lines(self):
        latitude, longitude = self._point
        if np.isnan(latitude) or np.isnan(longitude):
            return None

        traffic_analysis = self._zap_page.zap_search.existing_traffic_analysis
        traffic_analysis_to_add = self._zap_page.zap_search.traffic_analysis_to_add

        traffic_analysis = pd.concat(
            [traffic_analysis, traffic_analysis_to_add], ignore_index=True, axis=0
        )

        # Filter the DataFrame based on the latitude and longitude
        filtered_traffic_analysis = traffic_analysis[
            (traffic_analysis["min_lat"] <= round(latitude, 4))
            & (round(latitude, 4) <= traffic_analysis["max_lat"])
            & (traffic_analysis["min_lon"] <= round(longitude, 4))
            & (round(longitude, 4) <= traffic_analysis["max_lon"])
        ]

        # Get the green_density value from the filtered DataFrame
        n_bus_lanes = (
            int(filtered_traffic_analysis["n_nearby_bus_lanes"].values[0])
            if not filtered_traffic_analysis.empty
            else None
        )

        if n_bus_lanes is None:
            min_lat, max_lat, min_lon, max_lon = transform.define_bounding_box(
                latitude, longitude, height=0.001, width=0.001
            )
            n_bus_lanes = extract.get_n_bus_lines(min_lat, max_lat, min_lon, max_lon)

            self.update_n_bus_lines_df(
                traffic_analysis_to_add, n_bus_lanes, min_lat, max_lat, min_lon, max_lon
            )

        return n_bus_lanes

    def get_sat_image_analysis_metrics(self):
        latitude, longitude = self._point
        if np.isnan(latitude) or np.isnan(longitude):
            return 0, False

        sat_image_analysis = self._zap_page.zap_search.existing_image_analysis
        sat_image_analysis_to_add = self._zap_page.zap_search.image_analysis_to_add

        sat_image_analysis = pd.concat(
            [sat_image_analysis, sat_image_analysis_to_add], ignore_index=True, axis=0
        )

        # Filter the DataFrame based on the latitude and longitude
        filtered_sat_image_analysis = sat_image_analysis[
            (sat_image_analysis["min_lat"] <= round(latitude, 3))
            & (round(latitude, 3) <= sat_image_analysis["max_lat"])
            & (sat_image_analysis["min_lon"] <= round(longitude, 3))
            & (round(longitude, 3) <= sat_image_analysis["max_lon"])
        ]

        # Get the green_density value from the filtered DataFrame
        green_density = (
            filtered_sat_image_analysis["green_density"].values[0]
            if not filtered_sat_image_analysis.empty
            else None
        )
        is_next_to_park = (
            filtered_sat_image_analysis["is_next_to_park"].values[0]
            if not filtered_sat_image_analysis.empty
            else None
        )
        min_lat, max_lat, min_lon, max_lon = 0, 0, 0, 0

        if green_density is None:
            min_lat, max_lat, min_lon, max_lon = transform.define_bounding_box(
                latitude, longitude
            )
            image = extract.get_sat_image(min_lat, max_lat, min_lon, max_lon)
            green_density = transform.calculate_green_density(image)
        if is_next_to_park is None:
            # Calculate center coordinates using float values to avoid type errors
            center_lat = float(min_lat + max_lat) / 2
            center_lon = float(min_lon + max_lon) / 2
            is_next_to_park = extract.is_next_to_park(center_lat, center_lon)

            self.update_sat_image_analysis_to_add(
                sat_image_analysis_to_add,
                green_density,
                is_next_to_park,
                min_lat,
                max_lat,
                min_lon,
                max_lon,
            )

        return green_density, is_next_to_park

    def update_sat_image_analysis_to_add(
        self,
        sat_image_analysis_to_add,
        green_density,
        is_next_to_park,
        min_lat,
        max_lat,
        min_lon,
        max_lon,
    ):
        sat_image_analysis_entry = pd.DataFrame.from_dict(
            {
                "min_lat": [min_lat],
                "max_lat": [max_lat],
                "min_lon": [min_lon],
                "max_lon": [max_lon],
                "green_density": [green_density],
                "is_next_to_park": [is_next_to_park],
            }
        )
        updated_sat_image_analysis = pd.concat(
            [sat_image_analysis_to_add, sat_image_analysis_entry],
            ignore_index=True,
            axis=0,
        )

        self._zap_page.zap_search.image_analysis_to_add = updated_sat_image_analysis

    def update_n_bus_lines_df(
        self, traffic_analysis_to_add, n_bus_lines, min_lat, max_lat, min_lon, max_lon
    ):
        n_bus_lines_entry = pd.DataFrame.from_dict(
            {
                "min_lat": [min_lat],
                "max_lat": [max_lat],
                "min_lon": [min_lon],
                "max_lon": [max_lon],
                "n_nearby_bus_lanes": [n_bus_lines],
            }
        )

        updated_n_bus_lines = pd.concat(
            [traffic_analysis_to_add, n_bus_lines_entry], ignore_index=True, axis=0
        )
        self._zap_page.zap_search.traffic_analysis_to_add = updated_n_bus_lines

    def is_recent_account(self):
        """
        Check if account is more recent than 30 days
        """
        account_date_str = self._listing_data.get("account", {}).get(
            "createdDate", None
        )
        if account_date_str is None:
            return True
        # if account more recent than 30 days
        # ISO 8601 in UTC, with or without milliseconds
        # (e.g. "2026-11-30T21:13:44Z" or "2026-11-30T21:13:44.416Z")
        account_date = datetime.fromisoformat(account_date_str.replace("Z", "+00:00"))
        # Get the current date
        current_date = datetime.now(timezone.utc)
        # Calculate the date 30 days ago
        date_30_days_ago = current_date - timedelta(days=30)
        # Check if the account date is more recent than 30 days ago
        return account_date > date_30_days_ago

    def get_primary_phone(self):
        """
        Get the primary phone number
        """
        return self._listing_data.get("account", {}).get("phones", {}).get("primary")

    def get_advitizer_name(self):
        """
        Get Advertizer's name'
        """
        return self._listing_data["account"]["name"]

    def create_html_link(self):
        """
        Create HTML link to listing

        """
        return f'<a href="{self.url}">{transform.wrap_string_with_fill(self.description, 50)}</a>'

    def get_photo_url(self):
        """
        URL of the listing's first photo at card size, or None without one
        """
        for media in self._listing_data.get("medias") or []:
            url = media.get("url")
            if media.get("type") == "IMAGE" and url:
                for placeholder, value in PHOTO_TEMPLATE_VALUES.items():
                    url = url.replace(placeholder, value)
                return url
        return None

    def create_listing_url(self):
        """
        Create listing URL
        """
        return "https://www.zapimoveis.com.br" + self._listing_data["link"]["href"]

    def get_complete_address(self):
        """
        Create complete address for a listing
        """
        return ", ".join(
            [
                self.street_address + " " + str(self.street_number),
                self.neighborhood,
                self.zip_code,
                self.city,
                self.state,
                self.country,
            ]
        )

    def get_street_address(self):
        """
        Get street name from listing
        """
        return self._listing_data.get("link", {}).get("data", {}).get("street") or ""

    def get_zip_code(self):
        """
        Get zip code from listing
        """
        return (
            self._listing_data.get("listing", {})
            .get("address", {})
            .get("zipCode", "00000000")
        )

    def get_neighborhood(self):
        """
        Get neighborhood from listing
        """
        return (
            self._listing_data.get("listing", {}).get("address", {}).get("neighborhood")
        )

    def get_city(self):
        """
        Get city from listing
        """
        return self._listing_data.get("listing", {}).get("address", {}).get("city")

    def get_state_acronym(self):
        """
        Get state acronym from listing
        """
        return self._listing_data["listing"]["address"]["stateAcronym"]

    def get_listing_country(self):
        """
        Get country from listing
        """
        return (
            self._listing_data.get("listing", {})
            .get("address", {})
            .get("country", "Brasil")
        )

    def calculate_price_per_area(self):
        """
        Calculate price per area for a listing
        """
        return round(self.price / self.total_area_m2, 2)

    def get_usable_area(self):
        """
        Get first usable area for a listing
        """
        usable_area = int(
            self._listing_data["listing"]["usableAreas"][0]
            if len(self._listing_data["listing"]["usableAreas"]) > 0
            else 0
        )
        assert usable_area >= 0, "Usable area must be greater than or equal to 0"
        assert usable_area <= 1000, "Usable area must be less than or equal to 1000"
        return usable_area

    def get_floor_number(self):
        """
        Get floor number from listing
        """

        floor_number = int(self._listing_data.get("listing", {}).get("unitFloor", 0))
        assert (
            floor_number >= 0
        ), f"\tFloor number must be greater than or equal to 0, got {floor_number}"
        assert (
            floor_number <= 100
        ), f"\tFloor number must be less than or equal to 100, got {floor_number}"
        return floor_number

    def get_number_of_parking_spaces(self):
        """
        Get number of parking slots
        """

        n_parking_spaces = int(
            self._listing_data["listing"]["parkingSpaces"][0]
            if len(self._listing_data["listing"]["parkingSpaces"]) > 0
            else 0
        )
        assert (
            n_parking_spaces >= 0
        ), f"\tNumber of parking spaces must be greater than or equal to 0, got {n_parking_spaces}"
        assert (
            n_parking_spaces <= 15
        ), f"\tNumber of parking spaces must be less than or equal to 10, got {n_parking_spaces}"

        return n_parking_spaces

    def get_number_of_bathrooms(self):
        """
        Get number of bathrooms available for a listing
        """
        return int(
            self._listing_data["listing"]["bathrooms"][0]
            if len(self._listing_data["listing"]["bathrooms"]) > 0
            else 0
        )

    def get_number_of_bedrooms(self):
        """
        Get the number of bedrooms available for a listing
        """
        return int(
            self._listing_data["listing"]["bedrooms"][0]
            if len(self._listing_data["listing"]["bedrooms"]) > 0
            else 0
        )

    def get_unit_type(self):
        """
        Get the number of bedrooms available for a listing
        """
        return self._listing_data["listing"]["unitTypes"][0]

    def get_condo_fee(self):
        """
        Get the condo fee for a listing
        """
        listing_data = self._listing_data
        return (
            int(listing_data["listing"]["pricingInfos"][0].get("monthlyCondoFee", 0))
            if len(listing_data["listing"]["pricingInfos"]) > 0
            else 0
        )

    def get_listing_price(self):
        """
        Get the listing price for properties or sale or rent
        """
        business_type = self.business_type
        pricing_list = self._listing_data["listing"]["pricingInfos"]
        price = 0
        for pricing in pricing_list:
            if business_type in pricing.values() and business_type == "SALE":
                price = int(pricing.get("price", 0))
            elif business_type in pricing.values() and business_type == "RENTAL":
                # The monthly total (rent, condo fee and IPTU); some ads send
                # only its parts
                price = int(
                    pricing.get("rentalInfo", {}).get("monthlyRentalTotalPrice") or 0
                ) or (
                    int(pricing.get("price") or 0)
                    + int(pricing.get("monthlyCondoFee") or 0)
                    + round(int(pricing.get("yearlyIptu") or 0) / 12)
                )
        assert price > 0, "Listing has no price"
        return price

    def get_listing_title(self):
        """
        Get the listing title. The API moved it from `listing.title` to
        `link.title` in late 2026, so both places are checked.
        """
        listing = self._listing_data.get("listing", {})
        link = self._listing_data.get("link", {})
        return listing.get("title") or link.get("title") or link.get("name") or ""

    def get_listing_date(self):
        """
        Get the date when the listing was created
        """
        return datetime.fromisoformat(
            self._listing_data["listing"]["createdAt"].replace("Z", "+00:00")
        ).date()

    def get_update_date(self):
        """
        Get the date the listing was last updated. The API stopped sending
        `updatedAt` in late 2026, so fall back to the creation date.
        """
        listing = self._listing_data.get("listing", {})
        updated_at = listing.get("updatedAt") or listing.get("createdAt")
        return datetime.date(pd.to_datetime(updated_at))

    def get_listing_id(self):
        """
        Get the id of the listing
        """
        return self._listing_data.get("listing").get("sourceId")

    def get_location_type(self):
        """
        Get the location type of the listing, e.g. "Rua" or "Avenida"

        """
        street_address_split = self.street_address.split()
        if street_address_split:
            return str(self.street_address.split()[0])
        return "N/A"

    def get_street_number(self):
        """
        Get the street number of the listing, if it is not available guess one from the zip code
        """
        assigned_number = (
            self._listing_data.get("link", {}).get("data", {}).get("streetNumber") or ""
        )
        # If assigned number looks like a plausible number, return it.
        # Placeholders such as 99999 are treated as missing and estimated.
        self.street_number_is_estimated = not (
            assigned_number.isnumeric() and int(assigned_number) <= MAX_STREET_NUMBER
        )
        if not self.street_number_is_estimated:
            return int(assigned_number)
        if assigned_number.isnumeric():
            return self.get_random_street_number_from_zipcode()
        # if it is not empty, but not a number, return 13
        elif assigned_number:
            return 13
        else:
            return self.get_random_street_number_from_zipcode()

    def get_construction_year(self):
        """
        Get the construction year of the listing, if it is not available fill with -1
        """
        deliver_date = self._listing_data.get("listing", {}).get("deliveredAt", 0)
        if deliver_date:
            delivery_year = int(deliver_date[:4])
        else:
            delivery_year = 0
        assert (
            delivery_year >= 0
        ), "Construction year must be greater than or equal to 0"
        assert (
            delivery_year <= 2030
        ), "Construction year must be less than or equal to 2030"
        return delivery_year

    def get_random_street_number_from_zipcode(self):
        """
        Assign random street number to the property,if this data wasn't available yet
        """
        # Get ZIP Code for listing
        zip_code = self.zip_code
        # Get existing ZIP codes on database
        existing_zip_codes = self._zap_page.zap_search.existing_zip_codes
        # Initiate random number
        random_number = 1
        if zip_code not in ["", "00000000"]:
            try:
                # If ZIP code not available, download street complement from Brasil Aberto API
                if zip_code not in existing_zip_codes.index:
                    street_complement = self.download_street_complement(zip_code)
                    # And add it to the the database
                    self._zap_page.add_zip_code(zip_code, street_complement)
                # If available, then retrieve from database
                else:
                    street_complement = existing_zip_codes.loc[
                        self.zip_code, "complement"
                    ]
                # Get street numbers contained on stree complement
                street_complement_numbers = [
                    *map(int, re.findall(r"\d+", street_complement))
                ]
                # Ranges such as "de 1001 a 99999" use a huge number to mean
                # "to the end of the street": read them like "ao fim"
                reaches_end_of_street = any(
                    n > MAX_STREET_NUMBER for n in street_complement_numbers
                )
                street_complement_numbers = [
                    n for n in street_complement_numbers if n <= MAX_STREET_NUMBER
                ]
                if reaches_end_of_street:
                    street_complement = f"{street_complement} fim"
                if street_complement_numbers:
                    # If there are two values,
                    # randomly assing one between max and min values
                    if (
                        max(street_complement_numbers) - min(street_complement_numbers)
                    ) > 10:
                        num_max = int(max(street_complement_numbers))
                        num_min = int(min(street_complement_numbers))
                        random_number = round(random.uniform(num_min, num_max))
                    # If has one or more values and the word "fim" on it,
                    # them we have the minimum possible street number
                    elif (
                        len(street_complement_numbers) >= 1
                        and "fim" in street_complement
                    ):
                        num_min = int(min(street_complement_numbers))
                        random_number = round(random.uniform(num_min, num_min + 100))
                    # If has one or more values and the word "até" on it,
                    # them we have the maximum possible street number
                    elif (
                        len(street_complement_numbers) >= 1
                        and "até" in street_complement
                    ):
                        num_max = int(max(street_complement_numbers))
                        random_number = round(random.uniform(1, num_max))
                else:
                    # Creating a random street number
                    random_number = 1
            # If there is an error with connection
            # or data type street number will be 13
            except (ConnectionError, TypeError, ZipLookupUnavailable) as error:
                logger.info(f"Found error: {error}")
                random_number = 13
            assert (
                random_number >= 0
            ), "Street number must be greater than or equal to 0"
            assert (
                random_number <= 15000
            ), "Street number must be less than or equal to 15000"
        return random_number

    def download_street_complement(self, zip_code):
        """
        Get street complement from BrasilAberto.com API (see street_complement)
        Args:
            zip_code (int): Zip code for location
        """
        return street_complement(zip_code)

    def get_longitude_latitude(self):
        """
        Get latitude, if not available calculate it based on the street address
        """

        point = self._listing_data.get("listing", {}).get("address", {}).get("point") or {}
        latitude = point.get("lat") or point.get("approximateLat") or np.nan
        longitude = point.get("lon") or point.get("approximateLon") or np.nan
        # The point as given, for the map-cell lookups: with the noise below,
        # a listing near a cell edge would land in a different cell each run,
        # changing its greenery and bus figures and so rewriting its row
        self._point = (latitude, longitude)
        if not (np.isnan(latitude) or np.isnan(longitude)):
            self.precision = "exact"
            # Add some noise to the latitude and longitude
            latitude = latitude + np.random.random() / 10000
            longitude = longitude + np.random.random() / 10000
        else:
            self.precision = "approximate"
        return latitude, longitude

    def is_new_listing(self):
        """
        Check if listing is new or not
        """
        current_date = datetime.now().date()
        week_old = current_date - timedelta(days=7)

        if self.listing_date >= week_old:
            return True
        else:
            return False



