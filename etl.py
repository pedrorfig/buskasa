# ETL pipeline to extract listings from ZAP Imóveis website,
# process them and save to the database
import argparse
import json
import logging
import os
import random
import sys
import unicodedata
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timezone
from pathlib import Path

import yaml
from dotenv import load_dotenv

# Load credentials before src.database creates its engine on import
load_dotenv()

from src import extract, registry, transform  # noqa: E402
from src.classes import ScraperBlockedError, ZapItem, ZapNeighborhood  # noqa: E402
from src.loft import LoftBlockedError, LoftItem, LoftNeighborhood  # noqa: E402
from src.quintoandar import (  # noqa: E402
    QuintoAndarBlockedError, QuintoAndarItem, QuintoAndarNeighborhood,
)
from src.database import db_manager  # noqa: E402
from sqlalchemy import text  # noqa: E402

# Configure logging
logging.basicConfig(format="%(asctime)s %(name)-12s %(levelname)-8s %(message)s", level=logging.INFO)
# Create logger object
logger = logging.getLogger(__name__)

DEFAULT_CONFIG = Path(__file__).parent / "config" / "searches.yaml"


@dataclass
class SearchStats:
    """What one search did, summed over its neighbourhoods."""
    neighborhoods: int = 0
    truncated: int = 0
    scraped: int = 0
    parse_failed: int = 0
    saved: int = 0
    written: int = 0
    deactivated: int = 0

    @property
    def parsed(self):
        return self.scraped - self.parse_failed


def annotate(level, message):
    """
    A GitHub annotation (level: warning or error), shown on the run's page
    and readable through the API, unlike the log. Errors only, never
    listing data: the repository is public.
    """
    if not os.getenv("GITHUB_ACTIONS"):
        return
    one_line = " ".join(str(message).split())[:300]
    print(f"::{level}::{one_line}", flush=True)


def error_text(error):
    """An exception as one short line, for the annotations"""
    return f"{type(error).__name__}: {error}"


def describe_shape(value, depth=0, max_depth=5):
    """
    Describe the structure of an API payload, field names and value types only.

    Used to log what a listing looks like when it fails to parse, without
    writing its values (advertiser names, phones...) to public CI logs.
    """
    if isinstance(value, dict):
        if depth >= max_depth:
            return "dict"
        return {k: describe_shape(v, depth + 1, max_depth) for k, v in value.items()}
    if isinstance(value, list):
        if not value:
            return "list(empty)"
        return [describe_shape(value[0], depth + 1, max_depth)]
    return type(value).__name__


def scrape_neighborhood(search, neighborhood, min_area, min_price, max_price,
                        session_number, stats=None):
    """
    Scrape every page of one neighbourhood, clean the listings and save them.
    What it did is added to `stats` as it goes, so a search that fails
    half-way still reports the neighbourhoods it finished.

    Returns:
        int: Number of listings parsed, before any cleaning
    """
    stats = stats if stats is not None else SearchStats()
    unit_type = search["unit_type"]
    # Initialize a ZapNeighborhood item that
    # consists of searching a whole neighborhood
    zap_neighborhood = ZapNeighborhood(
        search["state"],
        search["city"],
        neighborhood,
        extract.get_unit_type(unit_type),
        extract.get_unit_type_v3(unit_type),
        extract.get_unit_subtype(unit_type),
        search["business_type"],
        max_price,
        min_price,
        min_area,
        session_number,
        address_point=search.get("address_point"),
    )
    # Get existing zip codes from a neighborhood
    zap_neighborhood.get_existing_zip_codes()
    # Get image analysis for a neighborhood
    zap_neighborhood.get_image_analysis()
    # Get traffic analysis for a neighborhood
    zap_neighborhood.get_traffic_analysis()
    # Fetch every page first, splitting the price range where needed, then
    # parse the listings
    n_scraped = 0
    n_failed = 0
    for zap_page in zap_neighborhood.fetch_pages():
        n_scraped += len(zap_page.listings)
        # Create ZapItem object for each item in a page
        for listing in zap_page.listings:
            try:
                item = ZapItem(listing, zap_page)
                zap_page.add_zap_item(item)
            except Exception:
                n_failed += 1
                # Log the first failure in full, with the shape of the
                # payload, so a change in the API format can be diagnosed
                # from the workflow logs. Later ones get one line each.
                if n_failed == 1:
                    logger.exception("\tCould not parse a listing")
                    logger.error(f"\tListing structure: {json.dumps(describe_shape(listing))}")
                else:
                    logger.error(f"\tCould not parse a listing: {sys.exc_info()[1]!r}")
                continue
        # Save items to ZapNeighborhood
        zap_neighborhood.append_zap_page(zap_page)
    if n_failed:
        logger.error(f"\t{n_failed} of {n_scraped} listings could not be parsed")
    # Convert output to standard format before saving
    zap_neighborhood.concat_zip_codes()
    zap_neighborhood.concat_listings()
    # Treating listings
    zap_neighborhood.keep_own_neighborhood()
    zap_neighborhood.remove_fraudsters()
    zap_neighborhood.remove_duplicated_listings()
    # Deactivate listings that are no longer available, now that the search
    # has finished and the listings it keeps are known
    zap_neighborhood.remove_stale_listings()
    # highlight good deals
    zap_neighborhood.calculate_price_per_area_first_quartile()
    # Save results to db
    zap_neighborhood.save_image_analysis_to_db()
    zap_neighborhood.save_traffic_analysis_to_db()
    zap_neighborhood.save_listings_to_db()
    zap_neighborhood.save_zip_codes_to_db()
    stats.neighborhoods += 1
    stats.truncated += zap_neighborhood.search_was_truncated
    stats.scraped += n_scraped
    stats.parse_failed += n_failed
    stats.saved += zap_neighborhood.n_saved
    stats.written += zap_neighborhood.n_written
    stats.deactivated += zap_neighborhood.n_deactivated
    return n_scraped - n_failed


def same_name(a, b):
    """Whether two place names match, ignoring case, accents and spaces."""
    def normalise(name):
        name = unicodedata.normalize("NFKD", name.strip().casefold())
        return "".join(c for c in name if not unicodedata.combining(c))
    return normalise(a) == normalise(b)


def search_limits(search, defaults):
    """Minimum area and price range of a search; rentals divide prices by 100"""
    min_area = search.get("min_area", defaults["min_area"])
    min_price = search.get("min_price", defaults["min_price"])
    max_price = search.get("max_price", defaults["max_price"])
    if search["business_type"] == "RENTAL":
        max_price = int(max_price / 100)
        min_price = int(min_price / 100)
    return min_area, min_price, max_price


# A source refusing this machine: its other neighbourhoods would be refused too
SOURCE_BLOCKED_ERRORS = (LoftBlockedError, QuintoAndarBlockedError)

# Sources searched after ZAP, in this order, for the neighbourhoods listed
# under their key in the config: (search class, item class, name in the logs)
EXTRA_SOURCES = {
    "quintoandar": (QuintoAndarNeighborhood, QuintoAndarItem, "QuintoAndar"),
    "loft": (LoftNeighborhood, LoftItem, "Loft"),
}


def scrape_source_neighborhood(source, search, neighborhood, min_area, min_price,
                               max_price, stats):
    """
    Fetch one neighbourhood from a source other than ZAP, clean the listings,
    link those already held from another portal to their twin, and save them.
    Runs after the ZAP search, so the twins are current.
    """
    neighborhood_class, item_class, name = EXTRA_SOURCES[source]
    found = neighborhood_class(
        search["state"], search["city"], neighborhood, search["unit_type"],
        search["business_type"], max_price, min_price, min_area,
    )
    found.get_image_analysis()
    found.get_traffic_analysis()
    results = found.results_to_parse()
    items, n_failed = [], 0
    for result in results:
        try:
            items.append(item_class(result, found))
        except Exception:
            n_failed += 1
            if n_failed == 1:
                logger.exception(f"\tCould not parse a {name} listing")
                logger.error(f"\tListing structure: {json.dumps(describe_shape(result))}")
            else:
                logger.error(f"\tCould not parse a {name} listing: {sys.exc_info()[1]!r}")
    if items:
        found.listings_to_add = (
            transform.convert_to_dataframe(items).drop_duplicates(subset="listing_id")
        )
    found.remove_fraudsters()
    found.remove_duplicated_listings()
    found.remove_stale_listings()
    found.calculate_price_per_area_first_quartile()
    found.mark_cross_source_duplicates()
    found.save_image_analysis_to_db()
    found.save_traffic_analysis_to_db()
    found.save_listings_to_db()
    stats.neighborhoods += 1
    stats.truncated += found.search_was_truncated
    stats.scraped += len(results)
    stats.parse_failed += n_failed
    stats.saved += found.n_saved
    stats.written += found.n_written
    stats.deactivated += found.n_deactivated
    return len(results) - n_failed


def source_neighborhoods(search, enabled, only_neighborhoods=None):
    """The search's neighbourhoods also searched on another source"""
    neighborhoods = [
        n.strip() for n in search.get("neighborhoods") or []
        if any(same_name(n, wanted) for wanted in enabled)
    ]
    if only_neighborhoods:
        neighborhoods = [
            n for n in neighborhoods
            if any(same_name(n, wanted) for wanted in only_neighborhoods)
        ]
    return neighborhoods


quintoandar_neighborhoods = source_neighborhoods


def run_source(source, search, defaults, neighborhoods, stats):
    """
    Run one search of the config on a source other than ZAP, over the given
    neighbourhoods.

    Returns:
        int: Number of listings parsed, before any cleaning
    """
    min_area, min_price, max_price = search_limits(search, defaults)
    name = EXTRA_SOURCES[source][2]
    n_parsed, failed = 0, []
    for neighborhood in neighborhoods:
        logger.info(f"Getting {name} listings from neighborhood {neighborhood}")
        try:
            n_parsed += scrape_source_neighborhood(
                source, search, neighborhood, min_area, min_price, max_price, stats
            )
        except SOURCE_BLOCKED_ERRORS:
            # Every later request to the source would be refused as well
            raise
        except Exception as error:
            # One neighbourhood the source doesn't know (a name its pages
            # spell otherwise) must not cost the others
            logger.exception(f"{name} search of {neighborhood} failed")
            annotate("warning", f"{search['id']}-{source}, {neighborhood}: {error_text(error)}")
            failed.append(error)
    if failed and len(failed) == len(neighborhoods):
        raise failed[-1]
    return n_parsed


def run_quintoandar(search, defaults, neighborhoods, stats):
    return run_source("quintoandar", search, defaults, neighborhoods, stats)


def run_loft(search, defaults, neighborhoods, stats):
    return run_source("loft", search, defaults, neighborhoods, stats)


def run_search(search, defaults, session_number, only_neighborhoods=None, stats=None):
    """
    Run one search from the config over all of its neighbourhoods, or only
    over those in `only_neighborhoods`.

    Returns:
        int: Number of listings parsed, before any cleaning
    """
    min_area, min_price, max_price = search_limits(search, defaults)

    neighborhoods = search.get("neighborhoods")
    if not neighborhoods:
        neighborhoods = extract.get_neighborhoods_from_city_and_state(
            search["state"], search["city"]
        )

    if only_neighborhoods:
        neighborhoods = [
            n for n in neighborhoods
            if any(same_name(n, wanted) for wanted in only_neighborhoods)
        ]

    n_parsed = 0
    for neighborhood in neighborhoods:
        neighborhood = neighborhood.strip()
        logger.info(f"Getting listings from neighborhood {neighborhood}")
        n_parsed += scrape_neighborhood(
            search, neighborhood, min_area, min_price, max_price, session_number, stats
        )
    return n_parsed


def load_searches(config_path, only=None):
    """Read the search config, keeping only the searches named in `only`."""
    with open(config_path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    searches = config["searches"]
    address_points = config.get("address_points") or {}
    for search in searches:
        search.setdefault("address_point", address_points.get(search["city"]))
        if search["unit_type"] not in ("APARTMENT", "HOME"):
            raise ValueError(f"{search['id']}: unit_type must be APARTMENT or HOME")
        if search["business_type"] not in ("SALE", "RENTAL"):
            raise ValueError(f"{search['id']}: business_type must be SALE or RENTAL")
    if only:
        unknown = set(only) - {s["id"] for s in searches}
        if unknown:
            raise ValueError(f"Unknown search ids: {', '.join(sorted(unknown))}")
        searches = [s for s in searches if s["id"] in only]
    return config.get("defaults", {}), searches


def load_source_neighborhoods(config_path, source):
    """Neighbourhoods also searched on a source (`quintoandar:`, `loft:` in the config)"""
    with open(config_path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    return list((config.get(source) or {}).get("neighborhoods") or [])


def load_quintoandar_neighborhoods(config_path):
    return load_source_neighborhoods(config_path, "quintoandar")


def searches_with_neighborhoods(searches, wanted):
    """
    Keep the searches that cover at least one of the wanted neighbourhoods,
    failing on a name no search covers (most likely a typo).
    """
    def covers(search, name):
        return any(same_name(n, name) for n in search.get("neighborhoods") or [])

    unknown = [name for name in wanted if not any(covers(s, name) for s in searches)]
    if unknown:
        raise ValueError(
            f"No selected search covers these neighbourhoods: {', '.join(unknown)}"
        )
    return [s for s in searches if any(covers(s, name) for name in wanted)]


def record_runs(rows):
    """
    Keep one row per search in etl_runs, so the history of the runs can be
    queried (and, later, the app can say when the data was updated). A
    failure here is logged but does not fail the run.
    """
    if not rows:
        return
    try:
        with db_manager.get_transaction() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO etl_runs (
                        run_id, search_id, neighborhood_filter, started_at,
                        finished_at, outcome, neighborhoods, truncated, scraped,
                        parse_failed, saved, written, deactivated
                    ) VALUES (
                        :run_id, :search_id, :neighborhood_filter, :started_at,
                        :finished_at, :outcome, :neighborhoods, :truncated, :scraped,
                        :parse_failed, :saved, :written, :deactivated
                    )
                    """
                ),
                rows,
            )
    except Exception:
        logger.exception("Could not record the run summary in etl_runs")


def summary_markdown(rows):
    """The run summary as a Markdown table, for the workflow's summary page."""
    columns = ["search_id", "outcome", "minutes"] + [f.name for f in fields(SearchStats)]
    lines = [
        "| " + " | ".join(columns) + " |",
        "|" + "---|" * len(columns),
    ]
    for row in rows:
        minutes = (row["finished_at"] - row["started_at"]).total_seconds() / 60
        values = [row["search_id"], row["outcome"], f"{minutes:.1f}"]
        values += [str(row[f.name]) for f in fields(SearchStats)]
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines) + "\n"


def main(argv=None):
    """
    Run every search in the config, then refresh the per-city groupings.

    Exits with status 1 if any search failed or returned no listings at all,
    which usually means the scraper broke, so the workflow run shows as failed.
    """
    parser = argparse.ArgumentParser(description="Scrape listings into the database")
    parser.add_argument("--config", default=DEFAULT_CONFIG, help="Path to the searches YAML")
    parser.add_argument(
        "--only", action="append", metavar="SEARCH_ID",
        help="Run only this search id (repeatable)",
    )
    parser.add_argument(
        "--neighborhood", action="append", metavar="NAME",
        help="Run only this neighbourhood of the selected searches (repeatable)",
    )
    parser.add_argument(
        "--failed-searches-file", metavar="PATH",
        help="Write the ids of failed searches here, one per line, to retry them",
    )
    args = parser.parse_args(argv)

    defaults, searches = load_searches(args.config, args.only)
    enabled = {source: load_source_neighborhoods(args.config, source)
               for source in EXTRA_SOURCES}
    if args.neighborhood:
        searches = searches_with_neighborhoods(searches, args.neighborhood)
    # Random session number, shared by every search in this run
    session_number = random.randint(0, 1000000)

    results = {}
    summary = []
    succeeded_cities = set()

    def summarise(search_id, outcome, stats, started_at):
        row = {
            "run_id": os.getenv("GITHUB_RUN_ID"),
            "search_id": search_id,
            "neighborhood_filter": ", ".join(args.neighborhood or []) or None,
            "started_at": started_at,
            "finished_at": datetime.now(timezone.utc),
            "outcome": outcome,
            **asdict(stats),
        }
        summary.append(row)
        # Recorded as each search ends, so a run stopped part way (by the
        # job's time limit) still shows what it did and how long it took
        record_runs([row])

    for index, search in enumerate(searches):
        logger.info(f"Running search {search['id']}")
        started_at = datetime.now(timezone.utc)
        stats = SearchStats()
        try:
            n_parsed = run_search(search, defaults, session_number, args.neighborhood, stats)
        except ScraperBlockedError as error:
            # Every later request from this machine would be blocked too
            logger.error(f"{error}. Stopping: the remaining searches would be blocked as well")
            for blocked in searches[index:]:
                results[blocked["id"]] = "blocked"
            summarise(search["id"], "blocked", stats, started_at)
            break
        except Exception as error:
            logger.exception(f"Search {search['id']} failed")
            annotate("error", f"Search {search['id']} failed: {error_text(error)}")
            results[search["id"]] = "failed"
            summarise(search["id"], "failed", stats, started_at)
        else:
            if n_parsed == 0:
                logger.error(f"Search {search['id']} returned no listings that could be parsed")
                results[search["id"]] = "no listings"
                summarise(search["id"], "no listings", stats, started_at)
            else:
                results[search["id"]] = f"{n_parsed} listings"
                summarise(search["id"], "ok", stats, started_at)
                succeeded_cities.add(search["city"])

        # The other sources, after ZAP so their twins there are current. Their
        # failures are recorded in etl_runs but do not fail the run: ZAP's
        # data is complete without them
        for source in EXTRA_SOURCES:
            neighborhoods = source_neighborhoods(search, enabled[source], args.neighborhood)
            if not neighborhoods:
                continue
            source_id = f"{search['id']}-{source}"
            started_at = datetime.now(timezone.utc)
            stats = SearchStats()
            try:
                n_parsed = run_source(source, search, defaults, neighborhoods, stats)
            except Exception as error:
                logger.exception(f"Search {source_id} failed")
                annotate("warning", f"Search {source_id} failed: {error_text(error)}")
                summarise(source_id, "failed", stats, started_at)
            else:
                summarise(source_id, "ok" if n_parsed else "no listings", stats, started_at)
                if n_parsed:
                    succeeded_cities.add(search["city"])

    # Groupings are relative to the whole city, so they run once per city
    # after all of its searches, instead of once per search
    for city in sorted(succeeded_cities):
        transform.group_green_density(city)
        transform.group_n_bus_lanes(city)
        transform.flag_price_outliers(city)
    # How São Paulo's sale listings compare with the registered sales, for
    # the negotiation filter. Not worth failing the run over
    if registry.CITY in succeeded_cities:
        try:
            logger.info(f"Registry gaps: {registry.refresh_listing_gaps(db_manager)}")
        except Exception:
            logger.exception("Could not compare the listings with the registered sales")
    if succeeded_cities:
        transform.purge_inactive_listings()

    logger.info("Summary:")
    for search_id, outcome in results.items():
        logger.info(f"\t{search_id}: {outcome}")
    # Shown on the workflow run's page
    step_summary = os.getenv("GITHUB_STEP_SUMMARY")
    if step_summary and summary:
        with open(step_summary, "a", encoding="utf-8") as f:
            f.write(summary_markdown(summary))

    failed = [
        sid for sid, outcome in results.items()
        if outcome in ("failed", "no listings", "blocked")
    ]
    if args.failed_searches_file:
        Path(args.failed_searches_file).write_text("".join(f"{sid}\n" for sid in failed))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
