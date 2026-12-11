# ETL pipeline to extract listings from ZAP Imóveis website,
# process them and save to the database
import argparse
import json
import logging
import random
import sys
import unicodedata
from pathlib import Path

import yaml
from dotenv import load_dotenv

# Load credentials before src.database creates its engine on import
load_dotenv()

from src import extract, transform  # noqa: E402
from src.classes import ScraperBlockedError, ZapItem, ZapNeighborhood  # noqa: E402

# Configure logging
logging.basicConfig(format="%(asctime)s %(name)-12s %(levelname)-8s %(message)s", level=logging.INFO)
# Create logger object
logger = logging.getLogger(__name__)

DEFAULT_CONFIG = Path(__file__).parent / "config" / "searches.yaml"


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


def scrape_neighborhood(search, neighborhood, min_area, min_price, max_price, session_number):
    """
    Scrape every page of one neighbourhood, clean the listings and save them.

    Returns:
        int: Number of listings parsed, before any cleaning
    """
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
    n_described = 0
    n_area_corrected = 0
    for zap_page in zap_neighborhood.fetch_pages():
        n_scraped += len(zap_page.listings)
        # Create ZapItem object for each item in a page
        for listing in zap_page.listings:
            try:
                item = ZapItem(listing, zap_page)
                zap_page.add_zap_item(item)
                n_described += bool(item._description)
                n_area_corrected += item.area_source == "description"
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
    # A drop in descriptions means the search stopped returning them, and
    # the advertised areas are no longer checked
    logger.info(
        f"\t{n_described} of {n_scraped} listings came with a description; "
        f"corrected the area of {n_area_corrected} from it"
    )
    if n_failed:
        logger.error(f"\t{n_failed} of {n_scraped} listings could not be parsed")
    # Convert output to standard format before saving
    zap_neighborhood.concat_zip_codes()
    zap_neighborhood.concat_listings()
    # Treating listings
    zap_neighborhood.remove_fraudsters()
    zap_neighborhood.remove_outliers()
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
    return n_scraped - n_failed


def same_name(a, b):
    """Whether two place names match, ignoring case, accents and spaces."""
    def normalise(name):
        name = unicodedata.normalize("NFKD", name.strip().casefold())
        return "".join(c for c in name if not unicodedata.combining(c))
    return normalise(a) == normalise(b)


def run_search(search, defaults, session_number, only_neighborhoods=None):
    """
    Run one search from the config over all of its neighbourhoods, or only
    over those in `only_neighborhoods`.

    Returns:
        int: Number of listings parsed, before any cleaning
    """
    min_area = search.get("min_area", defaults["min_area"])
    min_price = search.get("min_price", defaults["min_price"])
    max_price = search.get("max_price", defaults["max_price"])
    if search["business_type"] == "RENTAL":
        max_price = int(max_price / 100)
        min_price = int(min_price / 100)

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
            search, neighborhood, min_area, min_price, max_price, session_number
        )
    return n_parsed


def load_searches(config_path, only=None):
    """Read the search config, keeping only the searches named in `only`."""
    with open(config_path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    searches = config["searches"]
    for search in searches:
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
    if args.neighborhood:
        searches = searches_with_neighborhoods(searches, args.neighborhood)
    # Random session number, shared by every search in this run
    session_number = random.randint(0, 1000000)

    results = {}
    succeeded_cities = set()
    for index, search in enumerate(searches):
        logger.info(f"Running search {search['id']}")
        try:
            n_parsed = run_search(search, defaults, session_number, args.neighborhood)
        except ScraperBlockedError as error:
            # Every later request from this machine would be blocked too
            logger.error(f"{error}. Stopping: the remaining searches would be blocked as well")
            for blocked in searches[index:]:
                results[blocked["id"]] = "blocked"
            break
        except Exception:
            logger.exception(f"Search {search['id']} failed")
            results[search["id"]] = "failed"
            continue
        if n_parsed == 0:
            logger.error(f"Search {search['id']} returned no listings that could be parsed")
            results[search["id"]] = "no listings"
            continue
        results[search["id"]] = f"{n_parsed} listings"
        succeeded_cities.add(search["city"])

    # Groupings are relative to the whole city, so they run once per city
    # after all of its searches, instead of once per search
    for city in sorted(succeeded_cities):
        transform.group_green_density(city)
        transform.group_n_bus_lanes(city)
    if succeeded_cities:
        transform.purge_inactive_listings()

    logger.info("Summary:")
    for search_id, outcome in results.items():
        logger.info(f"\t{search_id}: {outcome}")

    failed = [
        sid for sid, outcome in results.items()
        if outcome in ("failed", "no listings", "blocked")
    ]
    if args.failed_searches_file:
        Path(args.failed_searches_file).write_text("".join(f"{sid}\n" for sid in failed))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
