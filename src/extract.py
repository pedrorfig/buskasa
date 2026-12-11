import io
import os

import backoff

import pandas as pd
import requests as r
from dotenv import load_dotenv
from PIL import Image
from sqlalchemy import  text
import overpy
import logging

from src.database import db_manager
from src.unit_types import UNIT_TYPE_FAMILIES

# Configure logging
logging.basicConfig(format="%(asctime)s %(name)-12s %(levelname)-8s %(message)s", level=logging.INFO)
# Create logger object
logger = logging.getLogger(__name__)


load_dotenv()

def get_neighborhoods_from_city_and_state(state, city):
    """
    Downloads all neighborhood names for a given city
    """
    city_id = get_city_id_from_city_and_state_names(state, city)
    response = r.get(
        f"https://api.brasilaberto.com/v1/districts/{city_id}",
        headers={"Bearer": os.environ["BRASIL_ABERTO_API_KEY_PAID"]},
    )
    city_neighborhood_data = response.json()
    neighborhoods = sorted(
        pd.DataFrame.from_dict(city_neighborhood_data.get("result"))["name"].tolist()
    )
    return neighborhoods


def get_city_id_from_city_and_state_names(state, city):
    """Get city ID from city and state names with optimized database access"""
    with db_manager.get_transaction() as conn:
        # Checking for existing listing_ids on the database according
        # to the specified filters
        filter_conditions = {"city": city, "state": state}
        city_id_dataframe = pd.read_sql(
            """
            SELECT
                city_id
            from
                dim_cities
            JOIN dim_states on dim_states.state_short = dim_cities.state_short
            WHERE
                city_name = %(city)s
                and state_name = %(state)s
            LIMIT 1
                """,
            con=conn,
            params=filter_conditions,
        )

    city_id = city_id_dataframe.iloc[0, 0]
    return city_id


def create_db_engine(
    user=os.environ["DB_USER"], password=os.environ["DB_PASS"], port=6543
):
    """
    DEPRECATED: Use db_manager.get_engine() instead.
    Creates engine needed to create connections to the database
    with the credentials and parameters provided.

    Args:
        user (str): Database username credential
        password (str): Database password credential
        port (int): Source port for database connection
    Returns:
        SQLAlchemy engine object
    Notes:
        This function is deprecated in favor of the DatabaseManager singleton
    """
    logger.warning("create_db_engine is deprecated. Use db_manager.get_engine() instead.")
    return db_manager.get_engine()

def get_sat_image(min_lat, max_lat, min_lon, max_lon):
    # Define the URL template
    url_template = "https://api.mapbox.com/styles/v1/{username}/{style_id}/static/[{min_lon},{min_lat},{max_lon},{max_lat}]/{width}x{height}@2x?access_token={access_token}"

    # Define the variable values
    username = "mapbox"
    style_id = "satellite-v9"
    width = 500
    height = 500
    access_token = os.getenv('MAPBOX_TOKEN')
    # Replace the variables in the URL template
    url = url_template.format(
        username=username,
        style_id=style_id,
        min_lat=min_lat,
        max_lat=max_lat,
        min_lon=min_lon,
        max_lon=max_lon,
        width=width,
        height=height,
        access_token=access_token
    )

    # Send the GET request
    response = r.get(url)

    # Check the response status code
    if response.status_code == 200:
        # Process the response data
        image = Image.open(io.BytesIO(response.content))
    else:
        logger.error(f"Mapbox API call failed with status code {response.status_code}")
        image = None
    return image

OVERPASS_URL = "https://overpass-api.de/api/interpreter"
# Overpass rejects requests without a meaningful User-Agent
OVERPASS_HEADERS = {"User-Agent": "buskasa-etl/1.0 (real estate research)"}


def _overpass_error_is_permanent(error):
    """
    Retry only what Overpass returns when it is busy or down (429 and 5xx,
    or no response at all); a bad query (4xx) would fail again.
    """
    response = getattr(error, "response", None)
    if response is None:
        return False
    return not (response.status_code == 429 or response.status_code >= 500)


@backoff.on_exception(
    backoff.expo,
    r.exceptions.RequestException,
    max_tries=5,
    max_time=300,
    giveup=_overpass_error_is_permanent,
)
def query_overpass(query):
    """
    Run an Overpass QL query and return the parsed overpy Result.

    overpy 0.7 sends its requests through urllib, whose default User-Agent is
    now refused by Overpass with HTTP 406, so the request is issued with
    requests (carrying an explicit User-Agent) and only the parsing is
    delegated to overpy.

    Args:
        query (str): Query body in Overpass QL
    """
    response = r.post(
        OVERPASS_URL,
        data=f"[out:json];{query}".encode("utf-8"),
        headers=OVERPASS_HEADERS,
        timeout=180,
    )
    response.raise_for_status()
    return overpy.Overpass().parse_json(response.text)


def get_n_bus_lines(min_lat, max_lat, min_lon, max_lon):
    bbox = [*map(lambda x: str(x), [min_lat, min_lon, max_lat, max_lon])]
    query = f'relation["route"="bus"]({",".join(bbox)});out;'

    # Execute the query
    result = query_overpass(query)

    # Output the number of bus stops
    return len(result.relations)

def is_next_to_park(lat, lon):
    query = f'nwr["leisure"="park"](around:1000, {lat}, {lon});out;'

    # Execute the query
    result = query_overpass(query)

    next_to_park = False
    for way in result.ways:
        if (way.tags.get('park:type') == 'city_park') or \
            ((way.tags.get('leisure') == 'park') and ('Parque' in way.tags.get('name', ''))):
            next_to_park = True
    for relation in result.relations:
        if relation.tags.get('leisure') == 'park':
            next_to_park = True
    return next_to_park


def add_green_density_to_db(min_lat, max_lat, min_lon, max_lon, green_density):
    """Add green density analysis to database using optimized connection"""

    with db_manager.get_transaction() as conn:
        query = text(
        """
        INSERT INTO fact_image_analysis (min_lat, max_lat, min_lon, max_lon, green_density)
        VALUES (:min_lat, :max_lat, :min_lon, :max_lon, :green_density)
        """)
        conn.execute(
            query,
            parameters={
                "min_lat": min_lat,
                "max_lat": max_lat,
                "min_lon": min_lon,
                "max_lon": max_lon,
                "green_density": green_density,
            }
        )
    return

def get_unique_cities_from_db():
    """
    Read house listings from db table with optimized database access
    Returns:
        DataFrame with unique cities
    """
    with db_manager.get_connection() as conn:
        unique_cities = pd.read_sql(
            """
            SELECT DISTINCT city
            FROM fact_listings
            """,
            con=conn,
        )
    return unique_cities

def get_unit_type(unit_type):
    """
    Get the unity type
    """
    if unit_type in ["APARTMENT", "HOME"]:
        return unit_type
    else:
        raise ValueError(f"Invalid unit type: {unit_type}")
    # if unit_type == "APARTMENT":
    #     return ",".join(["APARTMENT"] * 5)
    # elif unit_type == "HOME":
    #     return ",".join(["HOME"] * 4)
    # else:
    #     raise ValueError(f"Invalid unit type: {unit_type}")

def get_unit_type_v3(unit_type):
    """
    Get the unit type v3
    """
    if unit_type == 'APARTMENT':
        return 'APARTMENT,UnitType_NONE,PENTHOUSE,FLAT,LOFT'
    elif unit_type == 'HOME':
        return 'HOME,TWO_STORY_HOUSE,CONDOMINIUM,VILLAGE_HOUSE'
    else:
        raise ValueError(f"Invalid unit type: {unit_type}")

def get_unit_type_family(unit_type):
    """
    Unit types a search for APARTMENT or HOME brings back, see src.unit_types
    """
    try:
        return list(UNIT_TYPE_FAMILIES[unit_type])
    except KeyError:
        raise ValueError(f"Invalid unit type: {unit_type}") from None


def get_unit_subtype(unit_type):
    """
    Get the unity subtype
    """
    if unit_type == "APARTMENT":
        return "APARTMENT,UnitSubType_NONE,DUPLEX,TRIPLEX|STUDIO|PENTHOUSE|FLAT"
    elif unit_type == "HOME":
        return "UnitSubType_NONE,TWO_STORY_HOUSE,SINGLE_STOREY_HOUSE,KITNET|TWO_STORY_HOUSE|CONDOMINIUM|VILLAGE_HOUSE"
    else:
        raise ValueError(f"Invalid unit type: {unit_type}")
