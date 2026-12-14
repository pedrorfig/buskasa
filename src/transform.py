import logging
import textwrap
import pandas as pd
from sqlalchemy import text
from src.database import db_manager
import src.extract as extract
from src.unit_types import UNIT_TYPE_FAMILIES

# Configure logging
logging.basicConfig(format="%(asctime)s %(name)-12s %(levelname)-8s %(message)s", level=logging.INFO)
# Create logger object
logger = logging.getLogger(__name__)

# Price outliers (see flag_price_outliers): a listing is one when its log
# price per m² is more than OUTLIER_MADS median absolute deviations from its
# group's median. MAD_SCALE puts the MAD on the scale of a standard deviation.
OUTLIER_MADS = 3.5
MAD_SCALE = 1.4826
# Groups smaller than this use the city's spread instead of their own
OUTLIER_MIN_GROUP = 20
# So a group of near-identical prices does not flag everything else
OUTLIER_MIN_MAD = 0.05


def convert_to_dataframe(data):
    """
    Simple function to convert the data from objects to a pandas DataFrame
    Args:
        data (list of ZapItem): Empty default dictionary
    """
    # Iterate through your objects
    obj_data = []
    for obj in data:
        # Get all attributes of the current object using vars()
        object_dict = vars(obj)
        # Append the dictionary to the data list
        obj_data.append(object_dict)
    # Create a DataFrame from the list of dictionaries
    df = pd.DataFrame(obj_data)
    cols_to_drop = []
    for col in df.columns:
        if col.startswith('_'):
            cols_to_drop.append(col)
    df = df.drop(columns=cols_to_drop)
    return df


def wrap_string_with_fill(text, width):
    wrapped_text = textwrap.fill(text, width)
    return wrapped_text.replace('\n', '<br>')


def define_bounding_box(latitude, longitude, height=0.01, width=0.01):
    # Calculate the minimum and maximum latitude

    latitude_multiplier = latitude // height
    longitude_multiplier = longitude // width

    min_lat = round(latitude_multiplier * height, 3)
    max_lat = round(min_lat + height, 3)

    # Calculate the minimum and maximum longitude
    min_lon = round(longitude_multiplier * width, 3)
    max_lon = round(min_lon + width, 3)

    return min_lat, max_lat, min_lon, max_lon


def calculate_green_density(image):

    if image is not None:
        # Convert the image to RGB mode
        image = image.convert("RGB")

        # Get the size of the image
        width, height = image.size

        # Initialize counters
        total_pixels = width * height
        green_pixels = 0
        # Iterate over each pixel in the image
        for x in range(width):
            for y in range(height):
                # Get the RGB values of the pixel
                r, g, b = image.getpixel((x, y))
                # Check if the pixel is green
                threshold = 10
                if (g > r + threshold):
                    green_pixels += 1

        # Calculate the tree density
        green_density = green_pixels / total_pixels
    else:
        green_density = 0
    return green_density



def group_green_density(city):
    """Group green density into quartiles with optimized database access"""
    logger.info("Grouping green_density into quartiles")
    with db_manager.get_transaction() as conn:
        query = text(
            """with quartile_green_density as (select
                        CASE
                            WHEN NTILE(3) OVER (
                            ORDER BY
                                green_density
                            ) = 3 THEN 'Bastante Verde'
                            WHEN NTILE(3) OVER (
                            ORDER BY
                                green_density
                            ) = 2 THEN 'Moderadamente Verde'
                            WHEN NTILE(3) OVER (
                            ORDER BY
                                green_density
                            ) = 1 and is_next_to_park is False THEN 'Pouco Verde'
                            WHEN is_next_to_park is True THEN 'Moderadamente Verde'
                        END as green_density_grouped,
                        listing_id
                        from
                        fact_listings
                        where city = :city and is_active
                        )
                        UPDATE fact_listings SET green_density_grouped = quartile_green_density.green_density_grouped
                        FROM quartile_green_density
                        WHERE fact_listings.listing_id = quartile_green_density.listing_id
                        and city = :city
                        -- Only write rows whose group changed
                        and fact_listings.green_density_grouped
                            IS DISTINCT FROM quartile_green_density.green_density_grouped;
        """)
        parameters = {
            "city": city,
        }
        result = conn.execute(query, parameters)
        logger.info(f"\tUpdated {result.rowcount} listings")
    return result.rowcount

def group_n_bus_lanes(city):
    """Group nearby bus lanes into quartiles with optimized database access"""
    logger.info("Grouping n_nearby_bus_lanes into quartiles")
    with db_manager.get_transaction() as conn:
        query = text(
            """WITH quartile_n_nearby_bus_lanes AS (
                        select CASE
                                    WHEN NTILE(4) OVER (ORDER BY n_nearby_bus_lanes) = 1 THEN 'Muito Calmo'
                                    WHEN NTILE(4) OVER (ORDER BY n_nearby_bus_lanes) = 2 THEN 'Calmo'
                                    WHEN NTILE(4) OVER (ORDER BY n_nearby_bus_lanes) = 3 THEN 'Movimentado'
                                    WHEN NTILE(4) OVER (ORDER BY n_nearby_bus_lanes) = 4 THEN 'Agitado'
                                END as n_nearby_bus_lanes_grouped,
                                listing_id
                        from fact_listings
                        where city = :city and is_active
                        )
                    UPDATE fact_listings SET n_nearby_bus_lanes_grouped = quartile_n_nearby_bus_lanes.n_nearby_bus_lanes_grouped
                    FROM quartile_n_nearby_bus_lanes
                    WHERE fact_listings.listing_id = quartile_n_nearby_bus_lanes.listing_id
                    and city = :city
                    -- Only write rows whose group changed
                    and fact_listings.n_nearby_bus_lanes_grouped
                        IS DISTINCT FROM quartile_n_nearby_bus_lanes.n_nearby_bus_lanes_grouped;
                """)
        parameters = {
            "city": city,
        }
        result = conn.execute(query, parameters)
        logger.info(f"\tUpdated {result.rowcount} listings")
    return result.rowcount

def flag_price_outliers(city):
    """
    Set is_price_outlier on the city's active listings. Listings are compared
    within their group: business type, neighbourhood and unit family
    (apartments or houses), with ZAP and QuintoAndar pooled. QuintoAndar
    listings with a ZAP twin are left out: the app hides them anyway.

    With x = ln(price per m²), m the group's median of x and
    MAD = 1.4826 * median(|x - m|), a listing is an outlier when
    |x - m| > OUTLIER_MADS * MAD, or when it has no price. Groups with fewer
    than OUTLIER_MIN_GROUP priced listings use the city's MAD (each listing's
    distance from its own group's median). Only rows whose flag changes are
    written.
    """
    logger.info("Flagging price outliers")
    with db_manager.get_transaction() as conn:
        result = conn.execute(
            text(
                """
                WITH priced AS MATERIALIZED (
                    -- Read from fact_listings_price_stats_idx alone
                    SELECT listing_id, business_type, neighborhood,
                           unit_type = ANY(:homes) AS is_home, price_per_area
                    FROM fact_listings
                    WHERE city = :city AND is_active AND duplicate_of IS NULL
                ),
                logs AS MATERIALIZED (
                    SELECT business_type, neighborhood, is_home, ln(price_per_area) AS x
                    FROM priced
                    WHERE price_per_area > 0
                ),
                groups AS MATERIALIZED (
                    SELECT business_type, neighborhood, is_home, count(*) AS n,
                           percentile_cont(0.5) WITHIN GROUP (ORDER BY x) AS m
                    FROM logs
                    GROUP BY 1, 2, 3
                ),
                deviations AS MATERIALIZED (
                    SELECT l.business_type, l.neighborhood, l.is_home, abs(l.x - g.m) AS dev
                    FROM logs l JOIN groups g USING (business_type, neighborhood, is_home)
                ),
                group_mad AS (
                    SELECT business_type, neighborhood, is_home,
                           :mad_scale * percentile_cont(0.5) WITHIN GROUP (ORDER BY dev) AS mad
                    FROM deviations
                    GROUP BY 1, 2, 3
                ),
                city_mad AS (
                    SELECT business_type,
                           :mad_scale * percentile_cont(0.5) WITHIN GROUP (ORDER BY dev) AS mad
                    FROM deviations
                    GROUP BY 1
                ),
                limits AS MATERIALIZED (
                    SELECT g.business_type, g.neighborhood, g.is_home, g.m,
                           greatest(CASE WHEN g.n >= :min_group THEN gm.mad ELSE cm.mad END,
                                    :min_mad) AS mad
                    FROM groups g
                    JOIN group_mad gm USING (business_type, neighborhood, is_home)
                    JOIN city_mad cm USING (business_type)
                ),
                outliers AS MATERIALIZED (
                    SELECT p.listing_id
                    FROM priced p
                    LEFT JOIN limits lim USING (business_type, neighborhood, is_home)
                    WHERE CASE
                        WHEN p.price_per_area IS NULL OR p.price_per_area <= 0 THEN true
                        WHEN lim.m IS NULL THEN false
                        ELSE abs(ln(p.price_per_area) - lim.m) > :mads * lim.mad
                    END
                ),
                -- Only this run's outliers and the rows flagged before are
                -- read, and only those whose flag changes are written
                changes AS (
                    SELECT listing_id, true AS is_outlier FROM outliers
                    UNION ALL
                    SELECT listing_id, false
                    FROM fact_listings
                    WHERE city = :city AND is_price_outlier
                    AND listing_id NOT IN (SELECT listing_id FROM outliers)
                )
                UPDATE fact_listings f
                SET is_price_outlier = c.is_outlier
                FROM changes c
                WHERE f.listing_id = c.listing_id
                AND f.is_price_outlier IS DISTINCT FROM c.is_outlier
                """
            ),
            {
                "city": city,
                "homes": list(UNIT_TYPE_FAMILIES["HOME"]),
                "mads": OUTLIER_MADS,
                "mad_scale": MAD_SCALE,
                "min_group": OUTLIER_MIN_GROUP,
                "min_mad": OUTLIER_MIN_MAD,
            },
        )
        logger.info(f"\tUpdated {result.rowcount} listings")
    return result.rowcount


def purge_inactive_listings(days=60):
    """
    Delete listings that have been inactive (gone from the website) for more
    than `days` days. Recently deactivated rows are kept, so a listing that
    reappears is reactivated instead of inserted again.
    """
    logger.info(f"Purging listings inactive for more than {days} days")
    with db_manager.get_transaction() as conn:
        result = conn.execute(
            text(
                """
                DELETE FROM fact_listings
                WHERE NOT is_active
                AND deactivated_at < now() - make_interval(days => :days)
                """
            ),
            {"days": days},
        )
        logger.info(f"\tDeleted {result.rowcount} listings")
    return result.rowcount
