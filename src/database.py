import hashlib
import json
import logging
import math
import os
import time
from contextlib import contextmanager
from functools import lru_cache
from typing import Optional

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import Engine, MetaData, Table, create_engine
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.pool import QueuePool

# Configure logging
logging.basicConfig(
    format="%(asctime)s %(name)-12s %(levelname)-8s %(message)s", level=logging.INFO
)
logger = logging.getLogger(__name__)

load_dotenv()

# Supabase transaction pooler for the project
DEFAULT_DB_HOST = "aws-0-sa-east-1.pooler.supabase.com"


class DatabaseManager:
    """Centralized database connection manager with connection pooling"""

    def __init__(self):
        self._engine = self._create_engine()

    def _create_engine(self) -> Engine:
        """Create a SQLAlchemy engine with connection pooling"""
        user = os.environ["DB_USER"]
        password = os.environ["DB_PASS"]
        host = os.getenv("DB_HOST") or DEFAULT_DB_HOST
        port = int(os.getenv("DB_PORT") or 6543)

        db_uri = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/postgres"

        # The ETL is single-threaded and the app runs one query at a time per
        # session, so a few connections are enough. Supavisor (the pooler)
        # multiplexes them onto the database anyway.
        engine = create_engine(
            db_uri,
            future=True,
            poolclass=QueuePool,
            pool_size=2,
            max_overflow=3,
            pool_pre_ping=True,
            pool_recycle=3600,
        )
        return engine

    @contextmanager
    def get_connection(self):
        """Context manager for database connections"""
        conn = self._engine.connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def get_transaction(self):
        """Context manager for database transactions"""
        with self._engine.begin() as conn:
            yield conn

    def get_engine(self) -> Engine:
        """Get the database engine"""
        return self._engine

    def dispose(self):
        """Dispose of the engine and close all connections"""
        if self._engine:
            self._engine.dispose()
            self._engine = None


class DataCache:
    """Centralized data cache to reduce database I/O"""

    def __init__(self):
        self._cache = {}
        self._cache_ttl = {}
        self.default_ttl = 3600  # 1 hour in seconds

    def get(self, key: str):
        """Get data from cache if it exists and is not expired"""
        if key in self._cache:
            if time.time() < self._cache_ttl.get(key, 0):
                logger.info(f"Cache hit for {key}")
                return self._cache[key]
            else:
                # Cache expired, remove it
                del self._cache[key]
                if key in self._cache_ttl:
                    del self._cache_ttl[key]
        return None

    def set(self, key: str, value, ttl: Optional[int] = None):
        """Set data in cache with optional TTL"""
        self._cache[key] = value
        ttl = ttl or self.default_ttl
        self._cache_ttl[key] = time.time() + ttl
        logger.info(f"Cached {key} for {ttl} seconds")

    def clear(self):
        """Clear all cached data"""
        self._cache.clear()
        self._cache_ttl.clear()
        logger.info("Cache cleared")


class BulkDataOperations:
    """Optimized bulk operations for database interactions"""

    def __init__(self, db_manager, data_cache):
        self.db_manager = db_manager
        self.data_cache = data_cache

    def bulk_get_zip_codes(self) -> pd.DataFrame:
        """Get all zip codes in a single query with caching"""
        cache_key = "all_zip_codes"
        cached_result = self.data_cache.get(cache_key)
        if cached_result is not None:
            return cached_result

        with self.db_manager.get_connection() as conn:
            result = pd.read_sql(
                "SELECT zip_code, complement FROM dim_zip_code",
                con=conn,
                index_col="zip_code",
            )

        # Cache for longer since zip codes don't change often
        self.data_cache.set(cache_key, result, ttl=7200)  # 2 hours
        return result

    def bulk_get_analysis_data(self) -> dict:
        """Get image and traffic analysis data in a single operation"""
        cache_key = "analysis_data"
        cached_result = self.data_cache.get(cache_key)
        if cached_result is not None:
            return cached_result

        with self.db_manager.get_connection() as conn:
            image_analysis = pd.read_sql(
                """SELECT id, min_lat, max_lat, min_lon, max_lon, green_density, is_next_to_park
                FROM fact_image_analysis""",
                con=conn,
                index_col="id",
            )
            traffic_analysis = pd.read_sql(
                """SELECT id, min_lat, max_lat, min_lon, max_lon, n_nearby_bus_lanes
                FROM fact_traffic_analysis""",
                con=conn,
                index_col="id",
            )

        result = {
            "image_analysis": image_analysis,
            "traffic_analysis": traffic_analysis
        }

        self.data_cache.set(cache_key, result)
        return result

    def add_to_cached_analysis(self, kind: str, rows: pd.DataFrame):
        """
        Add rows just saved to the database to the cached analysis data, so
        the next neighbourhoods of this run see them without a reread.

        Args:
            kind (str): "image_analysis" or "traffic_analysis"
            rows (DataFrame): Rows that were saved
        """
        cached = self.data_cache.get("analysis_data")
        if cached is None or rows.empty:
            return
        cached[kind] = pd.concat([cached[kind], rows], ignore_index=True).drop_duplicates(
            subset=["min_lat", "min_lon"], ignore_index=True
        )


def _to_db_value(value):
    """Convert a pandas/numpy value into something psycopg2 can store."""
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    if value is pd.NaT or value is pd.NA:
        return None
    return value


def dataframe_to_records(df: pd.DataFrame) -> list:
    """Turn a DataFrame into a list of dicts of plain Python values."""
    return [
        {column: _to_db_value(value) for column, value in row.items()}
        for row in df.to_dict("records")
    ]


def _hashable(value):
    """
    Normalise a value for hashing. Numbers become rounded floats, so 2, 2.0
    and a float read back from a `real` column all hash the same: the same
    value can arrive as an int from the API and as a float from the database.
    """
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float)):
        return round(float(value), 4)
    return str(value)


def content_hash(record: dict, columns: list) -> str:
    """Hash of a record's values in `columns`, to detect changed listings."""
    payload = json.dumps([_hashable(record.get(column)) for column in columns])
    return hashlib.md5(payload.encode("utf-8")).hexdigest()


@lru_cache(maxsize=None)
def _reflect_table(name: str) -> Table:
    """Load a table's definition from the database, once per process."""
    return Table(name, MetaData(), autoload_with=db_manager.get_engine())


def upsert_listings(conn, records: list, update_columns: list, backfill_columns=(),
                    compared_columns=()) -> int:
    """
    Insert listings, or update the existing row when its content changed.

    A listing seen again unchanged writes nothing, which is what keeps disk
    IO low: the old delete-and-reinsert rewrote every row on every run.
    A listing that comes back after being deactivated is reactivated.

    Args:
        conn: Open connection inside a transaction
        records (list): Rows as dicts, each with a `content_hash`
        update_columns (list): Columns to overwrite when the row changed
        backfill_columns (list): Columns outside the hash, also written when
            the row has none yet: adding one then fills old rows once,
            without rewriting rows that already have it
        compared_columns (list): Columns outside the hash, written whenever
            they differ from the stored value

    Returns:
        int: Number of rows inserted or updated
    """
    if not records:
        return 0
    table = _reflect_table("fact_listings")
    statement = pg_insert(table)
    set_ = {column: statement.excluded[column] for column in update_columns}
    set_["content_hash"] = statement.excluded.content_hash
    set_["is_active"] = True
    set_["deactivated_at"] = None
    where = (table.c.content_hash.is_distinct_from(statement.excluded.content_hash)) | (
        table.c.is_active.is_(False)
    )
    for column in backfill_columns:
        set_[column] = statement.excluded[column]
        where = where | (table.c[column].is_(None) & statement.excluded[column].is_not(None))
    for column in compared_columns:
        set_[column] = statement.excluded[column]
        where = where | table.c[column].is_distinct_from(statement.excluded[column])
    statement = statement.on_conflict_do_update(
        index_elements=["listing_id"],
        set_=set_,
        where=where,
    ).returning(table.c.listing_id)
    written = 0
    # One statement per chunk keeps RETURNING simple and the payload bounded
    for start in range(0, len(records), 500):
        result = conn.execute(statement.values(records[start:start + 500]))
        written += len(result.fetchall())
    return written


def insert_ignoring_duplicates(conn, table_name: str, records: list, key: list) -> int:
    """
    Insert rows, skipping those whose `key` columns already exist.

    Returns:
        int: Number of rows actually inserted
    """
    if not records:
        return 0
    table = _reflect_table(table_name)
    statement = (
        pg_insert(table)
        .values(records)
        .on_conflict_do_nothing(index_elements=key)
        .returning(*[table.c[column] for column in key])
    )
    return len(conn.execute(statement).fetchall())


# Create global instances
db_manager = DatabaseManager()
data_cache = DataCache()
bulk_ops = BulkDataOperations(db_manager, data_cache)
