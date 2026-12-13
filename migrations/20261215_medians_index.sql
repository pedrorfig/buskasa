-- The app's neighbourhood medians read price_per_area of every active
-- listing of a city and business type. Without an index for that, Postgres
-- read the whole table (about 20 s for São Paulo sales). This one holds only
-- active, non-twin listings and carries price_per_area, so the medians are
-- computed from the index alone.
CREATE INDEX IF NOT EXISTS fact_listings_medians_idx
    ON fact_listings (city, business_type, neighborhood, unit_type)
    INCLUDE (price_per_area)
    WHERE is_active AND duplicate_of IS NULL;

-- Reading from the index alone needs the table's pages marked all-visible,
-- which VACUUM does. Production was vacuumed by hand right after (all rows
-- had just been rewritten by the photo backfill); autovacuum keeps it so.
-- In production: 4.8 MB, and the app's São Paulo sale query went from about
-- 20 s to 1.5 s.
