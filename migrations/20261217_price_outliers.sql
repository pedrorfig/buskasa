-- Listings priced far from their neighbours (see transform.flag_price_outliers)
-- are flagged instead of deactivated, so the rule can be tuned without a new
-- scrape. The ETL sets the flag at the end of each run; the app leaves flagged
-- listings out of the deals.
ALTER TABLE fact_listings
    ADD COLUMN IF NOT EXISTS is_price_outlier boolean NOT NULL DEFAULT false;

-- The medians index plus listing_id, so the flagging step reads its
-- statistics and its outliers from the index alone. It replaces
-- fact_listings_medians_idx, which the app's medians query then uses instead.
CREATE INDEX IF NOT EXISTS fact_listings_price_stats_idx
    ON fact_listings (city, business_type, neighborhood, unit_type)
    INCLUDE (price_per_area, listing_id)
    WHERE is_active AND duplicate_of IS NULL;
DROP INDEX IF EXISTS fact_listings_medians_idx;

-- The few rows flagged, to unflag those back in line without a table scan
CREATE INDEX IF NOT EXISTS fact_listings_price_outlier_idx
    ON fact_listings (city) WHERE is_price_outlier;
