-- What the negotiation filter reads (see src/negotiation.py).

-- The same home is often advertised by several agencies. The ETL keeps the
-- cheapest ad of each home; these say how many ads it had and the dearest
-- one's price. Compared directly rather than hashed, so adding them only
-- rewrites the rows of homes with several ads.
ALTER TABLE fact_listings
    ADD COLUMN IF NOT EXISTS n_ads smallint NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS highest_ad_price integer;

-- Every price a listing was seen at, from its first sight on. Written by a
-- trigger, so every source records it and only real changes cost a row.
CREATE TABLE IF NOT EXISTS fact_listing_prices (
    listing_id text NOT NULL,
    seen_at timestamptz NOT NULL DEFAULT now(),
    price integer NOT NULL,
    PRIMARY KEY (listing_id, seen_at)
);
ALTER TABLE fact_listing_prices ENABLE ROW LEVEL SECURITY;

CREATE OR REPLACE FUNCTION record_listing_price() RETURNS trigger
LANGUAGE plpgsql SET search_path = public AS $$
BEGIN
    IF NEW.price IS NOT NULL THEN
        INSERT INTO fact_listing_prices (listing_id, price) VALUES (NEW.listing_id, NEW.price)
        ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS listing_price_inserted ON fact_listings;
CREATE TRIGGER listing_price_inserted AFTER INSERT ON fact_listings
    FOR EACH ROW EXECUTE FUNCTION record_listing_price();
DROP TRIGGER IF EXISTS listing_price_changed ON fact_listings;
CREATE TRIGGER listing_price_changed AFTER UPDATE OF price ON fact_listings
    FOR EACH ROW WHEN (OLD.price IS DISTINCT FROM NEW.price)
    EXECUTE FUNCTION record_listing_price();

-- The prices active listings have now, as their first: history starts here
INSERT INTO fact_listing_prices (listing_id, seen_at, price)
SELECT listing_id, coalesce(first_seen_at, now()), price
FROM fact_listings
WHERE is_active AND price IS NOT NULL
ON CONFLICT DO NOTHING;

-- How each São Paulo sale listing's asking price compares with the sales
-- registered in its building or stretch of street (src/registry.py),
-- refreshed after each listings run and each ITBI load. Only listings the
-- registry can compare are here.
CREATE TABLE IF NOT EXISTS fact_listing_registry (
    listing_id text PRIMARY KEY,
    -- building or stretch
    level text NOT NULL,
    n_sales integer NOT NULL,
    -- The asking price per m² against the sales, in percent: 15 is 15 percent above
    gap_pct smallint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE fact_listing_registry ENABLE ROW LEVEL SECURITY;
