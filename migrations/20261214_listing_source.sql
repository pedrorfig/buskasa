-- Listings come from more than one portal. Existing rows are ZAP's; a
-- constant default adds the column without rewriting the table.
ALTER TABLE fact_listings ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'zap';

-- A listing that is also on another portal: the id of its twin there (the
-- ZAP listing a QuintoAndar one duplicates). The app shows one of the two.
ALTER TABLE fact_listings ADD COLUMN IF NOT EXISTS duplicate_of text;

-- The app looks up the twins of the ZAP listings it shows
CREATE INDEX IF NOT EXISTS fact_listings_duplicate_of_idx
    ON fact_listings (duplicate_of) WHERE duplicate_of IS NOT NULL;

-- A new column has no statistics until the next analyze: without them the
-- planner took every row for a twin and scanned the table for the app
ANALYZE fact_listings;
