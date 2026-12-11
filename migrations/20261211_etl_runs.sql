-- One row per search per ETL run: what it scraped, saved and deactivated.
-- Written once at the end of each run by etl.py (record_runs).
CREATE TABLE IF NOT EXISTS etl_runs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id text,                 -- GITHUB_RUN_ID, null for local runs
    search_id text NOT NULL,     -- id from config/searches.yaml
    neighborhood_filter text,    -- the --neighborhood names, if any
    started_at timestamptz NOT NULL,
    finished_at timestamptz NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('ok', 'failed', 'no listings', 'blocked')),
    neighborhoods integer NOT NULL DEFAULT 0,  -- neighbourhoods finished
    truncated integer NOT NULL DEFAULT 0,      -- of those, cut by the 1500-result cap
    scraped integer NOT NULL DEFAULT 0,        -- listings returned by the API
    parse_failed integer NOT NULL DEFAULT 0,
    saved integer NOT NULL DEFAULT 0,          -- listings kept after cleaning
    written integer NOT NULL DEFAULT 0,        -- of those, new or changed rows
    deactivated integer NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS etl_runs_started_at_idx ON etl_runs (started_at DESC);

-- Only the ETL (as the database owner) reads and writes it; keep it out of
-- the public API, like fact_listings
ALTER TABLE etl_runs ENABLE ROW LEVEL SECURITY;

-- Whether a listing's street number was estimated from its ZIP code because
-- the listing gave none, or a placeholder. Set when the row is inserted.
ALTER TABLE fact_listings ADD COLUMN IF NOT EXISTS street_number_is_estimated boolean;
