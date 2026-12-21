-- Sentences turned into filters by Claude (src/nl_filters.py): a cache of
-- the answers, and the count of calls that keeps the cost capped. The
-- sentence itself is not kept, only a hash of it with the city, business
-- type, model and prompt version.
CREATE TABLE IF NOT EXISTS nl_filter_queries (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    query_key text NOT NULL,
    params jsonb NOT NULL,       -- the link words the sentence became
    unmet jsonb NOT NULL DEFAULT '[]',  -- wishes no filter covers
    user_id text,                -- the signed-in user who asked, if any
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS nl_filter_queries_key_idx ON nl_filter_queries (query_key, created_at DESC);
CREATE INDEX IF NOT EXISTS nl_filter_queries_created_idx ON nl_filter_queries (created_at);
-- Written by the app's own database role; out of the public API
ALTER TABLE nl_filter_queries ENABLE ROW LEVEL SECURITY;
