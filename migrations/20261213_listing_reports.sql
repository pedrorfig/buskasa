-- Listings reported by visitors as fraud or wrong information. The first
-- report on a listing emails the owner a one-time review link; a confirmed
-- report hides the listing from the app. The ETL never writes here, so a
-- re-scrape cannot bring a hidden listing back.
CREATE TABLE IF NOT EXISTS listing_reports (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    listing_id text NOT NULL,
    reason text NOT NULL
        CHECK (reason IN ('fraud', 'wrong_info', 'unavailable', 'other')),
    comment text CHECK (char_length(comment) <= 1000),
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'confirmed', 'rejected')),
    -- sha256 of the review link's code; the code itself is only in the email
    review_token_hash text NOT NULL UNIQUE,
    emailed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    reviewed_at timestamptz
);

CREATE INDEX IF NOT EXISTS listing_reports_listing_status_idx
    ON listing_reports (listing_id, status);

-- Only the app's server-side database user reads and writes it
ALTER TABLE listing_reports ENABLE ROW LEVEL SECURITY;
