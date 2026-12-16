-- Signed-in users (Google, through Streamlit's st.login) and what they keep:
-- listings saved, hidden and seen, and saved searches. The app writes these
-- server-side with its own database role; RLS with no policies keeps them
-- out of the public API.

CREATE TABLE IF NOT EXISTS app_users (
    -- The identity token's subject: stable for the Google account
    user_id text PRIMARY KEY,
    email text NOT NULL,
    name text,
    created_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE app_users ENABLE ROW LEVEL SECURITY;

-- One mark per listing: saved or hidden (saving a hidden listing unhides it)
CREATE TABLE IF NOT EXISTS user_listing_marks (
    user_id text NOT NULL REFERENCES app_users ON DELETE CASCADE,
    listing_id text NOT NULL,
    mark text NOT NULL CHECK (mark IN ('saved', 'hidden')),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, listing_id)
);
ALTER TABLE user_listing_marks ENABLE ROW LEVEL SECURITY;

-- Listings whose card the user opened from the map
CREATE TABLE IF NOT EXISTS user_listing_views (
    user_id text NOT NULL REFERENCES app_users ON DELETE CASCADE,
    listing_id text NOT NULL,
    seen_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, listing_id)
);
ALTER TABLE user_listing_views ENABLE ROW LEVEL SECURITY;

-- The filters of a search, as its link's parameters (cidade, negocio,
-- bairro...), under a name. notify and last_notified_at are for the alerts
-- to come.
CREATE TABLE IF NOT EXISTS user_saved_searches (
    search_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id text NOT NULL REFERENCES app_users ON DELETE CASCADE,
    name text NOT NULL,
    params jsonb NOT NULL,
    notify boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    last_notified_at timestamptz,
    UNIQUE (user_id, name)
);
ALTER TABLE user_saved_searches ENABLE ROW LEVEL SECURITY;
