-- Home sales registered with São Paulo's transfer tax (ITBI), from the
-- city's open data, summed up per building and per stretch of street.
-- Filled by itbi.py (monthly workflow); read by the app to compare a
-- listing's price with what homes nearby actually sold for.
--
-- Prices are declared by the buyer and the area is the IPTU built area,
-- which includes the unit's share of common areas: it is larger than the
-- area ads give, so prices per built m² run lower than asking prices per m².

-- One row per building (street and number) with at least one sale
CREATE TABLE IF NOT EXISTS ref_itbi_buildings (
    city text NOT NULL,
    -- Street name without type, titles or accents (src/itbi.py street_key)
    street_key text NOT NULL,
    street_number integer NOT NULL,
    street_name text,
    zip_code text,
    -- APARTMENT or HOME, whichever most of its sales were
    unit_type text,
    n_sales integer NOT NULL,
    median_price bigint,
    median_built_area real,
    median_price_per_built_area real,
    p25_price_per_built_area real,
    p75_price_per_built_area real,
    first_sale_date date,
    last_sale_date date,
    year_built smallint,
    -- IPTU's construction standard, e.g. "Residencial vertical - padrão C"
    standard text,
    -- The latest sales, newest first: [{"date", "price", "built_area"}]
    recent_sales jsonb,
    content_hash text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (city, street_key, street_number)
);

-- A building is found by its street name and number first, and by CEP and
-- number when the ad's street name is spelt differently
CREATE INDEX IF NOT EXISTS ref_itbi_buildings_zip_idx
    ON ref_itbi_buildings (zip_code, street_number);

-- One row per stretch of 200 street numbers (São Paulo numbers houses by
-- metres from the street's start), for listings whose building has no sales
CREATE TABLE IF NOT EXISTS ref_itbi_stretches (
    city text NOT NULL,
    street_key text NOT NULL,
    -- street_number / 200, rounded down
    stretch integer NOT NULL,
    street_name text,
    n_buildings integer NOT NULL,
    n_sales integer NOT NULL,
    median_price bigint,
    median_built_area real,
    median_price_per_built_area real,
    p25_price_per_built_area real,
    p75_price_per_built_area real,
    first_sale_date date,
    last_sale_date date,
    content_hash text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (city, street_key, stretch)
);

-- The files loaded, to skip a run when none has changed
CREATE TABLE IF NOT EXISTS ref_itbi_files (
    url text PRIMARY KEY,
    size bigint,
    last_modified text,
    etag text,
    n_sales integer,
    loaded_at timestamptz NOT NULL DEFAULT now()
);

-- Only the server-side database users read and write them
ALTER TABLE ref_itbi_buildings ENABLE ROW LEVEL SECURITY;
ALTER TABLE ref_itbi_stretches ENABLE ROW LEVEL SECURITY;
ALTER TABLE ref_itbi_files ENABLE ROW LEVEL SECURITY;
