-- Stretches of street are split by unit family: houses and flats on the same
-- stretch sell for very different prices per m². The table is rebuilt by the
-- next forced load (itbi.py --force).
DROP TABLE IF EXISTS ref_itbi_stretches;
CREATE TABLE ref_itbi_stretches (
    city text NOT NULL,
    street_key text NOT NULL,
    -- street_number / 200, rounded down
    stretch integer NOT NULL,
    -- APARTMENT or HOME
    unit_type text NOT NULL,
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
    PRIMARY KEY (city, street_key, stretch, unit_type)
);
ALTER TABLE ref_itbi_stretches ENABLE ROW LEVEL SECURITY;

-- How much larger the IPTU built area of São Paulo's registered sales is than
-- the area ads give, per neighbourhood and unit family. The built area
-- includes the unit's share of common areas (halls, garages, leisure), so a
-- price per built m² is compared with an ad's price per m² divided by this
-- factor. Measured by itbi.py on buildings that have both registered sales
-- and our listings: the median of (sales' median built area / listings'
-- median area). neighborhood '' holds the whole city's factor, the fallback.
CREATE TABLE IF NOT EXISTS ref_itbi_area_factors (
    city text NOT NULL,
    neighborhood text NOT NULL,
    unit_type text NOT NULL,
    factor real NOT NULL,
    n_buildings integer NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (city, neighborhood, unit_type)
);

ALTER TABLE ref_itbi_area_factors ENABLE ROW LEVEL SECURITY;
