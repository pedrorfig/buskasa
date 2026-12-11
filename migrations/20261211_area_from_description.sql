-- The area a listing advertises, kept next to the one used for the price per
-- m² (total_area_m2), which can come from its description when that gives a
-- smaller area. Nullable without a default, so adding them rewrites nothing;
-- rows get them the next time their search runs.
ALTER TABLE fact_listings
    ADD COLUMN IF NOT EXISTS advertised_area_m2 real,
    ADD COLUMN IF NOT EXISTS area_source text;

COMMENT ON COLUMN fact_listings.advertised_area_m2 IS
    'Usable area as advertised on the listing, in m2';
COMMENT ON COLUMN fact_listings.area_source IS
    'Where total_area_m2 comes from: listing, total_areas or description';
