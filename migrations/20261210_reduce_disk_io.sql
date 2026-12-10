-- Reduce disk IO on Supabase: soft deletes, change detection, and indexes
-- that match the ETL's and the app's queries.
-- Applied through the Supabase connector on 2026-12-10.

-- 1. Listing lifecycle. All additive: existing rows count as active.
--    first_seen_at stays NULL for rows that predate this migration, so it
--    does not rewrite the whole table; new rows get now().
alter table fact_listings add column if not exists is_active boolean not null default true;
alter table fact_listings add column if not exists first_seen_at timestamptz;
alter table fact_listings alter column first_seen_at set default now();
alter table fact_listings add column if not exists deactivated_at timestamptz;
-- Hash of the listing's content: an upsert only rewrites a row when it changed
alter table fact_listings add column if not exists content_hash text;

-- 2. Indexes on fact_listings.
--    The ETL filters on neighbourhood + business type + city (+ unit type)
--    for stale detection, outliers and quartiles. This replaces the index on
--    neighbourhood alone, which it covers.
create index if not exists fact_listings_neighborhood_business_city_idx
    on fact_listings (neighborhood, business_type, city);
drop index if exists fact_listings_neighborhood_idx;
--    The app loads the active best-value listings of one city and business type
create index if not exists fact_listings_app_idx
    on fact_listings (city, business_type)
    where price_per_area_in_first_quartile and is_active;

-- 3. One row per grid cell in the analysis caches, so the ETL can insert
--    with ON CONFLICT DO NOTHING instead of piling up duplicates.
delete from fact_traffic_analysis a
    using fact_traffic_analysis b
    where a.min_lat = b.min_lat and a.min_lon = b.min_lon and a.id > b.id;
create unique index if not exists fact_traffic_analysis_cell_key
    on fact_traffic_analysis (min_lat, min_lon);

delete from fact_image_analysis a
    using fact_image_analysis b
    where a.min_lat = b.min_lat and a.min_lon = b.min_lon and a.id > b.id;
create unique index if not exists fact_image_analysis_cell_key
    on fact_image_analysis (min_lat, min_lon);
-- Never used (0 scans); the unique index above serves the same lookups
drop index if exists idx_fact_image_analysis_lat_lon;
