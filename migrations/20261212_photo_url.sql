-- The listing's first photo at card size, for the app's listing cards.
-- Not part of the content hash: the ETL fills it in on rows that lack it,
-- so existing listings get one on their next run without a full rewrite.
ALTER TABLE fact_listings ADD COLUMN IF NOT EXISTS photo_url text;
