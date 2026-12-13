-- QuintoAndar gives a home offered for both sale and rent a single id, so
-- the rental pass took over sale rows stored as qa-<id>. Rentals now have
-- their own id, qa-<id>-aluguel: rename the rental rows already stored. The
-- sale rows taken over come back as qa-<id> on the next sale run.
UPDATE fact_listings
SET listing_id = listing_id || '-aluguel'
WHERE source = 'quintoandar' AND business_type = 'RENTAL'
  AND right(listing_id, 8) <> '-aluguel';

UPDATE listing_reports r
SET listing_id = r.listing_id || '-aluguel'
FROM fact_listings l
WHERE l.listing_id = r.listing_id || '-aluguel'
  AND left(r.listing_id, 3) = 'qa-' AND right(r.listing_id, 8) <> '-aluguel';
