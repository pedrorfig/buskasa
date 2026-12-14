# Buskasa: plan for a more professional, reliable app (at the same running cost)

## Progress (as of 2026-12-12)

### Done and merged
- **PR #1, Phase 0: ETL running again.**
  - setup-python@v6 with Python 3.12, `config/searches.yaml`, requirements split into app and ETL.
  - Scraper fixed for ZAP's new format; the app cache expires after 6h.
- **PR #2, Phase 1: disk IO cut.**
  - Upserts with a content hash, so unchanged listings write nothing.
  - Soft-deletes plus a purge after 60 days.
  - Groupings write only changed rows, once per city.
  - Indexes, including `fact_listings_app_idx` for the app.
  - Cloudflare block → immediate stop plus a retry job on a fresh runner.
  - Keep-alive workflow and CI tests workflow.
  - Migration `20261210_reduce_disk_io.sql` applied through the connector.
- **One-off cleanup** through the connector: 86,097 listings not seen since the new code went live were deactivated, 21,462 of them shown in the app.
- **PR #3: full coverage.**
  - The price range is split recursively whenever a search would exceed ZAP's 1500-result cap. `search.totalCount` lets an oversized band be found with 1 request.
  - Unit type families in `src/unit_types.py`: flats, penthouses and lofts count as apartments, and two-storey, condominium and village houses as homes. Used for stale removal, the quartile, the outliers and the app filter.
  - Overpass retries on 429/5xx.
  - Outlier filter fixed (`|`).
  - The `precision` reset bug fixed.
- **PR #4: rate limit.** ZAP's Cloudflare allows about 150 requests a minute, so requests are spaced 0.6s apart, with a 60s wait on a 429.
- **PR #6: single neighbourhoods.** `etl.py --neighborhood NAME`, and a comma-separated `neighborhoods` input on the workflow.

- **PR #8: rest of Phase 2.**
  - `etl_runs` table (one row per search per run) plus a summary table on the GitHub run page. Migration `20261211_etl_runs.sql` applied.
  - `address_points` per city in `config/searches.yaml`; Rio has its own.
  - `street_number_is_estimated` flag; estimated numbers left out of the duplicate key.
- **PR #9: map-cell bug.** Bus-lane and greenery figures were looked up from the noised coordinates, so about 1 in 5 listings changed cell, and was rewritten, on every run. They now use the real point.
- **PR #10: duplicate tie-break, plus this plan as `docs/plan.md`.** Twins at the same price no longer swap places between runs; the lowest listing id wins.

### Runs so far
- **First full run** (48670741504): 1h15, 51k saved (all new or changed, as expected on a first run), 38k deactivated.
- **RJ sale with the split and the throttle** (48691331399): 18.5 min, no 429, no truncation. RJ sale active listings went from 7,015 to 15,749. The earlier rerun already logged about 75% of listings as unchanged.
- **Botafogo reruns** (from `etl_runs`): 617 rows written before #9, then 620 and 204 after it. Most of the 204 were twins swapping, fixed in #10.
- **Full run after #10** (48839843546, Dec 11):
  - The first job was blocked by Cloudflare on its first request. The retry job ran all 6 searches in 1h52: no 429, nothing cut off by the cap, 71 parse failures (all our own area/parking checks).
  - SP: 67k saved, **all** written. Expected once: SP hadn't run since the hash changed (precision, #9 cells, #10 twins).
  - RJ apartment sale: 7,087 of 14,776 written (48%), the cells and twins settling. RJ rental: all written, also its first run since the hash change.
  - **The run shows as failed although the retry succeeded**, because the first job's failure marks the whole run.
  - Database: `fact_listings` 249 MB, 207k rows (about 80k active), 34k dead rows, autovacuum ran at the end.
  - Flats and penthouses are still searched for (`get_unit_type_v3`), but ZAP now labels them all `APARTMENT`. The old `FLAT`/`PENTHOUSE` rows are all inactive, so nothing is lost.

### Known quirks, not fixed
- Some listings are offered for both rent and sale under one `listing_id`, so whichever search runs last owns the row (43 moved from RJ rental to RJ sale).
- About 25 listings a run fail our own sanity checks: more than 10 parking spaces, or over 1000 m².

## Next
1. **Show a run as successful when the retry succeeds** (small PR, `.github/workflows/daily_etl.yml` only):
   - Give the scrape step in the `etl` job `id: scrape` and `continue-on-error: true`, so a blocked or failed search no longer fails that job.
   - The `etl` job exports `failed: ${{ steps.scrape.outcome == 'failure' }}`. The failed-searches artifact uploads on `if: steps.scrape.outcome == 'failure'`.
   - The `retry` job runs on `if: needs.etl.outputs.failed == 'true'`; its own failure still fails the run, and GitHub still emails then.
   - Setup failures in the first job (checkout, Python, pip) still fail the run, because only the scrape step continues on error.
   - In the same PR, refresh `docs/plan.md` from this plan.
   - Check: `actionlint` if available, plus a YAML parse. Then the user runs one neighbourhood (e.g. Botafogo) to see a green run. A block only shows on a real run, so the next one that hits a block will show the retry path.
   - **Duplicates that count bathrooms differently** (asked by the user, same PR): two agencies' ads of one Vila Mariana house (same street, number, 240 m², 3 bedrooms) said 1 and 3 bathrooms, so both passed. Bathrooms leave the duplicate key. Among active listings this merges about 4,600 more ads (1,500 of them shown), with a median price gap of 7% between the twins.
   - **Check run after #11 merged (asked by the user: "run the workflow"):**
     - Dispatch `daily_etl.yml` on master with `gh api -X POST repos/pedrorfig/buskasa/actions/workflows/daily_etl.yml/dispatches -f ref=master -f inputs[only]=sp-home-sale -f "inputs[neighborhoods]=Vila Mariana"`. If the token can't dispatch (403), tell the user to start it from the Actions tab with those two inputs.
     - Wait for it with a background `until` loop on the run's status; no polling turns.
     - Report the run's conclusion (green expected unless blocked), its `etl_runs` row (saved, written, deactivated), and the state of the two Rua Caravelas 487 ads: only the R$1,200,000 one should be active.
2. **Next full run** (Monday's schedule or by hand): the first true steady-state check, now that every search has run once after #9 and #10.
   - In `etl_runs`, `written` should be a small share of `saved`. If it isn't, find which columns change: keep a one-off copy of one neighbourhood's hashed columns, rerun it, compare column by column, then drop the copy (ask first, as it writes to production).
   - `n_dead_tup` and size of `fact_listings`, plus the Supabase Disk IO graph (the user checks it in the dashboard).
   - Run time stays well under 180 min; yesterday the retry took 1h52 for everything.
3. **Then:**
   - **Phase 2b, Dec 13 probes:** Caixa's CSV lists are bot-protected (HTTP 403 on GitHub runners; not worked around). Mercado Livre has only 1,623 real-estate listings in all of Brazil and its search needs a token: dropped. **QuintoAndar** answers without a login and adds real inventory: in Pinheiros, of 1,597 sale and 935 rental listings, 470–780 and 400–725 are not on ZAP (+12–20% and +21–38%).
   - **QuintoAndar as a second source** (on the branch): `src/quintoandar.py`; `fact_listings.source` and `duplicate_of` (migration `20261214_listing_source.sql`). Each source deactivates only its own listings. Runs after ZAP for the neighbourhoods under `quintoandar:` in the config (Pinheiros first). A QuintoAndar listing with a ZAP twin is hidden while the twin is active, and the ZAP card links to it. The first Pinheiros run (1,785 listings) linked 81% of them to only 998 ZAP ads with the first rule (area and price ±5%, ≤300 m, several QuintoAndar listings allowed per ZAP ad), so the rule was tightened: same bedrooms, area ±2%, price ±3%, ≤150 m, one-to-one with the closest pairs first. The rerun (49070358947) linked 804 of 1,788 Pinheiros sale apartments one-to-one, 606 of them with the same area and price. It also showed that QuintoAndar gives a home offered for both sale and rent one id, so the rental pass took over 286 sale rows; rentals now get their own id (`qa-<id>-aluguel`).
   - **Price outliers and map colours:** ZAP rentals without a monthly total were saved at R$ 0 and topped the best deals (19 in SP). They now add up rent, condo fee and IPTU, and a listing with no price fails to parse. The neighbourhood outlier filter on price per m² was 1.5 IQR around the quartiles, whose lower fence often fell below zero. It is replaced by a flag, `is_price_outlier`, set once per city at the end of each run (`transform.flag_price_outliers`): within neighbourhood, business type and unit family, a listing is an outlier when its log price per m² is more than 3.5 MADs from the median (the city's MAD for groups under 20 listings), or it has no price. The app leaves flagged listings out; nothing is deactivated, so the rule can be tuned without a new scrape. On Dec 14 data it flags 79 of about 76,000 active listings, all cheap ones. The step reads only indexes (`fact_listings_price_stats_idx`, which replaces the medians index, and a partial index on flagged rows). The map's colour scale runs over the city's 1st–99th percentile instead of min–max. Its failures are recorded in `etl_runs` (`<search>-quintoandar`) without failing the run. Rentals compare QuintoAndar's `totalCost`, like ZAP's monthly total.
   - **Agency sites, Dec 14 probes:** Netimóveis is behind Cloudflare's challenge: dropped. **Loft** serves its search pages with the data as JSON (`__NEXT_DATA__`), 38 cards a page, up to 264 pages, with price and area filters. It groups every agency's ad of one home into a card: Pinheiros has 15,035 sale ads in 10,778 cards and 2,469 rental ads in 1,985 cards. In a sample, 39% of its Pinheiros cards were on ZAP by the twin rule. **Lopes** has a JSON search API, but its Pinheiros search also returns nearby neighbourhoods (55% in Pinheiros), and 29% of its listings were on ZAP. Loft first; Lopes later.
   - **ZAP listings outside the searched neighbourhood** (user report, Dec 14): a ZAP search sometimes returns a listing labelled with another neighbourhood. It was saved under that label, so no search ever deactivated it, and alone in its neighbourhood it always counted as a deal (31 such listings active, 17 shown as deals; one, a reused ad, is now a 36 m² flat on ZAP). A ZAP search now keeps only its own neighbourhood's listings, saved under the search's spelling.
   - **ZIP lookups moved to ViaCEP** (Dec 14): BrasilAberto refused the free key with HTTP 403, from the start of the Dec 14 SP run, and does not accept the paid one (401). Street numbers were estimated without the ZIP's range for the rest of that run. ViaCEP is free, needs no key, works from GitHub's runners and gives the same ranges ("de 612 a 1510 - lado par"). Estimated numbers now also fall on the ZIP's side of the street. The paid key is still read by `extract.get_neighborhoods_from_city_and_state`, only used for a search without a neighbourhood list (none now).
   - **Loft as a third source** (on the branch): `src/loft.py`, runs after ZAP and QuintoAndar for the neighbourhoods under `loft:` in the config (Pinheiros first). One listing per card (`loft-<group key>`, `-aluguel` for rentals), priced at the group's cheapest ad: the asking price for sales, rent plus condo fee and IPTU for rentals. Sales are searched by price band, split in two while a band has more cards than Loft's 264 pages show; rentals are read whole and filtered after. Cards placed in another neighbourhood are left out. Requests are 3 s apart, retried on 429/5xx (Loft answers 502 at times), and stop on 403. A Loft home already held from ZAP or QuintoAndar is linked to it, with the same twin rule; the shared code moved to `src/cross_source.py`, and the ETL's second-source steps now take any source in `etl.EXTRA_SOURCES`. The card's second link names its portal.
   - Also: the QuintoAndar notebook's session cookies (name, email and phone in an expired 2023 token) were stripped; they remain in older commits.
   - ~~Phase 2b: VivaReal~~ **dropped** (probe, Dec 12): same `totalCount` as ZAP in 4 searches, and all but 6 of 2,396 source ids matched. It is the same inventory, so it adds nothing. Next source in order: Caixa CSV;
   - Vila Mariana check after #11 (run 49003046206): green, retry skipped; only the R$1,200,000 Rua Caravelas 487 ad left active;
   - Phase 3: app quick wins. **First PR done on the branch** (user's choice after VivaReal was dropped):
     - sale map colours fixed (read `st.session_state.business_type`);
     - map moved from `Scattermapbox` to `Scattermap` with free Carto tiles, so the app needs no Mapbox token (token removed from `.streamlit/config.toml`);
     - listing count shown as "N anúncios", and an empty result says so instead of failing;
     - `?cidade=sao-paulo&negocio=comprar` links skip the welcome dialog, and choosing there writes them to the address.
     - Merged as PR #12.
   - **Listing cards** (on the branch): the ETL stores the first photo (`photo_url`, migration `20261212_photo_url.sql`), filled in on existing rows without a full rewrite. Beside the map, the 30 best deals of the current filters, each with photo, price, "N% abaixo da mediana do bairro" (median over all active listings of the same kind in the neighbourhood), details and a link.
     Merged as PR #13; full run 49028632473 started to fill in the photos.
   - **All filters in the link** (on the branch): bairro, local, imovel, quartos, area_min/area_max, preco_max, m2_max, verde, movimento, reformado. A link opens with them applied; "Filtrar anúncios" writes them to the address. Only set filters apply, so listings with blank fields are no longer at risk of being hidden. Rentals' price slider now rounds up, so the dearest listing is no longer cut off.
     Merged as PR #14.
   - **Click a listing on the map to see its card** (on the branch): the clicked listing's card shows first, under "Selecionado no mapa", with a blue border; the other markers fade until the map is double-clicked. Merged as PR #15.
   - **Photos:** loaded with `referrerpolicy="no-referrer"`, since ZAP's image server refuses requests from other sites (PR #16); cropped to a 3:2 frame, with the cards under the map on touch screens and windows under 1000px (PR #17).
   - **Listing reports** (on the branch): a "Reportar problema" button on each card (fraud, wrong information, already sold or rented, other, plus a comment). Reports go to `listing_reports` (migration `20261213_listing_reports.sql`). The first pending report on a listing emails the owner through Resend, with a one-time review link (`?revisar=<code>`, stored only as a sha256). Confirming hides the listing from the app for good and clears the app's cache; the ETL never touches the table. At most 5 reports per visitor session. Secrets: `RESEND_API_KEY`, `REPORTS_EMAIL_TO` (and optionally `APP_URL`, `REPORTS_EMAIL_FROM`).
   - Next: Phases 4–6 (login with seen/hidden and alerts, light and negotiation filters, natural-language filter);
   - Phases 4–6.

## Context
Buskasa is a Streamlit app (`streamlit_app.py`, `src/app_classes.py`) that reads from Supabase Postgres. A weekly GitHub Actions ETL (`etl.py`, `src/classes.py`) fills the database. It scrapes ZAP Imóveis's `glue-api`, adds greenery data (Mapbox satellite + Overpass parks) and traffic data (Overpass bus routes), then keeps the cheapest quartile by R$/m².

Current problems, as found in the code and in the CI logs:

1. **The ETL is down.** The last run (Dec 10) failed in `setup python` with `Version 3.12.10 with arch x64 not found`. `actions/setup-python@v3` is too old for the new runner image, and on top of that, Node 20 actions are deprecated. The run before that succeeded in Feb.
2. **Supabase runs out of disk IO, and the cause is in the code:**
   - `ZapNeighborhood.save_listings_to_db` (`src/classes.py:504`) DELETEs and re-INSERTs **every** scraped listing on every run, even unchanged ones. Every run rewrites the table and all its indexes, which creates WAL and dead tuples.
   - `transform.group_green_density` / `group_n_bus_lanes` (`src/transform.py:85,128`) UPDATE **every row of the city** on each of the 6 ETL steps (6× per run). `flag_remodeled_properties` UPDATEs every matching row in the whole table with `ILIKE` (a full scan) and doesn't skip rows already flagged.
   - `bulk_get_analysis_data` / `bulk_get_zip_codes` (`src/database.py`) run `SELECT *` on whole tables. Each `etl.py` invocation is a new process, so this happens 6× per run.
   - `calculate_price_per_area_first_quartile` and `remove_outliers` each run a separate query per neighbourhood. The likely missing indexes on `(city, business_type, neighborhood, unit_type)` would make these full scans.
   - The app's `get_listings` runs `SELECT *`, including the long `description`/`link` HTML, and `st.cache_data` has no TTL.
   - Pool settings `pool_size=10, max_overflow=20` are against the Supavisor transaction pooler (port 6543), for a single-threaded job.
3. **Bugs found:**
   - `remove_outliers` uses `&` where it needs `|`, so it never removes anything (`classes.py:335`).
   - **Map colours use the wrong business type.** The user does pick a business type in the welcome modal. The modal stores it in `st.session_state.business_type`, and also sets `self.business_type` just before `st.rerun()`. But on every rerun `streamlit_app.py` builds a new `App()`, whose `__init__` resets `self.business_type = None`. So `create_listings_map` (`app_classes.py:356`) always takes the rental branch (`// 10`) for colour bins, even for sales. The fix is to read `st.session_state.business_type` there, as the sidebar already does.
   - `get_sat_image` logs with a broken format.
   - The price "quartile" is computed against a `listings_on_db` set that includes stale rows.
   - `requirements.txt` mixes Jupyter packages (`debugpy`, `comm`, …) and `pip-system-certs` into both the app and the ETL.
   - **Estimated street numbers.** `get_street_number` estimates the number when the extracted one is missing or suspicious. This makes sense, but the estimate is stored the same way as a real number and is then used as a dedupe key (`remove_duplicated_listings`). A random estimate can let duplicates through, and it would mislead building-level matching later (Phase 5). The fix is to keep the estimate but add a `street_number_is_estimated` flag, and leave estimated numbers out of dedupe keys and building matching.
   - **Hard-coded search values.** The `user` UUID and `addressPointLat/Lon` in `get_page` seem to be needed by the API, so they stay. They move into per-city config, with Rio's own coordinates. A one-off test checks which values the API actually needs, so a change on ZAP's side is caught early.
4. **Single scraping source, fragile.** It depends on one undocumented endpoint and one set of headers. Proxy code is commented out, and there's no alert when a run fails or returns nothing.

**Goal:** fix reliability first, cut DB IO by an order of magnitude, then add the features on free tiers: auth, seen/hidden listings, alerts, light score, negotiation score, natural-language filters.

---

## Phase 0: Get the ETL running again (small, do first)
- `.github/workflows/daily_etl.yml`:
  - `actions/checkout@v5` and `actions/setup-python@v6` with `python-version: '3.12'` (not a patch pin) and `cache: pip`.
  - Pin `runs-on: ubuntu-24.04`.
  - Move `env:` to job level (it's repeated 6×) and drop unused secrets (`SCRAPER_APIKEY`, `OX_*` are commented out in code).
  - Replace the 6 steps with a **matrix** (`city × unit_type × business_type`) and `fail-fast: false`, so one failing combo doesn't skip the rest. Add `concurrency:` and `timeout-minutes`.
  - The cron `0 15 */7 * *` is not "every 7 days" (it resets monthly). Use `0 6 * * 1`.
- Move the neighbourhood lists out of the YAML into `config/searches.yaml`, read by `etl.py`.
- Split dependencies: `requirements-app.txt` (streamlit, plotly, sqlalchemy, psycopg2, pandas) and `requirements-etl.txt` (cloudscraper, backoff, overpy, pillow, pandas, sqlalchemy). Drop Jupyter/debug packages. Keep the Streamlit Cloud entrypoint working: `requirements.txt` → `-r requirements-app.txt`.
- Add a failure notification: GitHub already emails on failure. Also make `etl.py` exit non-zero when a neighbourhood returns 0 listings unexpectedly. That catches a broken scraper (silent zero results), not just crashes.

## Phase 1: Cut Supabase IO (biggest reliability win, zero cost)
Add a `migrations/` folder of plain SQL files (applied via Supabase SQL editor / MCP):
- **Indexes:**
  - `fact_listings(city, business_type, neighborhood, unit_type)`
  - a partial index for the app query: `(city, business_type) WHERE price_per_area_in_first_quartile`
  - `fact_image_analysis(min_lat, min_lon)` and `fact_traffic_analysis(min_lat, min_lon)` with UNIQUE constraints, so inserts become `ON CONFLICT DO NOTHING`.
- **New columns:** `first_seen_at`, `last_seen_at`, `content_hash`, `is_active` on `fact_listings`.

Code changes:
- **Upsert instead of delete+insert:** replace `save_listings_to_db` with `INSERT … ON CONFLICT (listing_id) DO UPDATE … WHERE fact_listings.content_hash IS DISTINCT FROM EXCLUDED.content_hash`. Unchanged listings then write nothing. Load rows through a temp table plus a single `INSERT … SELECT`, via `psycopg2.extras.execute_values`, instead of `to_sql(method="multi")`.
  - Bump `last_seen_at` only once per run, in one statement per neighbourhood.
- **Soft-delete stale listings:** `remove_stale_listings` sets `is_active=false` (a tiny update) instead of DELETE. A monthly purge removes rows inactive for more than 60 days. This also enables "new listing" alerts and price-drop history.
- **Grouping updates:** run `group_green_density` / `group_n_bus_lanes` **once per city per run**, not per step, and add `WHERE green_density_grouped IS DISTINCT FROM new_value` so only changed rows are written. `flag_remodeled_properties`: compute in Python on `ZapItem` (description is already there) and drop the UPDATE entirely.
- **Read once:** load the image/traffic/zip caches **once per process**, with only the needed columns. Refactor `etl.py` so one process runs all searches in `config/searches.yaml`, which removes the 6× full-table reads and 6× process start-ups. Precompute the quartile/outlier stats with one `percentile_cont` query grouped by neighbourhood, instead of one query per neighbourhood.
- **Pool size:** `pool_size=2, max_overflow=0` for the ETL. For the app, use `NullPool` with the transaction pooler. Make the DB host an env var (`DB_HOST`).
- **App query:** select only the columns it needs, filter `is_active`, and `st.cache_data(ttl=6h)`. Better: a `mv_app_listings` materialized view refreshed once at the end of the ETL, so the app reads one small pre-filtered relation.
- Check with Supabase `get_advisors` (performance) and `pg_stat_statements` before and after.

## Phase 2: Scraper robustness
- Pull the HTTP layer out of `src/classes.py` into `src/sources/zap.py` with one interface, `ListingSource.search(params) -> Iterator[RawListing]`. New sources can then be added without touching the pipeline (see Phase 2b).
- **Parse into a validated model:** a `pydantic` `Listing` model in place of the `ZapItem` getters with `assert`s, so bad listings are logged and counted rather than crashing the item. Keep `get_random_street_number_from_zipcode` for invalid or suspicious numbers, but set `street_number_is_estimated=True` on those listings.
- **Requests:**
  - Retries with backoff that also cover HTTP 403/429/5xx, plus jitter and a polite delay between pages.
  - Random `X-DeviceId`/`user` per run, `addressPoint` per city, and a rotating User-Agent (`fake-useragent` is already a dependency).
  - Proxy only if `ZAP_PROXY_URL` is set (this is already in place).
- **Pagination cap:** the 1500-result cap truncates big neighbourhoods. Split the search by price band, recursively halving the band until results are under 1500, so stale-deletion can run safely everywhere.
- **Overpass/Mapbox calls** currently happen per listing, inside `ZapItem.__init__`. Move them into a post-step that enriches only the *new* grid cells, batched (one Overpass query per bbox cell set). Cache-miss calls then drop sharply.
- **Run summary:** write a `etl_runs` table (run id, combo, listings seen/new/updated/deactivated, errors, duration) and `$GITHUB_STEP_SUMMARY`. The app can show "data updated on …".
- **Tests:** add `tests/` with pytest and recorded JSON fixtures of a ZAP page, covering parsing, dedupe, outliers (catches the `&`/`|` bug) and the bounding box. Add a CI workflow `tests.yml` on push.

## Phase 2b: More listing sources (explore, then add one at a time)
All sources run inside the same free GitHub Action, so they add no hosting cost. Each one becomes a `ListingSource` in `src/sources/`, maps into the shared `Listing` model, and gets a `source` column plus a `source_listing_id`.

Candidates, from cheapest/most stable to hardest:

| Source | Access | Notes |
|---|---|---|
| **VivaReal** | Same `glue-api` as ZAP, `portal=VIVAREAL` | Almost free to add. Same Grupo OLX inventory, with a lot of overlap with ZAP, so cross-source dedupe is needed. |
| **OLX Imóveis** | Public search pages carry the data as embedded JSON (`__NEXT_DATA__`) | Many private sellers that aren't on ZAP. Read the page JSON, not the HTML layout. |
| **QuintoAndar** | Internal JSON search API (`notebooks/scraping_quinto_andar.ipynb` already explores it) | Strong for rentals in SP/RJ. Good photos, useful for the light score. |
| **Mercado Livre Imóveis** | Official REST API (`api.mercadolibre.com`, site MLB, real-estate categories). An app token may be needed; check this. | The only *official* API on this list, so the most stable and the clearest on terms of use. |
| **Caixa (bank-owned properties)** | Public CSV per state from Caixa's property-sales site | Real "bargain" stock, with discount vs. appraisal value already in the data. Fits Buskasa's best-value angle well. |
| **Imovelweb** | Heavy anti-bot protection | Lowest priority. Only worth it with a paid proxy, which would add cost. |
| **Agency sites** (Lopes, Loft, and agencies on CRM platforms like Kenlo/Jetimob) | Many share the same few site templates/JSON endpoints | One scraper per platform can cover dozens of agencies. Loft added (Dec 14); Lopes next. |

Supporting work:
- **Cross-source dedupe / record linkage:** match on rounded lat/lon + area ±3% + bedrooms + price ±5%, and skip estimated street numbers. `notebooks/record_linkage_tests splink.ipynb` already explores `splink` for this. Keep one canonical listing, linked to the URLs of all its sources. In the app, a listing found on several portals with different prices is also a negotiation signal.
- **Per-source health:** an `etl_runs` row per source; a source returning 0 listings, or a parse failure rate above 20%, fails that matrix job.
- **Terms of use:** scraping is a grey area in Brazil. Prefer official APIs/public data (Mercado Livre, Caixa), keep request rates low, store only listing facts plus a link back, never mirror photos, and honour takedown requests.
- **Order:** VivaReal → Caixa CSV → QuintoAndar → Mercado Livre → OLX.

## Phase 3: Frontend: more professional, still free
**Recommendation:** stay on Streamlit while Phases 0–2 land, then decide based on how far the UI needs to go.
- **Quick wins in Streamlit:**
  - Replace `Scattermapbox` (Mapbox token, and plotly's mapbox is deprecated) with `go.Scattermap` / pydeck on MapLibre with free tiles (Carto/OpenFreeMap). This removes Mapbox from the app; Mapbox is kept only in the ETL for satellite images.
  - Add a listing card panel with photo, price, R$/m², a "below the neighbourhood median by X%" badge and the light/negotiation badges.
  - Use `st.query_params` to make filters shareable via URL, and add consistent theming in `.streamlit/config.toml`.
  - Fix the `business_type` colour bug.
- **Later, if you want full control:** Next.js on Vercel's free tier, or a static SvelteKit site, talking straight to Supabase via its REST API with RLS-protected views. This removes the Streamlit server entirely. It's free on Vercel + Supabase free tiers, but it's a rewrite, so it should only happen after the data layer above is solid, since the same views/RPCs serve both.

## Phase 4: User features (Supabase Auth, free tier)
- **Login:** Supabase Auth with magic link / Google. In Streamlit, use `supabase-py` and keep the session in `st.session_state`; or Streamlit's native `st.login` (OIDC) with Google. Anonymous browsing stays the default.
- **Tables** (all RLS-protected by `auth.uid()`):
  - `user_listing_events(user_id, listing_id, event in ('seen','hidden','saved'), created_at)`
  - `user_saved_searches(user_id, filters jsonb, notify bool, last_notified_at)`
- **Seen/hidden:** mark as seen when a listing card is opened. A filter "hide seen" uses one anti-join against the user's events. Add "Saved" and "Hidden" tabs.
- **Alerts:** a final ETL step evaluates each `user_saved_searches` with `notify=true` against listings with `first_seen_at > last_notified_at`. It sends one digest email per user via Resend's free tier (3k emails/month), or Brevo, and updates `last_notified_at`. This runs inside the existing weekly Action, so there's no new infrastructure.

## Phase 5: New smart filters
- **Natural light score** (ETL, only for new listings, CPU-only, free):
  - Download up to ~6 listing photos (the URLs are in the ZAP payload under `medias`) at small size.
  - Compute a brightness/exposure score: mean luminance in HSV/LAB, share of highlight pixels, and window detection by a bright-region heuristic.
  - Store `light_score` and bucket it into "Pouco/Médio/Muito iluminado".
  - Optional later: a small CLIP model (`open_clip` ViT-B/32 on CPU) with prompts like "a bright sunlit room" vs "a dark room", run only on new listings.
  - Also take `floor` and the direction/sun phrases already in the description ("face norte", "sol da manhã") as a cheap boost.
- **Negotiation potential:**
  - **São Paulo:** the Prefeitura publishes ITBI transaction records (declared sale price, address/SQL, area, date) as open data. Load them yearly into `ref_itbi_transactions` with a script, geocode/aggregate by street + number (building) and by H3/grid cell.
  - **Rio:** ITBI guias data is on data.rio.
  - **Score:** compare `listing price/m²` against the median transacted price/m² for the same building (if there are ≥3 sales) or else the neighbourhood cell, adjusted by date. Also count time on market (`listing_date`, `first_seen_at`) and price drops (from the new upsert history). Show it as "Alto/Médio/Baixo potencial de negociação" with the reason.
- Note the ITBI data quality limits (declared values, lag) in the UI tooltip.

## Phase 6: AI filter from natural language
- A text box: "2 quartos perto de parque, tranquilo, até 900 mil em Pinheiros".
- One LLM call converts the text into the existing filter schema: JSON with neighbourhoods, bedrooms, price, area, greenery, movement, remodeled, light, negotiation. Use structured output / tool calling validated by pydantic, and never generate SQL.
- **Cost control:**
  - Use a small, cheap model (e.g. Claude Haiku).
  - Cache by normalized query text in a `nl_query_cache` table.
  - Rate-limit per session and per user (e.g. 20/day anonymous, more for logged-in).
  - Set a hard monthly spend cap on the API key.
  - Expected cost is around cents per thousand queries. This is the one feature with a marginal cost, and it's bounded by the cap.
- The parsed filters are shown as editable chips, so the user sees and corrects what the AI understood. They can also be saved directly as an alert from Phase 4.

---

## Files to change (main ones)
- `.github/workflows/daily_etl.yml` (rewrite), new `.github/workflows/tests.yml`
- `requirements*.txt`, new `config/searches.yaml`, new `migrations/*.sql`
- `etl.py` (single-process loop over the config, run summary)
- `src/database.py` (pool size, `DB_HOST`, upsert helpers; remove the unused `bulk_exists_check`/`bulk_get_data`)
- `src/classes.py` → split into `src/scrapers/zap.py`, `src/models.py`, `src/pipeline.py`
- `src/transform.py` (once-per-city grouping, light score), `src/extract.py` (column-limited app query, Overpass batching)
- `src/app_classes.py` (map, cards, auth, seen/hidden, NL filter box)
- New: `src/enrich/light.py`, `src/enrich/negotiation.py`, `src/notify.py`, `src/nl_filters.py`, `tests/`

## Suggested order
Phase 0 → 1 → 2 (tests alongside) → 2b (one source at a time) → 3 quick wins → 4 → 5 (light score first, then ITBI) → 6. Phases 0–1 are each about a PR. They fix the outage and the IO problem without touching the UI.

## Verification
- **Phase 0:** trigger the workflow with `workflow_dispatch` (start with a single matrix combo and one neighbourhood); setup-python passes and listings are written.
- **Phase 1:**
  - Record Supabase Disk IO and `pg_stat_statements` top queries before and after (via `get_advisors` / `execute_sql`).
  - A second ETL run with no site changes should write about 0 rows to `fact_listings`.
  - Confirm that `EXPLAIN` on the app query uses the partial index.
- **Phase 2:** `pytest` passes on the fixtures. The outlier test fails on the current code and passes after the fix. An `etl_runs` row shows up per combo.
- **App:** `streamlit run streamlit_app.py` locally against the DB: the map loads, filters work, and with login, seen listings are hidden.
- **Alerts:** a saved search with `notify=true` and a forced new listing gets one digest email.
- **NL filter:** a set of about 15 example queries in `tests/test_nl_filters.py` (mocked LLM for CI, plus one live smoke run) maps to the expected filter JSON.
