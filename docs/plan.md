# Buskasa: plan for a more professional, reliable app (at the same running cost)

## Progress (as of 2026-12-22)

### Done and merged

**Phase 0–1: ETL running again, disk IO cut**
- **#1:** setup-python@v6 with Python 3.12, `config/searches.yaml`, requirements split into app and ETL, scraper fixed for ZAP's new format, app cache expires after 6h.
- **#2:** upserts with a content hash (unchanged listings write nothing), soft deletes plus a purge after 60 days, groupings written once per city and only where changed, indexes, a retry job on a fresh runner after a Cloudflare block, keep-alive and CI test workflows.
- **#44: stale listings deactivated through the index.** `remove_stale_listings` matched neighbourhood, business type and city with `ilike`, which no index serves, so each call read the whole `fact_listings` table (about 17 MB from disk and 16 s per neighbourhood). From Dec 10 to Dec 21 that one step was 16.7 GB of the database's 27.6 GB of disk reads and 4.3 hours of query time, and it drained Supabase's disk IO budget (warning email Dec 21). The 273 MB table no longer fits in the 224 MB memory cache, so a full read goes to disk. Exact matches use `fact_listings_neighborhood_business_city_idx` and find the same rows, since saved rows carry the search's own spelling.
- **One-off cleanup:** 86,097 listings not seen since the new code went live were deactivated, 21,462 of them shown in the app.

**Phase 2: scraper robustness**
- **#3:** price bands split recursively past ZAP's 1,500-result cap; unit type families (`src/unit_types.py`); Overpass retries; the outlier `&`/`|` bug and the `precision` reset fixed.
- **#4:** ZAP requests 0.6 s apart, a 60 s wait on a 429 (about 150 requests a minute allowed).
- **#5, #7:** taking the area from the description was tried and removed (it broke every listing).
- **#6:** `--neighborhood` and a `neighborhoods` workflow input, to run some neighbourhoods only.
- **#8:** `etl_runs` (one row per search per run) and a summary on the run page; `address_points` per city; `street_number_is_estimated`, left out of the duplicate key.
- **#9:** map cells looked up from the real point, not the noised one (1 in 5 listings was rewritten every run).
- **#10, #11:** the same twin wins every run; bathrooms left out of the duplicate key; a run shows green when the retry succeeds.
- **#22:** ZIP code lookups fail fast: 10 s timeout, 3 tries, each ZIP asked once per run, off after 3 failures in a row.
- **#26:** ZIP code ranges from ViaCEP (free, no key) instead of BrasilAberto, which refused the free key (403) and the paid one (401). Estimated street numbers also fall on their ZIP's side of the street.
- **#25:** a ZAP search keeps only its own neighbourhood's listings. Listings labelled with an unsearched neighbourhood were never deactivated and, alone in their group, always counted as deals; the 31 still active were deactivated by hand.

**Phase 2b: more sources**
- **#19, #21:** QuintoAndar as a second source (`fact_listings.source`, `duplicate_of`). Each source deactivates only its own listings. A home on several portals shows once, with a link to the other portal. Twin rule: same bedrooms, area ±2%, price ±3%, ≤150 m, one-to-one, closest pairs first.
- **#23:** QuintoAndar rentals get their own id (`qa-<id>-aluguel`), so a home for sale and rent is two listings.
- **#24:** Loft as a third source (`src/loft.py`). One listing per Loft card, priced at the group's cheapest ad. Sale searches split by price band past Loft's 264 pages; 3 s between requests. Twin code shared in `src/cross_source.py`; the ETL runs any source in `etl.EXTRA_SOURCES` for the neighbourhoods under its key in the config. Pinheiros only for now, for both QuintoAndar and Loft.
- **Dropped after probes:** VivaReal (same inventory as ZAP), Caixa CSV (bot-protected), Mercado Livre (1,623 listings in all of Brazil, needs a token), Netimóveis (Cloudflare challenge). Lopes works (JSON API) but its neighbourhood search spills into nearby ones: later.

**Phase 3: app**
- **#12:** right sale colours, free Carto map tiles (no Mapbox token in the app), "N anúncios", shareable `?cidade=&negocio=` links.
- **#13–#17:** listing cards with photo, price and "N% abaixo da mediana do bairro"; every filter in the link; clicking a listing on the map shows its card; photos loaded without a referrer, cropped 3:2, cards under the map on phones.
- **#18:** "Reportar problema" on each card. Reports go to `listing_reports`, the owner gets an email (Resend) with a one-time review link, and a confirmed report hides the listing for good.
- **#23:** price outliers flagged once per city at the end of a run (`is_price_outlier`): log price per m² more than 3.5 MADs from the median of its neighbourhood, business type and unit family (the city's MAD for groups under 20), or no price. The app leaves them out. ZAP rentals without a monthly total add up rent, condo fee and IPTU instead of saving R$ 0. Map colours run over the city's 1st–99th percentile.

- **#34, #35:** on Streamlit 1.68 the map fills the window again, and a listing clicked on the map shows its card even after the cards were scrolled.
- **#36: redesign.** A theme in `.streamlit/config.toml` (teal, Inter and Plus Jakarta Sans) and a rewritten `assets/style.css`.
  - **Welcome:** a dialog showing how many deals there are, a city picker, and "Quero comprar" / "Quero alugar".
  - **Sidebar:** the filters grouped as "Onde", "O imóvel", "Diferenciais Buskasa" and "Meus anúncios", with one "Aplicar filtros" button.
  - **Map:** colours by deal tier, with Bom under 30%, Ótimo 30–40% and Excelente 40%+ below the neighbourhood median, set from production percentiles.
  - **Cards:** cleaner, with the deal details under "Por que é um bom negócio?".

### Open
- **Portal filter** (on the branch): "Anunciado no" under "Onde" (ZAP, QuintoAndar, Loft; `?portal=zap|quintoandar|loft`), shown only where the city's deals come from more than one portal (São Paulo for now). A home on several portals is shown once, as one of its ads, and kept when any of its portals is chosen: the deals query now lists each home's portals (its own and its active twins'). Saved searches and alerts apply it too.
- **`ANTHROPIC_API_KEY`** in the Streamlit app's secrets, to turn on the sentence search (#43). A monthly spend limit on the key in the Claude Console is a good guard.
- **Loft São Paulo apartments for sale failed** in the Dec 21 run (the other three Loft searches worked). The reason is only in the retry job's log.
- Delete the `BRASIL_ABERTO_API_KEY_FREE` secret if it is still there (unused since #26).

### Phase 6: natural-language filter (#43, merged; migration applied Dec 21)
- A box at the top of the sidebar, "Descreva o que você procura" (`src/nl_filters.py`). Claude turns the sentence into the link filters with structured output whose choices are the city's own neighbourhoods and street types. The answer is checked again and only link words reach the app, never SQL. The sidebar then shows the filters, with "Entendi: …" and "Sem filtro para: …" for wishes no filter covers (e.g. "perto do metrô"). A sentence naming the other city or buy/rent switches to it and drops the neighbourhoods.
- **Cost:** Claude Haiku 5.5 by default, under US$ 0.001 per new sentence; another model can be set in `NL_FILTER_MODEL` (models that allow it get a refusal fallback). Answers are cached 30 days in `nl_filter_queries`, keyed by a hash of the normalized text, city, business and model (the sentence itself is not kept), so a repeat costs nothing. At most 10 new sentences per session, 30 per signed-in user a day and 200 a day overall (secrets `NL_FILTER_MAX_*`): at most about US$ 0.12 a day.
- Without `ANTHROPIC_API_KEY` the box doesn't show.
- Sidebar filter widgets now carry a version in their keys, so filters set from a sentence or a city switch always show in the widgets (the bedroom pills and price slider kept their old values before).

### Runs
- **First full run** (48670741504): 1h15, 51k saved, 38k deactivated.
- **Full run after #10** (48839843546, Dec 11): the first job was blocked by Cloudflare, the retry ran all 6 searches in 1h52, no 429, nothing cut off by the cap. Every SP row was rewritten once, after the hash changes.
- **Pinheiros with QuintoAndar** (49070358947, Dec 13): 804 of 1,788 QuintoAndar sale apartments linked to a ZAP twin. Found the sale/rental id clash fixed in #23.
- **SP apartments for sale, all 36 neighbourhoods** (49199230842, Dec 14): 55 min, green, retry skipped, no 429, nothing cut off. ZAP: 86,563 scraped, 40,179 saved, 7,658 written (19%), 1,960 deactivated, 43 parse failures (all our own checks). QuintoAndar Pinheiros: 1,815 saved, 443 written, 842 linked to ZAP. 67 SP sale outliers flagged. ZIP lookups were refused from the second minute (fixed by #26).
- **Full run Dec 21** (50824542831): stopped by the job's 3-hour limit at 17:39, with Rio apartments for sale part done and Rio rentals not started, so the closing steps (groupings, outliers, registry gaps, purge) and the first alerts did not run. The sale searches took about twice as long as on Dec 15 (SP apartments ~88 min against 47, RJ 30+ min against 18), while the rentals were unchanged. The database's slowest queries add up to minutes, so the time went to network calls (ZAP pages, Overpass, Mapbox, ViaCEP). The limit is now 330 minutes, and each search's `etl_runs` row is written as it ends, so a stopped run still shows its timings.
- **Full run Dec 21, by hand** (50891448579, after the time-limit fix #42): green. The first runner was blocked by Cloudflare after 6 s; the retry ran all 15 searches in 2h21 (20:26–22:47 UTC), then the alerts job sent the first real alert email.
  - Times back to normal: SP apartments for sale 54 min (88 in the stopped run), rentals 25, houses 16 and 11, RJ apartments for sale 18, rentals 5; QuintoAndar and Loft 2 min or less each.
  - Written was 10–40% of saved (SP apartments for sale: 40,646 saved, 5,970 written, 944 deactivated). Nothing cut off by the cap; 76 parse failures in all.
  - Loft São Paulo apartments for sale failed (see Open).
  - Supabase warned that the disk IO budget was running low; the cause was the stale-listings step, fixed by #44.
- **Database** (Dec 21): `fact_listings` 273 MB, 227k rows (about 81k active); the whole database 377 MB, against 224 MB of memory cache.

### Known quirks, not fixed
- ZAP listings offered for both rent and sale share one `listing_id`, so whichever search runs last owns the row.
- About 25–50 listings a run fail our own checks: more than 10 parking spaces, usable area over total area, no price.
- Agencies reuse ZAP ads for other homes. A reused ad is corrected only at the next weekly run.
- Flats and penthouses are still searched for, but ZAP now labels them all `APARTMENT`.
- **Greenery and bus-lane groups flip between runs.** They rank every active listing in the city with `NTILE`, and many listings share a value (in São Paulo 54 distinct bus-lane counts and 130 greenery values for 65k listings), so ties are split between groups arbitrarily: listings with no nearby bus lane are both "Muito calmo" and "Calmo". About 17,000 rows a city are rewritten each run (about 1 GB of writes since Dec 10). Grouping by value would stop that, but the groups would no longer be even (SP "Muito calmo" would hold 45%, every listing with no bus lane). Left as it is for now (Dec 22, the user's call).
- `extract.get_neighborhoods_from_city_and_state` still uses the BrasilAberto paid key; it only runs for a search without a neighbourhood list (none now).

### Phase 5: negotiation and registered sales (São Paulo)
- **ITBI loader** (#27, merged; loaded in production Dec 14, run 49293184721: 222,166 sales, 68,028 buildings, 33,701 stretches): São Paulo publishes every transfer it taxed (ITBI) as one spreadsheet per year, updated monthly: address, declared price, date, IPTU built area, use, standard and year built, without names. `itbi.py` (monthly workflow `itbi.yml`, `--dry-run` to only read) keeps sales of whole homes ("Compra e venda", apartment or house, full share, declared price at least half the reference value, R$ 300–60,000 per built m²) from the last three calendar years. It saves a summary per building (`ref_itbi_buildings`: street key and number, sales, median and quartiles of price per built m², last sale, year built, standard, latest 5 sales) and per 200 street numbers (`ref_itbi_stretches`). Migration `20261218_itbi.sql`. Street names are compared without type, titles or accents (`street_key`: "AV VER JOSE DINIZ" = "Avenida Vereador José Diniz").
  - Dry run on the real files (Dec 14): 3 files (2024 to Nov 2026), 222,166 home sales (173,058 apartments), 68,028 buildings (15,376 with 3+ sales), 33,701 stretches; median R$ 4,836 per built m²; 46 s and 550 MB on a runner. About 25 MB in the database.
  - Unchanged files are not downloaded; only new or changed rows are written; a load reading under 20,000 sales saves nothing. The files have quirks it handles: a 2024 sheet without headers, a 2026 header spelt "pardão", file names holding the date they were made instead of the year.
  - **Street name or CEP?** (Dec 14, asked by the user) Matching ZAP sale listings with a real street number to the buildings: by street name and number 7,024 of 13,237, by CEP and number 5,681; both agree on 5,451, street only 1,573, CEP only 230. The city's side is consistent either way (68,028 buildings by street, 68,038 by CEP; 16 buildings with more than one CEP). The ads' CEPs are the weak side: 15,190 of 60,302 end in "000", a whole-street or area CEP rather than the stretch's. So: street name and number first, CEP and number as a fallback (7,254 matched, +3%), indexed by `ref_itbi_buildings_zip_idx`.
  - In the probe, 6,821 of 13,237 ZAP sale listings with a real street number matched a building with sales (5,149 with 3+); 85% of all SP listings are on a street with 10+ sales. 25,909 rows saved before #8 have no estimated-number flag yet.
- **Card insights** (#28, merged): each São Paulo card shows what the registry says about the listing (`src/registry.py`, read only for the ≤31 cards shown and cached 6h):
  - the building's sales when the ad has a real street number (by street, else by CEP): "7 vendas registradas neste prédio desde jan/2024 · mediana R$ 1,2 mi", year built and IPTU standard with its grade ("Residencial vertical, padrão B"), and the latest 5 sales in an expander;
  - otherwise its stretch of street (200 numbers, same unit family, 5+ sales), which also covers estimated numbers;
  - for sales, a badge comparing the asking price per m² with the registered sales (building with 3+ sales of the same family, or the stretch): gray within 5%, orange above, green below.
  - **Area factor:** the registry's area is the IPTU built area, common areas included, so the ad's R$/m² is divided first by the median ratio (registered built area / ad area) measured on buildings that have both, per neighbourhood and family with 15+ buildings, else the city's (`ref_itbi_area_factors`, refreshed by every `itbi.py` run). The help icon says so.
  - Stretches are now split by family (houses and flats on one stretch sell for very different R$/m²), and standards keep their grade: migration `20261219_itbi_stretch_types_and_area_factors.sql`.
  - **Loaded Dec 14** (run 49296670082, migration applied): 37,875 stretches by family; standards with their grade ("Residencial vertical, padrão B" the commonest for flats). Apartment area factor 1.46 for the city (3,333 buildings), 20 neighbourhoods from 1.24 (Bela Vista) to 1.75 (Campo Belo). Houses have no factor yet (under 15 matched buildings), so their cards show the sales but no comparison.
  - Rough check by CEP and number: of 961 matched apartments shown as deals, the median asks 2% below their building's sales (43% below, 19% in line, 38% above); the 3,453 not shown ask a median 37% above.
- **Stretch median per m²** (#30): the card compares with the stretch's median price per m², not its median price, since flats differ in size.
- **ITBI retry** (#29, merged): the city's page refused a runner (403) on the first try, twice so far. A failed load is now run again on a fresh runner by a `retry` job, as the listings ETL does; the run fails only if the retry fails.
- **Negotiation filter** (#31, merged; migration applied Dec 16, 79,056 starting prices): "Potencial de negociação" in the sidebar (Qualquer / Médio ou alto / Alto, `?negociacao=medio|alto`) and a badge with its reasons on the card. Signs and points (`src/negotiation.py`):
  - **time on market**, from the portal's creation date (else when we first saw it): sales 1 year +1, 2 years +2; rentals 90 days +1, 180 +2 (about the oldest third and sixth of the deals shown). A re-listed ad starts over, so this is a lower bound;
  - **price cut** of 2% or more from the highest price seen: +2. Prices are recorded by a trigger on `fact_listings` into `fact_listing_prices` (only real changes cost a row), seeded with the active listings' current prices, so cuts show from the next runs on;
  - **several ads of the same home** (`n_ads`, `highest_ad_price`, counted when removing duplicates, plus a twin on another portal): +1, or +2 when another ad asks 5–50% more. These columns are compared, not hashed, so only homes with several ads are rewritten once;
  - **asking above the registered sales** (São Paulo sales, `fact_listing_registry`, refreshed after each listings run and each ITBI load): 15% above +1, 30% +2.
  - "Alto" from 4 points, "Médio" from 2. No points means we know too little, so there is no "Baixo". Check on Dec 14 data with the signs available then (time and registry): 2,023 of 11,236 SP sale deals "Médio", 6 "Alto".
  - Migration `20261220_negotiation.sql`. The ITBI run that fills the registry gaps (49695024760) was refused by the city (403) on its first try; the new retry job took over.
- **One-plan buildings** (#37, #38, merged; stored gaps refreshed Dec 19): a building whose recent sales (3 or more) are all within ±15% of their median built area, with a built-area to ad-area ratio of 0.95 to 2.0, is compared by total price instead of R$/m² with the neighbourhood's area factor. That factor had shown −26% for a flat priced like its building's sales. The refresh after #38 compared 27,881 listings and wrote 2,220 gaps.

### Phase 4: users (#32, merged; migration applied Dec 16)
- **Sign in with Google** through Streamlit's own `st.login` (Authlib). Off until `[auth]` and `[auth.google]` are in the app's secrets (`.streamlit/secrets.toml.example` says how to make the Google OAuth client). Anonymous browsing is unchanged.
- **Signed in:** "Salvar" and "Ocultar" on each card; a listing opened from the map is marked "Já visto"; "Meus anúncios" in the filters: only saved, hide hidden (on by default), hide seen. These are personal, so not in the link.
- **Saved searches** ("Minhas buscas"): saves the applied filters (the page's link parameters) under a name, up to 20, listed as links; `notify` and `last_notified_at` wait for the alerts.
- Tables `app_users` (keyed by the identity token's subject), `user_listing_marks`, `user_listing_views`, `user_saved_searches`, all with RLS and no policies (the app writes them server-side). Migration `20261221_users.sql`; code in `src/users.py`.
- **Sign-in fix** (#33, merged): signing in failed with "400: 'NoneType' object does not support item assignment". Streamlit 1.44 keeps the login state with no session, and Authlib 1.6.6 and later write into that session. Rather than pin an old Authlib, the app moves to Streamlit 1.68, whose login runs on Starlette with a real session (plus `httpx`, which its login needs): `st.experimental_user` becomes `st.user`, `use_container_width` becomes `width="stretch"`, and the stylesheet's logo and selected-card rules follow 1.68's page structure. Checked locally with a stand-in sign-in provider: sign in, save, hide, save a search, sign out.
- **Email alerts for saved searches** (#39, #40, merged; migration `20261222_alerts.sql` applied Dec 19; Gmail secrets set and tested Dec 20). Sent through Gmail with an app password, since Resend's shared sender only delivers to the account owner.
  - An `alerts` job runs after the weekly listings run, full runs only. It sends one email per user covering every search with alerts on.
  - A listing counts as new when it was first seen after the search's last alert, or after it was saved. Listings the user hid or already opened are left out. Each search shows its 6 best, plus a link for the rest.
  - A search's last alert time moves on only once its email is sent, so a failed email goes out the next week. At most 300 emails per run (Gmail allows about 500 a day). Without `GMAIL_USER`/`GMAIL_APP_PASSWORD` nothing is sent. The logs show counts only.
  - In the app, each saved search has a bell to turn its alerts on or off, and "Avisar por e-mail" (on by default) appears when saving. The stop link in each email (`?parar_alertas=<token>`, also sent as List-Unsubscribe) turns off all of that user's alerts.
  - The link filters now live in `src/filters.py` and the deals query in `src/listings.py`, shared by the app and the alerts, so an email shows exactly what the search's link shows.
  - **Sign-in fix (#40):** the code signs in with `AUTH PLAIN` only. `smtplib`'s `login()` tried another method on a connection Gmail had already closed, so a refusal (535) looked like a dropped connection.
  - **"Test alert email" workflow** (started by hand, `python -m src.alerts --test`): signs in on both of Gmail's ports and reports each step as annotations (never the secrets). Then it sends one sample alert to `GMAIL_USER` itself, marking nothing as sent.
  - Searches saved before #39 keep alerts off until their bell is turned on.

## Next
1. **Monday's run (Dec 28), the first with #44:**
   - the Supabase Disk IO graph against Dec 21's, and the stale-listings step's reads in `pg_stat_statements`;
   - each search's time in `etl_runs` (the sale searches should be faster: each neighbourhood waited about 16 s on that step);
   - `written` stays a small share of `saved`; `n_dead_tup` and table size;
   - the alerts job's counts, and whether Loft São Paulo apartments for sale works again.
2. **Fix the Loft sale search** once its error is known from the log.
3. **Negotiation levels** after a few runs of price history: how many deals reach "Médio" and "Alto" once price cuts show.
4. **Small data fixes:** a one-off backfill of the estimated-number flag for the 25,909 rows saved before #8; a street-level registry fallback for QuintoAndar and Loft listings.
5. **More neighbourhoods on QuintoAndar and Loft**, one batch at a time. Two batches on the branch (Dec 22), the eleven São Paulo neighbourhoods with most ZAP listings after Pinheiros: Vila Mariana, Perdizes, Jardim Paulista, Bela Vista and Ipiranga, then Vila Olímpia, Vila Clementino, Campo Belo, Itaim Bibi, Consolação and Cerqueira César; about an hour more a run in all. Next candidates: Vila Nova Conceição, Cambuci, Aclimação, Paraíso, Santa Cecília, Moema. Adding all 36 at once could add 3–4 hours. A neighbourhood a source fails on (e.g. a name Loft spells otherwise) is now skipped with a warning annotation, and the others still run; every failed search also leaves an annotation with its error, readable through the API (the log isn't). Check each neighbourhood's numbers after the run, then the next batch. Then Lopes, restricted to listings in the searched neighbourhood.
6. **Phase 5, natural light score.**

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
- **Order:** VivaReal → Caixa CSV → QuintoAndar → Mercado Livre → OLX. *(Dec 14: VivaReal, Caixa, Mercado Livre and Netimóveis dropped; QuintoAndar and Loft added; Lopes next, OLX untried.)*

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
