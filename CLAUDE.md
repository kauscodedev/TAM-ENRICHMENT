# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

---

# Spyne HubSpot Enrichment — Project Context

## Goal
Enrich HubSpot company records (auto dealerships) by scraping their websites and writing structured data back to HubSpot and Supabase.

## Scope (verified 2026-05-28)
Starting from 168k raw HubSpot companies, filtered down to:

| Segment | Count | Filter |
|---|---|---|
| Independent | 51,345 | website_status=Relevant AND domain known AND type=Independent |
| Franchise | 23,474 | website_status=Relevant AND domain known AND type=Franchise |
| **Total in scope** | **74,819** | |

Remaining ~93k records excluded (no domain, or website_status ≠ Relevant) — nothing to scrape.

## Progress (as of 2026-05-28)
- **50 Independent companies** processed and stored (HubSpot + Supabase)
- Full Independent run: **not yet started** (51,295 remaining)
- Franchise run: **not yet started**

---

## Fields Being Enriched

### 7 leadership-tracked dashboard fields (the `TARGET_FIELDS` — these drive fill-rate reporting)

| Field | HubSpot Property | Type | How it's filled |
|---|---|---|---|
| Street address | `address` | string | scraped |
| City | `city` | string | scraped |
| ZIP | `zip` | string | scraped |
| Phone | `phone` | string | scraped (also written digits-only to `boardline_number`) |
| State | `state_drop_down` | **enumeration** (50 US states + Ontario) | **derived** from `state` via `to_state_dropdown()` |
| Country | `country_dropdown` | **enumeration** (~80 full country names) | **derived** from `country` via `to_country_dropdown()` |
| Coast | `coast` | **enumeration** (East/West/Central) | **derived** from `state` via `to_coast()` (US only) |

The three enum/derived fields are filled **first from data HubSpot already has** (no network), then re-derived from any newly scraped `state`/`country`. Enum helpers return `None` on no-match so an invalid option is never written (HubSpot 400s the whole update otherwise). DC and non-Ontario Canadian provinces have no `state_drop_down` option → left blank; `coast` is US-only (blank for Ontario/non-US).

### Bonus / legacy fields (still written when found, NOT in the dashboard target set)

| Field | HubSpot Property | Supabase Column | Notes |
|---|---|---|---|
| State (free-text) | `state` | `state` | 2-letter US abbreviation; source for the dropdown/coast derivation |
| Country (free-text) | `country` | `country` | Defaults to "US"; source for `country_dropdown` |
| Phone (numeric) | `boardline_number` | `boardline_number` | Digits only — HubSpot type is number |
| Logo | `hs_logo_url` | `hs_logo_url` | og:image → twitter:image → favicon |
| LinkedIn | `linkedin_company_page` | `linkedin_company_page` | Footer social link |
| Rooftop count | ~~`potential_rooftops`~~ (read-only) | `scraped_rooftop_count` | Count of LocalBusiness schema.org entries |

`potential_rooftops` is a **calculated read-only property** in this HubSpot portal — never attempt to write it. Scraped rooftop count goes to Supabase only.

**State→Coast mapping** is time-zone-based by majority zone (`STATE_TO_COAST` in `enrich_companies.py`): West = Pacific/Mountain/AK/HI, Central = Central TZ, East = Eastern TZ. This is a business choice — adjust the three lists if leadership defines coasts differently.

---

## Data Flow

```
Per company (skip entirely if all 7 TARGET_FIELDS already filled):
    │
    ├─ Step 1: derive enums from EXISTING props ($0, no network)
    │       state → state_drop_down, state → coast, country → country_dropdown
    │
    ├─ Step 2: scrape ONLY if a SCRAPE_FIELD (address/city/state/zip/phone) is blank
    │   ├─ free scrape (httpx + BeautifulSoup) — homepage only
    │   │       schema_org(100) · microdata(90) · footer_regex(80) · page_regex(50)
    │   ├─ Firecrawl fallback (if no street address)
    │   │       /map → score URLs (1 credit) + /extract LLM (1 credit)
    │   └─ Apify Google Places fallback (if address OR phone still missing)
    │           Google Maps Scraper, top result, DOMAIN-MATCH guarded
    │
    ├─ Step 3: re-derive enums from any newly scraped state/country
    │
    └─ write → Supabase company_enrichments (full record) + HubSpot (writable fields)
```

**Fill-only, never overwrite.** The pipeline is a gap-filler, not a refresher:
- A company is **skipped entirely** if all 7 `TARGET_FIELDS` are populated (`missing_target_fields()` empty → `enrich_company` returns `None`).
- Scraping only fires when a `SCRAPE_FIELD` is blank; a company missing only a derivable enum (e.g. blank `coast` but state present) is filled with **zero network calls**.
- Final guard deletes any field in `TARGET_FIELDS ∪ ADDRESS_FIELDS` that was *not* blank, so existing values are never clobbered.
- `boardline_number`, `hs_logo_url`, `linkedin_company_page`, `scraped_rooftop_count` are intentionally **ungated** — written whenever found.

> ⚠️ This reverses the earlier "always overwrite, data is stale" design. The module docstring (`enrich_companies.py:15-16`) and runtime behavior now both describe fill-only — they are in sync as of the "Sync enrichment pipeline: fill-only docs" commit.

---

## Scraping Strategy

### Page Walk
Calibration on 50 companies showed **0 hits from intermediate pages** (`/contact`, `/about`, etc. via free scraping). Sites that don't expose schema.org on their homepage also don't produce regex-matchable text on those pages (JS-rendered maps, embedded widgets). Firecrawl's `/map` already discovers the right contact URL.

**Current PAGE_ORDER = `[""]` (homepage only)**

If a full address isn't found on homepage → go straight to Firecrawl fallback.

### Address Extractors (per page, scored highest → lowest)

| Extractor | Score | Method | Hit rate (n=50) |
|---|---|---|---|
| `schema_org` | 100 | JSON-LD `LocalBusiness`/`AutoDealer` (handles `@graph`) | 22% |
| `microdata` | 90 | HTML5 `itemtype="...PostalAddress"` | 4% |
| `footer_regex` | 80 | Full US address regex inside `<footer>` | 2% |
| `page_regex` | 50 | Full US address regex on entire page text | 26% |
| `firecrawl` | — | `/map` + LLM `/extract` fallback | 26% |

Requires **all of street + city + state + zip** to count as a valid address hit.

### Firecrawl Fallback
Only fires when all free extractors return nothing.
1. `fc_client.map(url=homepage)` — returns all discoverable URLs on the site (1 credit)
2. Score URLs by keyword (full `URL_PRIORITY` table):

| Keyword | Score |
|---|---|
| `contact` | 100 |
| `location` | 90 |
| `find-us`, `directions`, `dealership-info` | 85 |
| `about` | 80 |
| `hours` | 70 |
| `blog`, `news`, `inventory`, `vehicles`, `specials`, `service`, `parts` | −50 |
3. `fc_client.extract(urls=[top_url], prompt=..., schema=...)` — LLM extract (1 credit)

**~2 credits per fallback.** ~40% of companies need it. Projected total: ~41k of 150k credit budget.

Firecrawl concurrency is rate-limited via `_fc_semaphore = threading.Semaphore(2)` — prevents burst past the 6 req/min free plan limit.

### Apify Google Places Fallback (final tier)
Fires after Firecrawl when **address OR phone is still missing**. Uses the `apify-client` SDK (NOT Claude's MCP connector — the script runs standalone) to call the Google Maps Scraper actor (`compass/crawler-google-places`), searching by `"{company name} {city/state hint}"` and taking the top place.

- **Domain-match guard** (`apify_places_lookup`): the place is accepted only if its returned website host equals the company's domain — otherwise discarded. Better blank than wrong business.
- Lazy client (`_get_apify`): if `APIFY_TOKEN` is unset or `apify-client` isn't installed, the fallback silently no-ops, so free+Firecrawl and `--report` still run.
- Rate-limited via `_apify_semaphore = threading.Semaphore(2)`. Usage tracked in `stats.apify_calls` / `stats.apify_hits`.
- **Cost is uncalibrated** — measure CU cost on ~5 samples before a full run.

### Calibration Results (n=50 Independent companies)

| Metric | Value |
|---|---|
| Address hit rate | 80% |
| Logo hit rate | 66% |
| Phone hit rate | 66% |
| Firecrawl credits/company | 0.54 avg |
| Complete failures (failed.jsonl) | 7 / 50 |

---

## Concurrency

`ThreadPoolExecutor(max_workers=5)` — 5 companies processed in parallel.

**Thread safety:**
- `_lock = threading.Lock()` — protects all `RunStats` Counter/int fields and the `done` set
- `_fc_semaphore = threading.Semaphore(2)` — rate-limits concurrent Firecrawl calls
- `_thread_local = threading.local()` — each worker gets its own `httpx.Client` (httpx is not thread-safe for concurrent use)
- `hs_client`, `fc_client`, `sb_client` — shared across threads (SDKs handle per-request state internally)
- File appends (`address_sources.jsonl`, `failed.jsonl`) — POSIX atomic for small writes, no lock needed

**Observed speedup:** 7× vs sequential (46s vs 324s for 20 companies).

---

## Supabase

**Table:** `company_enrichments` (schema in `supabase_schema.sql`)

**Key design decisions:**
- `unique(hubspot_company_id)` — upsert on conflict, so re-runs are idempotent
- RLS disabled — script uses the publishable/anon key (`sb_publishable_...`), not service_role key
- `scraped_rooftop_count` lives here only (HubSpot field is read-only)
- `extractor` and `source_page` columns — metadata about how the address was found
- `pushed_to_hubspot boolean default true` — for future audit of what made it to HubSpot

**Indexes on:** `domain`, `dealership_type`, `enriched_at DESC`, `state`

**Connection:** `SUPABASE_URL` + `SUPABASE_KEY` from `.env`

**Useful queries:**
```sql
-- Coverage by state
select state, count(*) from company_enrichments group by state order by count desc;

-- Extractor breakdown
select extractor, count(*) from company_enrichments group by extractor order by count desc;

-- Companies without address (failed enrichment)
select hubspot_company_id, domain from company_enrichments where address is null;

-- Rooftop counts > 1 (multi-location franchise groups)
select domain, scraped_rooftop_count from company_enrichments where scraped_rooftop_count > 1 order by scraped_rooftop_count desc;
```

---

## Resume Safety
- `progress.json` — set of processed company IDs; persisted every 50 companies and on completion
- Script is safe to restart at any time — skips IDs in progress.json
- **Do not delete progress.json** between Independent and Franchise runs — they track separate ID spaces but share the same file

---

## Calibration Logging
Every successful address extraction appends to `address_sources.jsonl`:
```json
{"company_id": "...", "domain": "...", "found_on_page": "/", "extractor": "schema_org", "address": "..."}
```

Failed companies (no address found even via Firecrawl) logged to `failed.jsonl`:
```json
{"company_id": "...", "domain": "...", "reason": "no_address_found", "timestamp": "..."}
```

---

## HubSpot API
- Private app token — read + write on companies
- Search API (`search_api.do_search`) with `FilterGroup` for filtered fetch
- Pagination: 100 per page via `after` cursor; 0.2s delay between pages
- Write: `basic_api.update` one company at a time
- `boardline_number` flow: extracted as formatted string (e.g. `(555) 123-4567`) via `PHONE_RE`; also searched in a ~200-char window around any address match; cast to int digits-only (e.g. `5551234567`) before HubSpot write
- Fields stripped before write: `potential_rooftops`, `scraped_rooftop_count`, `_extractor`, `_source_page`

---

## Secrets (stored in .env)
- `HS_TOKEN` — HubSpot private app token
- `FC_API_KEY` — Firecrawl API key (150k credit budget)
- `SUPABASE_URL` — Supabase project URL
- `SUPABASE_KEY` — Supabase publishable/anon key
- `APIFY_TOKEN` — Apify API token (Google Places fallback). Optional — pipeline runs without it; the Places tier just no-ops.
- `OPENAI_API_KEY` — available if needed (not currently used)

---

## Phase 2 — Staff/Contact Harvesting (not yet built)

Trigger: after Phase 1 full run completes and address hit rate is validated.

**What:** Scrape staff pages for each company → store contacts in Supabase `staff_contacts_raw` → manual QA → push to HubSpot contacts.

**Pages to check:** `/team`, `/our-team`, `/staff`, `/meet-the-staff`, `/about`, `/about-us`

**Per-contact schema:**
```
name, title, email, phone, headshot_url, linkedin_url,
source_page, company_id, company_domain, extraction_method
```

**Extraction order:** schema.org `Person` → microdata → card pattern detection → Firecrawl extract

**Supabase table:** `staff_contacts_raw` (DDL to be written when Phase 2 starts)

**HubSpot push:** separate one-off script after manual QA — not part of the live enrichment loop.

---

## Commands

```bash
# ── One-time setup
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
# Also run supabase_schema.sql once in Supabase SQL Editor

# ── Count companies in scope (1 cheap API call, no processing)
python3 enrich_companies.py --dealership independent --count-only
python3 enrich_companies.py --dealership franchise --count-only

# ── Fill-rate report over the whole in-scope universe (leadership before/after)
python3 enrich_companies.py --report

# ── Test runs
python3 enrich_companies.py --dealership independent --limit 20   # smoke test
python3 enrich_companies.py --dealership independent --limit 100  # calibration

# ── Full production runs (background)
nohup python3 enrich_companies.py --dealership independent > run_independent_full.log 2>&1 &
nohup python3 enrich_companies.py --dealership franchise   > run_franchise_full.log   2>&1 &

# ── Specific record IDs (debugging)
python3 enrich_companies.py --ids 80283533035 80283544275

# ── Monitor progress
tail -f enrichment.log
python3 -c "import json; d=json.load(open('progress.json')); print(f'{len(d)} done')"

# ── Inspect calibration data
python3 -c "
import json
from collections import Counter
pages, extractors = Counter(), Counter()
for line in open('address_sources.jsonl'):
    r = json.loads(line)
    p = 'homepage' if r['found_on_page'] == '/' else ('firecrawl' if r['found_on_page'].startswith('http') else r['found_on_page'])
    pages[p] += 1
    extractors[r['extractor']] += 1
print('Pages:', pages.most_common())
print('Extractors:', extractors.most_common())
"

# ── Check failures
cat failed.jsonl | python3 -c "import sys,json; [print(json.loads(l)['domain']) for l in sys.stdin]"

# ── Supabase row count
python3 -c "
from supabase import create_client; import os; from dotenv import load_dotenv
load_dotenv(dotenv_path='.env')
sb = create_client(os.environ['SUPABASE_URL'], os.environ['SUPABASE_KEY'])
r = sb.table('company_enrichments').select('id', count='exact').execute()
print(f'Supabase rows: {r.count}')
"
```

---

## Key Constants

Tuneable values near the top of `enrich_companies.py`:

| Constant | Value | Purpose |
|---|---|---|
| `MAX_WORKERS` | 5 | ThreadPoolExecutor concurrency |
| `MAX_FREE_TIMEOUT` | 10s | httpx timeout for free scrapes |
| `BATCH_SIZE` | 100 | HubSpot Search API page size |
| `_fc_semaphore` | `Semaphore(2)` | Max concurrent Firecrawl calls (free plan: 6 req/min) |

`openai` is in `requirements.txt` but **not imported or used in Phase 1** — reserved for Phase 2.

---

## Code Architecture

Single file: `enrich_companies.py`. Key sections:

### HubSpot Fetch
- `_build_filter_group(dealership_type)` → 3 AND'd filters (website_status + domain + type)
- `count_filtered_companies(dealership_type)` → single `limit=1` search, reads `resp.total` (near-free)
- `fetch_filtered_companies(dealership_type, max_fetch)` → paginates via `after` cursor; `max_fetch` short-circuits for `--limit` runs
- `fetch_companies_by_ids(ids)` → batch read for `--ids` mode

### Extraction Functions
- `extract_schema_org(soup)` → list of address candidates from JSON-LD; handles `@graph` nesting
- `extract_microdata(soup)` → HTML5 `itemtype="PostalAddress"` with itemprop children
- `extract_regex_in(scope)` → `ADDRESS_RE` on any BeautifulSoup scope (footer or full page)
- `best_address_on_page(soup)` → runs all 4 extractors, returns highest-scoring complete address
- `extract_logo(soup, base_url)` → og:image → twitter:image → favicon `<link>`
- `extract_linkedin_url(soup)` → footer `<a href>` matching `linkedin.com/company/`
- `extract_rooftop_count(soup)` → counts distinct LocalBusiness/AutoDealer JSON-LD entries

### Firecrawl Fallback
- `firecrawl_map_then_extract(homepage)` → /map (URL discovery) + /extract (LLM)
- Wrapped in `_fc_semaphore` to prevent rate-limit bursts under concurrency
- Returns `(data_dict, source_url)`

### Core Enrichment
- `missing_address_fields(props)` → subset of `ADDRESS_FIELDS` (`address, city, state, country, zip`) that are blank for a company. Drives the fill-only gating.
- `enrich_company(company)` → returns updates dict including `_extractor`, `_source_page` (metadata, stripped before HubSpot write), `scraped_rooftop_count` (Supabase only). Returns `None` early if no missing address fields. Before returning, deletes any address field not in the `missing` set so existing values are preserved.

### Write Back
- `upsert_to_supabase(company_id, domain, dealership_type, updates)` → upserts to `company_enrichments`; never raises (failures are warnings)
- `update_company(company_id, updates)` → strips `SUPABASE_ONLY_FIELDS` + `potential_rooftops` before writing to HubSpot

### Concurrency & Main Loop
- `process_one(company)` → worker function: enrich → upsert Supabase → write HubSpot
- Main loop: `ThreadPoolExecutor(max_workers=5)` + `as_completed()` for real-time progress saves
- `RunStats` + `print_summary()` → end-of-run field hit rates, extractor breakdown, Firecrawl credit usage

### Resume & Logging
- `load_progress()` / `save_progress(done)` → `progress.json`; saved every 50 completions
- `log_calibration(record)` → appends to `address_sources.jsonl`
- `log_failed_company(record)` → appends to `failed.jsonl`

---

## File Map

| File | Purpose |
|---|---|
| `enrich_companies.py` | Entire enrichment pipeline (single file) |
| `supabase_schema.sql` | One-time DDL — run in Supabase SQL Editor |
| `requirements.txt` | Python dependencies |
| `.env` | Secrets (HS_TOKEN, FC_API_KEY, SUPABASE_URL, SUPABASE_KEY) |
| `progress.json` | Resume checkpoint — processed company IDs |
| `address_sources.jsonl` | Calibration log — per-extraction metadata |
| `failed.jsonl` | Companies where no address found (for manual review) |
| `enrichment.log` | Full run log (INFO level) |
| `run_*.log` | Per-run stdout/stderr from background nohup runs |
