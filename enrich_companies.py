"""
Spyne HubSpot Company Enrichment Script

Enriches: address, city, state, country, zip, hs_logo_url, boardline_number.
(potential_rooftops is a calculated read-only HubSpot property and is skipped.)

Strategy:
  1. Filter HubSpot companies via Search API (website_status=Relevant,
     domain HAS_PROPERTY, type_of_dealership IN [Independent, Franchise]).
  2. For each company, walk PAGE_ORDER until we have a complete address.
     On each page, run all extractors (schema.org, microdata, footer regex,
     full-page regex) and pick the highest-scoring address candidate.
  3. If nothing found via free scrape, fall back to Firecrawl /map (to find
     the most relevant URL) + extract (LLM extract on that URL). ~2 credits.
  4. Fill-only: skip companies whose address fields are all populated, and never
     overwrite existing HubSpot address values — only write fields that were blank.
  5. Log every successful extraction to address_sources.jsonl for calibration.
"""

import os
import re
import json
import time
import httpx
import argparse
import logging
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from bs4 import BeautifulSoup
from firecrawl import FirecrawlApp
from dotenv import load_dotenv
from supabase import create_client, Client as SupabaseClient
import hubspot
from hubspot.crm.companies import (
    ApiException,
    PublicObjectSearchRequest,
    Filter,
    FilterGroup,
    BatchReadInputSimplePublicObjectId,
    SimplePublicObjectId,
)

load_dotenv()

# ── CONFIG ────────────────────────────────────────────────────────────────────
HS_TOKEN          = os.environ["HS_TOKEN"]
FC_API_KEY        = os.environ["FC_API_KEY"]
SUPABASE_URL      = os.environ["SUPABASE_URL"]
SUPABASE_KEY      = os.environ["SUPABASE_KEY"]
# Apify token is optional — only the Google Places fallback needs it. The rest of the
# pipeline (free scrape, Firecrawl, --report) runs without it.
APIFY_TOKEN       = os.environ.get("APIFY_TOKEN", "")
APIFY_PLACES_ACTOR = "compass/crawler-google-places"  # Google Maps Scraper
BATCH_SIZE        = 100

# ── RUNTIME TIERS (set by main() from CLI; gate the paid fallbacks) ─────────────
# Phase 1 "free" run disables both paid tiers; Phase 2 "paid" enables them with caps.
ENABLE_FIRECRAWL  = True       # fire Firecrawl /map+/extract fallback
ENABLE_APIFY      = True       # fire Apify Google Places fallback
MAX_FC_CREDITS    = None       # stop Firecrawl once this many credits are spent (None = unlimited)
MAX_APIFY_CALLS   = None       # stop Apify once this many lookups are made (None = unlimited)

def _fc_budget_left() -> bool:
    """True if Firecrawl is enabled and under its credit cap."""
    if not ENABLE_FIRECRAWL:
        return False
    if MAX_FC_CREDITS is None:
        return True
    return (stats.fc_map_credits + stats.fc_extract_credits) < MAX_FC_CREDITS

def _apify_budget_left() -> bool:
    """True if Apify is enabled and under its call cap."""
    if not ENABLE_APIFY:
        return False
    if MAX_APIFY_CALLS is None:
        return True
    return stats.apify_calls < MAX_APIFY_CALLS
MAX_FREE_TIMEOUT  = 10
MAX_WORKERS       = 5
LOG_FILE          = "enrichment.log"
PROGRESS_FILE     = "progress.json"
CALIBRATION_FILE  = "address_sources.jsonl"
FAILED_FILE       = "failed.jsonl"

# Fields that are Supabase-only — strip from HubSpot payload before writing.
# _extractor / _source_page are internal metadata; scraped_rooftop_count has no
# writable HubSpot property (potential_rooftops is calculated/read-only).
SUPABASE_ONLY_FIELDS = {"scraped_rooftop_count", "_extractor", "_source_page"}

# Calibration (20 companies) showed 0 hits from intermediate free-scrape pages.
# Sites that don't embed schema.org on their homepage also don't produce regex-matchable
# text on /contact pages (JS-rendered maps). Firecrawl /map already finds the right URL.
PAGE_ORDER = [""]  # homepage only

PROPS_TO_FETCH = [
    "name", "website", "domain", "type_of_dealership", "website_status",
    "address", "city", "state", "country", "zip",
    "hs_logo_url", "boardline_number", "linkedin_company_page",
    # Leadership-tracked dashboard fields (the real fill-rate targets)
    "phone", "state_drop_down", "country_dropdown", "coast",
]

# The 5 free-text address fields scraping/derivation can fill.
# (country is inferred/defaulted; phone tracked separately below.)
ADDRESS_FIELDS = {"address", "city", "state", "country", "zip"}

# Fields a scrape/Places lookup can directly find on a site.
SCRAPE_FIELDS = {"address", "city", "state", "zip", "phone"}

# Fields we never scrape — they are computed from state/country.
DERIVED_FIELDS = {"state_drop_down", "country_dropdown", "coast"}

# Every leadership-tracked target field. A company is processed if ANY is blank.
TARGET_FIELDS = {"address", "city", "zip", "phone",
                 "state_drop_down", "country_dropdown", "coast"}

def missing_address_fields(props: dict) -> set:
    """Return the subset of ADDRESS_FIELDS that are blank/null for this company."""
    return {f for f in ADDRESS_FIELDS if not (props.get(f) or "").strip()}

def _blank(props: dict, field: str) -> bool:
    """True if a HubSpot property is null/empty for this company."""
    return not str(props.get(field) or "").strip()

def missing_target_fields(props: dict) -> set:
    """Subset of TARGET_FIELDS currently blank — drives whether we touch a company."""
    return {f for f in TARGET_FIELDS if _blank(props, f)}

# ── ENUM MAPPINGS ───────────────────────────────────────────────────────────────
# HubSpot dropdown (enumeration) properties reject any value not in their option
# list. Every helper below returns None on no-match so the caller skips the field
# rather than sending an invalid option (which would 400 the whole update).

US_STATE_ABBREV_TO_NAME = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas",
    "CA": "California", "CO": "Colorado", "CT": "Connecticut", "DE": "Delaware",
    "FL": "Florida", "GA": "Georgia", "HI": "Hawaii", "ID": "Idaho",
    "IL": "Illinois", "IN": "Indiana", "IA": "Iowa", "KS": "Kansas",
    "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine", "MD": "Maryland",
    "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi",
    "MO": "Missouri", "MT": "Montana", "NE": "Nebraska", "NV": "Nevada",
    "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York",
    "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma",
    "OR": "Oregon", "PA": "Pennsylvania", "RI": "Rhode Island", "SC": "South Carolina",
    "SD": "South Dakota", "TN": "Tennessee", "TX": "Texas", "UT": "Utah",
    "VT": "Vermont", "VA": "Virginia", "WA": "Washington", "WV": "West Virginia",
    "WI": "Wisconsin", "WY": "Wyoming",
    # Canada — only Ontario exists as a state_drop_down option
    "ON": "Ontario",
}
# Reverse lookup so full names normalize too (e.g. "California" -> "California").
_STATE_NAME_SET = {v.lower(): v for v in US_STATE_ABBREV_TO_NAME.values()}

# state_drop_down accepts these exact values (50 states + Ontario). DC is NOT an option.
STATE_DROPDOWN_OPTIONS = set(US_STATE_ABBREV_TO_NAME.values())

# Time-zone-based East/West/Central split (by majority zone). US only.
# DC is bucketed East even though it has no state_drop_down option.
STATE_TO_COAST = {}
for _abbr in ["WA", "OR", "CA", "NV", "ID", "MT", "WY", "UT", "CO", "AZ", "NM", "AK", "HI"]:
    STATE_TO_COAST[_abbr] = "West"
for _abbr in ["ND", "SD", "NE", "KS", "OK", "TX", "MN", "IA", "MO", "AR", "LA",
              "WI", "IL", "MS", "AL", "TN"]:
    STATE_TO_COAST[_abbr] = "Central"
for _abbr in ["ME", "NH", "VT", "MA", "RI", "CT", "NY", "NJ", "PA", "DE", "MD",
              "DC", "VA", "WV", "NC", "SC", "GA", "FL", "MI", "IN", "KY", "OH"]:
    STATE_TO_COAST[_abbr] = "East"

# country_dropdown normalization — maps scraped/free-text forms AND ISO codes (Apify
# returns countryCode like "GB"/"AU") to the EXACT country_dropdown option string.
# NOTE on HubSpot's quirky option values (must match exactly or HubSpot 400s):
#   Philippines' option value is the misspelled "Phillipines"; Romania → "Romanian";
#   Portugal → "Portuguese". The Cyprus/Malaysia option is mislabeled in the portal
#   (value "Cyprus" shows as "Malaysia") so we deliberately OMIT both — better blank
#   than a wrong label.
COUNTRY_NORMALIZE = {
    # United States
    "us": "United States", "usa": "United States", "u.s.": "United States",
    "u.s.a.": "United States", "united states": "United States",
    "united states of america": "United States", "america": "United States",
    # Canada
    "ca": "Canada", "can": "Canada", "canada": "Canada",
    # United Kingdom
    "gb": "United Kingdom", "uk": "United Kingdom", "gbr": "United Kingdom",
    "united kingdom": "United Kingdom", "great britain": "United Kingdom",
    "england": "United Kingdom", "scotland": "United Kingdom", "wales": "United Kingdom",
    # Oceania
    "au": "Australia", "aus": "Australia", "australia": "Australia",
    "nz": "New Zealand", "nzl": "New Zealand", "new zealand": "New Zealand",
    "fj": "Fiji", "fiji": "Fiji",
    # Middle East
    "ae": "United Arab Emirates", "uae": "United Arab Emirates",
    "united arab emirates": "United Arab Emirates",
    "qa": "Qatar", "qatar": "Qatar", "kw": "Kuwait", "kuwait": "Kuwait",
    "sa": "Saudi Arabia", "saudi arabia": "Saudi Arabia",
    "jo": "Jordan", "jordan": "Jordan", "om": "Oman", "oman": "Oman",
    "lb": "Lebanon", "lebanon": "Lebanon", "il": "Israel", "israel": "Israel",
    "ps": "Palestine", "palestine": "Palestine",
    # Asia
    "in": "India", "ind": "India", "india": "India",
    "cn": "China", "china": "China", "jp": "Japan", "japan": "Japan",
    "sg": "Singapore", "singapore": "Singapore", "th": "Thailand", "thailand": "Thailand",
    "id": "Indonesia", "indonesia": "Indonesia",
    "ph": "Phillipines", "philippines": "Phillipines",  # option value is misspelled
    "lk": "Sri Lanka", "sri lanka": "Sri Lanka",
    "bd": "Bangladesh", "bangladesh": "Bangladesh", "np": "Nepal", "nepal": "Nepal",
    "kz": "Kazakhstan", "kazakhstan": "Kazakhstan", "am": "Armenia", "armenia": "Armenia",
    # Europe
    "nl": "Netherlands", "netherlands": "Netherlands",
    "se": "Sweden", "sweden": "Sweden", "fi": "Finland", "finland": "Finland",
    "be": "Belgium", "belgium": "Belgium", "lu": "Luxembourg", "luxembourg": "Luxembourg",
    "ch": "Switzerland", "switzerland": "Switzerland",
    "sk": "Slovakia", "slovakia": "Slovakia", "no": "Norway", "norway": "Norway",
    "hu": "Hungary", "hungary": "Hungary", "de": "Germany", "ger": "Germany",
    "germany": "Germany", "cz": "Czech Republic", "czech republic": "Czech Republic",
    "es": "Spain", "spain": "Spain", "ie": "Ireland", "ireland": "Ireland",
    "dk": "Denmark", "denmark": "Denmark",
    "ro": "Romanian", "romania": "Romanian",        # option value is misspelled
    "pt": "Portuguese", "portugal": "Portuguese",    # option value is misspelled
    "fr": "France", "france": "France", "it": "Italy", "italy": "Italy",
    "pl": "Poland", "poland": "Poland", "ru": "Russia", "russia": "Russia",
    "gr": "Greece", "greece": "Greece", "bg": "Bulgaria", "bulgaria": "Bulgaria",
    "si": "Slovenia", "slovenia": "Slovenia", "hr": "Croatia", "croatia": "Croatia",
    "is": "Iceland", "iceland": "Iceland", "ee": "Estonia", "estonia": "Estonia",
    "at": "Austria", "austria": "Austria",
    "mk": "North Macedonia", "north macedonia": "North Macedonia",
    "xk": "Kosovo", "kosovo": "Kosovo",
    "lt": "lithuania", "lithuania": "lithuania",     # option value is lowercase
    "ba": "bosnia and herzegovina", "bosnia and herzegovina": "bosnia and herzegovina",
    # Africa
    "za": "South Africa", "south africa": "South Africa",
    "zw": "Zimbabwe", "zimbabwe": "Zimbabwe", "eg": "Egypt", "egypt": "Egypt",
    "mu": "Mauritius", "mauritius": "Mauritius", "ug": "Uganda", "uganda": "Uganda",
    "mz": "Mozambique", "mozambique": "Mozambique", "gh": "Ghana", "ghana": "Ghana",
    "tn": "Tunisia", "tunisia": "Tunisia", "ci": "Cote d'Ivoire", "cameroon": "Cameroon",
    "cm": "Cameroon",
    # Latin America / Caribbean
    "mx": "Mexico", "mexico": "Mexico", "br": "Brazil", "brazil": "Brazil",
    "cl": "Chile", "chile": "Chile", "ar": "Argentina", "argentina": "Argentina",
    "pa": "Panama", "panama": "Panama", "pe": "Peru", "peru": "Peru",
    "do": "Dominican Republic", "dominican republic": "Dominican Republic",
    "cw": "Curacao", "curacao": "Curacao", "pr": "Puerto Rico", "puerto rico": "Puerto Rico",
}

def _state_to_abbrev(raw: str) -> str | None:
    """Normalize a raw state string (abbrev or full name) to its 2-letter code."""
    s = (raw or "").strip()
    if not s:
        return None
    if len(s) == 2 and s.upper() in US_STATE_ABBREV_TO_NAME:
        return s.upper()
    full = _STATE_NAME_SET.get(s.lower())
    if full:
        for ab, name in US_STATE_ABBREV_TO_NAME.items():
            if name == full:
                return ab
    return None

def to_state_dropdown(raw: str) -> str | None:
    """Map a raw state (abbrev or name) to an exact state_drop_down option, else None."""
    ab = _state_to_abbrev(raw)
    return US_STATE_ABBREV_TO_NAME.get(ab) if ab else None

def to_coast(raw: str) -> str | None:
    """Map a raw US state to East/West/Central, else None (non-US / unknown)."""
    ab = _state_to_abbrev(raw)
    return STATE_TO_COAST.get(ab) if ab else None

def to_country_dropdown(raw: str) -> str | None:
    """Map a raw country string to an exact country_dropdown option, else None."""
    return COUNTRY_NORMALIZE.get((raw or "").strip().lower())

# ── BALANCED VALIDATION ─────────────────────────────────────────────────────────
# Reject clearly-invalid scraped values (format failures, extraction artifacts) so we
# never write junk like city="Locations Redwood City"; keep anything plausible.
_ZIP_RE = re.compile(r"^\d{5}(?:-\d{4})?$")
# Artifact words that signal a navigation/section label was scraped instead of a city.
_CITY_ARTIFACTS = ("location", "hour", "menu", "direction", "schedule", "inventory",
                    "contact", "about", "service", "appointment", "find us", "home")

def valid_zip(z: str) -> str | None:
    """Return the zip if it's a US 5 or 5-4 digit code, else None."""
    z = (z or "").strip()
    return z if _ZIP_RE.match(z) else None

def valid_phone(p: str) -> str | None:
    """Return the original phone string if it has 10 digits (or 11 leading-1), else None."""
    digits = re.sub(r"\D", "", p or "")
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return (p or "").strip() if len(digits) == 10 else None

def clean_city(c: str) -> str | None:
    """Return a plausible city name, else None (rejects artifacts, multi-line, digits, overly long)."""
    c = re.sub(r"\s+", " ", (c or "").strip())
    if not c or len(c) > 40 or any(ch.isdigit() for ch in c):
        return None
    low = c.lower()
    if any(w in low for w in _CITY_ARTIFACTS):
        return None
    return c

# ── LOGGING ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()]
)
log = logging.getLogger(__name__)
# Suppress noisy per-request logs from httpx and the Apify actor-run streamer
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("apify_client").setLevel(logging.WARNING)
logging.getLogger("apify").setLevel(logging.WARNING)

# ── CLIENTS ───────────────────────────────────────────────────────────────────
hs_client = hubspot.Client.create(access_token=HS_TOKEN)
fc_client = FirecrawlApp(api_key=FC_API_KEY)
sb_client: SupabaseClient = create_client(SUPABASE_URL, SUPABASE_KEY)

# httpx.Client is NOT thread-safe for concurrent use. Each worker thread gets its own
# instance via threading.local() — created on first use, reused within the same thread.
_thread_local = threading.local()

def _get_http() -> httpx.Client:
    if not hasattr(_thread_local, "http"):
        _thread_local.http = httpx.Client(
            timeout=MAX_FREE_TIMEOUT,
            follow_redirects=True,
            headers={"User-Agent": "Mozilla/5.0 (compatible; SpyneBot/1.0)"}
        )
    return _thread_local.http

# ── CONCURRENCY ───────────────────────────────────────────────────────────────
# Single lock protecting: stats.* (all Counter/int fields), done set, save_progress().
# File appends (address_sources.jsonl, failed.jsonl) are POSIX-atomic for small writes.
_lock = threading.Lock()

# Firecrawl free plan: 6 req/min. With 5 workers all calling Firecrawl simultaneously
# we burst past that. Semaphore(2) caps concurrent FC calls to 2, preventing rate-limit
# errors while workers still run in parallel for free scrapes.
_fc_semaphore = threading.Semaphore(2)

# Cap concurrent Apify actor runs (each spins up a cloud run; keep usage controlled).
_apify_semaphore = threading.Semaphore(2)

# Lazy Apify client — imported on first use so the rest of the pipeline (and --report)
# works without apify-client installed or APIFY_TOKEN set.
_apify_lock = threading.Lock()
_apify_client = None

def _get_apify():
    """Return a shared ApifyClient, or None if unavailable (lib missing / no token)."""
    global _apify_client
    if not APIFY_TOKEN:
        return None
    with _apify_lock:
        if _apify_client is None:
            try:
                from apify_client import ApifyClient
                _apify_client = ApifyClient(APIFY_TOKEN)
            except Exception as e:
                log.warning(f"Apify client unavailable (pip install apify-client?): {e}")
                _apify_client = False  # sentinel: tried and failed, don't retry
    return _apify_client or None

# ── STATE ─────────────────────────────────────────────────────────────────────
class RunStats:
    """Per-run counters for the end-of-run summary."""
    def __init__(self):
        self.processed         = 0
        self.errors            = 0
        self.field_hits        = Counter()  # address, city, etc.
        self.page_hits         = Counter()  # which page yielded the address
        self.extractor_hits    = Counter()  # which technique yielded the address
        self.fc_map_credits    = 0
        self.fc_extract_credits = 0
        self.apify_calls       = 0  # number of Places actor runs
        self.apify_hits        = 0  # runs that returned a usable (domain-matched) result

stats = RunStats()

# ── PROGRESS ──────────────────────────────────────────────────────────────────
def load_progress() -> set:
    if os.path.exists(PROGRESS_FILE):
        with open(PROGRESS_FILE) as f:
            return set(json.load(f))
    return set()

def save_progress(done: set):
    with open(PROGRESS_FILE, "w") as f:
        json.dump(list(done), f)

def log_calibration(record: dict):
    with open(CALIBRATION_FILE, "a") as f:
        f.write(json.dumps(record) + "\n")

def log_failed_company(record: dict):
    record["timestamp"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    with open(FAILED_FILE, "a") as f:
        f.write(json.dumps(record) + "\n")

# ── HUBSPOT FETCH ─────────────────────────────────────────────────────────────
def fetch_companies_by_ids(ids: list[str]):
    inputs = [SimplePublicObjectId(id=i) for i in ids]
    resp = hs_client.crm.companies.batch_api.read(
        batch_read_input_simple_public_object_id=BatchReadInputSimplePublicObjectId(
            inputs=inputs, properties=PROPS_TO_FETCH
        )
    )
    log.info(f"Fetched {len(resp.results)} companies by ID")
    return resp.results

def _scope_filters(scope: str, dealership_type: str | None = None) -> list:
    """
    Base filters defining the universe (no pagination filter).
      scope="dealership"  → website_status=Relevant AND domain known AND type=dealership_type
      scope="all-domains" → domain known only (the full ~147k universe; FREE pass)
      scope="relevant"    → website_status=Relevant AND domain known (the PAID-pass quality
                            gate; ~74.8k, ~80% Apify yield vs ~25% on the non-Relevant tail)
    """
    if scope == "all-domains":
        return [Filter(property_name="domain", operator="HAS_PROPERTY")]
    if scope == "relevant":
        return [
            Filter(property_name="website_status", operator="EQ", value="Relevant"),
            Filter(property_name="domain",         operator="HAS_PROPERTY"),
        ]
    return [
        Filter(property_name="website_status",     operator="EQ", value="Relevant"),
        Filter(property_name="domain",             operator="HAS_PROPERTY"),
        Filter(property_name="type_of_dealership", operator="EQ", value=dealership_type),
    ]

def count_companies(base_filters: list) -> int:
    """
    Total count matching the filters. `resp.total` reflects the TRUE total even above
    10k, so counts (and the --report) need no id-seek — only full fetches do.
    """
    req = PublicObjectSearchRequest(
        filter_groups=[FilterGroup(filters=base_filters)],
        properties=["domain"],
        limit=1,
    )
    resp = hs_client.crm.companies.search_api.do_search(public_object_search_request=req)
    return resp.total

def fetch_companies(base_filters: list, max_fetch: int | None = None):
    """
    Fetch ALL records matching base_filters via **id-seek pagination**.

    HubSpot's Search API caps `after`-cursor paging at 10,000 results. To exceed that
    we sort by hs_object_id ASC and, each page, add `hs_object_id GT <last_id>` — every
    request is a fresh window starting after the last id we saw, so there is no 10k cap.
    """
    companies = []
    last_id = "0"
    sorts = [{"propertyName": "hs_object_id", "direction": "ASCENDING"}]
    while True:
        filters = list(base_filters) + [
            Filter(property_name="hs_object_id", operator="GT", value=last_id)
        ]
        req = PublicObjectSearchRequest(
            filter_groups=[FilterGroup(filters=filters)],
            properties=PROPS_TO_FETCH,
            limit=BATCH_SIZE,
            sorts=sorts,
        )
        resp = hs_client.crm.companies.search_api.do_search(public_object_search_request=req)
        results = resp.results
        if not results:
            break
        companies.extend(results)
        last_id = results[-1].id  # hs_object_id of the last record this page

        if max_fetch and len(companies) >= max_fetch:
            companies = companies[:max_fetch]
            break
        if len(results) < BATCH_SIZE:
            break  # final page
        time.sleep(0.2)

    log.info(f"Fetched {len(companies)} companies via id-seek")
    return companies

# ── FREE SCRAPER ──────────────────────────────────────────────────────────────
def free_scrape(url: str):
    try:
        r = _get_http().get(url)
        r.raise_for_status()
        return BeautifulSoup(r.text, "html.parser")
    except Exception as e:
        log.debug(f"Free scrape failed {url}: {e}")
        return None

def extract_linkedin_url(soup) -> str | None:
    """Find the dealership's LinkedIn company page URL from footer/nav social links."""
    for a in soup.find_all("a", href=re.compile(r"linkedin\.com/company/", re.I)):
        href = (a.get("href") or "").rstrip("/").split("?")[0]
        if href:
            return href
    return None

def extract_rooftop_count(soup) -> int | None:
    """
    Count distinct LocalBusiness/AutoDealer schema.org entries — each entry typically
    represents one physical rooftop. Returns None if schema.org is absent.
    """
    count = 0
    for script in soup.find_all("script", type="application/ld+json"):
        try:
            obj = json.loads(script.string or "")
        except Exception:
            continue
        items = obj if isinstance(obj, list) else [obj]
        for item in list(items):
            if isinstance(item, dict) and "@graph" in item:
                items.extend(item["@graph"])
        for item in items:
            if not isinstance(item, dict):
                continue
            t = item.get("@type", "")
            t_str = " ".join(t) if isinstance(t, list) else str(t)
            if any(x in t_str for x in ["LocalBusiness", "AutoDealer", "Dealer", "CarDealer"]):
                count += 1
    return count if count > 0 else None

def extract_logo(soup, base_url: str) -> str | None:
    for tag, attr in [
        ({"property": "og:image"}, "content"),
        ({"name": "twitter:image"}, "content"),
    ]:
        el = soup.find("meta", tag)
        if el and el.get(attr):
            return el[attr]
    icon = soup.find("link", rel=lambda r: r and "icon" in r)
    if icon and icon.get("href"):
        href = icon["href"]
        return href if href.startswith("http") else base_url.rstrip("/") + "/" + href.lstrip("/")
    return None

# ── ADDRESS EXTRACTORS ────────────────────────────────────────────────────────
# Each extractor returns a list of address candidate dicts. Candidates are
# scored by source (set by caller) so the best one wins per-page.

def _norm(s) -> str:
    return s.strip() if isinstance(s, str) else ""

def extract_schema_org(soup) -> list[dict]:
    """JSON-LD blocks containing LocalBusiness / AutoDealer / Organization / Store."""
    results = []
    for script in soup.find_all("script", type="application/ld+json"):
        try:
            obj = json.loads(script.string or "")
        except Exception:
            continue
        items = obj if isinstance(obj, list) else [obj]
        # @graph nesting
        for item in list(items):
            if isinstance(item, dict) and "@graph" in item:
                items.extend(item["@graph"])
        for item in items:
            if not isinstance(item, dict):
                continue
            t = item.get("@type", "")
            t_str = " ".join(t) if isinstance(t, list) else str(t)
            if not any(x in t_str for x in
                       ["LocalBusiness", "AutoDealer", "Organization", "Store", "Dealer"]):
                continue
            addr = item.get("address") or {}
            if isinstance(addr, list):
                addr = addr[0] if addr else {}
            if not isinstance(addr, dict):
                continue
            phone = item.get("telephone")
            if isinstance(phone, list):
                phone = phone[0] if phone else None
            cand = {
                "address":          _norm(addr.get("streetAddress")),
                "city":             _norm(addr.get("addressLocality")),
                "state":            _norm(addr.get("addressRegion")),
                "country":          _norm(addr.get("addressCountry")) if isinstance(addr.get("addressCountry"), str) else _norm((addr.get("addressCountry") or {}).get("name") if isinstance(addr.get("addressCountry"), dict) else ""),
                "zip":              _norm(addr.get("postalCode")),
                "boardline_number": _norm(phone),
            }
            if cand["address"]:
                results.append(cand)
    return results

def extract_microdata(soup) -> list[dict]:
    """HTML5 microdata: itemtype contains 'PostalAddress'."""
    results = []
    for el in soup.find_all(attrs={"itemtype": True}):
        itype = el.get("itemtype", "")
        if "PostalAddress" not in itype:
            continue
        def prop(name):
            tag = el.find(attrs={"itemprop": name})
            return _norm(tag.get_text(" ", strip=True)) if tag else ""
        cand = {
            "address": prop("streetAddress"),
            "city":    prop("addressLocality"),
            "state":   prop("addressRegion"),
            "country": prop("addressCountry"),
            "zip":     prop("postalCode"),
            "boardline_number": "",
        }
        # Phone may be elsewhere; look on a parent or sibling
        parent = el.parent or soup
        tel = parent.find(attrs={"itemprop": "telephone"})
        if tel:
            cand["boardline_number"] = _norm(tel.get_text(" ", strip=True))
        if cand["address"]:
            results.append(cand)
    return results

# Full US address regex: street + city + state + zip on one logical line.
# Whitespace-tolerant; allows comma or no comma between parts.
US_STREET_TYPES = (
    r"(?:Street|St|Avenue|Ave|Road|Rd|Drive|Dr|Boulevard|Blvd|Way|"
    r"Lane|Ln|Parkway|Pkwy|Highway|Hwy|Route|Rte|Court|Ct|Place|Pl|"
    r"Circle|Cir|Terrace|Ter|Square|Sq|Trail|Trl|Loop|Path|Plaza|Plz)"
)
ADDRESS_RE = re.compile(
    r"(?P<address>\d{1,6}\s+(?:[A-Z0-9][\w\.'-]*\s+){1,6}" + US_STREET_TYPES + r"\.?)"
    r"\s*[,\s]\s*"
    r"(?P<city>[A-Z][\w\.\s]{1,30}?)"
    r"\s*,\s*"
    r"(?P<state>[A-Z]{2})"
    r"\s+"
    r"(?P<zip>\d{5}(?:-\d{4})?)",
    re.IGNORECASE,
)
PHONE_RE = re.compile(r"\(?\d{3}\)?[\s\-\.]\d{3}[\s\-\.]\d{4}")

def extract_regex_in(scope) -> list[dict]:
    """Run full-address regex inside a BeautifulSoup scope (or full page if scope is soup)."""
    if scope is None:
        return []
    text = scope.get_text(" ", strip=True)
    # Collapse runs of whitespace
    text = re.sub(r"\s+", " ", text)
    results = []
    for m in ADDRESS_RE.finditer(text):
        cand = {
            "address": _norm(m.group("address")),
            "city":    _norm(m.group("city")),
            "state":   _norm(m.group("state")).upper(),
            "zip":     _norm(m.group("zip")),
            "country": "US",
            "boardline_number": "",
        }
        # Phone within ~200 chars of the match is likely the same business
        window = text[max(0, m.start() - 200): m.end() + 200]
        pm = PHONE_RE.search(window)
        if pm:
            cand["boardline_number"] = pm.group().strip()
        results.append(cand)
    return results

def extract_phone_anywhere(soup) -> str | None:
    """Last-resort phone extraction (footer preferred)."""
    for scope in [soup.find("footer"), soup]:
        if scope is None:
            continue
        text = scope.get_text(" ", strip=True)
        m = PHONE_RE.search(text)
        if m:
            return m.group().strip()
    return None

def best_address_on_page(soup) -> tuple[dict | None, str]:
    """
    Run all extractors against a page and return (best_candidate, extractor_name).
    Score order: schema_org > microdata > footer_regex > page_regex.
    """
    if soup is None:
        return None, ""

    layers = [
        ("schema_org",   100, lambda s: extract_schema_org(s)),
        ("microdata",     90, lambda s: extract_microdata(s)),
        ("footer_regex",  80, lambda s: extract_regex_in(s.find("footer"))),
        ("page_regex",    50, lambda s: extract_regex_in(s)),
    ]
    best = None
    best_name = ""
    best_score = -1
    for name, score, fn in layers:
        try:
            for cand in fn(soup):
                # Require a full address (street + city + state + zip) to count as a hit
                if cand.get("address") and cand.get("city") and cand.get("state") and cand.get("zip"):
                    if score > best_score:
                        best = cand
                        best_name = name
                        best_score = score
                        break  # take first match within this extractor
        except Exception as e:
            log.debug(f"Extractor {name} errored: {e}")
        if best_score == 100:
            break  # can't do better than schema.org
    return best, best_name

# ── FIRECRAWL FALLBACK ────────────────────────────────────────────────────────
ADDRESS_PROMPT = (
    "Extract the dealership's primary business location: street address, city, "
    "state (2-letter US abbreviation), country, ZIP code, and main phone number. "
    "Ignore any addresses that are not the dealership itself."
)
ADDRESS_SCHEMA = {
    "type": "object",
    "properties": {
        "street_address": {"type": "string"},
        "city":           {"type": "string"},
        "state":          {"type": "string"},
        "country":        {"type": "string"},
        "zip":            {"type": "string"},
        "phone":          {"type": "string"},
    },
}

URL_PRIORITY = [
    (r"contact",        100),
    (r"about",           80),
    (r"location",        90),
    (r"find-?us",        85),
    (r"directions",      85),
    (r"dealership-?info", 85),
    (r"hours",           70),
    (r"blog|news|inventory|vehicles|specials|service|parts", -50),
]

def _score_url(url: str) -> int:
    score = 0
    for pat, weight in URL_PRIORITY:
        if re.search(pat, url, re.I):
            score += weight
    return score

def firecrawl_map_then_extract(homepage: str) -> tuple[dict, str]:
    """
    Step 1: /map to find the best candidate URL on the site.
    Step 2: extract address from that URL.
    Returns (extracted_data, source_url).
    """
    target_url = homepage
    with _fc_semaphore:
        try:
            map_result = fc_client.map(url=homepage)
            with _lock:
                stats.fc_map_credits += 1
            urls = []
            if hasattr(map_result, "links"):
                urls = [l.url if hasattr(l, "url") else l for l in map_result.links]
            elif isinstance(map_result, dict) and "links" in map_result:
                urls = map_result["links"]
            elif isinstance(map_result, list):
                urls = map_result

            ranked = sorted(((_score_url(u), u) for u in urls if isinstance(u, str)), reverse=True)
            if ranked and ranked[0][0] > 0:
                target_url = ranked[0][1]
                log.info(f"  Firecrawl map picked: {target_url} (score={ranked[0][0]})")
        except Exception as e:
            log.warning(f"Firecrawl map failed for {homepage}: {e}")

        # Step 2: extract (inside semaphore — map + extract count as one FC "turn")
        try:
            result = fc_client.extract(
                urls=[target_url],
                prompt=ADDRESS_PROMPT,
                schema=ADDRESS_SCHEMA,
            )
            with _lock:
                stats.fc_extract_credits += 1
            data = result[0] if isinstance(result, list) and result else result
            if hasattr(data, "data"):
                data = data.data
            return (data if isinstance(data, dict) else {}), target_url
        except Exception as e:
            log.warning(f"Firecrawl extract failed for {target_url}: {e}")
            return {}, target_url

# ── APIFY GOOGLE PLACES FALLBACK ──────────────────────────────────────────────
def _host(url: str) -> str:
    """Bare registrable-ish host of a URL/domain, lowercased, no www/scheme/path."""
    h = re.sub(r"^https?://", "", (url or "").strip().lower())
    h = h.split("/")[0].split("?")[0]
    return h[4:] if h.startswith("www.") else h

def _build_place_query(name: str, hint_city: str | None, hint_state: str | None) -> str:
    """Build the Google Maps search string for a company."""
    return " ".join(p for p in [name, hint_city, hint_state] if p).strip()

def _place_to_fields(it: dict) -> dict:
    """Map an Apify place item to our address field dict."""
    return {
        "address": _norm(it.get("street")),
        "city":    _norm(it.get("city")),
        "state":   _norm(it.get("state")),
        "zip":     _norm(it.get("postalCode")),
        "phone":   _norm(it.get("phone")),
        "country": _norm(it.get("countryCode")) or "US",
    }

def _accept_place(company_host: str, place: dict) -> bool:
    """
    Domain-match guard — accept a returned place ONLY if its website host equals the
    company's domain. This is the precision/recall lever: strict matching avoids writing
    a different business's data (we pay per scraped place either way, so we optimize for
    correctness, not recall). Returns True to accept.
    """
    place_host = _host(place.get("website") or "")
    return bool(company_host and place_host and company_host == place_host)

# ── Batched prefetch cache: company_id -> parsed place fields (or None if rejected) ──
_APIFY_CACHE: dict[str, dict | None] = {}
APIFY_BATCH_SIZE = 500  # search strings per actor run (amortizes ~20s cold-start)

def apify_places_lookup(name: str, website: str,
                        hint_city: str | None, hint_state: str | None) -> dict | None:
    """
    Single-company Apify lookup (used for calibration / --ids). One actor run, top place,
    domain-match guarded. For bulk runs use prefetch_apify() + the cache instead.
    """
    client = _get_apify()
    if client is None:
        return None
    query = _build_place_query(name, hint_city, hint_state)
    if not query:
        return None

    company_host = _host(website)
    with _apify_semaphore:
        try:
            run = client.actor(APIFY_PLACES_ACTOR).call(run_input={
                "searchStringsArray": [query],
                "maxCrawledPlacesPerSearch": 1,
                "language": "en",
            })
            with _lock:
                stats.apify_calls += 1
            ds_id = getattr(run, "default_dataset_id", None)
            if ds_id is None and isinstance(run, dict):
                ds_id = run.get("defaultDatasetId")
            items = list(client.dataset(ds_id).iterate_items())
        except Exception as e:
            log.warning(f"Apify Places failed for '{query}': {e}")
            return None

    if not items:
        return None
    if not _accept_place(company_host, items[0]):
        log.info(f"  Apify Places result rejected (domain mismatch) for '{query}'")
        return None
    with _lock:
        stats.apify_hits += 1
    return _place_to_fields(items[0])

def prefetch_apify(companies) -> None:
    """
    BULK Apify resolution. Builds one query per company that's missing address OR phone,
    runs the actor in chunks of APIFY_BATCH_SIZE (one cold-start per ~500 lookups), maps
    each returned place back to its company via the echoed `searchString`, applies the
    domain-match guard, and caches {company_id: fields|None} in _APIFY_CACHE.

    Honors MAX_APIFY_CALLS as a cap on the number of companies QUERIED (≈ places billed).
    Safe no-op if Apify is unavailable/disabled.
    """
    client = _get_apify()
    if client is None or not ENABLE_APIFY:
        return

    # Select companies needing Apify and build their queries (dedupe identical strings).
    query_to_cids: dict[str, list[str]] = {}
    cid_host: dict[str, str] = {}
    for c in companies:
        p = c.properties
        needs = _blank(p, "address") or _blank(p, "phone")
        if not needs:
            continue
        name = p.get("name") or ""
        site = normalize_website(p.get("website") or p.get("domain", ""))
        q = _build_place_query(name, p.get("city") or p.get("state"), None)
        if not q or not site:
            continue
        query_to_cids.setdefault(q, []).append(c.id)
        cid_host[c.id] = _host(site)

    queries = list(query_to_cids.keys())
    if MAX_APIFY_CALLS is not None:
        queries = queries[:MAX_APIFY_CALLS]
    if not queries:
        log.info("Apify prefetch: no companies need a lookup")
        return

    log.info(f"Apify prefetch: {len(queries)} queries in chunks of {APIFY_BATCH_SIZE}")
    for start in range(0, len(queries), APIFY_BATCH_SIZE):
        chunk = queries[start:start + APIFY_BATCH_SIZE]
        try:
            run = client.actor(APIFY_PLACES_ACTOR).call(run_input={
                "searchStringsArray": chunk,
                "maxCrawledPlacesPerSearch": 1,
                "language": "en",
            })
            with _lock:
                stats.apify_calls += len(chunk)
            ds_id = getattr(run, "default_dataset_id", None)
            if ds_id is None and isinstance(run, dict):
                ds_id = run.get("defaultDatasetId")
            items = list(client.dataset(ds_id).iterate_items())
        except Exception as e:
            log.warning(f"Apify batch failed (chunk @ {start}): {e}")
            continue

        # Map each place back to its company(ies) by the echoed searchString.
        by_query: dict[str, dict] = {}
        for it in items:
            ss = (it.get("searchString") or "").strip()
            if ss and ss not in by_query:
                by_query[ss] = it
        for q in chunk:
            place = by_query.get(q)
            for cid in query_to_cids.get(q, []):
                if place and _accept_place(cid_host.get(cid, ""), place):
                    _APIFY_CACHE[cid] = _place_to_fields(place)
                    with _lock:
                        stats.apify_hits += 1
                else:
                    _APIFY_CACHE[cid] = None
        log.info(f"  Apify prefetch progress: {min(start + APIFY_BATCH_SIZE, len(queries))}/{len(queries)}")

# ── CORE ENRICHMENT ───────────────────────────────────────────────────────────
def normalize_website(website: str) -> str:
    website = (website or "").strip().rstrip("/")
    if not website:
        return ""
    if not website.startswith("http"):
        website = "https://" + website
    return website

def _apply_derived(updates: dict, props: dict, state_val: str, country_val: str):
    """
    Fill the enum/derived dashboard fields (state_drop_down, coast, country_dropdown)
    from a state/country value — fill-only. Each helper returns None on no-match so we
    never write an invalid enumeration option. Won't clobber a value already set this run.
    """
    if state_val:
        if _blank(props, "state_drop_down") and "state_drop_down" not in updates:
            sd = to_state_dropdown(state_val)
            if sd:
                updates["state_drop_down"] = sd
        if _blank(props, "coast") and "coast" not in updates:
            co = to_coast(state_val)
            if co:
                updates["coast"] = co
    if country_val:
        if _blank(props, "country_dropdown") and "country_dropdown" not in updates:
            cd = to_country_dropdown(country_val)
            if cd:
                updates["country_dropdown"] = cd

def _infer_country(state: str, country: str) -> str:
    """
    Resolve country WITHOUT guessing 'US' for international dealers (the all-domains
    scope includes UK/AU/etc). Priority: an explicit country we can normalize → its
    ISO/name; else infer from the state (US state → 'US', Ontario → 'CA'); else blank.
    Returns a value suitable for the free-text `country` field / dropdown derivation.
    """
    if country and to_country_dropdown(country):
        return country
    ab = _state_to_abbrev(state)
    if ab == "ON":
        return "Canada"
    if ab:  # any other resolved abbrev is a US state
        return "US"
    return country or ""  # keep an unrecognized explicit value; else blank (no US guess)

def _apply_address_fields(updates: dict, address: str, city: str, state: str,
                          zip_: str, country: str):
    """
    Write scraped address fields into `updates` with balanced validation:
    keep address/state as-is (state is enum-guarded downstream), drop a city that looks
    like an artifact and a zip that isn't a valid US code. Country is inferred (never
    blindly defaulted to US) so international dealers don't get mislabeled.
    """
    if address:
        updates["address"] = address
    cc = clean_city(city)
    if cc:
        updates["city"] = cc
    if state:
        updates["state"] = state
    vz = valid_zip(zip_)
    if vz:
        updates["zip"] = vz
    ctry = _infer_country(state, country)
    if ctry:
        updates["country"] = ctry

def enrich_company(company) -> dict | None:
    props   = company.properties
    website = normalize_website(props.get("website") or props.get("domain", ""))

    missing = missing_target_fields(props)
    if not missing:
        log.info("  Skipping — all 7 target fields already filled")
        return None

    log.info(f"  Missing target fields: {missing}")

    updates = {}
    found_on_page = None
    found_via = None
    phone_val = None  # formatted phone string from any source

    # ── Step 1: derive enum/coast fields from data HubSpot ALREADY has ($0, no network)
    _apply_derived(updates, props, props.get("state"), props.get("country"))

    # ── Step 2: scrape only if a scrapeable field is still blank (and we have a site)
    missing_scrape = {f for f in SCRAPE_FIELDS if _blank(props, f)}
    if missing_scrape and website:
        # Walk pages in priority order; stop at first complete address
        for path in PAGE_ORDER:
            url = website + path
            soup = free_scrape(url)
            if soup is None:
                continue

            # Always grab logo, LinkedIn, and rooftop count from homepage
            if path == "":
                if not updates.get("hs_logo_url"):
                    logo = extract_logo(soup, website)
                    if logo:
                        updates["hs_logo_url"] = logo
                if not updates.get("linkedin_company_page"):
                    li = extract_linkedin_url(soup)
                    if li:
                        updates["linkedin_company_page"] = li
                if "scraped_rooftop_count" not in updates:
                    rc = extract_rooftop_count(soup)
                    if rc:
                        updates["scraped_rooftop_count"] = rc

            if updates.get("address"):
                continue  # already have it, but keep crawling pages for logo if needed

            cand, technique = best_address_on_page(soup)
            if cand and cand.get("address"):
                _apply_address_fields(updates, cand["address"], cand["city"],
                                      cand["state"], cand["zip"], cand.get("country") or "US")
                if cand.get("boardline_number"):
                    phone_val = phone_val or cand["boardline_number"]
                found_on_page = path or "/"
                found_via = technique
                log.info(f"  Address via {technique} on {path or '/'}")
                if updates.get("hs_logo_url"):
                    break

        # ── Apify-FIRST: it's cheaper + faster than Firecrawl and bulk runs have already
        # pre-resolved it into _APIFY_CACHE. Consume that (or do a live lookup for
        # calibration/--ids) before paying for Firecrawl. (budget-gated)
        need_addr  = "address" in missing_scrape and not updates.get("address")
        need_phone = "phone" in missing and not phone_val
        if (need_addr or need_phone) and _apify_budget_left():
            if company.id in _APIFY_CACHE:
                pl = _APIFY_CACHE[company.id]
            else:
                name = props.get("name") or ""
                pl = apify_places_lookup(name, website,
                                         updates.get("city") or props.get("city"),
                                         updates.get("state") or props.get("state"))
            if pl:
                if need_addr and pl.get("address"):
                    _apply_address_fields(updates, pl.get("address", ""), pl.get("city", ""),
                                          pl.get("state", ""), pl.get("zip", ""),
                                          pl.get("country") or "US")
                    found_on_page = found_on_page or "google_places"
                    found_via = found_via or "apify_places"
                    log.info("  Address via apify_places")
                if pl.get("phone"):
                    phone_val = phone_val or pl["phone"]

        # ── Firecrawl fallback: only for the residual Apify couldn't resolve (budget-gated)
        if "address" in missing_scrape and not updates.get("address") and _fc_budget_left():
            fc_data, source_url = firecrawl_map_then_extract(website)
            if fc_data.get("street_address"):
                _apply_address_fields(updates, fc_data.get("street_address", ""),
                                      fc_data.get("city", ""), fc_data.get("state", ""),
                                      fc_data.get("zip", ""), fc_data.get("country") or "US")
                found_on_page = source_url
                found_via = "firecrawl"
                log.info(f"  Address via firecrawl on {source_url}")
            if fc_data.get("phone"):
                phone_val = phone_val or fc_data["phone"]

    # ── Step 3: re-derive enums from any newly scraped state/country
    _apply_derived(updates,
                   props,
                   updates.get("state") or props.get("state"),
                   updates.get("country") or props.get("country"))

    # ── Phone: validate (10-digit US/CA), write the formatted string to `phone` and
    # keep the legacy numeric `boardline_number`. Write-back casts boardline_number to int.
    phone_val = valid_phone(phone_val) if phone_val else None
    if phone_val:
        updates["phone"] = phone_val
        updates["boardline_number"] = phone_val

    # Tag metadata for Supabase (stripped before HubSpot write via SUPABASE_ONLY_FIELDS)
    if found_on_page:
        updates["_extractor"]  = found_via
        updates["_source_page"] = found_on_page
        log_calibration({
            "company_id":     company.id,
            "domain":         website,
            "found_on_page":  found_on_page,
            "extractor":      found_via,
            "address":        updates.get("address", ""),
        })
        with _lock:
            stats.page_hits[found_on_page] += 1
            stats.extractor_hits[found_via] += 1

    # Track per-field hit rate (the 7 dashboard fields + bonus media fields)
    with _lock:
        for f in ["address", "city", "zip", "phone",
                  "state_drop_down", "country_dropdown", "coast",
                  "hs_logo_url"]:
            if updates.get(f):
                stats.field_hits[f] += 1

    # Fill-only guard: drop any target/address field that was NOT blank — never overwrite.
    # (boardline_number, hs_logo_url, linkedin_company_page intentionally ungated.)
    for f in list(updates.keys()):
        if f in (TARGET_FIELDS | ADDRESS_FIELDS) and not _blank(props, f):
            del updates[f]

    # Strip empty strings
    return {k: v for k, v in updates.items() if v} or None

# ── HUBSPOT WRITE BACK ────────────────────────────────────────────────────────
def update_company(company_id: str, updates: dict):
    try:
        # boardline_number must be digits-only int
        if "boardline_number" in updates:
            digits = re.sub(r"\D", "", str(updates["boardline_number"]))
            if digits:
                updates["boardline_number"] = int(digits)
            else:
                del updates["boardline_number"]

        # Strip fields that can't be written to HubSpot
        updates.pop("potential_rooftops", None)
        for f in SUPABASE_ONLY_FIELDS:
            updates.pop(f, None)

        if not updates:
            log.info(f"Nothing to write for {company_id}")
            return

        hs_client.crm.companies.basic_api.update(
            company_id=company_id,
            simple_public_object_input={"properties": updates}
        )
        log.info(f"  Updated {company_id}: {list(updates.keys())}")
    except ApiException as e:
        log.error(f"HubSpot update failed {company_id}: {e}")
        with _lock:
            stats.errors += 1

# ── SUPABASE WRITE ────────────────────────────────────────────────────────────
def upsert_to_supabase(company_id: str, domain: str, dealership_type: str, updates: dict):
    """Upsert enrichment result to company_enrichments table. Never raises — failures are warnings."""
    row = {
        "hubspot_company_id":    company_id,
        "domain":                domain,
        "dealership_type":       dealership_type,
        "address":               updates.get("address"),
        "city":                  updates.get("city"),
        "state":                 updates.get("state"),
        "country":               updates.get("country"),
        "zip":                   updates.get("zip"),
        "boardline_number":      str(updates.get("boardline_number") or ""),
        "phone":                 updates.get("phone"),
        "state_drop_down":       updates.get("state_drop_down"),
        "country_dropdown":      updates.get("country_dropdown"),
        "coast":                 updates.get("coast"),
        "hs_logo_url":           updates.get("hs_logo_url"),
        "linkedin_company_page": updates.get("linkedin_company_page"),
        "scraped_rooftop_count": updates.get("scraped_rooftop_count"),
        "extractor":             updates.get("_extractor"),
        "source_page":           updates.get("_source_page"),
    }
    row = {k: v for k, v in row.items() if v not in (None, "")}
    try:
        sb_client.table("company_enrichments").upsert(
            row, on_conflict="hubspot_company_id"
        ).execute()
        log.debug(f"  Supabase upserted {company_id}")
    except Exception as e:
        log.warning(f"  Supabase upsert failed {company_id}: {e}")

# ── REPORTING ─────────────────────────────────────────────────────────────────
def print_summary(filter_label: str, total_in_scope: int | None, done_count: int):
    proc = stats.processed or 1  # avoid div by zero
    def pct(k):
        return f"{(stats.field_hits[k] / proc) * 100:5.1f}%  ({stats.field_hits[k]}/{proc})"

    lines = [
        "",
        "═══ Enrichment Summary ═══",
        f"Filter:              {filter_label}",
        f"Total in scope:      {total_in_scope if total_in_scope is not None else 'n/a'}",
        f"Processed this run:  {stats.processed}",
        f"Skipped (done):      {done_count}",
        f"Errors:              {stats.errors}",
        "",
        "Per-field write rate (of processed):",
        f"  address:           {pct('address')}",
        f"  city:              {pct('city')}",
        f"  zip:               {pct('zip')}",
        f"  phone:             {pct('phone')}",
        f"  state_drop_down:   {pct('state_drop_down')}",
        f"  country_dropdown:  {pct('country_dropdown')}",
        f"  coast:             {pct('coast')}",
        f"  hs_logo_url:       {pct('hs_logo_url')}",
        "",
        "Address found on:",
    ]
    for page, n in stats.page_hits.most_common():
        lines.append(f"  {page:<20} {n}")
    lines.append("")
    lines.append("Address extractor breakdown:")
    for tech, n in stats.extractor_hits.most_common():
        lines.append(f"  {tech:<20} {n}")
    lines.append("")
    lines.append(f"Firecrawl credits used: {stats.fc_map_credits + stats.fc_extract_credits}  "
                 f"(map: {stats.fc_map_credits}, extract: {stats.fc_extract_credits})")
    lines.append(f"Apify Places runs: {stats.apify_calls}  (domain-matched hits: {stats.apify_hits})")
    lines.append("═══════════════════════════")
    print("\n".join(lines))
    log.info("Summary printed above")

# ── FILL-RATE REPORT (leadership before/after) ────────────────────────────────
REPORT_FIELDS = ["address", "city", "zip", "phone",
                 "state_drop_down", "country_dropdown", "coast"]

def _report_base_filters(scope: str) -> list:
    """
    Universe filters for the report.
      scope="all-domains" → domain known (147k)
      scope="dealership"  → Relevant + domain + type IN [Independent, Franchise]
    Counts use resp.total which is accurate above 10k, so no id-seek needed here.
    """
    if scope == "all-domains":
        return [Filter(property_name="domain", operator="HAS_PROPERTY")]
    return [
        Filter(property_name="website_status",     operator="EQ", value="Relevant"),
        Filter(property_name="domain",             operator="HAS_PROPERTY"),
        Filter(property_name="type_of_dealership", operator="IN",
               values=["Independent", "Franchise"]),
    ]

def report_fill_rates(scope: str = "dealership"):
    """Print per-field fill rate over the chosen universe — the leadership deliverable."""
    base = _report_base_filters(scope)
    total = count_companies(base)
    denom = total or 1
    print(f"\n═══ Fill-rate report — scope={scope}: {total} companies ═══")
    print(f"{'field':<20}{'filled':>10}{'fill %':>10}")
    for field in REPORT_FIELDS:
        filled = count_companies(base + [Filter(property_name=field, operator="HAS_PROPERTY")])
        print(f"{field:<20}{filled:>10}{(filled / denom) * 100:>9.2f}%")
        time.sleep(0.2)  # gentle on the Search API
    print("══════════════════════════════════════════════════════")

# ── MAIN ──────────────────────────────────────────────────────────────────────
def main():
    global ENABLE_FIRECRAWL, ENABLE_APIFY, MAX_FC_CREDITS, MAX_APIFY_CALLS

    parser = argparse.ArgumentParser()
    parser.add_argument("--dealership", choices=["independent", "franchise"], default=None,
                        help="Scope to a single type_of_dealership (Relevant + domain known)")
    parser.add_argument("--scope", choices=["all-domains", "relevant"], default=None,
                        help="Universe: 'all-domains' = every domain-known company (~147k, FREE pass); "
                             "'relevant' = website_status=Relevant + domain (~74.8k, PAID pass)")
    parser.add_argument("--phase", choices=["free", "paid", "all"], default="all",
                        help="free = no paid fallbacks; paid/all = Firecrawl+Apify enabled (subject to caps)")
    parser.add_argument("--max-fc-credits", type=int, default=None,
                        help="Stop firing Firecrawl after this many credits this run")
    parser.add_argument("--max-apify-calls", type=int, default=None,
                        help="Stop firing Apify after this many lookups this run")
    parser.add_argument("--count-only", action="store_true",
                        help="Just report how many companies match the scope, then exit")
    parser.add_argument("--report", action="store_true",
                        help="Print per-field fill rates, then exit")
    parser.add_argument("--report-scope", choices=["dealership", "all-domains"],
                        default="dealership", help="Universe for --report (default dealership)")
    parser.add_argument("--limit", type=int, default=None,
                        help="Max companies to process (smoke testing)")
    parser.add_argument("--workers", type=int, default=None,
                        help=f"Concurrent workers (default {MAX_WORKERS}); raise for the free pass")
    parser.add_argument("--ids", nargs="+", default=None,
                        help="Specific company IDs to process (overrides scope)")
    args = parser.parse_args()

    # ── Report mode (no scope/ids required)
    if args.report:
        report_fill_rates(args.report_scope)
        return

    # ── Apply phase + cost caps to the runtime paid tiers
    if args.phase == "free":
        ENABLE_FIRECRAWL = False
        ENABLE_APIFY = False
    MAX_FC_CREDITS  = args.max_fc_credits
    MAX_APIFY_CALLS = args.max_apify_calls
    log.info(f"Phase={args.phase} | Firecrawl={ENABLE_FIRECRAWL} (cap={MAX_FC_CREDITS}) | "
             f"Apify={ENABLE_APIFY} (cap={MAX_APIFY_CALLS})")

    if not args.dealership and not args.scope and not args.ids:
        parser.error("Must provide one of --dealership, --scope, or --ids")

    # Map CLI lowercase to the HubSpot enum value
    type_map = {"independent": "Independent", "franchise": "Franchise"}
    dealership_value = type_map.get(args.dealership) if args.dealership else None

    # Resolve the universe filters (id-seek fetch handles >10k)
    if args.scope == "all-domains":
        base_filters = _scope_filters("all-domains")
        filter_label = "all-domains (domain known)"
    elif args.scope == "relevant":
        base_filters = _scope_filters("relevant")
        filter_label = "relevant (website_status=Relevant, domain known)"
    elif dealership_value:
        base_filters = _scope_filters("dealership", dealership_value)
        filter_label = f"{dealership_value} (Relevant, domain known)"
    else:
        base_filters = None  # --ids path

    # ── Count-only mode
    if args.count_only:
        if base_filters is None:
            parser.error("--count-only requires --dealership or --scope")
        total = count_companies(base_filters)
        print(f"\nCompanies matching {filter_label}: {total}\n")
        return

    done = load_progress()

    # ── Fetch companies
    if args.ids:
        companies = fetch_companies_by_ids(args.ids)
        to_process = list(companies)
        total_in_scope = None
        filter_label = f"IDs ({len(args.ids)})"
    else:
        total_in_scope = count_companies(base_filters)
        max_fetch = args.limit * 3 if args.limit else None  # overshoot for skipped/done filtering
        companies = fetch_companies(base_filters, max_fetch=max_fetch)
        to_process = [c for c in companies if c.id not in done]
        if args.limit:
            to_process = to_process[:args.limit]

    skipped_count = len(done)
    log.info(f"To process: {len(to_process)} | Already done: {skipped_count} | In scope: {total_in_scope}")

    # ── Bulk Apify prefetch (batched) — only when Apify is enabled and we're processing
    # more than a handful of companies. Pre-resolves address/phone into _APIFY_CACHE so
    # the per-company workers do a cache lookup instead of one actor run each.
    if ENABLE_APIFY and _get_apify() is not None and len(to_process) > 5:
        prefetch_apify(to_process)

    def process_one(company) -> str:
        """Worker: enrich one company, write to Supabase + HubSpot, return its ID."""
        cid             = company.id
        website         = company.properties.get("website") or company.properties.get("domain", "")
        dealership_type = company.properties.get("type_of_dealership", "")
        log.info(f"  {cid} — {website}")
        try:
            updates = enrich_company(company)
            with _lock:
                stats.processed += 1
            if updates is None and not missing_target_fields(company.properties):
                log.info(f"  {cid} — all target fields complete, skipped")
            elif updates:
                # 1. Supabase — full record including metadata + supabase-only fields
                upsert_to_supabase(cid, website, dealership_type, updates)
                # 2. HubSpot — supabase-only fields are stripped inside update_company()
                update_company(cid, updates)
            else:
                log.info(f"  No data extracted for {cid}")
                log_failed_company({"company_id": cid, "domain": website, "reason": "no_address_found"})
        except Exception as e:
            log.error(f"Error processing {cid}: {e}")
            with _lock:
                stats.errors += 1
        return cid

    # ── Concurrent processing loop (workers parallel threads; paid tiers stay
    # semaphore-limited regardless, so raising workers mainly speeds the free pass)
    workers = args.workers or MAX_WORKERS
    log.info(f"Processing with {workers} workers")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(process_one, c): c for c in to_process}
        for completed_count, future in enumerate(as_completed(futures), start=1):
            cid = future.result()
            with _lock:
                done.add(cid)
                if completed_count % 50 == 0:
                    save_progress(done)

    save_progress(done)
    log.info("✅ Enrichment complete")
    print_summary(filter_label, total_in_scope, skipped_count)

if __name__ == "__main__":
    main()
