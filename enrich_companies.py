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
BATCH_SIZE        = 100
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
    "website", "domain", "type_of_dealership", "website_status",
    "address", "city", "state", "country", "zip",
    "hs_logo_url", "boardline_number", "linkedin_company_page",
]

# The 6 address fields we check for completeness.
# A company is skipped if ALL of these are already filled.
ADDRESS_FIELDS = {"address", "city", "state", "country", "zip"}

def missing_address_fields(props: dict) -> set:
    """Return the subset of ADDRESS_FIELDS that are blank/null for this company."""
    return {f for f in ADDRESS_FIELDS if not (props.get(f) or "").strip()}

# ── LOGGING ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()]
)
log = logging.getLogger(__name__)
# Suppress noisy per-request logs from httpx
logging.getLogger("httpx").setLevel(logging.WARNING)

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

def _build_filter_group(dealership_type: str) -> FilterGroup:
    """
    dealership_type: "Independent" or "Franchise" (case must match HubSpot value).
    """
    return FilterGroup(filters=[
        Filter(property_name="website_status",     operator="EQ", value="Relevant"),
        Filter(property_name="domain",             operator="HAS_PROPERTY"),
        Filter(property_name="type_of_dealership", operator="EQ", value=dealership_type),
    ])

def count_filtered_companies(dealership_type: str) -> int:
    """Return total count matching the filter (1 cheap search request)."""
    req = PublicObjectSearchRequest(
        filter_groups=[_build_filter_group(dealership_type)],
        properties=["domain"],
        limit=1,
    )
    resp = hs_client.crm.companies.search_api.do_search(public_object_search_request=req)
    return resp.total

def fetch_filtered_companies(dealership_type: str, max_fetch: int | None = None):
    """Paginate through Search API results matching the filter."""
    companies = []
    after = None
    while True:
        req = PublicObjectSearchRequest(
            filter_groups=[_build_filter_group(dealership_type)],
            properties=PROPS_TO_FETCH,
            limit=BATCH_SIZE,
            after=after,
        )
        resp = hs_client.crm.companies.search_api.do_search(public_object_search_request=req)
        companies.extend(resp.results)

        if max_fetch and len(companies) >= max_fetch:
            companies = companies[:max_fetch]
            break
        if not resp.paging or not resp.paging.next:
            break
        after = resp.paging.next.after
        time.sleep(0.2)

    log.info(f"Fetched {len(companies)} {dealership_type} companies (total in scope: {resp.total})")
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

# ── CORE ENRICHMENT ───────────────────────────────────────────────────────────
def normalize_website(website: str) -> str:
    website = (website or "").strip().rstrip("/")
    if not website:
        return ""
    if not website.startswith("http"):
        website = "https://" + website
    return website

def enrich_company(company) -> dict | None:
    props   = company.properties
    website = normalize_website(props.get("website") or props.get("domain", ""))
    if not website:
        return None

    missing = missing_address_fields(props)
    if not missing:
        log.info(f"  Skipping — all address fields already filled")
        return None

    log.info(f"  Missing fields: {missing}")

    updates = {}
    found_on_page = None
    found_via = None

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
            continue  # already have it, but keep crawling pages for logo if we got here without one

        cand, technique = best_address_on_page(soup)
        if cand and cand.get("address"):
            updates.update({
                "address":          cand["address"],
                "city":             cand["city"],
                "state":            cand["state"],
                "country":          cand.get("country") or "US",
                "zip":              cand["zip"],
            })
            if cand.get("boardline_number"):
                updates["boardline_number"] = cand["boardline_number"]
            found_on_page = path or "/"
            found_via = technique
            log.info(f"  Address via {technique} on {path or '/'}")
            # Don't break — keep walking to ensure we get logo from homepage if first hit was elsewhere
            if updates.get("hs_logo_url"):
                break

    # If still no address, try Firecrawl map+extract on the homepage
    if not updates.get("address"):
        fc_data, source_url = firecrawl_map_then_extract(website)
        if fc_data.get("street_address"):
            updates.update({
                "address": fc_data.get("street_address", ""),
                "city":    fc_data.get("city", ""),
                "state":   fc_data.get("state", ""),
                "country": fc_data.get("country") or "US",
                "zip":     fc_data.get("zip", ""),
            })
            found_on_page = source_url
            found_via = "firecrawl"
            log.info(f"  Address via firecrawl on {source_url}")
        if fc_data.get("phone") and not updates.get("boardline_number"):
            updates["boardline_number"] = fc_data["phone"]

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

    # Track per-field hit rate
    with _lock:
        for f in ["address", "city", "state", "country", "zip", "hs_logo_url", "boardline_number"]:
            if updates.get(f):
                stats.field_hits[f] += 1

    # Only keep address fields that were actually missing — never overwrite existing values
    for f in list(updates.keys()):
        if f in ADDRESS_FIELDS and f not in missing:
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
        "Per-field hit rate:",
        f"  address:           {pct('address')}",
        f"  city:              {pct('city')}",
        f"  state:             {pct('state')}",
        f"  zip:               {pct('zip')}",
        f"  hs_logo_url:       {pct('hs_logo_url')}",
        f"  boardline_number:  {pct('boardline_number')}",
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
    lines.append("═══════════════════════════")
    print("\n".join(lines))
    log.info("Summary printed above")

# ── MAIN ──────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dealership", choices=["independent", "franchise"], default=None,
                        help="Filter by type_of_dealership")
    parser.add_argument("--count-only", action="store_true",
                        help="Just report how many companies match the filter, then exit")
    parser.add_argument("--limit", type=int, default=None,
                        help="Max companies to process (smoke testing)")
    parser.add_argument("--ids", nargs="+", default=None,
                        help="Specific company IDs to process (overrides --dealership)")
    args = parser.parse_args()

    if not args.dealership and not args.ids:
        parser.error("Must provide either --dealership or --ids")

    # Map CLI lowercase to the HubSpot enum value
    type_map = {"independent": "Independent", "franchise": "Franchise"}
    dealership_value = type_map.get(args.dealership) if args.dealership else None

    # ── Count-only mode
    if args.count_only:
        if not dealership_value:
            parser.error("--count-only requires --dealership")
        total = count_filtered_companies(dealership_value)
        print(f"\n{dealership_value} companies matching filter "
              f"(website_status=Relevant, domain known): {total}\n")
        return

    done = load_progress()

    # ── Fetch companies
    if args.ids:
        companies = fetch_companies_by_ids(args.ids)
        to_process = list(companies)
        total_in_scope = None
        filter_label = f"IDs ({len(args.ids)})"
    else:
        total_in_scope = count_filtered_companies(dealership_value)
        max_fetch = args.limit * 3 if args.limit else None  # overshoot for skipped/done filtering
        companies = fetch_filtered_companies(dealership_value, max_fetch=max_fetch)
        to_process = [c for c in companies if c.id not in done]
        if args.limit:
            to_process = to_process[:args.limit]
        filter_label = f"{dealership_value} (website_status=Relevant, domain known)"

    skipped_count = len(done)
    log.info(f"To process: {len(to_process)} | Already done: {skipped_count} | In scope: {total_in_scope}")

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
            if updates is None and not missing_address_fields(company.properties):
                log.info(f"  {cid} — all fields complete, skipped")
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

    # ── Concurrent processing loop (MAX_WORKERS parallel threads)
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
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
