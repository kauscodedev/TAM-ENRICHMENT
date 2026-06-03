-- Run this once in Supabase SQL Editor → New Query → Run
-- Creates the company_enrichments table for the Phase 1 address enrichment pipeline.

create table if not exists company_enrichments (
  id                    uuid primary key default gen_random_uuid(),
  hubspot_company_id    text not null,
  domain                text,
  dealership_type       text,             -- 'Independent' or 'Franchise'

  -- Address fields (also written to HubSpot)
  address               text,
  city                  text,
  state                 text,
  country               text,
  zip                   text,

  -- Contact (also written to HubSpot)
  boardline_number      text,

  -- Media (also written to HubSpot)
  hs_logo_url           text,
  linkedin_company_page text,             -- also written to HubSpot linkedin_company_page

  -- Rooftop count — HubSpot potential_rooftops is read-only, stored here only
  scraped_rooftop_count integer,

  -- Extraction metadata
  extractor             text,             -- schema_org | microdata | page_regex | footer_regex | firecrawl
  source_page           text,             -- '/' or full firecrawl URL

  -- Timestamps & flags
  enriched_at           timestamptz default now(),
  pushed_to_hubspot     boolean default true,

  unique(hubspot_company_id)
);

-- The enrichment script uses the publishable (anon) key, not the service_role key.
-- Disable RLS so the anon key can write without authentication policies.
alter table company_enrichments disable row level security;

-- ── 2026-06-03: expanded to the 7 leadership-tracked dashboard fields.
-- Additive + idempotent — safe to re-run on the existing table.
alter table company_enrichments add column if not exists phone            text;
alter table company_enrichments add column if not exists state_drop_down  text;  -- full state name / Ontario
alter table company_enrichments add column if not exists country_dropdown text;  -- full country name
alter table company_enrichments add column if not exists coast            text;  -- East | West | Central

-- Useful indexes for querying
create index if not exists idx_ce_domain          on company_enrichments(domain);
create index if not exists idx_ce_dealership_type on company_enrichments(dealership_type);
create index if not exists idx_ce_enriched_at     on company_enrichments(enriched_at desc);
create index if not exists idx_ce_state           on company_enrichments(state);
