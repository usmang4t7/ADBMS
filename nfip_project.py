#!/usr/bin/env python3
"""
NFIP Flood Insurance Database project: the COMPLETE code in ONE Python file.
Advanced DBMS, Complex Computing Problem, dataset 11 (OpenFEMA NFIP Claims and Policies). PostgreSQL 14+ (tested on 16).

What it does, in order (each step can also be run alone with --steps):
  generate     Task 1  create NFIP-shaped RAW CSV files in ./raw (ONLY if they are missing; real FEMA files are used if present)
  staging      Task 1  load the CSVs unchanged into all-text staging tables and profile every column
  schema       Task 2  normalised schema (3NF), keys, CHECK constraints, first indexes, reference data
  etl          Task 3  cleaning views, load, transformation log (etl_log) and row-count reconciliation
  queries      Task 4  two views and 15 advanced SQL queries (windows, recursive CTE, ROLLUP/CUBE/GROUPING SETS, spatial, temporal)
  performance  Task 5  EXPLAIN ANALYZE before/after for four experiments
  triggers     Task 6  validation trigger, audit table, live summary table and a demonstration
  concurrency  Task 6  two sessions update the same row under READ COMMITTED and REPEATABLE READ
  charts       Task 7  ten charts; every number comes from SQL, Python only draws

Setup:
  pip install psycopg2-binary matplotlib numpy
  export PGHOST=localhost PGPORT=5432 PGUSER=postgres PGDATABASE=nfip      (and PGPASSWORD if needed)
  python nfip_project.py --create-db          # creates the database if missing, then runs everything
  python nfip_project.py --steps etl queries  # run only some steps

IMPORTANT: if ./raw has no files, the "generate" step creates SYNTHETIC practice data (FEMA's site could not be reached when
this was built). To use real data, save the OpenFEMA files as raw/FimaNfipClaims.csv and raw/FimaNfipPolicies.csv first,
check the column list in SQL_STAGING_AND_PROFILING and every rule in SQL_ETL_CLEANING against FEMA's data dictionary,
and recompute every number in your report.

Output: ./output (profiling, ETL log, query results, EXPLAIN plans, trigger and concurrency demos) and ./charts.
"""
import argparse, csv, datetime as dt, json, os, random, re, statistics, sys, threading, time

import psycopg2
from psycopg2 import errors

BASE = os.path.dirname(os.path.abspath(__file__))
PG = dict(host=os.environ.get("PGHOST", "localhost"), port=os.environ.get("PGPORT", "5432"),
          user=os.environ.get("PGUSER", "postgres"), dbname=os.environ.get("PGDATABASE", "nfip"))


# =====================================================================================================================
# Connection helpers
# =====================================================================================================================
def connect(dbname=None):
    """New autocommit connection with the project's search_path."""
    c = psycopg2.connect(**{**PG, "dbname": dbname or PG["dbname"]})
    c.autocommit = True
    c.cursor().execute("SET search_path = nfip, public")
    return c


def create_database():
    c = connect("postgres")
    cur = c.cursor()
    cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (PG["dbname"],))
    if cur.fetchone():
        print(f"database {PG['dbname']} already exists")
    else:
        cur.execute(f'CREATE DATABASE "{PG["dbname"]}"')
        print(f"database {PG['dbname']} created")
    c.close()


class Tee:
    """Copy everything printed inside a `with` block to a file as well."""
    def __init__(self, path):
        self.f, self.stdout = open(path, "w", encoding="utf-8"), sys.stdout
    def write(self, s):
        self.f.write(s); self.stdout.write(s)
    def flush(self):
        self.f.flush(); self.stdout.flush()
    def __enter__(self):
        sys.stdout = self; return self
    def __exit__(self, *exc):
        sys.stdout = self.stdout; self.f.close()


# =====================================================================================================================
# SQL SCRIPTS (embedded as text; the runner below executes them statement by statement)
# =====================================================================================================================
SQL_STAGING_AND_PROFILING = r"""
-- 01_staging_and_profiling.sql
-- Run: psql -v ON_ERROR_STOP=1 -f 01_staging_and_profiling.sql   (from the project root; raw files in ./raw)
-- Loads the ORIGINAL CSV files unchanged into all-TEXT staging tables, then profiles them (Task 1).

DROP SCHEMA IF EXISTS stg CASCADE;
CREATE SCHEMA stg;

CREATE TABLE stg.claims (
  id text, dateOfLoss text, yearOfLoss text, state text, countyCode text, reportedZipCode text,
  ratedFloodZone text, occupancyType text, originalConstructionDate text, floodEvent text,
  causeOfDamage text, totalBuildingInsuranceCoverage text, totalContentsInsuranceCoverage text,
  amountPaidOnBuildingClaim text, amountPaidOnContentsClaim text, amountPaidOnIncreasedCostOfComplianceClaim text,
  buildingDamageAmount text, contentsDamageAmount text, waterDepth text, elevatedBuildingIndicator text,
  baseFloodElevation text, latitude text, longitude text, dateOfLossFlag text, policyCount text
);

CREATE TABLE stg.policies (
  id text, policyEffectiveDate text, policyTerminationDate text, policyCount text, propertyState text,
  countyCode text, reportedZipCode text, ratedFloodZone text, occupancyType text, originalConstructionDate text,
  numberOfFloorsInInsuredBuilding text, buildingReplacementCost text, totalBuildingInsuranceCoverage text,
  totalContentsInsuranceCoverage text, totalInsurancePremiumOfThePolicy text, latitude text, longitude text,
  policyCost text, iccPremium text, policyType text
);

\copy stg.claims   FROM 'raw/FimaNfipClaims.csv'   WITH (FORMAT csv, HEADER true)
\copy stg.policies FROM 'raw/FimaNfipPolicies.csv' WITH (FORMAT csv, HEADER true)

-- ---------- Profiling: row counts, NULL/blank %, distinct counts ----------
DROP TABLE IF EXISTS stg.profile;
CREATE TABLE stg.profile (tbl text, column_name text, row_count bigint, blank_count bigint,
                          blank_pct numeric(6,2), distinct_values bigint);

DO $$
DECLARE r record; n bigint; b bigint; d bigint;
BEGIN
  FOR r IN SELECT table_name, column_name FROM information_schema.columns
           WHERE table_schema='stg' AND table_name IN ('claims','policies')
           ORDER BY table_name, ordinal_position LOOP
    EXECUTE format('SELECT count(*), count(*) FILTER (WHERE %1$I IS NULL OR btrim(%1$I)=''''), count(DISTINCT %1$I) FROM stg.%2$I',
                   r.column_name, r.table_name) INTO n, b, d;
    INSERT INTO stg.profile VALUES (r.table_name, r.column_name, n, b, round(100.0*b/n,2), d);
  END LOOP;
END $$;

SELECT * FROM stg.profile ORDER BY tbl, blank_pct DESC;

-- Duplicate keys
SELECT 'claims' AS tbl, count(*) - count(DISTINCT id) AS duplicate_id_rows FROM stg.claims
UNION ALL
SELECT 'policies', count(*) - count(DISTINCT id) FROM stg.policies;

-- Value inspection (messy codes / formats / anomalies)
SELECT 'state values' AS check, state AS value, count(*) FROM stg.claims GROUP BY state ORDER BY 3 DESC LIMIT 25;
SELECT 'flood zone values' AS check, ratedFloodZone AS value, count(*) FROM stg.claims GROUP BY 2 ORDER BY 3 DESC;
SELECT 'cause codes' AS check, causeOfDamage AS value, count(*) FROM stg.claims GROUP BY 2 ORDER BY 3 DESC;
SELECT 'waterDepth values' AS check, waterDepth AS value, count(*) FROM stg.claims GROUP BY 2 ORDER BY 3 DESC;
SELECT 'date formats (claims.dateOfLoss)' AS check,
       CASE WHEN dateOfLoss ~ '^\d{4}-\d{2}-\d{2}T' THEN 'ISO timestamp'
            WHEN dateOfLoss ~ '^\d{2}/\d{2}/\d{4}$' THEN 'MM/DD/YYYY'
            WHEN btrim(coalesce(dateOfLoss,''))='' THEN 'blank' ELSE 'other' END AS value, count(*)
FROM stg.claims GROUP BY 2 ORDER BY 3 DESC;

-- Numeric ranges (using safe casts on values that look numeric)
SELECT 'claims.amountPaidOnBuildingClaim' AS col,
       min(v) AS min, max(v) AS max, round(avg(v),2) AS avg,
       count(*) FILTER (WHERE v < 0) AS negative_count
FROM (SELECT amountPaidOnBuildingClaim::numeric v FROM stg.claims WHERE amountPaidOnBuildingClaim ~ '^-?\d+(\.\d+)?$') s;
SELECT 'policies.totalBuildingInsuranceCoverage' AS col, min(v), max(v), round(avg(v),2),
       count(*) FILTER (WHERE v < 0)
FROM (SELECT totalBuildingInsuranceCoverage::numeric v FROM stg.policies WHERE totalBuildingInsuranceCoverage ~ '^-?\d+(\.\d+)?$') s;
SELECT 'claims coordinates (0,0) rows' AS check, count(*) FROM stg.claims WHERE latitude='0' AND longitude='0';
SELECT 'claims future dateOfLoss' AS check, count(*) FROM stg.claims WHERE dateOfLoss LIKE '2030%';
"""

SQL_SCHEMA = r"""
-- 02_schema.sql  (Task 2)  Normalised (3NF) schema for the NFIP property flood-insurance database.
-- Run: psql -v ON_ERROR_STOP=1 -f 02_schema.sql
--
-- Functional dependencies (summary; full list in the report):
--   state_code -> state_name
--   zone_code -> zone_description, is_sfha
--   occupancy_code -> occupancy_description
--   cause_code -> cause_description
--   event_id -> event_name, event_start_date              (event_name is also a candidate key)
--   location_id -> state_code, county_code, zip_code      ((state_code, county_code, zip_code) is a candidate key)
--   policy_id -> every policy attribute (effective date, location_id, zone_code, ... premium)
--   claim_id  -> every claim attribute (date_of_loss, location_id, zone_code, ... paid amounts)
-- Decomposition: the raw files repeat state / zone / occupancy / cause / event text on every row
-- (violating 3NF through transitive dependencies such as zip -> county -> state). Each such determinant
-- became its own table; policy and claim keep only foreign keys to them.
-- Deliberate denormalisation: claim.state_code, claim.loss_year (derivable from location / date_of_loss) and the
-- materialised view mv_state_year_summary. See 05_performance for the EXPLAIN evidence.

DROP SCHEMA IF EXISTS nfip CASCADE;
CREATE SCHEMA nfip;
SET search_path = nfip, public;

CREATE TABLE dim_state (
  state_code   char(2)     PRIMARY KEY,
  state_name   text        NOT NULL
);

CREATE TABLE dim_flood_zone (
  zone_code        varchar(4) PRIMARY KEY,
  zone_description text       NOT NULL,
  is_sfha          boolean    NOT NULL           -- Special Flood Hazard Area (A*, V* zones)
);

CREATE TABLE dim_occupancy (
  occupancy_code        char(1)  PRIMARY KEY,
  occupancy_description text     NOT NULL
);

CREATE TABLE dim_cause (
  cause_code        char(1) PRIMARY KEY,
  cause_description text    NOT NULL
);

CREATE TABLE dim_flood_event (
  event_id         serial  PRIMARY KEY,
  event_name       text    NOT NULL UNIQUE,
  event_start_date date
);

CREATE TABLE dim_location (
  location_id serial     PRIMARY KEY,
  state_code  char(2)    NOT NULL REFERENCES dim_state(state_code),
  county_code char(3)    NOT NULL,
  zip_code    char(5)    NOT NULL,
  CONSTRAINT uq_location UNIQUE (state_code, county_code, zip_code)
);

CREATE TABLE policy (
  policy_id             char(16)     PRIMARY KEY,
  effective_date        date,
  termination_date      date,
  location_id           integer      NOT NULL REFERENCES dim_location(location_id),
  zone_code             varchar(4)   NOT NULL REFERENCES dim_flood_zone(zone_code),
  occupancy_code        char(1)      NOT NULL REFERENCES dim_occupancy(occupancy_code),
  construction_year     smallint,
  floors                smallint,
  building_replacement_cost numeric(14,2),
  building_coverage     numeric(14,2),
  contents_coverage     numeric(14,2) NOT NULL DEFAULT 0,
  premium               numeric(12,2) NOT NULL,
  latitude              numeric(8,5),
  longitude             numeric(8,5),
  dq_flags              text[]       NOT NULL DEFAULT '{}',
  CONSTRAINT ck_pol_dates   CHECK (termination_date IS NULL OR effective_date IS NULL OR termination_date >= effective_date),
  CONSTRAINT ck_pol_cov     CHECK (building_coverage IS NULL OR building_coverage BETWEEN 0 AND 500000),
  CONSTRAINT ck_pol_contcov CHECK (contents_coverage BETWEEN 0 AND 500000),
  CONSTRAINT ck_pol_prem    CHECK (premium >= 0),
  CONSTRAINT ck_pol_floors  CHECK (floors IS NULL OR floors BETWEEN 1 AND 10),
  CONSTRAINT ck_pol_lat     CHECK (latitude  IS NULL OR latitude  BETWEEN 17 AND 72),
  CONSTRAINT ck_pol_lon     CHECK (longitude IS NULL OR longitude BETWEEN -180 AND -60),
  CONSTRAINT ck_pol_year    CHECK (construction_year IS NULL OR construction_year BETWEEN 1800 AND 2030)
);

CREATE TABLE claim (
  claim_id              char(16)     PRIMARY KEY,
  date_of_loss          date,
  loss_year             smallint,                           -- DENORMALISED (derivable from date_of_loss)
  location_id           integer      NOT NULL REFERENCES dim_location(location_id),
  state_code            char(2)      NOT NULL REFERENCES dim_state(state_code),  -- DENORMALISED (via location)
  zone_code             varchar(4)   NOT NULL REFERENCES dim_flood_zone(zone_code),
  occupancy_code        char(1)      NOT NULL REFERENCES dim_occupancy(occupancy_code),
  event_id              integer      REFERENCES dim_flood_event(event_id),
  cause_code            char(1)      NOT NULL REFERENCES dim_cause(cause_code),
  construction_year     smallint,
  building_coverage     numeric(14,2),
  contents_coverage     numeric(14,2),
  paid_building         numeric(14,2),
  paid_contents         numeric(14,2),
  paid_icc              numeric(14,2) NOT NULL DEFAULT 0,
  building_damage       numeric(14,2),
  contents_damage       numeric(14,2),
  water_depth_in        smallint,
  elevated_building     boolean,
  base_flood_elevation  numeric(7,2),
  latitude              numeric(8,5),
  longitude             numeric(8,5),
  dq_flags              text[]       NOT NULL DEFAULT '{}',
  CONSTRAINT ck_clm_cov   CHECK (building_coverage IS NULL OR building_coverage BETWEEN 0 AND 500000),
  CONSTRAINT ck_clm_paidb CHECK (paid_building IS NULL OR paid_building >= 0),
  CONSTRAINT ck_clm_paidc CHECK (paid_contents IS NULL OR paid_contents >= 0),
  CONSTRAINT ck_clm_depth CHECK (water_depth_in IS NULL OR water_depth_in BETWEEN 0 AND 600),
  CONSTRAINT ck_clm_lat   CHECK (latitude  IS NULL OR latitude  BETWEEN 17 AND 72),
  CONSTRAINT ck_clm_lon   CHECK (longitude IS NULL OR longitude BETWEEN -180 AND -60),
  CONSTRAINT ck_clm_date  CHECK (date_of_loss IS NULL OR date_of_loss BETWEEN DATE '1970-01-01' AND DATE '2026-12-31')
);

-- ETL bookkeeping
CREATE TABLE etl_log (
  log_id        serial PRIMARY KEY,
  step_no       integer NOT NULL,
  target_table  text    NOT NULL,
  problem       text    NOT NULL,
  rule_applied  text    NOT NULL,
  rows_affected bigint  NOT NULL,
  reason        text    NOT NULL,
  logged_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE etl_reconciliation (
  entity            text PRIMARY KEY,
  raw_rows          bigint NOT NULL,
  staging_rows      bigint NOT NULL,
  duplicates_removed bigint NOT NULL,
  final_rows        bigint NOT NULL,
  difference        bigint GENERATED ALWAYS AS (raw_rows - duplicates_removed - final_rows) STORED
);

-- ------------------------------------------------------------------
-- Initial indexing plan (extended and measured in 05_performance):
-- Foreign-key columns used in joins/filters. PostgreSQL does not index FKs automatically.
-- ------------------------------------------------------------------
CREATE INDEX ix_claim_location    ON claim (location_id);
CREATE INDEX ix_claim_event       ON claim (event_id) WHERE event_id IS NOT NULL;   -- partial: 45% of rows have no event
CREATE INDEX ix_policy_location   ON policy (location_id);
CREATE INDEX ix_location_state    ON dim_location (state_code);

-- Reference data (code meanings taken from the OpenFEMA data dictionary)
INSERT INTO dim_state VALUES
 ('TX','Texas'),('FL','Florida'),('LA','Louisiana'),('NC','North Carolina'),('CA','California'),
 ('NJ','New Jersey'),('NY','New York'),('SC','South Carolina'),('GA','Georgia'),('VA','Virginia'),
 ('MS','Mississippi'),('AL','Alabama'),('PR','Puerto Rico'),('UN','Unknown (state missing in source)');

INSERT INTO dim_flood_zone VALUES
 ('AE','Special flood hazard area, base flood elevation determined',true),
 ('A','Special flood hazard area, no BFE determined',true),
 ('AO','SFHA, shallow flooding (sheet flow)',true),
 ('AH','SFHA, shallow ponding',true),
 ('AR','SFHA, temporarily protected by flood-control restoration',true),
 ('A99','SFHA, protection system under construction',true),
 ('VE','Coastal high hazard area, wave action',true),
 ('X','Moderate/minimal hazard (outside SFHA)',false),
 ('B','Moderate hazard (legacy zone)',false),
 ('C','Minimal hazard (legacy zone)',false),
 ('D','Undetermined hazard',false);

INSERT INTO dim_occupancy VALUES
 ('1','Single-family residence'),('2','2-4 family residence'),('3','Other residential'),('4','Non-residential');

INSERT INTO dim_cause VALUES
 ('0','Other / not specified'),('1','Tidal water overflow'),('2','River or stream overflow'),
 ('3','Alluvial fan'),('4','Accumulation of rainfall or snowmelt'),('7','Erosion-caused mudflow'),('8','Other');
"""

SQL_ETL_CLEANING = r"""
-- 03_etl_cleaning.sql  (Task 3)  staging -> cleaned, normalised tables, with a transformation log and reconciliation.
-- Run after 01 and 02:  psql -v ON_ERROR_STOP=1 -f 03_etl_cleaning.sql
-- Design principle (Fidelity vs cleanliness): never drop a row for a bad VALUE. Bad values are set to NULL and the
-- problem is recorded in dq_flags; the raw value stays in stg.* for audit. Rows are dropped only when they are exact
-- duplicates of an already-kept row (same primary key).

SET search_path = nfip, stg, public;
SET jit = off;   -- JIT compiling the large inlined cleaning expressions can take minutes; the plain executor needs well under a second

-- ---------- helpers ----------
CREATE OR REPLACE FUNCTION stg.to_num(x text) RETURNS numeric LANGUAGE sql IMMUTABLE AS
$$ SELECT CASE WHEN btrim(x) ~ '^-?\d+(\.\d+)?$' THEN btrim(x)::numeric END $$;

CREATE OR REPLACE FUNCTION stg.to_date_safe(x text) RETURNS date LANGUAGE sql IMMUTABLE AS
$$ SELECT CASE
     WHEN btrim(x) ~ '^\d{4}-\d{2}-\d{2}'       THEN left(btrim(x),10)::date
     WHEN btrim(x) ~ '^\d{2}/\d{2}/\d{4}$'      THEN to_date(btrim(x),'MM/DD/YYYY')
   END $$;

CREATE OR REPLACE FUNCTION stg.clean_state(x text) RETURNS char(2) LANGUAGE sql IMMUTABLE AS
$$ SELECT CASE WHEN upper(btrim(x)) IN ('TX','FL','LA','NC','CA','NJ','NY','SC','GA','VA','MS','AL','PR')
               THEN upper(btrim(x)) ELSE 'UN' END $$;

-- ---------- cleaned views: ONE definition of every cleaning rule ----------
CREATE OR REPLACE VIEW stg.v_policies_dedup AS
SELECT DISTINCT ON (id) * FROM stg.policies ORDER BY id;

CREATE OR REPLACE VIEW stg.v_claims_clean AS
WITH base AS (
  SELECT c.id,
         stg.to_date_safe(c.dateOfLoss)                      AS dol_raw,
         stg.clean_state(c.state)                            AS state_code,
         lpad(btrim(c.countyCode),3,'0')                     AS county_code,
         lpad(coalesce(nullif(btrim(c.reportedZipCode),''),'00000'),5,'0') AS zip_code,
         upper(btrim(c.ratedFloodZone))                      AS zone_code,
         btrim(c.occupancyType)                              AS occupancy_code,
         nullif(btrim(c.floodEvent),'')                      AS event_name,
         btrim(c.causeOfDamage)                              AS cause_code,
         extract(year FROM stg.to_date_safe(c.originalConstructionDate))::int AS construction_year,
         stg.to_num(c.totalBuildingInsuranceCoverage)        AS bcov_raw,
         stg.to_num(c.totalContentsInsuranceCoverage)        AS ccov,
         stg.to_num(c.amountPaidOnBuildingClaim)             AS paid_b_raw,
         stg.to_num(c.amountPaidOnContentsClaim)             AS paid_c_raw,
         coalesce(stg.to_num(c.amountPaidOnIncreasedCostOfComplianceClaim),0) AS paid_icc,
         stg.to_num(c.buildingDamageAmount)                  AS bdmg,
         stg.to_num(c.contentsDamageAmount)                  AS cdmg,
         stg.to_num(c.waterDepth)                            AS depth_raw,
         CASE WHEN btrim(c.elevatedBuildingIndicator) IN ('Y','1') THEN true
              WHEN btrim(c.elevatedBuildingIndicator) IN ('N','0') THEN false END AS elevated,
         stg.to_num(c.baseFloodElevation)                    AS bfe_raw,
         stg.to_num(c.latitude)                              AS lat_raw,
         stg.to_num(c.longitude)                             AS lon_raw,
         stg.to_num(c.yearOfLoss)::int                       AS year_raw,
         c.state AS state_raw, c.ratedFloodZone AS zone_raw, c.dateOfLoss AS dol_text
  FROM stg.claims c
), step2 AS (
  SELECT b.*,
    CASE WHEN dol_raw BETWEEN DATE '1970-01-01' AND DATE '2026-12-31' THEN dol_raw END AS date_of_loss,
    CASE WHEN bcov_raw BETWEEN 0 AND 500000 THEN bcov_raw END AS building_coverage
  FROM base b
)
SELECT id AS claim_id, date_of_loss,
       coalesce(extract(year FROM date_of_loss)::int, year_raw)::smallint AS loss_year,
       state_code, county_code, zip_code, zone_code, occupancy_code, event_name, cause_code,
       construction_year::smallint, building_coverage, ccov AS contents_coverage,
       CASE WHEN paid_b_raw >= 0 AND paid_b_raw <= coalesce(building_coverage, 500000) THEN paid_b_raw END AS paid_building,
       CASE WHEN paid_c_raw >= 0 AND paid_c_raw <= 500000 THEN paid_c_raw END AS paid_contents,
       paid_icc, bdmg AS building_damage, cdmg AS contents_damage,
       CASE WHEN depth_raw BETWEEN 0 AND 600 THEN depth_raw::smallint END AS water_depth_in,
       elevated AS elevated_building,
       CASE WHEN bfe_raw > -999 THEN bfe_raw END AS base_flood_elevation,
       CASE WHEN lat_raw BETWEEN 17 AND 72 AND NOT (lat_raw=0 AND lon_raw=0) THEN lat_raw END AS latitude,
       CASE WHEN lon_raw BETWEEN -180 AND -60 THEN lon_raw
            WHEN lon_raw BETWEEN 60 AND 180 AND lat_raw BETWEEN 17 AND 72 THEN -lon_raw END AS longitude,
       array_remove(ARRAY[
         CASE WHEN btrim(coalesce(state_raw,'')) = '' THEN 'STATE_MISSING'
              WHEN state_raw <> btrim(state_raw) OR state_raw <> upper(state_raw) THEN 'STATE_FORMAT' END,
         CASE WHEN zone_raw <> upper(zone_raw) THEN 'ZONE_CASE' END,
         CASE WHEN dol_text ~ '^\d{2}/\d{2}/\d{4}$' THEN 'DATE_FORMAT_US' END,
         CASE WHEN btrim(coalesce(dol_text,''))='' THEN 'DATE_MISSING'
              WHEN dol_raw IS NOT NULL AND date_of_loss IS NULL THEN 'DATE_OUT_OF_RANGE' END,
         CASE WHEN bcov_raw IS NOT NULL AND building_coverage IS NULL THEN 'COVERAGE_INVALID' END,
         CASE WHEN paid_b_raw < 0 THEN 'PAID_NEGATIVE'
              WHEN paid_b_raw > coalesce(building_coverage, 500000) THEN 'PAID_EXCEEDS_COVERAGE' END,
         CASE WHEN depth_raw IS NOT NULL AND NOT (depth_raw BETWEEN 0 AND 600) THEN 'DEPTH_INVALID' END,
         CASE WHEN bfe_raw <= -999 THEN 'BFE_SENTINEL' END,
         CASE WHEN lat_raw = 0 AND lon_raw = 0 THEN 'COORD_ZERO'
              WHEN lat_raw IS NULL OR lon_raw IS NULL THEN 'COORD_MISSING' END,
         CASE WHEN lon_raw BETWEEN 60 AND 180 THEN 'LON_SIGN_FIXED' END
       ], NULL)::text[] AS dq_flags
FROM step2;

CREATE OR REPLACE VIEW stg.v_policies_clean AS
WITH b AS (
  SELECT p.id,
    stg.to_date_safe(p.policyEffectiveDate) AS eff_raw, stg.to_date_safe(p.policyTerminationDate) AS term_raw,
    stg.clean_state(p.propertyState) AS state_code, lpad(btrim(p.countyCode),3,'0') AS county_code,
    lpad(coalesce(nullif(btrim(p.reportedZipCode),''),'00000'),5,'0') AS zip_code,
    upper(btrim(p.ratedFloodZone)) AS zone_code, btrim(p.occupancyType) AS occupancy_code,
    extract(year FROM stg.to_date_safe(p.originalConstructionDate))::int AS construction_year,
    stg.to_num(p.numberOfFloorsInInsuredBuilding)::int AS floors,
    stg.to_num(p.buildingReplacementCost) AS repl, stg.to_num(p.totalBuildingInsuranceCoverage) AS bcov_raw,
    stg.to_num(p.totalContentsInsuranceCoverage) AS ccov, stg.to_num(p.totalInsurancePremiumOfThePolicy) AS premium,
    stg.to_num(p.latitude) AS lat_raw, stg.to_num(p.longitude) AS lon_raw,
    p.propertyState AS state_raw, p.ratedFloodZone AS zone_raw, p.policyEffectiveDate AS eff_text
  FROM stg.v_policies_dedup p
)
SELECT id AS policy_id,
       CASE WHEN eff_raw  BETWEEN DATE '1970-01-01' AND DATE '2026-12-31' THEN eff_raw END AS effective_date,
       CASE WHEN term_raw BETWEEN DATE '1970-01-01' AND DATE '2030-12-31' AND (eff_raw IS NULL OR term_raw >= eff_raw)
            THEN term_raw END AS termination_date,
       state_code, county_code, zip_code, zone_code, occupancy_code, construction_year::smallint,
       floors::smallint, repl AS building_replacement_cost,
       CASE WHEN bcov_raw BETWEEN 0 AND 500000 THEN bcov_raw END AS building_coverage,
       coalesce(ccov,0) AS contents_coverage, premium,
       CASE WHEN lat_raw BETWEEN 17 AND 72 AND NOT (lat_raw=0 AND lon_raw=0) THEN lat_raw END AS latitude,
       CASE WHEN lon_raw BETWEEN -180 AND -60 THEN lon_raw
            WHEN lon_raw BETWEEN 60 AND 180 AND lat_raw BETWEEN 17 AND 72 THEN -lon_raw END AS longitude,
       array_remove(ARRAY[
         CASE WHEN btrim(coalesce(state_raw,'')) = '' THEN 'STATE_MISSING'
              WHEN state_raw <> btrim(state_raw) OR state_raw <> upper(state_raw) THEN 'STATE_FORMAT' END,
         CASE WHEN zone_raw <> upper(zone_raw) THEN 'ZONE_CASE' END,
         CASE WHEN eff_text ~ '^\d{2}/\d{2}/\d{4}$' THEN 'DATE_FORMAT_US' END,
         CASE WHEN btrim(coalesce(eff_text,''))='' THEN 'DATE_MISSING' END,
         CASE WHEN bcov_raw < 0 THEN 'COVERAGE_NEGATIVE'
              WHEN bcov_raw > 500000 THEN 'COVERAGE_OUTLIER' END,
         CASE WHEN repl IS NULL THEN 'REPL_COST_MISSING' END,
         CASE WHEN lat_raw = 0 AND lon_raw = 0 THEN 'COORD_ZERO'
              WHEN lat_raw IS NULL OR lon_raw IS NULL THEN 'COORD_MISSING' END,
         CASE WHEN lon_raw BETWEEN 60 AND 180 THEN 'LON_SIGN_FIXED' END
       ], NULL)::text[] AS dq_flags
FROM b;

-- ---------- reset target tables so the script is re-runnable ----------
TRUNCATE claim, policy, dim_location, dim_flood_event, etl_log, etl_reconciliation RESTART IDENTITY CASCADE;

-- ---------- STEP 1: deduplicate policies ----------
INSERT INTO etl_log (step_no,target_table,problem,rule_applied,rows_affected,reason)
SELECT 1,'policy','Exact duplicate policy rows (same id)','Keep one row per id (DISTINCT ON id)',
       (SELECT count(*) FROM stg.policies) - (SELECT count(*) FROM stg.v_policies_dedup),
       'Duplicates are identical exports of one policy; keeping both would double-count premium and coverage.';

-- ---------- STEP 2: reference/dimension rows ----------
INSERT INTO dim_flood_event (event_name, event_start_date)
SELECT event_name, min(date_of_loss) FROM stg.v_claims_clean WHERE event_name IS NOT NULL GROUP BY event_name ORDER BY 2;

INSERT INTO dim_location (state_code, county_code, zip_code)
SELECT state_code, county_code, zip_code FROM stg.v_claims_clean
UNION
SELECT state_code, county_code, zip_code FROM stg.v_policies_clean;

-- Fresh statistics before the big joins. Without them a newly loaded server can choose a nested loop over
-- dim_location (351,000 rows) for each of 300,000 policies, which runs for hours instead of seconds.
ANALYZE dim_location;
ANALYZE stg.claims;
ANALYZE stg.policies;

-- ---------- STEP 3: load policies ----------
INSERT INTO policy (policy_id, effective_date, termination_date, location_id, zone_code, occupancy_code, construction_year,
                    floors, building_replacement_cost, building_coverage, contents_coverage, premium, latitude, longitude, dq_flags)
SELECT p.policy_id, p.effective_date, p.termination_date, l.location_id, p.zone_code, p.occupancy_code, p.construction_year,
       p.floors, p.building_replacement_cost, p.building_coverage, p.contents_coverage, p.premium, p.latitude, p.longitude, p.dq_flags
FROM stg.v_policies_clean p
JOIN dim_location l USING (state_code, county_code, zip_code);

-- ---------- STEP 4: load claims ----------
INSERT INTO claim (claim_id, date_of_loss, loss_year, location_id, state_code, zone_code, occupancy_code, event_id, cause_code,
                   construction_year, building_coverage, contents_coverage, paid_building, paid_contents, paid_icc,
                   building_damage, contents_damage, water_depth_in, elevated_building, base_flood_elevation,
                   latitude, longitude, dq_flags)
SELECT c.claim_id, c.date_of_loss, c.loss_year, l.location_id, c.state_code, c.zone_code, c.occupancy_code, e.event_id, c.cause_code,
       c.construction_year, c.building_coverage, c.contents_coverage, c.paid_building, c.paid_contents, c.paid_icc,
       c.building_damage, c.contents_damage, c.water_depth_in, c.elevated_building, c.base_flood_elevation,
       c.latitude, c.longitude, c.dq_flags
FROM stg.v_claims_clean c
JOIN dim_location l USING (state_code, county_code, zip_code)
LEFT JOIN dim_flood_event e ON e.event_name = c.event_name;

-- ---------- STEP 5: transformation log (one row per cleaning decision, counted from the final flags) ----------
INSERT INTO etl_log (step_no,target_table,problem,rule_applied,rows_affected,reason)
SELECT 5, 'claim', v.problem, v.rule, (SELECT count(*) FROM claim WHERE v.flag = ANY(dq_flags)), v.why
FROM (VALUES
 ('STATE_MISSING','Blank state','Set state to UN (Unknown) and keep the row','Row still has valid loss/payment data; dropping it would understate totals.'),
 ('STATE_FORMAT','State in lower case or with spaces','TRIM + UPPER','Same state spelled differently would split groups.'),
 ('ZONE_CASE','Flood zone in lower case','UPPER','Codes are case-insensitive; "ae" and "AE" are the same zone.'),
 ('DATE_FORMAT_US','Date as MM/DD/YYYY instead of ISO','Parse both formats','Two exports used different date formats.'),
 ('DATE_MISSING','Date of loss blank','Keep row, date_of_loss NULL','Row still counts in totals but is excluded from time series.'),
 ('DATE_OUT_OF_RANGE','Date of loss in the future (2030)','Set date NULL, keep year from yearOfLoss when present','A loss cannot occur in the future.'),
 ('COVERAGE_INVALID','Building coverage negative or above 500,000','Set NULL','Programme maximum for non-residential is 500,000; negative is impossible.'),
 ('PAID_NEGATIVE','Negative building payment','Set paid_building NULL (flagged)','Likely reversal/recovery record, not a payment; needs separate treatment.'),
 ('PAID_EXCEEDS_COVERAGE','Building payment greater than coverage (unit/keying error)','Set paid_building NULL (flagged)','NFIP cannot pay above coverage limit; values like 1000x are keying errors.'),
 ('DEPTH_INVALID','Water depth -1 or 999 (sentinels)','Set NULL','Sentinel codes would distort averages.'),
 ('BFE_SENTINEL','Base flood elevation -9999','Set NULL','Sentinel for unknown.'),
 ('COORD_ZERO','Coordinates (0,0)','Set lat/lon NULL','Point lies in the ocean off Africa, not a property location.'),
 ('COORD_MISSING','Coordinates missing','Leave NULL','No safe way to infer a point location.'),
 ('LON_SIGN_FIXED','Positive longitude for a US location','Multiply by -1','Sign error: all NFIP states lie in the western hemisphere.')
) AS v(flag, problem, rule, why);

INSERT INTO etl_log (step_no,target_table,problem,rule_applied,rows_affected,reason)
SELECT 6, 'policy', v.problem, v.rule, (SELECT count(*) FROM policy WHERE v.flag = ANY(dq_flags)), v.why
FROM (VALUES
 ('STATE_MISSING','Blank state','Set state to UN','Keep row; premium still valid.'),
 ('STATE_FORMAT','State in lower case or with spaces','TRIM + UPPER','Avoid split groups.'),
 ('ZONE_CASE','Flood zone lower case','UPPER','Same code.'),
 ('DATE_FORMAT_US','Effective date MM/DD/YYYY','Parse both formats','Mixed formats.'),
 ('DATE_MISSING','Effective date blank','Keep row, date NULL','Excluded from time series.'),
 ('COVERAGE_NEGATIVE','Negative building coverage','Set NULL','Impossible value.'),
 ('COVERAGE_OUTLIER','Coverage 99,999,999 (placeholder)','Set NULL','Exceeds programme maximum.'),
 ('REPL_COST_MISSING','Replacement cost blank','Leave NULL','Optional field.'),
 ('COORD_ZERO','Coordinates (0,0)','Set NULL','Not a property location.'),
 ('COORD_MISSING','Coordinates missing','Leave NULL','Cannot infer.'),
 ('LON_SIGN_FIXED','Positive longitude','Multiply by -1','Sign error.')
) AS v(flag, problem, rule, why);

-- ---------- STEP 6: reconciliation (nothing silently lost) ----------
INSERT INTO etl_reconciliation (entity, raw_rows, staging_rows, duplicates_removed, final_rows)
SELECT 'claims',   (SELECT count(*) FROM stg.claims),   (SELECT count(*) FROM stg.claims),
       0, (SELECT count(*) FROM claim);
INSERT INTO etl_reconciliation (entity, raw_rows, staging_rows, duplicates_removed, final_rows)
SELECT 'policies', (SELECT count(*) FROM stg.policies), (SELECT count(*) FROM stg.policies),
       (SELECT count(*) FROM stg.policies) - (SELECT count(*) FROM stg.v_policies_dedup), (SELECT count(*) FROM policy);

ANALYZE;

SELECT * FROM etl_reconciliation;
SELECT step_no, target_table, problem, rule_applied, rows_affected FROM etl_log ORDER BY log_id;
"""

SQL_ADVANCED_QUERIES = r"""
-- 04_advanced_sql.sql  (Task 4)  Views and 15 queries answering the three business questions.
-- Run: psql -f 04_advanced_sql.sql
--
-- BUSINESS QUESTIONS (Task 1)
--  BQ1  FEMA risk analyst:         Which states, counties and flood zones generate the largest paid losses?
--  BQ2  NFIP programme manager:    Do premiums cover losses (loss ratio) and is it getting better or worse over time?
--  BQ3  State emergency planner:   Which flood events hurt most, how fast do claims arrive after landfall,
--                                  and are insured buildings under-insured relative to damage?
SET search_path = nfip, public;
SET jit = off;   -- JIT compiling the large inlined cleaning expressions can take minutes; the plain executor needs well under a second

-- ===================== VIEWS =====================
CREATE OR REPLACE VIEW v_claim_enriched AS
SELECT c.claim_id, c.date_of_loss, c.loss_year, c.state_code, s.state_name, l.county_code, l.zip_code,
       c.zone_code, z.is_sfha, c.occupancy_code, o.occupancy_description,
       c.cause_code, ca.cause_description, e.event_name,
       c.building_coverage, c.paid_building, c.paid_contents, c.paid_icc,
       coalesce(c.paid_building,0) + coalesce(c.paid_contents,0) + c.paid_icc AS total_paid,
       c.building_damage, c.contents_damage, c.water_depth_in, c.elevated_building, c.latitude, c.longitude, c.dq_flags
FROM claim c
JOIN dim_location   l  ON l.location_id = c.location_id
JOIN dim_state      s  ON s.state_code  = c.state_code
JOIN dim_flood_zone z  ON z.zone_code   = c.zone_code
JOIN dim_occupancy  o  ON o.occupancy_code = c.occupancy_code
JOIN dim_cause      ca ON ca.cause_code = c.cause_code
LEFT JOIN dim_flood_event e ON e.event_id = c.event_id;

CREATE OR REPLACE VIEW v_policy_state_year AS
SELECT l.state_code, extract(year FROM p.effective_date)::int AS policy_year,
       count(*) AS policies, sum(p.premium) AS premium, sum(p.building_coverage) AS building_coverage
FROM policy p JOIN dim_location l USING (location_id)
WHERE p.effective_date IS NOT NULL
GROUP BY 1,2;

-- ===================== QUERIES =====================

-- Q1 (BQ1) Window RANK: top 3 counties by paid loss within each state.
SELECT * FROM (
  SELECT state_code, county_code, count(*) AS claims, round(sum(total_paid)) AS total_paid,
         rank() OVER (PARTITION BY state_code ORDER BY sum(total_paid) DESC) AS rnk
  FROM v_claim_enriched WHERE state_code <> 'UN' GROUP BY state_code, county_code
) t WHERE rnk <= 3 ORDER BY state_code, rnk;

-- Q2 (BQ1) Running total: cumulative paid losses by year (window SUM) and each year's share of the all-time total.
SELECT loss_year, round(sum(total_paid)) AS paid_in_year,
       round(sum(sum(total_paid)) OVER (ORDER BY loss_year)) AS cumulative_paid,
       round(100 * sum(total_paid) / sum(sum(total_paid)) OVER (), 2) AS pct_of_all_time
FROM v_claim_enriched WHERE loss_year IS NOT NULL GROUP BY loss_year ORDER BY loss_year;

-- Q3 (BQ2) LAG/LEAD: year-on-year change in claim count and paid amount.
SELECT loss_year, claims, round(paid) AS paid,
       round(100.0*(paid - lag(paid) OVER w) / nullif(lag(paid) OVER w,0), 1) AS paid_yoy_pct,
       lead(claims) OVER w AS next_year_claims
FROM (SELECT loss_year, count(*) AS claims, sum(total_paid) AS paid FROM v_claim_enriched
      WHERE loss_year BETWEEN 2005 AND 2024 GROUP BY loss_year) y
WINDOW w AS (ORDER BY loss_year) ORDER BY loss_year;

-- Q4 (BQ2) Moving average: 3-year centred moving average of paid losses.
SELECT loss_year, round(paid) AS paid,
       round(avg(paid) OVER (ORDER BY loss_year ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)) AS moving_avg_3y
FROM (SELECT loss_year, sum(total_paid) AS paid FROM v_claim_enriched WHERE loss_year BETWEEN 2005 AND 2024 GROUP BY 1) y
ORDER BY loss_year;

-- Q5 (BQ3) RECURSIVE CTE: gap-free monthly series for Florida 2017-2019 so that months with no claims show 0.
-- A recursive CTE is the right tool: the calendar does not exist in the data, and generate_series would hide the sequence logic.
WITH RECURSIVE months(m) AS (
  SELECT DATE '2017-01-01'
  UNION ALL
  SELECT (m + INTERVAL '1 month')::date FROM months WHERE m < DATE '2019-12-01'
), fl AS (
  SELECT date_trunc('month', date_of_loss)::date AS m, count(*) AS claims, sum(total_paid) AS paid
  FROM v_claim_enriched WHERE state_code='FL' AND date_of_loss >= '2017-01-01' AND date_of_loss < '2020-01-01' GROUP BY 1
)
SELECT months.m, coalesce(fl.claims,0) AS claims, round(coalesce(fl.paid,0)) AS paid,
       round(avg(coalesce(fl.claims,0)) OVER (ORDER BY months.m ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),1) AS claims_3m_avg
FROM months LEFT JOIN fl USING (m) ORDER BY months.m;

-- Q6 (BQ1) ROLLUP: paid losses by state, then flood zone, with subtotals and grand total.
SELECT coalesce(state_code,'ALL STATES') AS state, coalesce(zone_code,'all zones') AS zone,
       count(*) AS claims, round(sum(total_paid)) AS paid
FROM v_claim_enriched WHERE state_code IN ('FL','TX','LA') AND zone_code IN ('AE','VE','X')
GROUP BY ROLLUP (state_code, zone_code) ORDER BY state_code NULLS LAST, zone_code NULLS LAST;

-- Q7 (BQ1) CUBE: average paid claim for every combination of flood zone and occupancy type.
SELECT coalesce(zone_code,'ALL') AS zone, coalesce(occupancy_description,'ALL') AS occupancy,
       count(*) AS claims, round(avg(total_paid)) AS avg_paid
FROM v_claim_enriched WHERE zone_code IN ('AE','VE','X')
GROUP BY CUBE (zone_code, occupancy_description) ORDER BY 1, 2;

-- Q8 (BQ3) GROUPING SETS: three views of event losses in one pass (event, event+state, grand total).
SELECT coalesce(event_name,'ALL EVENTS') AS event, coalesce(state_code,'all states') AS state,
       count(*) AS claims, round(sum(total_paid)) AS paid, grouping(event_name, state_code) AS grouping_id
FROM v_claim_enriched WHERE event_name IS NOT NULL
GROUP BY GROUPING SETS ((event_name, state_code), (event_name), ()) ORDER BY event_name NULLS LAST, state_code NULLS FIRST;

-- Q9 (BQ1) Subquery: states whose average paid claim is above the national average, with how far above.
SELECT state_code, count(*) AS claims, round(avg(total_paid)) AS avg_paid,
       round(avg(total_paid) - (SELECT avg(total_paid) FROM v_claim_enriched)) AS above_national
FROM v_claim_enriched WHERE state_code <> 'UN' GROUP BY state_code
HAVING avg(total_paid) > (SELECT avg(total_paid) FROM v_claim_enriched) ORDER BY above_national DESC;

-- Q10 (BQ2) Set operations: ZIP codes that have policies but never had a claim (EXCEPT) vs both (INTERSECT).
SELECT 'policies only (never claimed)' AS segment, count(*) AS zip_codes FROM (
  SELECT l.state_code, l.zip_code FROM policy p JOIN dim_location l USING (location_id) WHERE l.zip_code <> '00000'
  EXCEPT
  SELECT l.state_code, l.zip_code FROM claim c JOIN dim_location l USING (location_id)) a
UNION ALL
SELECT 'policies and claims', count(*) FROM (
  SELECT l.state_code, l.zip_code FROM policy p JOIN dim_location l USING (location_id) WHERE l.zip_code <> '00000'
  INTERSECT
  SELECT l.state_code, l.zip_code FROM claim c JOIN dim_location l USING (location_id)) b;

-- Q11 (BQ2) Multi-table join + CTEs: loss ratio (paid / premium) by state, with premium per policy.
WITH prem AS (
  SELECT l.state_code, count(*) AS policies, sum(p.premium) AS premium
  FROM policy p JOIN dim_location l USING (location_id) GROUP BY 1
), loss AS (
  SELECT state_code, count(*) AS claims, sum(total_paid) AS paid FROM v_claim_enriched GROUP BY 1
)
SELECT s.state_name, prem.policies, loss.claims, round(prem.premium) AS premium, round(loss.paid) AS paid,
       round(loss.paid / prem.premium, 2) AS loss_ratio,
       rank() OVER (ORDER BY loss.paid / prem.premium DESC) AS risk_rank
FROM prem JOIN loss USING (state_code) JOIN dim_state s USING (state_code)
WHERE state_code <> 'UN' ORDER BY loss_ratio DESC;

-- Q12 (BQ3) SPATIAL: claims within 100 km of Austin, TX (30.27, -97.74), haversine distance computed in SQL.
SELECT event_name, count(*) AS claims, round(sum(total_paid)) AS paid, round(avg(dist_km)) AS avg_dist_km
FROM (
  SELECT e.event_name, e.total_paid,
         6371 * 2 * asin(sqrt(power(sin(radians(e.latitude - 30.27)/2),2) +
              cos(radians(30.27)) * cos(radians(e.latitude)) * power(sin(radians(e.longitude + 97.74)/2),2))) AS dist_km
  FROM v_claim_enriched e WHERE e.latitude IS NOT NULL AND e.longitude IS NOT NULL
    AND e.latitude BETWEEN 29 AND 31.6 AND e.longitude BETWEEN -99 AND -96.4) d
WHERE dist_km <= 100 GROUP BY event_name ORDER BY claims DESC;

-- Q13 (BQ1) NTILE: do the largest 10% of claims dominate total losses?
SELECT decile, count(*) AS claims, round(min(total_paid)) AS min_paid, round(max(total_paid)) AS max_paid,
       round(100 * sum(total_paid) / sum(sum(total_paid)) OVER (), 1) AS pct_of_total_paid
FROM (SELECT total_paid, ntile(10) OVER (ORDER BY total_paid) AS decile FROM v_claim_enriched WHERE total_paid > 0) t
GROUP BY decile ORDER BY decile;

-- Q14 (BQ3) Under-insurance: share of claims where building damage exceeded building coverage, by zone.
SELECT zone_code, count(*) AS claims_with_damage_and_coverage,
       count(*) FILTER (WHERE building_damage > building_coverage) AS underinsured,
       round(100.0 * count(*) FILTER (WHERE building_damage > building_coverage) / count(*), 2) AS pct_underinsured,
       round(avg(building_damage - building_coverage) FILTER (WHERE building_damage > building_coverage)) AS avg_shortfall
FROM v_claim_enriched WHERE building_coverage > 0 AND building_damage IS NOT NULL
GROUP BY zone_code ORDER BY pct_underinsured DESC;

-- Q15 (BQ3) TEMPORAL: how many claims arrive within the 7-day event window vs later, per named event.
SELECT e.event_name, e.event_start_date, count(*) AS claims,
       count(*) FILTER (WHERE c.date_of_loss <= e.event_start_date + 6) AS in_first_7_days,
       count(*) FILTER (WHERE c.date_of_loss  > e.event_start_date + 6) AS later,
       max(c.date_of_loss) - e.event_start_date AS days_to_last_claim
FROM claim c JOIN dim_flood_event e USING (event_id)
WHERE c.date_of_loss IS NOT NULL GROUP BY e.event_name, e.event_start_date ORDER BY e.event_start_date;
"""

SQL_TRIGGERS = r"""
-- 06_triggers.sql  (Task 6a)  Business-rule trigger + audit + live summary table.
-- Rule: an NFIP building payment can never exceed the building coverage limit on the claim.
-- Run: psql -v ON_ERROR_STOP=1 -f 06_triggers.sql
SET search_path = nfip, public;

DROP TABLE IF EXISTS claim_audit CASCADE;
DROP TABLE IF EXISTS claim_state_summary CASCADE;

CREATE TABLE claim_audit (
  audit_id          bigserial PRIMARY KEY,
  claim_id          char(16)    NOT NULL,
  action            text        NOT NULL CHECK (action IN ('INSERT','UPDATE','DELETE')),
  old_paid_building numeric(14,2),
  new_paid_building numeric(14,2),
  changed_by        text        NOT NULL DEFAULT current_user,
  changed_at        timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX ix_claim_audit_claim ON claim_audit (claim_id);

CREATE TABLE claim_state_summary (
  state_code  char(2) PRIMARY KEY REFERENCES dim_state(state_code),
  claim_count integer       NOT NULL,
  total_paid  numeric(18,2) NOT NULL,
  updated_at  timestamptz   NOT NULL DEFAULT now()
);
INSERT INTO claim_state_summary (state_code, claim_count, total_paid)
SELECT state_code, count(*), coalesce(sum(coalesce(paid_building,0)+coalesce(paid_contents,0)+paid_icc),0)
FROM claim GROUP BY state_code;

-- BEFORE trigger: validate the business rule
CREATE OR REPLACE FUNCTION fn_claim_validate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.paid_building IS NOT NULL AND NEW.building_coverage IS NOT NULL
     AND NEW.paid_building > NEW.building_coverage THEN
    RAISE EXCEPTION 'Claim % rejected: building payment % exceeds coverage limit %',
                    NEW.claim_id, NEW.paid_building, NEW.building_coverage
          USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER trg_claim_validate BEFORE INSERT OR UPDATE ON claim
FOR EACH ROW EXECUTE FUNCTION fn_claim_validate();

-- AFTER trigger: keep summary table current and write an audit trail
CREATE OR REPLACE FUNCTION fn_claim_maintain() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE old_paid numeric := 0; new_paid numeric := 0;
BEGIN
  IF TG_OP IN ('UPDATE','DELETE') THEN
    old_paid := coalesce(OLD.paid_building,0) + coalesce(OLD.paid_contents,0) + OLD.paid_icc;
    UPDATE claim_state_summary SET claim_count = claim_count - 1, total_paid = total_paid - old_paid, updated_at = now()
     WHERE state_code = OLD.state_code;
  END IF;
  IF TG_OP IN ('INSERT','UPDATE') THEN
    new_paid := coalesce(NEW.paid_building,0) + coalesce(NEW.paid_contents,0) + NEW.paid_icc;
    INSERT INTO claim_state_summary (state_code, claim_count, total_paid) VALUES (NEW.state_code, 1, new_paid)
    ON CONFLICT (state_code) DO UPDATE
      SET claim_count = claim_state_summary.claim_count + 1,
          total_paid  = claim_state_summary.total_paid + EXCLUDED.total_paid, updated_at = now();
  END IF;
  INSERT INTO claim_audit (claim_id, action, old_paid_building, new_paid_building)
  VALUES (coalesce(NEW.claim_id, OLD.claim_id), TG_OP,
          CASE WHEN TG_OP <> 'INSERT' THEN OLD.paid_building END,
          CASE WHEN TG_OP <> 'DELETE' THEN NEW.paid_building END);
  RETURN NULL;
END $$;

CREATE TRIGGER trg_claim_maintain AFTER INSERT OR UPDATE OR DELETE ON claim
FOR EACH ROW EXECUTE FUNCTION fn_claim_maintain();

-- ---------------- DEMONSTRATION (rolled back so data is unchanged) ----------------
\echo '--- 1. summary matches the claim table before the demo'
SELECT s.state_code, s.claim_count, c.cnt AS actual_count, round(s.total_paid) AS summary_paid, round(c.paid) AS actual_paid
FROM claim_state_summary s JOIN (SELECT state_code, count(*) cnt,
     sum(coalesce(paid_building,0)+coalesce(paid_contents,0)+paid_icc) paid FROM claim GROUP BY 1) c USING (state_code)
WHERE s.state_code IN ('FL','TX') ORDER BY 1;

BEGIN;
\echo '--- 2. valid update is accepted, summary moves by +500 and an audit row is written'
UPDATE claim SET paid_building = paid_building + 500
 WHERE claim_id = (SELECT claim_id FROM claim WHERE state_code='TX' AND paid_building IS NOT NULL
                   AND building_coverage - paid_building > 1000 ORDER BY claim_id LIMIT 1);
SELECT claim_id, action, old_paid_building, new_paid_building FROM claim_audit ORDER BY audit_id DESC LIMIT 1;
SELECT state_code, claim_count, total_paid FROM claim_state_summary WHERE state_code='TX';
ROLLBACK;

\echo '--- 3. invalid update (payment above coverage) is REJECTED by the trigger'
\set ON_ERROR_STOP off
UPDATE claim SET paid_building = building_coverage + 1
 WHERE claim_id = (SELECT claim_id FROM claim WHERE building_coverage > 0 AND paid_building IS NOT NULL ORDER BY claim_id LIMIT 1);
\set ON_ERROR_STOP on
SELECT count(*) AS audit_rows_after_rejection FROM claim_audit;
"""



# =====================================================================================================================
# SQL runner: a small replacement for psql (splits statements, prints result tables, handles \copy, \echo, \set)
# =====================================================================================================================
_TAG = re.compile(r"\$([A-Za-z_]\w*)?\$")


def split_statements(sql):
    """Split on ';' outside quotes, comments and dollar-quoted blocks ($$ ... $$)."""
    out, start, i, n = [], 0, 0, len(sql)
    while i < n:
        ch, two = sql[i], sql[i:i + 2]
        if two == "--":
            j = sql.find("\n", i); i = n if j == -1 else j; continue
        if two == "/*":
            j = sql.find("*/", i + 2); i = n if j == -1 else j + 2; continue
        if ch == "'":
            i += 1
            while i < n:
                if sql[i] == "'":
                    if sql[i + 1:i + 2] == "'":
                        i += 2; continue
                    break
                i += 1
            i += 1; continue
        if ch == '"':
            j = sql.find('"', i + 1); i = n if j == -1 else j + 1; continue
        if ch == "$":
            m = _TAG.match(sql, i)
            if m:
                j = sql.find(m.group(0), m.end()); i = n if j == -1 else j + len(m.group(0)); continue
        if ch == ";":
            out.append(sql[start:i].strip()); start = i + 1
        i += 1
    out.append(sql[start:].strip())
    return [s for s in out if re.sub(r"--[^\n]*", "", s).strip()]


def parse_script(sql):
    items, chunk = [], []
    for line in sql.splitlines():
        if line.startswith("\\"):                       # psql meta-command line
            items += [("sql", s) for s in split_statements("\n".join(chunk))]; chunk = []
            items.append(("meta", line.strip()))
        else:
            chunk.append(line)
    items += [("sql", s) for s in split_statements("\n".join(chunk))]
    return items


def format_table(cols, rows):
    cells = [["" if v is None else str(v) for v in r] for r in rows]
    width = [max([len(c)] + [len(r[i]) for r in cells]) for i, c in enumerate(cols)]
    numeric = [bool(rows) and all(isinstance(r[i], (int, float)) or hasattr(r[i], "as_tuple") or r[i] is None for r in rows)
               for i in range(len(cols))]
    fmt = lambda vals: " | ".join(v.rjust(w) if num else v.ljust(w) for v, w, num in zip(vals, width, numeric)).rstrip()
    lines = [fmt(cols), "-+-".join("-" * w for w in width)] + [fmt(r) for r in cells]
    lines.append(f"({len(rows)} row{'s' if len(rows) != 1 else ''})")
    return "\n".join(lines)


def run_script(sql, outfile, conn=None, echo=False):
    """Run a whole SQL script; write every result table to `outfile` (and to the screen if echo)."""
    conn = conn or connect()
    cur = conn.cursor()
    stop_on_error = True
    out = open(outfile, "w", encoding="utf-8") if outfile else None

    def emit(text):
        if out: out.write(text + "\n")
        if echo: print(text)

    try:
        for kind, item in parse_script(sql):
            if kind == "meta":
                m = re.match(r"\\copy\s+(\S+)\s+FROM\s+'([^']+)'\s+WITH\s+\((.*)\)\s*$", item, re.I)
                if m:                                                    # \copy table FROM 'file' WITH (...)
                    with open(m.group(2), encoding="utf-8", newline="") as f:
                        cur.copy_expert(f"COPY {m.group(1)} FROM STDIN WITH ({m.group(3)})", f)
                    emit(f"COPY {m.group(1)} <- {m.group(2)}")
                elif item.startswith("\\echo"):
                    emit(item[5:].strip().strip("'"))
                elif item.startswith("\\set ON_ERROR_STOP"):
                    stop_on_error = item.split()[-1].lower() != "off"
                else:
                    raise ValueError(f"unsupported psql command: {item}")
                continue
            try:
                cur.execute(item)
            except psycopg2.Error as e:
                if stop_on_error:
                    raise
                emit("ERROR:  " + str(e).strip().splitlines()[0])        # expected failures (trigger demo)
                continue
            if cur.description:
                emit(format_table([d[0] for d in cur.description], cur.fetchall()))
                emit("")
    finally:
        if out: out.close()


# =====================================================================================================================
# STEP 00: raw data generator (synthetic, NFIP-shaped, deterministic)
# =====================================================================================================================
def generate_raw_data():
    random.seed(42)
    os.makedirs("raw", exist_ok=True)

    N_POLICIES = 300_000
    N_CLAIMS = 120_000

    STATES = {  # state: (weight, lat, lon, county list)
        "TX": (14, 31.0, -99.0, ["HARRIS", "GALVESTON", "BRAZORIA", "DALLAS", "TRAVIS"]),
        "FL": (30, 27.8, -81.7, ["MIAMI-DADE", "BROWARD", "LEE", "COLLIER", "PINELLAS"]),
        "LA": (10, 31.0, -92.0, ["JEFFERSON", "ORLEANS", "ST TAMMANY", "LAFOURCHE"]),
        "NC": (4, 35.5, -79.8, ["DARE", "NEW HANOVER", "CARTERET", "WAKE"]),
        "CA": (4, 36.7, -119.7, ["LOS ANGELES", "SAN DIEGO", "ORANGE", "VENTURA"]),
        "NJ": (4, 40.1, -74.5, ["OCEAN", "MONMOUTH", "ATLANTIC", "BERGEN"]),
        "NY": (4, 42.9, -75.5, ["SUFFOLK", "NASSAU", "QUEENS", "KINGS"]),
        "SC": (3, 33.8, -80.9, ["CHARLESTON", "HORRY", "BEAUFORT"]),
        "GA": (2, 32.7, -83.4, ["CHATHAM", "FULTON", "GLYNN"]),
        "VA": (2, 37.5, -78.8, ["VIRGINIA BEACH", "NORFOLK", "FAIRFAX"]),
        "MS": (2, 32.7, -89.7, ["HARRISON", "HANCOCK", "HINDS"]),
        "AL": (2, 32.8, -86.8, ["MOBILE", "BALDWIN", "JEFFERSON"]),
        "PR": (1, 18.2, -66.5, ["SAN JUAN", "PONCE"]),
    }
    ZONES = ["AE", "X", "A", "VE", "AO", "AH", "B", "C", "D", "AR", "A99"]
    ZONE_W = [34, 30, 8, 6, 3, 4, 4, 4, 1, 1, 1]
    ZONE_RISK = {"VE": 3.0, "AE": 1.6, "A": 1.5, "AO": 1.3, "AH": 1.3, "AR": 1.2, "A99": 1.2,
                 "X": 0.5, "B": 0.5, "C": 0.4, "D": 0.8}
    OCC = {"1": "single family", "2": "2-4 family", "3": "other residential", "4": "non-residential"}
    OCC_W = [72, 6, 18, 4]
    EVENTS = {  # name: (date, states)
        "Hurricane Harvey": (dt.date(2017, 8, 25), ["TX", "LA"]),
        "Hurricane Irma": (dt.date(2017, 9, 10), ["FL", "GA", "SC"]),
        "Hurricane Florence": (dt.date(2018, 9, 14), ["NC", "SC", "VA"]),
        "Hurricane Michael": (dt.date(2018, 10, 10), ["FL", "GA"]),
        "Hurricane Ida": (dt.date(2021, 8, 29), ["LA", "NJ", "NY", "MS"]),
        "Hurricane Ian": (dt.date(2022, 9, 28), ["FL", "SC", "NC"]),
        "Hurricane Sandy": (dt.date(2012, 10, 29), ["NJ", "NY"]),
        "Hurricane Katrina": (dt.date(2005, 8, 29), ["LA", "MS", "AL"]),
        "Hurricane Maria": (dt.date(2017, 9, 20), ["PR"]),
    }

    state_list = list(STATES)
    state_w = [STATES[s][0] for s in state_list]


    def zip_for(st):
        base = {"TX": 77000, "FL": 33000, "LA": 70000, "NC": 27000, "CA": 90000, "NJ": 7000, "NY": 11000,
                "SC": 29000, "GA": 31000, "VA": 23000, "MS": 39000, "AL": 36000, "PR": 600}[st]
        return base + random.randint(0, 999)


    def messy_state(st):
        r = random.random()
        if r < 0.01: return st.lower()
        if r < 0.015: return " " + st
        if r < 0.02: return ""
        return st


    def messy_date(d):
        r = random.random()
        if r < 0.004: return ""
        if r < 0.01: return d.strftime("%m/%d/%Y")          # inconsistent format
        return d.isoformat() + "T00:00:00.000Z"


    # ---------------- POLICIES ----------------
    pol_cols = ["id", "policyEffectiveDate", "policyTerminationDate", "policyCount", "propertyState",
                "countyCode", "reportedZipCode", "ratedFloodZone", "occupancyType", "originalConstructionDate",
                "numberOfFloorsInInsuredBuilding", "buildingReplacementCost", "totalBuildingInsuranceCoverage",
                "totalContentsInsuranceCoverage", "totalInsurancePremiumOfThePolicy", "latitude", "longitude",
                "policyCost", "iccPremium", "policyType"]
    pol_rows = []
    with open("raw/FimaNfipPolicies.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(pol_cols)
        for i in range(N_POLICIES):
            st = random.choices(state_list, state_w)[0]
            z = random.choices(ZONES, ZONE_W)[0]
            occ = random.choices(list(OCC), OCC_W)[0]
            eff = dt.date(2009, 1, 1) + dt.timedelta(days=random.randint(0, 365 * 16))
            term = eff + dt.timedelta(days=365)
            built = random.randint(1940, min(2024, eff.year))
            repl = round(random.lognormvariate(12.2, 0.45), -3)
            bcov = min(250_000, round(repl * random.uniform(0.5, 1.0), -3))
            ccov = round(random.choice([0, 0, 25_000, 50_000, 100_000]), 0)
            prem = round((bcov + ccov) * 0.004 * ZONE_RISK[z] * random.uniform(0.6, 1.5), 0)
            lat = round(STATES[st][1] + random.gauss(0, 0.8), 5)
            lon = round(STATES[st][2] + random.gauss(0, 0.9), 5)
            r = random.random()
            if r < 0.01: lat, lon = 0, 0                       # invalid coordinates
            elif r < 0.015: lat, lon = lat, abs(lon)            # sign error
            elif r < 0.03: lat, lon = "", ""
            if random.random() < 0.006: bcov = -bcov            # negative coverage
            if random.random() < 0.004: bcov = 99999999         # absurd outlier
            if random.random() < 0.02: repl = ""
            flo = random.choice([1, 1, 1, 2, 2, 3, ""])
            pid = f"{random.getrandbits(64):016x}"
            row = [pid, messy_date(eff), messy_date(term), 1, messy_state(st),
                   f"{random.randint(1,199):03d}", zip_for(st) if random.random() > 0.03 else "",
                   z.lower() if random.random() < 0.01 else z, occ, messy_date(dt.date(built, 6, 1)),
                   flo, repl, bcov, ccov, prem, lat, lon, prem + random.choice([0, 25, 50, 250]),
                   random.choice([0, 0, 5, 12]), random.choice(["Regular", "Regular", "Preferred Risk"])]
            w.writerow(row)
            pol_rows.append(row)
            if random.random() < 0.003:  # exact duplicate rows
                w.writerow(row)

    # ---------------- CLAIMS ----------------
    claim_cols = ["id", "dateOfLoss", "yearOfLoss", "state", "countyCode", "reportedZipCode", "ratedFloodZone",
                  "occupancyType", "originalConstructionDate", "floodEvent", "causeOfDamage",
                  "totalBuildingInsuranceCoverage", "totalContentsInsuranceCoverage",
                  "amountPaidOnBuildingClaim", "amountPaidOnContentsClaim", "amountPaidOnIncreasedCostOfComplianceClaim",
                  "buildingDamageAmount", "contentsDamageAmount", "waterDepth", "elevatedBuildingIndicator",
                  "baseFloodElevation", "latitude", "longitude", "dateOfLossFlag", "policyCount"]
    CAUSES = ["1", "2", "3", "4", "0", "7", "8"]  # coded values need a dictionary
    CAUSE_W = [6, 50, 4, 10, 10, 10, 10]
    with open("raw/FimaNfipClaims.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(claim_cols)
        for i in range(N_CLAIMS):
            if random.random() < 0.55:  # event-driven claims
                ev, (d0, sts) = random.choice(list(EVENTS.items()))
                st = random.choice(sts)
                dol = d0 + dt.timedelta(days=random.randint(0, 6))
                event = ev
            else:
                st = random.choices(state_list, state_w)[0]
                dol = dt.date(1990, 1, 1) + dt.timedelta(days=random.randint(0, 365 * 36))
                event = ""
            z = random.choices(ZONES, ZONE_W)[0]
            occ = random.choices(list(OCC), OCC_W)[0]
            repl = random.lognormvariate(12.2, 0.45)
            bcov = min(250_000, round(repl * random.uniform(0.5, 1.0), -3))
            ccov = random.choice([0, 0, 25_000, 50_000, 100_000])
            sev = random.betavariate(1.1, 4.0) * ZONE_RISK[z] / 1.6
            bd = round(min(bcov * 1.3, bcov * sev * random.uniform(0.3, 1.4)), 2)
            cd = round(min(ccov * 1.2, ccov * sev * random.uniform(0.2, 1.2)), 2)
            paid_b = round(min(bcov, bd * random.uniform(0.7, 1.0)), 2)
            paid_c = round(min(ccov, cd * random.uniform(0.7, 1.0)), 2)
            if random.random() < 0.35: paid_b, paid_c = 0, 0     # closed without payment
            icc = random.choice([0] * 20 + [5000, 30000])
            lat = round(STATES[st][1] + random.gauss(0, 0.8), 5)
            lon = round(STATES[st][2] + random.gauss(0, 0.9), 5)
            built = random.randint(1930, min(2022, dol.year))
            r = random.random()
            if r < 0.01: lat, lon = 0, 0
            elif r < 0.04: lat, lon = "", ""
            if random.random() < 0.005: paid_b = -paid_b          # negative payment (reversal)
            if random.random() < 0.003: paid_b = paid_b * 1000    # unit error outlier
            if random.random() < 0.003: dol_s = (dt.date(2030, 1, 1)).isoformat() + "T00:00:00.000Z"  # future date
            else: dol_s = messy_date(dol)
            depth = random.choice(["", "", 0, 1, 2, 3, 6, 12, 24, 48, -1, 999])
            yr = dol.year if random.random() > 0.02 else ""
            w.writerow([f"{random.getrandbits(64):016x}", dol_s, yr, messy_state(st),
                        f"{random.randint(1,199):03d}", zip_for(st) if random.random() > 0.04 else "",
                        z.lower() if random.random() < 0.01 else z, occ, messy_date(dt.date(built, 6, 1)),
                        event, random.choices(CAUSES, CAUSE_W)[0], bcov, ccov, paid_b, paid_c, icc, bd, cd,
                        depth, random.choice(["Y", "N", "N", "N", "", "1", "0"]),
                        random.choice(["", "", 8.0, 9.5, 12.0, 15.0, -9999]), lat, lon,
                        random.choice(["", "", "A"]), 1])

    print("written:", os.listdir("raw"))


# =====================================================================================================================
# STEP 05: performance experiments (EXPLAIN ANALYZE before/after)
# Timing = median of 5 runs after one warm-up, so the cache is warm in both cases and the comparison is fair.
# =====================================================================================================================
def performance_experiments():
    conn = connect(); cur = conn.cursor()
    def run(sql, label, runs=6):
        """Return (median exec ms, planning ms, top-node cost, rows scanned estimate text, plan text)."""
        plan = None
        times = []
        for i in range(runs):
            cur.execute("EXPLAIN (ANALYZE, BUFFERS) " + sql)
            plan = "\n".join(r[0] for r in cur.fetchall())
            if i > 0:
                times.append(float(re.search(r"Execution Time: ([\d.]+) ms", plan).group(1)))
        plan_ms = float(re.search(r"Planning Time: ([\d.]+) ms", plan).group(1))
        cost = float(re.search(r"cost=[\d.]+\.\.([\d.]+)", plan).group(1))
        buffers = re.search(r"Buffers: shared hit=(\d+)(?: read=(\d+))?", plan)
        bufs = int(buffers.group(1)) + (int(buffers.group(2)) if buffers and buffers.group(2) else 0) if buffers else 0
        return statistics.median(times), plan_ms, cost, bufs, plan

    results = []
    def record(query, technique, phase, sql, runs=6):
        ms, pms, cost, bufs, plan = run(sql, f"{query}-{phase}", runs)
        name = re.sub(r"\W+", "_", query.lower())
        with open(f"output/05_explain_{name}_{phase}.txt", "w") as f:
            f.write(f"-- {query} | {technique} | {phase}\n-- {sql.strip()}\n\n{plan}\n")
        results.append([query, technique, phase, round(ms, 2), round(pms, 2), round(cost, 1), bufs])
        print(f"{query:28s} {phase:7s} {ms:9.2f} ms  cost={cost:11.1f}  buffers={bufs}  [{technique}]")

    # reset to a known baseline: only the initial FK indexes from 02_schema.sql exist
    cur.execute("DROP INDEX IF EXISTS ix_claim_date_state, ix_claim_state_paid, ix_claim_cause; "
                "DROP MATERIALIZED VIEW IF EXISTS mv_state_year_summary; DROP VIEW IF EXISTS v_tmp")
    cur.execute("ANALYZE")

    # ------------------------------------------------------------------
    # P1: claims paid above their state average  (correlated subquery -> window function rewrite)
    # ------------------------------------------------------------------
    P1_BEFORE = """
    SELECT c.claim_id, c.state_code, c.paid_building
    FROM claim c
    WHERE c.state_code = 'TX' AND c.loss_year = 2017
      AND c.paid_building > (SELECT avg(c2.paid_building) FROM claim c2 WHERE c2.state_code = c.state_code)
    """
    P1_REWRITE = """
    SELECT c.claim_id, c.state_code, c.paid_building
    FROM claim c
    JOIN (SELECT state_code, avg(paid_building) AS state_avg FROM claim GROUP BY state_code) s USING (state_code)
    WHERE c.state_code = 'TX' AND c.loss_year = 2017 AND c.paid_building > s.state_avg
    """
    record("P1 above-state-average", "baseline (correlated subquery)", "before", P1_BEFORE, runs=3)
    record("P1 above-state-average", "query rewrite: pre-aggregated join (average computed once)", "rewrite", P1_REWRITE)
    # Technique 2: composite index to let the correlated subquery use an index-only access path
    cur.execute("CREATE INDEX ix_claim_state_paid ON claim (state_code) INCLUDE (paid_building)")
    cur.execute("ANALYZE claim")
    record("P1 above-state-average", "covering index on (state_code) INCLUDE (paid_building) + original SQL", "index", P1_BEFORE)

    # ------------------------------------------------------------------
    # P2: Florida claims in one year using a function on the date column (non-sargable) -> range predicate + composite index
    # ------------------------------------------------------------------
    P2_BEFORE = """
    SELECT count(*), sum(coalesce(paid_building,0)+coalesce(paid_contents,0)) FROM claim
    WHERE state_code='FL' AND extract(year FROM date_of_loss) = 2017
    """
    P2_REWRITE = """
    SELECT count(*), sum(coalesce(paid_building,0)+coalesce(paid_contents,0)) FROM claim
    WHERE state_code='FL' AND date_of_loss >= DATE '2017-01-01' AND date_of_loss < DATE '2018-01-01'
    """
    record("P2 state-year filter", "baseline (extract() on column, seq scan)", "before", P2_BEFORE)
    cur.execute("CREATE INDEX ix_claim_date_state ON claim (state_code, date_of_loss) INCLUDE (paid_building, paid_contents)")
    cur.execute("ANALYZE claim")
    record("P2 state-year filter", "composite index only (query still non-sargable)", "index_only", P2_BEFORE)
    record("P2 state-year filter", "range predicate + composite covering index", "after", P2_REWRITE)

    # ------------------------------------------------------------------
    # P3: yearly premium and policy count by state over the large policy table -> materialised view
    # ------------------------------------------------------------------
    P3_BEFORE = """
    SELECT l.state_code, extract(year FROM p.effective_date)::int AS yr, count(*) AS policies, sum(p.premium) AS premium
    FROM policy p JOIN dim_location l USING (location_id)
    WHERE p.effective_date IS NOT NULL GROUP BY 1,2 ORDER BY 1,2
    """
    record("P3 premium by state-year", "baseline (join + aggregate on 300k rows)", "before", P3_BEFORE)
    cur.execute("""CREATE MATERIALIZED VIEW mv_state_year_summary AS
      SELECT l.state_code, extract(year FROM p.effective_date)::int AS yr, count(*) AS policies, sum(p.premium) AS premium
      FROM policy p JOIN dim_location l USING (location_id) WHERE p.effective_date IS NOT NULL GROUP BY 1,2""")
    cur.execute("CREATE INDEX ix_mv_state_year ON mv_state_year_summary (state_code, yr)")
    cur.execute("ANALYZE mv_state_year_summary")
    record("P3 premium by state-year", "materialised view (denormalised summary)", "after",
           "SELECT state_code, yr, policies, premium FROM mv_state_year_summary ORDER BY 1,2")

    # ------------------------------------------------------------------
    # P4: low-cardinality column. ~50% of rows have cause_code = '2', so an index cannot skip much of the table.
    #   P4a count(*) can use an index-ONLY scan (no table access); P4b must still visit the table for non-indexed columns.
    # ------------------------------------------------------------------
    cur.execute("DROP INDEX IF EXISTS ix_claim_cause"); cur.execute("ANALYZE claim")
    P4A = "SELECT count(*) FROM claim WHERE cause_code = '2'"
    P4B = "SELECT claim_id, paid_building FROM claim WHERE cause_code = '2'"
    record("P4a cause count", "baseline", "before", P4A)
    record("P4b cause rows", "baseline", "before", P4B)
    cur.execute("CREATE INDEX ix_claim_cause ON claim (cause_code)")
    cur.execute("ANALYZE claim")
    record("P4a cause count", "B-tree on cause_code (index-only scan possible)", "after", P4A)
    record("P4b cause rows", "B-tree on cause_code (heap access still needed, ~50% of rows)", "after", P4B)

    with open("output/05_performance_summary.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["query", "technique", "phase", "median_exec_ms", "planning_ms", "top_node_cost", "buffers"])
        w.writerows(results)
    print("done")


# =====================================================================================================================
# STEP 06b: concurrency demonstration (two sessions, same row, two isolation levels)
# =====================================================================================================================
def concurrency_demo():
    t0 = time.time()
    def log(msg): print(f"[{time.time()-t0:5.2f}s] {msg}", flush=True)

    admin = connect(); a = admin.cursor()
    a.execute("""SELECT claim_id, paid_building FROM claim
                 WHERE paid_building IS NOT NULL AND building_coverage - paid_building > 20000 ORDER BY claim_id LIMIT 1""")
    claim_id, base = a.fetchone()
    log(f"Test claim {claim_id}, paid_building = {base}")

    def paid():
        a.execute("SELECT paid_building FROM claim WHERE claim_id=%s", (claim_id,)); return a.fetchone()[0]

    def reset():
        a.execute("ALTER TABLE claim DISABLE TRIGGER USER")           # restore without touching audit/summary
        a.execute("UPDATE claim SET paid_building=%s WHERE claim_id=%s", (base, claim_id))
        a.execute("ALTER TABLE claim ENABLE TRIGGER USER")

    def waiting_wait_event():
        a.execute("""SELECT wait_event_type, wait_event FROM pg_stat_activity
                     WHERE datname=current_database() AND wait_event_type='Lock' LIMIT 1""")
        return a.fetchone()

    # ---------------- Scenario A ----------------
    print("\n=== Scenario A: READ COMMITTED (PostgreSQL default) ===")
    s1, s2 = connect(), connect()
    c1, c2 = s1.cursor(), s2.cursor()
    c1.execute("BEGIN"); c1.execute("UPDATE claim SET paid_building = paid_building + 1000 WHERE claim_id=%s", (claim_id,))
    log("S1: UPDATE +1000 (row now locked, not committed)")
    done = {}
    def session2():
        c2.execute("BEGIN")
        log("S2: UPDATE +2000 ... (will block)")
        c2.execute("UPDATE claim SET paid_building = paid_building + 2000 WHERE claim_id=%s", (claim_id,))
        done["t"] = time.time() - t0
        log("S2: UPDATE finished after S1 released the lock"); c2.execute("COMMIT"); log("S2: COMMIT")
    th = threading.Thread(target=session2); th.start()
    time.sleep(1.5)
    log(f"Observer: S2 is waiting, wait_event = {waiting_wait_event()}  (lock wait on the row / transaction id)")
    log(f"Observer: committed value still {paid()} (S1 uncommitted)")
    time.sleep(1.0)
    c1.execute("COMMIT"); log("S1: COMMIT  -> lock released")
    th.join()
    log(f"Final paid_building = {paid()}  (expected {base} + 1000 + 2000 = {base + 3000}): no lost update")
    s1.close(); s2.close(); reset()

    # ---------------- Scenario B ----------------
    print("\n=== Scenario B: REPEATABLE READ (snapshot isolation) ===")
    s1, s2 = connect(), connect()
    c1, c2 = s1.cursor(), s2.cursor()
    c2.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    c2.execute("SELECT paid_building FROM claim WHERE claim_id=%s", (claim_id,)); v = c2.fetchone()[0]
    log(f"S2: BEGIN REPEATABLE READ, snapshot sees paid_building = {v}")
    c1.execute("BEGIN"); c1.execute("UPDATE claim SET paid_building = paid_building + 1000 WHERE claim_id=%s", (claim_id,)); c1.execute("COMMIT")
    log("S1: UPDATE +1000 and COMMIT (after S2 took its snapshot)")
    try:
        c2.execute("UPDATE claim SET paid_building = paid_building + 2000 WHERE claim_id=%s", (claim_id,))
        log("S2: UPDATE succeeded (unexpected)")
    except errors.SerializationFailure as e:
        log(f"S2: FAILED -> {e.pgerror.strip()}")
        c2.execute("ROLLBACK"); log("S2: ROLLBACK, application retries in a NEW transaction")
        c2.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        c2.execute("UPDATE claim SET paid_building = paid_building + 2000 WHERE claim_id=%s", (claim_id,)); c2.execute("COMMIT")
        log("S2: retry UPDATE +2000 and COMMIT")
    log(f"Final paid_building = {paid()}  (expected {base + 3000})")
    s1.close(); s2.close(); reset()
    # the demo's trigger activity changed the audit trail and summary: undo it so the database matches the claim table again
    a.execute("DELETE FROM claim_audit WHERE claim_id=%s", (claim_id,))
    a.execute("""UPDATE claim_state_summary s SET claim_count=c.cnt, total_paid=c.paid, updated_at=now()
                 FROM (SELECT state_code, count(*) cnt, sum(coalesce(paid_building,0)+coalesce(paid_contents,0)+paid_icc) paid
                       FROM claim GROUP BY 1) c WHERE c.state_code=s.state_code""")
    log(f"Cleanup: paid_building restored to {paid()}; audit rows for the test claim removed; summary re-synchronised")
    print("\nResolution: READ COMMITTED serialises writers with row locks; REPEATABLE READ aborts the later writer, which must retry.")


# =====================================================================================================================
# STEP 07: charts (all numbers come from SQL; Python only draws)
# =====================================================================================================================
def make_charts():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.ticker as mt
    from matplotlib.colors import LinearSegmentedColormap
    BLUE, ORANGE, GREY, INK, SUB, GRID = "#257de0", "#f47230", "#b8bcc4", "#191919", "#666666", "#e4e6ea"
    SEQ = LinearSegmentedColormap.from_list("seq_blue", ["#e8f1fc", "#9cc4f0", "#257de0", "#0b3d78"])
    plt.rcParams.update({"font.size": 10, "axes.edgecolor": GRID, "axes.labelcolor": SUB, "xtick.color": SUB, "ytick.color": SUB,
                         "axes.spines.top": False, "axes.spines.right": False, "axes.titleweight": "bold",
                         "axes.titlecolor": INK, "axes.titlesize": 11.5, "axes.titlelocation": "left",
                         "figure.dpi": 150, "savefig.bbox": "tight", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.7})
    os.makedirs("charts", exist_ok=True)
    conn = connect(); cur = conn.cursor()
    def q(sql):
        cur.execute(sql); return cur.fetchall()
    M = lambda v, pos=None: f"${v/1e6:,.0f}M"
    data = {}

    # 1 ---- time pattern: claims per year (event spikes)
    rows = q("SELECT loss_year, count(*), sum(total_paid) FROM v_claim_enriched WHERE loss_year BETWEEN 1990 AND 2024 GROUP BY 1 ORDER BY 1")
    yrs = [r[0] for r in rows]; cnt = [r[1] for r in rows]
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.plot(yrs, cnt, color=BLUE, lw=2, marker="o", ms=4)
    top = sorted(rows, key=lambda r: -r[1])[:4]
    for r in top: ax.annotate(str(r[0]), (r[0], r[1]), textcoords="offset points", xytext=(0, 7), ha="center", color=INK, fontsize=9)
    ax.set_xlabel("Year of loss"); ax.set_ylabel("Claims"); ax.set_title("Claims per year, 1990-2024: hurricane years stand out")
    ax.set_ylim(0, max(cnt) * 1.15); fig.savefig("charts/chart_01_claims_per_year.png"); plt.close(fig)
    data["c1_top_years"] = [(r[0], r[1]) for r in top]; data["c1_baseline_median"] = sorted(cnt)[len(cnt)//2]

    # 2 ---- paid by state
    rows = q("SELECT state_name, sum(total_paid) FROM v_claim_enriched WHERE state_code<>'UN' GROUP BY 1 ORDER BY 2")
    fig, ax = plt.subplots(figsize=(8, 4.4))
    ax.barh([r[0] for r in rows], [float(r[1]) for r in rows], color=BLUE, height=0.65)
    ax.xaxis.set_major_formatter(mt.FuncFormatter(M)); ax.grid(axis="y", visible=False)
    for i, r in enumerate(rows): ax.text(float(r[1]) + 4e6, i, M(float(r[1])), va="center", fontsize=8.5, color=INK)
    ax.set_xlabel("Total paid (USD millions)"); ax.set_title("Total paid losses by state"); ax.set_xlim(0, float(rows[-1][1]) * 1.15)
    fig.savefig("charts/chart_02_paid_by_state.png"); plt.close(fig)
    data["c2_top3_states"] = [(r[0], float(r[1])) for r in rows[::-1][:3]]; data["c2_total"] = float(sum(r[1] for r in rows))

    # 3 ---- avg paid by flood zone (SFHA vs not)
    rows = q("SELECT zone_code, is_sfha, round(avg(total_paid)), count(*) FROM v_claim_enriched GROUP BY 1,2 ORDER BY 3 DESC")
    fig, ax = plt.subplots(figsize=(8, 3.8))
    cols = [BLUE if r[1] else GREY for r in rows]
    ax.bar([r[0] for r in rows], [float(r[2]) for r in rows], color=cols, width=0.65); ax.grid(axis="x", visible=False)
    ax.yaxis.set_major_formatter(mt.FuncFormatter(lambda v, p: f"${v/1e3:,.0f}k"))
    ax.set_ylabel("Average paid per claim (USD)"); ax.set_xlabel("Rated flood zone")
    ax.set_title("Average paid claim by flood zone")
    from matplotlib.patches import Patch
    ax.legend(handles=[Patch(color=BLUE, label="Special Flood Hazard Area (A*, V*)"), Patch(color=GREY, label="Outside SFHA (X, B, C, D)")], frameon=False, fontsize=8.5)
    fig.savefig("charts/chart_03_avg_paid_by_zone.png"); plt.close(fig)
    data["c3"] = [(r[0], float(r[2])) for r in rows]

    # 4 ---- event losses
    rows = q("SELECT event_name, sum(total_paid), count(*) FROM v_claim_enriched WHERE event_name IS NOT NULL GROUP BY 1 ORDER BY 2")
    fig, ax = plt.subplots(figsize=(8, 3.9))
    ax.barh([r[0] for r in rows], [float(r[1]) for r in rows], color=BLUE, height=0.62); ax.grid(axis="y", visible=False)
    ax.xaxis.set_major_formatter(mt.FuncFormatter(M))
    for i, r in enumerate(rows): ax.text(float(r[1]) + 2e6, i, M(float(r[1])), va="center", fontsize=8.5, color=INK)
    ax.set_xlim(0, float(rows[-1][1]) * 1.15); ax.set_xlabel("Total paid (USD millions)"); ax.set_title("Paid losses by named flood event")
    fig.savefig("charts/chart_04_paid_by_event.png"); plt.close(fig)
    data["c4"] = [(r[0], float(r[1]), r[2]) for r in rows[::-1]]

    # 5 ---- DATA QUALITY: share of claim rows touched by each cleaning rule
    rows = q("""SELECT problem, rows_affected, round(100.0*rows_affected/(SELECT count(*) FROM claim),2) FROM etl_log
                WHERE target_table='claim' AND rows_affected>0 ORDER BY 2""")
    fig, ax = plt.subplots(figsize=(8, 4.6))
    ax.barh([r[0].replace(" (unit/keying error)", "") for r in rows], [float(r[2]) for r in rows], color=ORANGE, height=0.62); ax.grid(axis="y", visible=False)
    for i, r in enumerate(rows): ax.text(float(r[2]) + 0.3, i, f"{float(r[2]):.1f}%", va="center", fontsize=8.5, color=INK)
    ax.set_xlabel("% of 120,000 claim rows affected"); ax.set_title("Data-quality problems found in the raw claims file")
    ax.set_xlim(0, max(float(r[2]) for r in rows) * 1.15); fig.savefig("charts/chart_05_data_quality.png"); plt.close(fig)
    data["c5"] = [(r[0], r[1], float(r[2])) for r in rows[::-1]]

    # 6 ---- geographic pattern
    rows = q("""SELECT longitude, latitude, total_paid FROM v_claim_enriched WHERE latitude IS NOT NULL AND longitude IS NOT NULL
                ORDER BY claim_id LIMIT 20000""")
    fig, ax = plt.subplots(figsize=(7.4, 4.8))
    sc = ax.scatter([float(r[0]) for r in rows], [float(r[1]) for r in rows], c=[float(r[2]) for r in rows], s=4, cmap=SEQ, alpha=0.75,
                    vmin=0, vmax=80000, linewidths=0)
    ax.set_xlabel("Longitude"); ax.set_ylabel("Latitude"); ax.set_title("Where claims occur (sample of 20,000, shaded by amount paid)")
    cb = fig.colorbar(sc, ax=ax, pad=0.01); cb.set_label("Paid per claim (USD, capped at $80k)", color=SUB)
    fig.savefig("charts/chart_06_geographic_scatter.png"); plt.close(fig)

    # 7 ---- severity distribution (log scale, stated)
    rows = q("SELECT total_paid FROM v_claim_enriched WHERE total_paid > 0")
    import numpy as np
    vals = np.array([float(r[0]) for r in rows])
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.hist(vals, bins=np.logspace(2, np.log10(vals.max()), 45), color=BLUE, edgecolor="white", linewidth=0.4)
    ax.set_xscale("log"); ax.set_xlabel("Total paid per claim (USD, logarithmic axis)"); ax.set_ylabel("Number of claims")
    med = float(np.median(vals)); ax.axvline(med, color=ORANGE, lw=1.8); ax.text(med * 1.08, ax.get_ylim()[1] * 0.92, f"median ${med:,.0f}", color=INK, fontsize=9)
    ax.set_title("Most claims are modest; a long tail is very large"); fig.savefig("charts/chart_07_severity_distribution.png"); plt.close(fig)
    data["c7"] = {"median": med, "mean": float(vals.mean()), "p99": float(np.percentile(vals, 99)), "n": int(len(vals))}

    # 8 ---- heatmap zone x occupancy
    rows = q("""SELECT zone_code, occupancy_description, round(avg(total_paid)) FROM v_claim_enriched
                WHERE zone_code IN ('VE','AE','A','AO','AH','X','B','C') GROUP BY 1,2""")
    zones = ["VE", "AE", "A", "AO", "AH", "X", "B", "C"]; occs = sorted({r[1] for r in rows})
    grid = np.array([[next((float(r[2]) for r in rows if r[0] == z and r[1] == o), np.nan) for o in occs] for z in zones])
    fig, ax = plt.subplots(figsize=(7.6, 4.2)); ax.grid(False)
    im = ax.imshow(grid, cmap=SEQ, aspect="auto")
    ax.set_xticks(range(len(occs))); ax.set_xticklabels([o.replace(" residence", "").replace("Other residential", "Other resid.") for o in occs], fontsize=8.5)
    ax.set_yticks(range(len(zones))); ax.set_yticklabels(zones)
    for i in range(len(zones)):
        for j in range(len(occs)):
            ax.text(j, i, f"${grid[i, j]/1e3:,.1f}k", ha="center", va="center", fontsize=8.5,
                    color="white" if grid[i, j] > np.nanmean(grid) else INK)
    ax.set_title("Average paid claim: flood zone by occupancy type"); fig.colorbar(im, ax=ax, label="USD", pad=0.01)
    fig.savefig("charts/chart_08_zone_occupancy_heatmap.png"); plt.close(fig)

    # 9 ---- monthly FL series (Q5)
    rows = q("""WITH RECURSIVE m(d) AS (SELECT DATE '2017-01-01' UNION ALL SELECT (d + INTERVAL '1 month')::date FROM m WHERE d < DATE '2019-12-01')
                SELECT m.d, count(c.claim_id) FROM m LEFT JOIN v_claim_enriched c ON c.state_code='FL' AND date_trunc('month', c.date_of_loss)::date = m.d
                GROUP BY m.d ORDER BY m.d""")
    fig, ax = plt.subplots(figsize=(8, 3.6))
    ax.plot([r[0] for r in rows], [r[1] for r in rows], color=BLUE, lw=2, marker="o", ms=3.5)
    ax.set_ylim(0, 4400)
    ax.annotate("Hurricane Irma\n(Sep 2017)", (rows[8][0], rows[8][1]), xytext=(-85, -5), textcoords="offset points", fontsize=9, color=INK,
                arrowprops=dict(arrowstyle="-", color=SUB))
    ax.annotate("Hurricane Michael\n(Oct 2018)", (rows[21][0], rows[21][1]), xytext=(25, -5), textcoords="offset points", fontsize=9, color=INK,
                arrowprops=dict(arrowstyle="-", color=SUB))
    ax.set_ylabel("Florida claims per month"); ax.set_title("Florida monthly claims 2017-2019: two spikes, flat otherwise")
    fig.autofmt_xdate(); fig.savefig("charts/chart_09_florida_monthly.png"); plt.close(fig)
    data["c9"] = [(str(r[0]), r[1]) for r in rows if r[1] > 200]

    # 10 ---- concentration of losses by claim-size decile
    rows = q("""SELECT decile, round(100*sum(total_paid)/sum(sum(total_paid)) OVER (),1) FROM
                (SELECT total_paid, ntile(10) OVER (ORDER BY total_paid) decile FROM v_claim_enriched WHERE total_paid>0) t GROUP BY decile ORDER BY 1""")
    fig, ax = plt.subplots(figsize=(8, 3.6))
    cols = [GREY] * 9 + [BLUE]
    ax.bar([f"D{r[0]}" for r in rows], [float(r[1]) for r in rows], color=cols, width=0.65); ax.grid(axis="x", visible=False)
    for i, r in enumerate(rows): ax.text(i, float(r[1]) + 0.8, f"{float(r[1]):.0f}%", ha="center", fontsize=8.5, color=INK)
    ax.set_xlabel("Claim-size decile (D1 = smallest 10% of claims, D10 = largest 10%)"); ax.set_ylabel("Share of all money paid (%)")
    ax.set_title("The largest 10% of claims account for about 4 in 10 dollars paid"); ax.set_ylim(0, 45)
    fig.savefig("charts/chart_10_loss_concentration.png"); plt.close(fig)
    data["c10_top_decile_pct"] = float(rows[-1][1])

    json.dump(data, open("charts/chart_data.json", "w"), indent=1, default=str)
    print("charts written:", sorted(os.listdir("charts")))


# =====================================================================================================================
# Orchestration
# =====================================================================================================================
def step_generate(force=False):
    have = all(os.path.exists(f"raw/{n}") for n in ("FimaNfipClaims.csv", "FimaNfipPolicies.csv"))
    if have and not force:
        print("raw/ already holds the two files: using them (delete them to regenerate synthetic data)")
    else:
        print("generating SYNTHETIC NFIP-shaped practice data (not real FEMA data) ...")
        generate_raw_data()


def step_triggers():
    run_script(SQL_TRIGGERS, "output/06_trigger_demo.txt", echo=True)


def step_concurrency():
    with Tee("output/06_concurrency_demo.txt"):
        concurrency_demo()


def step_performance():
    with Tee("output/05_run.log"):
        performance_experiments()


STEPS = {
    "generate":    None,   # handled in main (needs --force-generate)
    "staging":     lambda: run_script(SQL_STAGING_AND_PROFILING, "output/01_profiling_output.txt"),
    "schema":      lambda: run_script(SQL_SCHEMA, None),
    "etl":         lambda: run_script(SQL_ETL_CLEANING, "output/03_etl_output.txt"),
    "queries":     lambda: run_script(SQL_ADVANCED_QUERIES, "output/04_query_results.txt"),
    "performance": step_performance,
    "triggers":    step_triggers,
    "concurrency": step_concurrency,
    "charts":      make_charts,
}


def main():
    ap = argparse.ArgumentParser(description="NFIP flood-insurance database project (all steps in one file)")
    ap.add_argument("--steps", nargs="*", choices=list(STEPS), help="steps to run (default: all, in order)")
    ap.add_argument("--create-db", action="store_true", help="create the database first if it does not exist")
    ap.add_argument("--force-generate", action="store_true", help="regenerate the synthetic raw files even if raw/ has files")
    args = ap.parse_args()

    os.chdir(BASE)
    for d in ("raw", "output", "charts"):
        os.makedirs(d, exist_ok=True)
    if args.create_db:
        create_database()
    for name in args.steps or list(STEPS):
        t = time.time()
        print(f"== {name} ==", flush=True)
        if name == "generate":
            step_generate(args.force_generate)
        else:
            STEPS[name]()
        print(f"   done in {time.time() - t:.1f} s", flush=True)
    print("All requested steps finished. Results are in ./output and ./charts")


if __name__ == "__main__":
    main()
