# Databricks notebook source
# Notebook: 01_setup_dev_gold_schema
# Purpose : One-time setup — create dev_gold schema and daily_lcr table
# Catalog : liquidity_demo  (change if your target catalog differs)
# Author  : <your name>
# Created : 2026-11-27

# ── 0. Config ────────────────────────────────────────────────────────────────
TARGET_CATALOG = "liquidity_demo"          # ← change to your writable catalog
TARGET_SCHEMA  = "dev_gold"
TARGET_TABLE   = "daily_lcr"
FULL_TABLE     = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# ── 1. Create schema ──────────────────────────────────────────────────────────
spark.sql(f"""
  CREATE SCHEMA IF NOT EXISTS {TARGET_CATALOG}.{TARGET_SCHEMA}
  COMMENT 'Gold-layer liquidity analytics — dev'
""")
print(f"Schema {TARGET_CATALOG}.{TARGET_SCHEMA} ready.")

# ── 2. Create table (DDL-first pattern for explicit types + comments) ─────────
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FULL_TABLE} (

  -- ── Calendar dimensions (from ref.calendar) ──────────────────────────────
  business_date       DATE          NOT NULL  COMMENT 'Snapshot business date',
  week_end_date       DATE                    COMMENT 'Last business day of the Mon-Sun week',
  month_end_date      DATE                    COMMENT 'Last business day of the calendar month',
  is_week_end         BOOLEAN                 COMMENT 'TRUE if business_date is the week-end date',
  is_month_end        BOOLEAN                 COMMENT 'TRUE if business_date is the month-end date',
  fiscal_year         BIGINT                  COMMENT 'Fiscal year (Nov 1 – Oct 31)',
  fiscal_quarter      STRING                  COMMENT 'Fiscal quarter label e.g. FY2027-Q1',

  -- ── HQLA components (post-haircut, CAD) ──────────────────────────────────
  l1_cad              DECIMAL(30,2)           COMMENT 'Level 1 HQLA after haircut (CAD)',
  l2a_cad             DECIMAL(30,2)           COMMENT 'Level 2A HQLA after haircut (CAD)',
  l2b_cad             DECIMAL(30,2)           COMMENT 'Level 2B HQLA after haircut (CAD)',
  l2b_capped_cad      DECIMAL(38,6)           COMMENT 'L2B after 15/85 cap (CAD)',
  l2_capped_cad       DECIMAL(38,6)           COMMENT 'Total L2 after 2/3-of-L1 cap (CAD)',
  hqla_cad            DECIMAL(20,2)           COMMENT 'Total unencumbered HQLA = L1 + capped L2 (CAD)',

  -- ── Cash flow components (CAD) ────────────────────────────────────────────
  outflows_cad        DECIMAL(20,2)           COMMENT 'Total weighted 30-day outflows (CAD)',
  inflows_cad         DECIMAL(20,2)           COMMENT 'Total weighted 30-day inflows before cap (CAD)',
  inflows_capped_cad  DECIMAL(20,2)           COMMENT 'Inflows capped at 75% of outflows (CAD)',
  nco_cad             DECIMAL(20,2)           COMMENT 'Net cash outflow = outflows - capped inflows (CAD)',

  -- ── LCR ratio ─────────────────────────────────────────────────────────────
  lcr_pct             DECIMAL(35,2)           COMMENT 'LCR as whole-number percentage (121.5 = 121.5%)',

  -- ── Audit columns ─────────────────────────────────────────────────────────
  etl_loaded_at       TIMESTAMP               COMMENT 'UTC timestamp when this row was written by ETL',
  etl_source          STRING                  COMMENT 'Source table(s) this row was derived from'
)
USING DELTA
COMMENT 'Daily LCR metrics enriched with business calendar dimensions. Gold layer. No PII.'
TBLPROPERTIES (
  'pii.contains_pii'   = 'false',
  'pii.reviewed_by'    = '<your name>',
  'pii.reviewed_date'  = '2026-11-27',
  'layer'              = 'gold',
  'domain'             = 'liquidity',
  'refresh_cadence'    = 'daily'
)
""")
print(f"Table {FULL_TABLE} ready.")
