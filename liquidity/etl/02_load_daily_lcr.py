# Databricks notebook source
# Notebook: 02_load_daily_lcr
# Purpose : Incremental (merge) daily load of dev_gold.daily_lcr
#           Sources: liquidity_demo.metrics.lcr_daily  ×  liquidity_demo.ref.calendar
# Schedule: Run once per business day after lcr_daily is refreshed
# Author  : <your name>
# Created : 2026-11-27

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import datetime, timezone

# ── 0. Config ────────────────────────────────────────────────────────────────
SOURCE_CATALOG  = "liquidity_demo"
TARGET_CATALOG  = "liquidity_demo"          # ← change to your writable catalog
TARGET_SCHEMA   = "dev_gold"
TARGET_TABLE    = "daily_lcr"
FULL_TABLE      = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
ETL_SOURCE_TAG  = "liquidity_demo.metrics.lcr_daily × liquidity_demo.ref.calendar"

# Optional: pass a specific date via widget for backfill, else load all new dates
dbutils.widgets.text("run_date", "", "Run date (YYYY-MM-DD, blank = incremental)")
run_date_param = dbutils.widgets.get("run_date").strip()

# ── 1. Build staging DataFrame ────────────────────────────────────────────────
staging_sql = f"""
  SELECT
    -- Calendar dimensions
    d.business_date,
    c.week_end_date,
    c.month_end_date,
    c.is_week_end,
    c.is_month_end,
    c.fiscal_year,
    c.fiscal_quarter,

    -- HQLA components
    d.l1_cad,
    d.l2a_cad,
    d.l2b_cad,
    d.l2b_capped_cad,
    d.l2_capped_cad,
    d.hqla_cad,

    -- Cash flow components
    d.outflows_cad,
    d.inflows_cad,
    d.inflows_capped_cad,
    d.nco_cad,

    -- LCR ratio
    d.lcr_pct,

    -- Audit
    current_timestamp()                    AS etl_loaded_at,
    '{ETL_SOURCE_TAG}'                     AS etl_source

  FROM {SOURCE_CATALOG}.metrics.lcr_daily d
  JOIN {SOURCE_CATALOG}.ref.calendar c
    ON c.calendar_date = d.business_date
"""

# Append date filter for incremental or targeted backfill
if run_date_param:
    staging_sql += f"\n  WHERE d.business_date = DATE('{run_date_param}')"
    print(f"Mode: targeted backfill for {run_date_param}")
else:
    # Incremental: only dates not yet in target
    staging_sql += f"""
  WHERE d.business_date NOT IN (
    SELECT business_date FROM {FULL_TABLE}
  )
"""
    print("Mode: incremental (new dates only)")

staging_df = spark.sql(staging_sql)
row_count  = staging_df.count()
print(f"Rows to load: {row_count}")

if row_count == 0:
    print("Nothing to load — target is already up to date.")
    dbutils.notebook.exit("NO_NEW_ROWS")

# ── 2. Merge into target (upsert on business_date) ────────────────────────────
delta_target = DeltaTable.forName(spark, FULL_TABLE)

delta_target.alias("tgt").merge(
    staging_df.alias("src"),
    "tgt.business_date = src.business_date"
).whenMatchedUpdateAll(
).whenNotMatchedInsertAll(
).execute()

print(f"Merge complete → {FULL_TABLE}")

# ── 3. Quick validation ───────────────────────────────────────────────────────
validation = spark.sql(f"""
  SELECT
    COUNT(*)                          AS total_rows,
    MIN(business_date)                AS earliest_date,
    MAX(business_date)                AS latest_date,
    ROUND(AVG(lcr_pct), 2)           AS avg_lcr_pct,
    SUM(CASE WHEN lcr_pct < 100 THEN 1 ELSE 0 END) AS rows_below_100pct
  FROM {FULL_TABLE}
""")
display(validation)
