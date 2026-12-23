# Databricks notebook source
# Notebook: 03_dq_daily_lcr
# Purpose : Post-load data quality checks for dev_gold.daily_lcr
# Run     : After 02_load_daily_lcr completes (chain in the Job)
# Author  : <your name>
# Created : 2026-11-27

TARGET_CATALOG = "liquidity_demo"
FULL_TABLE     = f"{TARGET_CATALOG}.dev_gold.daily_lcr"

checks = spark.sql(f"""
  WITH checks AS (
    SELECT
      COUNT(*)                                          AS total_rows,
      COUNT(DISTINCT business_date)                     AS distinct_dates,
      SUM(CASE WHEN lcr_pct IS NULL     THEN 1 ELSE 0 END) AS null_lcr_pct,
      SUM(CASE WHEN hqla_cad IS NULL    THEN 1 ELSE 0 END) AS null_hqla,
      SUM(CASE WHEN nco_cad  IS NULL    THEN 1 ELSE 0 END) AS null_nco,
      SUM(CASE WHEN lcr_pct  < 0        THEN 1 ELSE 0 END) AS negative_lcr,
      SUM(CASE WHEN hqla_cad < 0        THEN 1 ELSE 0 END) AS negative_hqla,
      SUM(CASE WHEN nco_cad  < 0        THEN 1 ELSE 0 END) AS negative_nco,
      SUM(CASE WHEN week_end_date IS NULL THEN 1 ELSE 0 END) AS null_week_end,
      SUM(CASE WHEN fiscal_quarter IS NULL THEN 1 ELSE 0 END) AS null_fiscal_q,
      MAX(etl_loaded_at)                                AS last_etl_run
    FROM {FULL_TABLE}
  )
  SELECT *,
    CASE
      WHEN null_lcr_pct + null_hqla + null_nco + negative_lcr + negative_hqla > 0
      THEN 'FAIL' ELSE 'PASS'
    END AS dq_status
  FROM checks
""")

display(checks)

# Raise an error to fail the job if DQ fails
dq_status = checks.collect()[0]["dq_status"]
if dq_status != "PASS":
    raise Exception(f"DQ check FAILED for {FULL_TABLE}. Review the output above.")
else:
    print(f"DQ check PASSED for {FULL_TABLE}.")
