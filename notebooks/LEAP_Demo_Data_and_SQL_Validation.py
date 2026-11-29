# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # LEAP Demo - Data and SQL Validation
# MAGIC
# MAGIC Read-only validation harness for the `leap_demo` liquidity-reporting data mart (fully synthetic data). Validates each layer (ref, bor_raw, treasury, conformed, metrics), reconciles conformed totals to the feed audit, checks metric ranges and the October stress scenario, runs a 10-query SQL regression suite mirroring the Genie sample questions, and verifies Genie readiness (comments and PK/FK constraints). Layers not yet built are reported SKIPPED, never as failures. Run all cells top to bottom; the last cell prints the PASS / FAIL / SKIPPED summary.

# COMMAND ----------

# DBTITLE 1,Setup + Environment
# MAGIC %md
# MAGIC ## 1. Environment
# MAGIC Catalog `leap_demo` with schemas bor_raw, conformed, treasury, ref, metrics (empty schemas are not a failure); tables found per schema with row counts.

# COMMAND ----------

# DBTITLE 1,Setup + environment checks
# --- Shared setup + 1. ENVIRONMENT (this cell also resets the results accumulator) ---
WIN_START, WIN_END = '2026-06-01', '2026-11-30'
STRESS_START, STRESS_END = '2026-10-13', '2026-10-19'
RESULTS = {}

def check(name, cond, detail=''):
    st = 'PASS' if cond else 'FAIL'
    RESULTS[name] = (st, detail)
    print(f'[{st}] {name}' + (f' - {detail}' if detail else ''))

def skip(name, detail='layer not built yet'):
    RESULTS[name] = ('SKIPPED', detail)
    print(f'[SKIPPED] {name} - {detail}')

def table_exists(fqn):
    try:
        spark.sql(f'DESCRIBE TABLE {fqn}').head(1)
        return True
    except Exception:
        return False

def q(sql):
    return spark.sql(sql)

print('=== 1. ENVIRONMENT ===')
schemas = {r['databaseName'] for r in q('SHOW SCHEMAS IN leap_demo').collect()}
for s in ['bor_raw', 'conformed', 'treasury', 'ref', 'metrics']:
    check(f'env.schema_present.{s}', s in schemas, 'present' if s in schemas else 'MISSING from catalog leap_demo')

objs = q("""SELECT table_schema, table_name FROM leap_demo.information_schema.tables
            WHERE table_schema IN ('bor_raw','conformed','treasury','ref','metrics') ORDER BY 1,2""").collect()
for r in objs:
    fqn = f"leap_demo.{r['table_schema']}.{r['table_name']}"
    n = q(f'SELECT count(*) c FROM {fqn}').first()['c']
    print(f'  {fqn}: {n:,} rows')
print(f'  -> {len(objs)} tables found across the five schemas')
NBD = q(f"SELECT count(*) c FROM leap_demo.ref.calendar WHERE is_business_day AND calendar_date BETWEEN '{WIN_START}' AND '{WIN_END}'").first()['c']
print(f'  -> {NBD} business days in window {WIN_START}..{WIN_END} (reference for coverage checks)')

# COMMAND ----------

# DBTITLE 1,Ref layer checks
# MAGIC %md
# MAGIC ## 2. Reference data (`ref`)
# MAGIC Calendar (365 days of 2026, Ontario statutory holidays, week/month ends, fiscal year ending Oct 31), FX rates, factor tables, NCCF bucket contiguity, feed registry and load-audit completeness.

# COMMAND ----------

# DBTITLE 1,Reference data checks
print('=== 2. REFERENCE DATA (ref) ===')
# --- calendar ---
r = q('SELECT count(*) c, min(calendar_date) mn, max(calendar_date) mx FROM leap_demo.ref.calendar').first()
check('ref.calendar.365_days_2026', r['c'] == 365 and str(r['mn']) == '2026-01-01' and str(r['mx']) == '2026-12-31',
      f"{r['c']} rows, {r['mn']}..{r['mx']}")
HOLIDAYS = ['2026-01-01', '2026-02-16', '2026-04-03', '2026-05-18', '2026-07-01', '2026-08-03',
            '2026-09-07', '2026-10-12', '2026-11-11', '2026-12-25', '2026-12-28']
hol_list = ', '.join(f"DATE'{h}'" for h in HOLIDAYS)
bad = q(f'SELECT count(*) c FROM leap_demo.ref.calendar WHERE calendar_date IN ({hol_list}) AND is_business_day').first()['c']
check('ref.calendar.statutory_holidays_not_business', bad == 0, f'{bad} holidays wrongly flagged as business days')
bad = q('SELECT count(*) c FROM leap_demo.ref.calendar WHERE dayofweek(calendar_date) IN (1,7) AND is_business_day').first()['c']
check('ref.calendar.weekends_not_business', bad == 0, f'{bad} weekend dates flagged as business days')
bad = q("""SELECT count(*) c FROM leap_demo.ref.calendar a
           LEFT JOIN leap_demo.ref.calendar b ON b.calendar_date = a.week_end_date
           WHERE NOT b.is_business_day OR a.is_week_end != (a.calendar_date = a.week_end_date)""").first()['c']
check('ref.calendar.week_end_consistent', bad == 0, f'{bad} rows with inconsistent week_end_date / is_week_end')
bad = q("""SELECT count(*) c FROM leap_demo.ref.calendar a
           LEFT JOIN leap_demo.ref.calendar b ON b.calendar_date = a.month_end_date
           WHERE NOT b.is_business_day OR a.is_month_end != (a.calendar_date = a.month_end_date)""").first()['c']
check('ref.calendar.month_end_consistent', bad == 0, f'{bad} rows with inconsistent month_end_date / is_month_end')
fys = {str(r['calendar_date']): (r['fiscal_year'], r['fiscal_quarter']) for r in q("""
    SELECT calendar_date, fiscal_year, fiscal_quarter FROM leap_demo.ref.calendar
    WHERE calendar_date IN (DATE'2026-01-15', DATE'2026-08-15', DATE'2026-10-31', DATE'2026-11-01')""").collect()}
ok = (fys.get('2026-01-15') == (2026, 'FY2026-Q1') and fys.get('2026-08-15') == (2026, 'FY2026-Q4')
      and fys.get('2026-10-31') == (2026, 'FY2026-Q4') and fys.get('2026-11-01') == (2027, 'FY2027-Q1'))
check('ref.calendar.fiscal_year_ends_oct31', ok, str(fys))
# --- fx rates ---
bad = q("SELECT count(*) c FROM leap_demo.ref.fx_rates WHERE currency='CAD' AND rate_to_cad != 1.0").first()['c']
check('ref.fx.cad_pinned_to_one', bad == 0, f'{bad} CAD rows off 1.0')
bad = q("SELECT count(*) c FROM leap_demo.ref.fx_rates WHERE currency='USD' AND NOT (rate_to_cad BETWEEN 1.36 AND 1.42)").first()['c']
check('ref.fx.usd_within_1_36_1_42', bad == 0, f'{bad} USD rows outside bounds')
bad = q(f"""SELECT count(*) c FROM (
  SELECT business_date, count(DISTINCT currency) n FROM leap_demo.ref.fx_rates
  WHERE business_date BETWEEN '{WIN_START}' AND '{WIN_END}' GROUP BY business_date) x WHERE x.n < 2""").first()['c']
check('ref.fx.both_currencies_every_bday', bad == 0, f'{bad} dates missing a currency')
n = q(f"SELECT count(DISTINCT business_date) c FROM leap_demo.ref.fx_rates WHERE business_date BETWEEN '{WIN_START}' AND '{WIN_END}'").first()['c']
check('ref.fx.window_dates_complete', n == NBD, f'{n}/{NBD} business days covered')
# --- factor tables ---
hc = {r['hqla_level']: r['haircut_pct'] for r in q('SELECT hqla_level, haircut_pct FROM leap_demo.ref.lcr_hqla_haircuts').collect()}
check('ref.hqla_haircuts_L1_0_L2A_15_L2B_50', hc == {'L1': 0.0, 'L2A': 0.15, 'L2B': 0.5}, str(hc))
lim = {r['metric']: (r['regulatory_min'], r['internal_target'], r['amber_threshold'])
       for r in q('SELECT metric, regulatory_min, internal_target, amber_threshold FROM leap_demo.ref.liquidity_limits').collect()}
check('ref.liquidity_limits_values',
      lim == {'LCR': (100.0, 115.0, 110.0), 'NSFR': (100.0, 110.0, 105.0), 'NCCF_SURVIVAL_DAYS': (30.0, 90.0, 60.0)}, str(lim))
bk = q('SELECT start_day, end_day FROM leap_demo.ref.nccf_time_buckets ORDER BY start_day').collect()
contig = (bk[0]['start_day'] == 1 and bk[-1]['end_day'] == 365
          and all(bk[i]['start_day'] == bk[i-1]['end_day'] + 1 for i in range(1, len(bk))))
check('ref.nccf_buckets_contiguous_1_to_365', contig and len(bk) == 15, f'{len(bk)} buckets, contiguous={contig}')
fr = {r['feed_code']: r['active_flag'] for r in q('SELECT feed_code, active_flag FROM leap_demo.ref.feed_registry').collect()}
check('ref.feed_registry_4_active_feeds',
      set(fr) == {'CATERMDEPOSITS', 'CANONTERMDEPOSITS', 'CAINSMORTGAGES', 'CAUNINSMORTGAGES'} and all(fr.values()), str(fr))
# --- feed load audit completeness ---
n = q('SELECT count(*) c, count(DISTINCT feed_code) f, count(DISTINCT business_date) d FROM leap_demo.ref.feed_load_audit').first()
check('ref.feed_load_audit_complete', n['c'] == 4 * NBD and n['f'] == 4 and n['d'] == NBD,
      f"{n['c']} rows = {n['f']} feeds x {n['d']} dates (expected {4*NBD})")
bad = q("SELECT count(*) c FROM leap_demo.ref.feed_load_audit WHERE status != 'SUCCESS' OR record_count <= 0").first()['c']
check('ref.feed_load_audit_all_success', bad == 0, f'{bad} non-success / empty loads')

# COMMAND ----------

# DBTITLE 1,bor_raw checks
# MAGIC %md
# MAGIC ## 3. BOR raw feeds (`bor_raw`)
# MAGIC Daily snapshot coverage for every feed across all business days in the window; null / non-positive key columns; currency domain; CDIC insured-amount cap; mortgage risk weights and ~30% insured encumbrance; feed-audit reconciliation (record counts and CAD balances, max diff 0); October stress drop in corporate/FI non-term deposits.

# COMMAND ----------

# DBTITLE 1,BOR raw feed checks
print('=== 3. BOR RAW FEEDS (bor_raw) ===')
FEEDS = ['catermdeposits', 'canontermdeposits', 'cainsmortgages', 'cauninsmortgages']
for t in FEEDS:
    fqn = f'leap_demo.bor_raw.{t}'
    d = q(f'SELECT count(DISTINCT business_date) c, min(business_date) mn, max(business_date) mx FROM {fqn}').first()
    check(f'bor_raw.{t}.snapshot_every_business_day', d['c'] == NBD, f"{d['c']}/{NBD} dates, {d['mn']}..{d['mx']}")
    bad = q(f"""SELECT count(*) c FROM leap_demo.ref.calendar cal
        LEFT JOIN (SELECT DISTINCT business_date FROM {fqn}) x ON x.business_date = cal.calendar_date
        WHERE cal.is_business_day AND cal.calendar_date BETWEEN '{WIN_START}' AND '{WIN_END}'
          AND x.business_date IS NULL""").first()['c']
    check(f'bor_raw.{t}.no_missing_snapshot_dates', bad == 0, f'{bad} calendar business days without a snapshot')

NULL_SPECS = {
 'catermdeposits': 'account_id IS NULL OR customer_id IS NULL OR business_date IS NULL OR open_date IS NULL OR maturity_date IS NULL OR principal_amount IS NULL OR principal_amount <= 0 OR accrued_interest IS NULL OR accrued_interest < 0 OR interest_rate IS NULL OR interest_rate <= 0',
 'canontermdeposits': 'account_id IS NULL OR customer_id IS NULL OR business_date IS NULL OR open_date IS NULL OR balance IS NULL OR balance <= 0',
 'cainsmortgages': 'loan_id IS NULL OR customer_id IS NULL OR business_date IS NULL OR origination_date IS NULL OR next_payment_date IS NULL OR original_amount IS NULL OR original_amount <= 0 OR outstanding_principal IS NULL OR outstanding_principal <= 0',
 'cauninsmortgages': 'loan_id IS NULL OR customer_id IS NULL OR business_date IS NULL OR origination_date IS NULL OR next_payment_date IS NULL OR original_amount IS NULL OR original_amount <= 0 OR outstanding_principal IS NULL OR outstanding_principal <= 0'}
for t, pred in NULL_SPECS.items():
    bad = q(f'SELECT count(*) c FROM leap_demo.bor_raw.{t} WHERE {pred}').first()['c']
    check(f'bor_raw.{t}.key_columns_valid', bad == 0, f'{bad} rows with null / non-positive key values')
for t in FEEDS:
    cur = {r['currency'] for r in q(f'SELECT DISTINCT currency FROM leap_demo.bor_raw.{t}').collect()}
    check(f'bor_raw.{t}.currencies_cad_usd', cur and cur <= {'CAD', 'USD'}, str(sorted(cur)))
for t in ['catermdeposits', 'canontermdeposits']:
    bad = q(f"""SELECT count(*) c FROM leap_demo.bor_raw.{t}
        WHERE insured_amount IS NULL OR insured_amount > 100000
           OR (NOT cdic_insured_flag AND insured_amount != 0)""").first()['c']
    check(f'bor_raw.{t}.insured_amount_capped_100k', bad == 0, f'{bad} violations of the 100,000 cap / zero-when-uninsured rule')
rwi = q('SELECT min(risk_weight_pct) mn, max(risk_weight_pct) mx FROM leap_demo.bor_raw.cainsmortgages').first()
check('bor_raw.cainsmortgages.risk_weight_0_10', rwi['mn'] >= 0 and rwi['mx'] <= 10, f"{rwi['mn']}..{rwi['mx']}")
rwu = q('SELECT min(risk_weight_pct) mn, max(risk_weight_pct) mx FROM leap_demo.bor_raw.cauninsmortgages').first()
check('bor_raw.cauninsmortgages.risk_weight_20_35', rwu['mn'] >= 20 and rwu['mx'] <= 35, f"{rwu['mn']}..{rwu['mx']}")
e = q("""SELECT avg(CASE WHEN encumbered_flag THEN 1.0 ELSE 0.0 END) p FROM leap_demo.bor_raw.cainsmortgages
          WHERE business_date = (SELECT max(business_date) FROM leap_demo.bor_raw.cainsmortgages)""").first()['p']
ev = float(e) if e is not None else None
check('bor_raw.cainsmortgages.encumbered_about_30pct', ev is not None and abs(ev - 0.30) <= 0.10, f"{(ev or 0)*100:.1f}% of insured loans encumbered (latest date)")

# --- feed audit reconciliation ---
rec = q("""
WITH calc AS (
  SELECT 'CATERMDEPOSITS' fc, r.business_date, count(*) rc,
         sum((r.principal_amount + r.accrued_interest) * f.rate_to_cad) bal
  FROM leap_demo.bor_raw.catermdeposits r
  JOIN leap_demo.ref.fx_rates f ON f.business_date = r.business_date AND f.currency = r.currency
  GROUP BY 2
  UNION ALL
  SELECT 'CANONTERMDEPOSITS', r.business_date, count(*), sum(r.balance * f.rate_to_cad)
  FROM leap_demo.bor_raw.canontermdeposits r
  JOIN leap_demo.ref.fx_rates f ON f.business_date = r.business_date AND f.currency = r.currency
  GROUP BY 2
  UNION ALL
  SELECT 'CAINSMORTGAGES', business_date, count(*), sum(outstanding_principal)
  FROM leap_demo.bor_raw.cainsmortgages GROUP BY 2
  UNION ALL
  SELECT 'CAUNINSMORTGAGES', business_date, count(*), sum(outstanding_principal)
  FROM leap_demo.bor_raw.cauninsmortgages GROUP BY 2)
SELECT max(abs(a.record_count - c.rc)) rc_diff, max(abs(a.total_balance_cad - c.bal)) bal_diff, count(*) n
FROM leap_demo.ref.feed_load_audit a
JOIN calc c ON c.fc = a.feed_code AND c.business_date = a.business_date
""").first()
check('bor_raw.audit.record_counts_reconcile', rec['rc_diff'] == 0, f"max diff {rec['rc_diff']} rows over {rec['n']} feed-dates")
check('bor_raw.audit.total_balances_reconcile', rec['bal_diff'] is not None and rec['bal_diff'] < 1.0,
      f"max abs diff {rec['bal_diff'] if rec['bal_diff'] is not None else 'n/a'} CAD (tolerance 1 CAD rounding)")

# --- stress scenario ---
sb = {str(r['business_date']): r['bal'] for r in q("""
    SELECT r.business_date, sum(r.balance * f.rate_to_cad) bal
    FROM leap_demo.bor_raw.canontermdeposits r
    JOIN leap_demo.ref.fx_rates f ON f.business_date = r.business_date AND f.currency = r.currency
    WHERE r.customer_segment IN ('CORPORATE','FINANCIAL_INSTITUTION')
      AND r.business_date IN (DATE'2026-10-09', DATE'2026-10-19')
    GROUP BY 1""").collect()}
b12, b19 = sb.get('2026-10-09'), sb.get('2026-10-19')
b12f, b19f = float(b12) if b12 else 0.0, float(b19) if b19 else 0.0
drop = ((b12f - b19f) / b12f * 100) if (b12f and b19f) else 0.0
check('bor_raw.stress.corp_fi_nonterm_drop', drop > 3, f'CORPORATE+FI non-term balances fell {drop:.1f}% from 2026-10-09 (last business day before the stress week; 2026-10-12 is the Thanksgiving holiday) to 2026-10-19')

# COMMAND ----------

# DBTITLE 1,Guarded layer checks
# MAGIC %md
# MAGIC ## 4. Treasury / Conformed / Metrics (guarded)
# MAGIC Every check in this section is guarded: if the target table does not exist yet, it prints SKIPPED and continues. Covers treasury daily coverage, conformed insured/uninsured split reconciliation and audit tie-out, contractual cash-flow projection validity, LCR range + October dip + inflow cap + NCO identity, NSFR range, NCCF survival horizon, and the top-5 LCR outflow categories on the latest date.

# COMMAND ----------

# DBTITLE 1,Treasury/conformed/metrics checks
print('=== 4. TREASURY / CONFORMED / METRICS (guarded) ===')
for t in ['hqla_inventory', 'wholesale_funding', 'repo_transactions', 'credit_liquidity_facilities',
          'capital_instruments', 'other_balance_sheet']:
    fqn = f'leap_demo.treasury.{t}'
    if not table_exists(fqn):
        skip(f'treasury.{t}.daily_coverage')
        continue
    d = q(f"SELECT count(DISTINCT business_date) c FROM {fqn} WHERE business_date BETWEEN '{WIN_START}' AND '{WIN_END}'").first()['c']
    check(f'treasury.{t}.daily_coverage', d == NBD, f'{d}/{NBD} business dates')

fqn = 'leap_demo.conformed.deposit_positions'
if not table_exists(fqn):
    skip('conformed.deposit_positions.insured_split_sums_to_raw')
    skip('conformed.deposit_positions.ties_to_audit')
else:
    d = q("""
    WITH conf AS (SELECT business_date, feed_code, account_id, sum(balance_cad) bal
                  FROM leap_demo.conformed.deposit_positions GROUP BY 1,2,3),
    raw_td AS (SELECT r.business_date, r.feed_code, r.account_id, (r.principal_amount + r.accrued_interest) * f.rate_to_cad bal
               FROM leap_demo.bor_raw.catermdeposits r
               JOIN leap_demo.ref.fx_rates f ON f.business_date = r.business_date AND f.currency = r.currency),
    raw_nt AS (SELECT r.business_date, r.feed_code, r.account_id, r.balance * f.rate_to_cad bal
               FROM leap_demo.bor_raw.canontermdeposits r
               JOIN leap_demo.ref.fx_rates f ON f.business_date = r.business_date AND f.currency = r.currency),
    raw AS (SELECT * FROM raw_td UNION ALL SELECT * FROM raw_nt)
    SELECT max(abs(conf.bal - raw.bal)) mx, count(*) n
    FROM conf JOIN raw ON raw.business_date = conf.business_date AND raw.feed_code = conf.feed_code
             AND raw.account_id = conf.account_id""").first()
    check('conformed.deposit_positions.insured_split_sums_to_raw', d['mx'] is not None and d['mx'] < 1.0,
          f"max abs diff {d['mx']} CAD per account-date over {d['n']} rows")
    d2 = q("""
    WITH conf AS (SELECT business_date, feed_code, sum(balance_cad) bal
                  FROM leap_demo.conformed.deposit_positions GROUP BY 1,2)
    SELECT max(abs(a.total_balance_cad - c.bal)) mx FROM leap_demo.ref.feed_load_audit a
    JOIN conf c ON c.feed_code = a.feed_code AND c.business_date = a.business_date""").first()
    check('conformed.deposit_positions.ties_to_audit', d2['mx'] is not None and d2['mx'] < 1.0,
          f"max abs diff {d2['mx']} CAD vs ref.feed_load_audit")

fqn = 'leap_demo.conformed.contractual_cash_flows'
if not table_exists(fqn):
    skip('conformed.contractual_cash_flows.every_date_has_flows')
    skip('conformed.contractual_cash_flows.days_to_flow_valid')
else:
    d = q(f"SELECT count(DISTINCT business_date) c, min(days_to_flow) mn, max(days_to_flow) mx FROM {fqn}").first()
    check('conformed.contractual_cash_flows.every_date_has_flows', d['c'] == NBD, f"{d['c']}/{NBD} dates, days_to_flow {d['mn']}..{d['mx']}")
    bad = q(f"""SELECT count(*) c FROM {fqn}
        WHERE days_to_flow != datediff(flow_date, business_date) OR days_to_flow < 1 OR days_to_flow > 365""").first()['c']
    check('conformed.contractual_cash_flows.days_to_flow_valid', bad == 0, f'{bad} rows where days_to_flow is wrong or outside 1..365')

fqn = 'leap_demo.metrics.lcr_daily'
if not table_exists(fqn):
    skip('metrics.lcr_daily.range_100_150')
    skip('metrics.lcr_daily.october_stress_dip')
    skip('metrics.lcr_daily.inflow_cap_75pct')
    skip('metrics.lcr_daily.nco_identity')
else:
    r = q('SELECT min(lcr_pct) mn, max(lcr_pct) mx FROM leap_demo.metrics.lcr_daily').first()
    check('metrics.lcr_daily.range_100_150', r['mn'] >= 100 and r['mx'] <= 150, f"LCR {r['mn']:.1f}%..{r['mx']:.1f}%")
    d = q("""SELECT max(CASE WHEN business_date=DATE'2026-10-09' THEN lcr_pct END) a,
                     max(CASE WHEN business_date=DATE'2026-10-19' THEN lcr_pct END) b
              FROM leap_demo.metrics.lcr_daily""").first()
    check('metrics.lcr_daily.october_stress_dip',
          d['a'] is not None and d['b'] is not None and (d['a'] - d['b']) >= 2 and d['b'] > 100,
          f"LCR 2026-10-09 (last business day before the stress week) {d['a']:.1f}% vs 2026-10-19 {d['b']:.1f}% (needs >= 2pp dip, stays > 100%)")
    bad = q('SELECT count(*) c FROM leap_demo.metrics.lcr_daily WHERE inflows_capped_cad > 0.75 * outflows_cad + 1e-6').first()['c']
    check('metrics.lcr_daily.inflow_cap_75pct', bad == 0, f'{bad} dates where capped inflows exceed 75% of outflows')
    bad = q('SELECT count(*) c FROM leap_demo.metrics.lcr_daily WHERE abs(nco_cad - (outflows_cad - inflows_capped_cad)) > 0.01').first()['c']
    check('metrics.lcr_daily.nco_identity', bad == 0, f'{bad} dates where NCO != outflows - capped inflows')

if not table_exists('leap_demo.metrics.nsfr_daily'):
    skip('metrics.nsfr_daily.range_105_130')
else:
    r = q('SELECT min(nsfr_pct) mn, max(nsfr_pct) mx FROM leap_demo.metrics.nsfr_daily').first()
    check('metrics.nsfr_daily.range_105_130', r['mn'] >= 105 and r['mx'] <= 130, f"NSFR {r['mn']:.1f}%..{r['mx']:.1f}%")

if not table_exists('leap_demo.metrics.nccf_survival'):
    skip('metrics.nccf_survival.min_90_non_stress')
else:
    r = q(f"""SELECT min(survival_horizon_days) mn FROM leap_demo.metrics.nccf_survival
        WHERE business_date BETWEEN '{WIN_START}' AND '{WIN_END}'
          AND business_date NOT BETWEEN '{STRESS_START}' AND '{STRESS_END}'""").first()
    check('metrics.nccf_survival.min_90_non_stress', r['mn'] is not None and r['mn'] >= 90, f"min survival horizon {r['mn']} days on non-stress days")

if not table_exists('leap_demo.metrics.lcr_detail'):
    skip('metrics.lcr_detail.top5_outflow_categories')
else:
    top5 = q("""SELECT category, round(sum(weighted_amount_cad)/1e6, 1) outflow_cad_m
        FROM leap_demo.metrics.lcr_detail WHERE component='OUTFLOW'
          AND business_date = (SELECT max(business_date) FROM leap_demo.metrics.lcr_detail)
        GROUP BY category ORDER BY 2 DESC LIMIT 5""").collect()
    print('  Top-5 LCR outflow categories (latest date, weighted CAD M):')
    for r_ in top5:
        print(f"    {r_['category']}: {r_['outflow_cad_m']}")
    check('metrics.lcr_detail.top5_outflow_categories', len(top5) > 0, f'{len(top5)} categories listed')

# COMMAND ----------

# DBTITLE 1,SQL regression suite
# MAGIC %md
# MAGIC ## 5. SQL regression suite - Genie sample queries
# MAGIC Runs the 10 agreed sample business questions. Contract used by this suite (the metrics layer is built to match): `v_liquidity_daily(business_date, lcr_pct, hqla_cad, nco_cad, nsfr_pct, asf_cad, rsf_cad, nccf_survival_days, lcr_rag, nsfr_rag, nccf_rag)`; `lcr_detail/nsfr_detail/component IN (HQLA, OUTFLOW, INFLOW, ASF, RSF) with amount_cad / weighted_amount_cad`; `nccf_daily` with inflows_cad / outflows_cad / cumulative_net_position_cad; drivers views with lcr_category / weighted_amount_cad. Each query must execute and return at least one row.

# COMMAND ----------

# DBTITLE 1,Run Genie sample query regression
print('=== 5. SQL REGRESSION SUITE (Genie sample queries) ===')
QUERIES = [
 ('Q1_latest_lcr_vs_target', ['leap_demo.metrics.v_liquidity_daily'],
  """SELECT v.business_date, round(v.lcr_pct, 1) lcr_pct, v.lcr_rag, l.internal_target
     FROM leap_demo.metrics.v_liquidity_daily v
     JOIN leap_demo.ref.liquidity_limits l ON l.metric = 'LCR'
     ORDER BY v.business_date DESC LIMIT 1"""),
 ('Q2_weekly_lcr_trend_12w', ['leap_demo.metrics.v_liquidity_weekly'],
  """SELECT week_end_date, round(avg_lcr_pct, 1) avg_lcr, round(min_lcr_pct, 1) min_lcr, round(max_lcr_pct, 1) max_lcr
     FROM leap_demo.metrics.v_liquidity_weekly ORDER BY week_end_date DESC LIMIT 12"""),
 ('Q3_deposit_categories_lcr_outflows', ['leap_demo.metrics.v_lcr_outflow_drivers'],
  """SELECT d.lcr_category, round(sum(d.weighted_amount_cad)/1e6, 1) outflow_cad_m
     FROM leap_demo.metrics.v_lcr_outflow_drivers d
     WHERE d.business_date = (SELECT max(business_date) FROM leap_demo.metrics.v_lcr_outflow_drivers)
     GROUP BY d.lcr_category ORDER BY 2 DESC"""),
 ('Q4_month_end_nsfr_sep_oct_nov', ['leap_demo.metrics.v_liquidity_monthly'],
  """SELECT month_end_date, round(nsfr_pct, 1) nsfr_pct, round(avg_nsfr_pct, 1) avg_nsfr,
            round(min_nsfr_pct, 1) min_nsfr, fiscal_quarter
     FROM leap_demo.metrics.v_liquidity_monthly
     WHERE month_end_date BETWEEN DATE'2026-09-01' AND DATE'2026-11-30' ORDER BY 1"""),
 ('Q5_nccf_survival_october', ['leap_demo.metrics.nccf_survival'],
  """SELECT business_date, survival_horizon_days FROM leap_demo.metrics.nccf_survival
     WHERE business_date BETWEEN DATE'2026-10-01' AND DATE'2026-10-31' ORDER BY 1"""),
 ('Q6_rsf_insured_vs_uninsured_mortgages', ['leap_demo.conformed.mortgage_positions'],
  """SELECT m.feed_code, round(sum(m.balance_cad * f.factor)/1e6, 1) rsf_cad_m
     FROM leap_demo.conformed.mortgage_positions m
     JOIN leap_demo.ref.nsfr_rsf_factors f ON f.rsf_category = m.rsf_category
     WHERE m.business_date = (SELECT max(business_date) FROM leap_demo.conformed.mortgage_positions)
     GROUP BY m.feed_code ORDER BY 2 DESC"""),
 ('Q7_catermdeposits_balance_trend', ['leap_demo.bor_raw.catermdeposits'],
  """SELECT business_date, product_code, round(sum(principal_amount + accrued_interest)/1e6, 1) balance_m
     FROM leap_demo.bor_raw.catermdeposits GROUP BY 1, 2 ORDER BY 1, 2"""),
 ('Q8_top5_lcr_outflow_categories', ['leap_demo.metrics.lcr_detail'],
  """SELECT category, round(sum(weighted_amount_cad)/1e6, 1) outflow_cad_m
     FROM leap_demo.metrics.lcr_detail WHERE component = 'OUTFLOW'
       AND business_date = (SELECT max(business_date) FROM leap_demo.metrics.lcr_detail)
     GROUP BY category ORDER BY 2 DESC LIMIT 5"""),
 ('Q9_nccf_cumulative_net_position', ['leap_demo.metrics.nccf_daily'],
  """SELECT n.bucket_id, round(n.inflows_cad/1e6, 1) inflow_m, round(n.outflows_cad/1e6, 1) outflow_m,
            round(n.cumulative_net_position_cad/1e6, 1) cumulative_net_position_m
     FROM leap_demo.metrics.nccf_daily n
     JOIN leap_demo.ref.nccf_time_buckets b ON b.bucket_id = n.bucket_id
     WHERE n.business_date = (SELECT max(business_date) FROM leap_demo.metrics.nccf_daily)
     ORDER BY b.start_day"""),
 ('Q10_hqla_composition_by_level', ['leap_demo.metrics.lcr_detail'],
  """SELECT category, round(sum(weighted_amount_cad)/1e6, 1) hqla_after_haircut_cad_m
     FROM leap_demo.metrics.lcr_detail WHERE component = 'HQLA'
       AND business_date = (SELECT max(business_date) FROM leap_demo.metrics.lcr_detail)
     GROUP BY category"""),
]
for name, deps, sql in QUERIES:
    missing = [d for d in deps if not table_exists(d)]
    if missing:
        skip(f'regression.{name}', f'requires {", ".join(missing)}')
        continue
    try:
        df = q(sql)
        n = df.count()
        check(f'regression.{name}', n >= 1, f'{n} rows returned')
        df.show(5, truncate=False)
    except Exception as ex:
        check(f'regression.{name}', False, f'error: {str(ex)[:160]}')

# COMMAND ----------

# DBTITLE 1,Genie readiness checks
# MAGIC %md
# MAGIC ## 6. Genie readiness
# MAGIC Every table and view in `leap_demo` carries a comment and every column of every (non-view) table a column comment; key tables expose informational PRIMARY KEY / FOREIGN KEY constraints.

# COMMAND ----------

# DBTITLE 1,Genie readiness checks
print('=== 6. GENIE READINESS (comments & constraints) ===')
objs = q("""SELECT table_schema, table_name, table_type, comment
            FROM leap_demo.information_schema.tables
            WHERE table_schema IN ('bor_raw','conformed','treasury','ref','metrics')""").collect()
no_comm = [f"{r['table_schema']}.{r['table_name']}" for r in objs if not r['comment']]
check('genie.table_comments_complete', len(no_comm) == 0,
      'all objects commented' if not no_comm else f'{len(no_comm)} objects missing comments: {no_comm[:8]}')
tbl_names = {(r['table_schema'], r['table_name']) for r in objs if r['table_type'] != 'VIEW'}
cols = q("""SELECT table_schema, table_name, column_name, comment
            FROM leap_demo.information_schema.columns
            WHERE table_schema IN ('bor_raw','conformed','treasury','ref','metrics')""").collect()
no_colc = [f"{c['table_schema']}.{c['table_name']}.{c['column_name']}"
           for c in cols if (c['table_schema'], c['table_name']) in tbl_names and not c['comment']]
check('genie.column_comments_complete', len(no_colc) == 0,
      'all columns commented' if not no_colc else f'{len(no_colc)} columns missing comments, e.g. {no_colc[:5]}')
for t in ['leap_demo.ref.calendar', 'leap_demo.conformed.deposit_positions',
          'leap_demo.conformed.mortgage_positions', 'leap_demo.metrics.lcr_daily']:
    short = t.split('.', 2)[2]
    if not table_exists(t):
        skip(f'genie.constraints.{short}')
        continue
    ddl = q(f'SHOW CREATE TABLE {t}').first()[0]
    has_pk = 'PRIMARY KEY' in ddl.upper()
    has_fk = 'FOREIGN KEY' in ddl.upper()
    check(f'genie.constraints.{short}', has_pk and has_fk, f'PK={has_pk}, FK={has_fk} (informational RELY constraints)')

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## 7. Summary
# MAGIC Total counts of PASS / FAIL / SKIPPED checks, with details for any failure.

# COMMAND ----------

# DBTITLE 1,Final summary
print('=== SUMMARY ===')
from collections import Counter
cnt = Counter(v[0] for v in RESULTS.values())
print(f"TOTAL {sum(cnt.values())} checks: PASS {cnt['PASS']}, FAIL {cnt['FAIL']}, SKIPPED {cnt['SKIPPED']}")
fails = [(n, d) for n, (s, d) in RESULTS.items() if s == 'FAIL']
if fails:
    print('\nFAILED checks:')
    for n, d in fails:
        print(f'  {n} - {d}')
else:
    print('No failed checks.')
skips = sorted(n for n, (s, d) in RESULTS.items() if s == 'SKIPPED')
if skips:
    print(f'\nSkipped ({len(skips)}): ' + ', '.join(skips))
print('\nSKIPPED checks are expected while the treasury / conformed / metrics layers are still being built; re-run this notebook after those layers land.')