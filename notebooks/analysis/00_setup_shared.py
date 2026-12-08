# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Shared setup (analysis layer)
# MAGIC Input: pipeline tables · Output: `taco_bueno_fase3` (`comparable_stores`, `lines`, `dim_item`, `tickets`, `store_day`, `day_index`, `calendar_events`)
# MAGIC
# MAGIC Rules: business date = sale_date + 1 · local hour = POS hour + 1 · excluded days (Thanksgiving, Christmas, Jan 2026 storm) · YoY window 1 Feb - 27 Sep · channel only on the new POS

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("pipeline_schema", "taco_bueno_pipeline")
dbutils.widgets.text("analysis_schema", "taco_bueno_fase3")
dbutils.widgets.text("legacy_schema", "taco_bueno_analisis")

CAT = dbutils.widgets.get("catalog")
PIPE = f"{CAT}.{dbutils.widgets.get('pipeline_schema')}"
OUT = f"{CAT}.{dbutils.widgets.get('analysis_schema')}"
LEGACY = f"{CAT}.{dbutils.widgets.get('legacy_schema')}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {OUT}")
print("pipeline:", PIPE, "| analysis:", OUT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters (edit here only)

# COMMAND ----------

EXCLUDED_DATES = ["2025-11-27", "2025-12-25"] + [f"2026-01-{d:02d}" for d in range(22, 29)]
YOY_START, YOY_END = "02-01", "09-27"
NEW_POS_FROM = "2025-12-01"
COMPARABLE_MIN_COVERAGE = 0.90
TICKET_FILTER = "net_sales > 0"

ITEM_OVERRIDES = [("Pick 3 (NR)", "combo")]
EXTRA_RE   = r"donation|no information|\\(cond\\.\\)|^extra |modifier"
DESSERT_RE = r"churro|cinnamon|sopapilla|cookie|dessert|brownie|cheesecake|cinna"
GROUP_RE   = r"\\bbox|family|\\bpack\\b|dozen|bundle|feast|tray|party platter"
COMBO_RE   = r"combo|\\bmeal\\b|pick 3"
DRINK_RE   = r"drink|soda|\\btea\\b|coke|coca|cola|self serve|pepsi|dr\\.? ?pepper|sprite|lemonade|\\bwater\\b|fountain|fanta|punch|juice|\\bmilk|coffee|shake|horchata|refill"
MAIN_RE    = r"quesadilla"
SIDE_RE    = r"chips|\\bqueso\\b|dips|\\brice\\b|\\bbeans\\b|fries|guac|\\bside\\b|salsa|sauce"

excluded_sql = ", ".join(f"DATE'{d}'" for d in EXCLUDED_DATES)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 - `lines` (from `st_silver_ventas`)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {OUT}.lines
CLUSTER BY (business_date, store) AS
SELECT
  CAST(ticket_id AS STRING)                 AS ticket_key,
  CAST(store AS STRING)                     AS store,
  date_add(sale_date, 1)                    AS business_date,
  menu_item,
  CAST(quantity AS DOUBLE)                  AS quantity,
  CAST(menu_price AS DOUBLE)                AS menu_price,
  COALESCE(CAST(item_discount AS DOUBLE), 0) AS item_discount,
  CAST(line_amount AS DOUBLE)               AS line_amount,
  line_type,
  pos_code
FROM {PIPE}.st_silver_ventas
WHERE store IS NOT NULL AND sale_date IS NOT NULL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 - `dim_item`
# MAGIC keyword rules · fixes in `ITEM_OVERRIDES`

# COMMAND ----------

overrides_sql = " UNION ALL ".join(
    f"SELECT '{n.replace(chr(39), chr(39) * 2)}' AS menu_item, '{c}' AS category" for n, c in ITEM_OVERRIDES
) or "SELECT CAST(NULL AS STRING) AS menu_item, CAST(NULL AS STRING) AS category WHERE 1 = 0"

spark.sql(f"""
CREATE OR REPLACE TABLE {OUT}.dim_item AS
WITH items AS (
  SELECT menu_item, SUM(quantity) AS units, SUM(line_amount) AS sales,
         percentile_approx(menu_price, 0.5) AS median_price
  FROM {OUT}.lines WHERE line_type = 'paid_item' GROUP BY menu_item),
ov AS ({overrides_sql}),
rules AS (
  SELECT i.*,
    CASE WHEN lower(menu_item) RLIKE '{EXTRA_RE}'   THEN 'extra'
         WHEN lower(menu_item) RLIKE '{DESSERT_RE}' THEN 'dessert'
         WHEN lower(menu_item) RLIKE '{GROUP_RE}'   THEN 'group'
         WHEN lower(menu_item) RLIKE '{COMBO_RE}'   THEN 'combo'
         WHEN lower(menu_item) RLIKE '{DRINK_RE}'   THEN 'drink'
         WHEN lower(menu_item) RLIKE '{MAIN_RE}'    THEN 'main'
         WHEN lower(menu_item) RLIKE '{SIDE_RE}'    THEN 'side'
         ELSE 'main' END AS rule_category
  FROM items i)
SELECT r.menu_item, r.units, r.sales, r.median_price, COALESCE(ov.category, r.rule_category) AS category
FROM rules r LEFT JOIN ov USING (menu_item)
""")

display(spark.sql(f"SELECT category, COUNT(*) AS items FROM {OUT}.dim_item GROUP BY category ORDER BY items DESC"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 - `comparable_stores`
# MAGIC sold on >= 90% of the YoY window days in 2025 and 2026

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {OUT}.comparable_stores AS
WITH d AS (
  SELECT store, business_date, year(business_date) AS yr
  FROM {PIPE}.mv_silver_tickets
  WHERE {TICKET_FILTER}
    AND date_format(business_date, 'MM-dd') BETWEEN '{YOY_START}' AND '{YOY_END}'
    AND year(business_date) IN (2025, 2026)
    AND business_date NOT IN ({excluded_sql})
  GROUP BY store, business_date),
days_in_window AS (
  SELECT yr, COUNT(DISTINCT business_date) AS window_days FROM d GROUP BY yr),
cov AS (
  SELECT d.store, d.yr, COUNT(*) / MAX(w.window_days) AS coverage
  FROM d JOIN days_in_window w USING (yr) GROUP BY d.store, d.yr)
SELECT CAST(store AS STRING) AS store,
       ROUND(MAX(CASE WHEN yr = 2025 THEN coverage END), 3) AS coverage_2025,
       ROUND(MAX(CASE WHEN yr = 2026 THEN coverage END), 3) AS coverage_2026
FROM cov
GROUP BY store
HAVING MAX(CASE WHEN yr = 2025 THEN coverage END) >= {COMPARABLE_MIN_COVERAGE}
   AND MAX(CASE WHEN yr = 2026 THEN coverage END) >= {COMPARABLE_MIN_COVERAGE}
""")
print("Comparable stores:", spark.table(f"{OUT}.comparable_stores").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 - `tickets`
# MAGIC basket counts · `est_people` (estimated) · discount flags (both POS) · promo flags from `ref_pos_promo_codes`

# COMMAND ----------

promo_keys = [r.promo_key for r in spark.sql(
    f"SELECT DISTINCT promo_key FROM {PIPE}.ref_pos_promo_codes ORDER BY promo_key").collect()]

promo_flags = ",\n    ".join(
    f"MAX(CASE WHEN l.line_type = 'promotion' AND pc.promo_key = '{k}' THEN 1 ELSE 0 END) AS promo_{k}"
    for k in promo_keys)
promo_cols = ", ".join(f"COALESCE(l.promo_{k}, 0) AS promo_{k}" for k in promo_keys)

spark.sql(f"""
CREATE OR REPLACE TABLE {OUT}.tickets
CLUSTER BY (business_date, store) AS
WITH t AS (
  SELECT CAST(ticket_id AS STRING) AS ticket_key, CAST(store AS STRING) AS store,
         business_date, pos_hour AS hour, channel_raw, CAST(net_sales AS DOUBLE) AS net_sales
  FROM {PIPE}.mv_silver_tickets
  WHERE {TICKET_FILTER} AND business_date IS NOT NULL),
l AS (
  SELECT l.ticket_key,
    SUM(CASE WHEN l.line_type = 'paid_item' THEN l.quantity ELSE 0 END)                             AS units,
    SUM(CASE WHEN l.line_type = 'paid_item' AND d.category = 'main'    THEN l.quantity ELSE 0 END) AS mains,
    SUM(CASE WHEN l.line_type = 'paid_item' AND d.category = 'combo'   THEN l.quantity ELSE 0 END) AS combos,
    SUM(CASE WHEN l.line_type = 'paid_item' AND d.category = 'group'   THEN l.quantity ELSE 0 END) AS group_items,
    SUM(CASE WHEN l.line_type = 'paid_item' AND d.category = 'side'    THEN l.quantity ELSE 0 END) AS sides,
    SUM(CASE WHEN l.line_type = 'paid_item' AND d.category = 'drink'   THEN l.quantity ELSE 0 END) AS drinks,
    SUM(CASE WHEN l.line_type = 'paid_item' AND d.category = 'dessert' THEN l.quantity ELSE 0 END) AS desserts,
    MAX(CASE WHEN l.line_type = 'paid_item' AND l.item_discount > 0 THEN 1 ELSE 0 END)              AS has_item_discount,
    MAX(CASE WHEN l.line_type = 'paid_item' AND l.item_discount > 0 AND l.menu_price * l.quantity > 0
              AND abs(l.item_discount / (l.menu_price * l.quantity) - 0.10) < 0.006 THEN 1 ELSE 0 END) AS has_10pct_discount,
    MAX(CASE WHEN l.line_type = 'paid_item' AND l.item_discount > 0 AND l.menu_price * l.quantity > 0
              AND l.item_discount / (l.menu_price * l.quantity) >= 0.995 THEN 1 ELSE 0 END)          AS has_100pct_discount,
    MAX(CASE WHEN l.line_type = 'promotion' THEN 1 ELSE 0 END)                                       AS has_promo_line,
    SUM(CASE WHEN l.line_type = 'promotion' THEN -l.line_amount ELSE 0 END)
      + SUM(CASE WHEN l.line_type = 'paid_item' THEN l.item_discount ELSE 0 END)                      AS discount_usd,
    {promo_flags}
  FROM {OUT}.lines l
  LEFT JOIN {OUT}.dim_item d USING (menu_item)
  LEFT JOIN {PIPE}.ref_pos_promo_codes pc ON pc.pos_code = l.pos_code
  GROUP BY l.ticket_key)
SELECT
  t.*,
  year(t.business_date)                                              AS yr,
  month(t.business_date)                                             AS mo,
  date_trunc('MONTH', t.business_date)                               AS month_start,
  date_trunc('WEEK', t.business_date)                                AS week_start,
  CASE dayofweek(t.business_date) WHEN 1 THEN 7 ELSE dayofweek(t.business_date) - 1 END AS dow,  -- 1 = Mon ... 7 = Sun
  date_format(t.business_date, 'E')                                  AS dow_name,
  CASE WHEN dayofweek(t.business_date) IN (1, 7) THEN 'weekend' ELSE 'weekday' END AS day_type,
  CASE WHEN t.hour < 11 THEN '1_Morning'
       WHEN t.hour < 14 THEN '2_Lunch'
       WHEN t.hour < 17 THEN '3_Afternoon'
       WHEN t.hour < 21 THEN '4_Dinner'
       ELSE '5_Late' END                                             AS daypart,
  CASE WHEN lower(t.channel_raw) RLIKE 'drive'                                                   THEN 'Drive-thru'
       WHEN lower(t.channel_raw) RLIKE 'online|doordash|uber|grub|zipline|mobile|deliver|web|app' THEN 'Online/Delivery'
       WHEN lower(t.channel_raw) RLIKE 'dine|inside|comedor'                                     THEN 'Dine-in'
       WHEN lower(t.channel_raw) RLIKE 'carry|to go|togo|para llevar'                            THEN 'Carry-out'
       ELSE 'Other' END                                              AS channel,
  t.business_date >= DATE'{NEW_POS_FROM}'                            AS new_pos,
  c.store IS NOT NULL                                                AS is_comparable,
  t.business_date IN ({excluded_sql})                                AS is_excluded,
  date_format(t.business_date, 'MM-dd') BETWEEN '{YOY_START}' AND '{YOY_END}' AS in_yoy_window,
  COALESCE(l.units, 0) AS units, COALESCE(l.mains, 0) AS mains, COALESCE(l.combos, 0) AS combos,
  COALESCE(l.group_items, 0) AS group_items, COALESCE(l.sides, 0) AS sides,
  COALESCE(l.drinks, 0) AS drinks, COALESCE(l.desserts, 0) AS desserts,
  CAST(GREATEST(COALESCE(l.drinks, 0), COALESCE(l.combos, 0), CEIL(COALESCE(l.mains, 0) / 2), 1) AS INT) AS est_people,
  COALESCE(l.has_item_discount, 0) AS has_item_discount,
  COALESCE(l.has_10pct_discount, 0) AS has_10pct_discount,
  COALESCE(l.has_100pct_discount, 0) AS has_100pct_discount,
  COALESCE(l.has_promo_line, 0) AS has_promo_line,
  GREATEST(COALESCE(l.has_item_discount, 0), COALESCE(l.has_promo_line, 0)) AS has_any_discount,
  COALESCE(l.discount_usd, 0) AS discount_usd,
  {promo_cols},
  l.ticket_key IS NOT NULL AS matched_lines
FROM t
LEFT JOIN l USING (ticket_key)
LEFT JOIN {OUT}.comparable_stores c ON t.store = c.store
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 - `store_day` and `day_index`

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {OUT}.store_day
CLUSTER BY (business_date, store) AS
SELECT store, business_date, yr, mo, month_start, week_start, dow, dow_name, day_type,
       is_comparable, is_excluded, in_yoy_window,
       COUNT(*)                  AS tickets,
       SUM(net_sales)            AS sales,
       AVG(net_sales)            AS avg_ticket,
       SUM(has_any_discount)     AS discount_tickets,
       SUM(discount_usd)         AS discount_usd,
       SUM(promo_taco_tuesday)   AS taco_tuesday_tickets,
       SUM(promo_muchaco_monday) AS muchaco_monday_tickets,
       SUM(promo_free_taco)      AS free_taco_tickets,
       SUM(CASE WHEN channel = 'Online/Delivery' THEN 1 ELSE 0 END) AS online_tickets,
       MIN(hour)                 AS first_hour,
       MAX(hour)                 AS last_hour
FROM {OUT}.tickets
GROUP BY ALL
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {OUT}.day_index AS
WITH d AS (
  SELECT business_date, dow, SUM(tickets) / COUNT(*) AS tps, SUM(sales) / COUNT(*) AS sps,
         SUM(free_taco_tickets) AS free_taco_tickets, SUM(taco_tuesday_tickets) AS taco_tuesday_tickets
  FROM {OUT}.store_day WHERE is_comparable AND NOT is_excluded GROUP BY business_date, dow)
SELECT a.business_date, a.dow, ROUND(a.tps, 1) AS tickets_per_store,
       ROUND(a.tps / AVG(b.tps), 3) AS traffic_index, ROUND(a.sps / AVG(b.sps), 3) AS sales_index,
       a.free_taco_tickets, a.taco_tuesday_tickets
FROM d a
JOIN d b ON b.dow = a.dow AND b.business_date <> a.business_date
        AND b.business_date BETWEEN date_sub(a.business_date, 28) AND date_add(a.business_date, 28)
GROUP BY a.business_date, a.dow, a.tps, a.sps, a.free_taco_tickets, a.taco_tuesday_tickets
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 - `calendar_events`

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {OUT}.calendar_events AS
SELECT CAST(event_date AS DATE) AS event_date, event FROM VALUES
  ('2025-02-09', 'Super Bowl Sunday'), ('2026-02-08', 'Super Bowl Sunday'),
  ('2025-02-14', 'Valentines Day'),    ('2026-02-14', 'Valentines Day'),
  ('2025-04-20', 'Easter'),            ('2026-04-05', 'Easter'),
  ('2025-05-05', 'Cinco de Mayo'),     ('2026-05-05', 'Cinco de Mayo'),
  ('2025-05-11', 'Mothers Day'),       ('2026-05-10', 'Mothers Day'),
  ('2025-05-26', 'Memorial Day'),      ('2026-05-25', 'Memorial Day'),
  ('2025-06-15', 'Fathers Day'),       ('2026-06-21', 'Fathers Day'),
  ('2025-07-04', 'Independence Day'),  ('2026-07-04', 'Independence Day'),
  ('2025-09-01', 'Labor Day'),         ('2026-09-07', 'Labor Day'),
  ('2025-10-31', 'Halloween'),         ('2025-11-27', 'Thanksgiving'),
  ('2025-12-25', 'Christmas')
AS v(event_date, event)
UNION ALL
SELECT d, 'NFL Sunday' FROM (SELECT explode(sequence(DATE'2025-09-07', DATE'2026-01-04', INTERVAL 7 DAYS)) AS d)
UNION ALL
SELECT d, 'NFL Sunday' FROM (SELECT explode(sequence(DATE'2026-09-13', DATE'2026-12-27', INTERVAL 7 DAYS)) AS d)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 - Quick checks
# MAGIC line match · promo weekday · channel labels (pass / fail checks: `05_analysis_checks`)

# COMMAND ----------

# line match ~100%
display(spark.sql(f"""
SELECT yr, COUNT(*) AS tickets, ROUND(AVG(CAST(matched_lines AS INT)) * 100, 2) AS pct_matched
FROM {OUT}.tickets GROUP BY yr ORDER BY yr"""))

# promo weekday: Taco Tuesday = 2, Muchaco Monday = 1
display(spark.sql(f"""
SELECT dow, dow_name, SUM(promo_taco_tuesday) AS taco_tuesday, SUM(promo_muchaco_monday) AS muchaco_monday,
       SUM(promo_free_taco) AS free_taco
FROM {OUT}.tickets GROUP BY ALL ORDER BY dow"""))

# channel labels
display(spark.sql(f"""
SELECT new_pos, channel, channel_raw, COUNT(*) AS tickets
FROM {OUT}.tickets GROUP BY ALL ORDER BY new_pos, tickets DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8 - Validation vs legacy tables (optional)
# MAGIC rebuilt vs `taco_bueno_analisis` · expected: `MATCH` · skipped if the legacy schema does not exist

# COMMAND ----------

if spark.catalog.tableExists(f"{LEGACY}.tickets") and spark.catalog.tableExists(f"{LEGACY}.tiendas_comparables"):
    display(spark.sql(f"""
    WITH new_c AS (SELECT store FROM {OUT}.comparable_stores),
         old_c AS (SELECT DISTINCT CAST(store AS STRING) AS store FROM {LEGACY}.tiendas_comparables),
         new_t AS (SELECT yr, COUNT(*) AS n FROM {OUT}.tickets GROUP BY yr),
         old_t AS (SELECT year(business_date) AS yr, COUNT(*) AS n FROM {LEGACY}.tickets GROUP BY 1)
    SELECT 'comparable stores (count)' AS item,
           (SELECT COUNT(*) FROM new_c) AS rebuilt, (SELECT COUNT(*) FROM old_c) AS legacy,
           CASE WHEN (SELECT COUNT(*) FROM new_c) = (SELECT COUNT(*) FROM old_c)
                 AND (SELECT COUNT(*) FROM new_c JOIN old_c USING (store)) = (SELECT COUNT(*) FROM old_c)
                THEN 'MATCH' ELSE 'CHECK' END AS result
    UNION ALL
    SELECT concat('tickets ', n.yr), n.n, o.n,
           CASE WHEN abs(n.n - o.n) <= 0.001 * o.n THEN 'MATCH' ELSE 'CHECK' END
    FROM new_t n JOIN old_t o USING (yr)
    """))
else:
    print("Legacy tables not found: validation skipped.")
