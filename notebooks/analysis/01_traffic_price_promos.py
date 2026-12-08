# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Traffic, price and promo scorecard (Berenice)
# MAGIC
# MAGIC **Story this notebook proves:** Taco Bueno is losing traffic (not money, yet), the losses are concentrated in specific days and dayparts, prices and the disappearance of discounts may explain part of it, and the current promos sit on the wrong days.
# MAGIC
# MAGIC Reads from `workspace.taco_bueno_fase3` (built by `00_setup_shared`). Every section says:
# MAGIC **Question** - **Why it matters** - **How to read it** - **What would change our mind**.
# MAGIC
# MAGIC Standard filter for year-over-year: `is_comparable AND NOT is_excluded AND in_yoy_window` (comparable stores, 1 Feb - 27 Sep, atypical days removed).
# MAGIC
# MAGIC | Section | Feeds |
# MAGIC |---|---|
# MAGIC | A1 Traffic trend | Key finding 1 |
# MAGIC | A2 Day x daypart hole map | Key finding 2 + where new promos go |
# MAGIC | A3 Hourly profile, opening/closing | Morning and night occasions (does 7 am exist?) |
# MAGIC | A4 What happened to the 2025 discounts | Key finding 3 (traffic vs discounts) |
# MAGIC | A5 Monthly price elasticity | Which items to discount and which not |
# MAGIC | A6 July 2026 price jump | Price vs traffic |
# MAGIC | A7 Promo scorecard inputs | Maximize / transform / eliminate |
# MAGIC | A8 Day-shift simulation | "Move this promo to that day" |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("analysis_schema", "taco_bueno_fase3")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("analysis_schema")
spark.sql(f"USE CATALOG {CAT}")
spark.sql(f"USE SCHEMA {SCH}")
print("Using", CAT, SCH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## A1 - Traffic and ticket trend
# MAGIC **Question:** Is traffic falling while the average ticket rises?
# MAGIC **Why:** It is the headline: "you are losing visits, not money (yet)". One single number for the deck so nobody contradicts it.
# MAGIC **How to read:** `tickets_per_store_day` going down and `avg_ticket` going up = fewer visits, more spend per visit.
# MAGIC **Changes our mind:** if 2026 traffic is flat once the storm month is removed.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT month_start,
# MAGIC        COUNT(DISTINCT store)                    AS stores,
# MAGIC        ROUND(SUM(tickets) / COUNT(*), 1)        AS tickets_per_store_day,
# MAGIC        ROUND(SUM(sales) / SUM(tickets), 2)      AS avg_ticket,
# MAGIC        ROUND(SUM(sales) / COUNT(*), 0)          AS sales_per_store_day
# MAGIC FROM store_day
# MAGIC WHERE is_comparable AND NOT is_excluded
# MAGIC GROUP BY month_start
# MAGIC ORDER BY month_start

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The ONE headline number for the deck (Feb-Sep 2025 vs Feb-Sep 2026, same comparable stores)
# MAGIC WITH y AS (
# MAGIC   SELECT yr, SUM(tickets) / COUNT(*) AS tps, SUM(sales) / SUM(tickets) AS avg_ticket, SUM(sales) / COUNT(*) AS sps
# MAGIC   FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr IN (2025, 2026)
# MAGIC   GROUP BY yr)
# MAGIC SELECT ROUND(MAX(CASE WHEN yr = 2025 THEN tps END), 1)        AS tickets_2025,
# MAGIC        ROUND(MAX(CASE WHEN yr = 2026 THEN tps END), 1)        AS tickets_2026,
# MAGIC        ROUND((MAX(CASE WHEN yr = 2026 THEN tps END) / MAX(CASE WHEN yr = 2025 THEN tps END) - 1) * 100, 1) AS tickets_change_pct,
# MAGIC        ROUND(MAX(CASE WHEN yr = 2025 THEN avg_ticket END), 2) AS avg_ticket_2025,
# MAGIC        ROUND(MAX(CASE WHEN yr = 2026 THEN avg_ticket END), 2) AS avg_ticket_2026,
# MAGIC        ROUND((MAX(CASE WHEN yr = 2026 THEN sps END) / MAX(CASE WHEN yr = 2025 THEN sps END) - 1) * 100, 1) AS sales_change_pct
# MAGIC FROM y

# COMMAND ----------

# MAGIC %md
# MAGIC ## A2 - Where is the hole? Day x daypart, 2025 vs 2026
# MAGIC **Question:** In which day and time block did Taco Bueno lose the most visits?
# MAGIC **Why:** This is the map for the promo calendar. A promo should go where the hole is, not where traffic is already strong.
# MAGIC **How to read:** `lost_tickets_per_store_week` = tickets lost per store in that block every week (each weekday happens once a week). Sort ascending: the top rows are the biggest holes. Chart: heatmap or bars by daypart, one color per day.
# MAGIC **Changes our mind:** if the loss is evenly spread (then the cause is general: price, competition) and not a timing problem.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hole_map AS
# MAGIC WITH base AS (
# MAGIC   SELECT * FROM tickets
# MAGIC   WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr IN (2025, 2026)),
# MAGIC sd AS (
# MAGIC   SELECT yr, dow, COUNT(*) AS store_days FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr IN (2025, 2026)
# MAGIC   GROUP BY ALL),
# MAGIC c AS (
# MAGIC   SELECT yr, dow, dow_name, daypart, COUNT(*) AS n, AVG(net_sales) AS avg_ticket, SUM(net_sales) AS sales
# MAGIC   FROM base GROUP BY ALL),
# MAGIC x AS (
# MAGIC   SELECT c.*, c.n / sd.store_days AS tps, c.sales / sd.store_days AS sps
# MAGIC   FROM c JOIN sd USING (yr, dow))
# MAGIC SELECT dow, dow_name, daypart,
# MAGIC   ROUND(MAX(CASE WHEN yr = 2025 THEN tps END), 1) AS tickets_2025,
# MAGIC   ROUND(MAX(CASE WHEN yr = 2026 THEN tps END), 1) AS tickets_2026,
# MAGIC   ROUND(MAX(CASE WHEN yr = 2026 THEN tps END) - MAX(CASE WHEN yr = 2025 THEN tps END), 1) AS lost_tickets_per_store_week,
# MAGIC   ROUND((MAX(CASE WHEN yr = 2026 THEN tps END) / MAX(CASE WHEN yr = 2025 THEN tps END) - 1) * 100, 1) AS tickets_change_pct,
# MAGIC   ROUND(MAX(CASE WHEN yr = 2026 THEN sps END) - MAX(CASE WHEN yr = 2025 THEN sps END), 0) AS lost_sales_per_store_week,
# MAGIC   ROUND(MAX(CASE WHEN yr = 2026 THEN avg_ticket END), 2) AS avg_ticket_2026
# MAGIC FROM x
# MAGIC GROUP BY dow, dow_name, daypart;
# MAGIC
# MAGIC SELECT * FROM hole_map ORDER BY lost_tickets_per_store_week;

# COMMAND ----------

# MAGIC %md
# MAGIC ## A3 - Hourly profile, opening and closing hours
# MAGIC **Question:** When do stores open and close, and is there a real 7 am "on-the-go" or 8-9 pm "after work" occasion?
# MAGIC **Why:** Pedro's morning and night occasions only make sense if the stores are open and selling at those hours. Our "Morning" block (< 11) may really be a late-morning / early-lunch block.
# MAGIC **How to read:** first table = tickets per store-day by hour. Second = typical first and last hour with sales per store.
# MAGIC **Changes our mind:** if there are almost no tickets before 10, drop the 7 am scene from the video and rename the block "late morning".

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH sd AS (
# MAGIC   SELECT day_type, COUNT(*) AS store_days FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded AND yr = 2026 AND in_yoy_window GROUP BY day_type)
# MAGIC SELECT t.hour, t.day_type,
# MAGIC        ROUND(COUNT(*) / MAX(sd.store_days), 1) AS tickets_per_store_day,
# MAGIC        ROUND(AVG(t.net_sales), 2)               AS avg_ticket,
# MAGIC        ROUND(AVG(CASE WHEN t.channel = 'Drive-thru' THEN 1 ELSE 0 END) * 100, 1) AS pct_drive_thru
# MAGIC FROM tickets t JOIN sd USING (day_type)
# MAGIC WHERE t.is_comparable AND NOT t.is_excluded AND t.yr = 2026 AND t.in_yoy_window
# MAGIC GROUP BY t.hour, t.day_type
# MAGIC ORDER BY t.day_type, t.hour

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Typical opening / closing hour per store (median over 2026 days)
# MAGIC WITH s AS (
# MAGIC   SELECT store, day_type,
# MAGIC          percentile_approx(first_hour, 0.5) AS typical_first_hour,
# MAGIC          percentile_approx(last_hour, 0.5)  AS typical_last_hour
# MAGIC   FROM store_day
# MAGIC   WHERE yr = 2026 AND NOT is_excluded AND tickets > 20
# MAGIC   GROUP BY store, day_type)
# MAGIC SELECT day_type, typical_first_hour, typical_last_hour, COUNT(*) AS stores
# MAGIC FROM s GROUP BY ALL ORDER BY day_type, stores DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## A4 - What happened to the 2025 discounts?
# MAGIC **Question:** Many more 2025 tickets had a discount than 2026 tickets (except Tuesday). What were those discounts, and did stores that lost them lose more traffic?
# MAGIC **Why:** The PDF says "they removed discounts and traffic fell". That is correlation. If the 2025 discounts were mostly a fixed 10% (senior / military / employee) and the stores that lost more of them lost more traffic, the story gets much stronger. If they were mostly 100% (free meals / comps), they are not a customer promo at all.
# MAGIC **How to read:** A4a = mix of 2025 discount types. A4b = which hours the 10% tickets happen (seniors tend to skew to morning / early lunch). A4c = store-level test.
# MAGIC **Changes our mind:** if the correlation in A4c is close to 0, we say "discounts dropped and traffic dropped" but not "because".

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A4a: 2025 vs 2026 discount mix (share of tickets)
# MAGIC SELECT yr,
# MAGIC        COUNT(*) AS tickets,
# MAGIC        ROUND(AVG(has_any_discount) * 100, 2)    AS pct_any_discount,
# MAGIC        ROUND(AVG(has_10pct_discount) * 100, 2)  AS pct_10pct,
# MAGIC        ROUND(AVG(has_100pct_discount) * 100, 2) AS pct_100pct_free,
# MAGIC        ROUND(AVG(CASE WHEN has_any_discount = 1 AND has_10pct_discount = 0 AND has_100pct_discount = 0 THEN 1 ELSE 0 END) * 100, 2) AS pct_other_discount,
# MAGIC        ROUND(AVG(has_promo_line) * 100, 2)      AS pct_promo_line
# MAGIC FROM tickets
# MAGIC WHERE is_comparable AND NOT is_excluded AND in_yoy_window
# MAGIC GROUP BY yr ORDER BY yr

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A4b: profile of 2025 tickets with a 10% discount vs the rest
# MAGIC SELECT CASE WHEN has_10pct_discount = 1 THEN '10pct discount'
# MAGIC             WHEN has_100pct_discount = 1 THEN '100pct free'
# MAGIC             ELSE 'no discount' END AS ticket_type,
# MAGIC        daypart,
# MAGIC        COUNT(*) AS tickets,
# MAGIC        ROUND(AVG(net_sales), 2) AS avg_ticket,
# MAGIC        ROUND(AVG(est_people), 2) AS avg_est_people
# MAGIC FROM tickets
# MAGIC WHERE yr = 2025 AND is_comparable AND NOT is_excluded
# MAGIC GROUP BY ALL ORDER BY ticket_type, daypart

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A4c: did stores that lost more discounts lose more traffic?
# MAGIC WITH s AS (
# MAGIC   SELECT store,
# MAGIC     COUNT(CASE WHEN yr = 2025 THEN 1 END)                                    AS t25,
# MAGIC     COUNT(CASE WHEN yr = 2026 THEN 1 END)                                    AS t26,
# MAGIC     AVG(CASE WHEN yr = 2025 THEN has_10pct_discount END)                     AS share10_25,
# MAGIC     AVG(CASE WHEN yr = 2025 THEN has_any_discount END) - AVG(CASE WHEN yr = 2026 THEN has_any_discount END) AS discount_drop
# MAGIC   FROM tickets
# MAGIC   WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr IN (2025, 2026)
# MAGIC   GROUP BY store),
# MAGIC d AS (
# MAGIC   SELECT store, yr, COUNT(*) AS days FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr IN (2025, 2026) GROUP BY ALL),
# MAGIC x AS (
# MAGIC   SELECT s.*, (s.t26 / d26.days) / (s.t25 / d25.days) - 1 AS traffic_change
# MAGIC   FROM s
# MAGIC   JOIN d d25 ON s.store = d25.store AND d25.yr = 2025
# MAGIC   JOIN d d26 ON s.store = d26.store AND d26.yr = 2026),
# MAGIC g AS (SELECT x.*, ntile(3) OVER (ORDER BY discount_drop) AS discount_drop_tercile FROM x)
# MAGIC SELECT discount_drop_tercile,
# MAGIC        COUNT(*) AS stores,
# MAGIC        ROUND(AVG(discount_drop) * 100, 1)   AS avg_discount_drop_pts,
# MAGIC        ROUND(AVG(share10_25) * 100, 1)      AS avg_share_10pct_2025,
# MAGIC        ROUND(AVG(traffic_change) * 100, 1)  AS avg_traffic_change_pct,
# MAGIC        ROUND(MAX(corr_all), 3)              AS corr_drop_vs_traffic_all_stores
# MAGIC FROM (SELECT g.*, corr(discount_drop, traffic_change) OVER () AS corr_all FROM g)
# MAGIC GROUP BY discount_drop_tercile ORDER BY discount_drop_tercile

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A4d: what the 2026 promo lines are (top POS codes)
# MAGIC SELECT pos_code,
# MAGIC        COUNT(DISTINCT ticket_key)      AS tickets,
# MAGIC        ROUND(-SUM(line_amount), 0)     AS discount_usd,
# MAGIC        MIN(business_date)              AS first_day,
# MAGIC        MAX(business_date)              AS last_day
# MAGIC FROM lines
# MAGIC WHERE line_type = 'promotion'
# MAGIC GROUP BY pos_code ORDER BY tickets DESC LIMIT 30

# COMMAND ----------

# MAGIC %md
# MAGIC ## A5 - Price elasticity, month by month
# MAGIC **Question:** Which items lose volume when their price goes up, and which do not?
# MAGIC **Why:** v3 used one pair of periods (Jul-Sep 2025 vs 2026). Using every month is more robust. Rule for the proposal: **discount elastic items** (a discount moves volume), **do not discount inelastic items** (it is a gift to people who would buy anyway, e.g. the Muchaco 2x1).
# MAGIC **How to read:** `elasticity` = % change in units per 1% change in price. Below -1 = sensitive. Between -1 and 0 = holds. Positive = grew despite the price (usually pushed by something else, e.g. Taco Tuesday). Trust it only when `price_range_pct` > 5 and `r2` is not tiny.
# MAGIC Units are normalized per 1,000 tickets, so the fall in traffic does not look like a price effect.
# MAGIC **Months excluded:** Jan 2025 (partial), Dec 2025 (gap), Jan 2026 (storm).
# MAGIC **Changes our mind:** if combos also show elasticity below -1, the "combos hold" argument disappears.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE item_elasticity AS
# MAGIC WITH comp AS (SELECT DISTINCT store FROM tickets WHERE is_comparable),
# MAGIC tk AS (
# MAGIC   SELECT month_start, COUNT(*) AS n_tickets FROM tickets
# MAGIC   WHERE is_comparable AND NOT is_excluded GROUP BY month_start),
# MAGIC it AS (
# MAGIC   SELECT l.menu_item, d.category, date_trunc('MONTH', l.business_date) AS month_start,
# MAGIC          SUM(l.quantity) AS units, SUM(l.line_amount) / SUM(l.quantity) AS paid_price
# MAGIC   FROM lines l
# MAGIC   JOIN dim_item d USING (menu_item)
# MAGIC   JOIN comp USING (store)
# MAGIC   WHERE l.line_type = 'paid_item' AND l.quantity > 0
# MAGIC     AND l.business_date >= DATE'2025-02-01'
# MAGIC     AND date_trunc('MONTH', l.business_date) NOT IN (DATE'2025-12-01', DATE'2026-01-01')
# MAGIC   GROUP BY ALL),
# MAGIC m AS (SELECT it.*, it.units * 1000 / tk.n_tickets AS units_per_1000 FROM it JOIN tk USING (month_start))
# MAGIC SELECT menu_item, category,
# MAGIC        COUNT(*)                                                    AS months,
# MAGIC        SUM(units)                                                  AS units,
# MAGIC        ROUND(MIN(paid_price), 2)                                   AS min_price,
# MAGIC        ROUND(MAX(paid_price), 2)                                   AS max_price,
# MAGIC        ROUND((MAX(paid_price) / MIN(paid_price) - 1) * 100, 0)     AS price_range_pct,
# MAGIC        ROUND(regr_slope(ln(units_per_1000), ln(paid_price)), 2)    AS elasticity,
# MAGIC        ROUND(regr_r2(ln(units_per_1000), ln(paid_price)), 2)       AS r2,
# MAGIC        CASE WHEN (MAX(paid_price) / MIN(paid_price) - 1) < 0.05 THEN 'price barely moved'
# MAGIC             WHEN regr_slope(ln(units_per_1000), ln(paid_price)) < -1 THEN 'sensitive: good to discount'
# MAGIC             WHEN regr_slope(ln(units_per_1000), ln(paid_price)) <= 0 THEN 'holds: do not discount'
# MAGIC             ELSE 'grew despite price (check other driver)' END    AS reading
# MAGIC FROM m
# MAGIC WHERE paid_price > 0
# MAGIC GROUP BY menu_item, category
# MAGIC HAVING COUNT(*) >= 12;
# MAGIC
# MAGIC SELECT * FROM item_elasticity ORDER BY units DESC LIMIT 60;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A5b: by category - units per 1,000 tickets and average paid price per month.
# MAGIC -- Tests the PDF claim "combos are the only thing that grows when price goes up".
# MAGIC WITH comp AS (SELECT DISTINCT store FROM tickets WHERE is_comparable),
# MAGIC tk AS (SELECT month_start, COUNT(*) AS n_tickets FROM tickets WHERE is_comparable AND NOT is_excluded GROUP BY month_start),
# MAGIC c AS (
# MAGIC   SELECT d.category, date_trunc('MONTH', l.business_date) AS month_start,
# MAGIC          SUM(l.quantity) AS units, SUM(l.line_amount) / SUM(l.quantity) AS avg_paid_price
# MAGIC   FROM lines l
# MAGIC   JOIN dim_item d USING (menu_item)
# MAGIC   JOIN comp USING (store)
# MAGIC   WHERE l.line_type = 'paid_item' AND l.business_date >= DATE'2025-02-01'
# MAGIC     AND date_trunc('MONTH', l.business_date) NOT IN (DATE'2025-12-01', DATE'2026-01-01')
# MAGIC   GROUP BY ALL)
# MAGIC SELECT c.category, c.month_start,
# MAGIC        ROUND(c.units * 1000 / tk.n_tickets, 1) AS units_per_1000_tickets,
# MAGIC        ROUND(c.avg_paid_price, 2)               AS avg_paid_price
# MAGIC FROM c JOIN tk USING (month_start)
# MAGIC ORDER BY c.category, c.month_start

# COMMAND ----------

# MAGIC %md
# MAGIC ## A6 - The July 2026 price jump
# MAGIC **Question:** After the July 2026 price increase, did traffic fall faster than before?
# MAGIC **Why:** If the year-over-year gap widens right after the price jump, that is the strongest evidence that price is pushing customers away.
# MAGIC **How to read:** `yoy_tickets_pct` by week (2026 vs same week 2025) next to the weekly paid price. Look for a step down after the price step up.
# MAGIC **Changes our mind:** if the YoY line is flat across July.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH w AS (
# MAGIC   SELECT yr, weekofyear(business_date) AS wk, SUM(tickets) / COUNT(*) AS tps
# MAGIC   FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded AND yr IN (2025, 2026) AND weekofyear(business_date) BETWEEN 6 AND 39
# MAGIC   GROUP BY ALL),
# MAGIC p AS (
# MAGIC   SELECT weekofyear(business_date) AS wk,
# MAGIC     ROUND(SUM(CASE WHEN menu_item = 'Party Taco' THEN line_amount END) /
# MAGIC           SUM(CASE WHEN menu_item = 'Party Taco' THEN quantity END), 2) AS party_taco_price,
# MAGIC     ROUND(SUM(CASE WHEN menu_item = 'Beef Muchaco' THEN line_amount END) /
# MAGIC           SUM(CASE WHEN menu_item = 'Beef Muchaco' THEN quantity END), 2)    AS muchaco_price
# MAGIC   FROM lines
# MAGIC   WHERE line_type = 'paid_item' AND year(business_date) = 2026
# MAGIC   GROUP BY ALL)
# MAGIC SELECT a.wk,
# MAGIC        ROUND(a.tps, 1) AS tickets_2025, ROUND(b.tps, 1) AS tickets_2026,
# MAGIC        ROUND((b.tps / a.tps - 1) * 100, 1) AS yoy_tickets_pct,
# MAGIC        p.party_taco_price, p.muchaco_price
# MAGIC FROM w a JOIN w b ON a.wk = b.wk AND a.yr = 2025 AND b.yr = 2026
# MAGIC LEFT JOIN p ON p.wk = a.wk
# MAGIC ORDER BY a.wk

# COMMAND ----------

# MAGIC %md
# MAGIC ## A7 - Promo scorecard inputs
# MAGIC ### A7a - Day index: does the promo day gain vs its neighbours?
# MAGIC **Question:** Did Tuesday improve vs Wednesday-Thursday after Taco Tuesday? Did Monday improve after Muchaco Monday (Jun 2026)?
# MAGIC **Why:** Comparing the promo day with nearby days of the same month removes seasonality (difference-in-differences). It answers "was it the promo or the season?".
# MAGIC **How to read:** `tue_index` = Tuesday traffic / average of Wed-Thu. If it is higher in 2026 than in the same month of 2025, Taco Tuesday is adding traffic. Same with `mon_index` before vs after June 2026.
# MAGIC **Note:** Taco Tuesday partly existed in Sep-Dec 2025, so Feb-Aug 2025 is the clean "without" period.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE promo_day_index AS
# MAGIC WITH m AS (
# MAGIC   SELECT yr, mo, dow, SUM(tickets) / COUNT(*) AS tps
# MAGIC   FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded AND dow <= 5
# MAGIC   GROUP BY ALL)
# MAGIC SELECT yr, mo,
# MAGIC   ROUND(MAX(CASE WHEN dow = 1 THEN tps END) / ((MAX(CASE WHEN dow = 3 THEN tps END) + MAX(CASE WHEN dow = 4 THEN tps END)) / 2), 3) AS mon_index,
# MAGIC   ROUND(MAX(CASE WHEN dow = 2 THEN tps END) / ((MAX(CASE WHEN dow = 3 THEN tps END) + MAX(CASE WHEN dow = 4 THEN tps END)) / 2), 3) AS tue_index,
# MAGIC   ROUND(MAX(CASE WHEN dow = 5 THEN tps END) / ((MAX(CASE WHEN dow = 3 THEN tps END) + MAX(CASE WHEN dow = 4 THEN tps END)) / 2), 3) AS fri_index
# MAGIC FROM m GROUP BY yr, mo;
# MAGIC
# MAGIC SELECT * FROM promo_day_index ORDER BY yr, mo;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A7a summary: lift estimates (difference-in-differences). Saved as promo_lift (used by A8, 03 and ml/04).
# MAGIC CREATE OR REPLACE TABLE promo_lift AS
# MAGIC WITH i AS (SELECT * FROM promo_day_index)
# MAGIC SELECT
# MAGIC   'Taco Tuesday' AS promo,
# MAGIC   ROUND(AVG(CASE WHEN yr = 2025 AND mo BETWEEN 2 AND 8 THEN tue_index END), 3) AS index_without,
# MAGIC   ROUND(AVG(CASE WHEN yr = 2026 AND mo BETWEEN 2 AND 8 THEN tue_index END), 3) AS index_with,
# MAGIC   ROUND((AVG(CASE WHEN yr = 2026 AND mo BETWEEN 2 AND 8 THEN tue_index END) /
# MAGIC          AVG(CASE WHEN yr = 2025 AND mo BETWEEN 2 AND 8 THEN tue_index END) - 1) * 100, 1) AS est_traffic_lift_pct
# MAGIC FROM i
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'Muchaco Monday',
# MAGIC   ROUND(AVG(CASE WHEN yr = 2026 AND mo BETWEEN 2 AND 5 THEN mon_index END), 3),
# MAGIC   ROUND(AVG(CASE WHEN yr = 2026 AND mo BETWEEN 6 AND 9 THEN mon_index END), 3),
# MAGIC   ROUND(((AVG(CASE WHEN yr = 2026 AND mo BETWEEN 6 AND 9 THEN mon_index END) / AVG(CASE WHEN yr = 2026 AND mo BETWEEN 2 AND 5 THEN mon_index END))
# MAGIC        - (AVG(CASE WHEN yr = 2025 AND mo BETWEEN 6 AND 9 THEN mon_index END) / AVG(CASE WHEN yr = 2025 AND mo BETWEEN 2 AND 5 THEN mon_index END))) * 100, 1)
# MAGIC FROM i;
# MAGIC
# MAGIC SELECT * FROM promo_lift;

# COMMAND ----------

# MAGIC %md
# MAGIC ### A7b - What a promo ticket looks like
# MAGIC **Question:** Do promo tickets buy less (smaller ticket, fewer drinks)?
# MAGIC **Why:** Supports "the promos bring deal hunters" and the fix "add a drink / side to the promo to lift the ticket".
# MAGIC **How to read:** compare each promo row with "No promo, same day" (same weekday, so the comparison is fair).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE promo_metrics AS
# MAGIC WITH b AS (
# MAGIC   SELECT *,
# MAGIC     CASE WHEN promo_taco_tuesday = 1   THEN 'Taco Tuesday'
# MAGIC          WHEN promo_muchaco_monday = 1 THEN 'Muchaco Monday'
# MAGIC          WHEN promo_free_taco = 1      THEN 'Free taco coupon'
# MAGIC          WHEN promo_app_muchaco = 1    THEN 'App free Muchaco'
# MAGIC          WHEN promo_sep15_unknown = 1  THEN 'Sep 15 one-day promo'
# MAGIC          WHEN has_any_discount = 1     THEN 'Other discount'
# MAGIC          ELSE 'No promo' END AS promo
# MAGIC   FROM tickets
# MAGIC   WHERE yr = 2026 AND NOT is_excluded),
# MAGIC day_ref AS (  -- same-weekday tickets without promo, as the fair comparison
# MAGIC   SELECT dow, AVG(net_sales) AS ref_ticket, AVG(CASE WHEN drinks > 0 THEN 1 ELSE 0 END) AS ref_drink
# MAGIC   FROM b WHERE promo = 'No promo' GROUP BY dow),
# MAGIC p AS (
# MAGIC   SELECT promo, dow, COUNT(*) AS tickets, SUM(net_sales) AS sales, SUM(discount_usd) AS discount_usd,
# MAGIC          AVG(net_sales) AS avg_ticket, AVG(units) AS avg_units,
# MAGIC          AVG(CASE WHEN drinks > 0 THEN 1 ELSE 0 END) AS pct_drink,
# MAGIC          AVG(CASE WHEN sides > 0 THEN 1 ELSE 0 END) AS pct_side,
# MAGIC          AVG(CASE WHEN desserts > 0 THEN 1 ELSE 0 END) AS pct_dessert,
# MAGIC          AVG(est_people) AS avg_est_people
# MAGIC   FROM b GROUP BY promo, dow)
# MAGIC SELECT p.promo,
# MAGIC        SUM(p.tickets)                                            AS tickets_2026,
# MAGIC        ROUND(SUM(p.discount_usd), 0)                             AS discount_usd_2026,
# MAGIC        ROUND(SUM(p.discount_usd) / SUM(p.tickets), 2)            AS discount_per_ticket,
# MAGIC        ROUND(SUM(p.sales) / SUM(p.tickets), 2)                   AS avg_ticket,
# MAGIC        ROUND(SUM(r.ref_ticket * p.tickets) / SUM(p.tickets), 2)  AS no_promo_same_day_ticket,
# MAGIC        ROUND(SUM(p.pct_drink * p.tickets) / SUM(p.tickets) * 100, 1)  AS pct_with_drink,
# MAGIC        ROUND(SUM(r.ref_drink * p.tickets) / SUM(p.tickets) * 100, 1)  AS no_promo_pct_with_drink,
# MAGIC        ROUND(SUM(p.pct_side * p.tickets) / SUM(p.tickets) * 100, 1)   AS pct_with_side,
# MAGIC        ROUND(SUM(p.pct_dessert * p.tickets) / SUM(p.tickets) * 100, 1) AS pct_with_dessert,
# MAGIC        ROUND(SUM(p.avg_units * p.tickets) / SUM(p.tickets), 2)   AS avg_units,
# MAGIC        ROUND(SUM(p.avg_est_people * p.tickets) / SUM(p.tickets), 2) AS avg_est_people
# MAGIC FROM p JOIN day_ref r USING (dow)
# MAGIC GROUP BY p.promo;
# MAGIC
# MAGIC SELECT * FROM promo_metrics ORDER BY tickets_2026 DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### A7c - Free delivery over $20: did anyone stretch to $20?
# MAGIC **How to read:** if the threshold worked, there would be a bump just above $20 and a dip just below. Flat = no effect -> eliminate or replace with a delivery bundle.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT FLOOR(net_sales) AS ticket_usd_bucket, COUNT(*) AS online_tickets
# MAGIC FROM tickets
# MAGIC WHERE channel = 'Online/Delivery' AND new_pos AND NOT is_excluded AND net_sales BETWEEN 10 AND 30
# MAGIC GROUP BY ALL ORDER BY ticket_usd_bucket

# COMMAND ----------

# MAGIC %md
# MAGIC ### A7d - Event index: any day vs its own baseline
# MAGIC **Question:** How much did a specific day (free-taco spike, Sep 15 promo, Cinco de Mayo) beat a normal day?
# MAGIC **How to read:** `traffic_index` = that day's tickets per store / average of the same weekday in the 4 weeks before and after (excluding the day). 1.10 = +10%.
# MAGIC The `day_index` table is built in `00_setup_shared` (Step 7b) so Pao can use it too.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Top free-taco days and their traffic index
# MAGIC SELECT * FROM day_index ORDER BY free_taco_tickets DESC LIMIT 20

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sep 15 2026 one-day promo and Cinco de Mayo
# MAGIC SELECT * FROM day_index
# MAGIC WHERE business_date IN (DATE'2026-09-15', DATE'2026-05-05', DATE'2025-05-05')

# COMMAND ----------

# MAGIC %md
# MAGIC ## A8 - Day-shift simulation: where should each promo live?
# MAGIC **Question:** If we ran a Taco-Tuesday-like promo on another day, where would it earn the most?
# MAGIC **Why:** This is the "move this promo to that day" argument, in dollars. It uses what we *observed* on Tuesday (lift, redemption, discount per ticket) and applies it to each day's own traffic and ticket.
# MAGIC **Model (per store, per day):**
# MAGIC - new tickets = base tickets x lift
# MAGIC - margin from new tickets = new tickets x promo ticket x (1 - food cost)
# MAGIC - cost = discount given to customers who would have come anyway = (redemptions - new tickets) x discount per redemption (full discount, it is lost revenue)
# MAGIC - promo ticket on each day = that day's no-promo ticket x (Taco Tuesday ticket / Tuesday no-promo ticket)
# MAGIC
# MAGIC **Parameters are read from `promo_lift` (A7a) and `promo_metrics` (A7b)**, so they update on every run. Only the food cost is an assumption. Scenarios 0.5x / 1x / 1.5x the observed lift.
# MAGIC **Changes our mind:** if the weekend does not beat Monday even at 1.5x.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE promo_day_simulation AS
# MAGIC WITH params AS (
# MAGIC   SELECT
# MAGIC     (SELECT est_traffic_lift_pct / 100 FROM promo_lift WHERE promo = 'Taco Tuesday') AS observed_lift,
# MAGIC     (SELECT SUM(taco_tuesday_tickets) / SUM(tickets) FROM store_day
# MAGIC       WHERE yr = 2026 AND dow = 2 AND is_comparable AND NOT is_excluded AND in_yoy_window)  AS redemption_rate,
# MAGIC     (SELECT discount_per_ticket FROM promo_metrics WHERE promo = 'Taco Tuesday')         AS discount_per_redemption,
# MAGIC     (SELECT avg_ticket / no_promo_same_day_ticket FROM promo_metrics WHERE promo = 'Taco Tuesday') AS promo_ticket_ratio,
# MAGIC     0.30 AS food_cost),  -- assumption
# MAGIC base AS (
# MAGIC   SELECT dow, dow_name, SUM(tickets) / COUNT(*) AS base_tps,
# MAGIC          SUM(sales) / SUM(tickets) AS avg_ticket
# MAGIC   FROM store_day
# MAGIC   WHERE yr = 2026 AND is_comparable AND NOT is_excluded AND in_yoy_window
# MAGIC   GROUP BY dow, dow_name),
# MAGIC sc AS (SELECT * FROM VALUES ('conservative', 0.5), ('base', 1.0), ('optimistic', 1.5) AS s(scenario, mult)),
# MAGIC calc AS (
# MAGIC   SELECT b.dow, b.dow_name, sc.scenario, b.base_tps, b.avg_ticket,
# MAGIC     b.base_tps * p.observed_lift * sc.mult AS new_tickets,
# MAGIC     -- margin earned on the new (incremental) tickets, already net of their discount
# MAGIC     b.base_tps * p.observed_lift * sc.mult * b.avg_ticket * p.promo_ticket_ratio * (1 - p.food_cost) AS margin_new,
# MAGIC     -- discount given to customers who would have come anyway (full discount = lost revenue)
# MAGIC     GREATEST(b.base_tps * p.redemption_rate - b.base_tps * p.observed_lift * sc.mult, 0) * p.discount_per_redemption AS cost_existing
# MAGIC   FROM base b CROSS JOIN params p CROSS JOIN sc)
# MAGIC SELECT dow, dow_name, scenario,
# MAGIC        ROUND(base_tps, 1)                         AS base_tickets,
# MAGIC        ROUND(avg_ticket, 2)                       AS avg_ticket,
# MAGIC        ROUND(new_tickets, 1)                      AS new_tickets,
# MAGIC        ROUND(margin_new - cost_existing, 1)       AS net_margin_per_store_day,
# MAGIC        ROUND((margin_new - cost_existing) * 52, 0) AS net_margin_per_store_year
# MAGIC FROM calc;
# MAGIC
# MAGIC SELECT * FROM promo_day_simulation
# MAGIC WHERE scenario = 'base' ORDER BY net_margin_per_store_day DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC **Important when presenting A8:** this is a simple model with assumptions (food cost 30%, every new ticket uses the promo). Use this formula and say "estimated". Present the range (conservative - optimistic), never one number alone.
# MAGIC
# MAGIC ## Hand-off to notebook 03
# MAGIC Tables created here: `hole_map`, `item_elasticity`, `promo_day_index`, `promo_lift`, `promo_metrics`, `promo_day_simulation`.
