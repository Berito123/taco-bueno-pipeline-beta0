# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Final scorecard, occasion matrix and impact (Berenice + Pao, together)
# MAGIC
# MAGIC Run after `01_traffic_price_promos` and `02_occasions`. This notebook joins both halves into the tables that feed the slides, the video and the dashboard:
# MAGIC
# MAGIC | Table | Used in |
# MAGIC |---|---|
# MAGIC | `deck_numbers` | One list of the numbers we say out loud (no contradictions) |
# MAGIC | `promo_scorecard` | The "maximize / transform / eliminate" stamps |
# MAGIC | `occasion_matrix` | Pedro's matrix: occasion - time - motivator - data point - promo - price - channel |
# MAGIC | `promo_calendar` | Day x daypart grid: where each promo goes vs where the hole is |
# MAGIC | `impact_estimate` | Estimated $ impact per new promo (range, not one number) |
# MAGIC
# MAGIC **The rows with verdicts and proposals are a DRAFT.** Each one says what result would confirm it. Change them after you look at your results.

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
# MAGIC ## C1 - Numbers for the deck
# MAGIC Every number we present comes from here. If a slide shows a number that is not in this table, it does not go in the slide.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE deck_numbers AS
# MAGIC WITH y AS (
# MAGIC   SELECT yr, SUM(tickets) / COUNT(*) AS tps, SUM(sales) / SUM(tickets) AS avg_ticket, SUM(sales) / COUNT(*) AS sps
# MAGIC   FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr IN (2025, 2026) GROUP BY yr),
# MAGIC dt AS (
# MAGIC   SELECT day_type, SUM(tickets) / COUNT(*) AS tps, SUM(sales) / SUM(tickets) AS avg_ticket
# MAGIC   FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr = 2026 GROUP BY day_type),
# MAGIC ch AS (
# MAGIC   SELECT AVG(CASE WHEN channel = 'Online/Delivery' THEN 1 ELSE 0 END) AS online_share,
# MAGIC          AVG(CASE WHEN channel = 'Online/Delivery' THEN net_sales END)  AS online_ticket,
# MAGIC          AVG(CASE WHEN channel <> 'Online/Delivery' THEN net_sales END) AS other_ticket
# MAGIC   FROM tickets
# MAGIC   WHERE yr = 2026 AND in_yoy_window AND is_comparable AND NOT is_excluded),
# MAGIC pm AS (SELECT * FROM promo_metrics),
# MAGIC sp AS (SELECT profile, COUNT(*) AS stores FROM store_profiles GROUP BY profile)
# MAGIC SELECT * FROM (
# MAGIC   SELECT 1 AS ord, 'Tickets per store per day, Feb-Sep 2025' AS metric, ROUND(MAX(CASE WHEN yr = 2025 THEN tps END), 1) AS value, '01 A1' AS source FROM y
# MAGIC   UNION ALL SELECT 2, 'Tickets per store per day, Feb-Sep 2026', ROUND(MAX(CASE WHEN yr = 2026 THEN tps END), 1), '01 A1' FROM y
# MAGIC   UNION ALL SELECT 3, 'Traffic change 2026 vs 2025 (%)', ROUND((MAX(CASE WHEN yr = 2026 THEN tps END) / MAX(CASE WHEN yr = 2025 THEN tps END) - 1) * 100, 1), '01 A1' FROM y
# MAGIC   UNION ALL SELECT 4, 'Average ticket 2025 (USD)', ROUND(MAX(CASE WHEN yr = 2025 THEN avg_ticket END), 2), '01 A1' FROM y
# MAGIC   UNION ALL SELECT 5, 'Average ticket 2026 (USD)', ROUND(MAX(CASE WHEN yr = 2026 THEN avg_ticket END), 2), '01 A1' FROM y
# MAGIC   UNION ALL SELECT 6, 'Sales per store change 2026 vs 2025 (%)', ROUND((MAX(CASE WHEN yr = 2026 THEN sps END) / MAX(CASE WHEN yr = 2025 THEN sps END) - 1) * 100, 1), '01 A1' FROM y
# MAGIC   UNION ALL SELECT 7, 'Weekend traffic vs weekday, 2026 (%)', ROUND((MAX(CASE WHEN day_type = 'weekend' THEN tps END) / MAX(CASE WHEN day_type = 'weekday' THEN tps END) - 1) * 100, 1), '00 store_day' FROM dt
# MAGIC   UNION ALL SELECT 8, 'Weekend average ticket 2026 (USD)', ROUND(MAX(CASE WHEN day_type = 'weekend' THEN avg_ticket END), 2), '00 store_day' FROM dt
# MAGIC   UNION ALL SELECT 9, 'Online/Delivery share of tickets 2026 (%)', ROUND(online_share * 100, 1), '02 B4a' FROM ch
# MAGIC   UNION ALL SELECT 10, 'Online/Delivery average ticket 2026 (USD)', ROUND(online_ticket, 2), '02 B4a' FROM ch
# MAGIC   UNION ALL SELECT 11, 'Other channels average ticket 2026 (USD)', ROUND(other_ticket, 2), '02 B4a' FROM ch
# MAGIC   UNION ALL SELECT 12, 'Taco Tuesday ticket (USD)', MAX(avg_ticket), '01 A7b' FROM pm WHERE promo = 'Taco Tuesday'
# MAGIC   UNION ALL SELECT 13, 'Same-day no-promo ticket for Taco Tuesday (USD)', MAX(no_promo_same_day_ticket), '01 A7b' FROM pm WHERE promo = 'Taco Tuesday'
# MAGIC   UNION ALL SELECT 14, 'Muchaco Monday ticket (USD)', MAX(avg_ticket), '01 A7b' FROM pm WHERE promo = 'Muchaco Monday'
# MAGIC   UNION ALL SELECT 15, 'Stores with weekday / office profile', MAX(stores), '02 B8' FROM sp WHERE profile = '1_Weekday / office'
# MAGIC   UNION ALL SELECT 16, 'Stores with balanced profile', MAX(stores), '02 B8' FROM sp WHERE profile = '2_Balanced'
# MAGIC );
# MAGIC
# MAGIC SELECT metric, value, source FROM deck_numbers ORDER BY ord;

# COMMAND ----------

# MAGIC %md
# MAGIC ## C2 - Promo scorecard (the stamps)
# MAGIC Joins the measured promo metrics (01 A7b) with the lift estimates (01 A7a) and a verdict.
# MAGIC `est_traffic_lift_pct` comes from `promo_lift` (01 A7a). The verdicts below are a draft based on the findings so far; the column `confirm_if` says what must be true to keep them.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE promo_scorecard AS
# MAGIC WITH v AS (
# MAGIC   SELECT * FROM VALUES
# MAGIC   ('Taco Tuesday', 'MAXIMIZE',
# MAGIC    'Adds visits on Tuesday and protects the day in every daypart. Add an optional drink + side bundle to lift the small ticket.',
# MAGIC    'Lift > 0 in promo_lift (and its bootstrap interval in ml_bootstrap_ci excludes 0), promo ticket and drink share below the same-day no-promo ticket'),
# MAGIC   ('Muchaco Monday', 'TRANSFORM',
# MAGIC    'Monday effect is noisy and a Muchaco BOGO code appears before June. Most expensive promo per use. Turn it into a weekday lunch bundle deal.',
# MAGIC    'Monday index in promo_lift, interval in ml_bootstrap_ci includes 0'),
# MAGIC   ('Free taco coupon', 'TRANSFORM',
# MAGIC    'Small effect on most days, one spike the day after an NFL Sunday. Tie it to Cowboys game days and the app.',
# MAGIC    '02 B7c: spikes follow Cowboys wins'),
# MAGIC   ('Free delivery over 20 USD', 'ELIMINATE',
# MAGIC    'No real bump at 20 USD in the ticket histogram. Replace it with an evening delivery bundle for 2.',
# MAGIC    '01 A7c histogram'),
# MAGIC   ('App free Muchaco', 'KEEP AND MEASURE',
# MAGIC    'Loyalty reward. Keep, but track repeat visits once loyalty IDs are available.',
# MAGIC    'Volume is meaningful in promo_metrics'),
# MAGIC   ('2025 fixed 10% discount', 'ASK SS&BI',
# MAGIC    'Common in 2025 and almost gone in 2026, but store by store not linked to the traffic loss.',
# MAGIC    '01 A4c correlation, answer from SS&BI on what the 10% discount was'),
# MAGIC   ('Weekend family box (new)', 'NEW',
# MAGIC    'The weekend lost the most visits and has no promo. Families are a small share of visits but a larger share of sales. Pilot in balanced stores.',
# MAGIC    '02 B5c value per dollar, pilot vs control stores (ml_pilot_assignment)'),
# MAGIC   ('Evening delivery bundle for 2 (new)', 'NEW',
# MAGIC    'Delivery tickets are larger than average and delivery share peaks at dinner. A bundle for 2 with no leftovers.',
# MAGIC    '02 B4b/B4c: share of 2-person evening delivery orders'),
# MAGIC   ('Lunch bundle deal (new)', 'NEW',
# MAGIC    'Solo weekday lunch is a large occasion with a small ticket, and combos are its signature item.',
# MAGIC    '02 B2 signature items, pilot in weekday / office stores'),
# MAGIC   ('After-work deal (new)', 'NEW',
# MAGIC    'Weekday dinner is the biggest occasion by visits and sales, about half come alone, mostly by drive-thru. Do not run it on Tuesdays (Taco Tuesday already covers that evening).',
# MAGIC    '02 B6 hourly profile')
# MAGIC   AS v(promo, verdict, action, confirm_if))
# MAGIC SELECT v.promo, v.verdict, pl.est_traffic_lift_pct,
# MAGIC        pm.tickets_2026, pm.discount_usd_2026, pm.discount_per_ticket,
# MAGIC        pm.avg_ticket, pm.no_promo_same_day_ticket,
# MAGIC        pm.pct_with_drink, pm.no_promo_pct_with_drink,
# MAGIC        v.action, v.confirm_if
# MAGIC FROM v
# MAGIC LEFT JOIN promo_metrics pm ON pm.promo = v.promo
# MAGIC LEFT JOIN promo_lift pl ON pl.promo = v.promo;
# MAGIC
# MAGIC
# MAGIC SELECT * FROM promo_scorecard;

# COMMAND ----------

# MAGIC %md
# MAGIC ## C3 - Occasion matrix (Pedro's slide)
# MAGIC Text columns are a draft for you to edit (they are the words that go in the slide and in the video). The `data_point` column is built automatically from `occasion_summary`, so the number under each occasion is always the real one.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE occasion_matrix AS
# MAGIC WITH m AS (
# MAGIC   SELECT * FROM VALUES
# MAGIC   ('0_Morning on-the-go',           'Opening to 12 (local)', 'Early lunch, quick',                       'No promo (already busy at noon)',          '-',   'Drive-thru'),
# MAGIC   ('1_Solo weekday lunch',          'Weekday 12-2 (local)',  'Fast and filling, eating alone',           'Lunch bundle deal (daypart promo)',        'TBD', 'Drive-thru'),
# MAGIC   ('2_Weekday lunch 2+ people',     'Weekday 12-2 (local)',  'Coworkers sharing, value',                 'Covered by the lunch bundle deal',         'TBD', 'Store'),
# MAGIC   ('3_Office delivery lunch',       'Weekday 12-2 (local)',  'Too small to deserve a promo',               'No promo, delivery moves to the evening',  '-',   'Online / Delivery'),
# MAGIC   ('4_Afternoon snack',             '3-5 pm (local)',        'Small and cheap craving',                  'Afternoon snack deal (daypart promo)',     'TBD', 'Drive-thru'),
# MAGIC   ('5_Weekend family / group',      'Sat-Sun',               'More value per dollar for the whole family', 'Weekend family box (weekend promo)',     'TBD', 'Store + delivery'),
# MAGIC   ('6_Weekday dinner / after work', 'Weekday 6-9 (local)',   'On the way home, open and fast',           'After-work deal (daypart promo) + evening delivery bundle for 2', 'TBD', 'Drive-thru + delivery'),
# MAGIC   ('7_Late night',                  'After 9 (local)',       'Late craving',                             'No promo (too small)',                     '-',   '-')
# MAGIC   AS v(occasion, time_window, motivator, proposed_promo, proposed_price, channel))
# MAGIC SELECT m.occasion, m.time_window, m.motivator,
# MAGIC        concat(s.pct_of_tickets, '% of visits, ', s.pct_of_sales, '% of sales, avg ticket $', s.avg_ticket,
# MAGIC               ', ', s.avg_est_people, ' est. people') AS data_point,
# MAGIC        m.proposed_promo, m.proposed_price, m.channel,
# MAGIC        s.tickets_per_store_week, s.pct_of_tickets, s.pct_of_sales, s.avg_ticket, s.sales_per_person,
# MAGIC        s.pct_drive_thru, s.pct_online
# MAGIC FROM m LEFT JOIN occasion_summary s USING (occasion);
# MAGIC
# MAGIC SELECT * FROM occasion_matrix ORDER BY occasion;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- C3b: signature items next to each occasion (pick the product photo for the slide / video)
# MAGIC SELECT occasion, concat_ws(', ', collect_list(menu_item)) AS top_signature_items
# MAGIC FROM (
# MAGIC   SELECT occasion, menu_item, row_number() OVER (PARTITION BY occasion ORDER BY index DESC) AS rk
# MAGIC   FROM occasion_items WHERE category IN ('main', 'combo', 'group', 'side'))
# MAGIC WHERE rk <= 3
# MAGIC GROUP BY occasion ORDER BY occasion

# COMMAND ----------

# MAGIC %md
# MAGIC ## C4 - Promo calendar: where each promo goes vs where the hole is
# MAGIC One row per day x daypart (daypart labels are POS time; local time is one hour later). `lost_tickets_per_store_week` comes from the hole map (01 A2). Edit `promo` with the final proposal. Good proposal = the biggest holes have a promo, and the strongest blocks do not get a discount.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE promo_calendar AS
# MAGIC WITH p AS (
# MAGIC   SELECT * FROM VALUES
# MAGIC   (1, '2_Lunch', 'Lunch bundle deal'),
# MAGIC   (1, '3_Afternoon', 'Afternoon snack deal'),
# MAGIC   (1, '4_Dinner', 'After-work deal'),
# MAGIC   (2, '2_Lunch', 'Lunch bundle deal'),
# MAGIC   (2, '3_Afternoon', 'Afternoon snack deal'),
# MAGIC   (3, '2_Lunch', 'Lunch bundle deal'),
# MAGIC   (3, '3_Afternoon', 'Afternoon snack deal'),
# MAGIC   (3, '4_Dinner', 'After-work deal'),
# MAGIC   (4, '2_Lunch', 'Lunch bundle deal'),
# MAGIC   (4, '3_Afternoon', 'Afternoon snack deal'),
# MAGIC   (4, '4_Dinner', 'After-work deal'),
# MAGIC   (5, '2_Lunch', 'Lunch bundle deal'),
# MAGIC   (5, '3_Afternoon', 'Afternoon snack deal'),
# MAGIC   (5, '4_Dinner', 'After-work deal'),
# MAGIC   (1, '4_Dinner', 'Evening delivery bundle'),
# MAGIC   (2, '4_Dinner', 'Evening delivery bundle'),
# MAGIC   (3, '4_Dinner', 'Evening delivery bundle'),
# MAGIC   (4, '4_Dinner', 'Evening delivery bundle'),
# MAGIC   (5, '4_Dinner', 'Evening delivery bundle'),
# MAGIC   (6, '4_Dinner', 'Evening delivery bundle'),
# MAGIC   (7, '4_Dinner', 'Evening delivery bundle'),
# MAGIC   (2, '2_Lunch', 'Taco Tuesday + drink bundle'),
# MAGIC   (2, '4_Dinner', 'Taco Tuesday + drink bundle'),
# MAGIC   (6, '2_Lunch', 'Weekend family box'),
# MAGIC   (6, '4_Dinner', 'Weekend family box'),
# MAGIC   (7, '2_Lunch', 'Weekend family box'),
# MAGIC   (7, '4_Dinner', 'Weekend family box')
# MAGIC   AS v(dow, daypart, promo)),
# MAGIC pa AS (SELECT dow, daypart, concat_ws(' + ', collect_list(promo)) AS promos FROM p GROUP BY dow, daypart)
# MAGIC SELECT h.dow, h.dow_name, h.daypart, h.tickets_2026, h.lost_tickets_per_store_week, h.tickets_change_pct,
# MAGIC        COALESCE(pa.promos, '-') AS proposed_promos
# MAGIC FROM hole_map h
# MAGIC LEFT JOIN pa USING (dow, daypart);
# MAGIC
# MAGIC SELECT * FROM promo_calendar ORDER BY dow, daypart;

# COMMAND ----------

# MAGIC %md
# MAGIC ## C5 - Impact estimate for the new promos
# MAGIC Same simple model as 01 A8, applied to each occasion's own size and ticket. **These are scenarios, not forecasts.** Lift assumptions are anchored on the one promo we could measure (Taco Tuesday, see `promo_lift`). Present the low-high range. Notebook `ml/04_ml_evidence` replaces the three fixed scenarios with a Monte Carlo distribution (`ml_impact_montecarlo`).
# MAGIC - new tickets per store per week = occasion tickets x lift
# MAGIC - margin from new tickets = new tickets x occasion ticket x ticket ratio x (1 - food cost)
# MAGIC - cost = discount on redemptions by customers who would have come anyway
# MAGIC - chain per year = per store per week x 52 x number of stores

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 1: inputs per promo (saved as impact_inputs, also read by ml/04 for the Monte Carlo simulation)
# MAGIC CREATE OR REPLACE TABLE impact_inputs AS
# MAGIC WITH a AS (
# MAGIC   SELECT * FROM VALUES
# MAGIC   -- promo,                       occasion,                     lift_low, lift_base, lift_high, redemption, discount_usd, ticket_ratio
# MAGIC   ('Weekend family box',          '5_Weekend family / group',   0.02, 0.04, 0.06, 0.15, 3.00, 0.90),
# MAGIC   ('Evening delivery bundle',     'X_Evening delivery',         0.03, 0.06, 0.10, 0.20, 3.00, 0.90),
# MAGIC   ('Lunch bundle deal',           '1_Solo weekday lunch',       0.01, 0.03, 0.05, 0.10, 1.00, 0.95),
# MAGIC   ('After-work deal',             '6_Weekday dinner / after work', 0.01, 0.03, 0.05, 0.10, 1.00, 0.95),
# MAGIC   ('Afternoon snack deal',        '4_Afternoon snack',          0.02, 0.04, 0.06, 0.20, 0.50, 0.95)
# MAGIC   AS v(promo, occasion, lift_low, lift_base, lift_high, redemption, discount_usd, ticket_ratio)),
# MAGIC st AS (SELECT COUNT(DISTINCT store) AS n_stores FROM store_day WHERE yr = 2026 AND NOT is_excluded),
# MAGIC sd AS (SELECT COUNT(*) AS store_days FROM store_day
# MAGIC        WHERE yr = 2026 AND in_yoy_window AND is_comparable AND NOT is_excluded),
# MAGIC occ AS (
# MAGIC   SELECT occasion, tickets_per_store_week, avg_ticket FROM occasion_summary
# MAGIC   UNION ALL
# MAGIC   -- evening delivery is not an occasion of its own: build it from the tickets (dinner daypart, online channel, all days)
# MAGIC   SELECT 'X_Evening delivery', COUNT(*) / MAX(sd.store_days) * 7, AVG(net_sales)
# MAGIC   FROM v_tickets_occasion CROSS JOIN sd
# MAGIC   WHERE channel = 'Online/Delivery' AND daypart = '4_Dinner'),
# MAGIC i AS (
# MAGIC   SELECT a.*, s.tickets_per_store_week AS base_tickets, s.avg_ticket, st.n_stores, 0.30 AS food_cost
# MAGIC   FROM a JOIN occ s USING (occasion) CROSS JOIN st)
# MAGIC SELECT * FROM i;
# MAGIC
# MAGIC -- Step 2: low / base / high scenarios
# MAGIC CREATE OR REPLACE TABLE impact_estimate AS
# MAGIC WITH sc AS (SELECT * FROM VALUES ('low'), ('base'), ('high') AS s(scenario)),
# MAGIC x AS (
# MAGIC   SELECT i.promo, i.occasion, sc.scenario, i.base_tickets, i.avg_ticket,
# MAGIC          CASE sc.scenario WHEN 'low' THEN i.lift_low WHEN 'base' THEN i.lift_base ELSE i.lift_high END AS lift,
# MAGIC          i.redemption, i.discount_usd, i.ticket_ratio, i.n_stores, i.food_cost
# MAGIC   FROM impact_inputs i CROSS JOIN sc),
# MAGIC y AS (
# MAGIC   SELECT *,
# MAGIC     base_tickets * lift AS new_tickets_per_store_week,
# MAGIC     base_tickets * lift * avg_ticket * ticket_ratio * (1 - food_cost) AS margin_new,
# MAGIC     GREATEST(base_tickets * redemption - base_tickets * lift, 0) * discount_usd AS cost_existing
# MAGIC   FROM x)
# MAGIC SELECT promo, occasion, scenario,
# MAGIC        ROUND(lift * 100, 1)                                            AS assumed_lift_pct,
# MAGIC        ROUND(new_tickets_per_store_week, 1)                            AS new_tickets_per_store_week,
# MAGIC        ROUND(margin_new - cost_existing, 1)                            AS net_margin_per_store_week,
# MAGIC        ROUND((margin_new - cost_existing) * 52 * n_stores, 0)          AS net_margin_chain_year,
# MAGIC        ROUND(new_tickets_per_store_week * avg_ticket * ticket_ratio * 52 * n_stores, 0) AS new_sales_chain_year
# MAGIC FROM y;
# MAGIC
# MAGIC SELECT * FROM impact_estimate ORDER BY promo, scenario;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Before presenting - checklist
# MAGIC - [ ] Every number in the slides is in `deck_numbers` (or in a table of this schema).
# MAGIC - [ ] Delivery %: one number, 2026 only (`deck_numbers` row 9).
# MAGIC - [ ] Verdicts in `promo_scorecard` match what A5, A7 and B4-B7 showed (`confirm_if` column).
# MAGIC - [ ] Matrix: occasions under ~2% of sales removed or merged.
# MAGIC - [ ] Impact shown as a range (low - high), with the assumptions in a footnote.
# MAGIC - [ ] Words: "estimated people", "associated with" (not "caused") unless the test supports it.
