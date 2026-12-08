# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Consumption occasions (Pao)
# MAGIC
# MAGIC **Story this notebook proves:** Taco Bueno's day is made of different occasions (who comes, when, with whom, through which channel). Each occasion has its own need, so each one needs its own promo. This is the data behind Pedro's "day of a customer" matrix and the video.
# MAGIC
# MAGIC Reads from `workspace.taco_bueno_fase3` (built by `00_setup_shared`). Period: **2026, Feb - Sep, comparable stores**, because channel is only reliable on the new POS.
# MAGIC
# MAGIC Every section says: **Question** - **Why it matters** - **How to read it** - **What would change our mind**.
# MAGIC
# MAGIC | Section | Occasion / scene in the video |
# MAGIC |---|---|
# MAGIC | B0 Occasion rules | Defines the occasions (one place, so the numbers are consistent) |
# MAGIC | B1 Occasion size | How big each occasion is (the data point under each column of the matrix) |
# MAGIC | B2 Signature items | Which current product fits each occasion ("Muchaco for the solo lunch") |
# MAGIC | B3 Afternoon snack | Snack scene |
# MAGIC | B4 Delivery | Office delivery scene + drones + the delivery % the team agrees on |
# MAGIC | B5 Weekend family | Family scene + "more value per dollar" |
# MAGIC | B6 Dinner / after work | Night scene |
# MAGIC | B7 Events | NFL, Super Bowl, holidays |
# MAGIC | B8 Store profiles | Where to launch first |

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
# MAGIC ## B0 - Occasion rules
# MAGIC Rules are applied top to bottom; a ticket gets the first occasion it matches. `est_people` is an estimate (greatest of drinks, combos, half the mains, 1). Edit the thresholds here only, then re-run everything below.
# MAGIC
# MAGIC | Occasion | Rule |
# MAGIC |---|---|
# MAGIC | Office delivery lunch | Online/Delivery, weekday, lunch |
# MAGIC | Weekend family / group | Weekend, 3+ estimated people |
# MAGIC | Morning on-the-go | Before 11 |
# MAGIC | Solo weekday lunch | Weekday lunch, 1 estimated person |
# MAGIC | Weekday lunch, 2+ people | Weekday lunch, 2+ estimated people |
# MAGIC | Afternoon snack | 14-17 and ticket under $8 |
# MAGIC | Weekday dinner / after work | Weekday 17-21 |
# MAGIC | Late night | 21 or later |
# MAGIC | Other | Everything else (weekend small tickets, afternoon meals, etc.) |

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW v_tickets_occasion AS
# MAGIC SELECT t.*,
# MAGIC   CASE
# MAGIC     WHEN channel = 'Online/Delivery' AND day_type = 'weekday' AND daypart = '2_Lunch' THEN '3_Office delivery lunch'
# MAGIC     WHEN day_type = 'weekend' AND est_people >= 3                                    THEN '5_Weekend family / group'
# MAGIC     WHEN daypart = '1_Morning'                                                       THEN '0_Morning on-the-go'
# MAGIC     WHEN day_type = 'weekday' AND daypart = '2_Lunch' AND est_people = 1             THEN '1_Solo weekday lunch'
# MAGIC     WHEN day_type = 'weekday' AND daypart = '2_Lunch'                                THEN '2_Weekday lunch 2+ people'
# MAGIC     WHEN daypart = '3_Afternoon' AND net_sales < 8                                   THEN '4_Afternoon snack'
# MAGIC     WHEN day_type = 'weekday' AND daypart = '4_Dinner'                               THEN '6_Weekday dinner / after work'
# MAGIC     WHEN daypart = '5_Late'                                                          THEN '7_Late night'
# MAGIC     ELSE '9_Other'
# MAGIC   END AS occasion
# MAGIC FROM tickets t
# MAGIC WHERE t.yr = 2026 AND t.in_yoy_window AND t.is_comparable AND NOT t.is_excluded

# COMMAND ----------

# MAGIC %md
# MAGIC ## B1 - How big is each occasion?
# MAGIC **Question:** How many tickets and how much money does each occasion bring, and what does each one look like?
# MAGIC **Why:** This is the hard data point under each column of the matrix ("X% of all visits"). It also tells which occasions matter: a 1% occasion does not deserve a promo.
# MAGIC **How to read:** `tickets_per_store_week` and `pct_of_sales` = size. `sales_per_person` = Pedro's "consumption per guest" (ticket / estimated people). `pct_online` and `pct_drive_thru` = channel.
# MAGIC **Changes our mind:** if an occasion is under ~2% of sales, drop its scene from the video or merge it.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE occasion_summary AS
# MAGIC WITH sd AS (
# MAGIC   SELECT COUNT(*) AS store_days FROM store_day
# MAGIC   WHERE yr = 2026 AND in_yoy_window AND is_comparable AND NOT is_excluded),
# MAGIC o AS (SELECT * FROM v_tickets_occasion),
# MAGIC tot AS (SELECT COUNT(*) AS all_tickets, SUM(net_sales) AS all_sales FROM o)
# MAGIC SELECT occasion,
# MAGIC   COUNT(*)                                                         AS tickets,
# MAGIC   ROUND(COUNT(*) / MAX(sd.store_days) * 7, 1)                      AS tickets_per_store_week,
# MAGIC   ROUND(COUNT(*) / MAX(tot.all_tickets) * 100, 1)                  AS pct_of_tickets,
# MAGIC   ROUND(SUM(net_sales) / MAX(tot.all_sales) * 100, 1)              AS pct_of_sales,
# MAGIC   ROUND(AVG(net_sales), 2)                                         AS avg_ticket,
# MAGIC   ROUND(AVG(est_people), 2)                                        AS avg_est_people,
# MAGIC   ROUND(SUM(net_sales) / SUM(est_people), 2)                       AS sales_per_person,
# MAGIC   ROUND(AVG(units), 2)                                             AS avg_units,
# MAGIC   ROUND(AVG(CASE WHEN drinks > 0 THEN 1 ELSE 0 END) * 100, 1)      AS pct_with_drink,
# MAGIC   ROUND(AVG(CASE WHEN combos > 0 THEN 1 ELSE 0 END) * 100, 1)      AS pct_with_combo,
# MAGIC   ROUND(AVG(CASE WHEN group_items > 0 THEN 1 ELSE 0 END) * 100, 1) AS pct_with_group_item,
# MAGIC   ROUND(AVG(CASE WHEN channel = 'Drive-thru' THEN 1 ELSE 0 END) * 100, 1)      AS pct_drive_thru,
# MAGIC   ROUND(AVG(CASE WHEN channel = 'Online/Delivery' THEN 1 ELSE 0 END) * 100, 1) AS pct_online,
# MAGIC   ROUND(AVG(has_any_discount) * 100, 1)                            AS pct_with_discount
# MAGIC FROM o CROSS JOIN sd CROSS JOIN tot
# MAGIC GROUP BY occasion;
# MAGIC
# MAGIC SELECT * FROM occasion_summary ORDER BY occasion;

# COMMAND ----------

# MAGIC %md
# MAGIC ## B2 - Signature items per occasion
# MAGIC **Question:** Which current products over-index in each occasion?
# MAGIC **Why:** OBPPC "brand / pack": the promo for each occasion should be built from what those customers already choose. This is how we speak Sun Holdings' language ("the Muchaco is the solo lunch product").
# MAGIC **How to read:** `penetration_pct` = % of the occasion's tickets that include the item. `index` = penetration in the occasion / penetration in all tickets x 100. Above 120 = signature item of that occasion.
# MAGIC **Changes our mind:** if no item over-indexes, the occasion is not really different and does not need its own offer.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE occasion_items AS
# MAGIC WITH o AS (SELECT ticket_key, occasion FROM v_tickets_occasion),
# MAGIC li AS (
# MAGIC   SELECT DISTINCT l.ticket_key, l.menu_item
# MAGIC   FROM lines l
# MAGIC   WHERE l.line_type = 'paid_item' AND year(l.business_date) = 2026),
# MAGIC j AS (SELECT o.occasion, li.menu_item, li.ticket_key FROM li JOIN o USING (ticket_key)),
# MAGIC occ_n AS (SELECT occasion, COUNT(*) AS n FROM o GROUP BY occasion),
# MAGIC all_n AS (SELECT COUNT(*) AS n FROM o),
# MAGIC item_all AS (SELECT menu_item, COUNT(*) AS n FROM j GROUP BY menu_item),
# MAGIC item_occ AS (SELECT occasion, menu_item, COUNT(*) AS n FROM j GROUP BY occasion, menu_item)
# MAGIC SELECT io.occasion, io.menu_item, d.category,
# MAGIC        ROUND(io.n / oc.n * 100, 1)                                AS penetration_pct,
# MAGIC        ROUND((io.n / oc.n) / (ia.n / an.n) * 100, 0)               AS index
# MAGIC FROM item_occ io
# MAGIC JOIN occ_n oc USING (occasion)
# MAGIC JOIN item_all ia USING (menu_item)
# MAGIC CROSS JOIN all_n an
# MAGIC LEFT JOIN dim_item d USING (menu_item)
# MAGIC WHERE io.n / oc.n >= 0.02;
# MAGIC
# MAGIC -- Top 8 signature items per occasion
# MAGIC SELECT * FROM (
# MAGIC   SELECT *, row_number() OVER (PARTITION BY occasion ORDER BY index DESC) AS rk
# MAGIC   FROM occasion_items)
# MAGIC WHERE rk <= 8 ORDER BY occasion, rk;

# COMMAND ----------

# MAGIC %md
# MAGIC ## B3 - Afternoon snack (14-17)
# MAGIC **Question:** Is there a real "cheap and small" afternoon craving? What do people buy?
# MAGIC **Why:** Pedro's snack scene. If the afternoon is full of small tickets with sides, a snack value menu fits. 
# MAGIC **How to read:** ticket-size distribution in $2 buckets, weekday vs weekend. Then the top items in afternoon tickets under $8.
# MAGIC **Changes our mind:** if afternoon tickets look like full meals (same size as lunch), the snack idea is weak; adjust the $8 threshold in B0.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT day_type, FLOOR(net_sales / 2) * 2 AS ticket_bucket_usd, COUNT(*) AS tickets
# MAGIC FROM v_tickets_occasion
# MAGIC WHERE daypart = '3_Afternoon' AND net_sales BETWEEN 0 AND 40
# MAGIC GROUP BY ALL ORDER BY day_type, ticket_bucket_usd

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM occasion_items
# MAGIC WHERE occasion = '4_Afternoon snack' ORDER BY penetration_pct DESC LIMIT 15

# COMMAND ----------

# MAGIC %md
# MAGIC ## B4 - Delivery
# MAGIC **Question:** How big is delivery really, when is it used, how big are the orders, and how many people do they feed?
# MAGIC **Why:** Pedro's office-delivery scene ("Juan and Lupe, a bundle for 2-4 that does not leave leftovers"). Also: **the team must agree on one delivery %** (earlier versions mixed both POS systems). The difference: the 3% mixes both POS systems; the 2025 POS had no delivery label. Use 2026 only, and say if "Other" is included.
# MAGIC **How to read:** B4a = channel share in 2026 (pick the number for the deck). B4b = delivery by day and daypart. B4c = order size by estimated people. B4d = drone (Zipline) and new channels.
# MAGIC **Changes our mind:** if weekday-lunch delivery orders are mostly 1 person, the "office group" idea does not hold; the offer would be a solo delivery combo instead.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B4a: channel share 2026 (the ONE delivery number for the deck)
# MAGIC SELECT channel,
# MAGIC        COUNT(*)                                                    AS tickets,
# MAGIC        ROUND(COUNT(*) / SUM(COUNT(*)) OVER () * 100, 1)            AS pct_of_tickets,
# MAGIC        ROUND(SUM(net_sales) / SUM(SUM(net_sales)) OVER () * 100, 1) AS pct_of_sales,
# MAGIC        ROUND(AVG(net_sales), 2)                                    AS avg_ticket
# MAGIC FROM v_tickets_occasion
# MAGIC GROUP BY channel ORDER BY tickets DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B4b: delivery share by day and daypart
# MAGIC SELECT dow, dow_name, daypart,
# MAGIC        ROUND(AVG(CASE WHEN channel = 'Online/Delivery' THEN 1 ELSE 0 END) * 100, 1) AS pct_online,
# MAGIC        ROUND(AVG(CASE WHEN channel = 'Online/Delivery' THEN net_sales END), 2)      AS avg_online_ticket
# MAGIC FROM v_tickets_occasion
# MAGIC WHERE daypart IN ('2_Lunch', '3_Afternoon', '4_Dinner')
# MAGIC GROUP BY ALL ORDER BY dow, daypart

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B4c: delivery order size by estimated people (weekday lunch vs weekend)
# MAGIC WITH d AS (
# MAGIC   SELECT CASE WHEN day_type = 'weekday' AND daypart = '2_Lunch' THEN 'weekday lunch'
# MAGIC               WHEN day_type = 'weekend' THEN 'weekend' ELSE 'other weekday' END AS slot,
# MAGIC          CASE WHEN est_people >= 5 THEN '5+' ELSE CAST(est_people AS STRING) END AS group_size,
# MAGIC          net_sales, est_people
# MAGIC   FROM v_tickets_occasion
# MAGIC   WHERE channel = 'Online/Delivery')
# MAGIC SELECT slot, group_size,
# MAGIC        COUNT(*)                                                               AS tickets,
# MAGIC        ROUND(COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY slot) * 100, 1)       AS pct_within_slot,
# MAGIC        ROUND(AVG(net_sales), 2)                                               AS avg_ticket,
# MAGIC        ROUND(SUM(net_sales) / SUM(est_people), 2)                             AS sales_per_person
# MAGIC FROM d GROUP BY slot, group_size ORDER BY slot, group_size

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B4d: drones and new channels (raw labels)
# MAGIC SELECT channel_raw, COUNT(DISTINCT store) AS stores, MIN(business_date) AS first_day,
# MAGIC        COUNT(*) AS tickets, ROUND(AVG(net_sales), 2) AS avg_ticket
# MAGIC FROM tickets
# MAGIC WHERE new_pos AND channel = 'Online/Delivery'
# MAGIC GROUP BY channel_raw ORDER BY tickets DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## B5 - Weekend family / group
# MAGIC **Question:** How do group tickets differ between weekday and weekend, and do current group items give "more value per dollar"?
# MAGIC **Why:** Pedro: what moves the family is that the box **gives more per dollar**. And the weekend is where traffic falls the most with no promo of its own (notebook 01, A2).
# MAGIC **How to read:** B5a = share and spend of 3+ people tickets. B5b = which group items exist and when they sell. B5c = value check: box price vs buying the same items one by one (fill `box_components` from the menu).
# MAGIC **Changes our mind:** if current boxes already cost much less than the items separately and still do not sell on weekends, the problem is not value but awareness.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B5a: group tickets, weekday vs weekend
# MAGIC SELECT day_type,
# MAGIC        CASE WHEN est_people >= 5 THEN '5+' WHEN est_people >= 3 THEN '3-4' ELSE CAST(est_people AS STRING) END AS group_size,
# MAGIC        COUNT(*) AS tickets,
# MAGIC        ROUND(COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY day_type) * 100, 1) AS pct_of_day_type,
# MAGIC        ROUND(AVG(net_sales), 2)                    AS avg_ticket,
# MAGIC        ROUND(SUM(net_sales) / SUM(est_people), 2)  AS sales_per_person,
# MAGIC        ROUND(AVG(CASE WHEN group_items > 0 THEN 1 ELSE 0 END) * 100, 1) AS pct_with_group_item
# MAGIC FROM v_tickets_occasion
# MAGIC GROUP BY ALL ORDER BY day_type, group_size

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B5b: group and combo items - price and weekend share (pick the boxes to evaluate in B5c)
# MAGIC SELECT d.menu_item, d.category, ROUND(d.median_price, 2) AS median_price,
# MAGIC        SUM(l.quantity) AS units_2026,
# MAGIC        ROUND(SUM(CASE WHEN dayofweek(l.business_date) IN (1, 7) THEN l.quantity ELSE 0 END) / SUM(l.quantity) * 100, 1) AS pct_units_weekend
# MAGIC FROM lines l
# MAGIC JOIN dim_item d USING (menu_item)
# MAGIC WHERE l.line_type = 'paid_item' AND year(l.business_date) = 2026 AND d.category IN ('group', 'combo')
# MAGIC GROUP BY ALL ORDER BY units_2026 DESC LIMIT 30

# COMMAND ----------

# MAGIC %md
# MAGIC ### B5c - Value per dollar
# MAGIC Fill `box_components` with what each box includes (from the Taco Bueno menu): box name exactly as in `menu_item`, component item exactly as in `menu_item`, and quantity. The query compares the box price with the same items bought one by one.
# MAGIC Example row (replace with real ones): `('Party Box', 'Party Taco', 6)`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE box_components AS
# MAGIC SELECT * FROM VALUES
# MAGIC   ('REPLACE_BOX_NAME', 'REPLACE_COMPONENT_ITEM', 1)
# MAGIC AS v(box_item, component_item, qty);
# MAGIC
# MAGIC WITH p AS (SELECT menu_item, median_price FROM dim_item)
# MAGIC SELECT b.box_item,
# MAGIC        ROUND(MAX(pb.median_price), 2)                    AS box_price,
# MAGIC        ROUND(SUM(b.qty * pc.median_price), 2)            AS items_separately,
# MAGIC        ROUND((1 - MAX(pb.median_price) / SUM(b.qty * pc.median_price)) * 100, 1) AS saving_pct,
# MAGIC        SUM(b.qty)                                        AS items_in_box
# MAGIC FROM box_components b
# MAGIC LEFT JOIN p pb ON pb.menu_item = b.box_item
# MAGIC LEFT JOIN p pc ON pc.menu_item = b.component_item
# MAGIC GROUP BY b.box_item ORDER BY saving_pct DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## B6 - Weekday dinner / after work
# MAGIC **Question:** Is there a peak at the end of the workday, and how do those customers buy?
# MAGIC **Why:** Pedro's "leaving work, want something on the way" scene. Check with A3 (notebook 01) when stores close: after 21 there are almost no tickets, so the real night occasion is 17-21 (POS time).
# MAGIC **How to read:** tickets per store-day by hour, with ticket size, drive-thru share and estimated people.
# MAGIC **Changes our mind:** if dinner tickets are mostly 3+ people, this is a family dinner occasion, not a solo "on the way home" one.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH sd AS (
# MAGIC   SELECT COUNT(*) AS store_days FROM store_day
# MAGIC   WHERE yr = 2026 AND in_yoy_window AND is_comparable AND NOT is_excluded AND day_type = 'weekday')
# MAGIC SELECT hour,
# MAGIC        ROUND(COUNT(*) / MAX(sd.store_days), 1)                           AS tickets_per_store_day,
# MAGIC        ROUND(AVG(net_sales), 2)                                          AS avg_ticket,
# MAGIC        ROUND(AVG(est_people), 2)                                         AS avg_est_people,
# MAGIC        ROUND(AVG(CASE WHEN est_people = 1 THEN 1 ELSE 0 END) * 100, 1)   AS pct_solo,
# MAGIC        ROUND(AVG(CASE WHEN channel = 'Drive-thru' THEN 1 ELSE 0 END) * 100, 1) AS pct_drive_thru
# MAGIC FROM v_tickets_occasion CROSS JOIN sd
# MAGIC WHERE day_type = 'weekday' AND hour BETWEEN 15 AND 23
# MAGIC GROUP BY hour ORDER BY hour

# COMMAND ----------

# MAGIC %md
# MAGIC ## B7 - Events and seasonality
# MAGIC **Question:** Which calendar events move traffic (Super Bowl, Cinco de Mayo, July 4, NFL Sundays, Cowboys games)?
# MAGIC **Why:** Pedro's events column (like KFC at Christmas). Only keep events that show a real jump.
# MAGIC **How to read:** B7a = each event day vs its own baseline (`traffic_index` 1.10 = +10%). B7b = Sunday vs weekday ratio by month (if NFL helps, Sundays should be stronger in Sep-Dec). B7c = Cowboys games (fill the table from the public 2025 schedule).
# MAGIC **Changes our mind:** an event with index between 0.97 and 1.03 is noise. Saturday football already showed no effect in v3.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B7a: event days vs baseline (all years; uses day_index from 00_setup_shared)
# MAGIC SELECT e.event, e.event_date, date_format(e.event_date, 'E') AS dow_name,
# MAGIC        i.tickets_per_store, i.traffic_index, i.sales_index
# MAGIC FROM calendar_events e
# MAGIC JOIN day_index i ON i.business_date = e.event_date
# MAGIC WHERE e.event <> 'NFL Sunday'
# MAGIC ORDER BY i.traffic_index DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B7b: Sunday / weekday ratio by month (NFL season = Sep-Dec 2025, Sep 2026)
# MAGIC WITH m AS (
# MAGIC   SELECT month_start,
# MAGIC          SUM(CASE WHEN dow = 7 THEN tickets END) / COUNT(CASE WHEN dow = 7 THEN 1 END)   AS sunday_tps,
# MAGIC          SUM(CASE WHEN dow <= 5 THEN tickets END) / COUNT(CASE WHEN dow <= 5 THEN 1 END) AS weekday_tps
# MAGIC   FROM store_day
# MAGIC   WHERE is_comparable AND NOT is_excluded
# MAGIC   GROUP BY month_start)
# MAGIC SELECT month_start, ROUND(sunday_tps / weekday_tps, 3) AS sunday_vs_weekday,
# MAGIC        CASE WHEN month(month_start) BETWEEN 9 AND 12 THEN 'NFL season' ELSE 'off season' END AS season
# MAGIC FROM m ORDER BY month_start

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B7c: Cowboys 2025 games. Fill from the public schedule (game date, W/L).
# MAGIC -- Check if the free-taco spike days follow a Cowboys win.
# MAGIC CREATE OR REPLACE TABLE cowboys_games AS
# MAGIC SELECT CAST(game_date AS DATE) AS game_date, result FROM VALUES
# MAGIC   ('2025-09-07', 'REPLACE_W_OR_L')
# MAGIC AS v(game_date, result);
# MAGIC
# MAGIC SELECT g.game_date, g.result,
# MAGIC        nd.business_date AS next_day, nd.traffic_index AS next_day_traffic_index, nd.free_taco_tickets AS next_day_free_taco_tickets
# MAGIC FROM cowboys_games g
# MAGIC LEFT JOIN day_index nd ON nd.business_date = date_add(g.game_date, 1)
# MAGIC ORDER BY g.game_date;

# COMMAND ----------

# MAGIC %md
# MAGIC ## B8 - Store profiles (where to launch first)
# MAGIC **Question:** Which stores behave like "weekday / office" stores and which keep their weekend?
# MAGIC **Why:** A weekend family box will not work the same in an office-area store that empties on Saturday. The k-means clusters separated stores poorly (low silhouette), so here we use **simple, explainable rules** that Sun Holdings can apply themselves.
# MAGIC **How to read:** `weekend_ratio` = weekend tickets per day / weekday tickets per day. Under 0.72 = weekday / office profile; 0.72 - 0.90 = balanced; above 0.90 = weekend-strong.
# MAGIC Notebook `ml/04_ml_evidence` tests these thresholds with a pruned decision tree.
# MAGIC **Proposal logic:** pilot the weekend family promo in **balanced** stores (they have weekend demand to grow), and the solo / office-delivery lunch promos in **weekday / office** stores.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE store_profiles AS
# MAGIC WITH s AS (
# MAGIC   SELECT store,
# MAGIC          SUM(CASE WHEN day_type = 'weekend' THEN tickets END) / COUNT(CASE WHEN day_type = 'weekend' THEN 1 END) AS weekend_tps,
# MAGIC          SUM(CASE WHEN day_type = 'weekday' THEN tickets END) / COUNT(CASE WHEN day_type = 'weekday' THEN 1 END) AS weekday_tps,
# MAGIC          SUM(sales) / SUM(tickets)   AS avg_ticket,
# MAGIC          SUM(online_tickets) / SUM(tickets) AS online_share
# MAGIC   FROM store_day
# MAGIC   WHERE yr = 2026 AND in_yoy_window AND is_comparable AND NOT is_excluded
# MAGIC   GROUP BY store)
# MAGIC SELECT store, ROUND(weekday_tps, 1) AS weekday_tps, ROUND(weekend_tps, 1) AS weekend_tps,
# MAGIC        ROUND(weekend_tps / weekday_tps, 3) AS weekend_ratio,
# MAGIC        ROUND(avg_ticket, 2) AS avg_ticket, ROUND(online_share * 100, 1) AS pct_online,
# MAGIC        CASE WHEN weekend_tps / weekday_tps < 0.72 THEN '1_Weekday / office'
# MAGIC             WHEN weekend_tps / weekday_tps <= 0.90 THEN '2_Balanced'
# MAGIC             ELSE '3_Weekend-strong' END AS profile
# MAGIC FROM s;
# MAGIC
# MAGIC SELECT profile, COUNT(*) AS stores, ROUND(AVG(weekend_ratio), 3) AS avg_weekend_ratio,
# MAGIC        ROUND(AVG(weekday_tps), 1) AS avg_weekday_tps, ROUND(AVG(avg_ticket), 2) AS avg_ticket, ROUND(AVG(pct_online), 1) AS avg_pct_online
# MAGIC FROM store_profiles GROUP BY profile ORDER BY profile;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- B8b: occasion mix by store profile (% of each profile's tickets)
# MAGIC SELECT p.profile, o.occasion,
# MAGIC        ROUND(COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY p.profile) * 100, 1) AS pct_of_profile_tickets
# MAGIC FROM v_tickets_occasion o
# MAGIC JOIN store_profiles p USING (store)
# MAGIC GROUP BY ALL ORDER BY p.profile, o.occasion

# COMMAND ----------

# MAGIC %md
# MAGIC ## Hand-off to notebook 03
# MAGIC Tables created here: `occasion_summary`, `occasion_items`, `box_components`, `cowboys_games`, `store_profiles` (and the view `v_tickets_occasion`).
