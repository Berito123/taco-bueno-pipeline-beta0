# Table catalog

Schema: `workspace.taco_bueno_pipeline`. Convention: `st_` = streaming table, `mv_` = materialized view.

| Table | Type | Layer | Grain (1 row =) | Key columns | What it is for | Who uses it |
|---|---|---|---|---|---|---|
| st_bronze_ventas | Streaming table | Bronze | 1 line of the CSV as it arrives | source_file, ingested_at | Traceability of the raw data | Pipeline |
| st_silver_ventas | Streaming table | Silver | 1 product within a ticket | ticket_id, line_type, line_amount, sale_date, store | Clean, typed data. Classifies each line (sale, promotion, modifier, voided) and calculates its amount. Base of all the following tables. | Pipeline, quality checks |
| mv_silver_tickets | Materialized view | Silver | 1 ticket | ticket_id, business_date, pos_hour, local_hour, channel_raw, net_sales | Sales, units, flags, business date (sale_date + 1), POS and local hour, raw channel. | Gold tables, analysis layer, quality checks |
| mv_gold_store_daily | Materialized view | Gold | 1 store on 1 day | store, sale_date, business_date, tickets, net_sales, avg_ticket | Sales, tickets, and average ticket by store and day. | mv_gold_daily, dashboard |
| mv_gold_daily | Materialized view | Gold | 1 day | sale_date, stores_active, sales_per_store, avg_ticket | Daily chain KPIs, adjusted by the number of active stores to compare periods. | mv_gold_weekly, mv_gold_promo_performance, dashboard |
| mv_gold_hourly | Materialized view | Gold | 1 weekday x 1 local hour | weekday, local_hour, daypart, tickets_per_store_day | Hours and days with the most traffic and sales (business weekday, local time). | Dashboard, operations |
| mv_gold_dim_item | Materialized view | Gold | 1 product | menu_item, report_group, first_sold, last_sold | Product catalog with category and life cycle (first and last sale). | Product analysis |
| mv_gold_item_daily | Materialized view | Gold | 1 product on 1 day | sale_date, menu_item, units, revenue, avg_unit_price | Units and revenue by product and day. | mv_gold_item_pricing, mv_gold_promo_performance, dashboard |
| mv_gold_promo_daily | Materialized view | Gold | 1 promotion on 1 day | sale_date, menu_item, promo_lines, promo_amount | Daily use and cost of the promotion lines. | Promotion analysis |
| ref_pos_promo_codes | Materialized view | Gold (reference) | 1 POS code | promo_key, pos_code | POS codes of the recurring promotions (both code formats). | Analysis layer (promo flags) |
| ref_promo_calendar | Materialized view | Gold (reference) | 1 public promotion | promo_id, promo_name, start_date, end_date, promo_type | Calendar of public promotions built by the team. Marks when each one starts and ends. | mv_gold_promo_performance |
| mv_gold_promo_performance | Materialized view | Gold | 1 promotion | promo_id, promo_name, pct_tickets_vs_before, pct_sales_vs_before | Compares each promotion against the 4 weeks before and after. It is a descriptive comparison, not a causal one. | Promotion analysis and recommendations |
| mv_gold_weekly | Materialized view | Gold | 1 week | week_start | Trend of traffic, average ticket, and promotion use | Dashboard |
| mv_gold_line_mix | Materialized view | Gold | 1 month x 1 line type | month, line_type | Composition of the POS lines | Dashboard |
| mv_gold_item_pricing | Materialized view | Gold | 1 product in 1 month | menu_item, month | List price vs price paid, and elasticity | Pricing analysis |
| mv_gold_store_leakage | Materialized view | Gold | 1 store | store | Losses from voids and free items | Operations |
| dq_results | Delta table | Quality | 1 check in 1 run | run_ts, check_name, status, critical | History of the data quality check results. If a critical check fails, the Job ends in red. | Job (quality_checks task), team |

## Analysis layer

Schema: `workspace.taco_bueno_fase3`. Built by `notebooks/analysis` and `notebooks/ml` (Job tasks 3-8).

| Table | Built by | Grain (1 row =) | What it is for |
|---|---|---|---|
| comparable_stores | 00 | 1 store | Stores open in both years (year-over-year base) |
| lines | 00 | 1 POS line | Line sales with the business date |
| dim_item | 00 | 1 menu item | Item category |
| tickets | 00 | 1 ticket | Day, daypart, channel, basket, discount and promo flags |
| store_day | 00 | 1 store x day | Traffic and sales per store per day |
| day_index | 00 | 1 day | Day vs its own baseline (same weekday, +/- 4 weeks) |
| calendar_events | 00 | 1 date | Holidays and events |
| hole_map | 01 | 1 weekday x daypart | Where visits were lost (2025 vs 2026) |
| item_elasticity | 01 | 1 item | Monthly price elasticity |
| promo_day_index, promo_lift | 01 | 1 year x month / 1 promo | Difference-in-differences lift of each promo |
| promo_metrics | 01 | 1 promo | Ticket, discount and basket of promo tickets |
| promo_day_simulation | 01 | 1 weekday x scenario | Promo margin by day |
| occasion_summary, occasion_items | 02 | 1 occasion / 1 occasion x item | Size and signature items of each occasion |
| store_profiles | 02 | 1 store | Weekday / balanced / weekend-strong profile |
| deck_numbers | 03 | 1 metric | Single source for every number in the presentation |
| promo_scorecard | 03 | 1 promo | Maximize / transform / eliminate / new |
| occasion_matrix, promo_calendar | 03 | 1 occasion / 1 weekday x daypart | Proposal by occasion and calendar |
| impact_inputs, impact_estimate | 03 | 1 promo / 1 promo x scenario | Impact assumptions and scenarios |
| ml_bootstrap_ci | 04 | 1 metric | 95% confidence interval of each key number |
| ml_placebo | 04 | 1 placebo day | Placebo test of the Taco Tuesday lift |
| ml_impact_montecarlo | 04 | 1 promo | P10 / P50 / P90 of yearly margin, probability of profit |
| ml_model_metrics, ml_bias_variance, ml_feature_importance | 04 | 1 model / 1 setting / 1 feature | Counterfactual model selection and drivers of traffic |
| ml_counterfactual_effect, ml_counterfactual_weekly | 04 | 1 test / 1 week | Effect of the July 2026 price change |
| ml_forecast | 04 | 1 week x scenario | 26-week traffic projection |
| ml_store_features, ml_store_tree_metrics, ml_store_tree_rules | 04 | 1 store / 1 metric / 1 segment | Store segmentation |
| ml_pilot_assignment, ml_power | 04 | 1 store / 1 design | Pilot vs control stores and required pilot size |
| dq_results | 05 | 1 check x run | Analysis layer checks |
