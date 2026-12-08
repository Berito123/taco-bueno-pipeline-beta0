-- mv_gold_store_daily: one row per store and day (tickets with real sales only).
-- sale_date is the raw POS date, business_date (= sale_date + 1) is the real day and drives the weekday.
CREATE OR REFRESH MATERIALIZED VIEW mv_gold_store_daily
CLUSTER BY (sale_date, store)
COMMENT 'Sales, tickets, promotions and average ticket per store and business day.'
AS
SELECT
  store,
  sale_date,
  date_add(sale_date, 1) AS business_date,
  date_format(date_add(sale_date, 1), 'EEEE') AS weekday,
  dayofweek(date_add(sale_date, 1)) AS weekday_num,
  COUNT(*) AS tickets,
  SUM(net_sales) AS net_sales,
  SUM(gross_sales) AS gross_sales,
  SUM(promo_amount) AS promo_amount,
  SUM(units_sold) AS units_sold,
  ROUND(SUM(net_sales) / COUNT(*), 2) AS avg_ticket,
  SUM(CASE WHEN has_promotion THEN 1 ELSE 0 END) AS tickets_with_promo
FROM mv_silver_tickets
WHERE net_sales > 0
GROUP BY store, sale_date;
