-- mv_gold_daily: one row per day (all stores). Metrics per active store to compare periods.
-- Weekday comes from business_date (= sale_date + 1), the real day of the sale.
CREATE OR REFRESH MATERIALIZED VIEW mv_gold_daily
COMMENT 'Daily KPIs for the chain and per active store.'
AS
SELECT
  sale_date,
  date_add(sale_date, 1) AS business_date,
  date_format(date_add(sale_date, 1), 'EEEE') AS weekday,
  COUNT(DISTINCT store) AS stores_active,
  SUM(tickets) AS tickets,
  SUM(net_sales) AS net_sales,
  SUM(gross_sales) AS gross_sales,
  SUM(promo_amount) AS promo_amount,
  SUM(units_sold) AS units_sold,
  SUM(tickets_with_promo) AS tickets_with_promo,
  ROUND(SUM(tickets) / COUNT(DISTINCT store), 1) AS tickets_per_store,
  ROUND(SUM(net_sales) / COUNT(DISTINCT store), 2) AS sales_per_store,
  ROUND(SUM(net_sales) / SUM(tickets), 2) AS avg_ticket,
  ROUND(100 * SUM(tickets_with_promo) / SUM(tickets), 2) AS pct_tickets_with_promo,
  -- Promotion lines ("Item Promo", negative price) only exist on the new POS, from December 2025.
  -- Before that, discounts were recorded in item_discount.
  date_add(sale_date, 1) >= DATE'2025-12-01' AS promo_lines_available
FROM mv_gold_store_daily
GROUP BY sale_date;
