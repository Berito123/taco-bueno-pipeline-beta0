-- mv_gold_hourly: one row per day of the week and local hour.
-- Weekday from business_date (= sale_date + 1). Local hour = POS hour + 1 (the POS clock runs one hour
-- behind the published store hours, 10:30 am - 10 pm). Dayparts use local time. There is no breakfast,
-- the first block is the opening / early lunch.
CREATE OR REFRESH MATERIALIZED VIEW mv_gold_hourly
COMMENT 'Average tickets and sales per store-day by day of the week and local hour.'
AS
WITH t AS (
  SELECT store, business_date, net_sales, local_hour,
         dayofweek(business_date) AS weekday_num,
         date_format(business_date, 'EEEE') AS weekday
  FROM mv_silver_tickets
  WHERE net_sales > 0 AND local_hour BETWEEN 0 AND 23
),
denom AS (
  SELECT weekday_num, COUNT(*) AS store_days FROM mv_gold_store_daily GROUP BY weekday_num
)
SELECT
  t.weekday, t.weekday_num, t.local_hour,
  CASE WHEN t.local_hour < 12 THEN '1_Opening / early lunch'
       WHEN t.local_hour < 15 THEN '2_Lunch'
       WHEN t.local_hour < 18 THEN '3_Afternoon'
       WHEN t.local_hour < 22 THEN '4_Dinner'
       ELSE '5_Late night' END AS daypart,
  COUNT(*) AS tickets,
  ROUND(COUNT(*) / MAX(d.store_days), 2) AS tickets_per_store_day,
  ROUND(SUM(t.net_sales) / MAX(d.store_days), 2) AS sales_per_store_day,
  ROUND(AVG(t.net_sales), 2) AS avg_ticket
FROM t JOIN denom d ON t.weekday_num = d.weekday_num
GROUP BY t.weekday, t.weekday_num, t.local_hour;
