-- mv_silver_tickets: one row per ticket. Basis of the gold tables and of the analysis layer.
-- Sales = sum of line_amount (the POS total column is not used because its meaning changed between Dec 2025 and Jan 2026).
-- business_date = sale_date + 1: the raw Date column is one day behind the real business date
-- (checked against the file names, closed holidays and the weekday of Taco Tuesday / Muchaco Monday).
-- pos_hour = hour recorded by the POS, local_hour = pos_hour + 1 (the POS clock runs one hour behind the published store hours).
CREATE OR REFRESH MATERIALIZED VIEW mv_silver_tickets
CLUSTER BY (sale_date, store)
COMMENT 'One ticket per row: business date, hour, channel, net sales, gross sales, promotion amount, units and flags.'
AS
WITH t AS (
  SELECT
    ticket_id,
    MAX(store) AS store,
    MAX(sale_date) AS sale_date,
    MAX(check_number) AS check_number,
    COALESCE(MAX(CASE WHEN tender_type <> 'No information' THEN tender_type END), 'No information') AS tender_type,
    COALESCE(MAX(CASE WHEN pop <> 'No information' THEN pop END), 'No information') AS channel_raw,
    MIN(begin_time) AS begin_time,
    MAX(end_time) AS end_time,
    COUNT(*) AS total_lines,
    SUM(CASE WHEN line_type = 'paid_item' THEN 1 ELSE 0 END) AS paid_lines,
    SUM(CASE WHEN line_type = 'paid_item' AND NOT is_qty_outlier THEN quantity ELSE 0 END) AS units_sold,
    SUM(CASE WHEN line_type = 'paid_item' THEN line_amount ELSE 0 END) AS gross_sales,
    SUM(CASE WHEN line_type = 'promotion' THEN line_amount ELSE 0 END) AS promo_amount,
    SUM(line_amount) AS net_sales,
    MAX(tax) AS tax,
    MAX(total) AS pos_total,
    MAX(CASE WHEN is_voided THEN 1 ELSE 0 END) = 1 AS has_voided_lines,
    MAX(CASE WHEN line_type = 'promotion' THEN 1 ELSE 0 END) = 1 AS has_promotion
  FROM st_silver_ventas
  GROUP BY ticket_id
),
h AS (
  SELECT *,
    CAST(regexp_extract(begin_time, '(\\d{1,2}):(\\d{2})', 1) AS INT) AS h_raw,
    upper(begin_time) LIKE '%PM%' AS pm,
    (upper(begin_time) LIKE '%AM%' OR upper(begin_time) LIKE '%PM%') AS has_ampm
  FROM t
)
SELECT
  ticket_id, store, sale_date,
  date_add(sale_date, 1) AS business_date,
  check_number, tender_type, channel_raw, begin_time, end_time,
  CASE WHEN has_ampm AND pm AND h_raw < 12 THEN h_raw + 12
       WHEN has_ampm AND NOT pm AND h_raw = 12 THEN 0
       ELSE h_raw END AS pos_hour,
  (CASE WHEN has_ampm AND pm AND h_raw < 12 THEN h_raw + 12
        WHEN has_ampm AND NOT pm AND h_raw = 12 THEN 0
        ELSE h_raw END + 1) % 24 AS local_hour,
  total_lines, paid_lines, units_sold, gross_sales, promo_amount, net_sales,
  tax, pos_total, has_voided_lines, has_promotion
FROM h;
