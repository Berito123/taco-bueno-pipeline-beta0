-- ref_pos_promo_codes: POS codes of the recurring promotions found in the promotion lines (new POS, from Dec 2025).
-- A promotion can have two codes: the code format changed on 19-20 Jul 2026 from "item(Type)" to "Type-id".
-- Used by the analysis layer (notebooks/analysis/00_setup_shared) to flag promo tickets, so every notebook
-- uses the same definition. Complements ref_promo_calendar (public, dated campaigns).
CREATE OR REFRESH MATERIALIZED VIEW ref_pos_promo_codes
COMMENT 'POS codes of the recurring promotions (Taco Tuesday, Muchaco Monday, free taco, app Muchaco, one-day promo).'
AS
SELECT * FROM VALUES
  ('taco_tuesday',   'Taco Tuesday',         '001095(OrderReduction)',   'Every Tuesday',            'Old code format'),
  ('taco_tuesday',   'Taco Tuesday',         'OrderReduction-640428058', 'Every Tuesday',            'Code format from 19-20 Jul 2026'),
  ('muchaco_monday', 'Muchaco Monday',       'Muchaco Beef(Bogo)',       'Every Monday',             'Old code format'),
  ('muchaco_monday', 'Muchaco Monday',       'Bogo-640432130',           'Every Monday',             'Code format from 19-20 Jul 2026'),
  ('free_taco',      'Free taco coupon',     '001018(Coupon)',           'Any day (coupon)',         'Old code format'),
  ('free_taco',      'Free taco coupon',     'Coupon-640427727',         'Any day (coupon)',         'Code format from 21 Jul 2026'),
  ('app_muchaco',    'App free Muchaco',     '001056(Coupon)',           'Any day (loyalty app)',    'Loyalty reward'),
  ('sep15_unknown',  'Sep 15 one-day promo', 'OrderReduction-640432493', 'One day (15 Sep 2026)',    'Name not public')
AS t(promo_key, promo_name, pos_code, recurrence, note);
