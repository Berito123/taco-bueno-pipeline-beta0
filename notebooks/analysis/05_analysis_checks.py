# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Analysis layer checks
# MAGIC Last task of the Job · results in `taco_bueno_fase3.dq_results` · critical FAIL = Job in red

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("analysis_schema", "taco_bueno_fase3")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("analysis_schema")
T = lambda name: f"{CAT}.{SCH}.{name}"

from datetime import datetime
from pyspark.sql import Row

run_ts = datetime.utcnow()
results = []


def check(name, dimension, description, sql, rule, critical=True):
    value = spark.sql(sql).collect()[0][0]
    value = 0 if value is None else value
    passed = bool(rule(value))
    results.append(Row(run_ts=run_ts, layer="analysis", check_name=name, dimension=dimension, description=description,
                       value=str(value), status="PASS" if passed else "FAIL", critical=critical))
    print(f"{'PASS' if passed else 'FAIL'} | {name} | value = {value}")

# COMMAND ----------

check("comparable_stores_exist", "Completeness", "Comparable stores found",
      f"SELECT COUNT(*) FROM {T('comparable_stores')}", lambda v: v > 0)

check("tickets_match_lines", "Consistency", "% of tickets that found their lines",
      f"SELECT ROUND(100 * AVG(CAST(matched_lines AS INT)), 3) FROM {T('tickets')}", lambda v: float(v) >= 99.9)

check("store_day_vs_tickets", "Accuracy", "Tickets in store_day minus tickets table",
      f"SELECT (SELECT SUM(tickets) FROM {T('store_day')}) - (SELECT COUNT(*) FROM {T('tickets')})", lambda v: v == 0)

check("taco_tuesday_on_tuesday", "Validity", "% of Taco Tuesday tickets on a Tuesday (business date)",
      f"SELECT ROUND(100 * SUM(CASE WHEN dow = 2 THEN promo_taco_tuesday END) / SUM(promo_taco_tuesday), 2) FROM {T('tickets')}",
      lambda v: float(v) >= 97)

check("muchaco_monday_on_monday", "Validity", "% of Muchaco Monday tickets on a Monday (business date)",
      f"SELECT ROUND(100 * SUM(CASE WHEN dow = 1 THEN promo_muchaco_monday END) / SUM(promo_muchaco_monday), 2) FROM {T('tickets')}",
      lambda v: float(v) >= 90, critical=False)

check("channel_other_new_pos", "Validity", "% of new-POS tickets with channel 'Other'",
      f"SELECT ROUND(100 * AVG(CASE WHEN channel = 'Other' THEN 1 ELSE 0 END), 2) FROM {T('tickets')} WHERE new_pos",
      lambda v: float(v) < 5, critical=False)

check("scorecard_complete", "Completeness", "Promos in promo_scorecard",
      f"SELECT COUNT(*) FROM {T('promo_scorecard')}", lambda v: v >= 10)

check("deck_numbers_not_null", "Completeness", "Deck numbers without a value",
      f"SELECT COUNT(*) FROM {T('deck_numbers')} WHERE value IS NULL", lambda v: v == 0, critical=False)

check("ml_bootstrap_done", "Completeness", "Rows in ml_bootstrap_ci",
      f"SELECT COUNT(*) FROM {T('ml_bootstrap_ci')}", lambda v: v > 0)

check("ml_model_mape", "Accuracy", "Validation MAPE of the selected counterfactual model (%)",
      f"SELECT MAX(MAPE_pct) FROM {T('ml_model_metrics')} WHERE selected", lambda v: float(v) < 15, critical=False)

check("ml_placebo_effect", "Accuracy", "Placebo effect of the counterfactual model (abs %)",
      f"SELECT ABS(effect_pct) FROM {T('ml_counterfactual_effect')} WHERE test LIKE 'Placebo%'",
      lambda v: float(v) < 2, critical=False)

# COMMAND ----------

spark.createDataFrame(results).write.mode("append").option("mergeSchema", "true").saveAsTable(T("dq_results"))
display(spark.createDataFrame(results))

failed = [r.check_name for r in results if r.status == "FAIL" and r.critical]
if failed:
    raise Exception(f"Critical analysis checks failed: {failed}")
print("All critical analysis checks passed.")
