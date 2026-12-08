# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - ML and statistical evidence
# MAGIC Runs after `03`. Reads `taco_bueno_fase3`, writes `ml_*` tables. Seed 42 · MLflow.
# MAGIC
# MAGIC 1. Uncertainty: bootstrap · placebo · Monte Carlo
# MAGIC 2. Counterfactual and forecast: regression · temporal validation · feature importance
# MAGIC 3. Where to pilot: pruned decision trees · Random Forest (OOB) · pilot design · power

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("analysis_schema", "taco_bueno_fase3")
dbutils.widgets.text("n_boot", "2000")
dbutils.widgets.text("price_change_date", "2026-07-06")

CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("analysis_schema")
N_BOOT = int(dbutils.widgets.get("n_boot"))
PRICE_DATE = dbutils.widgets.get("price_change_date")
SEED = 42
spark.sql(f"USE CATALOG {CAT}")
spark.sql(f"USE SCHEMA {SCH}")

import numpy as np
import pandas as pd

rng = np.random.default_rng(SEED)


def T(name):
    return f"{CAT}.{SCH}.{name}"


def save(pdf, name):
    pdf = pdf.copy()
    for c in pdf.columns:
        if pd.api.types.is_datetime64_any_dtype(pdf[c]):
            pdf[c] = pdf[c].dt.date
    (spark.createDataFrame(pdf).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T(name)))
    print(f"saved {name}: {len(pdf)} rows")


def to_pd(sql):
    pdf = spark.sql(sql).toPandas()
    pdf = pdf.loc[:, ~pdf.columns.duplicated()]
    for c in pdf.columns:
        if pdf[c].dtype == object and len(pdf) and hasattr(pdf[c].dropna().iloc[0] if pdf[c].notna().any() else None, "as_tuple"):
            pdf[c] = pdf[c].astype(float)
    return pdf

# COMMAND ----------
# MAGIC %md
# MAGIC ## Data
# MAGIC `store_day` · `calendar_events` · `promo_lift` · `impact_inputs` · `tickets` (aggregated)

# COMMAND ----------

store_day = to_pd(f"""
SELECT store, business_date, yr, mo, dow, day_type, is_comparable, is_excluded, in_yoy_window,
       CAST(tickets AS DOUBLE) AS tickets, CAST(sales AS DOUBLE) AS sales,
       CAST(taco_tuesday_tickets AS DOUBLE) AS taco_tuesday_tickets
FROM {T('store_day')}
""")
store_day["business_date"] = pd.to_datetime(store_day["business_date"])
store_day["wk"] = store_day["business_date"].dt.isocalendar().week.astype(int)

events = to_pd(f"SELECT event_date, event FROM {T('calendar_events')}")
events["event_date"] = pd.to_datetime(events["event_date"])

promo_lift = to_pd(f"SELECT promo, est_traffic_lift_pct FROM {T('promo_lift')}")
impact_inputs = to_pd(f"SELECT * FROM {T('impact_inputs')}")

# Promo vs no-promo ticket on Tuesdays (2026), aggregated per store for the bootstrap
tt_ticket = to_pd(f"""
SELECT store,
       SUM(CASE WHEN promo_taco_tuesday = 1 THEN net_sales END) AS tt_sales,
       SUM(CASE WHEN promo_taco_tuesday = 1 THEN 1 ELSE 0 END)   AS tt_n,
       SUM(CASE WHEN has_any_discount = 0 THEN net_sales END)    AS np_sales,
       SUM(CASE WHEN has_any_discount = 0 THEN 1 ELSE 0 END)     AS np_n
FROM {T('tickets')}
WHERE yr = 2026 AND dow = 2 AND is_comparable AND NOT is_excluded AND in_yoy_window
GROUP BY store
""").fillna(0)

comp = store_day[store_day.is_comparable & ~store_day.is_excluded].copy()
stores = np.sort(comp["store"].unique())
S = len(stores)
print("comparable stores:", S, "| store-days:", len(comp))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Store-block bootstrap
# MAGIC resample stores with replacement · 95% CI · `excludes_zero` = real effect

# COMMAND ----------

def store_matrix(df, keys):
    g = df.groupby(["store"] + keys).agg(t=("tickets", "sum"), c=("tickets", "size")).reset_index()
    t = g.pivot_table(index="store", columns=keys, values="t", aggfunc="sum").reindex(stores).fillna(0)
    c = g.pivot_table(index="store", columns=keys, values="c", aggfunc="sum").reindex(stores).fillna(0)
    return t.values, c.values, t.columns


W = rng.multinomial(S, np.full(S, 1.0 / S), size=N_BOOT).astype(float)
W_ALL = np.vstack([np.ones(S), W])  # row 0 = observed


def wtps(Tm, Cm):
    with np.errstate(divide="ignore", invalid="ignore"):
        return (W_ALL @ Tm) / (W_ALL @ Cm)


def col(cols, key):
    return list(cols).index(key)


stats = {}

# 1a. Year-over-year traffic change (same window, comparable stores)
yoy = comp[comp.in_yoy_window & comp.yr.isin([2025, 2026])]
Tm, Cm, cols = store_matrix(yoy, ["yr"])
x = wtps(Tm, Cm)
stats["Traffic change 2026 vs 2025 (%)"] = (x[:, col(cols, 2026)] / x[:, col(cols, 2025)] - 1) * 100

# 1b. Change by weekday and the weekend-vs-Tuesday gap
Tm, Cm, cols = store_matrix(yoy, ["yr", "dow"])
x = wtps(Tm, Cm)
names = {1: "Mon", 2: "Tue", 3: "Wed", 4: "Thu", 5: "Fri", 6: "Sat", 7: "Sun"}
chg = {d: (x[:, col(cols, (2026, d))] / x[:, col(cols, (2025, d))] - 1) * 100 for d in range(1, 8)}
for d in range(1, 8):
    stats[f"Traffic change {names[d]} (%)"] = chg[d]
stats["Saturday minus Tuesday change (pts)"] = chg[6] - chg[2]
stats["Weekend minus weekday change (pts)"] = (chg[6] + chg[7]) / 2 - sum(chg[d] for d in range(1, 6)) / 5

# 1c. Taco Tuesday and Muchaco Monday lifts (difference-in-differences, same formula as notebook 01 A7a)
wd = comp[comp.dow <= 5]
Tm, Cm, idx_cols = store_matrix(wd, ["yr", "mo", "dow"])
X_IDX = wtps(Tm, Cm)


def day_index(target, refs, yr, months, x=None):
    x = X_IDX if x is None else x
    vals = []
    for m in months:
        try:
            t = x[:, col(idx_cols, (yr, m, target))]
            r = np.mean([x[:, col(idx_cols, (yr, m, d))] for d in refs], axis=0)
            vals.append(t / r)
        except ValueError:
            continue
    return np.nanmean(np.vstack(vals), axis=0)


def did_lift(target, refs):
    return (day_index(target, refs, 2026, range(2, 9)) / day_index(target, refs, 2025, range(2, 9)) - 1) * 100


tt_lift = did_lift(2, (3, 4))
stats["Taco Tuesday traffic lift (%)"] = tt_lift
mm = (day_index(1, (3, 4), 2026, range(6, 10)) / day_index(1, (3, 4), 2026, range(2, 6))
      - day_index(1, (3, 4), 2025, range(6, 10)) / day_index(1, (3, 4), 2025, range(2, 6))) * 100
stats["Muchaco Monday traffic lift (%)"] = mm

# 1d. July 2026 price increase: year-over-year gap before (weeks 15-27) vs after (weeks 29-35)
wk = comp[comp.yr.isin([2025, 2026]) & comp.wk.between(6, 39)]
Tm, Cm, wcols = store_matrix(wk, ["yr", "wk"])
x = wtps(Tm, Cm)


def yoy_gap(weeks):
    v = [x[:, col(wcols, (2026, w))] / x[:, col(wcols, (2025, w))] - 1 for w in weeks
         if (2026, w) in list(wcols) and (2025, w) in list(wcols)]
    return np.nanmean(np.vstack(v), axis=0) * 100


gap_pre, gap_post = yoy_gap(range(15, 28)), yoy_gap(range(29, 36))
stats["YoY gap before July price change (%)"] = gap_pre
stats["YoY gap after July price change (%)"] = gap_post
stats["Change in YoY gap after the price change (pts)"] = gap_post - gap_pre

# 1e. Cinco de Mayo vs same weekday in the 4 weeks before and after
for d in events.loc[events.event == "Cinco de Mayo", "event_date"]:
    base_days = [d + pd.Timedelta(days=7 * k) for k in (-4, -3, -2, -1, 1, 2, 3, 4)]
    sub = comp[comp.business_date.isin([d] + base_days)].copy()
    if sub.empty or (sub.business_date == d).sum() == 0:
        continue
    sub["is_event"] = (sub.business_date == d).astype(int)
    Tm, Cm, ecols = store_matrix(sub, ["business_date"])
    x = wtps(Tm, Cm)
    ev = x[:, col(ecols, d)]
    bl = np.nanmean(np.vstack([x[:, col(ecols, b)] for b in base_days if b in list(ecols)]), axis=0)
    stats[f"Cinco de Mayo {d.year} vs baseline (%)"] = (ev / bl - 1) * 100

# 1f. Taco Tuesday ticket vs no-promo Tuesday ticket (USD)
tt = tt_ticket.set_index("store").reindex(stores).fillna(0)
with np.errstate(divide="ignore", invalid="ignore"):
    stats["Taco Tuesday ticket minus no-promo ticket (USD)"] = (
        (W_ALL @ tt.tt_sales.values) / (W_ALL @ tt.tt_n.values) - (W_ALL @ tt.np_sales.values) / (W_ALL @ tt.np_n.values))

rows = []
for k, v in stats.items():
    point, boot = v[0], v[1:]
    lo, hi = np.nanpercentile(boot, [2.5, 97.5])
    rows.append({"metric": k, "point": round(float(point), 3), "ci95_low": round(float(lo), 3),
                 "ci95_high": round(float(hi), 3), "excludes_zero": bool(lo > 0 or hi < 0), "n_boot": N_BOOT})
ci = pd.DataFrame(rows)
save(ci, "ml_bootstrap_ci")
display(ci)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1b. Placebo test
# MAGIC same lift formula on days without Taco Tuesday · empirical p-value

# COMMAND ----------

from itertools import combinations

plac = []
for t in (1, 3, 4, 5):
    for refs in combinations([d for d in (1, 3, 4, 5) if d != t], 2):
        plac.append({"target_day": names[t], "reference_days": "+".join(names[r] for r in refs),
                     "lift_pct": round(float(did_lift(t, refs)[0]), 3)})
plac = pd.DataFrame(plac)
tt_point = float(tt_lift[0])
plac["taco_tuesday_lift_pct"] = round(tt_point, 3)
plac["placebo_ge_taco_tuesday"] = plac["lift_pct"].abs() >= abs(tt_point)
p_value = (plac["placebo_ge_taco_tuesday"].sum() + 1) / (len(plac) + 1)
print(f"Taco Tuesday lift {tt_point:.2f}% | placebo lifts range {plac.lift_pct.min():.2f}% to {plac.lift_pct.max():.2f}% | "
      f"empirical p = {p_value:.3f}")
save(plac, "ml_placebo")
display(plac)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1c. Monte Carlo impact
# MAGIC 10,000 simulations · lift x bootstrap uncertainty · P10 / P50 / P90 · probability of profit

# COMMAND ----------

N_SIM = 10_000
tt_scale = tt_lift[1:] / tt_point if tt_point > 0 else np.ones(N_BOOT)
mc_rows, mc_draws = [], []
for _, r in impact_inputs.iterrows():
    lo_m, hi_m = r.lift_low / r.lift_base, r.lift_high / r.lift_base
    lift = (r.lift_base * rng.choice(tt_scale, N_SIM) * rng.triangular(lo_m, 1.0, hi_m, N_SIM)).clip(min=0)
    redemption = r.redemption * rng.uniform(0.8, 1.2, N_SIM)
    food_cost = rng.uniform(0.27, 0.33, N_SIM)
    new_t = r.base_tickets * lift
    margin_new = new_t * r.avg_ticket * r.ticket_ratio * (1 - food_cost)
    cost = np.maximum(r.base_tickets * redemption - new_t, 0) * r.discount_usd
    net_year = (margin_new - cost) * 52 * r.n_stores
    p10, p50, p90 = np.percentile(net_year, [10, 50, 90])
    mc_rows.append({"promo": r.promo, "net_margin_chain_year_p10": round(p10), "net_margin_chain_year_p50": round(p50),
                    "net_margin_chain_year_p90": round(p90), "prob_positive": round(float((net_year > 0).mean()), 3),
                    "new_tickets_per_store_week_p50": round(float(np.median(new_t)), 2), "n_sim": N_SIM})
mc = pd.DataFrame(mc_rows).sort_values("net_margin_chain_year_p50", ascending=False)
save(mc, "ml_impact_montecarlo")
display(mc)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Counterfactual model
# MAGIC target: tickets / store level · features: weekday, week, month, events, payday (no price) · temporal split · grid search + TimeSeriesSplit · Naive, Ridge, CART, Random Forest, Gradient Boosting

# COMMAND ----------

from sklearn.linear_model import Ridge
from sklearn.tree import DecisionTreeRegressor
from sklearn.ensemble import RandomForestRegressor, HistGradientBoostingRegressor
from sklearn.model_selection import GridSearchCV, TimeSeriesSplit
from sklearn.metrics import mean_absolute_error, mean_squared_error
from sklearn.inspection import permutation_importance
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

d = comp.copy().sort_values(["business_date", "store"]).reset_index(drop=True)

EVENT_GROUPS = {
    "ev_closed_holiday": ["Independence Day", "Memorial Day", "Labor Day", "Easter", "Thanksgiving", "Christmas"],
    "ev_family_day": ["Mothers Day", "Fathers Day", "Valentines Day"],
    "ev_super_bowl": ["Super Bowl Sunday"],
    "ev_cinco_de_mayo": ["Cinco de Mayo"],
    "ev_halloween": ["Halloween"],
    "ev_nfl_sunday": ["NFL Sunday"],
}
FEATURES = ["month", "week_of_year", "payday"] + list(EVENT_GROUPS) + [f"dow_{k}" for k in range(2, 8)]


def add_features(df):
    df = df.copy()
    for g, evs in EVENT_GROUPS.items():
        df[g] = df["business_date"].isin(set(events.loc[events.event.isin(evs), "event_date"])).astype(int)
    df["payday"] = df["business_date"].dt.day.isin([1, 2, 15, 16]).astype(int)
    df["month"] = df["business_date"].dt.month
    df["week_of_year"] = df["business_date"].dt.isocalendar().week.astype(int)
    for k in range(2, 8):
        df[f"dow_{k}"] = (df["dow"] == k).astype(int)
    return df


def levels(df, end):
    end_wk = int(pd.Timestamp(end).isocalendar().week)
    m = df[(df.wk >= 6) & (df.wk < end_wk) & ((df.yr == 2025) | (df.business_date < pd.Timestamp(end)))]
    return m.groupby(["store", "yr"])["tickets"].mean()


def with_level(df, lv):
    df = df.copy()
    df["level"] = [lv.get((s, y), np.nan) for s, y in zip(df.store, df.yr)]
    df = df.dropna(subset=["level"])
    df["rel"] = df["tickets"] / df["level"]
    return df


def new_model(est):
    return clone(est)


def metrics(y, p):
    return {"MAE": mean_absolute_error(y, p), "RMSE": float(np.sqrt(mean_squared_error(y, p))),
            "MAPE_pct": float(np.mean(np.abs((y - p) / np.maximum(y, 1))) * 100)}


d = add_features(d)

# COMMAND ----------

from sklearn.base import clone

cut = pd.Timestamp(PRICE_DATE)
val_start = cut - pd.Timedelta(weeks=6)
lv_fit = levels(d, val_start)
fit_part = with_level(d[d.business_date < val_start], lv_fit)
val_part = with_level(d[(d.business_date >= val_start) & (d.business_date < cut)], lv_fit)
Xf, yf, Xv, yv = fit_part[FEATURES], fit_part["rel"], val_part[FEATURES], val_part["tickets"].values
tscv = TimeSeriesSplit(n_splits=4)

candidates = {
    "Ridge": (make_pipeline(StandardScaler(), Ridge()), {"ridge__alpha": [0.1, 1, 10, 100]}),
    "CART": (DecisionTreeRegressor(random_state=SEED), {"max_depth": [4, 8, 12], "min_samples_leaf": [20, 100]}),
    "RandomForest": (RandomForestRegressor(n_estimators=150, random_state=SEED, n_jobs=-1),
                     {"max_depth": [8, 14], "max_features": ["sqrt", 0.6], "min_samples_leaf": [10]}),
    "GradientBoosting": (HistGradientBoostingRegressor(random_state=SEED),
                         {"learning_rate": [0.05, 0.1], "max_depth": [4, 8], "max_iter": [200, 400]}),
}

last8 = fit_part[fit_part.business_date >= val_start - pd.Timedelta(weeks=8)]
naive = last8.groupby(["store", "dow"])["tickets"].mean()
p_naive = val_part.set_index(["store", "dow"]).index.map(naive).to_numpy(dtype=float)
p_naive = np.where(np.isnan(p_naive), val_part["level"], p_naive)
results = [{"model": "Naive (same store and weekday, last 8 weeks)", "best_params": "-", **metrics(yv, p_naive)}]
fitted = {}
for name, (est, grid) in candidates.items():
    gs = GridSearchCV(est, grid, cv=tscv, scoring="neg_mean_absolute_error", n_jobs=-1).fit(Xf, yf)
    fitted[name] = gs.best_estimator_
    results.append({"model": name, "best_params": str(gs.best_params_),
                    **metrics(yv, gs.best_estimator_.predict(Xv) * val_part["level"].values)})
try:
    from xgboost import XGBRegressor
    gs = GridSearchCV(XGBRegressor(random_state=SEED, n_estimators=300, subsample=0.8),
                      {"learning_rate": [0.05, 0.1], "max_depth": [4, 6]}, cv=tscv,
                      scoring="neg_mean_absolute_error").fit(Xf, yf)
    fitted["XGBoost"] = gs.best_estimator_
    results.append({"model": "XGBoost", "best_params": str(gs.best_params_),
                    **metrics(yv, gs.best_estimator_.predict(Xv) * val_part["level"].values)})
except ImportError:
    print("xgboost not installed: skipped")

model_metrics = pd.DataFrame(results).round(3).sort_values("MAE")
best_name = model_metrics[model_metrics.model.isin(fitted)].iloc[0]["model"]
best = fitted[best_name]
model_metrics["selected"] = model_metrics["model"] == best_name
save(model_metrics, "ml_model_metrics")
display(model_metrics)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bias-variance
# MAGIC train vs validation MAE · tree depth · boosting iterations

# COMMAND ----------

lvl_v = val_part["level"].values
bv = []
for depth in [2, 4, 6, 8, 10, 12, 16, 20]:
    m = DecisionTreeRegressor(max_depth=depth, min_samples_leaf=20, random_state=SEED).fit(Xf, yf)
    bv.append({"model": "CART", "complexity": depth,
               "train_MAE": mean_absolute_error(fit_part["tickets"], m.predict(Xf) * fit_part["level"]),
               "validation_MAE": mean_absolute_error(yv, m.predict(Xv) * lvl_v)})
for it in [25, 50, 100, 200, 400, 800]:
    m = HistGradientBoostingRegressor(max_iter=it, learning_rate=0.1, max_depth=8, random_state=SEED).fit(Xf, yf)
    bv.append({"model": "GradientBoosting", "complexity": it,
               "train_MAE": mean_absolute_error(fit_part["tickets"], m.predict(Xf) * fit_part["level"]),
               "validation_MAE": mean_absolute_error(yv, m.predict(Xv) * lvl_v)})
bv = pd.DataFrame(bv).round(3)
save(bv, "ml_bias_variance")
display(bv)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Feature importance
# MAGIC permutation importance · drop-column (payday, NFL, events, weekday)

# COMMAND ----------

pi = permutation_importance(best, Xv, yv / lvl_v, n_repeats=5, random_state=SEED, scoring="neg_mean_absolute_error")
imp = pd.DataFrame({"feature": FEATURES, "importance": pi.importances_mean, "importance_std": pi.importances_std})
imp = imp.sort_values("importance", ascending=False)

base_mae = mean_absolute_error(yv, best.predict(Xv) * lvl_v)
drops = {"payday": ["payday"], "NFL Sundays": ["ev_nfl_sunday"], "holidays and events": list(EVENT_GROUPS),
         "weekday": [f"dow_{k}" for k in range(2, 8)]}
drop_rows = []
for label, cols in drops.items():
    keep = [f for f in FEATURES if f not in cols]
    m = new_model(best).fit(Xf[keep], yf)
    drop_rows.append({"feature": f"DROP: {label}",
                      "importance": mean_absolute_error(yv, m.predict(Xv[keep]) * lvl_v) - base_mae,
                      "importance_std": np.nan})
imp = pd.concat([imp, pd.DataFrame(drop_rows)], ignore_index=True).round(4)
save(imp, "ml_feature_importance")
display(imp)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Counterfactual: July 2026 price change
# MAGIC effect = actual / predicted - 1 · bootstrap CI · placebo date

# COMMAND ----------

def counterfactual(cut_date, post_weeks):
    cut_date = pd.Timestamp(cut_date)
    lv = levels(d, cut_date)
    tr = with_level(d[d.business_date < cut_date], lv)
    post = with_level(d[(d.business_date >= cut_date + pd.Timedelta(weeks=1)) &
                        (d.business_date < cut_date + pd.Timedelta(weeks=1 + post_weeks))], lv)
    m = new_model(best).fit(tr[FEATURES], tr["rel"])
    post = post.assign(predicted=m.predict(post[FEATURES]) * post["level"])
    pre_fit = tr[tr.business_date >= cut_date - pd.Timedelta(weeks=12)]
    pre_fit = pre_fit.assign(predicted=m.predict(pre_fit[FEATURES]) * pre_fit["level"])
    return pre_fit, post


def effect_with_ci(post):
    g = post.groupby("store").agg(a=("tickets", "sum"), p=("predicted", "sum")).reindex(stores).fillna(0)
    with np.errstate(divide="ignore", invalid="ignore"):
        e = ((W_ALL @ g.a.values) / (W_ALL @ g.p.values) - 1) * 100
    lo, hi = np.nanpercentile(e[1:], [2.5, 97.5])
    return float(e[0]), float(lo), float(hi)


post_weeks = int((d.business_date.max() - cut).days // 7) - 1
pre_fit, post = counterfactual(cut, post_weeks)
eff = effect_with_ci(post)
fake = cut - pd.Timedelta(weeks=6)
_, post_p = counterfactual(fake, 4)
plc = effect_with_ci(post_p[post_p.business_date < cut])

cf_effect = pd.DataFrame([
    {"test": "July 2026 price change", "change_date": str(cut.date()), "weeks_after": post_weeks,
     "effect_pct": eff[0], "ci95_low": eff[1], "ci95_high": eff[2]},
    {"test": "Placebo (fake date 6 weeks earlier)", "change_date": str(fake.date()), "weeks_after": 4,
     "effect_pct": plc[0], "ci95_low": plc[1], "ci95_high": plc[2]},
]).round(3)
save(cf_effect, "ml_counterfactual_effect")
display(cf_effect)

weekly = (pd.concat([pre_fit.assign(period="before"), post.assign(period="after")])
          .assign(week_start=lambda z: z.business_date - pd.to_timedelta(z.business_date.dt.weekday, unit="D"))
          .groupby(["week_start", "period"]).agg(actual=("tickets", "mean"), counterfactual=("predicted", "mean"))
          .reset_index().round(2))
save(weekly, "ml_counterfactual_weekly")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Forecast (26 weeks)
# MAGIC 2025 seasonality relative to Jul-Sep · x current Jul-Sep 2026 level · scenarios: no action vs pilot promos (low / base / high)

# COMMAND ----------

jul_sep = lambda df, y: df[(df.yr == y) & df.wk.between(29, 39)].groupby("store")["tickets"].mean()
lv25, lv26 = jul_sep(d, 2025), jul_sep(d, 2026)
tr25 = d[d.yr == 2025].assign(level=lambda z: z.store.map(lv25)).dropna(subset=["level"])
m_fc = new_model(best).fit(tr25[FEATURES], tr25["tickets"] / tr25["level"])

fut_dates = pd.date_range(d.business_date.max() + pd.Timedelta(days=1), periods=26 * 7, freq="D")
fut = pd.MultiIndex.from_product([stores, fut_dates], names=["store", "business_date"]).to_frame(index=False)
fut["dow"] = fut.business_date.dt.dayofweek + 1
fut = add_features(fut)
fut["predicted"] = m_fc.predict(fut[FEATURES]) * fut.store.map(lv26)

tickets_per_store_week = d[d.yr == 2026].groupby("store")["tickets"].mean().mean() * 7
fc = (fut.dropna(subset=["predicted"])
      .assign(week_start=lambda z: z.business_date - pd.to_timedelta(z.business_date.dt.weekday, unit="D"))
      .groupby("week_start")["predicted"].mean().reset_index(name="tickets_per_store_day"))
out = [fc.assign(scenario="No action")]
for sc in ["low", "base", "high"]:
    uplift = (impact_inputs["base_tickets"] * impact_inputs[f"lift_{sc}"]).sum() / tickets_per_store_week
    out.append(fc.assign(tickets_per_store_day=fc.tickets_per_store_day * (1 + uplift), scenario=f"With pilot promos ({sc})"))
forecast = pd.concat(out).round(2)
save(forecast, "ml_forecast")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Store segmentation
# MAGIC one row per store · target: falls more than the median · pruned tree (gini vs entropy, ccp_alpha by repeated stratified 5-fold) · regression tree · Random Forest OOB

# COMMAND ----------

feat = to_pd(f"""
WITH t AS (SELECT * FROM {T('tickets')} WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr IN (2025, 2026)),
f25 AS (
  SELECT store,
    AVG(CASE WHEN daypart = '1_Morning' THEN 1 ELSE 0 END)                                         AS share_opening_2025,
    AVG(CASE WHEN daypart = '2_Lunch' THEN 1 ELSE 0 END)                                           AS share_lunch_2025,
    AVG(CASE WHEN daypart = '3_Afternoon' THEN 1 ELSE 0 END)                                       AS share_afternoon_2025,
    AVG(CASE WHEN daypart = '4_Dinner' THEN 1 ELSE 0 END)                                          AS share_dinner_2025,
    AVG(CASE WHEN day_type = 'weekday' AND daypart = '2_Lunch' AND est_people = 1 THEN 1 ELSE 0 END) AS share_solo_lunch_2025,
    AVG(CASE WHEN day_type = 'weekend' AND est_people >= 3 THEN 1 ELSE 0 END)                       AS share_weekend_family_2025,
    AVG(net_sales)                                                                                 AS avg_ticket_2025,
    AVG(has_any_discount)                                                                          AS share_discount_2025
  FROM t WHERE yr = 2025 GROUP BY store),
f26 AS (
  SELECT store,
    AVG(CASE WHEN channel = 'Online/Delivery' THEN 1 ELSE 0 END) AS share_online_2026,
    AVG(CASE WHEN channel = 'Drive-thru' THEN 1 ELSE 0 END)      AS share_drive_thru_2026,
    AVG(has_any_discount)                                        AS share_discount_2026
  FROM t WHERE yr = 2026 GROUP BY store),
sd AS (
  SELECT store,
    SUM(CASE WHEN yr = 2025 THEN tickets END) / COUNT(CASE WHEN yr = 2025 THEN 1 END) AS tps_2025,
    SUM(CASE WHEN yr = 2026 THEN tickets END) / COUNT(CASE WHEN yr = 2026 THEN 1 END) AS tps_2026,
    (SUM(CASE WHEN yr = 2025 AND day_type = 'weekend' THEN tickets END) / COUNT(CASE WHEN yr = 2025 AND day_type = 'weekend' THEN 1 END))
    / (SUM(CASE WHEN yr = 2025 AND day_type = 'weekday' THEN tickets END) / COUNT(CASE WHEN yr = 2025 AND day_type = 'weekday' THEN 1 END)) AS weekend_ratio_2025
  FROM {T('store_day')} WHERE is_comparable AND NOT is_excluded AND in_yoy_window AND yr IN (2025, 2026) GROUP BY store)
SELECT sd.store, sd.tps_2025, sd.weekend_ratio_2025, f25.* EXCEPT (store), f26.share_online_2026, f26.share_drive_thru_2026,
       f25.share_discount_2025 - f26.share_discount_2026 AS discount_drop,
       (sd.tps_2026 / sd.tps_2025 - 1) * 100 AS traffic_change_pct
FROM sd JOIN f25 USING (store) JOIN f26 USING (store)
""")
feat = feat.loc[:, ~feat.columns.duplicated()].dropna().reset_index(drop=True)
STORE_FEATURES = [c for c in feat.columns if c not in ("store", "traffic_change_pct", "share_discount_2025")]
feat["falls_more"] = (feat.traffic_change_pct < feat.traffic_change_pct.median()).astype(int)
save(feat, "ml_store_features")
print(len(feat), "stores |", feat.falls_more.mean().round(3), "share in the 'falls more' class")

# COMMAND ----------

from sklearn.tree import DecisionTreeClassifier, export_text
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import RepeatedStratifiedKFold, RepeatedKFold, StratifiedKFold, cross_val_predict
from sklearn.metrics import confusion_matrix, precision_score, recall_score, f1_score, roc_auc_score, accuracy_score

Xs, ys, yr_ = feat[STORE_FEATURES], feat["falls_more"], feat["traffic_change_pct"]

path = DecisionTreeClassifier(random_state=SEED, min_samples_leaf=5).cost_complexity_pruning_path(Xs, ys)
alphas = np.unique(np.round(path.ccp_alphas[:-1], 5))
clf_gs = GridSearchCV(DecisionTreeClassifier(random_state=SEED, min_samples_leaf=5, max_depth=4),
                      {"criterion": ["gini", "entropy"], "ccp_alpha": alphas},
                      cv=RepeatedStratifiedKFold(n_splits=5, n_repeats=5, random_state=SEED), scoring="roc_auc").fit(Xs, ys)
tree_clf = clf_gs.best_estimator_

skf = StratifiedKFold(n_splits=5, shuffle=True, random_state=SEED)
oof_proba = cross_val_predict(tree_clf, Xs, ys, cv=skf, method="predict_proba")[:, 1]
oof_pred = (oof_proba >= 0.5).astype(int)
tn, fp, fn, tp = confusion_matrix(ys, oof_pred, labels=[0, 1]).ravel()

path_r = DecisionTreeRegressor(random_state=SEED, min_samples_leaf=5).cost_complexity_pruning_path(Xs, yr_)
reg_gs = GridSearchCV(DecisionTreeRegressor(random_state=SEED, min_samples_leaf=5, max_depth=4),
                      {"ccp_alpha": np.unique(np.round(path_r.ccp_alphas[:-1], 5))},
                      cv=RepeatedKFold(n_splits=5, n_repeats=5, random_state=SEED), scoring="neg_mean_absolute_error").fit(Xs, yr_)
oof_reg = cross_val_predict(reg_gs.best_estimator_, Xs, yr_, cv=5)
baseline_reg = cross_val_predict(DecisionTreeRegressor(max_depth=0 + 1, min_samples_leaf=len(feat)), Xs, yr_, cv=5)

rf = RandomForestClassifier(n_estimators=500, oob_score=True, random_state=SEED, min_samples_leaf=3).fit(Xs, ys)

tree_metrics = pd.DataFrame([
    {"model": "Classification tree (pruned)", "metric": "best params", "value": str(clf_gs.best_params_)},
    {"model": "Classification tree (pruned)", "metric": "leaves", "value": str(tree_clf.get_n_leaves())},
    {"model": "Classification tree (pruned)", "metric": "CV accuracy", "value": f"{accuracy_score(ys, oof_pred):.3f}"},
    {"model": "Classification tree (pruned)", "metric": "baseline accuracy (majority class)", "value": f"{max(ys.mean(), 1 - ys.mean()):.3f}"},
    {"model": "Classification tree (pruned)", "metric": "CV precision", "value": f"{precision_score(ys, oof_pred, zero_division=0):.3f}"},
    {"model": "Classification tree (pruned)", "metric": "CV recall", "value": f"{recall_score(ys, oof_pred):.3f}"},
    {"model": "Classification tree (pruned)", "metric": "CV F1", "value": f"{f1_score(ys, oof_pred):.3f}"},
    {"model": "Classification tree (pruned)", "metric": "CV ROC AUC", "value": f"{roc_auc_score(ys, oof_proba):.3f}"},
    {"model": "Classification tree (pruned)", "metric": "confusion matrix [TN, FP, FN, TP]", "value": f"[{tn}, {fp}, {fn}, {tp}]"},
    {"model": "Regression tree (pruned)", "metric": "best params", "value": str(reg_gs.best_params_)},
    {"model": "Regression tree (pruned)", "metric": "CV MAE (pts of traffic change)", "value": f"{mean_absolute_error(yr_, oof_reg):.3f}"},
    {"model": "Regression tree (pruned)", "metric": "baseline CV MAE (predict the mean)", "value": f"{mean_absolute_error(yr_, baseline_reg):.3f}"},
    {"model": "Random Forest", "metric": "OOB accuracy", "value": f"{rf.oob_score_:.3f}"},
] + [{"model": "Random Forest", "metric": f"importance: {f}", "value": f"{v:.3f}"}
     for f, v in sorted(zip(STORE_FEATURES, rf.feature_importances_), key=lambda z: -z[1])])
save(tree_metrics, "ml_store_tree_metrics")
display(tree_metrics)
print(export_text(tree_clf, feature_names=STORE_FEATURES))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Segments and pilot assignment
# MAGIC one segment per leaf · pilot / control randomized inside each segment

# COMMAND ----------

def leaf_rules(tree, names):
    t = tree.tree_
    rules = {}

    def walk(node, conds):
        if t.children_left[node] == -1:
            rules[node] = " AND ".join(conds) if conds else "all stores"
            return
        f, thr = names[t.feature[node]], t.threshold[node]
        walk(t.children_left[node], conds + [f"{f} <= {thr:.3f}"])
        walk(t.children_right[node], conds + [f"{f} > {thr:.3f}"])

    walk(0, [])
    return rules


final_tree = tree_clf.fit(Xs, ys)
rules = leaf_rules(final_tree, STORE_FEATURES)
feat["leaf"] = final_tree.apply(Xs)
seg = (feat.groupby("leaf").agg(stores=("store", "size"), share_falls_more=("falls_more", "mean"),
                                avg_traffic_change_pct=("traffic_change_pct", "mean")).reset_index())
seg["rule"] = seg.leaf.map(rules)
seg = seg.sort_values("avg_traffic_change_pct").reset_index(drop=True)
seg["segment"] = [f"S{i + 1}" for i in range(len(seg))]
save(seg.round(3), "ml_store_tree_rules")
display(seg)

assign = []
for _, s in seg.iterrows():
    ids = feat.loc[feat.leaf == s.leaf, "store"].to_numpy()
    rng.shuffle(ids)
    for i, st in enumerate(ids):
        assign.append({"store": st, "segment": s.segment, "rule": s.rule, "group": "pilot" if i % 2 == 0 else "control"})
assign = pd.DataFrame(assign)
save(assign, "ml_pilot_assignment")
display(assign.groupby(["segment", "group"]).size().reset_index(name="stores"))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Power simulation
# MAGIC real 2026 weekly traffic · stores per arm x weeks · t-test · target power 80%

# COMMAND ----------

from scipy import stats as st_

wk26 = (comp[comp.yr == 2026].assign(week=lambda z: z.business_date - pd.to_timedelta(z.business_date.dt.weekday, unit="D"))
        .groupby(["store", "week"])["tickets"].mean().unstack().reindex(stores).dropna(axis=1, thresh=int(0.9 * S)))
weeks_all = wk26.columns
effect = max(tt_point, 1.0) / 100
power_rows = []
for n_arm in sorted({min(n, S // 2) for n in (10, 20, 30, S // 2)}):
    for n_weeks in [4, 8, 12]:
        if 2 * n_weeks > len(weeks_all) or 2 * n_arm > S:
            continue
        hits = 0
        for _ in range(300):
            s0 = rng.integers(0, len(weeks_all) - 2 * n_weeks + 1)
            pre_w, post_w = weeks_all[s0:s0 + n_weeks], weeks_all[s0 + n_weeks:s0 + 2 * n_weeks]
            pick = rng.choice(S, 2 * n_arm, replace=False)
            pre_v = wk26.iloc[pick][pre_w].mean(axis=1).values
            post_v = wk26.iloc[pick][post_w].mean(axis=1).to_numpy(copy=True)
            post_v[:n_arm] *= (1 + effect)
            change = post_v / pre_v - 1
            p = st_.ttest_ind(change[:n_arm], change[n_arm:], equal_var=False, nan_policy="omit").pvalue
            hits += int(p < 0.05)
        power_rows.append({"stores_per_arm": n_arm, "weeks_before_and_after": n_weeks,
                           "lift_tested_pct": round(effect * 100, 2), "power": round(hits / 300, 3)})
power = pd.DataFrame(power_rows)
save(power, "ml_power")
display(power)

# COMMAND ----------
# MAGIC %md
# MAGIC ## MLflow

# COMMAND ----------

try:
    import mlflow
    import mlflow.sklearn
    user = spark.sql("SELECT current_user()").collect()[0][0]
    mlflow.set_experiment(f"/Users/{user}/taco_bueno_ml_evidence")
    with mlflow.start_run(run_name="04_ml_evidence"):
        mlflow.log_params({"seed": SEED, "n_boot": N_BOOT, "price_change_date": PRICE_DATE, "selected_model": best_name})
        for _, r in model_metrics.iterrows():
            key = r.model.split(" ")[0]
            mlflow.log_metrics({f"{key}_val_MAE": r.MAE, f"{key}_val_RMSE": r.RMSE, f"{key}_val_MAPE": r.MAPE_pct})
        mlflow.log_metrics({"store_tree_cv_auc": float(roc_auc_score(ys, oof_proba)), "store_rf_oob": float(rf.oob_score_),
                            "price_effect_pct": eff[0]})
        mlflow.sklearn.log_model(best, "traffic_counterfactual_model")
        mlflow.sklearn.log_model(final_tree, "store_segmentation_tree")
    print("Logged to MLflow")
except Exception as e:
    print("MLflow logging skipped:", e)
