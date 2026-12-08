# ML and statistical evidence

Notebook `notebooks/ml/04_ml_evidence`. Reads the analysis layer, writes `ml_*` tables, logs to MLflow. Seed 42.

## 1. Uncertainty
| Method | Output | Reading |
|---|---|---|
| Store-block bootstrap (resample stores with replacement) | ml_bootstrap_ci | 95% CI of every key number. `excludes_zero` = distinguishable from noise |
| Placebo test (same lift formula on days without the promo) | ml_placebo | Taco Tuesday lift vs placebo lifts, empirical p-value |
| Monte Carlo (10,000 simulations) | ml_impact_montecarlo | P10 / P50 / P90 of yearly margin and probability of profit per new promo |

## 2. Counterfactual and forecast
- Target: tickets per store-day relative to the store's level (pre-period mean).
- Features: weekday (one-hot, Monday as reference), week of year, month, events, paydays. Price is not a feature.
- Split: temporal. Training before the July 2026 price change, validation = last 6 weeks before it, grid search with TimeSeriesSplit.
- Models: naive baseline, Ridge, CART, Random Forest, Gradient Boosting (XGBoost if installed). Metrics: MAE, RMSE, MAPE.
- Bias-variance: train vs validation error by tree depth and boosting iterations (ml_bias_variance).
- Drivers: permutation importance and drop-column test (ml_feature_importance).
- Effect of the price change = actual / predicted - 1, with store-bootstrap CI. Placebo date 6 weeks earlier as a sanity check (ml_counterfactual_effect).
- Forecast: 26 weeks, 2025 seasonality x current level, no action vs pilot promos (ml_forecast). Scenarios, not commitments.

## 3. Store segmentation and pilot
- One row per comparable store. Features: 2025 store profile (daypart shares, weekend ratio, solo lunch, family, ticket, discounts) and 2026 channel mix. Target: traffic change 2026 vs 2025.
- Classification tree (falls more than the median store): gini vs entropy, cost complexity pruning (ccp_alpha) chosen by repeated stratified 5-fold. Metrics: confusion matrix, precision, recall, F1, ROC AUC vs majority-class baseline.
- Regression tree on the % change, pruned the same way, vs predicting the mean.
- Random Forest with OOB accuracy and feature importance to check stability.
- Each leaf = segment. Pilot and control stores randomized inside each segment (ml_pilot_assignment).
- Power simulation on real 2026 weekly traffic: stores per arm x weeks needed to detect the measured lift (ml_power).

## Limits
- Store features are few rows (one per store): trees stay shallow and results are read as rules to test, not as causes.
- The counterfactual assumes 2025 seasonality repeats in 2026.
- MLflow logging never stops the Job.
