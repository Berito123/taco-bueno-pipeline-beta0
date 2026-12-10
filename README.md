# Taco Bueno Pricing & Promotion Pipeline — Team Beta 0

Sun Holdings x Databricks x Tec de Monterrey Data Challenge 2026 — Challenge 2: Taco Bueno.

## Business objective
Answer which Taco Bueno promotions should be kept, removed, or relaunched. To do that, the pipeline turns point-of-sale (POS) files into reliable tables, and the analysis and ML layer turns those tables into evidence for each recommendation.

## Architecture
<img width="3200" height="1800" alt="architecture" src="https://github.com/user-attachments/assets/1e26df5a-852a-4f8e-8dbf-b94924329062" />


## Repository structure
```
resources/
  jobs/daily_orchestration_job.yml        Job definition (8 tasks, dependencies, retries, trigger)
  pipelines/lakeflow_pipeline.yml         Lakeflow pipeline configuration
src/transformations/
  bronze/st_bronze_ventas.py              Incremental CSV ingestion with Auto Loader
  silver/st_silver_ventas.py              Cleaning, types, ticket_id, line classification, expectations
  silver/mv_silver_tickets.sql            One row per ticket (business date, local hour, raw channel)
  gold/mv_gold_*.sql                      Business tables (day, store, hour, item, promotions)
  gold/ref_promo_calendar.sql             Public promotion calendar
  gold/ref_pos_promo_codes.sql            POS codes for each promotion (old and new code formats)
notebooks/
  04_quality_checks.py                    Data quality checks that run after the pipeline
  analysis/00_setup_shared.py             Shared analysis tables built from the pipeline
  analysis/01_traffic_price_promos.py     Traffic, price change and promotion lift
  analysis/02_occasions.py                Occasions, dayparts and events
  analysis/03_final_scorecard_and_matrix.py  Promotion scorecard, decision matrix, impact estimate
  analysis/05_analysis_checks.py          Checks on the analysis and ML outputs
  ml/04_ml_evidence.py                    Bootstrap, placebo, counterfactual model, forecast, store trees, pilot design
docs/                                     Architecture, tables, data quality, runbook, best practices, decisions, analysis, ML
```

Naming convention: `st_` = streaming table (processes only new data), `mv_` = materialized view (precomputed result that refreshes incrementally), `ml_` = output table of the ML notebook.

## How to run it
1. Requirements: a Databricks workspace with Unity Catalog and the POS CSV files in a Volume (by default `/Volumes/workspace/taco_bueno/raw/`). The data is not included in this repository.
2. Connect this repository as a Git folder (Workspace > Create > Git folder).
3. Create the pipeline: Jobs & Pipelines > Create > ETL pipeline. Source code: `src/transformations`. Catalog `workspace`, schema `taco_bueno_pipeline`. Optional setting: `raw_path`.
4. Create the Job from `resources/jobs/daily_orchestration_job.yml`. Task flow:
   `run_pipeline` > `quality_checks` > `analysis_setup` > (`traffic_price_promos` and `occasions` in parallel) > `scorecard_and_matrix` > `ml_evidence` > `analysis_checks`.
   The ML task uses a serverless environment with scikit-learn and scipy.
5. Alternatively, deploy the definitions in `resources/` with Databricks Asset Bundles.

## Tables
See [docs/tables.md](docs/tables.md).

## Data quality
Three layers: expectations inside the pipeline (log, drop the row, or stop the load), checks in `04_quality_checks` after the pipeline, and checks in `analysis/05_analysis_checks` after the analysis and ML tasks. Both notebooks save their results in `dq_results` and stop the Job if a critical check fails. See [docs/data_quality.md](docs/data_quality.md).

## Analysis and ML
- Analysis notebooks read only from the pipeline tables and are parameterized with widgets.
- Business date = POS date + 1 day, local hour = POS hour + 1. Comparable stores only, same window in both years.
- Evidence: store-block bootstrap confidence intervals, placebo test, Monte Carlo impact simulation.
- Counterfactual model (Ridge, CART, Random Forest, gradient boosting) with time-series cross-validation, bias-variance curves and permutation importance.
- 26-week forecast, pruned decision trees to segment stores, and a randomized pilot design with a power simulation.
- Runs are logged to MLflow.
See [docs/analysis.md](docs/analysis.md) and [docs/ml_model.md](docs/ml_model.md).

## Best practices
Streaming tables with Auto Loader, materialized views, liquid clustering, expectations, idempotency, and orchestration with retries. See [docs/best_practices.md](docs/best_practices.md).

## Design decisions
See [docs/decisiones.md](docs/decisiones.md).

## Operations
See [docs/runbook.md](docs/runbook.md).

## Final presentation and video
Link drive - https://drive.google.com/drive/folders/1j_iqoFDmq_NBc3H1SF9ZMJzWjP6wFrC8?usp=drive_link

## Team Beta 0
Berenice Del Angel De La Cruz
Ana Paola Mejia Rodriguez
Sherlyn Castano Garcia
Thania Yu Ting Chen Kuang
