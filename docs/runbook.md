# Runbook

Operations guide for the `daily_orchestration_job` Job: how it runs, what to do if something fails, and how to run it again.

## How it runs
- The Job has eight tasks:
  1. `run_pipeline`: Lakeflow pipeline `taco_bueno_pipeline` (bronze, silver, gold).
  2. `quality_checks`: `notebooks/04_quality_checks`.
  3. `analysis_setup`: `notebooks/analysis/00_setup_shared`.
  4. `traffic_price_promos` and 5. `occasions`: notebooks 01 and 02, in parallel.
  6. `scorecard_and_matrix`: notebook 03.
  7. `ml_evidence`: `notebooks/ml/04_ml_evidence`.
  8. `analysis_checks`: `notebooks/analysis/05_analysis_checks`.
- Each task runs only if the tasks it depends on finished successfully.
- Trigger: file arrival. The Job runs only when a new file appears in the Volume `/Volumes/workspace/taco_bueno/raw/`. One CSV arrives per day, so there is no fixed schedule.
- Only one run is allowed at a time (maximum concurrent runs = 1), so two runs do not overlap if several files arrive together.
- Retries: task 1 is retried once after a 5-minute wait. Task 2 is not retried, because if a critical check fails, repeating it does not fix it.
- Alerts: if the pipeline task fails, an email is sent to the person in charge.

## If something fails
| Where it fails | What it means | What to do |
|---|---|---|
| Task 1 (pipeline) | The pipeline did not finish: a code error, a file with an unexpected format, or an expectation that stops the load. Task 2 does not run. | Open Jobs & Pipelines > Runs, open the red run, and read the error message. Fix the cause and run again with Run now. |
| Expectation `ticket_key_not_null` | A line arrived without a store or a ticket number. The pipeline stops on purpose, because without that key the ticket cannot be identified. | Find the source file with the `source_file` column of `st_bronze_ventas`, review or fix it at the source, and run again. |
| Task 2 (checks) | A critical check did not pass and the Job ends in red. | Query the `dq_results` table (latest run by `run_ts`) to see which check failed, fix the cause, and run again. Non-critical checks are only logged and do not stop the Job. |
| Tasks 3-6 (analysis) | A notebook failed, usually a missing table or a changed column. | Open the red task, read the error, fix the notebook in the repo, Pull in the Git folder, and use Repair run (only the failed tasks run again). |
| Task 7 (ML) | Model or simulation error. | Same as above. The widget `n_boot` can be lowered to test faster. |
| Task 8 (analysis checks) | A critical analysis check failed. | Query `taco_bueno_fase3.dq_results` (latest `run_ts`). |

## How to run it again
- Normal refresh (Run now): processes only the new files. This is what is used almost every time.
- Full refresh of the pipeline: reprocesses everything from scratch. Use it only if the bronze or the streaming silver logic changes. Changes to materialized views do not need it.
- Only the analysis: Repair run from task 3, or run the notebooks by hand in order (00, 01 and 02, 03, 04, 05).
- If a file with the same name is uploaded again, Auto Loader does not process it twice. If the same content is uploaded under a different name, the `duplicate_store_date_files` check detects it.

## Contact
Berenice Del Angel De La Cruz, technical owner of the pipeline.
