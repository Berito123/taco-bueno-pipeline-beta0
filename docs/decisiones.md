# Design decisions and their reasons

Each decision explains what was done and why, so it can be defended.

1. **Bronze with Auto Loader and everything as text.** Files arrive in 3 formats and sometimes with new columns. If they were stored with types from the start, an unexpected file would break the load. Stored as text, nothing is lost and the cleaning happens in silver. The source file (`source_file`) is also stored, to trace every piece of data.
2. **Auto Loader instead of rereading everything.** It processes only new files. If the same file is uploaded again with the same name, it is not duplicated.
3. **Join the 3 formats by column name.** The column order changes between formats, but the names do not. Joining by name avoids mixing up data.
4. **Ticket identifier (store + date + ticket number).** The system has no unique key, and the ticket number repeats across stores and days. Without our own identifier, tickets cannot be counted and the average ticket cannot be calculated.
5. **Amount per line according to its type.** Promotions appear as lines with a negative price, and modifiers or combo components with a price of zero. If all lines were added the same way, sales would come out wrong. That is why each line is classified (`line_type`) and its amount (`line_amount`) depends on that type.
6. **Do not use the POS Total column to measure sales.** Its meaning changes between periods (with and without tax), so comparing it across dates would be misleading. Sales are calculated with `line_amount`.
7. **Expectations with different severity.** One failure stops the pipeline (the ticket key is missing, because without it the process cannot continue), one drops rows (invalid date), and four only log, so the problem is visible without losing data.
8. **Gold as materialized views.** They are precomputed tables for the business and refresh incrementally when possible, so the dashboard reads small, fast tables.
9. **Job with dependent tasks.** Pipeline, then quality checks, then the analysis layer (00, then 01 and 02 in parallel, then 03), the ML notebook and the analysis checks. Each task runs only if the previous one succeeded. If something fails, the Job turns red and an email is sent.
10. **File-arrival trigger.** One file arrives per day, so the Job runs only when there is new data, without depending on a fixed schedule.
11. **One run at a time.** It prevents two runs from overlapping if several files arrive together.
12. **Descriptive comparison of promotions.** `mv_gold_promo_performance` compares each promotion against the 4 weeks before and after. It does not separate the effect of the promotion from the effect of the season. The analysis layer does that with a difference-in-differences index (decision 17) and the ML notebook with a counterfactual model (decision 20).
13. **Business date = sale_date + 1.** The raw Date column is one day behind: it does not match the file names, closed holidays appear one day early, and Taco Tuesday appeared on Mondays. Weekdays in gold and in the analysis layer use `business_date`. `sale_date` is kept for traceability.
14. **Local hour = POS hour + 1.** The POS clock runs one hour behind the published store hours. There is no breakfast occasion: the first block is the opening and early lunch.
15. **Promotion codes in one reference table.** `ref_pos_promo_codes` lists both code formats of each recurring promotion (the format changed in July 2026), so every notebook flags promo tickets the same way.
16. **Comparable stores and excluded days.** Year-over-year comparisons use stores open in both years, the same window (1 Feb - 27 Sep) and leave out Thanksgiving, Christmas and the January 2026 winter storm.
17. **Promo lift as difference-in-differences.** The promo day is compared with nearby weekdays of the same month, and that ratio is compared with the year before. This removes the season.
18. **Product analysis only within the new POS.** The POS change in December 2025 changed how items, drinks and discounts are recorded, so item mix and elasticity across both systems are read with care. Ticket counts are not affected.
19. **Discounts are correlation, not cause.** The share of discounted tickets fell between years, but store by store the drop is not linked to the traffic loss, so it is not presented as the cause.
20. **Counterfactual model without price.** To measure the July 2026 price change, the model learns traffic from calendar features only (weekday, week, month, events, paydays), relative to each store's level, and is validated on the last weeks before the change. A placebo date checks that the method does not invent effects.
21. **Temporal validation, not random K-fold, for time series.** Random folds would train on the future. Store-level models (segmentation) do use K-fold because stores are independent.
22. **Bootstrap by store.** Days of the same store are correlated, so confidence intervals resample whole stores.
23. **Pruned trees instead of k-means for store profiles.** k-means separated stores poorly. A pruned tree gives rules a manager can apply, and pilot and control stores are randomized inside each rule.
24. **Impact as a distribution.** New promos have not run yet, so their impact is a Monte Carlo range anchored on the one promo we could measure, and every new promo is proposed as a pilot with control stores.
