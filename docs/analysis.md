# Analysis layer

Notebooks in `notebooks/analysis`. Schema `workspace.taco_bueno_fase3`. Run by the Job after the pipeline checks.

| Notebook | Question | Main tables |
|---|---|---|
| 00_setup_shared | Shared definitions for every analysis | comparable_stores, tickets, store_day, day_index |
| 01_traffic_price_promos | Where and when is traffic lost? Do prices and promos explain it? | hole_map, item_elasticity, promo_lift, promo_metrics, promo_day_simulation |
| 02_occasions | Which consumption occasions exist and how big are they? | occasion_summary, occasion_items, store_profiles |
| 03_final_scorecard_and_matrix | What to maximize, transform, eliminate or launch, and what is it worth? | deck_numbers, promo_scorecard, occasion_matrix, promo_calendar, impact_estimate |
| 05_analysis_checks | Are the outputs consistent? | dq_results |

## Story
1. Traffic falls, sales hold because the average ticket rises.
2. The loss is concentrated in specific days and dayparts, the weekend falls the most and has no promo.
3. Current promos defend traffic but bring small tickets.
4. Proposal: one promo per consumption occasion, piloted against control stores.

## Wording
- "Estimated people", not "people".
- "Associated with", not "caused", unless a test supports it (difference-in-differences, counterfactual, placebo).
- Impact is a range, never one number.

## Limitations
- No 2024 data and no external data (competition, weather, local economy).
- Two POS systems: item and discount records are not fully comparable across years.
- Channel only reliable on the new POS.
- New promos have not run yet: their impact is a scenario until the pilot.
