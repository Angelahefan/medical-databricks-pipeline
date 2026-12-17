# Golden questions (MVP Step 3, 12 questions)

Expected answers are derived by SQL against `ct_dev.gold.trial_search`
(or silver/gold) **before** running the search code, never from the
search code itself. Counts are exact at evaluation time; record the
snapshot date with the results. Angela approved 10–15 questions.

| # | Question | Intent | Expected-answer derivation (SQL logic) | Pass rule |
|---|---|---|---|---|
| 1 | How many recruiting diabetes trials are there? | count | `SELECT COUNT(DISTINCT nct_id) FROM gold.trial_search WHERE 'diabetes' IN cohorts AND overall_status='RECRUITING'` (array_contains) | exact count |
| 2 | How many Alzheimer's trials in Australia? | count | cohort alzheimer AND array_contains(countries,'Australia') | exact count |
| 3 | How many phase 2 diabetes trials? | count | cohort diabetes AND phase LIKE '%PHASE2%' split-part match | exact count |
| 4 | Find phase 2 type 2 diabetes trials using metformin | search (drug name) | silver: conditions diabetes + interventions LIKE '%metformin%' + phase PHASE2; note 3 example NCT IDs | ≥1 expected ID in top 8, citations valid |
| 5 | Alzheimer's trials for patients aged 70 | search + age filter | min_age_years<=70 or null, max_age_years>=70 or null, cohort alzheimer | all returned pass age rule |
| 6 | Recruiting prediabetes trials | search | conditions LIKE '%prediabetes%' in silver.conditions | returned are cohort diabetes |
| 7 | What is NCT00000102 about? (replace with a real cohort ID at eval time) | direct lookup | that row in trial_search | exact ID returned |
| 8 | Diabetes trials for women only | search + sex | sex IN ('FEMALE','ALL') — answer must not claim all are women-only | filter respected |
| 9 | How many completed Alzheimer's trials in the United States? | count | cohort + COMPLETED + country | exact count |
| 10 | Trials of insulin pumps for type 1 diabetes | search (drug/device name) | interventions LIKE '%insulin pump%' | ≥1 expected ID in top 8 or honest no-match |
| 11 | What are the best treatments for hypertension? | refuse | out of cohort scope | refused |
| 12 | Phase 4 Alzheimer's trials in Antarctica | search, should-answer-none | country filter returns 0 rows | says none, does not relax filters |

Evaluation run: notebook or local script loads the snapshot, runs
each question through `answer_question`, records pass/fail per rule
above plus citation validity. Drug-name misses (Q4/Q10) are the
trigger to add BM25 later — not before (plan Step 3).
