# Research log

## 2026-12-14, Chicago time

### Inventory and protocol

The objective is to determine the most defensible name-association measurement for this bibliometric project. Compare sources, algorithms, ensembles, uncertainty, error and coverage disparities, calibration, selection, scale and downstream consequences. Preserve negative results, validate externally and leave the decision open if evidence is insufficient. Do not change original source data or the evaluation criteria. The prior goal was paused and the tracker rejected a second entry. This file records the new study independently.

Read PROJECT_CONTEXT.md, AGENTS.md, methods and source code at base revision 9d4324f with existing uncommitted experiments. Python 3.15.2 with NumPy, pandas and PyArrow, R 4.1.2. No production joins. Existing analyses had already inspected all three reference cohorts, subsets of four methods, WGND variants, the hybrid rule and an Ethnicolr-assisted check. The saved 301,579,295-position run covers only a subset of rules. Preserve these as prior evidence, never independent validation. Local WGND has 5,016,972 rows, of which 4,437,904 are web records with nobs=1. The 9,300,182 Author-ity rows contain predictions for first and last name pairs. Group-level source reuse means agreement cannot establish independence.

Retrieved public artifacts only. Scite required reauthentication. Used publisher and dataset sources directly. The 2025 marathon validation spreadsheet contains labels and third-party predictions but no names, so it cannot serve as our external test. SSA denied direct downloads. A dated public mirror is explicitly identified separately from WGND. Inspected schemas, name formats, roster counts and category totals to plan parsing, without computing new model results. External cohorts differ from the study population. Protocol frozen before model experiments.

### Round 1 — development and contamination audit

Ran the 127 decisions and 15 score columns in study.py on the three exposed cohorts and the matched pilot. Results in results/round1. The earlier pilot and reference totals reproduced. A mean of the four-method F vote fraction, equal-country WGND score and nomquamgender score at .90 initially led on complete bylines (1,000). Aggregate results retained for forensic comparison only.

Checked Van Buskirk et al. section on validation and their OSF source table, plus the aggregate_name_data / construct_data_resources notebooks at nbgc commit 3d4ee86. Source 36 is the exact academic benchmark. Other sources include historical Olympic records (27), Author-ity (26), Wikidata (28 and 30), scholarly and biographical collections. Grouped folds alone cannot remove this training exposure. Exclude the packaged nomquamgender score and all methods that consume it from selection and validation, including the original stack. This implements the leakage requirement and leaves the numerical screen unchanged. Preserve all source-level evidence for auditing. A separate Wikipedia baseline is diagnostic only because of plausible direct coverage of public figures.

### Round 2 — challenges fixed before external comparison

Rebuild the equal-source estimates from the OSF per-source counts after retaining only 1–21 (mainly national statistics) or 1–24 and 33–34 (also non-biographical name lists). Drop the academic/biographical sources for both cohorts simultaneously. Repeat stacking, calibration and pooling using the restricted list. Assess whether the gain survives removal of every external source except government-frequency tables, removal of older classifiers, exclusion of single-source dictionary entries, vetoing disagreement, absence of the Author-ity pair and retaining unresolved names. Measure sensitivity to country weighting, dominant sources, raw character inference, East Asian romanization ambiguity, and name-support gaps. Add Wiki-Gendersort static lookup as an inventory check. Nominal cutoffs and primary selection remain as locked.

### Round 2 results and challenges

Of 154 eligible rules, 39 passed the academic screen. The provisional multiple_lists_90 rule averaged the available restricted F shares, retaining keys in at least two sources with mean at one extreme (≤.10 or ≥.90). It gave 31 mismatches among 4,386 assigned development records. On the pilot it completed 774 papers. Relative to the hybrid's 760 it gained 105 and lost 91. It assigned only 216 of 2,225 positions in the Ethnicolr EastAsian group. That grouping is itself a prediction.

Ran diagnostics.py and selection.R. Omitting Swiss source 13 dropped complete papers to 748. Omission of source 24 increased the count to 787. Removing all five supplementary lists from the two-source rule worsened the academic upper bound to 2.18%. Complete bylines favored short teams. In 10,000 independent five-person academic resamples, the full mixed prevalence was 87.19% and the known-subset calculation gave 76.71% using 9,861 teams. The estimated complete subset prevalence was 88.67% on only 2,532 teams. Preserve both designs and policies. No threshold or eligibility change.

### Last development challenge before the seal

The simple spelling heuristic had 266 errors among 424 assigned F-reference records vs two among 1,922 M-reference. Multiplying unnormalized counts effectively repeats the training imbalance. Fit one joint penalized logistic model for common character features, another combining those features with the original restricted stack. No surname, geography or outcome. Use training-only feature selection, minimum 50 training observations, same folds, ridge penalty, eligibility screen and cutoffs. Keep the weak heuristic as evidence. This is the last selection round. Exercise the identical ranking before any external scores. Secondary checks use paired cluster resampling, block resampling, independent and within-group synthetic teams and common calibration support. Freeze source, screen and choice hashes for validation.

The joint spelling model improved the balance at the .90 cutoff but still disagreed in 121/580 assigned F and 45/1,130 assigned M records. The spelling-augmented stack at .95 completed 776 bylines with a 2.10% upper bound and therefore failed the screen. At .99 it passed with 510 bylines. Of 160 eligible decisions, 40 passed. The same rule led both restricted rounds, so the earlier paired and selection checks still apply. Freeze multiple_lists_90. The geography test will include every delegation with at least 100 records, including parse failures in those denominators. Only the non-overlapping parsed subsets address novel names. Do not select a runner-up after opening these panels.

### Held-out results and cold reproduction

The lock was created at 01:08:26 UTC on 15 December (19:08 Chicago on 14 December) before scoring the external data. The external run finished with 161 hard decisions including the excluded wiki diagnostic and 23 scores. The locked rule passed the full Paris panel but failed on novel Paris names, both Nobel panels and three eligible delegations. The 27 novel Nobel names made a 2% upper bound mathematically impossible even with perfect assignments. This is a limitation of the test design. Keep the cutoff. None of the 160 eligible rules passed even the separate novel Paris screen. No independent target-author sample is available. No replacement selected.

Moved only the newly generated feature caches to a private archive and ran bash research/gender/reproduce.sh. A clean rebuild took 99.7 seconds. All CSVs, selected identifiers and the verdict were byte-identical. Runtime reports vary. Created summary/tables.R for descriptive cross-tabulation and a plot using the sealed aggregate results. Preserved pre-study experiments under prior. No additional production processing. The new small tests covered eligibility, fallback, voting, cohort exclusion, masking, calibration, team arithmetic and missingness.

### Verification and handoff

All 78 repository tests passed, including nine new study tests. Existing fork-based tests emitted Python deprecation warnings. The offline aggregate audit checked every decision and paper row, directional counts, coverage, mixed bounds, denominator partitions, screen totals and the verdict. Rebuilding the descriptive summary from the cold replay reproduced its CSVs and plot byte for byte. The output checksum file covers the frozen aggregate results, earlier evidence and descriptive summaries. The root README now links to the study. Final disposition is no demonstrated winner. The independent author-reference requirement remains unsatisfied. A future study would need a fresh test panel.

### Exploratory follow-up on paper coverage

The project question concerns diversity on multi-author papers. Compared the previously chosen two-list rule and the earlier four-method hybrid on development records and pilot bylines only. Kept two additional scenarios for sensitivity, agreement of both rules and acceptance of either rule with a veto for opposing assignments. No thresholds changed. The sealed evaluation, held-out results and production pipeline remain unchanged. These scenarios are post hoc and have no independent validation.

For each multi-author DOI count whether at least two positions are assigned. The observed pair statistic is the fraction of distinct unordered pairs with different name associations among assigned positions. Its possible range on the full byline comes from allocating all missing positions to one code or bringing the codes as close to balance as possible. Bounds assume the assignments are correct. Each paper has equal weight. Observed means exclude papers without a pair. Bounds include every multi-author paper. Both rules agreed on 4,138 known academic records with 12 mismatches. The 569 known records assigned by only one rule had 39 mismatches. Accepting those additional records increased pilot papers with a pair from 1,104 to 1,239 of 1,725 and changed pair diversity on 231 of the 1,104 shared papers. These are measurement comparisons with no citation outcomes.

[Aggregate results](followup/team_coverage.json) · [Script](followup/team_coverage.py). Repeated the calculation, reconciled baseline counts to round 3 and checked missing-label bounds for all count combinations through seven positions. Reproduce from the repository root with the study inputs in place.

```sh
PYTHONPATH=research/gender poetry run python -B research/gender/followup/team_coverage.py > output/gender_study/coverage_check.json
cmp output/gender_study/coverage_check.json research/gender/followup/team_coverage.json
```

### 2026-12-15 · Adding nomquamgender to the four-method coverage comparison

Ran [nomquamgender_pilot](../../src/diversity_research/nomquamgender_pilot.py) on the frozen enriched pilot. Read the pinned 0.1.4 wheel dictionary offline with the project's given-name normalization and initial exclusion. Compared it with the restricted 26-source reconstruction at minimum one and two sources. Each variant uses the .10 and .90 inclusive cutoffs. The four existing votes are country-extended WGND, Genni, SexMac and SSNgender. Each combined row adds just one nomquamgender variant as a fifth vote. Any dissent means abstention. The four-method comparison is the broad rule, distinct from the more selective hybrid.

The [aggregate results](followup/nomquamgender_coverage.json) report changes relative to the four-method baseline. The packaged variant gained 371 positions and lost 9, adding 105 complete DOIs. The restricted two-source variant gained 114 positions and 52 complete DOIs without losses. Checked position alignment and reproduced prior standalone and baseline counts. Overlap between the packaged dictionary and reference cohorts precludes interpreting coverage gains as independent accuracy evidence. No new accuracy test or corpus run.

From the repository root with the [study inputs](reproduction.md) in place, run the following command. Omit the output option for aggregate JSON alone. The optional private Parquet requires a fresh file path and contains per-position evidence for all three variants.

```sh
poetry run python -B -m diversity_research.nomquamgender_pilot --output output/gender_study/nomquamgender_pilot.parquet
```
