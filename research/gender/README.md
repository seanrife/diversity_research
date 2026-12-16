# Can name-based gender associations support a study of team diversity?

**Methodological report · 14 December 2026**

On December 15 the project chose standalone packaged nomquamgender for primary gender classification. The findings below document the earlier methods comparison. [Current project decision](../../docs/decisions.md#primary-gender-classification)

[Reproduction instructions](reproduction.md) · [Frozen protocol](protocol.md) · [Research log](log.md) · [Results for every eligible method](summary/methods.csv) · [External verdict](results/external/verdict.json)

## Decision

**The evidence does not support a single general-purpose winner.** A rule based on at least two name lists and a strong average association passed the overall multilingual test. Its coverage and accuracy deteriorated for unfamiliar names and varied substantially across delegations. The researcher test was too small and unrepresentative to establish transfer to our authors. No eligible method cleared the unfamiliar-name test on the larger multilingual panel.

For the proposed bibliometric analysis, keep every eligible DOI and every observed author position in the measurement frame. Preserve missing and conflicting evidence. Report how many papers can be established as having both name associations, how many have complete single-association bylines and how many remain indeterminate. Show the implied range for the full cohort alongside any subset estimate. Treat binary name associations as an exploratory construct. Defer a primary association between author gender diversity and citation outcomes pending relevant validation and a decision about the study population. No change has been made to the production pipeline.

If an exploratory comparison is needed now, report the locked two-source rule, the prior hybrid, stringent WGND country consensus and the broad no-dissent rule side by side on the same DOI frame. Their differences reveal sensitivity to selection and reference composition. None warrants replacing a person's own description of their gender. Binary labels omit other identities and can misrecognize people even when an external label agrees. See the [study of differential misrecognition](https://pubmed.ncbi.nlm.nih.gov/37069295/).

![The selected rule misses the geographic criteria for three delegations. Complete bylines fall from 73.9% for single authors to 7.4% for teams of 11 or more.](summary/selection.png)

The left panel shows all 32 delegations with at least 100 records. Points overlap at zero observed mismatches. The right panel uses the 2,035 nonempty pilot bylines. The main paper denominator also includes 13 empty bylines. [Delegation counts](summary/delegations.csv) · [Paper counts](summary/pilot.csv)

## What was measured

The target is the enriched Scite citation frame incorporating both OpenAlex rounds and ORCID. An author position counts once per appearance. A complete DOI has a nonempty byline and an assignment for **every** recorded position. An incomplete or empty export may already miss authors. Completeness here describes the recorded byline. No source provides a gold standard for the target frame.

| Role | Data | Interpretation |
| --- | --- | --- |
| Development | [Santamaría and Mihaljević](https://peerj.com/articles/cs-156/), 7,076 academic benchmark records, 5,779 with F/M annotations | Multiple sources, including research bibliographies. Used for screening and training. The other 1,297 contribute only to assignment audits. |
| Development checks | [32,968 clinical trialists](https://doi.org/10.1371/journal.pdig.0000456) and [6,131 Swiss physicians](https://pubmed.ncbi.nlm.nih.gov/34629970/) | Previously inspected. Preserve published name frequencies once, ignore third-party predictions. Given names only, so the full-pair lookup cannot contribute. |
| Coverage and selection | [Matched enriched pilot](../../docs/methods.md#repeat-the-agreement-pilot-on-the-final-enriched-bylines), 2,048 distinct DOIs and 10,336 positions | Same eight blocks of 256 papers, seed 20261206. Position keys aligned exactly across pilot exports. The historical pilot is a clustered sample with limited precision. It cannot measure accuracy. |
| Locked external test | [Réseau Canopé, Paris 2024](https://www.data.gouv.fr/datasets/les-athletes-des-jeux-olympiques-de-paris-2024), 11,110 unique roster links | IOC-derived roster category and represented delegation. Names from sport, with different composition from scholarship. Delegation alone cannot establish ancestry or language. |
| Locked researcher check | [Nobel Prize API](https://api.nobelprize.org/2.1/laureates?limit=2000), 765 distinct individual laureates | Physics, chemistry, physiology or medicine and economic sciences. First qualifying prize used for grouping. Only 29 F references. Selection by historical recognition limits validity. [Provider terms](https://www.nobelprize.org/about/terms-of-use-for-api-nobelprize-org-and-data-nobelprize-org/) |
| Lexical diagnostic | [Faker 33.3.1](https://pypi.org/project/Faker/33.3.1/), 8,441 name–locale entries across 16 providers | Literal male and female lists, deduplicated within provider. The 54 names present on both sides are unresolved. Tests spelling and script support, with no claim about individual speakers or population frequencies. |

The external sources were reserved before evaluating methods. Their labels were never fitted or used to select a cutoff. They test generalization to independent records on file. They cannot establish self-identification or independence from every upstream dictionary. One [additional public validation release](https://pmc.ncbi.nlm.nih.gov/articles/PMC13672574/) lacked names in the available comparison table. No adequately diverse, independently labeled sample of this corpus was available.

## Design and safeguards

**Frozen choices.** For each rule, coverage is assigned divided by known, conditional mismatch is wrong divided by assigned, and failure is wrong plus unassigned divided by known. Conditional accuracy is one minus mismatch. Unassigned records remain unknown. All proportions refer to the named reference labels. An undefined conditional rate is left blank.

The [protocol](protocol.md) specified at least 50% academic coverage and a one-sided 95% upper mismatch bound of at most 2%. Among passers, maximize complete pilot papers, then positions, then minimize mismatch, with a final alphabetical tie break. The screen is an investigator choice. A 2% error probability per independent position gives about a 9.6% chance of at least one error across five. Errors can also be correlated. To recommend a general winner we required both external person panels and both unfamiliar-name subsets to pass, at least 50% coverage and at most 5% observed mismatch in every eligible Paris delegation, and a relevant independent author reference. Only one candidate was locked for confirmation. No substitution after the test.

The Wilson calculation substitutes the Kish effective size, (sum of cluster counts)² divided by the sum of squared cluster counts, among assigned records. This downweights repeated names. It is a screening approximation with no exact cluster, selection or multiplicity guarantee. Paired uncertainty uses 2,000 resamples of first-token clusters and 10,000 resamples of pilot blocks with replacement. The eight blocks make the latter particularly tentative. Intervals are percentile ranges without multiple-comparison adjustment.

**Prevention of leakage.** First-token keys use case folding, spacing normalization, transliteration and removal of non-alphanumeric characters. Five deterministic hash folds keep identical keys together. Only known academic labels train fitted models. Each such prediction uses its other four folds. Clinical, pilot and external predictions use the full academic fit. No geography, field, publication date, citation count or predicted name origin enters the fitted design. Unknown academic labels never enter training. Novel subsets exclude all seen development keys, including the pilot and both clinical cohorts, and any Author-ity full-pair hit. These are novel relative to the evaluation workflow. A reference dictionary must generally contain the name to classify it. Spelling variants and pre-existing upstream overlap can still escape the checks.

**A material contamination finding.** The packaged [nomquamgender](https://github.com/ianvanbuskirk/nomquamgender) score covered 5,778 of 5,779 known development records before thresholding. The [source inventory](https://osf.io/download/qyts2/) identifies the academic benchmark itself as source 36, Author-ity as 26 and historical Olympic records as 27. Cross-validation alone leaves these entries visible. We preserved [round 1](results/round1) and removed the packaged results and their source counts from every eligible lookup, score and model. The same pooled .90 rule went from 1,000 complete papers and 41/5,069 mismatches to 968 and 75/4,874, failing the unchanged screen. Removing several sources together measures their combined influence. It does not isolate the effect of source 36.

[Round 2](results/round2) rebuilt scores from [per-source values](https://osf.io/tz38q/) following the [authors' construction code](https://github.com/ianvanbuskirk/nbgc/blob/3d4ee86bee8be585682762a793db07a9fedfd721/notebooks/construct_data_resources.ipynb). The main variant kept sources 1–24, 33 and 34. It excludes every ID from 25 through 32 and 35–36 before deciding which key matches. Filtering at this step prevents an excluded-only entry from suppressing first-token fallback. The restricted pool still includes Michael, Facebook-derived and other curated lists alongside national statistics. Many sources share inputs. Two source IDs need not represent independent observations. [Original research](https://ojs.aaai.org/index.php/ICWSM/article/view/22195)

**Final challenge.** A character count heuristic overemphasized the larger training class. At .90 it mislabeled 266/424 assigned F references and 2/1,922 M references. [Round 3](results/round3) fit common spelling features jointly with one intercept, reducing those rates to 121/580 and 45/1,130. Adding spelling to the fitted ensemble at .95 completed 776 papers, but its upper bound was 2.10%. At .99 it passed on 510 papers. No threshold was moved. The [lock](lock.json) records code, inputs, screens and the unchanged leading rule before external scoring. Of 160 eligible decision variants, 40 passed development. Some variants give identical decisions. A separate static Wikipedia diagnostic was excluded because of plausible direct exposure to public figures.

## Sources and algorithms

The [implementation guide](methods.md) details all identifiers, input versions and source dependence. Standard lookups use exact normalized given names, then the first whitespace token only if the exact entry is absent. Leading initials generally remain unresolved. Genni requires a pair to retrieve a stored result. An abstention does not count as dissent.

**Locked rule, `multiple_lists_90`.** Transliterate candidate given-name strings for the restricted source table. For the first matching key, calculate each contributing source's F mass divided by its F plus M mass. Average those shares equally and round to three decimals. Require at least two source IDs. Assign F for a mean of at least .90, M at most .10, otherwise abstain. One large source gets the same influence as one small source. A single-source exact match abstains even if a shorter token has more sources. The threshold describes evidence concentration. It offers no guaranteed 90% probability for an author.

### Comparison on the same inputs

Pilot coverage is the percent of recorded positions assigned. Complete counts are out of 2,048 DOIs. Each benchmark cell gives **coverage / conditional mismatch**, both in percent. The last column uses 3,444 unfamiliar Paris records. Dashes indicate no assignments.

| Rule | Pilot % | Complete | Academic | Paris | Unfamiliar Paris |
| --- | ---: | ---: | ---: | ---: | ---: |
| WGND strict | 22.26 | 104 | 23.95 / 2.82 | 27.26 / 2.18 | 43.82 / 3.78 |
| WGND strict plus country consensus | 58.60 | 728 | 74.67 / 1.07 | 71.49 / 1.07 | 57.46 / 3.34 |
| WGND strong country evidence only | 47.31 | 561 | 63.90 / 0.22 | 61.18 / 0.29 | 33.71 / 0.78 |
| WGND pooled government .90 | 60.31 | 843 | 79.56 / 1.39 | 77.61 / 1.57 | 58.30 / 3.29 |
| Genni full-pair lookup | 21.84 | 126 | 57.93 / 1.28 | 8.39 / 2.04 | 0 / — |
| SexMac | 53.43 | 682 | 72.37 / 1.48 | 67.02 / 2.44 | 37.14 / 5.39 |
| SSNgender | 51.67 | 626 | 66.72 / 1.58 | 66.00 / 2.10 | 36.96 / 4.63 |
| Michael dictionary | 55.27 | 745 | 74.44 / 1.42 | 67.92 / 2.37 | 38.68 / 5.18 |
| US SSA mirror .90 | 52.25 | 651 | 69.74 / 2.73 | 68.34 / 2.05 | 39.69 / 4.54 |
| Four methods, any unopposed label | 68.21 | 992 | 87.06 / 2.29 | 82.13 / 2.78 | 67.51 / 5.25 |
| Four methods, two or more unopposed | 54.91 | 700 | 75.10 / 0.71 | 67.81 / 1.06 | 40.77 / 2.21 |
| Four methods, simple majority | 68.45 | 1,007 | 87.52 / 2.31 | 82.29 / 2.82 | 67.60 / 5.24 |
| Prior hybrid | 56.94 | 760 | 77.16 / 0.72 | 69.68 / 1.07 | 44.34 / 2.10 |
| Fitted stack .95 | 58.56 | 760 | 77.50 / 0.69 | 70.41 / 0.93 | 47.44 / 2.26 |
| Pooled scores .90 | 64.76 | 968 | 84.34 / 1.54 | 80.56 / 1.65 | 67.77 / 3.77 |
| Restricted lists, one allowed .90 | 59.34 | 845 | 80.12 / 1.08 | 76.89 / 1.18 | 61.56 / 2.92 |
| **Restricted lists, at least two .90** | **56.49** | **774** | **75.90 / 0.71** | **73.13 / 0.87** | **53.51 / 1.84** |
| At least two .95 | 53.38 | 681 | 71.22 / 0.44 | 68.82 / 0.58 | 49.51 / 1.70 |
| At least two .99 | 47.81 | 532 | 63.19 / 0.38 | 61.06 / 0.37 | 44.48 / 1.37 |

[Full comparison including failures and counts](summary/methods.csv) · [Development tradeoff frontier](results/external/development_frontier.csv). Genni's zero novel coverage follows directly from excluding every full-pair match.

### What the comparisons reveal

* The locked rule gained 105 complete papers relative to the hybrid and lost 91. Its net gain was 0.68 percentage points, with a block bootstrap range of −0.10 to +1.42 points. It assigned 46 fewer positions. On academics its conditional mismatch difference was −0.011 points, with a paired range of −0.32 to +0.29. Among the 248 assignments unique to the locked rule, 19 disagreed with the reference. Among the hybrid's 321 unique assignments, 20 disagreed. Most disagreements occur where the two methods differ in coverage. [Paired papers](results/checks/paired_papers.csv) · [Paired academics](results/checks/paired.csv)
* On Paris the locked rule gained 3.46 coverage points over the hybrid, with a paired range of +2.46 to +4.49. The conditional mismatch difference of −0.20 points had a range of −0.47 to +0.05. The broader four-method rule made 1,164 assignments the locked rule withheld, of which 184 disagreed. Permitting single-source list entries added 418 assignments with 30 mismatches. These are substantially riskier margins than either average. [External paired comparisons](results/external/paired.csv)
* Removing individual sources moved complete bylines from 748 without Swiss statistics to 787 without the Kantrowitz list. Removing all five supplementary lists from the two-source rule gave 770 complete bylines and 43/4,382 academic mismatches with a 2.18% upper bound. Source composition matters even when methods have similar average coverage. [Source removal tests](results/checks/source_removal.csv)
* The clinical checks were favorable for the locked rule, with 92/28,860 mismatches in trialists and 15/5,470 in physicians, covering 87.54% and 89.22%. Restricting academics to known records without an Author-ity pair left 12/1,254 mismatches and 66.35% coverage. Among the 1,297 unknown academic annotations, 678 received an assignment whose correctness is unobserved. [Development counts](results/round3/decisions.csv)

## Independent tests of the locked rule

| Panel | Assigned / eligible | Coverage | Mismatches | Conditional accuracy | Upper mismatch bound | Screen |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Academic development | 4,386 / 5,779 | 75.90% | 31 | 99.29% | 1.79% | Pass |
| Paris | 8,125 / 11,110 | 73.13% | 71 | 99.13% | 1.44% | Pass |
| Paris unfamiliar | 1,843 / 3,444 | 53.51% | 34 | 98.16% | 2.62% | Fail |
| Nobel | 698 / 765 | 91.24% | 1 | 99.86% | 2.80% | Fail |
| Nobel unfamiliar | 17 / 27 | 62.96% | 0 | 100% | 13.73% | Fail |

**The high accuracy percentages describe selected cases.** Across all Paris records 8,054/11,110 received the reference category. The remaining 27.51% either differed or lacked an assignment. On unfamiliar Paris names the corresponding failure rate was 47.47%. Of the 160 eligible variants, 64 passed the numerical screen on the full roster, zero on unfamiliar Paris names and zero on either Nobel panel. This is descriptive evidence about the alternatives, with no new model selection. [Screen counts](summary/screens.csv) · [All selected-rule counts](summary/selected.csv)

The Paris parser accepts an uppercase surname prefix followed by given-name tokens. It abstained on 437 records, retained in the full denominator. Coverage among the other 10,673 was 76.13%. Among parsed records, 7,128 had a first-token key seen in development, 1,092 matched an Author-ity pair and 991 met both conditions, leaving 3,444 novel records. For Nobel the analogous counts were 705, 331 and 298. A key or pair hit is a potential exposure, never proof of a shared person. Parsing errors can survive the rule. [Overlap checks](results/external/overlap.csv)

The Nobel criterion was structurally underpowered. With no errors the Wilson upper bound drops to 2% only at roughly 133 effective assignments. Even perfect coverage of 27 unfamiliar laureates could not meet it. Across all 698 assigned laureates repeated keys reduced the effective size to 104.2. This failure is evidence of inadequate precision. It cannot establish a high error rate. The larger unfamiliar Paris panel still failed independently, and the thresholds have been left as specified.

### Distribution of error and abstention

The Paris rule assigned 3,958/5,455 F records with 44 disagreements (1.11%) and 4,167/5,655 M records with 27 disagreements (0.65%). Among unfamiliar names, mismatch rose to 2.03% and 1.64% respectively. Coverage on compound Paris names was 54.23%, compared with 78.52% on simple names. Country and name-form gaps may reflect script conversion, format, migration, frequency, changing naming conventions or imbalanced reference data. These comparisons cannot identify their causes.

| Paris delegation | Assigned / total | Coverage | Mismatch among assigned |
| --- | ---: | ---: | ---: |
| China | 42 / 398 | 10.55% | 5 / 42 (11.90%) |
| South Korea | 32 / 147 | 21.77% | 2 / 32 (6.25%) |
| India | 64 / 112 | 57.14% | 4 / 64 (6.25%) |
| Japan | 252 / 431 | 58.47% | 4 / 252 (1.59%) |
| United States | 490 / 619 | 79.16% | 15 / 490 (3.06%) |
| Germany | 411 / 457 | 89.93% | 1 / 411 (0.24%) |

Three of 32 eligible delegations missed the observed error criterion. Two also missed the coverage criterion. Many denominators are small even within large delegations. A zero observed error count is compatible with nontrivial risk. Smaller delegations remain in overall totals. [Every eligible delegation and directional counts](summary/delegations.csv)

The lexical test assigned 4,279/8,387 unambiguous list entries with 91 disagreements. British English had 343/364 assignments with no observed disagreement. Turkish had 348/1,485 with 64 disagreements, Hindi 28/323 with zero and Tamil 3/943 with zero. Non-ASCII entries across providers had 21.13% coverage and 4.88% mismatch, compared with 75.56% and 1.55% for simple ASCII entries. List sizes, curation quality, frequency and script differ. These do not estimate error rates for speakers. The roster's Türkiye delegation, for example, had zero errors among 86 assigned records. Its sample answers a different question. [Provider comparisons](summary/selected.csv)

## Are the scores usable as probabilities?

A score predicts the reference F category on records where it exists. Lower Brier loss, negative log likelihood and expected absolute calibration gap are preferable. Log loss clips probabilities to [0.000001, 0.999999] and calibration uses ten equal-width bins. The following comparisons use the **same 7,648 Paris records** and the corresponding **1,351 unfamiliar records** where all listed methods score. The constant baseline uses the development F proportion, about .341.

| Score | Paris Brier | Paris log loss | Paris gap | Unfamiliar Brier | Unfamiliar log loss | Unfamiliar gap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Training prevalence | .2721 | .7399 | .1490 | .2994 | .7964 | .2346 |
| Fraction of available F votes | .0244 | .3147 | .0244 | .0500 | .6457 | .0485 |
| Pooled WGND government mass | .0199 | .0903 | .0097 | .0397 | .2309 | .0282 |
| Restricted list mean | .0187 | .0802 | .0039 | .0362 | .1920 | .0182 |
| Logistic recalibration of list mean | .0200 | .0885 | .0200 | .0380 | .1548 | .0347 |
| Equal available-score blend | .0186 | .0789 | .0078 | .0371 | .1947 | .0198 |
| Fitted stack | .0195 | .0758 | .0112 | .0383 | .1489 | .0232 |

On the common academic support, the stack had Brier .0127 and gap .0020. The advantage depended on metric and cohort. A hard vote fraction can give zero probability to a category that occurs. The log-loss penalty for this is substantial. Recalibration on academics did not reliably improve transport. [Development comparison](results/checks/shared_scores.csv) · [External comparison](results/external/shared_scores.csv)

On its own support the two-list mean scored 9,334 Paris records before thresholding, with gap .0068 overall and .0251 on unfamiliar names. This aggregate conceals gaps of .144 in China (253 scored) and .161 in South Korea (58 scored). On 104 records in the [.5, .6) bin the mean score was .541 and observed fraction .663. The stack scored 10,003 Paris records, with gap .0311 overall and .0667 on unfamiliar names. Score availability expands coverage but carries substantial uncertainty. None of these results justifies treating raw weights or consensus votes as calibrated probabilities for the citation corpus. [All supports](results/external/calibration.csv) · [Reliability bins](results/external/bins.csv)

## How missing classifications affect the research question

**Real paper selection.** The locked rule assigned 5,839 of 10,336 positions. There were 774 complete papers, 889 partially classified papers and 385 with no assignments including the 13 empty bylines. Complete papers averaged 2.85 positions versus 5.05 overall. Retention fell from 229/310 single-author papers to 7/94 papers with 11 or more positions. Only 545/1,725 multi-author papers were complete.

Retention varied from 203/443 before 2000 to 142/520 in 2020 or later. Fourteen dates and 25 fields were missing and retained as such. For example, Social Sciences retained 76/122 papers, Medicine 140/420 and Engineering 81/292. The pilot's Ethnicolr top-name groups also showed a sharp difference, with 216/2,225 assigned positions in the EastAsian group versus 1,376/1,476 in British. These are noisy, correlated name predictions useful for detecting selective coverage. They cannot validate geography or identity. [Selection summaries](results/checks/selection.csv) · [Pilot grouping](results/round3/pilot_origin.csv)

All sampled papers had observed, positive Scite statement totals. The overall mean was 31.34, compared with 34.18 in complete papers and 29.61 in excluded papers. Differences can reflect team size, field, era and other selection. This is neither a citation effect nor a count of unique citing works. No inference about uncited papers is possible here. An outcome study needs a defined frame that retains zero counts, separates missing coverage and fixes the citation window.

**Partial identification.** Conditional on accepting the observed assignments as correct, 631 multi-author papers already show both associations, 264 are completely classified with one association and 830 are unresolved. The all-team mixed proportion can therefore range from **36.58% to 84.70%**. Among the 545 complete multi-author papers alone it is 281/545 (51.56%). Similarly, the fraction F among assigned positions is 30.96%, with a possible all-position range of 17.49% to 61.00%. These are missing-data bounds. Misclassified positions or missing authors can widen the uncertainty. An unknown is never a third demographic category.

**Synthetic checks.** For each panel and team size 2, 5 and 10, we sampled 10,000 teams with replacement, either independently or within one reference source, delegation or prize category drawn in proportion to size. Each policy uses identical draws. The available subset requires at least two observations. Mixed means at least one of each reference category. Distinct-pair diversity is the fraction of unordered pairs with different labels, equal to 2FM / [n(n−1)]. For scores, expected mixed is one minus the product of the F probabilities minus the product of their complements. Expected pair diversity averages pᵢ(1−pⱼ) + pⱼ(1−pᵢ) over pairs. Both calculations assume independent uncertainties. Missing scores stay missing.

| Five positions sampled within group | Used / 10,000 | Reference mixed, all | Reference mixed, retained | Estimated mixed | Pair diversity, all → estimated |
| --- | ---: | ---: | ---: | ---: | ---: |
| Academic, complete hard assignments | 3,289 | 83.27% | 78.87% | 78.84% | .430 → .400 |
| Academic, available hard assignments | 9,657 | 83.27% | 83.36% | 73.45% | .430 → .438 |
| Academic, complete stack scores | 8,557 | 83.27% | 82.56% | 83.49% | .430 → .430 |
| Paris, complete hard assignments | 3,389 | 90.14% | 90.68% | 90.65% | .474 → .477 |
| Paris, available hard assignments | 8,959 | 90.14% | 90.68% | 80.30% | .474 → .476 |
| Nobel, complete stack scores | 8,483 | 17.69% | 18.54% | 23.44% | .074 → .099 |

For the academic complete subset almost all the mixed-prevalence difference arose from who remained. With partial labels the team can look homogeneous simply because a missing member carried the other category. Pair diversity was less affected in some scenarios. The stack looked promising for academic teams but overstated mixed prevalence for the highly imbalanced Nobel panel. Simulations cannot reproduce collaboration patterns, correlated mistakes, repeated authors or geographic composition in the actual citation data. [Development simulations](results/checks/simulation.csv) · [External simulations](results/external/simulation.csv)

For a future model, compare mixed status and distinct-pair diversity separately. Assess coefficient sensitivity to missing-data scenarios and directional errors by field, time and team size. Standardization or inverse-probability weighting requires overlap and defensible assumptions about missingness. With 7/94 complete large teams and very low assignment in some groups, weighting alone offers little reassurance. Probability propagation or multiple imputation would need subgroup calibration, validation under missingness, correlated draws for shared authors or keys and an uncertainty interval across replicates. These are proposals pending agreement on estimands.

## Scale, reproducibility and remaining evidence

The [previous full-corpus audit](prior/full_consensus.json) evaluated 301,579,295 positions on 69,851,862 DOIs. Accepting any unopposed label from the four methods with strict WGND covered 71.64% of positions and 49.07% of papers completely. Extending mixed WGND keys with country consensus raised these to 72.33% and 50.37%. It gained 912,727 complete bylines and lost 6,158. This measures yield. There are no full-corpus accuracy labels. The locked rule ran only on the bounded pilot and references. Its 37.79% complete rate must not be extrapolated directly to 69.9 million DOIs.

A cold replay of all three rounds, checks and validation took 99.7 seconds, reproducing all non-runtime results byte for byte. Input costs dominated. The development pass handled 56,511 records and 16,210 distinct given-name queries in about 30 seconds including lookup construction. Loading the Author-ity subset took about 20 seconds. Refitting and predicting the final methods took about 2.7 seconds on those records with cached inputs. The largest recorded process peak was about 1.22 GiB. [Final development timing](results/round3/runtime.json) · [Validation timing](results/external/runtime.json) · [Replay records](summary/replay)

For scale, compute one result per distinct normalized given-name key, or per full pair for Genni, then join back in bounded shards with position-count and paper-boundary checks. The locked lookup requires no fitting or author disambiguation. The research implementation stores arrays for all variants in memory. It should not be run unmodified on the full frame. No production or database changes were made.

**What would resolve the decision.** Before collecting a fresh test set, define whether the estimand concerns reported gender or observed name associations. For the former, obtain an appropriately governed, voluntary independent author reference, allow self-description and nonresponse, and report who can and cannot be represented. Sample across fields, eras, scripts, team sizes, uncertain cases and methods' disagreements with known selection probabilities. Include authors whose names were missing or initial-only to measure coverage. Reserve entire authors and normalized keys, document upstream overlap and plan precision by subgroup before looking at outcomes. Even zero mismatches needs at least 133 effective assignments for this particular bound. With nonzero error, repeated keys and incomplete coverage, substantially larger samples will be necessary. An idealized threshold calculation is no substitute for a powered design. If such a sample is unavailable, restrict claims to measured name patterns and selection sensitivity.

The local freeze and replay address computational reproducibility. They cannot resolve the unverified historical conversion of some project files, unknown upstream overlap, mutable external links, binary construct limitations or absence of a target-population reference. The external evidence supports the decision to withhold a universal recommendation.
