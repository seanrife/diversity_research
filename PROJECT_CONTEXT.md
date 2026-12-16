# Demographic diversity and evidential reception of scientific research

These working notes preserve the research rationale, literature leads, and proposed study design. The decision log records the choices made for completed runs. The README and run manifest identify the inputs and commands behind reported results. [Decision log](docs/decisions.md) · [Run map](README.md#choose-the-result-to-reproduce) · [Reported-run manifest](config/reported-runs.toml)

## Research objective
Examine associations between racial/ethnic and gender diversity in scientific authorship teams and scientific outcomes using Scite citation statements. Distinguish conventional impact from evidential reception; supporting and contrasting statements are not direct measures of methodological rigor, replication, or truth. The design is observational, not causal.

## Literature starting points
- Freeman & Huang (2015), Collaborating with People Like Me: Ethnic Coauthorship within the United States, https://doi.org/10.1086/678973.
- AlShebli, Rahwan & Woon (2018), The Preeminence of Ethnic Diversity in Scientific Collaboration, https://doi.org/10.1038/s41467-018-07634-8.
- Lerback, Hanson & Wooden (2020), Association Between Author Diversity and Acceptance Rates and Citations in Peer-Reviewed Earth Science Manuscripts.
- Ding et al. (2021), The Link Between Ethnic Diversity and Scientific Impact: The Mediating Effect of Novelty and Audience Diversity.
- Yang et al. (2022), Gender-Diverse Teams Produce More Novel and Higher-Impact Scientific Ideas.
- Mishra et al. (2025), Patterns of Diversity in Biomedical Coauthorships: An Analysis Across Authors' Ethnicity, Gender, Age, and Expertise.
- Hofstra et al. (2020), The Diversity–Innovation Paradox in Science, https://doi.org/10.1073/pnas.1915378117.
- Wallrich et al. (2024), The Relationship Between Team Diversity and Team Performance, registered-report meta-analysis, https://doi.org/10.1007/s10869-024-09977-0.
- Traylor et al. (2024), It's About the Process, Not the Product, https://doi.org/10.1177/20413866241245312.
- Name-Based Demographic Inference and the Unequal Distribution of Misrecognition (2023), https://pubmed.ncbi.nlm.nih.gov/37069295/.
- A 2026 rapid scoping review titled The Diversity Hypothesis was discussed; verify bibliographic details and findings before citing.

Prior discussion suggests heterogeneous associations with citations and novelty, and much weaker evidence about research validity. Broader team-performance meta-analyses suggest small average associations. Potential mechanisms include information elaboration, error detection, coordination costs, social categorization, and differential recognition. Verify all references, exact covariates, effect sizes and publication windows against original papers before manuscript use. No systematic review or independent verification was completed for this handoff.

## Demographic measurement
Use locally executable, reproducible tools. The primary gender name-association method is standalone packaged nomquamgender 0.1.4 with the inclusive .10 and .90 cutoffs used in the full export. Preserve unresolved associations as missing. Keep the restricted dictionaries, other classifiers and voting combinations available for comparison. Ethnicity measurement remains a separate design decision. Avoid individual-level identity claims or public release of inferred labels. [Decision log](docs/decisions.md#primary-gender-classification) · [Classification output](docs/methods.md#primary-gender-classification-on-enriched-bylines)

### WGND 2.0 working notes
- Dataset: https://doi.org/10.7910/DVN/MSEGSJ
- Repository: https://github.com/IES-platform/r4r_gender
- Methodology: https://www.wipo.int/publications/en/details.jsp?id=4554
- Tutorial: https://www.wipo.int/en/web/economics/w/blogs/using-the-world-gender-name-dictionary
- Candidate ZIP: https://ies-r4r-public.s3.eu-central-1.amazonaws.com/wgnd/wgnd_2_0.zip

Previously discussed file inventory (verify actual archive, headers, delimiter, encoding, weights and documentation before implementing):

| Filename (prefix wgnd_2_0_) | Expected content |
|---|---|
| name-gender-code.csv | Country-specific associations; name, gender, code, wgt |
| name-gender_nocode.csv | Country-independent consistent associations; name, gender |
| name-gender-code_langexp.csv | Country associations expanded using shared languages |
| name-gender-langcode.csv | Language-level associations |
| sources.csv | Source-level observations; name, gender, code, src, nobs, wgt |
| code-langcode.csv | Country-language mapping |

Start by inspecting the downloaded files and documenting their actual schema. Compare country-independent and country-specific lookup coverage; affiliation country is not necessarily name origin. Do not assume weights are calibrated individual probabilities. Preserve ambiguity and unmatched cases. Normalize Unicode and case carefully; retain original names and test compound names, initials, transliteration and diacritics. Use language-expanded data only as a separately evaluated option.

Reference and comparison sources include the precomputed Ethnea and Genni data, ethnicolr and N2E. Verify licenses, offline availability, training populations and categories. The Ethnea lookup covers a historical author database. Verify applicability before using ethnicolr models across populations. Prefer voluntary self-reported data for validation where available. [Ethnea and Genni](https://databank.illinois.edu/datasets/IDB-9087546) · [Ethnicolr](https://github.com/appeler/ethnicolr) · [N2E](https://github.com/name-ethnicity-classifier)

## Diversity measures
Existing approach: number of distinct inferred categories (eth_count, sex_count), controlling for auth_number. Retain as a candidate primary measure; presence of different categories and balance are different constructs. Blau index B = 1 - sum(p_k^2) as robustness check. Its expected value under iid sampling is (n-1)/n times population diversity. Distinct-pair correction n/(n-1) for n>1 is an alternative. For binary gender, category count is effectively a mixed-team indicator. Consider composition separately if needed.

If calibrated category probabilities are available, expected distinct category count = sum_k [1 - product_i(1-p_ik)]; expected distinct-pair diversity = average over i<j of [1 - sum_k p_ik*p_jk]. These assume independent classification uncertainty; diffuse uncertainty must not be mistaken for actual diversity. Consider multiple imputation with shared draws for repeated authors and sensitivity to missingness. Do not treat unknown as a demographic category.

## Population and citation windows (proposals, not final decisions)
- Start with a mature cohort such as 2018, then repeat across cohorts; alternatively 2010–2020 with a fixed five-year citation window. Three- and ten-year windows are possible sensitivity checks only for fully observed cohorts.
- Consider restricting to original research, multi-author papers, adequate metadata and sufficient observation time. Evaluate selection due to missing classifications.
- Retain zero-citation papers in primary analyses; distinguish true zero from missing coverage. Restrict to cited or evidentially cited papers only for explicitly conditional analyses. Conditioning on citation status can introduce collider bias.
- Define whether outcomes count citation statements or unique citing papers; these are not interchangeable. Deduplicate joins and enforce observation windows consistently.

## Outcomes and analysis
1. Visibility: total classified statements, or probability of any citation.
2. Evidential engagement: (supporting + contrasting) / total, conditional on total > 0.
3. Evidential direction: supporting / (supporting + contrasting), conditional on positive evidential denominator.
4. Unconditional supporting and contrasting counts separately, retaining zeros.

Use negative binomial or quasi-Poisson count models as appropriate; logistic for any citation; binomial/beta-binomial for conditional proportions, preserving denominators. Check overdispersion and dependence among statements from the same citing paper, and shared authors/journals. Hurdle models optional; excess zeros alone do not establish a structural-zero process. Report effect sizes and uncertainty, not merely significance. Conditional models do not identify a causal direct effect.

Suggested nested adjustments: diversity only; team size (nonlinear spline or flexible strata); publication year and field; country and institution counts; prior author impact, institutional prestige and academic age; journal effects as a separate specification. Document type, funding and expertise diversity are additional candidates. Journal placement, novelty, total citations and audience diversity may be downstream variables; do not automatically control them in primary models. Use prepublication measurements for prior impact. Consider field-by-year differences, self-citations, team-size interactions, and country/field-specific missingness. Compare Scite coverage against external unique citing-paper counts using matched definitions/windows, if available.

Illustrative R model (not a finalized specification):
```r
m <- glm(sup ~ eth_count + sex_count +
         splines::ns(auth_number, df = 4) + factor(year) +
         factor(field) + country_count + institution_count,
         family = quasipoisson, data = df)
```

## Pilot and validation
A proposed pilot is a random sample of about 100,000 papers (size not fixed). Compare classifier coverage, agreement, confidence, aggregate diversity and coefficient sensitivity across methods. Agreement is not accuracy. Validate against voluntarily self-reported demographics where feasible, and manually validate stratified Scite statements blinded to team demographics. Examine whether supporting/contrasting classification and coverage vary by field, country and time. Consider independent replication or statistical reporting accuracy as external validation outcomes.

## Implementation status

Full author-position exports using the original Scite bylines exist for WGND, the five Author-ity methods, and Ethnicolr full-name. The full WGND rerun on the final enriched bylines is in `output/wgnd/full_enriched_by_doi/`. The agreement results cover the matched pilot. The shared classification input and the paper-level export include OpenAlex field assignments. [Pipeline methods and validation](docs/methods.md)

The original `output/target_dois.csv` identified 17,939,167 papers with incomplete or unavailable bylines. The first OpenAlex merge and byline recovery brought complete coverage to 80.05% of the 69,851,862 citation DOIs. The second OpenAlex pull brought it to 81.70%, and the ORCID name merge raised it to 82.12%. These are the bylines selected for the enriched analysis after the follow-up OpenAlex and PubMed pilots. Publication-year eligibility, citation follow-up, and the crosswalk for exact agreement across ethnicity methods remain open. [Enrichment decision](docs/decisions.md#decisions-for-the-completed-runs) · [Open study design decisions](docs/decisions.md#open-study-design-decisions)
