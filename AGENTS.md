# Repository instructions

Read `PROJECT_CONTEXT.md` before making substantive changes. It distinguishes research objectives from proposed methods. Do not silently convert proposals into final analysis decisions.

## Working conventions
- Use Python for offline data processing and PostgreSQL for large-scale joins where appropriate; use R for statistical analysis, favoring base R and explicit readable code over tidyverse pipelines. These are suggested defaults; inspect existing repository conventions first.
- Inspect actual files, schemas, versions and available resources before writing production code. Do not invent column names or assume WGND documentation matches downloaded CSVs.
- Prefer local, versioned dictionaries/models; no live demographic inference APIs. Record source URLs, licenses, versions, SHA-256 checksums, dependency versions, random seeds and configuration.
- Keep raw data immutable; write derived outputs separately. Never commit credentials, private author-level data, or inferred demographic labels. Use environment variables or existing secret management.
- Do not modify production databases, create expensive indexes, or run large jobs without explicit approval. Start with read-only queries, EXPLAIN and bounded pilot samples; avoid unnecessary full-table scans. Confirm actual database constraints with the user.

## Data integrity and measurement
- Treat name-based estimates as demographic name associations, not verified individual identities. Preserve unknown/ambiguous classifications and document missingness; do not count unknown as a category.
- Keep original names, normalization rules, lookup provenance, and confidence/weights where available in access-controlled data. Do not assume weights are calibrated probabilities.
- Deduplicate lookup keys; preserve authorship multiplicity correctly; check join cardinality and ensure paper-level aggregates have one row per DOI. Keep citation statements distinct from unique citing papers.
- Preserve uncited papers using appropriate left joins; distinguish missing coverage from genuine zeros. Do not silently drop rows with missing metadata. Report exclusions and denominators.
- Test Unicode, initials, compound names, conflicting country associations, missing values, single-author papers, homogeneous/mixed teams, and zero-citation cases.

## Deliverables and workflow
1. Inspect WGND files and existing repository/database metadata.
2. Produce a short schema/coverage report and proposed lookup rules.
3. Implement a small offline pilot with unit tests and reproducible configuration.
4. Report coverage and ambiguity by country/field where feasible, runtime and join integrity; obtain approval before scaling.
5. Implement paper-level diversity and citation outcomes, then analysis scripts after estimands and inclusion criteria are confirmed.

Keep changes focused and document commands to reproduce results. Clearly flag assumptions, blockers, unverified references and decisions requiring researcher input. Do not claim that a classifier establishes race or gender identity, or that citation polarity establishes scientific quality. Do not fabricate results or report tests as passed unless actually run.
