# Authorship diversity and citation statements

This repository prepares Scite citation and authorship data to study associations between team diversity and citation statements. It contains data preparation, author-name enrichment, and classifier comparisons. The analysis cohort, citation window, and primary classifiers are still study design decisions. [Project context](PROJECT_CONTEXT.md) · [Methods](docs/methods.md) · [Decision log](docs/decisions.md)

## Setup and synthetic check

Run from the repository root. The tested environment is Linux x86-64 with Python 3.15.2, Poetry 1.5.1, GNU Make, and GNU `sort` from coreutils. Poetry installs the project and the dependencies specified in `poetry.lock`.

```sh
poetry env use python3.15
poetry install
make check
```

The tests create their own small Parquet and CSV inputs and run the pipeline through minification. They need no research data or database connection.

## Choose the result to reproduce

| Result | Input bylines | How to reproduce |
| --- | --- | --- |
| Baseline paper-level data with WGND, Ethnea, and OpenAlex fields | Original Scite bylines | [`make full`](#baseline-paper-level-build) |
| Full author-position exports and matched agreement pilot | Original Scite bylines, with the OpenAlex field join where applicable | [Classifier commands](#author-position-comparisons) |
| Author-name coverage through ORCID enrichment | Original Scite, then both OpenAlex rounds and ORCID name updates | [Enrichment and coverage commands](docs/methods.md#apply-the-second-openalex-pull) |

The [reported-run manifest](config/reported-runs.toml) links these results to their inputs, commands, artifacts, and denominators. The existing classifier results use the original Scite names. Complete-byline coverage reached **82.12%** after applying the OpenAlex and ORCID updates.

## Run order for a new enriched analysis

1. Identify and verify the Scite export, OpenAlex snapshots, and lookup tables or model weights. Keep the exact files or their checksums and access records. [Data access](docs/data-access.md) · [Baseline input manifest](config/inputs.toml)
2. Generate the incomplete-byline DOI list, merge the canonical OpenAlex names, then apply the recovery, Round 2, and ORCID updates by DOI. Preserve author order so `(doi, author_index)` refers to the same author position throughout a run. [First enrichment pass](docs/methods.md#dois-for-author-name-enrichment) · [Round 2 join](docs/methods.md#apply-the-second-openalex-pull) · [ORCID join](docs/methods.md#supplement-unresolved-bylines-with-orcid-names-from-bigquery)
3. Run the selected classifiers on the shared classification input, which includes the final bylines, OpenAlex fields, and the `author_count` checked by full Author-ity. Give the agreement pilot a field-enriched export of the same bylines and preserve the sampling frame across pilot commands. [Shared input and full WGND rerun](docs/methods.md#full-wgnd-rerun-on-the-final-bylines) · [Classifier commands](#author-position-comparisons)
4. Aggregate to one row per DOI, attach OpenAlex fields, and verify denominators before applying cohort or coverage filters. The field lookup can be prepared independently of name enrichment. [Paper-level methods](docs/methods.md#citations-with-paper-level-wgnd-summaries) · [OpenAlex field join](docs/methods.md#citations-with-openalex-fields)
5. Apply the agreed cohort and citation window before estimating scientific outcomes. Record the selected design and any coverage-based exclusions. [Open study design decisions](docs/decisions.md#open-study-design-decisions)

This is the dependency order for an enriched analysis. The commands below and in the methods reproduce individual runs. The original baseline build remains available as its own workflow.

## Baseline paper-level build

Obtain the four Parquet snapshots and place them under `data/` alongside the included `openalex_fields.csv`. Use `make verify-inputs` to check the input structure, row counts, and SHA-256 checksums without running the pipeline. [Data access](docs/data-access.md) · [Input manifest](config/inputs.toml)

```sh
make full
```

The workflow uses Scite's original bylines to build WGND author-position associations and paper summaries, merge Ethnea, join OpenAlex fields by DOI, and write the minified dataset. It publishes under `output/reproduction/`. Choose another destination with `make full RUN_OUTPUT=output/another_run`. Run on a filesystem with space for the inputs, intermediate Parquets, field join scratch files, and final outputs.

| Output | Contents |
| --- | --- |
| `wgnd/full_by_doi/` | WGND associations keyed by DOI and author position |
| `wgnd/citations_with_wgnd.parquet` | Citation data with WGND paper summaries and `author_count` |
| `citations_with_wgnd_ethnea.parquet` | Citation data with WGND and Ethnea paper summaries |
| `citations_with_wgnd_ethnea_fields.parquet` | Combined citation, association, and OpenAlex field columns for every paper |
| `diversity_minified_with_fields.parquet` | Field-enriched papers with at least one resolved name association, with raw identifiers and `ethnea_counts` dropped |
| `run_audit.json` | Verified inputs, run settings, Git revision when available, and counts at each stage |

## Author-position comparisons

Run these commands individually for the author-level analysis. The methods describe their inputs, output paths, and verified run counts.

| Task | Command module |
| --- | --- |
| Export WGND associations by author position | [`full_wgnd`](docs/methods.md#full-wgnd-association-dataset) |
| Export results from all five Author-ity methods by author position | [`full_authority`](docs/methods.md#full-author-ity-author-position-export) |
| Score author names with the pinned Ethnicolr full-name model | [`full_ethnicolr`](docs/methods.md#full-ethnicolr-run) |
| Compare WGND, Author-ity, and Ethnicolr on a matched sample | [`agreement_pilot`](docs/methods.md#matched-author-position-agreement-pilot) |

Python stages live in `src/diversity_research/`, synthetic tests in `tests/`, and run settings and expected counts in `config/`. [Run configuration](config/full.toml) · [Methods and stage commands](docs/methods.md)
