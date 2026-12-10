# Authorship diversity and citation statements

This repository builds paper-level Scite citation data with OpenAlex fields and WGND and Ethnea name-association summaries. It includes the data preparation pipeline and synthetic tests. [Methods and validation](docs/methods.md)

## Setup and synthetic check

Run from the repository root. The tested environment is Linux x86-64 with Python 3.15.2, Poetry 1.5.1, GNU Make, and GNU `sort` from coreutils. Poetry installs the project and the dependencies specified in `poetry.lock`.

```sh
poetry env use python3.15
poetry install
make check
```

The tests create their own small Parquet and CSV inputs and run the pipeline through minification. They need no research data or database connection.

The optional Ethnicolr pilot scores names with the Wikipedia/Wikidata full-name or surname model using pinned local weights. [Ethnicolr setup and pilot commands](docs/methods.md#ethnicolr-wikipediawikidata-pilot)

## Reproduce the research dataset

Obtain the four Parquet snapshots and place them under `data/` alongside the included `openalex_fields.csv`. Use `make verify-inputs` to check the input structure, row counts, and SHA-256 checksums without running the pipeline. [Data access](docs/data-access.md) · [Input manifest](config/inputs.toml)

```sh
make full
```

The workflow verifies the inputs, builds WGND author-position associations and paper summaries, merges Ethnea, joins OpenAlex field IDs and names by DOI, and writes the minified dataset. It publishes the completed run under `output/reproduction/`. Choose another destination with `make full RUN_OUTPUT=output/another_run`. Run on a filesystem with space for the inputs, intermediate Parquets, field join scratch files, and final outputs.

| Output | Contents |
| --- | --- |
| `citations_with_wgnd_ethnea_fields.parquet` | Combined citation, association, and OpenAlex field columns for every paper |
| `diversity_minified_with_fields.parquet` | Field-enriched papers with at least one resolved name association, with raw identifiers and `ethnea_counts` dropped |
| `run_audit.json` | Verified inputs, run settings, Git revision when available, and counts at each stage |

Python stages live in `src/diversity_research/`, synthetic tests in `tests/`, and run settings and expected counts in `config/`. The methods document includes commands for individual stages. [Run configuration](config/full.toml) · [Methods and stage commands](docs/methods.md)
