# Data access and provenance

The pipeline reads four immutable Parquet snapshots. Request authorized copies from the project data custodian and place them at the paths in the input manifest. The manifest records the byte-level identity, schema, row count, and row-group count of each snapshot. Data and generated results live under Git-ignored `data/` and `output/` directories. [Input manifest](../config/inputs.toml)

| Input | Source and access |
| --- | --- |
| `data/citations.parquet` | Project-supplied Scite citation and authorship export. Request the exact extract through the data custodian. The sanitized query is documented below. The source release, export date, conversion steps, and redistribution terms are unverified. The file contains author names and metadata. |
| `data/wgnd.parquet` | The local file matches the reported schema and row count of the WGND 2.0 source-level table. The public upstream release is CC0 1.0. Request the exact Parquet for this run. The original conversion command is unverified. [Harvard Dataverse](https://doi.org/10.7910/DVN/MSEGSJ) |
| `data/genni_ethnea.parquet` | The local file matches the reported schema and row count of Genni + Ethnea for Author-ity 2009, version 1, from 2018. The public upstream release is CC BY. Request the exact Parquet for this run. The original conversion command is unverified. [Illinois Data Bank](https://doi.org/10.13012/B2IDB-9087546_V1) |
| `data/fields.parquet` | Project-supplied Scite DOI topic export. Request the exact extract through the data custodian. The sanitized query is documented below. The source release, export date, conversion steps, and redistribution terms are unverified. |

## Recreate the Scite extracts

Both extract queries use neutral input names. For each query, an authorized researcher can prepend a private `WITH` clause that maps source identifiers to the documented relations, then execute the combined text as one PostgreSQL statement. Preserve source rows and nulls in the mapping and keep it in authorized storage. Recreating the exact Parquets also requires the original source snapshot, row order, and export settings.

### Citation and authorship export

| Relation | Columns expected by the query |
| --- | --- |
| `work_identifiers` | `work_key` is the DOI, `source_provider` is the work's metadata source, `author_payload` contains the author data, and `publication_year` is the publication year. |
| `statement_summaries` | `work_key` is the DOI. `support_count`, `contrast_count`, `mention_count`, and `statement_count` are the stored supporting, contradicting, mentioning, and total statement counts. |

The query exports `doi`, `authors`, `year`, `supporting`, `contradicting`, `mentioning`, and `total`. It selects Crossref-sourced works with a matching statement summary. Explicit zero counts and nulls in matching rows are preserved. The query carries through the stored total. [Citation export SQL](../sql/export_citations.sql)

### DOI topic export

The query uses the following input relations. [Topic export SQL](../sql/export_fields.sql)

| Relation | Columns expected by the query |
| --- | --- |
| `work_identifiers` | `work_key` is the DOI and `source_provider` is the work's metadata source. |
| `work_topic_assignments` | `work_key` is the DOI, `category_key` identifies the topic, and `relevance` is the assignment score. |
| `topic_catalog` | `category_key` identifies the topic, `topic_label` is its display name, and `taxonomy_depth` is its level. |

The query exports `doi`, `display_name`, and `score` for level-zero topics on works whose metadata source is Crossref. The inner joins preserve all matching rows. The downstream topic merge selects the highest-scoring topic per DOI. [Topic selection method](methods.md#citations-with-topics)

## Verify the snapshots

From the repository root, verify an authorized copy with `make verify-inputs`. Paths in the manifest are relative to the working directory unless they are absolute. For files stored elsewhere, use a local copy of the manifest and pass `INPUTS=/path/to/inputs.toml` to `make`. The full workflow verifies inputs again before starting any stage.

To reconstruct the Parquets from upstream data, recover the export or conversion code and exact inputs, including any filtering, type conversions, ordering, and row-group settings. The current manifest supports reproducing the run from the exact Parquet snapshots. For a different snapshot, use separately versioned inputs and expected results so it can be identified in the audit.

The citation export, author-position lookups, and full enriched files require authorized storage. The synthetic workflow is the reproducibility check available to researchers without access to those inputs.
