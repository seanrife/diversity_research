# Data access and provenance

The baseline workflow reads four immutable Parquet snapshots and a versioned field codebook CSV. Request authorized copies of the Parquets from the project data custodian and place them at the paths in the input manifest. The manifest records the SHA-256 checksum and row count of each input, plus the schema and row group count for each Parquet. The field codebook is tracked in Git. Parquet inputs and generated results use Git-ignored paths. [Baseline input manifest](../config/inputs.toml)

| Input | Source and access |
| --- | --- |
| `data/citations.parquet` | Project-supplied Scite citation and authorship export. Request the exact extract through the data custodian. The sanitized query is documented below. The source release, export date, conversion steps, and redistribution terms are unverified. The file contains author names and metadata. |
| `data/wgnd.parquet` | The local file matches the reported schema and row count of the WGND 2.0 source-level table. The public upstream release is CC0 1.0. Request the exact Parquet for this run. The original conversion command is unverified. [Harvard Dataverse](https://doi.org/10.7910/DVN/MSEGSJ) |
| `data/genni_ethnea.parquet` | The local file matches the reported schema and row count of Genni + Ethnea for Author-ity 2009, version 1, from 2018. The public upstream release is CC BY. Request the exact Parquet for this run. The original conversion command is unverified. [Illinois Data Bank](https://doi.org/10.13012/B2IDB-9087546_V1) |
| `data/doi_field_map.parquet` | Project-supplied DOI-to-field export retrieved directly from OpenAlex. The Parquet footer identifies DuckDB v2.0.1 as the writer. The upstream snapshot date and field selection method are unverified. [OpenAlex fields](https://help.openalex.org/data/fields/) |
| `data/openalex_fields.csv` | Repository copy of the 26-entry OpenAlex field codebook with `field_id`, `field_name`, and `domain_name`. The upstream snapshot date is unverified. [Field codebook](../data/openalex_fields.csv) |

OpenAlex releases its data under CC0. [OpenAlex data documentation](https://help.openalex.org/data/how-its-built/)

## Recreate the Scite citation and authorship export

An authorized researcher can prepend a private `WITH` clause that maps source identifiers to the documented relations, then execute the combined text as one PostgreSQL statement. Preserve source rows and nulls in the mapping and keep it in authorized storage. Recreating the exact Parquet also requires the original source snapshot, row order, and export settings.

| Relation | Columns expected by the query |
| --- | --- |
| `work_identifiers` | `work_key` is the DOI, `source_provider` is the work's metadata source, `author_payload` contains the author data, and `publication_year` is the publication year. |
| `statement_summaries` | `work_key` is the DOI. `support_count`, `contrast_count`, `mention_count`, and `statement_count` are the stored supporting, contradicting, mentioning, and total statement counts. |

The query exports `doi`, `authors`, `year`, `supporting`, `contradicting`, `mentioning`, and `total`. It selects Crossref-sourced works with a matching statement summary. Explicit zero counts and nulls in matching rows are preserved. The current snapshot contains zero rows with `total == 0`. The stored counts lack citing-event dates, so constructing a fixed citation follow-up window requires dated citation data. [Citation export SQL](../sql/export_citations.sql)

The earlier Scite topic export query is retained for reproducing historical runs. [Historical Scite topic export SQL](../sql/export_fields.sql)

## Verify the snapshots

From the repository root, verify an authorized copy with `make verify-inputs`. Paths in the manifest are relative to the working directory unless they are absolute. For files stored elsewhere, use a local copy of the manifest and pass `INPUTS=/path/to/inputs.toml` to `make`. The full workflow verifies inputs again before starting any stage.

To reconstruct the Parquets from upstream data, recover the export or conversion code and exact inputs, including any filtering, type conversions, ordering, and row-group settings. The current manifest supports reproducing the run from the exact local files. For a different snapshot, use separately versioned inputs and expected results so it can be identified in the audit.

## Verify the comparison and enrichment artifacts

The [reported-run manifest](../config/reported-runs.toml) points to the OpenAlex works and profile extracts used for the canonical-name merge, the derived byline artifacts, and the Ethnicolr model and pilot inputs. Request exact copies where access is required and compare their SHA-256 checksums against the manifest. A new fetch from the live OpenAlex snapshot may return different records. The release identifiers for the original works and profile extracts were not recorded, so the archived files and their hashes identify those inputs.

The citation export, author-position lookups, and full enriched files require authorized storage. The Git-ignored `output/target_dois.csv` is generated locally from the citation export and contains DOI values only. The synthetic workflow is the reproducibility check available to researchers without access to the underlying research inputs. [DOI target generation](methods.md#dois-for-author-name-enrichment)

### First OpenAlex author-data pull

The standalone DuckDB queries were failing on the university laptop, so the researcher wrote and ran `get_names_oa.py` outside Git to retrieve the work bylines. The script used DuckDB from Python and processed one source Parquet at a time. It read `target_dois.csv` and the source paths in `works_files.txt`, wrote numbered files under `doi_authors_parts/`, and skipped shards already written when restarted. A local copy of the script and its checksum are identified in the run manifest. The archived works shards, consolidated Parquet, and author-profile Parquet report DuckDB v2.0.1 (build `8d78114e90`) as the writer. [Run manifest](../config/reported-runs.toml)

1. Filtered the public OpenAlex works snapshot to the 17,939,167 original DOI targets and retained ordered author IDs, including null positions. The 1,898 local shards in `output/doi_authors_parts/` were consolidated into `data/doi_authors.parquet`. The shards and consolidated file agree on the row count and order-independent checks of the DOI and author-ID lists. The file contains 17,738,281 rows covering 17,713,815 distinct DOIs.
2. Looked up the distinct IDs from those bylines against the public OpenAlex authors snapshot. `data/openalex_author_names.parquet` contains 13,406,451 author profiles with `author_id`, canonical `display_name`, and `orcid`. These two Parquets are the exact inputs to the original canonical-name merge. [Artifact hashes and sources](../config/reported-runs.toml)

The author-profile projection is recorded in Git at `af59f7c:sql/get_author_names_oa.sql`. The exact author-profile command, the original `works_files.txt`, and upstream snapshot releases remain unverified.

### Second OpenAlex author-data pull

The alternate-name lookup produced `output/openalex_round2/author_name_variants.parquet` with one row for each of the 3,292,489 target author IDs. The researcher ran the work-byline lookup on campus using `get_names_oa_round2.py` with DuckDB from Python. The script groups OpenAlex works files into batches and writes numbered Parquets with `doi`, `work_id`, and an ordered list of OpenAlex author IDs and raw names. The restored local script passed a bounded extraction and resume test. Its SQL matches the SQL recorded in the campus manifest.

`output/openalex_round2/parts/` contains the campus `manifest.json` and all 190 expected Parquet parts. The manifest records 1,898 source paths, the target Parquet's SHA-256, DuckDB 2.0.1, and the SQL. The target checksum matches the file in the campus bundle. The parts contain 8,773,831 work rows and match 8,752,524 distinct target DOIs exactly. One returned DOI differs from its target because the original SQL removed `https://doi.org/` from inside the DOI as well as from its beginning. The Round 2 merge restores that key while reading the downloaded parts. [Artifact record](../config/reported-runs.toml)
