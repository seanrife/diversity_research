# Data access and provenance

The pipeline reads four immutable Parquet snapshots. Request authorized copies from the project data custodian and place them at the paths in the input manifest. The manifest records the byte-level identity, schema, row count, and row-group count of each snapshot. Data and generated results live under Git-ignored `data/` and `output/` directories. [Input manifest](../config/inputs.toml)

| Input | Source and access |
| --- | --- |
| `data/citations.parquet` | Project citation export. Request the exact extract through the data custodian. The export date, query, and redistribution terms are unverified. The file contains author names and metadata. |
| `data/wgnd.parquet` | The local file matches the reported schema and row count of the WGND 2.0 source-level table. The public upstream release is CC0 1.0. Request the exact Parquet for this run. The original conversion command is unverified. [Harvard Dataverse](https://doi.org/10.7910/DVN/MSEGSJ) |
| `data/genni_ethnea.parquet` | The local file matches the reported schema and row count of Genni + Ethnea for Author-ity 2009, version 1, from 2018. The public upstream release is CC BY. Request the exact Parquet for this run. The original conversion command is unverified. [Illinois Data Bank](https://doi.org/10.13012/B2IDB-9087546_V1) |
| `data/fields.parquet` | Project-supplied DOI topic export. Request the exact extract through the data custodian. Upstream provider, release, export date, query, and redistribution terms are unverified. |

From the repository root, verify an authorized copy with `make verify-inputs`. Paths in the manifest are relative to the working directory unless they are absolute. For files stored elsewhere, use a local copy of the manifest and pass `INPUTS=/path/to/inputs.toml` to `make`. The full workflow verifies inputs again before starting any stage.

To reconstruct the Parquets from upstream data, recover the export or conversion code and exact inputs, including any filtering, type conversions, ordering, and row-group settings. The current manifest supports reproducing the run from the exact Parquet snapshots. For a different snapshot, use separately versioned inputs and expected results so it can be identified in the audit.

The citation export, author-position lookups, and full enriched files require authorized storage. The synthetic workflow is the reproducibility check available to researchers without access to those inputs.
