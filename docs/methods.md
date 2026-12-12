# Pipeline methods and validation

The data preparation pipeline records demographic name associations. Coverage measures lookup yield, and author identities and classifier accuracy remain unverified. The combined paper-level files preserve the citation rows and leave unresolved associations missing. The current snapshot contains zero records with a stored `total` of zero. The minified export has its own coverage filter and denominator. [Citation export and data access](data-access.md#recreate-the-scite-citation-and-authorship-export)

The [README run map](../README.md#choose-the-result-to-reproduce) shows which commands reproduce each result. The [reported-run manifest](../config/reported-runs.toml) records commands, input and artifact hashes where available, and counts with their denominators. A `code_reference` identifies the relevant committed implementation. The older audits leave the execution-time revision and working-tree state unverified. [Research decisions and open questions](decisions.md)

## WGND given-name pilot

`data/wgnd.parquet` has 5,016,972 rows with `name`, `code`, `gender`, `wgt`, `nobs`, and `src`. Its schema and row count match the WGND 2.0 source-level table. Harvard Dataverse lists release 1.1 under CC0 1.0. The local Parquet SHA-256 is `5b77ba64689dee810fa5675f4ad82900623d690432740bb8929f3949590d7723`. The conversion history of this Parquet file has yet to be verified. [WGND 2.0 dataset](https://doi.org/10.7910/DVN/MSEGSJ)

`data/citations.parquet` has 69,851,862 rows in 578 row groups. `authors` is a string containing a JSON array in the sampled rows. Its author objects contain `given`, `family`, `orcid`, and `affiliation`. The pilot uses `given`. The file lacks a field classification or a structured author-country field. The pilot records its file size and row count from metadata and leaves the full citation-file checksum uncomputed.

### Pilot matching rules

1. Normalize given names and WGND keys with Unicode NFC, case folding, and collapsed whitespace. Keep accents, punctuation, and hyphens. Treat leading Latin initials such as `J.`, `J.P.`, and `J.-P.` as unresolved.
2. Try the full given name. If the full name has no lookup entry, try its first whitespace-separated token. Keep the full-name result when it is ambiguous or WGND marks it `?`.
3. Pool distinct codes across sources and countries. An exclusively `M` or `F` key yields a `male` or `female` name association. A `?`-only key is unresolved, and any combination of codes is ambiguous. This pilot leaves `wgt` and `nobs` in the source table. The source weights describe frequencies within source and geography. [WGND variable definitions](https://www.wipo.int/edocs/pubdocs/en/wipo_pub_econstat_wp_64.pdf#page=9)

The optional private output contains one row per observed author position, keyed by the stored `doi` and the zero-based `author_index` within that paper's `authors` array. The key survives reordering of the citation rows as long as each paper retains its author order. The pilot stops before writing output if any sampled paper has a blank, missing, or repeated DOI. The duplicate check ignores case and surrounding whitespace, and the output preserves the DOI as stored for joins. Rows with missing or empty author lists are counted in the audit. The sampling frame includes rows with zero citations.

`match_method` and `wgnd_codes` record the lookup outcome. `association` is null for unresolved cases, and `status` records the reason. The source file retains the original names and WGND retains the code, source, and weight evidence.

### Reproduce

Run the commands from the repository root. Both scripts accept `--citations` and `--wgnd` for alternate input paths.

```sh
poetry run python -B -m unittest discover -s tests -p 'test_wgnd.py' -v
poetry run python -B -m diversity_research.wgnd_pilot --seed 20261206 --row-groups 8 --rows-per-group 256
mkdir -p -m 700 output/wgnd
poetry run python -B -m diversity_research.wgnd_pilot --output output/wgnd/pilot_by_doi.parquet
```

The third and fourth commands create an optional author-level result in a Git-ignored directory. The output is readable and writable by its owner and the program protects an existing destination from overwrite. Keep author-level results private. The program prints aggregate audit counts and stores those counts and the run configuration in the output metadata.

### Pilot results

A read-only scan of the `doi` column verified 69,851,862 distinct, nonblank DOIs across all 69,851,862 rows. The scan compared complete values after ASCII lowercasing and trimming surrounding whitespace. All stored values survived that normalization unchanged.

The run sampled 256 rows from each of eight randomly selected row groups, for 2,048 citation rows. Fifteen rows had empty author lists. The remaining 2,033 rows yielded 10,332 author positions and 10,332 unique output keys. The sample contained no repeated or missing DOIs and no rows with `total == 0`. Runtime was about 2.8 seconds before writing the optional output, including 1.8 seconds for the lookup, using Python 3.15.2 and PyArrow 26.0.1.

| Result | Author positions | Share |
| --- | ---: | ---: |
| Male association | 1,252 | 12.12% |
| Female association | 622 | 6.02% |
| Conflicting WGND codes | 4,507 | 43.62% |
| Leading initials | 2,887 | 27.94% |
| No WGND match | 834 | 8.07% |
| WGND `?` only | 168 | 1.63% |
| Missing given name | 62 | 0.60% |

Of the 1,874 classifications, 1,617 came from full-name matches and 257 from first-token matches. Among the ambiguous positions, 4,256 had both `M` and `F` evidence. Coverage is 18.14% for this row-group sample. The pilot measures lookup yield and leaves classification accuracy unvalidated.

## Full WGND association dataset

```sh
mkdir -p -m 700 output/wgnd
poetry run python -B -m diversity_research.full_wgnd --workers 9 --output output/wgnd/full_by_doi
```

The full run applies the pilot's matching rules to every citation row and keeps the DOI and zero-based author position key. It reads bounded batches and writes one Parquet part per source row group. The run uses GNU `sort` to verify DOI uniqueness across all row groups, reconciles the citation and author counts, and publishes the complete directory after those checks pass. Its private `_audit.json` records input checksums, versions, runtime, payload coverage, and lookup results. Keep the directory in the Git-ignored output location.

Pass the directory to PyArrow to query its parts as a single dataset.

```python
import pyarrow.dataset as ds

associations = ds.dataset("output/wgnd/full_by_doi", format="parquet")
```

The completed run processed all 69,851,862 citation rows in about 5 minutes and 28 seconds. It wrote 301,482,709 author positions. The 542,202 papers with empty author lists are counted in the audit and contribute zero author positions. The run assigned 61,303,510 name associations (20.33%), including 41,569,507 male and 19,734,003 female associations. The other 240,179,199 positions retained their unresolved statuses.

## Citations with paper-level WGND summaries

```sh
poetry run python -B -m diversity_research.merge_wgnd --workers 8
```

The merge writes `output/wgnd/citations_with_wgnd.parquet` as a single private Parquet file with `author_count` included. It preserves all source citation columns and rows and joins each paper to the author positions from its DOI. The citation checksum must match the source recorded in the full association audit.

| New column | Meaning |
| --- | --- |
| `male_count` | Number of author positions with a male name association |
| `female_count` | Number of author positions with a female name association |
| `female_first_author` | `true` for a female association at position zero, `false` for a male association, and null for an unresolved or absent first author |
| `female_last_author` | The same flag for the final author position |
| `author_count` | Number of entries in the original citation row's `authors` JSON array, including unresolved author positions |

For single-author papers, both flags describe the same position. An empty `authors` array gives `author_count` of zero, and a missing or malformed payload gives null. The merge checks each DOI's JSON array length against the number of WGND author positions. Papers without author positions have zero male and female counts and null flags. The Parquet footer key `wgnd_merge_audit` contains the input checksums, paper and author totals, and counts of true, false, and null values for each flag.

The merged file contains 69,851,862 paper rows. Its `author_count` sums to 301,482,709, with 542,202 empty arrays and zero missing counts. The first-author flag is true for 4,697,893 papers, false for 9,331,279, and null for 55,822,690. The last-author flag is true for 3,385,760 papers, false for 10,227,121, and null for 56,238,981.

## Ethnea name-association pilot

`data/genni_ethnea.parquet` has 9,300,182 rows and 12 row groups. Its ten columns and row count match the published Genni + Ethnea for Author-ity 2009 dataset, version 1 (2018), listed under CC BY. The local Parquet conversion history remains unverified. Its SHA-256 is `96b6f1569d099eaf710ff969c6265a15ebe9f9fe912df85a57e9571233ed86d6`. The pilot reads the string columns `firstname`, `lastname`, and `Ethnea`. The `prop` column belongs to EthnicSeer, a different source prediction. [Illinois Data Bank dataset](https://doi.org/10.13012/B2IDB-9087546_V1)

### Pilot matching rules

1. Match the full `given` and `family` pair to `firstname` and `lastname` after case folding, Unicode NFC normalization, and whitespace collapse. Preserve accents, hyphens, and compound names. Both name parts are required.
2. When the exact pair has no entry and the entire given name is one Latin initial with a period, try the bare initial with the full family name. For example, try `J` after `J.`. An exact match takes precedence even when its association is unresolved.
3. Collapse repeated dictionary rows to distinct codes per pair. Assign an association when all matching entries agree on one documented single code. Preserve conflicting codes, dual codes, and unresolved source codes such as `UNKNOWN`, `TOOSHORT`, and the observed `ERROR` as evidence with a null association.

The optional private Parquet has one row per author position keyed by the stored DOI and zero-based `author_index`. It records the association, status, match method, and distinct source codes. The original names remain in the inputs. Blank, missing, and repeated paper DOIs stop the pilot. Empty and unusable author payloads are counted in the audit. Papers with zero classified citation statements remain eligible for sampling.

### Reproduce

```sh
make check
poetry run python -B -m diversity_research.ethnea_pilot --seed 20261206 --row-groups 8 --rows-per-group 256
```

The second command prints an aggregate audit. Use `--citations` and `--ethnea` to specify alternate inputs. To save a private result, create `output/ethnea` with mode 700 and add `--output output/ethnea/pilot_by_doi.parquet`. The script writes an owner-only file with the `ethnea_pilot_audit` footer and protects an existing destination from overwrite. Only the Ethnea input is hashed during the pilot.

### Pilot results

The run sampled the same eight row groups and 2,048 papers as the WGND pilot. Fifteen papers had empty author arrays. The remaining papers contributed 10,332 author positions, with matching DOI and author-position keys across both pilots. All 2,048 sampled DOIs were unique and nonblank. The sample contained zero papers with `total == 0`. The run took about 5.5 seconds with Python 3.15.2 and PyArrow 26.0.1.

| Result | Author positions | Share |
| --- | ---: | ---: |
| Single Ethnea association | 2,727 | 26.39% |
| Dual Ethnea code | 191 | 1.85% |
| Ethnea `UNKNOWN` | 5 | 0.05% |
| No dictionary match | 7,347 | 71.11% |
| Missing given name | 62 | 0.60% |

Of the 2,727 associations, 2,710 came from exact matches and 17 came from the initial fallback. The pilot estimates lookup coverage within this sample. Classification accuracy and suitability for paper-level analysis remain unvalidated. Country and field coverage could not be estimated from these files because affiliations are unstructured and the citation file lacks a field classification.

### Author-ity comparison pilot

Use the same sampling schedule with the field-enriched citation export containing the original Scite bylines. The command attaches Genni, SexMac, SSNgender, and EthnicSeer to the Ethnea author-position rows. The owner-only Parquet contains one row per `(doi, author_index)`. The extra columns each contain an `association`, a `status`, and the distinct `source_codes` observed. The audit gives status counts for all five methods, including counts by OpenAlex field ID and for papers with a missing field.

```sh
mkdir -p -m 700 output/ethnea
poetry run python -B -m diversity_research.ethnea_pilot \
  --include-authority-methods \
  --citations output/citations_with_wgnd_ethnea_openalex_fields.parquet \
  --row-groups 8 --rows-per-group 256 --seed 20261206 \
  --output output/ethnea/author-ity_given_name_pilot_by_doi.parquet
```

Genni and EthnicSeer use the same normalized full-name pair and undotted-initial fallback as Ethnea. SexMac and SSNgender pool the source codes for each normalized given name across surnames, including source rows with no surname. They share WGND's exact given-name lookup, first-token fallback if the exact key has no entry, and abstention on leading initials. Their output includes the lookup method. Genni and SSNgender require an explicit `F` or `M`. SexMac requires `female` or `male` and retains `mostly_female`, `mostly_male`, and `andy` as ambiguous evidence. Distinct explicit labels for the selected key produce `conflicting_codes`. Other combinations of distinct source codes produce `mixed_source_codes`. Both statuses leave the association null.

EthnicSeer uses the source's `name` field as input. Its code contributes to the association only when the normalized `name` equals the selected given name and surname joined by a space. The `ethnicseer.evidence` list retains the source code, reported `prop`, and input-match flag. A matched pair with no aligned EthnicSeer input receives `input_name_mismatch`. The pilot retains `prop` as source evidence without applying a cutoff or calibration. [Author-ity companion data dictionary](https://databank.illinois.edu/datasets/IDB-9087546)

The revised run preserved 10,332 unique author positions from 2,048 sampled papers in 14.0 seconds. These figures measure lookup coverage under the stated rules.

| Method | Positions with an association | Share of sampled positions |
| --- | ---: | ---: |
| Ethnea | 2,727 | 26.39% |
| Genni | 1,988 | 19.24% |
| SexMac | 4,350 | 42.10% |
| SSNgender | 4,238 | 41.02% |
| EthnicSeer | 2,873 | 27.81% |

### Full Author-ity author-position export

Run from the repository root with the field-enriched citations and the local Author-ity source. The historical run used the original Scite bylines.

```sh
poetry run python -B -m diversity_research.full_authority \
  --output output/ethnea/full_authority_by_doi
```

The command uses the pilot's lookup rules and checks DOI uniqueness and the number of author positions on each paper against `author_count`. It writes one owner-only Parquet shard per citation row group. The `_audit.json` records input checksums, positions and status counts, and coverage by OpenAlex field. The default is two workers sharing a read-only lookup on Linux. The output directory is published after the checks pass and must have a new path. Alternate inputs can be specified with `--citations` and `--authority`.

The completed run took 1 hour and 50 minutes with two workers. It wrote 301,482,709 author positions from 69,851,862 papers across 578 shards. Ethnea's status counts reproduced the paper-level Ethnea run. Coverage uses all author positions in the citation snapshot as the denominator.

| Method | Resolved positions | Coverage |
| --- | ---: | ---: |
| Ethnea | 80,897,493 | 26.83% |
| Genni | 60,411,363 | 20.04% |
| SexMac | 139,616,462 | 46.31% |
| SSNgender | 137,652,911 | 45.66% |
| EthnicSeer | 85,592,163 | 28.39% |

The full-name lookup had no matching key for 70.36% of positions. The given-name lookup left 21.56% unresolved due to leading initials. The audit reconciles status counts across all 26 OpenAlex fields and the group with missing field assignments.

## Citations with WGND and Ethnea summaries

```sh
poetry run python -B -m diversity_research.merge_ethnea --workers 9 --output ./output/citations_with_wgnd_ethnea.parquet
```

The full run applies the pilot lookup rules to every author position in the completed WGND paper file. The combined file preserves every existing column and paper row. It adds three columns.

| New column | Meaning |
| --- | --- |
| `ethnea_counts` | Map from each single Ethnea association code to its count of author positions |
| `ethnea_classified_count` | Number of author positions assigned a single Ethnea association |
| `ethnea_ambiguous_count` | Number of author positions with a dual code or conflicting source codes |

Subtract `ethnea_classified_count` from `author_count` to obtain the number of unresolved author positions, including ambiguous positions. An empty author array gives an empty map and zero counts. A missing or malformed author payload gives nulls. The full dictionary also contains the source marker `TOOSHORT-ERROR`, which is unresolved. The output retains the existing `wgnd_merge_audit` and adds `ethnea_merge_audit` with input checksums, versions, runtime, and aggregate counts by status and classified match method.

The program verifies that the original citation checksum matches the WGND audit, compares every DOI to the original row in order, and checks each author array length against `author_count`. It publishes the complete file after the paper and author totals reconcile. The file is owner-only and Git-ignored.

The completed run preserved 69,851,862 paper rows across 578 row groups and evaluated 301,482,709 author positions. It assigned 80,897,493 single associations (26.83%), including 418,372 from the initial fallback. There were 5,850,087 ambiguous positions, of which 5,850,084 had a dual code and three had conflicting codes. The merge took about five minutes with nine workers.

## Minified diversity data

```sh
poetry run python -B -m diversity_research.minify_diversity
```

The script reads `output/citations_with_wgnd_ethnea.parquet` and writes `output/diversity_minified.parquet`. It keeps a paper if at least one of `male_count`, `female_count`, or `ethnea_classified_count` is positive. Papers with only zero or missing counts in those three columns are excluded, including papers with only ambiguous Ethnea associations. The command reports the number of input, retained, and excluded rows.

The script drops `doi`, the raw `authors` payload, and the `ethnea_counts` map. It preserves the citation measures, author counts, and remaining diversity summaries for retained papers. The upstream merge audits still describe the full input. The output is owner-only and Git-ignored.

## DOIs for author-name enrichment

Generate a list from `data/citations.parquet` across all publication years.

```sh
poetry run python -B -m diversity_research.target_dois
```

The command writes an owner-only `output/target_dois.csv` with one `doi` column. It includes a paper if any author entry has leading given-name initials, a missing or invalid given name or surname, or an invalid author entry. It also includes empty, missing, or malformed author lists and reports those cases separately in the command summary. The output preserves the stored DOI and citation row order. The command uses GNU `sort` to validate the DOI keys before publishing the file. Use `--citations` and `--output` for alternate paths. The output path must be new.

The completed CSV contains **17,939,167 DOIs (25.68% of the export)**. An independent count found 17,396,965 papers with an incomplete author entry and 542,202 with an empty author list. The CSV is the input list for a prospective OpenAlex authorship lookup.

## Merge OpenAlex author names

The works query exports `doi`, ordered `author_ids`, and `raw_author_names` from the work's `authorships[].raw_author_name`. The two lists share the same positions, including authorships with missing IDs or missing names. Place the returned shards under `data/` as `doi_authors*.parquet` or adapt the glob in the names query. Run the names query in DuckDB against the authors from the same OpenAlex snapshot. It selects `author_id`, `display_name`, `orcid`, and `display_name_alternatives` for the IDs present in those shards. Record the snapshot release alongside the local extracts and choose new output paths when refreshing an existing pull. [Works query](../sql/get_name_supplement_oa.sql) · [Author names query](../sql/get_author_names_oa.sql) · [OpenAlex authorship fields](https://help.openalex.org/data/authorships/) · [OpenAlex author fields](https://help.openalex.org/data/authors/)

```sh
poetry run python -B -m diversity_research.merge_openalex_authors \
  --doi-authors data/doi_authors*.parquet \
  --author-names data/openalex_author_names.parquet
```

The merge uses `data/citations.parquet` by default and publishes a private `output/citations_with_openalex_authors.parquet`. Provide `--citations` and `--output` for a bounded pilot or a different path. The output keeps citation rows, DOI order, and citation counts. `openalex_authors` holds the ordered profile IDs, display names, and normalized ORCIDs. `openalex_name_status` records the paper-level result, and `authors_original` stores the old JSON byline where `authors` was edited. Missing citation bylines and unequal byline lengths retain the available OpenAlex names in `openalex_authors` for review.

The merge uses canonical profile display names. It fills an incomplete structured name only at an aligned position with compatible name evidence or a matching ORCID. It checks known name parts, rejects conflicting ORCIDs, and leaves ambiguous matches and conflicting snapshot records unresolved. It keeps existing author attributes and records source checksums, matching outcomes, and supplemented-position counts in the Parquet footer. Raw byline names and alternate profile names are retained in the exports for a subsequent comparison.

### Recover missing bylines from existing OpenAlex display names

```sh
poetry run python -B -m diversity_research.recover_openalex_bylines \
  --output output/openalex_recovered_bylines.parquet
```

The command reads the merged citation export. It recovers a missing Scite byline when every OpenAlex author position has a display name and another aligned citation record provides a unique structured split for the same OpenAlex author ID and normalized display name. It uses original Scite names as evidence, checks any ORCID present in both records, and preserves the OpenAlex byline order. Use `--pilot-groups N` in place of `--output` for a read-only pilot across N evenly spaced row groups. The audit also counts how many candidates would be covered by allowing uncorroborated two-word alphabetic display names, excluding initials and conflicting splits.

The owner-only overlay contains one row per recovered DOI. Use a left join to apply the recovered `authors`, `authors_original`, and `openalex_name_status` fields. The merged citation file supplies the raw OpenAlex profiles and citation metadata.

```sql
SELECT c.* REPLACE (
    COALESCE(b.authors, c.authors) AS authors,
    CASE WHEN b.doi IS NULL THEN c.authors_original ELSE b.authors_original END AS authors_original,
    COALESCE(b.openalex_name_status, c.openalex_name_status) AS openalex_name_status
)
FROM read_parquet('output/citations_with_openalex_authors.parquet') AS c
LEFT JOIN read_parquet('output/openalex_recovered_bylines.parquet') AS b USING (doi);
```

### Reproduce byline coverage

Use the original target CSV and the two derived OpenAlex artifacts listed in the [reported-run manifest](../config/reported-runs.toml). Generate a second incomplete-DOI CSV from the canonical-name merge with the same rules used for the original target list. `target_dois` requires a new output path.

```sh
poetry run python -B -m diversity_research.target_dois \
  --citations output/citations_with_openalex_authors.parquet \
  --output output/target_dois_after_canonical_names.csv
```

In DuckDB, count the incomplete DOI records at each step. Use a semi join to count recovery rows only for papers still incomplete after the canonical-name merge.

```sql
CREATE TEMP MACRO incomplete_dois(path) AS TABLE
SELECT doi
FROM read_csv(path, columns = {'doi': 'VARCHAR'}, header = true,
              delim = ',', quote = '"', escape = '"', auto_detect = false);

WITH corpus AS (
    SELECT count(*) AS total FROM read_parquet('data/citations.parquet')
), canonical_missing AS (
    SELECT doi FROM incomplete_dois('output/target_dois_after_canonical_names.csv')
), recovered AS (
    SELECT count(*) AS papers
    FROM canonical_missing
    SEMI JOIN read_parquet('output/openalex_recovered_bylines.parquet') USING (doi)
), missing_by_stage AS (
    SELECT 1 AS step, 'Scite' AS stage, count(*) AS missing
    FROM incomplete_dois('output/target_dois.csv')
    UNION ALL
    SELECT 2, 'Canonical OpenAlex names', count(*) FROM canonical_missing
    UNION ALL
    SELECT 3, 'OpenAlex byline recovery',
           (SELECT count(*) FROM canonical_missing) - (SELECT papers FROM recovered)
)
SELECT stage, total, total - missing AS complete,
       round(100.0 * (total - missing) / total, 2) AS complete_pct
FROM missing_by_stage CROSS JOIN corpus
ORDER BY step;
```

| Stage | Complete DOIs | Share of 69,851,862 DOIs |
| --- | ---: | ---: |
| Original Scite bylines | 51,912,695 | 74.32% |
| Canonical OpenAlex name merge | 55,873,633 | 79.99% |
| OpenAlex recovery overlay | 55,915,471 | 80.05% |

The canonical merge changed at least one author position on 11,382,156 papers. It completed the entire byline on 3,960,938 papers. The overlay recovered 41,838 additional papers and 63,410 author positions. The initial OpenAlex extracts contained IDs and canonical display names. The above results precede the retrieval and evaluation of raw byline names and alternate profile names.

### Fetch new OpenAlex evidence for remaining gaps

From the repository root, prepare the next round's local targets. The command uses the original DOI target CSV in citation row order and reads both completed enrichment artifacts. It drops already completed bylines, including papers in the recovery overlay. Use a new output directory. A full run records all three input hashes and verifies the merged citation checksum against the overlay. For a bounded local check, add `--max-row-groups 2` and use a separate output directory.

```sh
poetry run python -B -m diversity_research.prepare_openalex_refresh \
  --output output/openalex_round2
```

The owner-only output directory contains `unresolved_dois.parquet`, `profile_ids.parquet`, and `target_audit.json`. `profile_ids.parquet` deduplicates the existing OpenAlex IDs with a compatible profile at a still-incomplete author position. `unresolved_dois.parquet` marks papers with gaps that cannot be targeted using the available aligned IDs, including missing Scite bylines and unequal byline lengths.

Run the targeted snapshot queries in that directory after preparing the lists. Record the OpenAlex snapshot release used for both queries. Each query projects only the added evidence and the keys needed to align it. The target lists restrict which records are exported. The S3 globs may still read snapshot files to find matches.

```sh
(cd output/openalex_round2 && duckdb -batch -bail < ../../sql/get_openalex_refresh.sql)
```

The query produces `author_name_variants.parquet` for the selected IDs and `work_raw_bylines.parquet` for the initial work-level targets. The work extract retains work IDs, ordered author IDs and raw names, including null slots. These files supply evidence for the next merge. After evaluating the profile variants, any remaining profile-only gaps can be included in the work-level target list for a follow-up pull.

## Citations with OpenAlex fields

```sh
poetry run python -B -m diversity_research.merge_fields
```

The script joins `data/doi_field_map.parquet` to `output/citations_with_wgnd_ethnea.parquet` by exact DOI and looks up each field ID in `data/openalex_fields.csv`. It writes `field_id` and the field name (`field`). Identical DOI-to-field assignments collapse to one. Rows with a blank DOI or a missing or unknown field ID are skipped and counted. Papers with conflicting valid field IDs or no usable assignment have nulls for both field columns.

The join checks for duplicate citation DOI keys and preserves the citation row order and row groups. It writes temporary Parquet partitions of the DOI keys and field IDs in the output directory and removes them after the join. The owner-only output retains the upstream WGND and Ethnea audits. Its `fields_merge_audit` records matches by field ID, conflicting citation DOIs, skipped mapping rows, input checksums, and dependency versions.

To refresh an existing field-enriched export, use a new output path. The merge recognizes the prior field audit and replaces the old field columns, including any Scite score.

```sh
poetry run python -B -m diversity_research.merge_fields \
  --citations output/citations_with_wgnd_ethnea_fields.parquet \
  --output output/citations_with_wgnd_ethnea_openalex_fields.parquet
```

A local pilot read up to 16,384 rows from each of eight evenly spaced row groups in the existing field-enriched export and the OpenAlex map, including the first and last groups. The join preserved all 131,072 citation rows and their order, matched 68 DOIs across 15 fields against the 118,211 sampled map rows, skipped one blank mapping DOI, and found zero conflicting assignments. The merge took 0.75 seconds. These matches measure overlap between the two slices.

The full refresh matched 68,715,934 of 69,851,862 citation rows (98.37%) across all 26 OpenAlex fields. Of the 1,135,928 rows with null fields, 8,494 had conflicting valid field IDs. The merge skipped 4,004 mapping rows and took 5 minutes 14 seconds. Verification compared DOI order, year, citation statement counts, and field names across all 578 row groups. The configured match count comes from this snapshot. [Run configuration](../config/full.toml)

The Author-ity and agreement examples use `output/citations_with_wgnd_ethnea_openalex_fields.parquet`. If you created the field-enriched file with `make full`, pass `--citations output/reproduction/citations_with_wgnd_ethnea_fields.parquet` to those commands and to the Ethnicolr pilot that supplies the agreement comparison.

To include the fields in the minified dataset, point the minifier at the joined file.

```sh
poetry run python -B -m diversity_research.minify_diversity \
  --input output/citations_with_wgnd_ethnea_openalex_fields.parquet \
  --output output/diversity_minified_with_fields.parquet
```

## Ethnicolr Wikipedia/Wikidata pilot

The agreement workflow uses the Ethnicolr 2.1.0 full-name model trained on Wikipedia/Wikidata biographies. The 13 labels describe name associations in its training and evaluation populations. The score distributions and reference prediction sets have no established calibration for this citation dataset. [Ethnicolr release](https://pypi.org/project/ethnicolr/2.1.0/) · [Model card and MIT license](https://huggingface.co/gojiberries/ethnicolr)

Download the model weights once into the local data directory and keep them out of Git. The revision below is pinned by Ethnicolr 2.1.0. The pilot verifies the weight's SHA-256, loads the vocabulary, ordered labels, and reference statistics from the locked package, and scores locally. Author data stays on the machine.

```sh
mkdir -p -m 700 data/ethnicolr/wiki/lstm
revision=0b89b64ea7b8ace75917ab3681e0358e08ed6a5c
weight=wiki_name_lstm_pt.pt
curl --fail --location --output "data/ethnicolr/wiki/lstm/$weight" \
  "https://huggingface.co/gojiberries/ethnicolr/resolve/$revision/wiki/lstm/$weight"
```

Run a bounded pilot on the same sampling schedule as WGND and Ethnea. Use `--citations output/citations_with_wgnd_ethnea_openalex_fields.parquet` to include coverage and ambiguity counts by field when that file is available.

```sh
OMP_NUM_THREADS=2 MKL_NUM_THREADS=2 poetry run python -B -m diversity_research.ethnicolr_pilot
```

The default inference device is CPU. Use `--device cuda` when PyTorch can access a CUDA GPU. The audit records the selected device and, for CUDA, the GPU name and CUDA build version. On WSL, CUDA uses the NVIDIA driver supplied by Windows. If PyTorch loads a conflicting Linux NVIDIA library, put the matching WSL driver libraries first in `LD_LIBRARY_PATH` for the pilot command. [NVIDIA CUDA on WSL guide](https://docs.nvidia.com/cuda/wsl-user-guide/index.html)

The pilot normalizes Unicode to NFC and collapses whitespace while retaining punctuation and diacritics. The full-name model requires both name parts and leaves leading given-name initials unresolved. Each distinct model input is scored once. The pilot then restores one result per observed author position and preserves abstentions, including unsupported scripts and out-of-vocabulary inputs. Empty or unusable author lists are counted by paper in the audit.

To save the private author-position results, create `output/ethnicolr/` and add `--output output/ethnicolr/full_name.parquet`. The owner-only file contains the original DOI key and author index, a status, the top model label and score, all 13 class scores, and the model's 90% reference prediction set. Unscored rows have null labels and scores. The footer records the input and sampling configuration, model revision, artifact hashes, and aggregate coverage. The number of labels in each prediction set describes uncertainty under the reference model.

The full-name pilot scored 7,381 of 10,332 sampled author positions, with multiple labels in 6,590 reference sets. The earlier surname-only pilot scored 10,298 positions, with multiple labels in 9,838 reference sets. Both runs took about five seconds on CPU with two inference threads.

### Full Ethnicolr run

Use the full-run command with the same local weights as the pilot. It reads `data/citations.parquet` by default and creates a new result directory. On WSL, launch it with the matching NVIDIA libraries on the command's library path if needed.

```sh
OMP_NUM_THREADS=2 MKL_NUM_THREADS=2 poetry run python -B -m diversity_research.full_ethnicolr \
  --device cuda --output output/ethnicolr/wikipedia-full-name
```

The command checks DOI uniqueness and hashes the input. It partitions model inputs on disk, scores each distinct normalized name once, and writes one row per observed `(doi, author_index)`. The result includes abstentions, top labels, all class scores, and reference prediction sets. Use the DOI and author index to join results to citations. Rows are grouped by name bucket on disk. The completed directory contains the owner-only Parquet shards and `_audit.json` with model provenance and row counts. Keep space for the final data and temporary name partitions on the output filesystem.

The completed full-name run wrote 301,482,709 author-position rows and scored 233,711,878 positions (77.52%). Of the scored positions, 210,993,141 (90.28%) had multiple labels in their reference prediction set. The run took about 1 hour and 38 minutes on an NVIDIA GeForce RTX 3080.

## Matched author-position agreement pilot

This comparison checks that the WGND, revised Author-ity, and Ethnicolr full-name pilots use the same sampling schedule and have exactly the same `(doi, author_index)` keys. It writes aggregate CSVs for the full sample and by OpenAlex field, including a group for missing field assignments. Reuse the WGND, Author-ity, and Ethnicolr full-name pilot results if they are available.

```sh
mkdir -p -m 700 output/agreement
OMP_NUM_THREADS=2 MKL_NUM_THREADS=2 poetry run python -B -m diversity_research.ethnicolr_pilot \
  --citations output/citations_with_wgnd_ethnea_openalex_fields.parquet \
  --row-groups 8 --rows-per-group 256 --seed 20261206 \
  --model wikipedia-full-name --output output/agreement/ethnicolr-full-name.parquet
poetry run python -B -m diversity_research.agreement_pilot --output output/agreement/given_name_pilot
```

`method_coverage.csv` reports status counts. `pairwise_agreement.csv` reports how many positions resolved under both methods, each method alone, or neither method. Agreement and Cohen’s kappa for gender pairs use the jointly resolved denominator. Kappa is blank when it is undefined. `label_crosstabs.csv` lists observed cells on the jointly resolved positions. Cross-family ethnicity comparisons use native-label cross-tabs and leave exact agreement blank pending a crosswalk. A blank field ID in a `field` row denotes missing OpenAlex classification.

The revised pilot matched 10,332 author positions on 2,048 papers. Gender pairs agreed on 98.73% to 100% of jointly resolved positions, with overlap ranging from 630 to 3,757 positions across pairs. These are descriptive results for the sampled positions. Corpus-wide agreement requires joining the full WGND, Author-ity, and Ethnicolr outputs on `(doi, author_index)`.

## Study design proposals

A mature publication cohort, fixed citation windows, inclusion criteria for multi-author or original research papers, and models for citation counts and proportions are study design choices awaiting confirmation. The pipeline prepares data for evaluating those choices. In particular, the minified file's coverage filter changes the eligible population. Use the full enriched file and its denominator to quantify that selection before choosing an analysis population.
