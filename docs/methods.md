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

### Full WGND rerun on the final bylines

Build the shared classification input from the canonical OpenAlex merge, the first byline recovery, the second OpenAlex updates, and the ORCID updates, in that order. The build verifies that each update matches the preceding author list and retains the citation order and OpenAlex field assignments. It carries forward the author counts for existing lists and reads the count from the recovered list when a paper gains a byline. The resulting file provides the `author_count` required by the full Author-ity command.

```sh
poetry run python -B -m diversity_research.prepare_final_citations \
  --output output/citations_with_final_bylines.parquet
poetry run python -B -m diversity_research.full_wgnd \
  --citations output/citations_with_final_bylines.parquet \
  --workers 9 --output output/wgnd/full_enriched_by_doi
```

The citation Parquet footer records the source checksums and updates applied. WGND publishes one shard per citation row group and records the source checksum, citation and author-position counts, classification totals, and lookup provenance in `_audit.json`.

The enriched run assigned WGND associations to 73,109,319 of 301,579,295 author positions (24.24%) across 69,851,862 citation rows. Coverage on the original names was 20.33%. The 578 output shards each reconcile against the enriched author counts for their source row group. [Run manifest](../config/reported-runs.toml)

### Compare weighted lookups for mixed WGND codes

Reuse the 1,000 papers from the [OpenAlex works pilot](#pilot-paper-specific-names-for-papers-outside-the-round-2-works-pull) with their final corpus bylines. The cached responses supply an affiliation country when the work DOI, number of authors, position, unique OpenAlex author ID, and name evidence align and OpenAlex records one country. The two variants preserve existing WGND labels and revisit only the positions with mixed WGND codes. Each uses the same given-name key that produced the mixed codes, requires at least 20 observations, and assigns a label only when one explicit code accounts for at least 95% of recorded observations from the reference source. Unknown counts stay in the denominator.

- The **affiliation-country lookup** selects the corresponding national government source from WGND, such as `DK_gov` for Denmark. Coverage depends on a usable country and a matching name in that source.
- The **U.S. reference lookup** uses `US_gov` for every name as a fixed comparison. Its name frequencies describe that reference population.

```sh
poetry run python -B -m diversity_research.wgnd_ambiguity_pilot --output output/wgnd/ambiguity_pilot.json
```

The sample had 3,239 author positions, including 1,167 with mixed codes. Baseline WGND assigned 428 labels (13.21%). The affiliation-country rule added 459 labels (27.38% total coverage) and the U.S. reference added 973 (43.25%). The affiliation rule supplied 13 additions beyond the U.S. rule, and both variants agreed on 445 of 446 shared additions. The audit gives agreement with Genni, SexMac, and SSNgender on the newly labeled positions where each comparison method also supplied a label. The pilot measures consistency across name-association methods on papers sampled for name gaps. [WGND source counts](https://github.com/IES-platform/r4r_gender/blob/main/wgnd/README.md) · [Run manifest](../config/reported-runs.toml)

### Test consensus across WGND country sources

On the same sample, apply a third rule to the mixed-code positions. For the original matched name key, use each national government source with at least 20 observations as one country vote. Require at least three such countries and require the same code to account for at least 95% of observations in every eligible country. Unknown codes remain in each denominator. Each country can prevent an assignment regardless of the size of its source. The audit lists the supporting country codes and weakest qualifying share for each added name key. The country codes describe the reference sources used for the lookup.

```sh
poetry run python -B -m diversity_research.wgnd_ambiguity_pilot \
  --minimum-observations 20 --minimum-share 0.95 --minimum-countries 3 \
  --output output/wgnd/consensus_pilot.json
```

Consensus added 903 labels, raising sample coverage from 13.21% to 41.09%. Of the 264 mixed-code positions still unresolved by consensus, 68 had fewer than three qualifying countries and 196 lacked agreement at the threshold. There were 883 shared additions with the U.S. reference and 413 with the affiliation-country rule. Both comparisons agreed on every shared label. Consensus added 20 labels beyond the U.S. reference, which added 90 beyond consensus. On positions filled by consensus and labeled by another method, agreement was 218 of 218 for Genni, 846 of 846 for SexMac, and 878 of 878 for SSNgender. The 484 matched name keys had a median of ten supporting country sources. These are coverage and agreement estimates on the cached pilot. [Run manifest](../config/reported-runs.toml)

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

The first OpenAlex merge uses two archived inputs. The DOI-to-author-ID export came from a Python script that ran DuckDB one works shard at a time. The profile export contains canonical display names and ORCIDs for the author IDs in those bylines. Use the archived inputs to reproduce this merge. Raw paper-byline names and alternate profile names are collected by the later targeted refresh. [First-pull provenance](data-access.md#first-openalex-author-data-pull) · [Targeted refresh](#fetch-new-openalex-evidence-for-remaining-gaps)

```sh
poetry run python -B -m diversity_research.merge_openalex_authors \
  --doi-authors data/doi_authors*.parquet \
  --author-names data/openalex_author_names.parquet
```

The merge uses `data/citations.parquet` by default and publishes a private `output/citations_with_openalex_authors.parquet`. Provide `--citations` and `--output` for a bounded pilot or a different path. The output keeps citation rows, DOI order, and citation counts. `openalex_authors` holds the ordered profile IDs, display names, and normalized ORCIDs. `openalex_name_status` records the paper-level result, and `authors_original` stores the old JSON byline where `authors` was edited. Missing citation bylines and unequal byline lengths retain the available OpenAlex names in `openalex_authors` for review.

The merge uses canonical profile display names. It fills an incomplete structured name only at an aligned position with compatible name evidence or a matching ORCID. It checks known name parts, rejects conflicting ORCIDs, and leaves ambiguous matches and conflicting snapshot records unresolved. It keeps existing author attributes and records source checksums, matching outcomes, and supplemented-position counts in the Parquet footer.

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

The archived `author_name_variants.parquet` matches the selected author IDs and contains `display_name_alternatives` for each ID. `sql/get_openalex_refresh.sql` specifies that lookup. The command that created the archived profile extract remains unverified. The paper-by-paper pull ran on campus with `get_names_oa_round2.py`, which writes batches of work IDs and ordered lists of author IDs and raw names, including null slots. The work parts are copied to `output/openalex_round2/parts/` for validation against the run manifest before consolidation. [Second-pull provenance](data-access.md#second-openalex-author-data-pull)

### Apply the second OpenAlex pull

```sh
poetry run python -B -m diversity_research.merge_openalex_round2
```

The command applies the second pull to the unresolved DOI list from the two earlier passes. It checks the campus batch inventory, repairs the shortened DOI in the working data, and leaves work bylines with conflicting lists unresolved. For a bounded run, set `--pilot-groups 2` and `--output` to a fresh path.

For an existing Scite byline, it requires a unique match in both directions and checks order when the author counts agree. A work's own raw name can fill a missing part when it can be matched to that author. If more evidence is needed, an aligned OpenAlex profile supplies alternate names. Several competing expansions of an initial leave it unresolved. For papers without a Scite byline, every position needs a name split corroborated by an original Scite record for the same OpenAlex author ID among the selected papers. The command preserves existing name parts and author positions.

The owner-only `output/openalex_round2/byline_updates.parquet` contains one row per DOI changed in this pass, the previous byline, and the evidence used for each edited position. Its audit records source checksums, papers changed, and papers newly complete. Apply the results alongside the earlier recovery by left-joining both files to the citation export.

```sql
SELECT c.* REPLACE (
    COALESCE(r2.authors, r1.authors, c.authors) AS authors,
    CASE WHEN r2.doi IS NOT NULL OR r1.doi IS NOT NULL
         THEN COALESCE(c.authors_original, c.authors) ELSE c.authors_original END AS authors_original,
    CASE WHEN r2.doi IS NOT NULL THEN 'openalex_round2_supplemented'
         ELSE COALESCE(r1.openalex_name_status, c.openalex_name_status) END AS openalex_name_status
), r2.round2_evidence
FROM read_parquet('output/citations_with_openalex_authors.parquet') AS c
LEFT JOIN read_parquet('output/openalex_recovered_bylines.parquet') AS r1 USING (doi)
LEFT JOIN read_parquet('output/openalex_round2/byline_updates.parquet') AS r2 USING (doi);
```

The completed merge examined all 13,936,391 target DOIs. It improved 7,593,962 author positions on 3,090,868 papers and completed the full byline for 1,154,880 papers. Alternate names supplied 7,569,931 of the position changes. Names from paper bylines supplied the other 24,031, including 132 positions on papers recovered with corroboration. The join preserved all 69,851,862 citation rows and the updates have no DOI overlap with the first recovery. Across all stages, 57,070,351 papers have complete bylines (81.70%, up 1.65 percentage points in this pass). [Run manifest](../config/reported-runs.toml)

### Supplement unresolved bylines with ORCID names from BigQuery

Prepare a local pilot from the merged citations and the unresolved DOI list. That list accounts for the first OpenAlex recovery. Pass `--round2-updates` to apply the second pull before finding the remaining gaps. The command checks ORCID checksums, uses an ID supplied by Scite or attached to a uniquely aligned OpenAlex author, and keeps the author-position links in `orcid_plan.parquet`. It selects only author positions that are still incomplete after the updates. Use `--citations` and `--targets` for a later byline version. [ORCID identifier structure](https://support.orcid.org/hc/en-us/articles/360006897674-Structure-of-the-ORCID-Identifier)

```sh
poetry run python -B -m diversity_research.orcid_names prepare \
  --round2-updates output/openalex_round2/byline_updates.parquet \
  --max-row-groups 2 --output output/orcid_pilot_round2
```

Use an authenticated Google Cloud `bq` CLI and an existing writable staging dataset in the same location as the public snapshot. Replace the project and dataset names below with yours. The command checks the snapshot schema, uploads only `orcid_ids.csv`, and queries the 2026 snapshot provided by ORCID and Digital Science. Both commands stage the IDs in a temporary table with a 24-hour expiration and attempt to remove it after use. The dry run estimates the query bytes. Use that estimate to set `--max-bytes-billed` for the actual query. [ORCID on BigQuery](https://info.orcid.org/orcid-public-data-file-on-google-big-query/) · [BigQuery CLI](https://docs.cloud.google.com/bigquery/docs/reference/bq-cli-reference) · [Cost controls](https://docs.cloud.google.com/bigquery/docs/best-practices-costs)

```sh
poetry run python -B -m diversity_research.fetch_orcid_bigquery \
  --input output/orcid_pilot_round2 --output output/orcid_pilot_round2/public_names \
  --project your-project --dataset your_staging_dataset --dry-run

poetry run python -B -m diversity_research.fetch_orcid_bigquery \
  --input output/orcid_pilot_round2 --output output/orcid_pilot_round2/public_names \
  --project your-project --dataset your_staging_dataset --max-bytes-billed 2147483648
```

The dry run for the full Round 2 list of 494,797 IDs estimated 1,453,451,161 bytes. The 2 GiB cap above covers that estimate. The dry run stages the IDs and validates the query without reading the name results.

The retrieval produces an `orcid_names.csv` with one row per matched ID and an audit with the snapshot table, hashes, and query. Only public structured given and family names are eligible. Resolve names locally against the original position and known name parts. With an unavailable Scite byline, every OpenAlex position must have a distinct linked ORCID and a compatible display name. The output is a DOI-keyed overlay with original bylines and per-position provenance. Its audit distinguishes papers with any change and papers with newly complete bylines.

```sh
poetry run python -B -m diversity_research.orcid_names apply \
  --input output/orcid_pilot_round2 --names output/orcid_pilot_round2/public_names/orcid_names.csv \
  --output output/orcid_pilot_round2/recovered_bylines.parquet
```

For a corpus run, omit `--max-row-groups` and use a new output directory such as `output/orcid_full_round2`. Left-join `recovered_bylines.parquet` by DOI after the OpenAlex updates and use the ORCID byline where present. The resulting DOI count has the same denominator as the citation export.

The corpus run returned public name pairs for 479,784 of 494,797 targeted ORCIDs (96.97%). Of those pairs, 453,038 passed the local name checks before matching to authors. The merge updated 2,137,368 author positions on 818,061 papers and completed the byline on 291,565 of those papers. Each updated DOI matched its planned input byline, and none of the updates overlapped with bylines already completed by OpenAlex. Complete-byline coverage rose from 81.70% to 82.12% (57,361,916 of 69,851,862 DOIs). [Run manifest](../config/reported-runs.toml)

### Pilot paper-specific names for papers outside the Round 2 works pull

The pilot selects from the 3,579,585 DOIs outside the Round 2 works pull that still have incomplete bylines after the profile and ORCID updates. The default seed selects one row group in each of 24 intervals across the citation file. It draws a random candidate pool from those groups, then samples across 20-year periods, OpenAlex fields, and whether the paper has one gap or multiple gaps. The rates describe this deliberately balanced pilot sample.

```sh
poetry run python -B -m diversity_research.openalex_byline_pilot --output output/openalex_work_name_pilot prepare
poetry run python -B -m diversity_research.openalex_byline_pilot --output output/openalex_work_name_pilot fetch
poetry run python -B -m diversity_research.openalex_byline_pilot --output output/openalex_work_name_pilot evaluate
```

The fetch uses the single-work endpoint by DOI, caches responses for resuming, and uses `OPENALEX_API_KEY` if set. To repeat an existing evaluation, reuse the cached responses, since the live work records can change. The local evaluation requires the normalized DOI, author count, author position, and linked OpenAlex author ID to agree. The existing name parts must uniquely align to the paper-specific raw name. It records the previous name, the source work and author IDs, and the changed name parts in the private `changes.json`. The `results.json` audit records response hashes, reasons for unresolved positions, and gains in complete names and bylines. The pilot updates are kept alongside the existing corpus artifacts. [OpenAlex single-work requests](https://help.openalex.org/api/get-single-entities/) · [OpenAlex authorship fields](https://help.openalex.org/data/authorships/)

The 1,000-paper pilot found matching work DOIs for 976 papers. The work names made 21 of 1,514 targeted positions usable (1.39%), across 11 papers. Nine papers gained complete bylines (0.90%). At 1,255 positions the raw name supplied no usable name part. A convenience review corroborated 16 changes across eight papers using accessible publisher bylines and one GeoRef record. The local `publisher_review.json` records the sources. [Run manifest](../config/reported-runs.toml)

### Test PubMed bylines on the same DOI sample

The follow-up queries the original 1,000 pilot DOIs through NCBI ESearch, retrieves the candidate records through EFetch, and verifies DOI matches against the returned XML. It evaluates only the gaps that remain after applying the sampled OpenAlex work-name updates. PubMed's structured `ForeName` and `LastName` can fill a gap when a unique complete author list has the same length, name evidence is compatible, and the match is unique at the same position. A missing surname requires a shared ORCID. Initials and collective authors do not supply personal names. [NCBI E-utilities](https://www.ncbi.nlm.nih.gov/books/NBK25499/) · [PubMed author fields](https://dtd.nlm.nih.gov/ncbi/pubmed/doc/out/250101/el-AuthorList.html)

```sh
poetry run python -B -m diversity_research.pubmed_byline_pilot fetch --output output/pubmed_byline_pilot
poetry run python -B -m diversity_research.pubmed_byline_pilot evaluate --output output/pubmed_byline_pilot
```

The fetch caches the original search and XML responses. Set `NCBI_EMAIL` to include a contact address in new requests. The evaluate command uses the archived responses, verifies their checksums, and counts results by OpenAlex field and by publication before or from 2002, when PubMed began routinely including full names if published. [PubMed author indexing policy](https://pubmed.ncbi.nlm.nih.gov/help/#author-indexing-history)

PubMed matched 224 of the 1,000 DOIs, including 95 published from 2002 onward. Those 224 papers accounted for 309 of the 1,493 remaining gaps. At 292 positions the byline matched but the given name was absent or initials only. The other 17 positions failed alignment or author-list checks. The pilot added zero usable author names or complete bylines. [Run manifest](../config/reported-runs.toml)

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

### Repeat the agreement pilot on the final enriched bylines

Reuse the 2,048 DOIs and their field assignments from the original comparison. Apply the OpenAlex recovery and Round 2 updates followed by ORCID to the canonical OpenAlex merge. The sample command verifies the original DOI order and bylines against the previous input, checks each update against its preceding byline, and retains the eight sampled groups so all classifiers read the same rows.

```sh
pilot=output/agreement/enriched_pilot
poetry run python -B -m diversity_research.prepare_enriched_agreement --output "$pilot/citations.parquet"
poetry run python -B -m diversity_research.wgnd_pilot \
  --citations "$pilot/citations.parquet" --output "$pilot/wgnd.parquet"
poetry run python -B -m diversity_research.ethnea_pilot --include-authority-methods \
  --citations "$pilot/citations.parquet" --output "$pilot/authority.parquet"
OMP_NUM_THREADS=2 MKL_NUM_THREADS=2 poetry run python -B -m diversity_research.ethnicolr_pilot \
  --citations "$pilot/citations.parquet" --model wikipedia-full-name --output "$pilot/ethnicolr.parquet"
poetry run python -B -m diversity_research.agreement_pilot --citations "$pilot/citations.parquet" \
  --wgnd "$pilot/wgnd.parquet" --authority "$pilot/authority.parquet" \
  --full-name "$pilot/ethnicolr.parquet" --output "$pilot/report"
```

The enriched sample had 10,336 author positions on the same 2,048 DOIs. Gender agreement ranged from 98.76% to 100% where both methods gave a label. Joint coverage ranged from 6.81% to 46.46% across pairs. All four gender methods produced a label for 400 positions and agreed on all 400. The ethnicity pairs shared 2,954 to 3,166 resolved positions. The report includes native-label cross-tabs. Exact ethnicity agreement awaits a shared label mapping. [Run manifest](../config/reported-runs.toml)

## Study design proposals

A mature publication cohort, fixed citation windows, inclusion criteria for multi-author or original research papers, and models for citation counts and proportions are study design choices awaiting confirmation. The pipeline prepares data for evaluating those choices. In particular, the minified file's coverage filter changes the eligible population. Use the full enriched file and its denominator to quantify that selection before choosing an analysis population.

## Gender evidence comparison

The exploratory comparison evaluates all 15 nonempty subsets of WGND, Genni, SexMac and SSNgender. For each subset it varies the minimum number supporting the assigned label. Unanimity requires every available label to agree. Majority allows dissent when one label has more votes than the other. Both rules abstain on ties. Several methods use overlapping name evidence, so vote counts measure corroboration without establishing independent confirmation.

Coverage counts authorships and nonempty complete bylines in the enriched 2,048-paper agreement pilot. The separate reference comparison uses the published Santamaría–Mihaljević records, joining the supplied first and middle names as the given-name field. Its error denominator is the number of classified records with a binary reference annotation. The output also counts assignments to records with unknown reference labels. The reference labels were curated from several source datasets and have different provenance from voluntary self-identification. Choosing a rule on this benchmark makes its measured performance exploratory. [Benchmark study](https://doi.org/10.7717/peerj-cs.156)

Run from the repository root with the enriched pilot in place. Keep the downloaded names local. The second command variant applies the existing three-country WGND rule to ambiguous keys before combining methods.

```sh
work=output/agreement/gender_evidence
mkdir -p -m 700 "$work/reference"
curl -fsSL https://raw.githubusercontent.com/GenderGapSTEM-PublicationAnalysis/name-gender-inference/8488c9e2459924273f71ecf205642370cbfd530b/name_gender_inference/test_data/raw_data/all.csv -o "$work/reference/all.csv"
echo "3e55498cba6ef387a74e3f14fd16b9605b4743e64d4202fd16fa769af6d04281  $work/reference/all.csv" | sha256sum -c -
poetry run python -B -m diversity_research.gender_evidence "$work/reference/all.csv" > "$work/comparison.csv"
poetry run python -B -m diversity_research.gender_evidence --wgnd-consensus --paired-report "$work/paired.json" "$work/reference/all.csv" > "$work/consensus.csv"
```

### Validation on clinical trialists

The VanHelene et al. release provides given names and counts of men and women. Its 32,968 included trialists have a resolved given name and a binary reference annotation. This validation exercises strict WGND or cross-country WGND alongside SexMac and SSNgender. Genni requires a surname. Count each trialist once using one copy of the published name frequencies, ignore the API predictions, and count errors only among assigned labels. The cohorts may overlap bibliographic sources used in the dictionaries. [Study](https://doi.org/10.1371/journal.pdig.0000456) · [Harvard Dataverse release](https://doi.org/10.7910/DVN/HZSTFZ)

```sh
work=output/agreement/gender_evidence
mkdir -p -m 700 "$work/reference"
curl -fsSL https://dataverse.harvard.edu/api/access/datafile/8141650 -o "$work/reference/hemonc.tab"
echo "46ef025e642b4b04a3257d37ceb161aefbbbbfecfb9ee48b560cb24ff52afec2  $work/reference/hemonc.tab" | sha256sum -c -
poetry run python -B -m diversity_research.gender_trialist_validation --paired-report "$work/trialist_changes.json" "$work/reference/hemonc.tab" > "$work/trialists.csv"
```

The same three-method validation can use Sebo's 6,131 Swiss physician records. Only the given name and the study's reference label are used. In both cohorts the paired report tracks gains, losses, and their respective mismatch counts for a minimum of one label with no dissent. It estimates the difference in mismatch rates among classified records using 4,000 paired bootstrap draws over distinct recorded given names. This interval describes within-cohort variability and depends on treating name groups as independent. [Physician study](https://pubmed.ncbi.nlm.nih.gov/34629970/) · [Source data](https://doi.org/10.17605/OSF.IO/KR2MX)

```sh
work=output/agreement/gender_evidence
curl -fsSL https://osf.io/download/wjv7q/ -o "$work/reference/physicians.dta"
echo "dd7be2385194c4c6e809d7a8726b15a9e1a4184ae255973934e15ed1e2a6f94e  $work/reference/physicians.dta" | sha256sum -c -
poetry run python -B -m diversity_research.gender_trialist_validation --swiss-physicians --paired-report "$work/physician_changes.json" "$work/reference/physicians.dta" > "$work/physicians.csv"
```

### Full-corpus cross-country WGND comparison

Run this aggregate comparison on the final enriched bylines after the full WGND and Author-ity exports are complete. Both alternatives accept a single label and require agreement among all methods that give a label. The alternative applies cross-country consensus only to previously ambiguous WGND keys. A new WGND vote can fill a gap, agree with an existing label, or create dissent and make a position unresolved.

```sh
mkdir -p -m 700 output/agreement/gender_evidence
OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 poetry run python -B -m diversity_research.full_gender_evidence --workers 6 > output/agreement/gender_evidence/full_consensus.json
```

The command checks the citation and WGND input hashes, aligns both author-position exports by DOI and author index, and checks paper boundaries against the citation author counts. The denominator for complete bylines includes all citation DOIs. An empty byline contributes zero complete papers. The JSON records baseline and consensus totals, gains and losses under the paired comparison, and the number of previously ambiguous WGND positions receiving a vote. Measure external reference-label mismatches separately using the validation commands above.

Across 69,851,862 DOIs, complete byline coverage rose from 49.07% to 50.37%. Cross-country WGND completed 912,727 additional bylines and made 6,158 previously complete bylines incomplete. Author-position coverage rose from 71.64% to 72.33%. The expanded rule is a candidate for higher coverage, with strict WGND available as a sensitivity comparison.

Accuracy evidence is strongest for the observed reference cohorts. Among newly classified records, the four-method comparison had zero mismatches in 27 academic-author records. The three given-name methods had one mismatch in 53 trialists and zero in 55 Swiss physicians. The overall trialist mismatch-rate change was +0.0016 percentage points, with a paired name bootstrap interval of −0.0027 to +0.0090 points. These results leave uncertainty about mismatch rates among the newly covered authorships in the interdisciplinary corpus. Establishing accuracy preservation for those authorships requires a corpus-relevant reference sample and a prespecified acceptable change in mismatch rate. [Run manifest](../config/reported-runs.toml)

For an accuracy sensitivity analysis, let `b` be the strict rule's true error rate among classified positions and `l` the true error rate among positions the consensus rule makes unresolved. Adding a WGND vote cannot reverse a label under the no-dissent rule. With 2,079,985 newly classified positions and 13,743 newly unresolved positions, the consensus rule preserves overall accuracy among classified positions if the error rate among newly classified positions is at most `b + (13743 / 2079985) × (l − b)`. Using the academic benchmark's strict-rule mismatch rate of 116/5,005 as an illustrative baseline, the threshold ranges from 2.30% to 2.96% as the error rate among removed classifications ranges from zero to 100%. This is a sensitivity calculation. The actual full-corpus baseline error rate is unknown.

### Contribution of each method with the other three available

In the enriched pilot, adding each method to the other three under the one-label, no-dissent rule increased net coverage. Cross-country WGND added 738 classified positions and 194 complete bylines. Genni added 132 positions and 12 complete bylines. SexMac added 172 positions and 59 complete bylines. SSNgender added 226 positions and 23 complete bylines. These are separate comparisons against different three-method subsets. A method can supply the only available label or introduce dissent, so each difference is a net contribution.

On the academic benchmark, the four-method mismatch rate was 115/5,031 (2.29%). The rate was 89/4,693 (1.90%) with WGND omitted, 113/4,935 (2.29%) with Genni omitted, 101/4,906 (2.06%) with SexMac omitted, and 99/4,974 (1.99%) with SSNgender omitted. These rates describe each rule's classified subset. A comparison on labeled records whose outcome changes is needed to estimate the error cost of the added coverage. [Subset results](../output/agreement/gender_evidence/consensus.csv)

### Error by number of agreeing methods

For the four-method combination with cross-country WGND, subtract adjacent cumulative no-dissent rules to isolate each level of support. The academic benchmark recorded 84/691 mismatches with exactly one label, 19/598 with two, 12/1,285 with three, and 0/2,457 with four. The one-label rule completes 992 of 2,048 pilot bylines. Requiring at least two agreed labels completes 700, a difference of 292 bylines. As a separate check, single-label assignments had 152/2,431 mismatches in the clinical trialist validation and 38/1,013 in the Swiss physician validation. Both clinical benchmarks use three given-name methods. Error rates are cohort-specific and the method votes can share source evidence.

### Primary gender classification on enriched bylines

Use `packaged_association` from the nomquamgender shards in `output/nomquamgender/full_enriched_by_doi/` or their merged Parquet file. Join by `(doi, author_index)` on the same enriched byline snapshot. The packaged rule assigns the F association at a score of .90 or higher and the M association at .10 or lower. Keep nulls as unresolved. Use `packaged_status` to audit abstentions. Use the other association columns for comparisons only. [Decision log](decisions.md#primary-gender-classification)

In the December 15 run, standalone packaged nomquamgender assigned 202,138,460 of 301,579,295 author positions (67.03%). It completed 31,901,193 of 69,851,862 bylines (45.67%). At least two assigned positions were available on 43,032,463 of 56,986,082 multi-author papers (75.51%). [Full-run audit](../output/nomquamgender/full_enriched_by_doi/_audit.json)

To use one file for downstream joins, merge the shards into `output/nomquamgender/full_enriched_by_doi.parquet`. Keep the audit at `output/nomquamgender/full_enriched_by_doi/_audit.json` and verify the merged copy against the shards before removing them. [Merge command](../README.md#combine-parquet-shards)

### Full nomquamgender export on enriched bylines

Run from the project root on Linux after the [four-method comparison inputs](#full-corpus-cross-country-wgnd-comparison) are available. The defaults read the final citation bylines, the matching WGND and Author-ity shards and their audits, and data/wgnd.parquet. The [study manifests](../research/gender/reproduction.md#required-snapshots) identify the pinned nomquamgender 0.1.4 wheel and per-source JSON in output/gender_study/inputs. The program reads their dictionary data offline. No additional package installation or author uploads are needed.

```sh
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 poetry run python -B -m diversity_research.full_nomquamgender --workers 2
```

The default destination is `output/nomquamgender/full_enriched_by_doi/`. Specify a fresh path with `--output` for another run. Each worker loads both lookups, reads one pair of existing classifier shards at a time and processes citation batches of up to 8,192 papers. Reduce workers to one if memory is limited. Progress goes to stderr. The program stages owner-only files and publishes the directory after reconciliation. It refuses existing destinations. A failed run requires restarting from the beginning.

One Parquet shard per citation row group retains each DOI and zero-based author index. The program verifies upstream citation checksums, audited DOI uniqueness and counts, dictionary hashes and every position key. Each variant has an association, status, match method, source count and female share. Packaged uses all sources. Restricted uses 26 retained sources. Restricted_two requires at least two retained sources. All use the pilot's exact given-name and first-token matching, initial exclusions and inclusive .10/.90 cutoffs. [Source details](../research/gender/methods.md)

The four_association column combines country-extended WGND, Genni, SexMac and SSNgender. Each four_plus column adds one variant to the four underlying votes. A single unopposed label suffices and any dissent leaves the position unresolved. The three nomquamgender variants never vote together. Missing associations remain null. These combined columns are available for coverage comparisons.

The JSON printed at completion is saved as `_audit.json`. Each method includes counts, gains and losses against the four-vote baseline. Divide positions by total positions, any_papers and complete by all papers, and complete_multi and with_pair by multi-author papers. Empty bylines stay in the paper denominator. For the current snapshot expect 578 shards, 69,851,862 papers, 301,579,295 positions and the [previous four-vote baseline](../research/gender/prior/full_consensus.json) of 218,118,915 assigned positions and 35,181,318 complete papers.

To check the export on the matched pilot alone, run `poetry run python -B research/gender/followup/check_nomquamgender_export.py`. This splits the pilot into two temporary groups and compares all pilot evidence columns and coverage counts.

### Paper-level gender and ethnicity diversity

Run from the repository root with DuckDB and the merged nomquamgender and Ethnicolr exports in place.

```sh
poetry run python -B -m diversity_research.merge_paper_diversity
```

The program checks the classification audits against the final enriched citation checksum. It partitions the projected columns by DOI and verifies that each classifier has every expected author index exactly once. It summarizes each method by DOI and left-joins the summaries to the enriched citation rows. The private output directory `output/citations_with_author_diversity/` contains `papers.parquet` and `_audit.json`. Use `--output` to select a fresh destination.

The paper file retains the DOI, year, Scite counts, author count and OpenAlex field. It excludes raw bylines. Each rule supplies a map of native labels to counts, classified and distinct-category counts, and observed pairwise diversity. The rules are standalone nomquamgender (`gender`), Ethnicolr’s scored top label (`ethnicity_top`) and Ethnicolr’s scored label when the prediction set has exactly one member (`ethnicity_singleton`).

For a paper with `n` classified positions and label counts `n_k`, pairwise diversity is `(n² - sum(n_k²)) / (n(n-1))`. It is null when fewer than two positions are classified. Homogeneous classified pairs give zero. All citation DOIs are retained, including empty bylines and papers without labels. The measures apply to the classified positions for each rule, so keep the coverage denominators when comparing papers or methods.

The pairwise fields in `papers.parquet` are the team-size-corrected Blau indices.
For a coverage threshold, divide the count classified under each rule by
`author_count` where positive.

### Exploratory, confirmatory, and holdout exports

Run the export from the repository root after producing `papers.parquet`.

```sh
poetry run python -B -m diversity_research.split_paper_analysis
```

The command writes three Parquet files and a manifest to `output/analysis/`.
Use `--source` and a fresh `--output` path to test with a pilot. Use the
recorded default seed (20261217) and the same source snapshot to reproduce
assignments. The manifest records the source checksum and the exact native
labels represented by the numeric category count columns.

Within each publication-year, OpenAlex-field, and team-size stratum, the
program orders DOIs by a seeded hash and cycles through five slots from a
seeded starting offset. Each five-paper cycle allocates one paper to
exploratory analysis, two to confirmation, and two to holdout. Small strata
can have fewer papers than slots. Missing year, field, or team size is
retained. The team-size bands are 0, 1, 2, 3–5, 6–10, 11–20, and 21 or more.
Allocation precedes analysis eligibility and uses neither citations nor
classification results. Coverage is undefined for zero or missing team size.

In R, open the exploratory file with `arrow::open_dataset()` to select or
filter before collecting data. Read the confirmatory file after freezing the
analysis plan and reserve the holdout file until the confirmatory results
are recorded. Papers by the same author can appear across splits, so this
design supports replication within the same bibliometric snapshot.
