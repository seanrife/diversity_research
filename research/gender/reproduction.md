# Reproducing the gender association comparison

[Report](README.md) · [Study protocol](protocol.md) · [Research log](log.md) · [Seal](lock.json) · [Working environment](results/round3/runtime.json)

## Required snapshots

Start in the repository root. Use the existing Poetry environment from [project setup](../../README.md#setup-and-synthetic-check) and base R. The recorded environment was Linux x86-64, Python 3.15.2, NumPy 2.5.5, PyArrow 26.0.1, pandas 3.1.2, Unidecode 1.4.0 and R 4.1.2. The seed for folds and resampling was 20261214. The older byline pilot used 20261206. Leave the working tree used for the study intact. The seal covers the local versions of the five imported project modules that implement lookups and reference processing, including the working copies of gender_evidence, gender_trialist_validation and wgnd_ambiguity_pilot. Checking out the earlier base commit alone does not reproduce this study.

1. Obtain the authorized project Parquets and the existing 2,048-paper matched pilot. [Project input inventory](../../config/inputs.toml) and [enriched pilot commands](../../docs/methods.md#repeat-the-agreement-pilot-on-the-final-enriched-bylines) describe the project files. The four pilot files are citations, authority, wgnd and ethnicolr under `output/agreement/enriched_pilot/`. No database connection or full-corpus job is needed for this comparison.
2. Restore the three original reference files under `output/agreement/gender_evidence/reference/`. The [academic](../../docs/methods.md#gender-evidence-comparison) and [clinical](../../docs/methods.md#validation-on-clinical-trialists) commands give their exact download links and hashes. Only the downloads and checksums are needed.
3. Restore the public study inputs under `output/gender_study/inputs/`. [Main input manifest](inputs.json) and [source isolation manifest](extra.json) give filenames, URLs, license notes and SHA-256 digests. Preserve authorized snapshots locally. The Nobel API and some file links can change. A new response with a different checksum needs to be treated as a different study. These manifests identify inputs and cannot reconstruct missing bytes. Retain the original private files for exact replication.
4. If necessary, fetch missing public study inputs below with curl available. These optional commands make requests only for whole public files. They never upload names, DOIs or private keys. The default replay is offline. Provider availability and terms may limit reuse. On download failure quarantine partial files outside the input directory before a retry. The scripts refuse to silently replace existing snapshots.

```sh
umask 077
mkdir -p output/gender_study/inputs
poetry run python -B research/gender/inputs.py --fetch
PYTHONPATH=research/gender poetry run python -B -c 'from challenge import verify_extra; verify_extra(fetch=True)'
```

## Run

Use a new destination on each execution. The first command exercises small synthetic cases without fetching research data. The second rebuilds the aggregate results, checks the hash seal before external scoring and compares every output except machine-dependent runtime reports. The R command regenerates the descriptive tables and chart separately. The final check audits the saved aggregate tables without reading any names.

```sh
poetry run python -B -m unittest discover -s tests
bash research/gender/reproduce.sh output/gender_study/replay_01
Rscript --vanilla research/gender/summary/tables.R output/gender_study/replay_01 output/gender_study/summary_01
poetry run python -B research/gender/summary/audit.py
sha256sum --check research/gender/outputs.sha256
```

A successful replay exits with status 0. Use the same numerical environment. Tiny floating-point differences or R CSV formatting changes may cause a strict byte comparison to fail. Investigate differences before using a replay. The fitted methods use single-threaded OpenBLAS and OpenMP. Cached numeric features in `output/gender_study/*.npz` are private, tied to ordered name inputs and lookup-code fingerprints. To reproduce the cold run, archive just those generated caches in a private subdirectory before replay. No author-level outputs belong in version control.

The original sequence was study.py, round2.py, diagnostics.py, selection.R, round2.py --extended, validate.py --seal, validate.py, then summary/tables.R. The one-time seal records the protocol, code, manifests, development outcomes and selection before external scoring. A replay uses the existing seal. The local record cannot establish third-party registration or prevent intentional editing. The lock permits reproduction of an already observed result. Reusing these two cohorts for a future model choice will make them development data.

## Where to look

| File | Unit and interpretation |
| --- | --- |
| [summary/methods.csv](summary/methods.csv) | All 160 eligible decisions with the pilot and every main benchmark side by side. Rates are proportions. |
| [summary/screens.csv](summary/screens.csv) | Counts passing the same numeric screen per panel. Only the academic screen was used for selection. |
| [summary/selected.csv](summary/selected.csv) | The locked candidate in every slice, including geographic delegations, language lists and name forms. Subsets overlap. |
| [results/round1](results/round1) | Original package, retained for the leakage audit. Excluded from final selection. |
| [results/round2](results/round2) | Source exclusions and robustness challenges. |
| [results/round3](results/round3) | Final development roster after the spelling-model challenge. The same choice led both restricted rounds. |
| [results/checks](results/checks) | Source removals, paired differences, selection, simulations and shared calibration support at the end of round 2. |
| [results/external](results/external) | Frozen comparison, overlap, diagnostics, [final development frontier](results/external/development_frontier.csv) and [verdict](results/external/verdict.json). |
| [prior](prior) | Archived earlier checks on corpus coverage, method support and use of Ethnicolr. Separate from this replay. |

In each round, decisions.csv gives known, assigned, unknown assigned, wrong, overall failure, cluster sizes through effective N, and reference-specific counts. Subtract wrong from assigned for correct assignments and assigned from known for abstentions. Blank rates mean an empty denominator. calibration.csv and bins.csv give own and shared score supports, average predictions and outcomes. The shared subset in those two files requires WGND pooled, the round's nom score, stack, vote fraction and SSA. The stricter shared_scores.csv also requires two eligible source lists. The column called known on shared rows counts only that support. Use the relevant complete panel for overall coverage. Bins are zero-based, left-closed and right-open with 1 included in bin 9.

In papers.csv and pilot_origin.csv, positions include all byline entries. Each all-level DOI counts once. Other dimensions partition those same papers. The female column counts assigned F associations. total_sum sums Scite citation statements. The paired files use candidate minus comparator, with gain and loss defined by assignment. Risk intervals compare conditional rates on each method's own assignments. The two simulation designs reuse draws across methods. Columns distinguish the full reference value, reference value in retained teams and the estimate in the retained teams. low_mixed and high_mixed always refer to the entire simulated cohort.

The main study records only aggregate outputs. Uncertainty about upstream dictionary construction, conversions and individual overlap is documented in the [report](README.md). Preserve historical data as received. Do not replace their reference labels with algorithm output.
