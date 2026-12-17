# Ethnicity agreement on enriched author bylines

The comparison uses the full-name Ethnicolr export and the Ethnea and EthnicSeer labels from the Author-ity export. Both source audits identify the same citation snapshot, with both OpenAlex rounds, OpenAlex byline recovery and ORCID updates. The script reads only the author keys and model outputs needed for the comparison. It joins on DOI and author index, checks that all keys match and reconciles the joined count and assigned counts to the source audits.

The exploratory crosswalk is the same as in the matched pilot. It groups comparable labels into Asian, European, Hispanic/Spanish and African. The denominator for broad agreement consists of jointly classified positions with both labels mapped to these groups. The one-label comparison also requires a singleton Ethnicolr prediction set. The prediction-set comparison uses the same denominator as broad top-label agreement and counts cases where any member of the set maps to the other method’s group. Wide sets can agree under that definition. The report also retains jointly classified counts and native-label cross-tabs. These are measures of agreement between name associations.

Run from the repository root with DuckDB 2.0.1. The full comparison reads the merged `output/ethnicolr/wikipedia-full-name-enriched.parquet`, its original audit at `output/ethnicolr/wikipedia-full-name-enriched/_audit.json` and the Author-ity shards and audit. Keep the original Ethnicolr audit alongside the merged file. The run writes an aggregate JSON at a fresh path. Temporary author-position partitions stay under the private work directory and are removed on completion.

```sh
poetry run python -B research/ethnicity/full_agreement.py --output output/ethnicity_agreement_replay.json
```
