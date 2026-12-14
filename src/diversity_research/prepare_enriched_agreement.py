"""Apply the final byline updates to the earlier agreement pilot's sampling frame."""

import argparse
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow as pa
import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256
from .lib import decode_authors, sample_citation_row_groups
from .openalex_byline_pilot import _latest, _updates
from .target_dois import _paper_status


_CITATIONS = Path("output/citations_with_openalex_authors.parquet")
_FIELDS = Path("output/citations_with_wgnd_ethnea_openalex_fields.parquet")
_UPDATES = (
    Path("output/openalex_recovered_bylines.parquet"),
    Path("output/openalex_round2/byline_updates.parquet"),
    Path("output/orcid_full_round2/recovered_bylines.parquet"),
)
_COLUMNS = ["doi", "authors", "year", "supporting", "contradicting", "mentioning", "total", "field_id", "field"]


def prepare(output, *, group_count=8, rows_per_group=256, seed=20261206,
            citations=_CITATIONS, fields=_FIELDS, updates=_UPDATES):
    if output.exists():
        raise FileExistsError(output)
    inputs = (citations, fields, *updates)
    fingerprints = {str(path): _fingerprint(path) for path in inputs}
    with pq.ParquetFile(citations) as base, pq.ParquetFile(fields) as baseline:
        with_fields = list(sample_citation_row_groups(baseline, group_count, rows_per_group, seed, columns=_COLUMNS))
        names = list(sample_citation_row_groups(base, group_count, rows_per_group, seed,
                                               columns=["doi", "authors", "authors_original"]))
        fields_audit = (baseline.metadata.metadata or {}).get(b"fields_merge_audit", b"{}")
    keys = pa.chunked_array([rows["doi"].combine_chunks() for _, rows in names]).combine_chunks()
    dois = keys.to_pylist()
    if not all(doi and doi.strip() for doi in dois) or len(set(dois)) != len(dois):
        raise ValueError("The matched sample must contain unique, nonblank DOIs.")
    changes = [_updates(path, keys) for path in updates]
    counts = {"papers": len(dois), "papers_with_updated_bylines": 0, "original_positions": 0,
              "enriched_positions": 0, "original_complete_bylines": 0, "enriched_complete_bylines": 0}
    groups, batches = [], []
    for (group, records), (other_group, bylines) in zip(with_fields, names, strict=True):
        if group != other_group or not records["doi"].equals(bylines["doi"]):
            raise ValueError("The field and byline inputs must reproduce the same sampled DOIs and order.")
        groups.append(group)
        output_rows = []
        for row, byline in zip(records.to_pylist(), bylines.to_pylist(), strict=True):
            original = byline["authors_original"] if byline["authors_original"] is not None else byline["authors"]
            if row["authors"] != original:
                raise ValueError("The original byline differs from the previous classification input.")
            row["authors"] = byline["authors"]
            _latest(row, changes)
            counts["papers_with_updated_bylines"] += row["authors"] != original
            counts["original_positions"] += len(decode_authors(original)[1])
            counts["enriched_positions"] += len(decode_authors(row["authors"])[1])
            counts["original_complete_bylines"] += _paper_status(original) == "complete"
            counts["enriched_complete_bylines"] += _paper_status(row["authors"]) == "complete"
            output_rows.append(row)
        batches.append(pa.Table.from_pylist(output_rows, schema=records.schema.remove_metadata()))
    hashes = {str(path): _sha256(path) for path in updates}
    if any(_fingerprint(path) != fingerprints[str(path)] for path in inputs):
        raise ValueError("An input changed while preparing the matched sample.")
    audit = {"seed": seed, "source_row_groups": groups, "rows_per_group": rows_per_group,
             "source_fingerprints": fingerprints, "update_sha256": hashes, "counts": counts}
    schema = batches[0].schema.with_metadata({b"fields_merge_audit": fields_audit,
                                              b"enriched_agreement_sample_audit": json.dumps(audit).encode()})
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=output.parent, delete_on_close=False) as temporary:
        with pq.ParquetWriter(temporary, schema, compression="zstd") as writer:
            for batch in batches:
                writer.write_table(batch)
        temporary.close()
        output.hardlink_to(temporary.name)
    return audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        audit = prepare(args.output)
    except (OSError, ValueError, RuntimeError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps({"source_row_groups": audit["source_row_groups"], **audit["counts"]}, sort_keys=True))


if __name__ == "__main__":
    main()
