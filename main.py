"""Run a bounded WGND given-name pilot on the citations Parquet file."""

import argparse
import hashlib
import json
import random
import sys
import time
import unicodedata
from collections import Counter
from itertools import chain
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow as pa
import pyarrow.parquet as pq

from lib import ASSOCIATION_SCHEMA, classify_name, decode_authors, given_name_query, load_wgnd_lookup


def run_pilot(
    citations_path: Path,
    wgnd_path: Path,
    group_count: int,
    rows_per_group: int,
    seed: int,
) -> tuple[pa.Table, dict]:
    if group_count < 1 or rows_per_group < 1:
        raise ValueError("Group count and rows per group must be positive")

    started = time.perf_counter()
    rng = random.Random(seed)
    author_queries = []
    payload_counts = Counter()
    seen_dois = set()
    missing_dois = duplicate_doi_rows = zero_total_rows = 0

    with pq.ParquetFile(citations_path) as citations:
        file_row_count = citations.metadata.num_rows
        group_sizes = [
            citations.metadata.row_group(index).num_rows
            for index in range(citations.num_row_groups)
        ]
        nonempty_groups = [group for group, size in enumerate(group_sizes) if size > 0]
        groups = sorted(rng.sample(nonempty_groups, min(group_count, len(nonempty_groups))))

        for group in groups:
            sample_size = min(rows_per_group, group_sizes[group])
            offsets = sorted(rng.sample(range(group_sizes[group]), sample_size))
            table = citations.read_row_group(group, columns=["doi", "authors", "total"])
            for row in table.take(offsets).to_pylist():
                doi = row["doi"]
                doi_key = (doi or "").strip().lower()
                if not doi_key:
                    missing_dois += 1
                elif doi_key in seen_dois:
                    duplicate_doi_rows += 1
                else:
                    seen_dois.add(doi_key)
                if row["total"] == 0:
                    zero_total_rows += 1

                status, authors = decode_authors(row["authors"])
                payload_counts[status] += 1
                for author_index, author in enumerate(authors):
                    author_queries.append((doi, author_index, given_name_query(author)))

    if missing_dois or duplicate_doi_rows:
        raise ValueError(
            "Sampled paper rows must have unique, nonblank DOIs "
            f"({missing_dois} missing or blank and {duplicate_doi_rows} repeated)."
        )

    candidates = set(chain.from_iterable(query.candidates for _, _, query in author_queries))
    lookup_started = time.perf_counter()
    lookup = load_wgnd_lookup(wgnd_path, candidates)
    lookup_seconds = time.perf_counter() - lookup_started
    with wgnd_path.open("rb") as wgnd_file:
        wgnd_sha256 = hashlib.file_digest(wgnd_file, "sha256").hexdigest()

    matches = []
    statuses = Counter()
    classified_by_method = Counter()
    associations = Counter()
    for doi, author_index, query in author_queries:
        result = classify_name(query, lookup)
        matches.append({
            "doi": doi,
            "author_index": author_index,
            "association": result.association,
            "status": result.status,
            "match_method": result.method,
            "wgnd_codes": result.wgnd_codes,
        })
        statuses[result.status] += 1
        if result.association is not None:
            associations[result.association] += 1
            classified_by_method[result.method] += 1

    if len({(row["doi"], row["author_index"]) for row in matches}) != len(author_queries):
        raise RuntimeError("Expected one association result per DOI and author index")

    audit = {
        "citations_file": citations_path.name,
        "citations_size_bytes": citations_path.stat().st_size,
        "citation_rows_in_file": file_row_count,
        "row_group_count_in_file": len(group_sizes),
        "wgnd_file": wgnd_path.name,
        "wgnd_sha256": wgnd_sha256,
        "python_version": sys.version.split()[0],
        "pyarrow_version": pa.__version__,
        "unicode_version": unicodedata.unidata_version,
        "seed": seed,
        "requested_row_groups": group_count,
        "rows_per_group": rows_per_group,
        "sampled_row_groups": groups,
        "sampled_citation_rows": sum(payload_counts.values()),
        "sampled_rows_with_duplicate_doi": duplicate_doi_rows,
        "sampled_rows_with_missing_doi": missing_dois,
        "sampled_rows_with_zero_total": zero_total_rows,
        "author_payload_counts": dict(payload_counts),
        "author_positions": len(author_queries),
        "output_rows": len(matches),
        "status_counts": dict(statuses),
        "association_counts": dict(associations),
        "classified_by_method": dict(classified_by_method),
        "wgnd_lookup_seconds": round(lookup_seconds, 3),
        "pilot_seconds": round(time.perf_counter() - started, 3),
    }
    results = pa.Table.from_pylist(matches, schema=ASSOCIATION_SCHEMA)
    return results, audit


def write_results(path: Path, results: pa.Table, audit: dict) -> None:
    results = results.replace_schema_metadata({"wgnd_pilot_audit": json.dumps(audit, sort_keys=True)})
    with NamedTemporaryFile(dir=path.parent, delete_on_close=False) as temporary:
        pq.write_table(results, temporary)
        temporary.close()
        # Publish the private file only after it is complete. Preserve existing files.
        path.hardlink_to(temporary.name)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--wgnd", type=Path, default=Path("data/wgnd.parquet"))
    parser.add_argument("--row-groups", type=int, default=8)
    parser.add_argument("--rows-per-group", type=int, default=256)
    parser.add_argument("--seed", type=int, default=20261206)
    parser.add_argument("--output", type=Path, help="Optional path for private author-position results")
    args = parser.parse_args()
    if args.row_groups < 1 or args.rows_per_group < 1:
        parser.error("--row-groups and --rows-per-group must be positive")

    results, audit = run_pilot(args.citations, args.wgnd, args.row_groups, args.rows_per_group, args.seed)
    if args.output is not None:
        write_results(args.output, results, audit)
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
