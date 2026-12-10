"""Export the five Author-ity name associations for every citation author position."""

import argparse
import json
import multiprocessing
import os
import sys
import time
import unicodedata
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .ethnea_pilot import (AUTHORITY_NAME_KEYS, AUTHORITY_SCHEMA, SOURCE_LICENSE, SOURCE_URL, SOURCE_VERSION,
                           classify_position, load_lookup, name_key)
from .full_wgnd import _fingerprint, _sha256, verify_dois
from .lib import decode_authors, given_name_query


_PAPER_COLUMNS = ["doi", "authors", "author_count", "total"]
_PAPER_BATCH_SIZE = 8192


def _init_worker(citations: Path, staging: Path, lookup: dict, given_lookup: dict, include_field: bool) -> None:
    global _source, _destination, _full_lookup, _given_lookup, _read_columns
    _source = pq.ParquetFile(citations)
    _destination, _full_lookup, _given_lookup = staging, lookup, given_lookup
    _read_columns = [*_PAPER_COLUMNS, "field_id"] if include_field else _PAPER_COLUMNS
    _cached_decision.cache_clear()


def _decision(author: object) -> dict:
    key, status = name_key(author)
    return classify_position(key, status, given_name_query(author), _full_lookup, _given_lookup)


@lru_cache(maxsize=32_768)
def _cached_decision(given: str | None, family: str | None) -> dict:
    return _decision({"given": given, "family": family})


def _classify_author(author: object) -> dict:
    if isinstance(author, dict):
        given, family = author.get("given"), author.get("family")
        if (given is None or isinstance(given, str)) and (family is None or isinstance(family, str)):
            return _cached_decision(given, family)
    return _decision(author)


def _write_group(group: int) -> tuple[Counter, Counter, dict]:
    part = _destination / f"part-{group:05d}.parquet"
    counts, payloads = Counter(), Counter()
    statuses = {method: Counter() for method in AUTHORITY_NAME_KEYS}
    with pq.ParquetWriter(part, AUTHORITY_SCHEMA, compression="zstd", compression_level=1) as writer:
        for papers in _source.iter_batches(batch_size=_PAPER_BATCH_SIZE, row_groups=[group],
                                           columns=_read_columns, use_threads=False):
            counts["citation_rows"] += papers.num_rows
            rows, fields = [], []
            for paper in papers.to_pylist():
                payload_status, authors = decode_authors(paper["authors"])
                payloads[payload_status] += 1
                actual_count = len(authors) if payload_status in ("authors_present", "empty_authors") else None
                if paper["author_count"] != actual_count:
                    raise ValueError(f"Author count disagrees with the citation payload in row group {group}.")
                counts["author_positions"] += len(authors)
                counts["zero_total_rows"] += paper["total"] == 0
                for index, author in enumerate(authors):
                    rows.append({"doi": paper["doi"], "author_index": index, **_classify_author(author)})
                fields.extend([paper.get("field_id")] * len(authors))
            if not rows:
                continue
            table = pa.Table.from_pylist(rows, schema=AUTHORITY_SCHEMA)
            writer.write_table(table)
            field_ids = pa.array(fields, type=pa.uint8())
            for method in statuses:
                method_statuses = table["status"] if method == "ethnea" else pc.struct_field(table[method], "status")
                grouped = pa.table({"field_id": field_ids, "status": method_statuses}).group_by(
                    ["field_id", "status"], use_threads=False).aggregate([("status", "count")])
                statuses[method].update({(row["field_id"], row["status"]): row["status_count"]
                                         for row in grouped.to_pylist()})
    part.chmod(0o600)
    counts["output_rows"] = pq.read_metadata(part).num_rows
    if counts["output_rows"] != counts["author_positions"]:
        raise RuntimeError(f"Author-position count mismatch in row group {group}.")
    return counts, payloads, statuses


def run_full(citations: Path, authority: Path, output: Path, *, workers: int = 2) -> dict:
    if workers < 1:
        raise ValueError("Workers must be positive.")
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    started = time.perf_counter()
    fingerprints = {path: _fingerprint(path) for path in (citations, authority)}
    with pq.ParquetFile(citations) as source:
        rows, groups = source.metadata.num_rows, source.num_row_groups
        missing = set(_PAPER_COLUMNS) - set(source.schema_arrow.names)
        if missing:
            raise ValueError(f"Citation input is missing columns: {', '.join(sorted(missing))}.")
        include_field = "field_id" in source.schema_arrow.names
        upstream = json.loads((source.metadata.metadata or {}).get(b"wgnd_merge_audit", b"{}"))
        if upstream.get("citation_rows", rows) != rows or upstream.get("source_row_groups", groups) != groups:
            raise ValueError("The citation export shape differs from its WGND audit.")

    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    counts, payload_counts = Counter(), Counter()
    statuses = {method: Counter() for method in AUTHORITY_NAME_KEYS}
    with TemporaryDirectory(dir=output.parent, prefix=".authority-") as directory:
        scratch = Path(directory)
        staging = scratch / "dataset"
        staging.mkdir(mode=0o700)
        print("Verifying citation DOI keys and loading Author-ity evidence.", file=sys.stderr, flush=True)
        unique_dois = verify_dois(citations, scratch)
        export_sha256, authority_sha256 = _sha256(citations), _sha256(authority)
        with pq.ParquetFile(authority) as source:
            lookup, given_lookup, matching_source_rows = load_lookup(source, None)

        # The workers share the read-only lookup as in the full Ethnea merge.
        with ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("fork"),
                                 initializer=_init_worker,
                                 initargs=(citations, staging, lookup, given_lookup, include_field)) as pool:
            for group, (group_counts, group_payloads, group_statuses) in enumerate(
                pool.map(_write_group, range(groups)), start=1,
            ):
                counts.update(group_counts)
                payload_counts.update(group_payloads)
                for method, results in group_statuses.items():
                    statuses[method].update(results)
                if group % 12 == 0 or group == groups:
                    print(f"Processed {group:,}/{groups:,} row groups, {counts['output_rows']:,} author positions.",
                          file=sys.stderr, flush=True)

        positions = counts["author_positions"]
        if (counts["citation_rows"] != rows or unique_dois != rows or payload_counts.total() != rows
                or counts["output_rows"] != positions or upstream.get("source_author_total", positions) != positions
                or any(results.total() != positions for results in statuses.values())):
            raise RuntimeError("The paper, author-position, or method status totals do not reconcile.")
        if any(_fingerprint(path) != seen for path, seen in fingerprints.items()):
            raise RuntimeError("An input file changed during the full Author-ity run.")

        overall = {method: Counter() for method in statuses}
        by_field = {}
        for method, results in statuses.items():
            for (field_id, status), count in results.items():
                overall[method][status] += count
                if include_field:
                    field = "missing" if field_id is None else str(field_id)
                    by_field.setdefault(field, {}).setdefault(method, Counter())[status] += count
        audit = {
            "citations_file": citations.name, "citations_sha256": upstream.get("citations_sha256", export_sha256),
            "citation_export_sha256": export_sha256, "citation_rows": rows, "unique_dois": unique_dois,
            "source_row_groups": groups, "zero_total_rows": counts["zero_total_rows"],
            "author_payload_counts": dict(payload_counts), "author_positions": positions, "output_rows": positions,
            "authority_file": authority.name, "authority_sha256": authority_sha256, "authority_source_url": SOURCE_URL,
            "authority_source_version": SOURCE_VERSION, "authority_source_license": SOURCE_LICENSE,
            "authority_name_keys": AUTHORITY_NAME_KEYS, "authority_source_full_name_rows": matching_source_rows,
            "full_name_keys": len(lookup), "given_name_keys": len(given_lookup),
            "authority_status_counts": overall, "authority_status_counts_by_field_id": by_field,
            "python_version": sys.version.split()[0], "pyarrow_version": pa.__version__,
            "unicode_version": unicodedata.unidata_version, "workers": workers,
            "runtime_seconds": round(time.perf_counter() - started, 3),
        }
        audit_path = staging / "_audit.json"
        audit_path.write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        audit_path.chmod(0o600)
        if os.path.lexists(output):
            raise FileExistsError(f"Output already exists: {output}")
        staging.rename(output)
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("output/citations_with_wgnd_ethnea_openalex_fields.parquet"))
    parser.add_argument("--authority", type=Path, default=Path("data/genni_ethnea.parquet"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=2)
    args = parser.parse_args()
    try:
        audit = run_full(args.citations, args.authority, args.output, workers=args.workers)
    except (OSError, ValueError, RuntimeError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
