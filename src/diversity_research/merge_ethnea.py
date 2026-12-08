"""Append full paper-level Ethnea summaries to the completed WGND Parquet file."""

import argparse
import hashlib
import json
import multiprocessing
import os
import sys
import time
import unicodedata
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow as pa
import pyarrow.parquet as pq

from .ethnea_pilot import (
    SOURCE_LICENSE, SOURCE_URL, SOURCE_VERSION, NameKey, classify_codes, iter_name_codes,
    name_key, undotted_initial, validate_code,
)
from .lib import decode_authors


SUMMARY_SCHEMA = pa.schema([
    ("ethnea_counts", pa.map_(pa.string(), pa.int64(), keys_sorted=True)),
    ("ethnea_classified_count", pa.int64()),
    ("ethnea_ambiguous_count", pa.int64()),
])
AUDIT_KEY = b"ethnea_merge_audit"
_CONFLICT = ("conflicting_codes", None, None)
_AMBIGUOUS = frozenset(("dual_code", "conflicting_codes"))

type Decision = tuple[str, str | None, str | None]
type Lookup = dict[NameKey, Decision]


def load_decisions(path: Path) -> Lookup:
    lookup: Lookup = {}
    by_code: dict[str | None, Decision] = {}
    with pq.ParquetFile(path) as source:
        for (given, family), code in iter_name_codes(source):
            decision = by_code.get(code)
            if decision is None:
                validate_code(code)
                status, association = classify_codes({code})
                decision = status, association, code
                by_code[code] = decision
            key = sys.intern(given), sys.intern(family)
            if lookup.setdefault(key, decision) != decision:
                lookup[key] = _CONFLICT
    return lookup


def summarize_group(papers: pa.Table, lookup: Lookup) -> tuple[pa.Table, Counter, Counter]:
    counts = []
    classified = []
    ambiguous = []
    statuses = Counter()
    methods = Counter()
    payloads = papers["authors"].to_pylist()
    expected = papers["author_count"].to_pylist()
    for raw, expected_count in zip(payloads, expected, strict=True):
        payload_status, authors = decode_authors(raw)
        count = len(authors) if payload_status in ("authors_present", "empty_authors") else None
        if count != expected_count:
            raise ValueError("Ethnea payload length differs from the WGND author_count.")
        if count is None:
            counts.append(None)
            classified.append(None)
            ambiguous.append(None)
            continue

        categories = {}
        classified_count = ambiguous_count = 0
        for author in authors:
            key, status = name_key(author)
            if key is not None:
                decision = lookup.get(key)
                method = "exact"
                if decision is None:
                    fallback = undotted_initial(key)
                    if fallback is not None:
                        decision = lookup.get(fallback)
                        method = "undotted_initial"
                if decision is not None:
                    status, code, _ = decision
                    if code is not None:
                        categories[code] = categories.get(code, 0) + 1
                        classified_count += 1
                        methods[method] += 1
                    elif status in _AMBIGUOUS:
                        ambiguous_count += 1
            statuses[status] += 1

        counts.append(sorted(categories.items()))
        classified.append(classified_count)
        ambiguous.append(ambiguous_count)
    summary = pa.Table.from_arrays([counts, classified, ambiguous], schema=SUMMARY_SCHEMA)
    return summary, statuses, methods


def _init_worker(path: Path, lookup: Lookup) -> None:
    global _worker_source, _worker_lookup
    _worker_source = pq.ParquetFile(path)
    _worker_lookup = lookup


def _summarize_row_group(group: int) -> tuple[pa.Table, Counter, Counter]:
    papers = _worker_source.read_row_group(group, columns=["authors", "author_count"], use_threads=False)
    return summarize_group(papers, _worker_lookup)


def _sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _input_identity(path: Path) -> tuple[int, int, int, int]:
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_ctime_ns


def merge_ethnea(citations: Path, wgnd: Path, ethnea: Path, output: Path, workers: int = 8) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    if workers < 1:
        raise ValueError("Workers must be positive.")
    started = time.perf_counter()
    inputs = {path: _input_identity(path) for path in (citations, wgnd, ethnea)}

    with pq.ParquetFile(wgnd) as source, pq.ParquetFile(citations) as original:
        metadata = {key: value for key, value in source.metadata.metadata.items()
                    if key != b"ARROW:schema"}
        upstream = json.loads(metadata[b"wgnd_merge_audit"])
        rows, groups = source.metadata.num_rows, source.num_row_groups
        if not (rows == original.metadata.num_rows == upstream["citation_rows"]
                and groups == original.num_row_groups == upstream["source_row_groups"]):
            raise ValueError("The WGND input and original citation file have different row counts.")
        if set(source.schema_arrow.names) & set(SUMMARY_SCHEMA.names):
            raise ValueError("WGND input already contains Ethnea summary columns.")
        schema = pa.schema(list(source.schema_arrow) + list(SUMMARY_SCHEMA),
                           metadata=source.schema_arrow.metadata)

        print("Verifying input checksums and building the Ethnea lookup.", file=sys.stderr, flush=True)
        citation_hash = _sha256(citations)
        if citation_hash != upstream["citations_sha256"]:
            raise ValueError("The original citation file differs from the WGND merge source.")
        wgnd_hash = _sha256(wgnd)
        ethnea_hash = _sha256(ethnea)
        lookup = load_decisions(ethnea)
        print(f"Loaded {len(lookup):,} distinct Ethnea name pairs.", file=sys.stderr, flush=True)

        statuses = Counter()
        methods = Counter()
        written_rows = 0
        with NamedTemporaryFile(dir=output.parent, prefix=".ethnea-", suffix=".parquet",
                                delete_on_close=False) as temporary:
            # Fork workers share the large lookup read-only on Linux.
            with (
                ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("fork"),
                                    initializer=_init_worker, initargs=(wgnd, lookup)) as pool,
                pq.ParquetWriter(temporary, schema, compression="snappy") as writer,
            ):
                batch_groups = workers * 2
                for start in range(0, groups, batch_groups):
                    indices = range(start, min(start + batch_groups, groups))
                    for group, (summary, group_statuses, group_methods) in zip(
                        indices, pool.map(_summarize_row_group, indices), strict=True,
                    ):
                        papers = source.read_row_group(group)
                        expected_dois = original.read_row_group(group, columns=["doi"])["doi"]
                        if not papers["doi"].equals(expected_dois):
                            raise ValueError(f"WGND DOI order differs from the original in row group {group}.")
                        merged = pa.Table.from_arrays([*papers.columns, *summary.columns], schema=schema)
                        writer.write_table(merged, row_group_size=max(1, merged.num_rows))
                        written_rows += merged.num_rows
                        statuses.update(group_statuses)
                        methods.update(group_methods)
                        if (group + 1) % 24 == 0 or group + 1 == groups:
                            print(f"Processed {group + 1:,}/{groups:,} row groups, "
                                  f"{written_rows:,} papers.", file=sys.stderr, flush=True)

                positions = statuses.total()
                if written_rows != rows or positions != upstream["source_author_total"]:
                    raise RuntimeError("The paper or author total differs from the WGND merge audit.")
                if statuses["classified"] != methods.total():
                    raise RuntimeError("Ethnea association totals do not reconcile by match method.")
                audit = {
                    "citation_rows": written_rows,
                    "source_row_groups": groups,
                    "author_positions": positions,
                    "status_counts": dict(statuses),
                    "classified_by_method": dict(methods),
                    "ethnea_name_pairs": len(lookup),
                    "citations_sha256": citation_hash,
                    "wgnd_parquet_sha256": wgnd_hash,
                    "ethnea_sha256": ethnea_hash,
                    "ethnea_source_url": SOURCE_URL,
                    "ethnea_source_version": SOURCE_VERSION,
                    "ethnea_source_license": SOURCE_LICENSE,
                    "python_version": sys.version.split()[0],
                    "pyarrow_version": pa.__version__,
                    "unicode_version": unicodedata.unidata_version,
                    "workers": workers,
                    "runtime_seconds": round(time.perf_counter() - started, 3),
                }
                writer.add_key_value_metadata({**metadata, AUDIT_KEY: json.dumps(audit, sort_keys=True)})

            temporary.close()
            if any(_input_identity(path) != identity for path, identity in inputs.items()):
                raise RuntimeError("An input file changed during the Ethnea merge.")
            with pq.ParquetFile(temporary.name) as written:
                if (written.metadata.num_rows != rows or written.num_row_groups != groups
                        or not written.schema_arrow.equals(schema)):
                    raise RuntimeError("Merged Parquet shape or schema differs from expectations.")
            output.hardlink_to(temporary.name)
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--wgnd", type=Path, default=Path("output/wgnd/citations_with_wgnd.parquet"))
    parser.add_argument("--ethnea", type=Path, default=Path("data/genni_ethnea.parquet"))
    parser.add_argument("--output", type=Path, default=Path("output/citations_with_wgnd_ethnea.parquet"))
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    audit = merge_ethnea(args.citations, args.wgnd, args.ethnea, args.output, args.workers)
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
