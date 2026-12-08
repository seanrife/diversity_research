"""Generate the private WGND association Parquet dataset for all citations."""

import argparse
import hashlib
import json
import multiprocessing
import os
import subprocess
import sys
import time
import unicodedata
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .lib import ASSOCIATION_SCHEMA, classify_name, decode_authors, given_name_query, load_wgnd_lookup, name_query


def _sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _fingerprint(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _count_sorted_dois(stream):
    return sum(block.count(b"\0") for block in iter(lambda: stream.read(8 << 20), b""))


def verify_dois(path: Path, scratch: Path) -> int:
    """Check all DOI keys with a bounded-memory external sort."""
    command = ["sort", "-zu", "-S", "256M", "--parallel=2", "-T", str(scratch)]
    rows = missing = 0
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          env={**os.environ, "LC_ALL": "C"}) as sorter, ThreadPoolExecutor(1) as reader:
        distinct = reader.submit(_count_sorted_dois, sorter.stdout)
        try:
            with pq.ParquetFile(path) as citations:
                for batch in citations.iter_batches(columns=["doi"], use_threads=False):
                    dois = pc.utf8_lower(pc.utf8_trim_whitespace(batch["doi"]))
                    valid = pc.filter(dois, pc.not_equal(dois, ""))
                    rows += len(dois)
                    missing += len(dois) - len(valid)
                    if len(valid):
                        if pc.any(pc.match_substring(valid, "\0")).as_py():
                            raise ValueError("A DOI contains a NUL byte")
                        packed = pa.ListArray.from_arrays([0, len(valid)], valid)
                        sorter.stdin.write(pc.binary_join(packed, "\0")[0].as_py().encode() + b"\0")
        finally:
            sorter.stdin.close()
        unique = distinct.result()
        if sorter.wait():
            raise RuntimeError("External DOI sort failed")
    if rows != unique:
        raise ValueError(f"Expected unique, nonblank DOIs ({missing} missing or blank and "
                         f"{rows - missing - unique} repeated).")
    return unique


def _init_worker(citations_path: Path, wgnd_path: Path, staging: Path):
    global _source, _lookup, _staging
    _source = pq.ParquetFile(citations_path)
    _lookup = load_wgnd_lookup(wgnd_path)
    _staging = staging


@lru_cache(maxsize=65_536)
def _classify_given(given):
    return classify_name(name_query(given), _lookup)


def _classify_author(author):
    if isinstance(author, dict):
        given = author.get("given")
        if given is None or isinstance(given, str):
            return _classify_given(given)
    return classify_name(given_name_query(author), _lookup)


def _write_group(group: int):
    part = _staging / f"part-{group:05d}.parquet"
    counts = Counter()
    payload_counts = Counter()
    matches = Counter()
    with pq.ParquetWriter(part, ASSOCIATION_SCHEMA, compression="zstd", compression_level=1) as writer:
        for batch in _source.iter_batches(batch_size=16_384, row_groups=[group],
                                          columns=["doi", "authors", "total"], use_threads=False):
            counts["citation_rows"] += batch.num_rows
            counts["zero_total_rows"] += pc.sum(pc.equal(batch["total"], 0)).as_py() or 0
            doi_values, author_positions, associations, statuses, methods, codes = ([] for _ in range(6))
            for doi, raw in zip(batch["doi"].to_pylist(), batch["authors"].to_pylist(), strict=True):
                payload_status, authors = decode_authors(raw)
                payload_counts[payload_status] += 1
                counts["author_positions"] += len(authors)
                for index, author in enumerate(authors):
                    match = _classify_author(author)
                    matches[match] += 1
                    doi_values.append(doi)
                    author_positions.append(index)
                    associations.append(match.association)
                    statuses.append(match.status)
                    methods.append(match.method)
                    codes.append(match.wgnd_codes)

            if doi_values:
                table = pa.Table.from_arrays([doi_values, author_positions, associations, statuses,
                                              methods, codes], schema=ASSOCIATION_SCHEMA)
                writer.write_table(table)
    part.chmod(0o600)
    with pq.ParquetFile(part) as written:
        counts["output_rows"] = written.metadata.num_rows
    if counts["output_rows"] != counts["author_positions"]:
        raise RuntimeError(f"Author-position count mismatch in source row group {group}.")
    return counts, payload_counts, matches


def run_full(citations: Path, wgnd: Path, output: Path, workers: int) -> dict:
    if workers < 1:
        raise ValueError("Workers must be positive.")
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    inputs = {path: _fingerprint(path) for path in (citations, wgnd)}
    started = time.perf_counter()
    with pq.ParquetFile(citations) as source:
        expected_rows = source.metadata.num_rows
        group_count = source.num_row_groups

    counts = Counter()
    payload_counts = Counter()
    matches = Counter()
    with TemporaryDirectory(prefix=".wgnd-", dir=output.parent) as work_dir:
        scratch = Path(work_dir)
        staging = scratch / "dataset"
        staging.mkdir(mode=0o700)
        with ThreadPoolExecutor(max_workers=2) as checks:
            doi_check = checks.submit(verify_dois, citations, scratch)
            citations_hash = checks.submit(_sha256, citations)
            with ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("spawn"),
                                     initializer=_init_worker, initargs=(citations, wgnd, staging)) as pool:
                for completed, (group_counts, group_payloads, group_matches) in enumerate(
                    pool.map(_write_group, range(group_count)), start=1
                ):
                    counts.update(group_counts)
                    payload_counts.update(group_payloads)
                    matches.update(group_matches)
                    if doi_check.done():
                        doi_check.result()
                    if completed % 12 == 0 or completed == group_count:
                        print(f"Processed {completed:,}/{group_count:,} citation row groups, "
                              f"{counts['output_rows']:,} author positions", file=sys.stderr, flush=True)

            unique_dois = doi_check.result()
            citations_sha256 = citations_hash.result()

        if unique_dois != expected_rows or counts["citation_rows"] != expected_rows:
            raise RuntimeError("Citation row count differs from the source metadata.")
        if sum(payload_counts.values()) != expected_rows or sum(matches.values()) != counts["output_rows"]:
            raise RuntimeError("Audit totals differ from the processed row and author counts.")

        statuses = Counter()
        associations = Counter()
        methods = Counter()
        for match, count in matches.items():
            statuses[match.status] += count
            if match.association is not None:
                associations[match.association] += count
                methods[match.method] += count

        wgnd_sha256 = _sha256(wgnd)
        if any(_fingerprint(path) != fingerprint for path, fingerprint in inputs.items()):
            raise RuntimeError("An input file changed during processing.")
        audit = {
            "citations_file": citations.name,
            "citations_sha256": citations_sha256,
            "citation_rows": expected_rows,
            "unique_dois": unique_dois,
            "source_row_groups": group_count,
            "zero_total_rows": counts["zero_total_rows"],
            "wgnd_file": wgnd.name,
            "wgnd_sha256": wgnd_sha256,
            "author_payload_counts": dict(payload_counts),
            "author_positions": counts["author_positions"],
            "output_rows": counts["output_rows"],
            "status_counts": dict(statuses),
            "association_counts": dict(associations),
            "classified_by_method": dict(methods),
            "python_version": sys.version.split()[0],
            "pyarrow_version": pa.__version__,
            "unicode_version": unicodedata.unidata_version,
            "workers": workers,
            "runtime_seconds": round(time.perf_counter() - started, 3),
        }
        audit_path = staging / "_audit.json"
        audit_path.write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        audit_path.chmod(0o600)
        if os.path.lexists(output):
            raise FileExistsError(f"Output already exists: {output}")
        staging.rename(output)
    return audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--wgnd", type=Path, default=Path("data/wgnd.parquet"))
    parser.add_argument("--output", type=Path, required=True, help="New directory for the Parquet dataset")
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    audit = run_full(args.citations, args.wgnd, args.output, args.workers)
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
