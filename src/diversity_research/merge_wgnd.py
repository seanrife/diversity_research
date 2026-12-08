"""Append paper-level WGND name-association summaries to the citations file."""

import argparse
import hashlib
import json
import multiprocessing
import os
import sys
import time
from collections import Counter
from collections.abc import Iterable
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .lib import decode_authors


_SUMMARY_SCHEMA = pa.schema([
    pa.field("male_count", pa.int64(), nullable=False),
    pa.field("female_count", pa.int64(), nullable=False),
    pa.field("female_first_author", pa.bool_()),
    pa.field("female_last_author", pa.bool_()),
    pa.field("author_count", pa.int64()),
])
_AUDIT_KEY = "wgnd_merge_audit"


def count_source_authors(payloads: pa.ChunkedArray) -> pa.Array:
    counts = []
    for chunk in payloads.chunks:
        for raw in chunk.to_pylist():
            status, authors = decode_authors(raw)
            count = len(authors) if status in ("authors_present", "empty_authors") else None
            counts.append(count)
    return pa.array(counts, type=pa.int64())


def _init_count_worker(citations: Path) -> None:
    global _author_source
    _author_source = pq.ParquetFile(citations)


def _read_source_author_counts(group: int) -> pa.Array:
    table = _author_source.read_row_group(group, columns=["authors"], use_threads=False)
    return count_source_authors(table["authors"])


def summarize_group(papers: pa.Table, authors: pa.Table, source_counts: pa.Array) -> tuple[pa.Table, Counter]:
    """Join ordered author positions to the paper rows in one source row group."""
    paper_count = papers.num_rows
    paper_indices = pc.index_in(authors["doi"], value_set=papers["doi"].combine_chunks())
    if paper_indices.null_count:
        raise ValueError("An author DOI is absent from its source citation row group.")
    paper_indices = paper_indices.to_numpy()

    indices = authors["author_index"]
    if indices.null_count:
        raise ValueError("An author index is missing.")
    indices = indices.to_numpy()
    is_first_author = np.ones(len(indices), dtype=bool)
    is_last_author = np.ones(len(indices), dtype=bool)
    changed_paper = paper_indices[1:] != paper_indices[:-1]
    is_first_author[1:] = changed_paper
    is_last_author[:-1] = changed_paper

    out_of_order_dois = np.any(paper_indices[1:] < paper_indices[:-1])
    if out_of_order_dois:
        raise ValueError("Expected author positions in source DOI order.")
    nonzero_start = np.any(indices[is_first_author] != 0)
    if nonzero_start:
        raise ValueError("Expected the first author position for each DOI to start at zero.")
    same_paper = ~changed_paper
    nonconsecutive_positions = np.any(indices[1:][same_paper] != indices[:-1][same_paper] + 1)
    if nonconsecutive_positions:
        raise ValueError("Expected consecutive author positions within each DOI.")

    position_counts = np.bincount(paper_indices, minlength=paper_count)
    if not np.array_equal(position_counts, pc.fill_null(source_counts, 0).to_numpy()):
        raise ValueError("The number of WGND positions differs from the source authors array for a DOI.")

    association = authors["association"]
    male = pc.fill_null(pc.equal(association, "male"), False).to_numpy()
    female = pc.fill_null(pc.equal(association, "female"), False).to_numpy()
    unresolved = pc.is_null(association).to_numpy()
    if not np.all(male | female | unresolved):
        raise ValueError("An author has an unexpected WGND association value.")

    male_count = np.bincount(paper_indices[male], minlength=paper_count)
    female_count = np.bincount(paper_indices[female], minlength=paper_count)
    stats = Counter({
        "citation_rows": paper_count,
        "papers_with_author_positions": int(is_first_author.sum()),
        "author_positions": authors.num_rows,
        "source_author_total": pc.sum(source_counts).as_py() or 0,
        "null_author_counts": source_counts.null_count,
        "male_associations": int(male_count.sum()),
        "female_associations": int(female_count.sum()),
    })
    merged = papers.append_column(_SUMMARY_SCHEMA.field("male_count"), pa.array(male_count, type=pa.int64()))
    merged = merged.append_column(_SUMMARY_SCHEMA.field("female_count"), pa.array(female_count, type=pa.int64()))

    edge_columns = (("female_first_author", is_first_author), ("female_last_author", is_last_author))
    for name, edge in edge_columns:
        values = np.zeros(paper_count, dtype=bool)
        absent = np.ones(paper_count, dtype=bool)
        values[paper_indices[edge]] = female[edge]
        absent[paper_indices[edge]] = unresolved[edge]
        merged = merged.append_column(_SUMMARY_SCHEMA.field(name), pa.array(values, mask=absent))
        stats[f"{name}_true"] = int(values.sum())
        stats[f"{name}_false"] = int((~values & ~absent).sum())
        stats[f"{name}_null"] = int(absent.sum())
    return merged.append_column(_SUMMARY_SCHEMA.field("author_count"), source_counts), stats


def _write_merged_groups(
    source: pq.ParquetFile,
    associations: Path,
    counts_by_group: Iterable[pa.Array],
    writer: pq.ParquetWriter,
) -> Counter[str]:
    """Merge each citation row group with its corresponding association part."""
    stats = Counter()
    groups = source.num_row_groups
    for group, source_counts in enumerate(counts_by_group):
        papers = source.read_row_group(group)
        part = associations / f"part-{group:05d}.parquet"
        with pq.ParquetFile(part) as author_file:
            authors = author_file.read(columns=["doi", "author_index", "association"])
        merged, group_stats = summarize_group(papers, authors, source_counts)
        writer.write_table(merged, row_group_size=max(1, merged.num_rows))
        stats.update(group_stats)
        if (group + 1) % 48 == 0 or group + 1 == groups:
            print(f"Merged {group + 1:,}/{groups:,} citation row groups, "
                  f"{stats['citation_rows']:,} DOIs", file=sys.stderr, flush=True)
    return stats


def merge_citations(citations: Path, associations: Path, output: Path, workers: int = 4) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    if workers < 1:
        raise ValueError("Workers must be positive.")
    started = time.perf_counter()
    original = citations.stat()
    upstream = json.loads((associations / "_audit.json").read_text(encoding="utf-8"))
    with citations.open("rb") as stream:
        citation_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    if citation_hash != upstream["citations_sha256"]:
        raise ValueError("The citation file differs from the source used for WGND classification.")

    with pq.ParquetFile(citations) as source:
        rows = source.metadata.num_rows
        groups = source.num_row_groups
        if upstream["citation_rows"] != rows or upstream["unique_dois"] != rows:
            raise ValueError("The source audit must account for one row per DOI.")
        if upstream["source_row_groups"] != groups or len(list(associations.glob("part-*.parquet"))) != groups:
            raise ValueError("Expected one association part per citation row group.")
        schema = source.schema_arrow
        for field in _SUMMARY_SCHEMA:
            if field.name in schema.names:
                raise ValueError(f"Summary column already exists: {field.name}")
            schema = schema.append(field)

        with NamedTemporaryFile(dir=output.parent, delete_on_close=False) as temporary:
            with (
                ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("spawn"),
                                    initializer=_init_count_worker, initargs=(citations,)) as pool,
                pq.ParquetWriter(temporary, schema, compression="snappy") as writer,
            ):
                counts_by_group = pool.map(_read_source_author_counts, range(groups))
                stats = _write_merged_groups(source, associations, counts_by_group, writer)

                payload_counts = upstream["author_payload_counts"]
                authors_present = payload_counts.get("authors_present", 0)
                expected = {
                    "citation_rows": rows,
                    "papers_with_author_positions": authors_present,
                    "author_positions": upstream["output_rows"],
                    "source_author_total": upstream["output_rows"],
                    "null_author_counts": rows - authors_present - payload_counts.get("empty_authors", 0),
                    "male_associations": upstream["association_counts"].get("male", 0),
                    "female_associations": upstream["association_counts"].get("female", 0),
                }
                for key, count in expected.items():
                    if stats[key] != count:
                        raise RuntimeError(f"Merge count for {key} differs from the source audit.")
                audit = {
                    **stats,
                    "papers_without_author_positions": rows - stats["papers_with_author_positions"],
                    "citations_sha256": citation_hash,
                    "wgnd_sha256": upstream["wgnd_sha256"],
                    "source_row_groups": groups,
                    "workers": workers,
                    "runtime_seconds": round(time.perf_counter() - started, 3),
                }
                writer.add_key_value_metadata({_AUDIT_KEY: json.dumps(audit, sort_keys=True)})

            temporary.close()
            current = citations.stat()
            if (current.st_ino, current.st_size, current.st_ctime_ns) != (
                original.st_ino, original.st_size, original.st_ctime_ns
            ):
                raise RuntimeError("The citation file changed during the merge.")
            with pq.ParquetFile(temporary.name) as written:
                if written.metadata.num_rows != rows or not written.schema_arrow.equals(schema):
                    raise RuntimeError("Merged Parquet row count or schema differs from expectations.")
            output.hardlink_to(temporary.name)
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--associations", type=Path, default=Path("output/wgnd/full_by_doi"))
    parser.add_argument("--output", type=Path, default=Path("output/wgnd/citations_with_wgnd.parquet"))
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    audit = merge_citations(args.citations, args.associations, args.output, args.workers)
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
