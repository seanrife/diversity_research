"""Append the highest-scoring topic per DOI to the combined citation file."""

import argparse
import hashlib
import json
import os
import sys
import time
from collections.abc import Iterable
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq


_FIELD_INPUT = pa.schema([("doi", pa.string()), ("display_name", pa.string()), ("score", pa.float64())])
_PAPER_KEYS = pa.schema([("doi", pa.string()), ("row", pa.int64())])
_FIELD_OUTPUT = pa.schema([("field", pa.string()), ("field_score", pa.float64())])
_AUDIT_KEY = b"fields_merge_audit"
_PARTITIONS = 128
_BATCH_SIZE = 262_144


def _input_identity(path: Path) -> tuple[int, int, int, int]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_ctime_ns


def _checksum(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _nonblank(values: pa.Array) -> pa.Array:
    return pc.not_equal(pc.utf8_trim_whitespace(values), "")


def _paper_keys(source: pq.ParquetFile) -> Iterable[pa.RecordBatch]:
    offset = 0
    for batch in source.iter_batches(batch_size=_BATCH_SIZE, columns=["doi"]):
        rows = pa.array(np.arange(offset, offset + batch.num_rows, dtype=np.int64))
        keys = pa.RecordBatch.from_arrays([batch["doi"], rows], schema=_PAPER_KEYS)
        yield keys.filter(_nonblank(keys["doi"]))
        offset += batch.num_rows


def _scored_fields(source: pq.ParquetFile) -> Iterable[pa.RecordBatch]:
    for batch in source.iter_batches(batch_size=_BATCH_SIZE, columns=_FIELD_INPUT.names):
        valid = pc.and_kleene(_nonblank(batch["doi"]), _nonblank(batch["display_name"]))
        yield batch.filter(pc.and_kleene(valid, pc.is_finite(batch["score"])))


def _partition(batches: Iterable[pa.RecordBatch], schema: pa.Schema, path: Path) -> int:
    rows = 0

    def with_partition():
        nonlocal rows
        for batch in batches:
            rows += batch.num_rows
            if batch.num_rows:
                hashes = pd.util.hash_array(batch["doi"].to_numpy(zero_copy_only=False), categorize=False)
                buckets = pa.array((hashes % _PARTITIONS).astype(np.uint16))
                yield batch.append_column("bucket", buckets)

    # Only the join keys and topic inputs are partitioned. Author data stays in the source file.
    ds.write_dataset(with_partition(), path, schema=schema.append(pa.field("bucket", pa.uint16())),
                     format="parquet", partitioning=["bucket"], max_open_files=_PARTITIONS,
                     min_rows_per_group=32_768, max_rows_per_group=65_536)
    return rows


def _resolve_partitions(papers_path: Path, fields_path: Path, topic_ids: np.ndarray,
                        scores: np.ndarray) -> list[str]:
    topics: dict[str, int] = {}
    for bucket in range(_PARTITIONS):
        papers_part = papers_path / str(bucket)
        if not papers_part.is_dir():
            continue
        papers = pq.read_table(papers_part)
        dois = papers["doi"].combine_chunks()
        if len(pc.unique(dois)) != len(dois):
            raise ValueError("Citation input contains duplicate DOI keys.")

        fields_part = fields_path / str(bucket)
        if not fields_part.is_dir():
            continue
        fields = pq.read_table(fields_part)
        candidates = fields.filter(pc.is_in(fields["doi"], value_set=dois))
        if not candidates.num_rows:
            continue
        ranked = candidates.sort_by([("score", "descending"), ("display_name", "ascending")])
        # Single-threaded grouping makes the first value follow the ranking above.
        best = ranked.group_by("doi", use_threads=False).aggregate([
            ("display_name", "first"), ("score", "first"),
        ])
        indices = pc.index_in(dois, value_set=best["doi"].combine_chunks())
        matched = pc.is_valid(indices)
        rows = pc.filter(papers["row"].combine_chunks(), matched).to_numpy()
        indices = pc.filter(indices, matched)
        scores[rows] = pc.take(best["score_first"].combine_chunks(), indices).to_numpy()
        encoded = pc.dictionary_encode(pc.take(best["display_name_first"].combine_chunks(), indices))
        codes = np.array([topics.setdefault(name, len(topics)) for name in encoded.dictionary.to_pylist()],
                         dtype=np.int32)
        topic_ids[rows] = codes[encoded.indices.to_numpy()]
    return list(topics)


def merge_fields(citations: Path, fields: Path, output: Path) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    started = time.perf_counter()
    inputs = {path: _input_identity(path) for path in (citations, fields)}

    with pq.ParquetFile(citations) as source, pq.ParquetFile(fields) as field_source:
        for parquet, expected in ((source, [pa.field("doi", pa.string())]), (field_source, _FIELD_INPUT)):
            actual = parquet.schema_arrow
            for field in expected:
                if field.name not in actual.names or actual.field(field.name).type != field.type:
                    raise ValueError(f"Expected a {field.type} column named {field.name}.")
        collisions = set(source.schema_arrow.names) & set(_FIELD_OUTPUT.names)
        if collisions:
            raise ValueError(f"Citation input already contains columns: {', '.join(sorted(collisions))}")
        schema = pa.schema([*source.schema_arrow, *_FIELD_OUTPUT], metadata=source.schema_arrow.metadata)
        metadata = {key: value for key, value in (source.metadata.metadata or {}).items()
                    if key != b"ARROW:schema"}
        checksums = {"citations_sha256": _checksum(citations), "fields_sha256": _checksum(fields)}

        paper_count = source.metadata.num_rows
        topic_ids = np.full(paper_count, -1, dtype=np.int32)
        scores = np.zeros(paper_count, dtype=np.float64)
        with TemporaryDirectory(dir=output.parent, prefix=".field-join-") as directory:
            scratch = Path(directory)
            papers_path, fields_path = scratch / "paper_keys", scratch / "scored_fields"
            print("Partitioning citation keys and scored topics.", file=sys.stderr, flush=True)
            valid_keys = _partition(_paper_keys(source), _PAPER_KEYS, papers_path)
            valid_fields = _partition(_scored_fields(field_source), _FIELD_INPUT, fields_path)
            print("Selecting the highest-scoring topic per DOI.", file=sys.stderr, flush=True)
            topics = pa.array(_resolve_partitions(papers_path, fields_path, topic_ids, scores), type=pa.string())

        matched_count = int(np.count_nonzero(topic_ids >= 0))
        audit = {
            **checksums,
            "citation_rows": paper_count,
            "citations_without_doi": paper_count - valid_keys,
            "matched_papers": matched_count,
            "unmatched_papers": paper_count - matched_count,
            "field_rows": field_source.metadata.num_rows,
            "valid_field_rows": valid_fields,
            "invalid_field_rows": field_source.metadata.num_rows - valid_fields,
            "distinct_matched_topics": len(topics),
            "doi_match": "exact",
            "tie_break": "display_name ascending",
            "partitions": _PARTITIONS,
            "python_version": sys.version.split()[0],
            "numpy_version": np.__version__,
            "pandas_version": pd.__version__,
            "pyarrow_version": pa.__version__,
        }
        print(f"Writing {paper_count:,} citation rows with {matched_count:,} topics matched.",
              file=sys.stderr, flush=True)
        with NamedTemporaryFile(dir=output.parent, prefix=".fields-", suffix=".parquet",
                                delete_on_close=False) as temporary:
            with pq.ParquetWriter(temporary, schema, compression="snappy") as writer:
                offset = 0
                for group in range(source.num_row_groups):
                    papers = source.read_row_group(group)
                    end = offset + papers.num_rows
                    codes = topic_ids[offset:end]
                    missing = codes < 0
                    names = pc.take(topics, pa.array(codes, mask=missing))
                    topic_scores = pa.array(scores[offset:end], mask=missing)
                    merged = pa.Table.from_arrays([*papers.columns, names, topic_scores], schema=schema)
                    writer.write_table(merged, row_group_size=max(1, papers.num_rows))
                    offset = end
                audit["runtime_seconds"] = round(time.perf_counter() - started, 3)
                writer.add_key_value_metadata({**metadata, _AUDIT_KEY: json.dumps(audit, sort_keys=True)})

            temporary.close()
            if any(_input_identity(path) != identity for path, identity in inputs.items()):
                raise RuntimeError("An input file changed during the field merge.")
            with pq.ParquetFile(temporary.name) as written:
                if (written.metadata.num_rows != paper_count or written.num_row_groups != source.num_row_groups
                        or not written.schema_arrow.equals(schema)):
                    raise RuntimeError("Merged Parquet shape or schema differs from expectations.")
            output.hardlink_to(temporary.name)
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("output/citations_with_wgnd_ethnea.parquet"))
    parser.add_argument("--fields", type=Path, default=Path("data/fields.parquet"))
    parser.add_argument("--output", type=Path, default=Path("output/citations_with_wgnd_ethnea_fields.parquet"))
    args = parser.parse_args()
    print(json.dumps(merge_fields(args.citations, args.fields, args.output), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
