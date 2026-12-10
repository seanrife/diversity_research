"""Join OpenAlex field IDs and names to the citation file by DOI."""

import argparse
import csv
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


_FIELD_INPUT = pa.schema([("doi", pa.string()), ("field_id", pa.uint8())])
_PAPER_KEYS = pa.schema([("doi", pa.string()), ("row", pa.int64())])
_FIELD_OUTPUT = pa.schema([("field", pa.string()), ("field_id", pa.uint8())])
_PREVIOUS_FIELD_COLUMNS = {*_FIELD_OUTPUT.names, "field_score"}
_AUDIT_KEY = b"fields_merge_audit"
_PARTITIONS = 128
_BATCH_SIZE = 262_144
_MISSING_FIELD = 256  # Outside the uint8 input range.
DEFAULT_FIELD_CATALOG = Path("data/openalex_fields.csv")


def read_field_catalog(path: Path) -> dict[int, str]:
    names = {}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not {"field_id", "field_name"}.issubset(reader.fieldnames or []):
            raise ValueError(f"Expected field_id and field_name columns in {path}.")
        for row in reader:
            raw_id = (row["field_id"] or "").strip()
            name = (row["field_name"] or "").strip()
            if not raw_id.isascii() or not raw_id.isdecimal() or not name:
                raise ValueError(f"Invalid field ID or name in {path} at line {reader.line_num}.")
            field_id = int(raw_id)
            if field_id >= _MISSING_FIELD or field_id in names:
                raise ValueError(f"Out-of-range or duplicate field ID {field_id} in {path}.")
            names[field_id] = name
    if not names:
        raise ValueError(f"Field catalog is empty: {path}")
    return names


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


def _valid_fields(source: pq.ParquetFile, catalog_ids: pa.Array) -> Iterable[pa.RecordBatch]:
    for batch in source.iter_batches(batch_size=_BATCH_SIZE, columns=_FIELD_INPUT.names):
        known_id = pc.is_in(batch["field_id"], value_set=catalog_ids, skip_nulls=True)
        yield batch.filter(pc.and_kleene(_nonblank(batch["doi"]), known_id))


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

    # Only the DOI keys and field IDs are partitioned. Author data stays in the source file.
    ds.write_dataset(with_partition(), path, schema=schema.append(pa.field("bucket", pa.uint16())),
                     format="parquet", partitioning=["bucket"], max_open_files=_PARTITIONS,
                     min_rows_per_group=32_768, max_rows_per_group=65_536)
    return rows


def _resolve_partitions(papers_path: Path, fields_path: Path, field_ids: np.ndarray) -> tuple[np.ndarray, int]:
    counts = np.zeros(_MISSING_FIELD, dtype=np.int64)
    ambiguous = 0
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
        # A DOI resolves when every valid assignment agrees on its field ID.
        grouped = candidates.group_by("doi").aggregate([("field_id", "min"), ("field_id", "max")])
        resolved = grouped.filter(pc.equal(grouped["field_id_min"], grouped["field_id_max"]))
        ambiguous += grouped.num_rows - resolved.num_rows
        indices = pc.index_in(dois, value_set=resolved["doi"].combine_chunks())
        matched = pc.is_valid(indices)
        rows = pc.filter(papers["row"].combine_chunks(), matched).to_numpy()
        indices = pc.filter(indices, matched)
        ids = pc.take(resolved["field_id_min"].combine_chunks(), indices).to_numpy()
        field_ids[rows] = ids
        counts += np.bincount(ids, minlength=len(counts))
    return counts, ambiguous


def merge_fields(citations: Path, fields: Path, output: Path, *,
                 field_catalog: Path = DEFAULT_FIELD_CATALOG) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    started = time.perf_counter()
    inputs = {path: _input_identity(path) for path in (citations, fields, field_catalog)}
    catalog = read_field_catalog(field_catalog)
    catalog_ids = pa.array(list(catalog), type=pa.uint8())
    names = pa.array([catalog.get(field_id) for field_id in range(_MISSING_FIELD)], type=pa.string())

    with pq.ParquetFile(citations) as source, pq.ParquetFile(fields) as field_source:
        for parquet, expected in ((source, [pa.field("doi", pa.string())]), (field_source, _FIELD_INPUT)):
            actual = parquet.schema_arrow
            for field in expected:
                if field.name not in actual.names or actual.field(field.name).type != field.type:
                    raise ValueError(f"Expected a {field.type} column named {field.name}.")
        metadata = {key: value for key, value in (source.metadata.metadata or {}).items()
                    if key != b"ARROW:schema"}
        collisions = set(source.schema_arrow.names) & _PREVIOUS_FIELD_COLUMNS
        if collisions and _AUDIT_KEY not in metadata:
            raise ValueError(f"Citation input already contains columns: {', '.join(sorted(collisions))}")
        source_columns = [field for field in source.schema_arrow if field.name not in collisions]
        schema_metadata = {key: value for key, value in (source.schema_arrow.metadata or {}).items()
                           if key != _AUDIT_KEY}
        schema = pa.schema([*source_columns, *_FIELD_OUTPUT], metadata=schema_metadata or None)
        checksums = {
            "citations_sha256": _checksum(citations),
            "fields_sha256": _checksum(fields),
            "field_catalog_sha256": _checksum(field_catalog),
        }

        paper_count = source.metadata.num_rows
        field_ids = np.full(paper_count, _MISSING_FIELD, dtype=np.uint16)
        with TemporaryDirectory(dir=output.parent, prefix=".field-join-") as directory:
            scratch = Path(directory)
            papers_path, fields_path = scratch / "paper_keys", scratch / "field_keys"
            print("Partitioning citation and OpenAlex DOI keys.", file=sys.stderr, flush=True)
            valid_keys = _partition(_paper_keys(source), _PAPER_KEYS, papers_path)
            valid_fields = _partition(_valid_fields(field_source, catalog_ids), _FIELD_INPUT, fields_path)
            print("Resolving OpenAlex fields by DOI.", file=sys.stderr, flush=True)
            counts, ambiguous = _resolve_partitions(papers_path, fields_path, field_ids)

        matched_count = int(counts.sum())
        audit = {
            **checksums,
            "field_source": "OpenAlex",
            "citation_rows": paper_count,
            "citations_without_doi": paper_count - valid_keys,
            "matched_papers": matched_count,
            "unmatched_papers": paper_count - matched_count,
            "ambiguous_papers": ambiguous,
            "field_rows": field_source.metadata.num_rows,
            "valid_field_rows": valid_fields,
            "invalid_field_rows": field_source.metadata.num_rows - valid_fields,
            "matched_papers_by_field_id": {str(field_id): int(counts[field_id]) for field_id in sorted(catalog)},
            "doi_match": "exact",
            "conflict_policy": "leave conflicting valid field IDs unresolved",
            "partitions": _PARTITIONS,
            "python_version": sys.version.split()[0],
            "numpy_version": np.__version__,
            "pandas_version": pd.__version__,
            "pyarrow_version": pa.__version__,
        }
        print(f"Writing {paper_count:,} citation rows with {matched_count:,} OpenAlex fields matched.",
              file=sys.stderr, flush=True)
        source_names = [field.name for field in source_columns]
        with NamedTemporaryFile(dir=output.parent, prefix=".fields-", suffix=".parquet",
                                delete_on_close=False) as temporary:
            with pq.ParquetWriter(temporary, schema, compression="snappy") as writer:
                offset = 0
                for group in range(source.num_row_groups):
                    papers = source.read_row_group(group, columns=source_names)
                    end = offset + papers.num_rows
                    codes = field_ids[offset:end]
                    ids = pc.cast(pa.array(codes, mask=codes == _MISSING_FIELD), pa.uint8())
                    merged = pa.Table.from_arrays([*papers.columns, pc.take(names, ids), ids], schema=schema)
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
    parser.add_argument("--fields", type=Path, default=Path("data/doi_field_map.parquet"))
    parser.add_argument("--field-catalog", type=Path, default=DEFAULT_FIELD_CATALOG)
    parser.add_argument("--output", type=Path, default=Path("output/citations_with_wgnd_ethnea_fields.parquet"))
    args = parser.parse_args()
    audit = merge_fields(args.citations, args.fields, args.output, field_catalog=args.field_catalog)
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
