"""Build the shared classification input from the final Scite, OpenAlex and ORCID bylines."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from itertools import chain
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256
from .merge_openalex_round2 import _quoted
from .prepare_enriched_agreement import _CITATIONS, _COLUMNS, _FIELDS, _UPDATES


def _stage_updates(citations, updates, limit, scratch):
    stage = scratch / "positioned_updates"
    keys = " UNION ".join(f"SELECT doi FROM read_parquet({_quoted(path)})" for path in updates)
    rows = " UNION ALL ".join(
        f"SELECT {index} AS stage, doi, authors_original, authors FROM read_parquet({_quoted(path)})"
        for index, path in enumerate(updates)
    )
    sql = f"""
        SET threads=4;
        SET memory_limit='5GB';
        SET preserve_insertion_order=false;
        SET partitioned_write_max_open_files=12;
        SET partitioned_write_flush_threshold=8192;
        SET temp_directory={_quoted(scratch / 'spill')};
        CREATE TEMP TABLE matched AS
            SELECT c.file_row_number AS row_index, c.doi
            FROM read_parquet({_quoted(citations)}, file_row_number=true) AS c
            SEMI JOIN ({keys}) AS wanted USING (doi)
            WHERE c.file_row_number < {limit};
        SELECT CASE WHEN count(*) <> count(DISTINCT doi)
                    THEN error('A byline update matches more than one citation row') ELSE 1 END FROM matched;
        COPY (
            SELECT m.row_index, u.stage, u.doi, u.authors_original, u.authors,
                   CASE WHEN json_type(u.authors) = 'ARRAY' THEN json_array_length(u.authors) END AS author_count,
                   m.row_index // 262144 AS bucket
            FROM ({rows}) AS u JOIN matched AS m USING (doi)
        ) TO {_quoted(stage)} (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 1,
                             PARTITION_BY(bucket), ROW_GROUP_SIZE 8192);
    """
    subprocess.run(["duckdb", "-batch", "-bail", "-noheader", "-list"], input=sql,
                   text=True, stdout=subprocess.DEVNULL, check=True)
    return stage


def _ordered_updates(directory):
    previous = (-1, -1)
    partitions = sorted(directory.glob("bucket=*"), key=lambda part: int(part.name.split("=", 1)[1]))
    for part in partitions:
        updates = pq.read_table(part).sort_by([("row_index", "ascending"), ("stage", "ascending")])
        for row in chain.from_iterable(batch.to_pylist() for batch in updates.to_batches(max_chunksize=8192)):
            key = row["row_index"], row["stage"]
            if key <= previous:
                raise ValueError("The byline updates have duplicate or out-of-order citation positions.")
            previous = key
            yield row


def _apply_group(source, fields, offset, pending, records, counts):
    if not source["doi"].equals(fields["doi"]):
        raise ValueError("Citation and field DOI order differs.")
    resolved, sizes = {}, {}
    while pending is not None and pending["row_index"] < offset + source.num_rows:
        i = pending["row_index"] - offset
        if i < 0 or source["doi"][i].as_py() != pending["doi"]:
            raise ValueError("A byline update's DOI differs from its citation row.")
        previous = resolved[i] if i in resolved else source["authors"][i].as_py()
        previous_size = sizes[i] if i in sizes else fields["author_count"][i].as_py()
        if pending["authors_original"] != previous:
            raise ValueError("A byline update differs from the preceding byline.")
        size = pending["author_count"]
        if not size or (previous_size and previous_size != size):
            raise ValueError("A byline update changed the number of positions in an existing author list.")
        resolved[i] = pending["authors"]
        sizes[i] = size
        counts[pending["stage"]] += 1
        pending = next(records, None)
    names = source["authors"].combine_chunks()
    author_count = fields["author_count"].combine_chunks()
    if resolved:
        mask = np.zeros(source.num_rows, dtype=bool)
        mask[list(resolved)] = True
        names = pc.replace_with_mask(names, pa.array(mask), pa.array(list(resolved.values()), type=names.type))
        author_count = pc.replace_with_mask(author_count, pa.array(mask), pa.array(list(sizes.values()), type=author_count.type))
    result = source.set_column(source.schema.get_field_index("authors"), "authors", names)
    result = result.append_column("author_count", author_count)
    result = result.append_column("field_id", fields["field_id"])
    result = result.append_column("field", fields["field"])
    return result, pending, len(resolved)


def prepare(output, *, row_groups=None, citations=_CITATIONS, fields=_FIELDS, updates=_UPDATES):
    if output.exists():
        raise FileExistsError(output)
    if row_groups is not None and row_groups < 1:
        raise ValueError("The row group limit must be positive.")
    inputs = (citations, fields, *updates)
    fingerprints = {path: _fingerprint(path) for path in inputs}
    started = time.perf_counter()
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (TemporaryDirectory(prefix=".final-bylines-", dir=output.parent) as directory,
          pq.ParquetFile(citations) as base, pq.ParquetFile(fields) as assignments,
          ThreadPoolExecutor(max_workers=2) as checks):
        if base.num_row_groups != assignments.num_row_groups or base.metadata.num_rows != assignments.metadata.num_rows:
            raise ValueError("Citation and field files must use the same row groups and row count.")
        groups = min(row_groups or base.num_row_groups, base.num_row_groups)
        limit = sum(base.metadata.row_group(i).num_rows for i in range(groups))
        digests = {path: checks.submit(_sha256, path) for path in inputs} if row_groups is None else {}
        scratch = Path(directory)
        print("Locating OpenAlex and ORCID byline updates in the citation rows.", file=sys.stderr, flush=True)
        stage = _stage_updates(citations, updates, limit, scratch)
        final = scratch / "citations.parquet"
        base_columns = [column for column in _COLUMNS if column not in ("field", "field_id")]
        schema = pa.schema([*(base.schema_arrow.field(name) for name in base_columns),
                            *(assignments.schema_arrow.field(name) for name in ("author_count", "field_id", "field"))])
        fields_audit = (assignments.metadata.metadata or {}).get(b"fields_merge_audit", b"{}")
        count_by_stage = Counter()
        offset = author_positions = updated_dois = 0
        with pq.ParquetWriter(final, schema, compression="zstd", compression_level=1) as writer:
            records = _ordered_updates(stage)
            pending = next(records, None)
            for group in range(groups):
                source = base.read_row_group(group, columns=base_columns)
                field_names = assignments.read_row_group(group, columns=["doi", "author_count", "field_id", "field"])
                rows, pending, changed = _apply_group(source, field_names, offset, pending, records, count_by_stage)
                offset += rows.num_rows
                updated_dois += changed
                author_positions += pc.sum(rows["author_count"]).as_py() or 0
                writer.write_table(rows, row_group_size=max(1, rows.num_rows))
                if (group + 1) % 50 == 0 or group + 1 == groups:
                    print(f"Prepared {group + 1:,}/{groups:,} citation row groups.", file=sys.stderr, flush=True)
            if pending is not None or offset != limit:
                raise ValueError("Some citation rows or updates were omitted.")
            if row_groups is None:
                for index, path in enumerate(updates):
                    with pq.ParquetFile(path) as overlay:
                        if overlay.metadata.num_rows != count_by_stage[index]:
                            raise ValueError(f"Some rows in {path} did not join to the citations.")
            audit = {"citation_rows": offset, "row_groups": groups, "author_positions": author_positions,
                     "dois_with_overlay_updates": updated_dois, "updates_applied": {
                         str(path): count_by_stage[index] for index, path in enumerate(updates)},
                     "input_sha256": {str(path): job.result() for path, job in digests.items()},
                     "input_fingerprints": {str(path): value for path, value in fingerprints.items()},
                     "python_version": sys.version.split()[0], "pyarrow_version": pa.__version__,
                     "runtime_seconds": round(time.perf_counter() - started, 3)}
            writer.add_key_value_metadata({"final_byline_input_audit": json.dumps(audit, sort_keys=True),
                                           "fields_merge_audit": fields_audit})
        if any(_fingerprint(path) != before for path, before in fingerprints.items()):
            raise ValueError("A classification input changed during preparation.")
        final.chmod(0o600)
        output.hardlink_to(final)
    return audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--row-groups", type=int, help="Prepare a bounded prefix for testing")
    args = parser.parse_args()
    try:
        audit = prepare(args.output, row_groups=args.row_groups)
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, sort_keys=True))


if __name__ == "__main__":
    main()
