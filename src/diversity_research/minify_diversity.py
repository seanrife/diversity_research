"""Project papers with resolved name associations into a smaller Parquet file."""

import argparse
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


MINIFICATION_RULE = "any_resolved_name_association"
_REMOVED_COLUMNS = {"doi", "authors", "ethnea_counts"}
_ASSOCIATION_COUNTS = ("male_count", "female_count", "ethnea_classified_count")
_REQUIRED_COLUMNS = {"doi", "authors", *_ASSOCIATION_COUNTS}
_AUDIT_KEYS = (b"wgnd_merge_audit", b"ethnea_merge_audit", b"fields_merge_audit")


def minify_diversity(source_path: Path, output_path: Path) -> int:
    if os.path.lexists(output_path):
        raise FileExistsError(f"Output already exists: {output_path}")

    with pq.ParquetFile(source_path) as source:
        missing = _REQUIRED_COLUMNS.difference(source.schema_arrow.names)
        if missing:
            raise ValueError(f"Input is missing columns: {', '.join(sorted(missing))}")
        schema = pa.schema(field for field in source.schema_arrow if field.name not in _REMOVED_COLUMNS)
        metadata = source.metadata.metadata or {}
        audits = {key: metadata[key] for key in _AUDIT_KEYS if key in metadata}
        rows = 0
        groups = 0

        with NamedTemporaryFile(dir=output_path.parent, prefix=".diversity-minified-",
                                suffix=".parquet", delete_on_close=False) as temporary:
            with pq.ParquetWriter(temporary, schema, compression="zstd") as writer:
                for group in range(source.num_row_groups):
                    papers = source.read_row_group(group, columns=schema.names)
                    max_count = pc.max_element_wise(
                        *(papers[column] for column in _ASSOCIATION_COUNTS), skip_nulls=True
                    )
                    papers = papers.filter(pc.greater(max_count, 0))
                    if papers.num_rows:
                        writer.write_table(papers, row_group_size=papers.num_rows)
                        rows += papers.num_rows
                        groups += 1
                if audits:
                    writer.add_key_value_metadata(audits)

            temporary.close()
            with pq.ParquetFile(temporary.name) as written:
                if (written.metadata.num_rows != rows or written.num_row_groups != groups
                        or not written.schema_arrow.equals(schema)):
                    raise RuntimeError("Minified Parquet row count, row groups, or schema differs from the projection.")
            output_path.hardlink_to(temporary.name)
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("output/citations_with_wgnd_ethnea.parquet"))
    parser.add_argument("--output", type=Path, default=Path("output/diversity_minified.parquet"))
    args = parser.parse_args()
    rows = minify_diversity(args.input, args.output)
    source_rows = pq.read_metadata(args.input).num_rows
    print(f"Wrote {rows:,} of {source_rows:,} rows to {args.output}")
    print(f"Excluded {source_rows - rows:,} rows without a resolved name association")


if __name__ == "__main__":
    main()
