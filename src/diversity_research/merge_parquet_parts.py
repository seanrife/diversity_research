"""Concatenate part-*.parquet files from one directory into a single Parquet file."""

import argparse
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow.parquet as pq


def merge_parquet_parts(directory: Path, output: Path) -> tuple[int, int]:
    """Return the number of input files and rows written in filename order."""
    if not directory.is_dir():
        raise NotADirectoryError(f"Input directory does not exist: {directory}")
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")

    parts = sorted(path for path in directory.glob("part-*.parquet") if path.is_file())
    if not parts:
        raise FileNotFoundError(f"No part-*.parquet files in {directory}")

    # File-level metadata may describe individual shards. Preserve field metadata.
    schema = pq.read_schema(parts[0]).remove_metadata()
    output.parent.mkdir(parents=True, exist_ok=True)
    rows_written = 0
    with NamedTemporaryFile(dir=output.parent, suffix=".parquet.tmp", delete=False) as temporary:
        temporary_path = Path(temporary.name)
    try:
        with pq.ParquetWriter(temporary_path, schema, compression="zstd") as writer:
            for part in parts:
                with pq.ParquetFile(part) as reader:
                    if not reader.schema_arrow.remove_metadata().equals(schema, check_metadata=True):
                        raise ValueError(f"Schema differs from {parts[0].name}: {part}")
                    for batch in reader.iter_batches(batch_size=65_536):
                        writer.write_batch(batch)
                        rows_written += batch.num_rows
        if pq.read_metadata(temporary_path).num_rows != rows_written:
            raise ValueError("Output row count differs from the number of rows written")
        # Publish only a complete file, with an exclusive destination even during concurrent runs.
        output.hardlink_to(temporary_path)
    finally:
        temporary_path.unlink()
    return len(parts), rows_written


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="Directory containing part-*.parquet files")
    parser.add_argument("output", type=Path, help="Path for the new merged Parquet file")
    args = parser.parse_args()
    try:
        files, rows = merge_parquet_parts(args.directory, args.output)
    except (OSError, ValueError) as error:
        parser.exit(1, f"Error: {error}\n")
    print(f"Wrote {rows:,} rows from {files:,} files to {args.output}")


if __name__ == "__main__":
    main()
