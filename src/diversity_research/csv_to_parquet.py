#!/usr/bin/env python3
"""
Convert a CSV file to Parquet.

Streams the CSV in batches with pyarrow, so files larger than memory work.

Usage:
    python csv_to_parquet.py input.csv                     # -> input.parquet
    python csv_to_parquet.py input.csv -o out.parquet
    python csv_to_parquet.py input.tsv --delimiter tab     # or "\\t"
    python csv_to_parquet.py input.csv --compression zstd

Requires: pip install pyarrow
"""

import argparse
import sys
from pathlib import Path

import pyarrow.csv as pv
import pyarrow.parquet as pq


def csv_to_parquet(
    src: Path,
    dst: Path,
    delimiter: str = ",",
    compression: str = "snappy",
    block_size_mb: int = 64,
    encoding: str = "utf8",
    quoting: bool = True,
) -> int:
    """Stream `src` CSV into `dst` Parquet. Returns number of rows written."""
    read_opts = pv.ReadOptions(block_size=block_size_mb * 1024 * 1024, encoding=encoding)
    parse_opts = pv.ParseOptions(delimiter=delimiter, quote_char='"' if quoting else False)
    convert_opts = pv.ConvertOptions(strings_can_be_null=True)

    reader = pv.open_csv(
        src,
        read_options=read_opts,
        parse_options=parse_opts,
        convert_options=convert_opts,
    )

    n_rows = 0
    # Schema is inferred from the first block; later blocks must match it.
    with pq.ParquetWriter(dst, reader.schema, compression=compression) as writer:
        for batch in reader:
            writer.write_batch(batch)
            n_rows += batch.num_rows
    return n_rows


def main() -> None:
    p = argparse.ArgumentParser(description="Convert a CSV file to Parquet.")
    p.add_argument("input", type=Path, help="Input CSV file")
    p.add_argument("-o", "--output", type=Path,
                   help="Output Parquet file (default: input name with .parquet)")
    p.add_argument("-d", "--delimiter", default=",", help="Field delimiter: one character, '\\t', or tab/comma/semicolon/pipe/space (default: ',')")
    p.add_argument("-c", "--compression", default="snappy",
                   choices=["snappy", "gzip", "zstd", "brotli", "lz4", "none"],
                   help="Parquet compression codec (default: snappy)")
    p.add_argument("--no-quoting", dest="quoting", action="store_false",
                   help="Treat double quotes as literal characters")
    p.add_argument("--encoding", default="utf8", help="Input file encoding (default: utf8)")
    p.add_argument("--block-size", type=int, default=64,
                   help="Read block size in MB; larger = better type inference (default: 64)")
    args = p.parse_args()

    if not args.input.is_file():
        sys.exit(f"Error: {args.input} not found")

    # Accept friendly names and backslash escapes like "\t" typed literally
    named = {"tab": "\t", "comma": ",", "semicolon": ";", "pipe": "|", "space": " "}
    delim = named.get(args.delimiter.lower(), args.delimiter)
    if len(delim) > 1:
        delim = delim.encode("utf-8").decode("unicode_escape")
    if len(delim) != 1:
        sys.exit(f"Error: delimiter must be a single character, got {args.delimiter!r}")
    args.delimiter = delim

    dst = args.output or args.input.with_suffix(".parquet")
    n = csv_to_parquet(
        args.input,
        dst,
        delimiter=args.delimiter,
        compression=None if args.compression == "none" else args.compression,
        block_size_mb=args.block_size,
        encoding=args.encoding,
        quoting=args.quoting,
    )
    print(f"Wrote {n:,} rows to {dst}")


if __name__ == "__main__":
    main()