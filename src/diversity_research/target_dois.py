"""Export DOIs with incomplete or unavailable author records from citations.parquet."""

import argparse
import csv
import json
import os
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

import pyarrow.parquet as pq

from .ethnea_pilot import name_key
from .full_wgnd import _fingerprint, verify_dois
from .lib import decode_authors, given_name_query


_COLUMNS = ["doi", "authors"]


def _author_needs_name(author: object) -> bool:
    return not given_name_query(author).candidates or name_key(author)[0] is None


def _paper_status(payload: str | None) -> str:
    status, authors = decode_authors(payload)
    if not authors:
        return status
    if any(_author_needs_name(author) for author in authors):
        return "incomplete_author"
    return "complete"


def export_target_dois(citations: Path, output: Path) -> dict:
    """Write one DOI per selected paper, preserving the citation export's order."""
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    fingerprint = _fingerprint(citations)
    counts = Counter()
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with pq.ParquetFile(citations) as source:
        missing = set(_COLUMNS) - set(source.schema_arrow.names)
        if missing:
            raise ValueError(f"Citation input is missing columns: {', '.join(sorted(missing))}.")

        with (
            TemporaryDirectory(prefix=".target-dois-", dir=output.parent) as scratch,
            ThreadPoolExecutor(max_workers=1) as pool,
            NamedTemporaryFile(dir=scratch, mode="w", encoding="utf-8", newline="", delete_on_close=False) as stream,
        ):
            doi_check = pool.submit(verify_dois, citations, Path(scratch))
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(["doi"])
            for group in range(source.num_row_groups):
                for batch in source.iter_batches(batch_size=16_384, row_groups=[group], columns=_COLUMNS):
                    dois, payloads = (batch[name].to_pylist() for name in _COLUMNS)
                    for doi, payload in zip(dois, payloads, strict=True):
                        status = _paper_status(payload)
                        counts[status] += 1
                        if status != "complete":
                            writer.writerow([doi])
                if doi_check.done():
                    doi_check.result()
                if (group + 1) % 50 == 0 or group + 1 == source.num_row_groups:
                    print(f"Scanned {group + 1:,}/{source.num_row_groups:,} row groups.", file=sys.stderr, flush=True)

            rows = counts.total()
            if rows != source.metadata.num_rows or rows != doi_check.result():
                raise RuntimeError("The scanned row and unique DOI counts do not reconcile.")
            if _fingerprint(citations) != fingerprint:
                raise RuntimeError("The citation export changed during the scan.")
            stream.close()
            output.hardlink_to(stream.name)

    return {"citation_rows": rows, "target_dois": rows - counts["complete"], "paper_status_counts": dict(counts)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--output", type=Path, default=Path("output/target_dois.csv"))
    args = parser.parse_args()
    try:
        audit = export_target_dois(args.citations, args.output)
    except (OSError, ValueError, RuntimeError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
