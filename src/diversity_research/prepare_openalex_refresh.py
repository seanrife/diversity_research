"""Select remaining DOI and author-ID targets after both OpenAlex name passes."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256
from .lib import decode_authors
from .merge_openalex_authors import _author_id, _compatible_name, _doi_key
from .target_dois import _author_needs_name, _paper_status


_DOI_SCHEMA = pa.schema([("doi", pa.string()), ("needs_raw_byline", pa.bool_())])


def _target_rows(reader):
    if next(reader, None) != ["doi"]:
        raise ValueError("The original target CSV must have a single doi column.")
    for row in reader:
        if len(row) != 1 or not _doi_key(row[0]):
            raise ValueError("The original target CSV contains an invalid entry.")
        yield row[0]


def _recovered_dois(overlay: Path) -> tuple[set[str], str]:
    with pq.ParquetFile(overlay) as source:
        raw_audit = (source.metadata.metadata or {}).get(b"openalex_byline_recovery_audit")
        if raw_audit is None:
            raise ValueError("Expected a byline recovery overlay with its source checksum.")
        audit = json.loads(raw_audit)
        records = source.read(columns=["doi", "authors"])
        recovered = set()
        for doi, authors in zip(records["doi"].to_pylist(), records["authors"].to_pylist(), strict=True):
            if not _doi_key(doi) or doi in recovered or _paper_status(authors) != "complete":
                raise ValueError("The recovery overlay contains an invalid DOI, duplicate, or incomplete byline.")
            recovered.add(doi)
    checksum = audit.get("source_sha256")
    if not checksum:
        raise ValueError("The recovery overlay is missing its source checksum.")
    return recovered, checksum


def _evidence_routes(authors: list, byline: list | None, missing_positions: list[int]) -> tuple[set[int], bool]:
    if not authors or not byline or len(authors) != len(byline):
        return set(), True
    profile_ids = [_author_id(profile["author_id"]) for profile in byline]
    multiplicity = Counter(profile_ids)
    candidates = set()
    needs_raw_byline = False
    for i in missing_positions:
        author, profile, author_id = authors[i], byline[i], profile_ids[i]
        if (author_id and multiplicity[author_id] == 1 and isinstance(author, dict)
                and _compatible_name(author, profile) is not None):
            candidates.add(int(author_id[1:]))
        else:
            needs_raw_byline = True
    return candidates, needs_raw_byline


def _scan(source, target_rows, recovered, groups, writer, counts):
    target = next(target_rows, None)
    ids = set()
    for group in groups:
        if target is None:
            break
        dois = source.read_row_group(group, columns=["doi"])["doi"].to_pylist()
        offsets, selected = [], []
        for offset, doi in enumerate(dois):
            if doi != target:
                continue
            counts["original_targets_checked"] += 1
            if doi in recovered:
                recovered.remove(doi)
                counts["already_recovered_dois"] += 1
            else:
                selected.append(_doi_key(doi))
                offsets.append(offset)
            target = next(target_rows, None)
            if target is None:
                break
        if offsets:
            _route_group(source, group, offsets, selected, writer, ids, counts)
        if (group + 1) % 50 == 0:
            print(f"Checked {group + 1:,}/{len(groups):,} row groups.", file=sys.stderr, flush=True)
    return ids, target


def _route_group(source, group, offsets, selected, writer, ids, counts):
    bylines = source.read_row_group(group, columns=["authors", "openalex_authors"]).take(offsets)
    records = []
    for doi, row in zip(selected, bylines.to_pylist(), strict=True):
        _, authors = decode_authors(row["authors"])
        missing_positions = [i for i, author in enumerate(authors) if _author_needs_name(author)]
        if authors and not missing_positions:
            counts["already_complete_dois"] += 1
            continue
        candidates, needs_raw = _evidence_routes(authors, row["openalex_authors"], missing_positions)
        ids.update(candidates)
        records.append({"doi": doi, "needs_raw_byline": needs_raw})
        counts["remaining_dois"] += 1
        counts["initial_raw_byline_dois"] += needs_raw
        counts["dois_with_profile_targets"] += bool(candidates)
    if records:
        writer.write_table(pa.Table.from_pylist(records, schema=_DOI_SCHEMA))


def prepare_refresh(citations: Path, recovery: Path, targets: Path, output: Path,
                    *, max_row_groups: int | None = None) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    if max_row_groups is not None and max_row_groups < 1:
        raise ValueError("The row group limit must be positive.")
    inputs = {path: _fingerprint(path) for path in (citations, recovery, targets)}
    recovered, expected_sha = _recovered_dois(recovery)
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    counts = Counter(dict.fromkeys(("original_targets_checked", "already_complete_dois", "already_recovered_dois",
                                    "remaining_dois", "initial_raw_byline_dois", "dois_with_profile_targets"), 0))
    with TemporaryDirectory(prefix=".openalex-refresh-", dir=output.parent) as directory, ThreadPoolExecutor(2) as checks:
        scratch = Path(directory) / "targets"
        scratch.mkdir(mode=0o700)
        # A bounded run records the expected source checksum from the overlay. A full run verifies it.
        checksums = {path: checks.submit(_sha256, path) for path in inputs} if max_row_groups is None else {}
        with (pq.ParquetFile(citations) as source, targets.open(encoding="utf-8", newline="") as stream,
              pq.ParquetWriter(scratch / "unresolved_dois.parquet", _DOI_SCHEMA, compression="zstd") as writer):
            group_count = source.num_row_groups if max_row_groups is None else min(source.num_row_groups, max_row_groups)
            counts["row_groups_selected"] = group_count
            ids, still_waiting = _scan(source, _target_rows(csv.reader(stream)), recovered, range(group_count), writer, counts)
            if group_count == source.num_row_groups and (still_waiting is not None or recovered):
                raise ValueError("The target CSV or recovery overlay does not reconcile with the merged DOI order.")
        counts["distinct_profile_ids"] = len(ids)
        pq.write_table(pa.table({"author_id": pa.array(sorted(ids), type=pa.uint64())}),
                       scratch / "profile_ids.parquet", compression="zstd")
        digests = {str(path): future.result() for path, future in checksums.items()}
        if digests and digests[str(citations)] != expected_sha:
            raise ValueError("The merged citations do not match the recovery overlay source checksum.")
        if any(_fingerprint(path) != before for path, before in inputs.items()):
            raise RuntimeError("An input changed during target preparation.")
        audit = {"counts": dict(counts), "inputs": [str(path) for path in inputs], "input_sha256": digests,
                 "expected_citations_sha256": expected_sha, "max_row_groups": max_row_groups,
                 "python_version": sys.version.split()[0], "pyarrow_version": pa.__version__}
        (scratch / "target_audit.json").write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        if os.path.lexists(output):
            raise FileExistsError(f"Output already exists: {output}")
        scratch.rename(output)
    return audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("output/citations_with_openalex_authors.parquet"))
    parser.add_argument("--recovery", type=Path, default=Path("output/openalex_recovered_bylines.parquet"))
    parser.add_argument("--targets", type=Path, default=Path("output/target_dois.csv"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--max-row-groups", type=int, help="Use only the first N row groups for a bounded pilot")
    args = parser.parse_args()
    try:
        audit = prepare_refresh(args.citations, args.recovery, args.targets, args.output, max_row_groups=args.max_row_groups)
    except (OSError, ValueError, RuntimeError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, sort_keys=True))


if __name__ == "__main__":
    main()
