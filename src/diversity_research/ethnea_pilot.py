"""Run a bounded offline lookup against precomputed Ethnea name associations."""

import argparse
import hashlib
import json
import re
import sys
import time
import unicodedata
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .lib import decode_authors, normalize_name, sample_citation_row_groups, write_private_parquet


SOURCE_URL = "https://doi.org/10.13012/B2IDB-9087546_V1"
SOURCE_VERSION = "1 (2018-04-19)"
SOURCE_LICENSE = "CC BY"
_DOTTED_INITIAL = re.compile(r"[a-z]\.")
_CATEGORIES = frozenset("""
    AFRICAN ARAB BALTIC CARIBBEAN CHINESE DUTCH ENGLISH FRENCH GERMAN GREEK
    HISPANIC HUNGARIAN INDIAN INDONESIAN ISRAELI ITALIAN JAPANESE KOREAN
    MONGOLIAN NORDIC POLYNESIAN ROMANIAN SLAV THAI TURKISH VIETNAMESE
""".split())
_UNRESOLVED_CODES = {
    None: "missing_ethnea_code",
    "UNKNOWN": "ethnea_unknown",
    "TOOSHORT": "ethnea_too_short",
    "ERROR": "ethnea_error",
    "TOOSHORT-ERROR": "ethnea_error",
}

ETHNEA_SCHEMA = pa.schema([
    pa.field("doi", pa.string(), nullable=False),
    pa.field("author_index", pa.int64(), nullable=False),
    ("association", pa.string()),
    ("status", pa.string()),
    ("match_method", pa.string()),
    ("ethnea_codes", pa.list_(pa.string())),
])

type NameKey = tuple[str, str]


def name_key(author: object) -> tuple[NameKey | None, str]:
    if not isinstance(author, dict):
        return None, "invalid_author"
    parts = []
    for field in ("given", "family"):
        value = author.get(field)
        if value is not None and not isinstance(value, str):
            return None, f"invalid_{field}"
        part = normalize_name(value) if value is not None else ""
        if not part:
            return None, f"missing_{field}"
        parts.append(part)
    return (parts[0], parts[1]), "unmatched"


def undotted_initial(key: NameKey) -> NameKey | None:
    given, family = key
    if _DOTTED_INITIAL.fullmatch(given):
        return given[0], family
    return None


def iter_name_codes(source: pq.ParquetFile) -> Iterator[tuple[NameKey, str | None]]:
    for batch in source.iter_batches(columns=["firstname", "lastname", "Ethnea"], use_threads=False):
        given = batch["firstname"].to_pylist()
        family = batch["lastname"].to_pylist()
        codes = batch["Ethnea"].to_pylist()
        for first, last, code in zip(given, family, codes, strict=True):
            if first is not None and last is not None:
                yield (normalize_name(first), normalize_name(last)), code


def validate_code(code: str | None) -> None:
    if code in _UNRESOLVED_CODES or code in _CATEGORIES:
        return
    parts = code.split("-")
    if len(parts) != 2 or not all(part in _CATEGORIES for part in parts):
        raise ValueError(f"Unexpected Ethnea code: {code!r}")


def load_lookup(
    source: pq.ParquetFile, candidates: set[NameKey],
) -> tuple[dict[NameKey, set[str | None]], int]:
    """Collect distinct source codes only for the sampled name keys."""
    lookup: dict[NameKey, set[str | None]] = {}
    matched_rows = 0
    if candidates:
        for key, code in iter_name_codes(source):
            if key in candidates:
                lookup.setdefault(key, set()).add(code)
                matched_rows += 1

    for codes in lookup.values():
        for code in codes:
            validate_code(code)
    return lookup, matched_rows


def classify_codes(codes: set[str | None]) -> tuple[str, str | None]:
    if len(codes) > 1:
        return "conflicting_codes", None
    (code,) = codes
    if code in _UNRESOLVED_CODES:
        return _UNRESOLVED_CODES[code], None
    if "-" in code:
        return "dual_code", None
    return "classified", code


def run_pilot(
    citations_path: Path,
    ethnea_path: Path,
    group_count: int,
    rows_per_group: int,
    seed: int,
) -> tuple[pa.Table, dict]:
    started = time.perf_counter()
    queries = []
    groups = []
    payload_counts = Counter()
    seen_dois = set()
    missing_dois = duplicate_dois = zero_total_rows = 0

    with pq.ParquetFile(citations_path) as citations:
        file_row_count = citations.metadata.num_rows
        file_group_count = citations.num_row_groups
        for group, table in sample_citation_row_groups(
            citations, group_count, rows_per_group, seed, columns=["doi", "authors", "total"],
        ):
            groups.append(group)
            for row in table.to_pylist():
                doi = row["doi"]
                doi_key = (doi or "").strip().lower()
                if not doi_key:
                    missing_dois += 1
                elif doi_key in seen_dois:
                    duplicate_dois += 1
                else:
                    seen_dois.add(doi_key)
                zero_total_rows += row["total"] == 0

                payload_status, authors = decode_authors(row["authors"])
                payload_counts[payload_status] += 1
                for author_index, author in enumerate(authors):
                    key, status = name_key(author)
                    fallback = undotted_initial(key) if key is not None else None
                    queries.append((doi, author_index, key, fallback, status))

    if missing_dois or duplicate_dois:
        raise ValueError(
            "Sampled paper rows must have unique, nonblank DOIs "
            f"({missing_dois} missing or blank and {duplicate_dois} repeated)."
        )

    candidates = {key for _, _, exact, fallback, _ in queries
                  for key in (exact, fallback) if key is not None}
    lookup_started = time.perf_counter()
    with pq.ParquetFile(ethnea_path) as ethnea:
        source_rows = ethnea.metadata.num_rows
        source_groups = ethnea.num_row_groups
        lookup, matched_source_rows = load_lookup(ethnea, candidates)
    lookup_seconds = time.perf_counter() - lookup_started
    with ethnea_path.open("rb") as source_file:
        source_sha256 = hashlib.file_digest(source_file, "sha256").hexdigest()

    matches = []
    statuses = Counter()
    classified_by_method = Counter()
    matched_by_method = Counter()
    for doi, author_index, key, fallback, status in queries:
        codes = lookup.get(key) if key is not None else None
        method = "exact" if codes is not None else None
        if codes is None and fallback is not None:
            codes = lookup.get(fallback)
            if codes is not None:
                method = "undotted_initial"

        association = None
        if codes is not None:
            status, association = classify_codes(codes)
            matched_by_method[method] += 1
            if association is not None:
                classified_by_method[method] += 1
        statuses[status] += 1
        matches.append({
            "doi": doi,
            "author_index": author_index,
            "association": association,
            "status": status,
            "match_method": method,
            "ethnea_codes": sorted(codes, key=lambda code: code or "") if codes else [],
        })

    if len({(row["doi"], row["author_index"]) for row in matches}) != len(queries):
        raise RuntimeError("Expected one Ethnea result per DOI and author index")
    results = pa.Table.from_pylist(matches, schema=ETHNEA_SCHEMA)
    audit = {
        "citations_file": citations_path.name,
        "citations_size_bytes": citations_path.stat().st_size,
        "citation_rows_in_file": file_row_count,
        "citation_row_groups_in_file": file_group_count,
        "ethnea_file": ethnea_path.name,
        "ethnea_sha256": source_sha256,
        "ethnea_rows_in_file": source_rows,
        "ethnea_row_groups_in_file": source_groups,
        "ethnea_source_url": SOURCE_URL,
        "ethnea_source_version": SOURCE_VERSION,
        "ethnea_source_license": SOURCE_LICENSE,
        "python_version": sys.version.split()[0],
        "pyarrow_version": pa.__version__,
        "unicode_version": unicodedata.unidata_version,
        "seed": seed,
        "requested_row_groups": group_count,
        "rows_per_group": rows_per_group,
        "sampled_row_groups": groups,
        "sampled_citation_rows": sum(payload_counts.values()),
        "sampled_unique_dois": len(seen_dois),
        "sampled_rows_with_zero_total": zero_total_rows,
        "author_payload_counts": dict(payload_counts),
        "author_positions": len(queries),
        "output_rows": results.num_rows,
        "candidate_name_keys": len(candidates),
        "matched_name_keys": len(lookup),
        "matching_dictionary_rows": matched_source_rows,
        "status_counts": dict(statuses),
        "matched_by_method": dict(matched_by_method),
        "classified_by_method": dict(classified_by_method),
        "ethnea_lookup_seconds": round(lookup_seconds, 3),
        "pilot_seconds": round(time.perf_counter() - started, 3),
    }
    return results, audit


def write_results(path: Path, results: pa.Table, audit: dict) -> None:
    results = results.replace_schema_metadata({"ethnea_pilot_audit": json.dumps(audit, sort_keys=True)})
    write_private_parquet(path, results)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--ethnea", type=Path, default=Path("data/genni_ethnea.parquet"))
    parser.add_argument("--row-groups", type=int, default=8)
    parser.add_argument("--rows-per-group", type=int, default=256)
    parser.add_argument("--seed", type=int, default=20261206)
    parser.add_argument("--output", type=Path, help="Optional path for private author-position results")
    args = parser.parse_args()
    if args.row_groups < 1 or args.rows_per_group < 1:
        parser.error("--row-groups and --rows-per-group must be positive")

    results, audit = run_pilot(args.citations, args.ethnea, args.row_groups, args.rows_per_group, args.seed)
    if args.output is not None:
        write_results(args.output, results, audit)
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
