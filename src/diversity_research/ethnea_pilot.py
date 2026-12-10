"""Run a bounded offline lookup against Ethnea and related Author-ity predictions."""

import argparse
import hashlib
import json
import math
import re
import sys
import time
import unicodedata
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .lib import (NameQuery, decode_authors, given_name_query, normalize_name, sample_citation_row_groups,
                  write_private_parquet)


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

_BINARY_LABELS = {"F": "female", "M": "male"}
_EXTRA_LABELS = {
    "genni": _BINARY_LABELS,
    "sexmac": {"female": "female", "male": "male"},
    "ssngender": _BINARY_LABELS,
    "ethnicseer": {code: code for code in "ARA CHI ENG FRN GER IND ITA JAP KOR RUS SPA VIE".split()},
}
_EXTRA_STATUSES = {
    "genni": {"-": "no_prediction"},
    "sexmac": {"andy": "ambiguous_code", "mostly_female": "ambiguous_code", "mostly_male": "ambiguous_code"},
    "ssngender": {"-": "no_prediction"},
    "ethnicseer": {"XXX": "no_prediction"},
}
_FULL_NAME_COLUMNS = ("Genni", "EthnicSeer", "name", "prop")
_GIVEN_NAME_COLUMNS = {"sexmac": "SexMac", "ssngender": "SSNgender"}
_DECISION_FIELDS = [("association", pa.string()), ("status", pa.string()), ("source_codes", pa.list_(pa.string()))]
_GIVEN_NAME_FIELDS = [*_DECISION_FIELDS, ("match_method", pa.string())]
_ETHNICSEER_EVIDENCE = pa.list_(pa.struct([
    ("code", pa.string()), ("prop", pa.float64()), ("input_name_matches", pa.bool_()),
]))
AUTHORITY_SCHEMA = pa.schema([
    *ETHNEA_SCHEMA,
    ("genni", pa.struct(_DECISION_FIELDS)),
    ("sexmac", pa.struct(_GIVEN_NAME_FIELDS)),
    ("ssngender", pa.struct(_GIVEN_NAME_FIELDS)),
    ("ethnicseer", pa.struct([*_DECISION_FIELDS, ("evidence", _ETHNICSEER_EVIDENCE)])),
])
AUTHORITY_NAME_KEYS = {"ethnea": "full_name", "genni": "full_name", "ethnicseer": "full_name",
                       **{method: "given_name" for method in _GIVEN_NAME_COLUMNS}}

type NameKey = tuple[str, str]
type SourceValues = tuple[str | float | bool | None, ...]
type GivenCodes = tuple[set[str | None], set[str | None]]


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


def _iter_source_values(
    source: pq.ParquetFile, columns: list[str],
) -> Iterator[tuple[str, str | None, SourceValues]]:
    names = ["firstname", "lastname", *columns]
    for batch in source.iter_batches(columns=names, use_threads=False):
        rows = zip(*(batch[name].to_pylist() for name in names), strict=True)
        for first, last, *values in rows:
            if first is not None:
                yield normalize_name(first), last, tuple(values)


def iter_name_codes(source: pq.ParquetFile) -> Iterator[tuple[NameKey, str | None]]:
    for first, last, (code,) in _iter_source_values(source, ["Ethnea"]):
        if last is not None:
            yield (first, normalize_name(last)), code


def validate_code(code: str | None) -> None:
    if code in _UNRESOLVED_CODES or code in _CATEGORIES:
        return
    parts = code.split("-")
    if len(parts) != 2 or not all(part in _CATEGORIES for part in parts):
        raise ValueError(f"Unexpected Ethnea code: {code!r}")


def load_lookup(
    source: pq.ParquetFile, candidates: set[NameKey] | None, *, given_candidates: set[str] | None = None,
) -> tuple[dict[NameKey, list[SourceValues]], dict[str, GivenCodes], int]:
    """Collect evidence for requested keys, or load all five methods when candidates is None."""
    include_authority_methods = candidates is None or given_candidates is not None
    columns = ["Ethnea"]
    if include_authority_methods:
        columns.extend((*_FULL_NAME_COLUMNS, *_GIVEN_NAME_COLUMNS.values()))
    schema = source.schema_arrow
    for column in ("firstname", "lastname", *columns):
        expected = pa.float64() if column == "prop" else pa.string()
        if column not in schema.names or schema.field(column).type != expected:
            raise ValueError(f"Expected a {expected} Author-ity column named {column}.")
    lookup: dict[NameKey, list[SourceValues]] = {}
    given_lookup: dict[str, GivenCodes] = {}
    matched_rows = 0
    if candidates is not None and not candidates and not given_candidates:
        return lookup, given_lookup, matched_rows
    for first, last, values in _iter_source_values(source, columns):
        if include_authority_methods:
            if candidates is None or first in given_candidates:
                given_codes = given_lookup.get(first)
                if given_codes is None:
                    given_codes = given_lookup[first] = (set(), set())
                for codes, value in zip(given_codes, values[-2:], strict=True):
                    codes.add(value)
        if last is not None:
            key = sys.intern(first), sys.intern(normalize_name(last))
            if candidates is None or key in candidates:
                if include_authority_methods:
                    ethnea, genni, code, name, prop, _, _ = values
                    aligned = name is not None and normalize_name(name) == " ".join(key)
                    score = prop if prop is not None and math.isfinite(prop) else None
                    full_name_values = (*[sys.intern(value) if value is not None else None
                                          for value in (ethnea, genni, code)], score, aligned)
                else:
                    full_name_values = values
                validate_code(full_name_values[0])
                lookup.setdefault(key, []).append(full_name_values)
                matched_rows += 1
    return lookup, given_lookup, matched_rows


def classify_codes(codes: set[str | None]) -> tuple[str, str | None]:
    if len(codes) > 1:
        return "conflicting_codes", None
    (code,) = codes
    if code in _UNRESOLVED_CODES:
        return _UNRESOLVED_CODES[code], None
    if "-" in code:
        return "dual_code", None
    return "classified", code


def _method_result(method: str, codes: set[str | None], empty_status: str) -> dict:
    labels = {label for code in codes if (label := _EXTRA_LABELS[method].get(code)) is not None}
    association = None
    if len(labels) > 1:
        status = "conflicting_codes"
    elif len(codes) > 1:
        status = "mixed_source_codes"
    elif not codes:
        status = empty_status
    else:
        (code,) = codes
        association = _EXTRA_LABELS[method].get(code)
        status = "classified" if association is not None else _EXTRA_STATUSES[method].get(code, "unrecognized_code")
        if code is None or code == "":
            status = "missing_code"
    return {"association": association, "status": status,
            "source_codes": sorted(codes, key=lambda code: (code is not None, code or ""))}


def _authority_results(records: list[SourceValues]) -> dict[str, dict]:
    evidence = {(code, prop, aligned) for _, _, code, prop, aligned in records}
    codes = {code for code, _, aligned in evidence if aligned}
    ethnicseer = _method_result("ethnicseer", codes, "input_name_mismatch")
    ethnicseer["evidence"] = [
        {"code": code, "prop": prop, "input_name_matches": aligned}
        for code, prop, aligned in sorted(evidence, key=lambda row: (not row[2], row[0] is not None, row[0] or "",
                                                                     row[1] is None, row[1] or 0.0))
    ]
    return {"genni": _method_result("genni", {row[1] for row in records}, "unmatched"), "ethnicseer": ethnicseer}


def _given_name_results(query: NameQuery, lookup: dict[str, GivenCodes]) -> dict[str, dict]:
    for candidate, match_method in zip(query.candidates, ("exact", "first_token")):
        codes = lookup.get(candidate)
        if codes is not None:
            return {method: {**_method_result(method, values, "unmatched"), "match_method": match_method}
                    for method, values in zip(_GIVEN_NAME_COLUMNS, codes, strict=True)}
    return {method: {**_method_result(method, set(), query.unmatched_status), "match_method": None}
            for method in _GIVEN_NAME_COLUMNS}


def classify_position(key: NameKey | None, status: str, given: NameQuery | None,
                      lookup: dict[NameKey, list[SourceValues]], given_lookup: dict[str, GivenCodes]) -> dict:
    records = lookup.get(key)
    match_method = "exact" if records is not None else None
    if records is None and key is not None:
        fallback = undotted_initial(key)
        if fallback is not None:
            records = lookup.get(fallback)
            if records is not None:
                key = fallback
                match_method = "undotted_initial"

    codes = {record[0] for record in records} if records is not None else set()
    status, association = classify_codes(codes) if codes else (status, None)
    result = {"association": association, "status": status, "match_method": match_method,
              "ethnea_codes": sorted(codes, key=lambda code: code or "")}
    if given is not None:
        if records is None:
            result["genni"] = _method_result("genni", set(), status)
            result["ethnicseer"] = {**_method_result("ethnicseer", set(), status), "evidence": []}
        else:
            result.update(_authority_results(records))
        result.update(_given_name_results(given, given_lookup))
    return result


def run_pilot(
    citations_path: Path,
    ethnea_path: Path,
    group_count: int,
    rows_per_group: int,
    seed: int,
    *,
    include_authority_methods: bool = False,
) -> tuple[pa.Table, dict]:
    started = time.perf_counter()
    queries = []
    groups = []
    payload_counts = Counter()
    seen_dois = set()
    field_by_doi = {}
    missing_dois = duplicate_dois = zero_total_rows = 0

    with pq.ParquetFile(citations_path) as citations:
        file_row_count = citations.metadata.num_rows
        file_group_count = citations.num_row_groups
        columns = ["doi", "authors", "total"]
        by_field = include_authority_methods and "field_id" in citations.schema_arrow.names
        if by_field:
            columns.append("field_id")
        for group, table in sample_citation_row_groups(
            citations, group_count, rows_per_group, seed, columns=columns,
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
                if by_field:
                    field_by_doi[doi] = "missing" if row["field_id"] is None else str(row["field_id"])

                payload_status, authors = decode_authors(row["authors"])
                payload_counts[payload_status] += 1
                for author_index, author in enumerate(authors):
                    key, status = name_key(author)
                    fallback = undotted_initial(key) if key is not None else None
                    given = given_name_query(author) if include_authority_methods else None
                    queries.append((doi, author_index, key, fallback, status, given))

    if missing_dois or duplicate_dois:
        raise ValueError(
            "Sampled paper rows must have unique, nonblank DOIs "
            f"({missing_dois} missing or blank and {duplicate_dois} repeated)."
        )

    candidates = {key for _, _, exact, fallback, _, _ in queries
                  for key in (exact, fallback) if key is not None}
    given_candidates = {candidate for *_, query in queries for candidate in query.candidates} if include_authority_methods else None
    lookup_started = time.perf_counter()
    with pq.ParquetFile(ethnea_path) as ethnea:
        source_rows = ethnea.metadata.num_rows
        source_groups = ethnea.num_row_groups
        lookup, given_lookup, matched_source_rows = load_lookup(ethnea, candidates, given_candidates=given_candidates)
    lookup_seconds = time.perf_counter() - lookup_started
    with ethnea_path.open("rb") as source_file:
        source_sha256 = hashlib.file_digest(source_file, "sha256").hexdigest()

    matches = []
    statuses = Counter()
    classified_by_method = Counter()
    matched_by_method = Counter()
    authority_counts = {method: Counter() for method in ("ethnea", *_EXTRA_LABELS)}
    authority_by_field = {}
    for doi, author_index, key, _, status, given in queries:
        result = classify_position(key, status, given, lookup, given_lookup)
        method, status = result["match_method"], result["status"]
        if method is not None:
            matched_by_method[method] += 1
            if result["association"] is not None:
                classified_by_method[method] += 1
        statuses[status] += 1
        if given is not None:
            field = field_by_doi.get(doi)
            outcomes = {"ethnea": status, **{name: result[name]["status"] for name in _EXTRA_LABELS}}
            for name, outcome in outcomes.items():
                authority_counts[name][outcome] += 1
                if field is not None:
                    authority_by_field.setdefault(field, {}).setdefault(name, Counter())[outcome] += 1
        matches.append({"doi": doi, "author_index": author_index, **result})

    if len({(row["doi"], row["author_index"]) for row in matches}) != len(queries):
        raise RuntimeError("Expected one Ethnea result per DOI and author index")
    results = pa.Table.from_pylist(matches, schema=AUTHORITY_SCHEMA if include_authority_methods else ETHNEA_SCHEMA)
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
    if include_authority_methods:
        audit["authority_name_keys"] = AUTHORITY_NAME_KEYS
        audit["candidate_given_name_keys"] = len(given_candidates)
        audit["matched_given_name_keys"] = len(given_lookup)
        audit["authority_status_counts"] = authority_counts
        audit["authority_status_counts_by_field_id"] = authority_by_field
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
    parser.add_argument("--include-authority-methods", action="store_true",
                        help="Also attach Genni, SexMac, SSNgender, and EthnicSeer predictions")
    parser.add_argument("--output", type=Path, help="Optional path for private author-position results")
    args = parser.parse_args()
    if args.row_groups < 1 or args.rows_per_group < 1:
        parser.error("--row-groups and --rows-per-group must be positive")

    results, audit = run_pilot(args.citations, args.ethnea, args.row_groups, args.rows_per_group, args.seed,
                               include_authority_methods=args.include_authority_methods)
    if args.output is not None:
        write_results(args.output, results, audit)
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
