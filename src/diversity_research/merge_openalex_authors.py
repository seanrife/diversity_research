"""Join ordered OpenAlex author profiles to local Scite citation rows."""

import argparse
import json
import os
import re
import sqlite3
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from itertools import batched
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256, verify_dois
from .lib import _INITIALS, decode_authors, name_query, normalize_name


_AUTHOR_ID = re.compile(r"(?:https?://openalex\.org/)?A?([0-9]+)", re.IGNORECASE)
_ORCID = re.compile(r"(?:https?://orcid\.org/)?([0-9]{4}(?:-[0-9]{4}){2}-[0-9]{3}[0-9X])", re.IGNORECASE)
_PROFILE = pa.struct([("author_id", pa.string()), ("display_name", pa.string()), ("orcid", pa.string())])
_OUTPUT_FIELDS = pa.schema([("authors_original", pa.string()), ("openalex_authors", pa.list_(_PROFILE)),
                            ("openalex_name_status", pa.string())])
_AUDIT_KEY = b"openalex_author_merge_audit"


def _doi_key(value: str | None) -> str:
    return (value or "").strip().lower().removeprefix("https://doi.org/")


def _author_id(value: int | str | None) -> str | None:
    match = _AUTHOR_ID.fullmatch(str(value).strip())
    if match and 0 < (number := int(match[1])) < 2**64:
        return f"A{number}"
    return None


def _text(value: object) -> str | None:
    return (value.strip() or None) if isinstance(value, str) else None


def _orcid_key(value: object) -> str | None:
    match = _ORCID.fullmatch(_text(value) or "")
    return match[1].upper() if match else None


def _load_lookup(connection: sqlite3.Connection, paths: list[Path], table: str, audit: Counter) -> None:
    connection.execute(f"CREATE TABLE {table} (key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID")
    statement = (f"INSERT INTO {table} VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = NULL "
                 f"WHERE {table}.value IS NOT excluded.value")
    for path in paths:
        with pq.ParquetFile(path) as source:
            required = ("doi", "author_ids") if table == "works" else ("author_id", "display_name")
            columns = list(required)
            if not set(required).issubset(source.schema_arrow.names):
                raise ValueError(f"Expected columns {', '.join(required)} in {path}.")
            if table == "works" and not (pa.types.is_list(source.schema_arrow.field("author_ids").type)
                                         or pa.types.is_large_list(source.schema_arrow.field("author_ids").type)):
                raise ValueError(f"Expected a Parquet list column named author_ids in {path}.")
            if table == "profiles" and "orcid" in source.schema_arrow.names:
                columns.append("orcid")
            for batch in source.iter_batches(batch_size=65_536, columns=columns):
                records = []
                for row in batch.to_pylist():
                    if table == "works":
                        key = _doi_key(row["doi"])
                        ids = [_author_id(value) for value in (row["author_ids"] or [])]
                        audit["openalex_slots_without_id"] += ids.count(None)
                        value = ids
                    else:
                        key = _author_id(row["author_id"])
                        value = _text(row["display_name"]), _orcid_key(row.get("orcid"))
                    if key:
                        records.append((key, json.dumps(value, ensure_ascii=False)))
                    else:
                        audit[f"{table}_rows_without_key"] += 1
                connection.executemany(statement, records)
                audit[f"{table}_input_rows"] += batch.num_rows
        connection.commit()
    audit[f"{table}_keys"], audit[f"{table}_conflicting_keys"] = connection.execute(
        f"SELECT count(*), count(*) - count(value) FROM {table}").fetchone()


def _fetch(connection: sqlite3.Connection, table: str, keys: set[str]) -> dict:
    values = {}
    for batch in batched(keys, 900):
        placeholders = ",".join("?" for _ in batch)
        for key, value in connection.execute(f"SELECT key, value FROM {table} WHERE key IN ({placeholders})", batch):
            values[key] = json.loads(value) if value is not None else None
    return values


def _given_compatible(original: str, candidate: str) -> bool:
    supplied = normalize_name(original).replace("-", " ").split()
    available = normalize_name(candidate).replace("-", " ").split()
    supplied = [part for token in supplied
                for part in (re.findall("[a-z]", token) if _INITIALS.fullmatch(token) else [token])]
    return len(supplied) <= len(available) and all(
        found.startswith(token) if _INITIALS.fullmatch(token) else found == token
        for token, found in zip(supplied, available)
    )


def _compatible_name(author: dict, profile: dict) -> tuple[str, str] | None:
    display = profile["display_name"]
    if display is None:
        return None
    original_orcid = _orcid_key(author.get("orcid"))
    profile_orcid = profile["orcid"]
    if original_orcid and profile_orcid and original_orcid != profile_orcid:
        return None
    given, family = _text(author.get("given")), _text(author.get("family"))
    parts = display.split()
    if display.count(",") == 1:
        candidate_family, candidate_given = map(str.strip, display.split(","))
    elif family:
        width = len(family.split())
        candidate_given, candidate_family = " ".join(parts[:-width]), " ".join(parts[-width:])
    elif given and name_query(given).candidates and len(parts) == len(given.split()) + 1:
        candidate_given, candidate_family = " ".join(parts[:-1]), parts[-1]
    else:
        return None
    if not candidate_given or not candidate_family:
        return None
    if family and normalize_name(candidate_family) != normalize_name(family):
        return None
    if given and not _given_compatible(given, candidate_given):
        return None
    if not (given or family or original_orcid and original_orcid == profile_orcid):
        return None
    return candidate_given, candidate_family


def _supplement(payload: str | None, profiles: list[dict]) -> tuple[str | None, str, int]:
    _, authors = decode_authors(payload)
    if not profiles:
        return payload, "openalex_byline_empty", 0
    if not authors:
        return payload, "citation_byline_unavailable", 0
    if len(authors) != len(profiles):
        return payload, "author_count_mismatch", 0
    updated = list(authors)
    profile_counts = Counter(profile["author_id"] for profile in profiles)
    changed = 0
    ambiguous = False
    for index, (author, profile) in enumerate(zip(authors, profiles, strict=True)):
        if not isinstance(author, dict):
            continue
        given_complete = bool(name_query(author.get("given")).candidates)
        family_present = _text(author.get("family")) is not None
        if given_complete and family_present:
            continue
        match = _compatible_name(author, profile)
        if match is None:
            continue
        if profile_counts[profile["author_id"]] > 1 or any(
            other["author_id"] != profile["author_id"] and _compatible_name(author, other) for other in profiles
        ) or any(
            other_index != index and isinstance(other, dict) and _compatible_name(other, profile)
            for other_index, other in enumerate(authors)
        ):
            ambiguous = True
            continue
        given, family = match
        replacement = dict(author)
        if not given_complete and name_query(given).candidates:
            replacement["given"] = given
        if not family_present and not _INITIALS.fullmatch(normalize_name(family)):
            replacement["family"] = family
        if replacement != author:
            updated[index] = replacement
            changed += 1
    if changed:
        return json.dumps(updated, ensure_ascii=True, separators=(",", ":")), "supplemented", changed
    return payload, "ambiguous_author_match" if ambiguous else "no_verified_replacement", 0


def merge_authors(citations: Path, works: list[Path], profiles: list[Path], output: Path) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    inputs = {path: _fingerprint(path) for path in (citations, *works, *profiles)}
    counts, statuses = Counter(), Counter()
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with pq.ParquetFile(citations) as source, TemporaryDirectory(prefix=".openalex-names-", dir=output.parent) as scratch:
        for name in ("doi", "authors"):
            if name not in source.schema_arrow.names or source.schema_arrow.field(name).type != pa.string():
                raise ValueError(f"Expected a string citation column named {name}.")
        if set(_OUTPUT_FIELDS.names) & set(source.schema_arrow.names):
            raise ValueError("Citation input already contains OpenAlex author merge columns.")
        schema = pa.schema([*source.schema_arrow, *_OUTPUT_FIELDS], metadata=source.schema_arrow.metadata)
        with closing(sqlite3.connect(Path(scratch) / "lookup.sqlite")) as db, ThreadPoolExecutor(1) as checks:
            doi_check = checks.submit(verify_dois, citations, Path(scratch))
            _load_lookup(db, works, "works", counts)
            _load_lookup(db, profiles, "profiles", counts)
            with NamedTemporaryFile(dir=scratch, suffix=".parquet", delete_on_close=False) as temporary:
                with pq.ParquetWriter(temporary, schema) as writer:
                    for group in range(source.num_row_groups):
                        papers = source.read_row_group(group)
                        merged = _merge_group(db, papers, schema, counts, statuses)
                        writer.write_table(merged, row_group_size=max(1, papers.num_rows))
                        if (group + 1) % 50 == 0 or group + 1 == source.num_row_groups:
                            print(f"Processed {group + 1:,}/{source.num_row_groups:,} citation row groups.",
                                  file=sys.stderr, flush=True)
                    if doi_check.result() != statuses.total() or statuses.total() != source.metadata.num_rows:
                        raise RuntimeError("DOI and output row counts do not reconcile.")
                    audit = {"citation_rows": statuses.total(), "paper_status_counts": dict(statuses),
                             "lookup_counts": dict(counts), "pyarrow_version": pa.__version__,
                             "sqlite_version": sqlite3.sqlite_version, "python_version": sys.version.split()[0],
                             "openalex_source": "https://help.openalex.org/access/snapshot/",
                             "openalex_license": "CC0",
                             "input_sha256": {str(path): _sha256(path) for path in inputs}}
                    writer.add_key_value_metadata({_AUDIT_KEY: json.dumps(audit, sort_keys=True)})
                temporary.close()
                if any(_fingerprint(path) != original for path, original in inputs.items()):
                    raise RuntimeError("An input file changed during the OpenAlex author merge.")
                metadata = pq.read_metadata(temporary.name)
                if metadata.num_rows != source.metadata.num_rows or metadata.num_row_groups != source.num_row_groups:
                    raise RuntimeError("The enriched output differs from the citation row or row-group count.")
                output.hardlink_to(temporary.name)
    return audit


def _merge_group(db: sqlite3.Connection, papers: pa.Table, schema: pa.Schema, counts: Counter,
                 statuses: Counter) -> pa.Table:
    dois = [_doi_key(doi) for doi in papers["doi"].to_pylist()]
    works = _fetch(db, "works", set(dois))
    profile_rows = _fetch(db, "profiles", {key for ids in works.values() for key in (ids or []) if key})
    authors, originals, bylines, paper_statuses = [], [], [], []
    for doi, original in zip(dois, papers["authors"].to_pylist(), strict=True):
        status = "no_openalex_work"
        merged, byline, changed = original, None, 0
        if doi in works:
            ids = works[doi]
            if ids is None:
                status = "conflicting_openalex_bylines"
            else:
                byline = []
                for key in ids:
                    name, orcid = profile_rows.get(key) or (None, None)
                    counts["byline_slots_with_profile_name"] += name is not None
                    counts["byline_slots"] += 1
                    byline.append({"author_id": key, "display_name": name, "orcid": orcid})
                merged, status, changed = _supplement(original, byline)
        counts["author_positions_supplemented"] += changed
        statuses[status] += 1
        authors.append(merged)
        originals.append(original if changed else None)
        bylines.append(byline)
        paper_statuses.append(status)
    columns = list(papers.columns)
    columns[papers.schema.get_field_index("authors")] = pa.array(authors, type=pa.string())
    return pa.Table.from_arrays([*columns, originals, bylines, paper_statuses], schema=schema)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--doi-authors", type=Path, required=True, nargs="+", help="OpenAlex DOI-to-author-ID Parquet shards")
    parser.add_argument("--author-names", type=Path, required=True, nargs="+", help="OpenAlex author-ID-to-name Parquet shards")
    parser.add_argument("--output", type=Path, default=Path("output/citations_with_openalex_authors.parquet"))
    args = parser.parse_args()
    try:
        audit = merge_authors(args.citations, args.doi_authors, args.author_names, args.output)
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
