"""Shared offline name lookup and citation pilot utilities."""

import json
import random
import re
import unicodedata
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.parquet import ParquetFile


_INITIALS = re.compile(r"[a-z](?:(?:\.?-|\.)[a-z])*\.?")
_ASSOCIATIONS = {"M": "male", "F": "female"}
_WGND_CODES = {code: frozenset((code,)) for code in ("M", "F", "?")}

ASSOCIATION_SCHEMA = pa.schema([
    pa.field("doi", pa.string(), nullable=False),
    pa.field("author_index", pa.int64(), nullable=False),
    ("association", pa.string()),
    ("status", pa.string()),
    ("match_method", pa.string()),
    ("wgnd_codes", pa.list_(pa.string())),
])


def normalize_name(name: str) -> str:
    """Casefold and normalize spacing and Unicode, retaining accents and punctuation."""
    return unicodedata.normalize("NFC", " ".join(name.casefold().split()))


@dataclass(frozen=True)
class NameQuery:
    candidates: tuple[str, ...] = ()
    unmatched_status: str = "unmatched"


def given_name_query(author: object) -> NameQuery:
    """Prepare exact and first-token candidates for an author-list entry."""
    if not isinstance(author, dict):
        return NameQuery(unmatched_status="invalid_author")
    return name_query(author.get("given"))


def name_query(given: object) -> NameQuery:
    if given is None:
        return NameQuery(unmatched_status="missing_given")
    if not isinstance(given, str):
        return NameQuery(unmatched_status="invalid_given")

    normalized = normalize_name(given)
    if not normalized:
        return NameQuery(unmatched_status="missing_given")
    first, _, rest = normalized.partition(" ")
    if _INITIALS.fullmatch(first):
        return NameQuery(unmatched_status="leading_initial")
    if rest:
        return NameQuery((normalized, first))
    return NameQuery((normalized,))


def decode_authors(raw: str | None) -> tuple[str, list]:
    """Keep the list positions and distinguish missing or unusable payloads."""
    if raw is None:
        return "missing_authors", []
    try:
        authors = json.loads(raw)
    except (json.JSONDecodeError, RecursionError):
        return "invalid_json", []
    if authors is None:
        return "missing_authors", []
    if not isinstance(authors, list):
        return "invalid_authors", []
    if not authors:
        return "empty_authors", []
    return "authors_present", authors


def sample_citation_row_groups(
    source: ParquetFile, group_count: int, rows_per_group: int, seed: int,
    columns: list[str] | None = None,
) -> Iterator[tuple[int, pa.Table]]:
    """Sample nonempty groups and rows within each group, retaining source order."""
    if group_count < 1 or rows_per_group < 1:
        raise ValueError("Group count and rows per group must be positive")
    rng = random.Random(seed)
    sizes = [source.metadata.row_group(group).num_rows for group in range(source.num_row_groups)]
    nonempty_groups = [group for group, size in enumerate(sizes) if size > 0]
    groups = sorted(rng.sample(nonempty_groups, min(group_count, len(nonempty_groups))))
    for group in groups:
        offsets = sorted(rng.sample(range(sizes[group]), min(rows_per_group, sizes[group])))
        yield group, source.read_row_group(group, columns=columns).take(offsets)


def write_private_parquet(path: Path, table: pa.Table) -> None:
    """Publish a completed owner-only Parquet file without overwriting a destination."""
    with NamedTemporaryFile(dir=path.parent, delete_on_close=False) as temporary:
        pq.write_table(table, temporary)
        temporary.close()
        path.hardlink_to(temporary.name)


def load_wgnd_lookup(path: Path, candidates: set[str] | None = None) -> dict[str, frozenset[str]]:
    """Reduce the source file to distinct codes per name, optionally for given keys."""
    lookup = {}
    if candidates is not None and not candidates:
        return lookup
    with ParquetFile(path) as wgnd:
        for batch in wgnd.iter_batches(columns=["name", "gender"], use_threads=False):
            names = batch["name"].to_pylist()
            codes = batch["gender"].to_pylist()
            for name, code in zip(names, codes, strict=True):
                if name is None:
                    continue
                key = normalize_name(name)
                if candidates is None or key in candidates:
                    if code not in _WGND_CODES:
                        raise ValueError(f"Unexpected WGND gender code: {code!r}")
                    observed = lookup.get(key)
                    if observed is None:
                        lookup[key] = _WGND_CODES[code]
                    elif code not in observed:
                        lookup[key] = observed | _WGND_CODES[code]
    return lookup


@dataclass(frozen=True)
class NameMatch:
    status: str
    association: str | None = None
    method: str | None = None
    wgnd_codes: tuple[str, ...] = ()


def classify_name(query: NameQuery, lookup: dict[str, frozenset[str]]) -> NameMatch:
    """Return a binary name association only for a single explicit WGND code."""
    for candidate, method in zip(query.candidates, ("exact", "first_token")):
        codes = lookup.get(candidate)
        if not codes:
            continue
        observed = tuple(sorted(codes))
        if len(observed) > 1:
            return NameMatch("ambiguous", method=method, wgnd_codes=observed)
        association = _ASSOCIATIONS.get(observed[0])
        status = "classified" if association else "wgnd_unknown"
        return NameMatch(status, association, method, observed)
    return NameMatch(query.unmatched_status)
