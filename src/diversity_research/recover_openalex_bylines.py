"""Recover missing citation bylines from locally corroborated OpenAlex display names."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256
from .lib import decode_authors, given_name_query, normalize_name
from .merge_openalex_authors import _orcid_key


_STATUS = "openalex_name_status"
_PROFILES = "openalex_authors"
_PROFILE_IDS = f"{_PROFILES}.list.element.author_id"
_MISSING = "citation_byline_unavailable"
_AUDIT = "openalex_byline_recovery_audit"
_SCHEMA = pa.schema([
    ("doi", pa.string()), ("authors", pa.string()), ("authors_original", pa.string()),
    (_STATUS, pa.string()),
])


def _profile_key(profile):
    display = profile.get("display_name")
    return profile.get("author_id"), normalize_name(display) if display else ""


def _two_word_name(display):
    parts = display.split()
    if len(parts) != 2 or not all(part.isalpha() for part in parts):
        return False
    return all(given_name_query({"given": part}).candidates for part in parts)


def _candidates(source, groups, audit):
    papers = {}
    keys = set()
    for group in groups:
        data = source.read_row_group(group, columns=["doi", _STATUS, _PROFILES])
        missing = data.filter(pc.equal(data[_STATUS], _MISSING))
        for doi, byline in zip(missing["doi"].to_pylist(), missing[_PROFILES].to_pylist(), strict=True):
            audit["papers_without_scite_byline_with_openalex_positions"] += 1
            if not byline or not all(_profile_key(profile)[1] for profile in byline):
                continue
            if doi in papers or not doi:
                raise ValueError("Invalid or duplicate candidate DOI")
            papers[doi] = byline
            keys.update(key for profile in byline if (key := _profile_key(profile))[0])
    audit["papers_with_all_openalex_display_names"] = len(papers)
    return papers, keys


def _learn_split(person, profile, wanted, known):
    key = _profile_key(profile)
    if key not in wanted or not given_name_query(person).candidates:
        return
    family = person.get("family")
    if not isinstance(family, str) or not family.strip():
        return
    scite_orcid = _orcid_key(person.get("orcid"))
    if scite_orcid and profile["orcid"] and scite_orcid != profile["orcid"]:
        return
    given = person["given"].strip()
    family = family.strip()
    normalized = normalize_name(given), normalize_name(family)
    if key[1] not in (" ".join(normalized), f"{normalized[1]}, {normalized[0]}"):
        return
    if key not in known:
        known[key] = (given, family)
    elif known[key] and normalized != tuple(map(normalize_name, known[key])):
        known[key] = None


def _find_splits(source, groups, wanted, candidates, audit):
    ids = pa.array(sorted({author_id for author_id, _ in wanted}), type=pa.string())
    known, originals = {}, {}
    for index_in_run, group in enumerate(groups, 1):
        if index_in_run % 100 == 0:
            print(f"Checking corroborating names in row group {index_in_run:,}/{len(groups):,}.",
                  file=sys.stderr, flush=True)
        index = source.read_row_group(group, columns=["doi", _PROFILE_IDS])
        bylines = index[_PROFILES].combine_chunks()
        flat = pc.list_flatten(bylines).field("author_id")
        matching_ids = pc.is_in(flat, value_set=ids)
        positions = pc.unique(pc.filter(pc.list_parent_indices(bylines), matching_ids))
        candidate_rows = pc.indices_nonzero(pc.is_in(index["doi"], value_set=candidates))
        if len(positions) == 0 and len(candidate_rows) == 0:
            continue
        data = source.read_row_group(group, columns=["authors", "authors_original", _PROFILES])
        dois = index["doi"].take(candidate_rows).to_pylist()
        payloads = data["authors"].take(candidate_rows).to_pylist()
        for doi, payload in zip(dois, payloads, strict=True):
            if decode_authors(payload)[1]:
                raise ValueError("Candidate DOI already has a Scite byline")
            originals[doi] = payload
        for row in data.take(positions).to_pylist():
            original = row["authors_original"] if row["authors_original"] is not None else row["authors"]
            _, authors = decode_authors(original)
            if len(authors) != len(row[_PROFILES]):
                continue
            for person, profile in zip(authors, row[_PROFILES], strict=True):
                _learn_split(person, profile, wanted, known)
    audit["corroborated_profile_names"] = sum(split is not None for split in known.values())
    audit["conflicting_profile_splits"] = sum(split is None for split in known.values())
    return known, originals


def recover_bylines(source_path: Path, output: Path | None, *, pilot_groups: int | None = None) -> dict:
    if output is not None and output.exists():
        raise FileExistsError(f"Output already exists: {output}")
    fingerprint = _fingerprint(source_path)
    audit = Counter()
    with pq.ParquetFile(source_path) as source, ThreadPoolExecutor(1) as checks:
        checksum = checks.submit(_sha256, source_path) if output else None
        groups = range(source.num_row_groups)
        if pilot_groups:
            group_count = min(pilot_groups, source.num_row_groups)
            groups = [i * source.num_row_groups // group_count for i in range(group_count)]
        audit["row_groups_checked"] = len(groups)
        candidates, wanted = _candidates(source, groups, audit)
        print(f"Found {len(candidates):,} candidate bylines in {len(groups):,} row groups.", file=sys.stderr, flush=True)
        candidate_keys = pa.array(list(candidates), type=pa.string())
        known, originals = _find_splits(source, groups, wanted, candidate_keys, audit)
        if len(originals) != len(candidates):
            raise RuntimeError("The candidate and original byline counts differ")
        rows = []
        for doi, byline in candidates.items():
            profile_keys = [_profile_key(profile) for profile in byline]
            splits = [known.get(key) for key in profile_keys]
            if all(split or (key not in known and _two_word_name(key[1]))
                   for key, split in zip(profile_keys, splits, strict=True)):
                audit["papers_with_confirmed_or_two_word_names"] += 1
            if any(split is None for split in splits):
                continue
            authors = []
            for profile, (given, family) in zip(byline, splits, strict=True):
                authors.append({"given": given, "family": family, "orcid": profile["orcid"]})
            rows.append({"doi": doi, "authors": json.dumps(authors, ensure_ascii=True, separators=(",", ":")),
                         "authors_original": originals[doi], _STATUS: "openalex_byline_recovered"})
            audit["author_positions_recovered"] += len(authors)
        audit["papers_recovered"] = len(rows)
        sha256 = checksum.result() if checksum is not None else None
        if _fingerprint(source_path) != fingerprint:
            raise RuntimeError("The source Parquet changed during recovery")
        if output is not None:
            metadata = {"counts": dict(audit), "source_sha256": sha256, "pyarrow_version": pa.__version__,
                        "python_version": sys.version.split()[0]}
            schema = _SCHEMA.with_metadata({_AUDIT: json.dumps(metadata, sort_keys=True)})
            with NamedTemporaryFile(dir=output.parent, suffix=".parquet", delete_on_close=False) as scratch:
                pq.write_table(pa.Table.from_pylist(rows, schema=schema), scratch, compression="zstd")
                scratch.close()
                output.hardlink_to(scratch.name)
    return dict(audit)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("output/citations_with_openalex_authors.parquet"))
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--output", type=Path, help="Write the recovered DOI-to-byline overlay")
    choice.add_argument("--pilot-groups", type=int, metavar="N",
                        help="Check N evenly spaced row groups and print counts")
    args = parser.parse_args()
    if args.pilot_groups is not None and args.pilot_groups < 1:
        parser.error("--pilot-groups must be positive")
    print(json.dumps(recover_bylines(args.input, args.output, pilot_groups=args.pilot_groups), sort_keys=True))


if __name__ == "__main__":
    main()
