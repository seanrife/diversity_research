"""Prepare ORCID ID targets and apply structured public names to missing bylines."""

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
import csv
from itertools import batched
import json
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import NamedTemporaryFile, TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256
from .lib import _INITIALS, decode_authors, name_query, normalize_name
from .merge_openalex_authors import _compatible_name, _given_compatible, _orcid_key, _text
from .target_dois import _author_needs_name


_CITATIONS = Path("output/citations_with_openalex_authors.parquet")
_TARGETS = Path("output/openalex_round2/unresolved_dois.parquet")
_LINK = pa.struct([("author_index", pa.int64()), ("orcid", pa.string()), ("source", pa.string()),
                   ("display_name", pa.string())])
_PLAN = pa.schema([("doi", pa.string()), ("authors", pa.string()), ("positions", pa.list_(_LINK))])
_OVERLAY = pa.schema([("doi", pa.string()), ("authors", pa.string()), ("authors_original", pa.string()),
                      ("orcid_positions", pa.list_(_LINK)), ("complete_byline", pa.bool_())])


def valid_orcid(raw: object) -> str | None:
    key = _orcid_key(raw)
    if key is None:
        return None
    digits = key.replace("-", "")
    total = 0
    for digit in digits[:-1]:
        total = (total + int(digit)) * 2
    check = (12 - total % 11) % 11
    return key if digits[-1] == ("X" if check == 10 else str(check)) else None


def _last_word(value):
    value = _text(value)
    return normalize_name(value).split()[-1] if value else None


def _display_last_word(value):
    if value and value.count(",") == 1:
        value = value.split(",", 1)[0]
    return _last_word(value)


def _matched_profile(i, author, profile, repeated_ids, authors_by_surname, profiles_by_surname):
    author_id, orcid = profile["author_id"], valid_orcid(profile["orcid"])
    if not author_id or repeated_ids[author_id] != 1 or orcid is None or _compatible_name(author, profile) is None:
        return None
    # A compatible name with a known surname must share its final surname word.
    profile_surname = _display_last_word(profile["display_name"])
    possible_authors = list(authors_by_surname.get(profile_surname, ()))
    if profile_surname is not None:
        possible_authors.extend(authors_by_surname.get(None, ()))
    if any(j != i and _compatible_name(other, profile) is not None for j, other in possible_authors):
        return None
    surname = _last_word(author.get("family"))
    possible_profiles = profiles_by_surname.get(surname, ())
    if surname is None:
        possible_profiles = (entry for matches in profiles_by_surname.values() for entry in matches)
    if any(j != i and _compatible_name(author, other) is not None for j, other in possible_profiles):
        return None
    return orcid


def _links(authors, profiles, missing):
    if not authors:
        # With no Scite byline, preserve the full OpenAlex ordering and require evidence for every slot.
        ids = [profile["author_id"] for profile in profiles]
        keys = [valid_orcid(profile["orcid"]) for profile in profiles]
        if not (profiles and all(ids) and all(keys) and len(ids) == len(set(ids)) == len(set(keys))
                and all(_text(profile["display_name"]) for profile in profiles)):
            return []
        return [{"author_index": i, "orcid": key, "source": "openalex_byline",
                 "display_name": profile["display_name"]}
                for i, (key, profile) in enumerate(zip(keys, profiles, strict=True))]

    direct = [valid_orcid(author.get("orcid")) if isinstance(author, dict) else None for author in authors]
    repeats = Counter(direct)
    repeated_ids = Counter(profile["author_id"] for profile in profiles)
    authors_by_surname, profiles_by_surname = defaultdict(list), defaultdict(list)
    same_length = len(profiles) == len(authors)
    if same_length:
        for i, (author, profile) in enumerate(zip(authors, profiles, strict=True)):
            if isinstance(author, dict):
                authors_by_surname[_last_word(author.get("family"))].append((i, author))
            profiles_by_surname[_display_last_word(profile["display_name"])].append((i, profile))
    links = []
    for i in missing:
        if not isinstance(authors[i], dict):
            continue
        if direct[i] is not None:
            aligned_conflict = False
            if same_length:
                aligned_orcid = valid_orcid(profiles[i]["orcid"])
                if aligned_orcid is not None and aligned_orcid != direct[i]:
                    aligned_conflict = _compatible_name({**authors[i], "orcid": None}, profiles[i]) is not None
            if repeats[direct[i]] == 1 and not aligned_conflict:
                links.append({"author_index": i, "orcid": direct[i], "source": "scite", "display_name": None})
            continue
        inferred = (_matched_profile(i, authors[i], profiles[i], repeated_ids, authors_by_surname, profiles_by_surname)
                    if same_length else None)
        if inferred is not None and inferred not in repeats:
            links.append({"author_index": i, "orcid": inferred, "source": "openalex_aligned", "display_name": None})
    multiplicity = Counter(link["orcid"] for link in links)
    return [link for link in links if multiplicity[link["orcid"]] == 1]


def _target_dois(targets):
    for batch in targets.iter_batches(columns=["doi"]):
        for doi in batch["doi"].to_pylist():
            if not isinstance(doi, str) or not doi.strip():
                raise ValueError("The target DOI list contains an invalid key.")
            yield doi


def _papers(citations, targets, max_row_groups):
    dois = _target_dois(targets)
    pending = next(dois, None)
    groups = min(citations.num_row_groups, max_row_groups or citations.num_row_groups)
    for group in range(groups):
        if pending is None:
            break
        selected = []
        keys = citations.read_row_group(group, columns=["doi"])["doi"].to_pylist()
        for offset, key in enumerate(keys):
            if pending == key:
                selected.append(offset)
                pending = next(dois, None)
                if pending is None:
                    break
        if selected:
            yield citations.read_row_group(group, columns=["doi", "authors", "openalex_authors"]).take(selected)
    if groups == citations.num_row_groups and pending is not None:
        raise ValueError("The target DOI list must be unique and follow the citation row order.")


def _load_round2_updates(db, path, selected_dois):
    db.execute("CREATE TABLE updates (doi TEXT PRIMARY KEY, original TEXT, updated TEXT NOT NULL) WITHOUT ROWID")
    with pq.ParquetFile(path) as source:
        raw_audit = (source.metadata.metadata or {}).get(b"openalex_round2_audit")
        if raw_audit is None:
            raise ValueError("Expected the full Round 2 updates with their input audit.")
        audit = json.loads(raw_audit)
        if audit["pilot_groups"] is not None:
            raise ValueError("Use the full Round 2 updates to prepare ORCID targets.")
        for batch in source.iter_batches(columns=["doi", "authors_original", "authors"]):
            if selected_dois is not None:
                batch = batch.filter(pc.is_in(batch["doi"], value_set=selected_dois))
            db.executemany("INSERT INTO updates VALUES (?, ?, ?)", zip(
                batch["doi"].to_pylist(), batch["authors_original"].to_pylist(), batch["authors"].to_pylist(),
                strict=True,
            ))
    db.commit()
    return audit


def _updates_for_batch(db, keys):
    updates = {}
    for group in batched(keys, 900):
        placeholders = ", ".join("?" for _ in group)
        for doi, original, updated in db.execute(f"SELECT doi, original, updated FROM updates WHERE doi IN ({placeholders})", group):
            updates[doi] = (original, updated)
    return updates


def prepare(citations: Path, targets: Path, output: Path, max_row_groups: int | None = None,
            *, round2_updates: Path | None = None) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    if max_row_groups is not None and max_row_groups < 1:
        raise ValueError("The row group limit must be positive.")
    inputs = [citations, targets]
    if round2_updates is not None:
        inputs.append(round2_updates)
    fingerprints = {p: _fingerprint(p) for p in inputs}
    counts = Counter(dict.fromkeys(("target_dois", "already_complete_dois", "dois_with_links",
                                    "positions_with_links", "dois_with_all_gaps_linked"), 0))
    keys = set()
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".orcid-", dir=output.parent) as directory, ExitStack() as resources:
        scratch = Path(directory) / "run"
        scratch.mkdir(mode=0o700)
        plan = scratch / "orcid_plan.parquet"
        db, round2_audit = None, None
        with (pq.ParquetFile(citations) as source, pq.ParquetFile(targets) as target_file,
              pq.ParquetWriter(plan, _PLAN, compression="zstd") as writer):
            if round2_updates is not None:
                db = resources.enter_context(closing(sqlite3.connect(Path(directory) / "round2.sqlite")))
                selected_dois = None
                if max_row_groups is not None:
                    groups = range(min(source.num_row_groups, max_row_groups))
                    selected_dois = source.read_row_groups(groups, columns=["doi"])["doi"].combine_chunks()
                round2_audit = _load_round2_updates(db, round2_updates, selected_dois)
                counts["round2_updates_applied"] = 0
            for batch in _papers(source, target_file, max_row_groups):
                updates = _updates_for_batch(db, batch["doi"].to_pylist()) if db is not None else {}
                rows = []
                for row in batch.to_pylist():
                    counts["target_dois"] += 1
                    if row["doi"] in updates:
                        original, updated = updates[row["doi"]]
                        if row["authors"] != original:
                            raise ValueError("A Round 2 update does not match the previous byline.")
                        row["authors"] = updated
                        counts["round2_updates_applied"] += 1
                    _, authors = decode_authors(row["authors"])
                    missing = [i for i, author in enumerate(authors) if _author_needs_name(author)]
                    if authors and not missing:
                        counts["already_complete_dois"] += 1
                        continue
                    positions = _links(authors, row["openalex_authors"] or [], missing)
                    if positions:
                        counts["dois_with_links"] += 1
                        counts["positions_with_links"] += len(positions)
                        counts["dois_with_all_gaps_linked"] += not authors or len(positions) == len(missing)
                        keys.update(position["orcid"] for position in positions)
                        rows.append({"doi": row["doi"], "authors": row["authors"], "positions": positions})
                if rows:
                    writer.write_table(pa.Table.from_pylist(rows, schema=_PLAN))
        ids = scratch / "orcid_ids.csv"
        with ids.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(["orcid"])
            writer.writerows((key,) for key in sorted(keys))
        counts["distinct_orcids"] = len(keys)
        digests = {str(p): _sha256(p) for p in inputs if max_row_groups is None or p != citations}
        if round2_audit is not None:
            expected_inputs = set(round2_audit["input_sha256"].values())
            if any(digests[str(path)] not in expected_inputs for path in (citations, targets) if str(path) in digests):
                raise ValueError("The citation or target checksum does not match the Round 2 run.")
            if max_row_groups is None and counts["round2_updates_applied"] != round2_audit["counts"]["papers_changed"]:
                raise ValueError("Some Round 2 updates did not match the target citations.")
        if any(_fingerprint(p) != before for p, before in fingerprints.items()):
            raise RuntimeError("An input changed while preparing ORCID targets.")
        audit = {"counts": dict(counts), "input_sha256": digests, "citations": str(citations),
                 "targets": str(targets), "max_row_groups": max_row_groups,
                 "orcid_plan_sha256": _sha256(plan), "orcid_ids_sha256": _sha256(ids),
                 "python_version": sys.version.split()[0], "pyarrow_version": pa.__version__}
        if round2_updates is not None:
            audit["round2_updates"] = str(round2_updates)
        (scratch / "target_audit.json").write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        scratch.rename(output)
    return audit


def _updates(original, positions, lookup):
    _, authors = decode_authors(original)
    if not authors:
        recovered = []
        for position in positions:
            key = position["orcid"]
            if key not in lookup:
                return authors, []
            given, family = lookup[key]
            split = _compatible_name({"family": family}, {"display_name": position["display_name"], "orcid": key})
            if split is None or not _given_compatible(split[0], given):
                return authors, []
            recovered.append({"given": given, "family": family, "orcid": key})
        return recovered, positions

    updated, used = list(authors), []
    for position in positions:
        i, key = position["author_index"], position["orcid"]
        if key not in lookup:
            continue
        given, family = lookup[key]
        record = authors[i]
        old_given, old_family = _text(record.get("given")), _text(record.get("family"))
        if old_family and normalize_name(old_family) != normalize_name(family):
            continue
        if old_given and not _given_compatible(old_given, given):
            continue
        updated[i] = {**record, "given": record["given"] if name_query(old_given).candidates else given,
                      "family": record["family"] if old_family else family}
        if updated[i] != record:
            used.append(position)
    return updated, used


def apply_names(directory: Path, names: Path, output: Path) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    target_audit = json.loads((directory / "target_audit.json").read_text(encoding="utf-8"))
    plan = directory / "orcid_plan.parquet"
    inputs = {path: _fingerprint(path) for path in (plan, names)}
    plan_sha = _sha256(plan)
    if plan_sha != target_audit["orcid_plan_sha256"]:
        raise ValueError("The ORCID plan checksum differs from its target audit.")
    lookup, seen = {}, set()
    with names.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != ["orcid", "given", "family"]:
            raise ValueError("Expected a CSV with columns orcid,given,family.")
        for row in reader:
            key, given, family = valid_orcid(row["orcid"]), _text(row["given"]), _text(row["family"])
            if key is None or key in seen or None in row:
                raise ValueError("Invalid or repeated ORCID record in the name lookup.")
            seen.add(key)
            if family and not _INITIALS.fullmatch(normalize_name(family)) and name_query(given).candidates:
                lookup[key] = (given, family)

    counts = Counter(dict.fromkeys(("planned_dois", "papers_changed", "newly_complete_dois", "positions_changed"), 0))
    counts["orcid_records_returned"] = len(seen)
    counts["orcid_records_with_usable_names"] = len(lookup)
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    metadata = {"source_plan_sha256": plan_sha, "orcid_names_csv_sha256": _sha256(names),
                "source_citations_sha256": target_audit["input_sha256"].get(target_audit["citations"]),
                "python_version": sys.version.split()[0], "pyarrow_version": pa.__version__}
    if "round2_updates" in target_audit:
        metadata["source_round2_updates_sha256"] = target_audit["input_sha256"][target_audit["round2_updates"]]
    fetch_audit = names.with_name("bigquery_audit.json")
    if fetch_audit.is_file():
        provenance = json.loads(fetch_audit.read_text(encoding="utf-8"))
        if (provenance["orcid_ids_sha256"] != target_audit["orcid_ids_sha256"]
                or provenance["orcid_names_sha256"] != metadata["orcid_names_csv_sha256"]):
            raise ValueError("The BigQuery audit does not match the ORCID targets and names.")
        metadata["bigquery"] = provenance
    with NamedTemporaryFile(dir=output.parent, suffix=".parquet", delete_on_close=False) as scratch:
        with pq.ParquetFile(plan) as source, pq.ParquetWriter(scratch, _OVERLAY, compression="zstd") as writer:
            for batch in source.iter_batches(batch_size=16_384):
                rows = []
                for row in batch.to_pylist():
                    counts["planned_dois"] += 1
                    authors, positions = _updates(row["authors"], row["positions"], lookup)
                    if not positions:
                        continue
                    complete = all(not _author_needs_name(author) for author in authors)
                    counts["papers_changed"] += 1
                    counts["newly_complete_dois"] += complete
                    counts["positions_changed"] += len(positions)
                    rows.append({"doi": row["doi"], "authors": json.dumps(authors, ensure_ascii=True),
                                 "authors_original": row["authors"], "orcid_positions": positions,
                                 "complete_byline": complete})
                if rows:
                    writer.write_table(pa.Table.from_pylist(rows, schema=_OVERLAY))
            metadata["counts"] = dict(counts)
            writer.add_key_value_metadata({"orcid_name_enrichment_audit": json.dumps(metadata, sort_keys=True)})
        if any(_fingerprint(path) != before for path, before in inputs.items()):
            raise RuntimeError("An input changed while applying ORCID names.")
        scratch.close()
        output.hardlink_to(scratch.name)
    return metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    targets = subcommands.add_parser("prepare", help="Create local byline plans and an ID-only upload CSV")
    targets.add_argument("--citations", type=Path, default=_CITATIONS)
    targets.add_argument("--targets", type=Path, default=_TARGETS)
    targets.add_argument("--round2-updates", type=Path, help="Apply the Round 2 byline updates before selecting ORCID targets")
    targets.add_argument("--output", type=Path, required=True)
    targets.add_argument("--max-row-groups", type=int)
    apply = subcommands.add_parser("apply", help="Apply a CSV of public names to the local plan")
    apply.add_argument("--input", type=Path, required=True)
    apply.add_argument("--names", type=Path, required=True)
    apply.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "prepare":
            audit = prepare(args.citations, args.targets, args.output, args.max_row_groups,
                            round2_updates=args.round2_updates)
        else:
            audit = apply_names(args.input, args.names, args.output)
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, sort_keys=True))


if __name__ == "__main__":
    main()
