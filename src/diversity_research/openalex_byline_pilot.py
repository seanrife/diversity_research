"""Measure gains from paper-specific OpenAlex names on unresolved author positions."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import random
import sys
from tempfile import NamedTemporaryFile
import time
from urllib.parse import quote

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from .full_wgnd import _fingerprint, _sha256
from .lib import decode_authors
from .merge_openalex_authors import _author_id, _doi_key, _orcid_key, _text
from .merge_openalex_round2 import _align, _new_parts
from .target_dois import _author_needs_name, _paper_status


_PATHS = {
    "citations": Path("output/citations_with_openalex_authors.parquet"),
    "fields": Path("output/citations_with_wgnd_ethnea_openalex_fields.parquet"),
    "targets": Path("output/openalex_round2/unresolved_dois.parquet"),
    "round2": Path("output/openalex_round2/byline_updates.parquet"),
    "orcid": Path("output/orcid_full_round2/recovered_bylines.parquet"),
}
_API = "https://api.openalex.org/works/"
_SELECT = "id,doi,authorships,updated_date"


def _write_json(path, value):
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete_on_close=False) as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, sort_keys=True)
        stream.write("\n")
        stream.close()
        Path(stream.name).replace(path)


def _completed(path):
    with pq.ParquetFile(path) as file:
        for batch in file.iter_batches(columns=["doi", "complete_byline"]):
            yield from pc.filter(batch["doi"], batch["complete_byline"]).to_pylist()


def _updates(path, keys):
    updates = {}
    with pq.ParquetFile(path) as file:
        for group in range(file.num_row_groups):
            dois = file.read_row_group(group, columns=["doi"])["doi"]
            offsets = pc.indices_nonzero(pc.is_in(dois, value_set=keys))
            if len(offsets):
                payloads = file.read_row_group(group, columns=["authors", "authors_original"]).take(offsets)
                for doi, payload in zip(dois.take(offsets).to_pylist(), payloads.to_pylist(), strict=True):
                    if doi in updates:
                        raise ValueError("An update file contains a repeated sample DOI.")
                    updates[doi] = payload
    return updates


def _latest(row, updates):
    for records in updates:
        update = records.get(row["doi"])
        if update is not None:
            if update["authors_original"] != row["authors"]:
                raise ValueError("An update's original byline differs from the preceding stage.")
            row["authors"] = update["authors"]


def _stratum(row):
    year = row["year"]
    period = "unknown" if year is None or year < 1 else str(year // 20 * 20)
    return period, row["field_id"], len(row["gaps"]) == 1


def _draw(rows, size, rng):
    buckets = defaultdict(list)
    rng.shuffle(rows)
    for row in rows:
        buckets[_stratum(row)].append(row)
    keys = list(buckets)
    picked = []
    while keys and len(picked) < size:
        rng.shuffle(keys)
        picked.extend(buckets[key].pop() for key in keys[:size - len(picked)])
        keys = [key for key in keys if buckets[key]]
    return sorted(picked, key=lambda row: row["doi"])


def prepare(directory, size, group_count, seed, paths=_PATHS):
    if directory.exists():
        raise FileExistsError(directory)
    fingerprints = {key: _fingerprint(path) for key, path in paths.items()}
    rng = random.Random(seed)
    completed = set(_completed(paths["round2"])) | set(_completed(paths["orcid"]))
    pool = []
    with pq.ParquetFile(paths["targets"]) as targets, pq.ParquetFile(paths["citations"]) as base:
        total = base.num_row_groups
        if total != targets.num_row_groups or group_count > total:
            raise ValueError("The target and citation files must have corresponding row groups.")
        groups = [rng.randrange(i * total // group_count, (i + 1) * total // group_count)
                  for i in range(group_count)]
        for group in groups:
            originals = base.read_row_group(group, columns=["doi"])["doi"]
            target = targets.read_row_group(group, columns=["doi", "needs_raw_byline"])
            if not pc.all(pc.is_in(target["doi"], value_set=originals.combine_chunks())).as_py():
                raise ValueError("The DOI targets do not align with the citation row groups.")
            pool.extend((group, doi) for doi in pc.filter(target["doi"], pc.invert(target["needs_raw_byline"])).to_pylist()
                        if doi not in completed)
    if len(pool) < size:
        raise ValueError("The sampled row groups contain fewer eligible papers than requested.")
    candidates = defaultdict(list)
    for group, doi in rng.sample(pool, min(size * 8, len(pool))):
        candidates[group].append(doi)
    keys = pa.array([doi for dois in candidates.values() for doi in dois], type=pa.string())
    updates = [_updates(paths[stage], keys) for stage in ("round2", "orcid")]
    rows = []
    with pq.ParquetFile(paths["citations"]) as base, pq.ParquetFile(paths["fields"]) as fields:
        for group, dois in sorted(candidates.items()):
            source = base.read_row_group(group, columns=["doi", "year", "authors", "openalex_authors"])
            field = fields.read_row_group(group, columns=["doi", "field_id"])
            if not source["doi"].equals(field["doi"]):
                raise ValueError("The stored fields do not align with the citation DOI order.")
            offsets = pc.index_in(pa.array(dois, type=pa.string()), value_set=source["doi"].combine_chunks())
            for row in source.append_column("field_id", field["field_id"]).take(offsets).to_pylist():
                _latest(row, updates)
                _, authors = decode_authors(row["authors"])
                row["gaps"] = [i for i, author in enumerate(authors) if _author_needs_name(author)]
                if not row["gaps"]:
                    raise ValueError("An eligible DOI has no incomplete author positions.")
                rows.append(row)
    if len({row["doi"] for row in rows}) != len(rows):
        raise ValueError("The pilot candidate pool has repeated DOIs.")
    if any(_fingerprint(path) != fingerprints[key] for key, path in paths.items()):
        raise ValueError("An input changed while preparing the sample.")
    sample = _draw(rows, size, rng)
    directory.mkdir(mode=0o700, parents=True)
    _write_json(directory / "sample.json", sample)
    audit = {"seed": seed, "row_groups": groups, "eligible_in_row_groups": len(pool),
             "sample_dois": len(sample), "sample_sha256": _sha256(directory / "sample.json"),
             "inputs": {key: str(path) for key, path in paths.items()}, "input_fingerprints": fingerprints}
    _write_json(directory / "sample_audit.json", audit)
    return audit


def _sample(directory):
    path = directory / "sample.json"
    audit = json.loads((directory / "sample_audit.json").read_text(encoding="utf-8"))
    if _sha256(path) != audit["sample_sha256"]:
        raise ValueError("The sample differs from its recorded checksum.")
    return json.loads(path.read_text(encoding="utf-8")), audit["sample_sha256"]


def _fetch(doi, key):
    headers = {"Authorization": f"Bearer {key}"} if key else {}
    url = _API + "doi:" + quote(_doi_key(doi), safe="/")
    for attempt in range(3):
        try:
            response = requests.get(url, params={"select": _SELECT}, headers=headers, timeout=(10, 30))
        except (requests.ConnectionError, requests.Timeout):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)
            continue
        if response.status_code in (200, 404):
            work = response.json() if response.status_code == 200 else None
            return {"doi": doi, "http_status": response.status_code, "work": work,
                    "retrieved_at_utc": datetime.now(timezone.utc).isoformat()}
        if response.status_code not in (429, 500, 502, 503, 504):
            raise RuntimeError(f"OpenAlex returned HTTP {response.status_code}.")
        retry = response.headers.get("Retry-After", "")
        delay = int(retry) if retry.isdecimal() else 2 ** attempt
        if attempt == 2 or delay > 60:
            raise RuntimeError(f"OpenAlex returned HTTP {response.status_code}; restart fetch to resume.")
        time.sleep(delay)
    raise RuntimeError("OpenAlex work retrieval exhausted its retries.")


def fetch(directory, workers):
    rows, _ = _sample(directory)
    cache = directory / "works"
    cache.mkdir(mode=0o700, exist_ok=True)
    key = os.environ.get("OPENALEX_API_KEY")
    pending = [(index, row["doi"]) for index, row in enumerate(rows) if not (cache / f"{index:04}.json").exists()]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for start in range(0, len(pending), workers):
            batch = pending[start:start + workers]
            futures = [pool.submit(_fetch, doi, key) for _, doi in batch]
            for (index, _), future in zip(batch, futures, strict=True):
                _write_json(cache / f"{index:04}.json", future.result())
            if (start // workers + 1) % 20 == 0:
                print(f"Retrieved {min(start + workers, len(pending)):,}/{len(pending):,} uncached works.", flush=True)
    return {"lookups": len(rows), "fetched_now": len(pending)}


def apply_work(row, work):
    _, original = decode_authors(row["authors"])
    slots = row["gaps"]
    if work is None:
        return original, {i: "work_not_found" for i in slots}, []
    if _doi_key(work.get("doi")) != _doi_key(row["doi"]):
        return original, {i: "work_doi_mismatch" for i in slots}, []
    stored = row["openalex_authors"] or []
    raw = work.get("authorships") or []
    if len(original) != len(raw) or len(original) != len(stored) or len(raw) >= 5000:
        return original, {i: "author_count_mismatch_or_truncated" for i in slots}, []

    raw_profiles = []
    for author in raw:
        profile = author.get("author") or {}
        raw_profiles.append({"author_id": _author_id(profile.get("id")),
                             "display_name": _text(author.get("raw_author_name")),
                             "type": profile.get("type"),
                             "orcid": _orcid_key(author.get("raw_orcid")) or _orcid_key(profile.get("orcid"))})
    aligned = _align(original, raw_profiles, slots)
    stored_ids = Counter(profile["author_id"] for profile in stored)
    updated, outcomes, evidence = original.copy(), {}, []
    for i in slots:
        recorded, candidate = stored[i], raw_profiles[i]
        prior_orcid = _orcid_key(recorded["orcid"])
        if not candidate["display_name"]:
            outcomes[i] = "raw_name_missing"
        elif candidate["type"] in ("organization", "software-agent"):
            outcomes[i] = "non_person_authorship"
        elif not candidate["author_id"] or candidate["author_id"] != recorded["author_id"]:
            outcomes[i] = "author_id_mismatch"
        elif stored_ids[recorded["author_id"]] != 1:
            outcomes[i] = "repeated_stored_author_id"
        elif prior_orcid and candidate["orcid"] and prior_orcid != candidate["orcid"]:
            outcomes[i] = "orcid_conflict"
        elif i not in aligned:
            outcomes[i] = "ambiguous_or_incompatible_name"
        elif split := _new_parts(original[i], candidate):
            given, family = split
            updated[i] = dict(original[i])
            if given:
                updated[i]["given"] = given
            if family:
                updated[i]["family"] = family
            outcomes[i] = "partial_update" if _author_needs_name(updated[i]) else "newly_usable"
            evidence.append({"author_index": i, "openalex_author_id": candidate["author_id"],
                             "raw_author_name": candidate["display_name"],
                             "previous": original[i], "updated": updated[i]})
        else:
            outcomes[i] = "no_usable_name_part"
    return updated, outcomes, evidence


def evaluate(directory):
    rows, sample_sha = _sample(directory)
    counts = Counter(dict.fromkeys(("sample_dois", "work_records_found", "work_doi_matched", "positions_targeted",
                                   "papers_updated", "papers_newly_complete", "positions_updated",
                                   "positions_newly_usable"), 0))
    fields, reasons, changes, sources = defaultdict(Counter), Counter(), [], []
    for index, row in enumerate(rows):
        path = directory / "works" / f"{index:04}.json"
        raw = json.loads(path.read_text(encoding="utf-8"))
        if raw["doi"] != row["doi"] or raw["http_status"] not in (200, 404):
            raise ValueError("The cached lookup differs from the requested sample DOI or status.")
        sources.append({"file": str(path.relative_to(directory)), "sha256": _sha256(path)})
        work = raw["work"]
        updated, outcomes, evidence = apply_work(row, work)
        payload = json.dumps(updated, ensure_ascii=False)
        complete = bool(evidence) and _paper_status(payload) == "complete"
        statistics = {"sample_dois": 1, "work_records_found": work is not None,
                      "work_doi_matched": work is not None and _doi_key(work.get("doi")) == _doi_key(row["doi"]),
                      "positions_targeted": len(row["gaps"]), "papers_updated": bool(evidence),
                      "papers_newly_complete": complete, "positions_updated": len(evidence),
                      "positions_newly_usable": sum(reason == "newly_usable" for reason in outcomes.values())}
        counts.update(statistics)
        fields[str(row["field_id"])].update(statistics)
        reasons.update(outcomes.values())
        if evidence:
            changes.append({"doi": row["doi"], "work_id": work["id"], "authors": payload,
                            "authors_original": row["authors"], "evidence": evidence,
                            "complete_byline": complete})
    if sum(reasons.values()) != counts["positions_targeted"] or len(changes) != counts["papers_updated"]:
        raise RuntimeError("The evaluated changes do not reconcile with the sample.")
    _write_json(directory / "changes.json", changes)
    audit = {"provider": "OpenAlex", "source": _API, "select": _SELECT, "license": "CC0",
             "python_version": sys.version.split()[0], "pyarrow_version": pa.__version__,
             "requests_version": requests.__version__,
             "sample_sha256": sample_sha, "counts": dict(counts), "outcomes": dict(reasons),
             "by_field": {field: dict(stats) for field, stats in fields.items()}, "works": sources,
             "changes_sha256": _sha256(directory / "changes.json")}
    _write_json(directory / "results.json", audit)
    return {"counts": dict(counts), "outcomes": dict(reasons)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    subcommands = parser.add_subparsers(dest="command", required=True)
    sampling = subcommands.add_parser("prepare")
    sampling.add_argument("--size", type=int, default=1000)
    sampling.add_argument("--row-groups", type=int, default=24)
    sampling.add_argument("--seed", type=int, default=20261213)
    downloading = subcommands.add_parser("fetch")
    downloading.add_argument("--workers", type=int, default=4, choices=range(1, 9))
    subcommands.add_parser("evaluate")
    args = parser.parse_args()
    try:
        if args.command == "prepare":
            if args.size < 1 or args.row_groups < 1:
                raise ValueError("The sample size and row group count must be positive.")
            result = prepare(args.output, args.size, args.row_groups, args.seed)
        elif args.command == "fetch":
            result = fetch(args.output, args.workers)
        else:
            result = evaluate(args.output)
    except (OSError, ValueError, RuntimeError, requests.RequestException) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
