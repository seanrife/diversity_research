"""Apply the second OpenAlex name pull to the remaining incomplete bylines."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import json
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256
from .lib import _INITIALS, decode_authors, given_name_query, name_query, normalize_name
from .merge_openalex_authors import _compatible_name, _text
from .recover_openalex_bylines import _learn_split


_ROUND2 = Path("output/openalex_round2")
_EVIDENCE = pa.struct([("author_index", pa.int32()), ("author_id", pa.uint64()), ("source", pa.string()),
                        ("name", pa.string())])
_OUTPUT = pa.schema([("doi", pa.string()), ("authors", pa.string()), ("authors_original", pa.string()),
                     ("round2_evidence", pa.list_(_EVIDENCE)), ("complete_byline", pa.bool_())])
_VARIANTS = {}
_KNOWN = {}


def _quoted(path):
    return "'" + str(path).replace("'", "''") + "'"


def _stage(citations, targets, raw, recovery, scratch, pilot_groups):
    with pq.ParquetFile(citations) as file:
        citation_rows = file.metadata.num_rows
        rows = (sum(file.metadata.row_group(i).num_rows for i in range(min(pilot_groups, file.num_row_groups)))
                if pilot_groups else citation_rows)
    stage = scratch / "stage"
    sql = f"""
    SET threads=4;
    SET memory_limit='6GB';
    SET preserve_insertion_order=false;
    SET temp_directory={_quoted(scratch / 'spill')};
    CREATE TEMP TABLE targets AS SELECT * FROM read_parquet({_quoted(targets)});
    SELECT CASE WHEN (SELECT count(*) FROM targets) <> (SELECT count(DISTINCT doi) FROM targets)
           OR EXISTS (SELECT 1 FROM targets SEMI JOIN read_parquet({_quoted(recovery)}) USING (doi))
           THEN error('Invalid or already recovered Round 2 target DOI') ELSE 1 END;
    CREATE TEMP TABLE repairs AS
      WITH candidate AS (SELECT replace(doi, 'https://doi.org/', '') AS written, min(doi) AS target
                         FROM targets WHERE needs_raw_byline AND contains(doi, 'https://doi.org/')
                         GROUP BY written HAVING count(*)=1)
      SELECT c.* FROM candidate c ANTI JOIN targets t ON c.written=t.doi;
    CREATE TEMP TABLE works AS
      SELECT coalesce(r.target, w.doi) AS doi, w.authorships, r.target IS NOT NULL AS repaired
      FROM read_parquet({_quoted(raw / 'part_*.parquet')}) w LEFT JOIN repairs r ON w.doi=r.written;
    SELECT CASE WHEN EXISTS (SELECT 1 FROM works ANTI JOIN
        (SELECT doi FROM targets WHERE needs_raw_byline) USING (doi))
        THEN error('The work pull contains an unrecognized target DOI') ELSE 1 END;
    CREATE TEMP TABLE repeated AS SELECT doi FROM works GROUP BY doi HAVING count(*)>1;
    CREATE TEMP TABLE repeated_values AS
      SELECT w.doi, any_value(w.authorships) AS authorships, count(DISTINCT w.authorships) AS versions,
             count(w.authorships) AS nonnull_rows, count(*) AS all_rows
      FROM works w SEMI JOIN repeated USING (doi) GROUP BY w.doi;
    COPY (
        WITH raw_lookup AS (
            SELECT doi, authorships FROM works ANTI JOIN repeated USING (doi)
            UNION ALL
            SELECT doi, authorships FROM repeated_values WHERE versions=1 AND nonnull_rows=all_rows
        )
        SELECT c.doi, c.authors, c.authors_original, c.openalex_authors,
               w.authorships AS raw_byline, c.file_row_number // 200000 AS bucket
        FROM read_parquet({_quoted(citations)}, file_row_number=true) c
        SEMI JOIN targets t ON c.doi=t.doi
        LEFT JOIN raw_lookup w ON c.doi=w.doi
        WHERE c.file_row_number < {rows}
    ) TO {_quoted(stage)} (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY(bucket), ROW_GROUP_SIZE 16384);
    SELECT json_object('citation_rows',{citation_rows},'target_dois',(SELECT count(*) FROM targets),
           'raw_work_rows',(SELECT count(*) FROM works),'repaired_work_rows',(SELECT count(*) FROM works WHERE repaired),
           'raw_byline_conflicts',(SELECT count(*) FROM repeated_values WHERE versions>1 OR nonnull_rows<all_rows));
    """
    result = subprocess.run(["duckdb", "-batch", "-bail", "-noheader", "-list"], input=sql, text=True,
                            stdout=subprocess.PIPE, check=True)
    return stage, json.loads(result.stdout.splitlines()[-1])


def _id(profile):
    value = profile["author_id"]
    return int(value[1:]) if value else None


def _load_variants(path):
    values = {}
    with pq.ParquetFile(path) as file:
        for batch in file.iter_batches():
            for row in batch.to_pylist():
                key = row["author_id"]
                if key in values or not key:
                    raise ValueError("Invalid or duplicate author ID in the alternate-name file.")
                also = tuple(dict.fromkeys(name.strip() for name in (row["display_name_alternatives"] or [])
                                           if _text(name)))
                values[key] = also
    return values


def _last(value):
    value = _text(value)
    return normalize_name(value).split()[-1] if value else None


def _last_from_display(value):
    return _last(value.split(",", 1)[0] if value and value.count(",") == 1 else value)


def _align(authors, profiles, indices):
    """Find mutually unique name matches, with an order check for equal byline lengths."""
    if not profiles:
        return {}
    by_author, by_profile = defaultdict(list), defaultdict(list)
    repeats = Counter(p["author_id"] for p in profiles if p["author_id"] is not None)
    for i, author in enumerate(authors):
        if isinstance(author, dict):
            by_author[_last(author.get("family"))].append((i, author))
    for j, profile in enumerate(profiles):
        if profile["display_name"]:
            by_profile[_last_from_display(profile["display_name"])].append((j, profile))
    aligned = {}
    for i in indices:
        author = authors[i]
        if not isinstance(author, dict):
            continue
        surname = _last(author.get("family"))
        if len(authors) != len(profiles) and not (surname and _text(author.get("given"))):
            continue
        candidates = (by_profile.get(surname, ()) if surname else
                      (pair for group in by_profile.values() for pair in group))
        matches = [(j, profile) for j, profile in candidates if _compatible_name(author, profile) is not None]
        if len(matches) != 1:
            continue
        j, profile = matches[0]
        if ((len(authors) == len(profiles) and i != j)
                or repeats[profile["author_id"]] > 1):
            continue
        family_word = _last_from_display(profile["display_name"])
        others = by_author.get(family_word, ())
        if any(k != i and _compatible_name(other, profile) is not None for k, other in others):
            continue
        if family_word and any(k != i and _compatible_name(other, profile) is not None
                               for k, other in by_author.get(None, ())):
            continue
        aligned[i] = profile
    return aligned


def _new_parts(author, profile):
    split = _compatible_name(author, profile)
    if split is None:
        return None
    given, family = split
    given = given if not given_name_query(author).candidates and name_query(given).candidates else None
    family = family if not _text(author.get("family")) and not _INITIALS.fullmatch(normalize_name(family)) else None
    return (given, family) if given or family else None


def _missing(author):
    return not given_name_query(author).candidates or not _text(author.get("family"))


def _recover(raw, known):
    byline, evidence = [], []
    seen = set()
    for i, item in enumerate(raw):
        key, text = item["author_id"], _text(item["raw_author_name"])
        if not key or not text or key in seen:
            return [], []
        split = known.get((f"A{key}", normalize_name(text)))
        if split is None:
            return [], []
        seen.add(key)
        given, family = split
        byline.append({"given": given, "family": family})
        evidence.append({"author_index": i, "author_id": key, "source": "corroborated_raw_byline", "name": text})
    return byline, evidence


def _apply(authors, profiles, raw, variants, known):
    if not authors:
        return _recover(raw, known)
    indices = [i for i, author in enumerate(authors) if _missing(author)]
    if not indices:
        return authors, []
    canonical = _align(authors, profiles, indices)
    orcids = {p["author_id"]: p["orcid"] for p in profiles if p["author_id"] and p["orcid"]}
    raw_profiles = [{"author_id": f"A{p['author_id']}" if p["author_id"] else None,
                     "display_name": _text(p["raw_author_name"]), "orcid": orcids.get(f"A{p['author_id']}")}
                    for p in raw]
    printed = _align(authors, raw_profiles, indices)
    updates, evidence = list(authors), []
    for i in canonical.keys() | printed.keys():
        original = authors[i]
        profile, byline = canonical.get(i), printed.get(i)
        profile_id, raw_id = _id(profile) if profile else None, _id(byline) if byline else None
        if profile_id and raw_id and profile_id != raw_id:
            continue
        # The work's own byline is the direct name evidence for this paper.
        split, source, text = None, None, None
        if byline:
            split = _new_parts(original, byline)
            if split:
                source, text = "raw_byline", byline["display_name"]
        if split is None and profile_id is not None:
            candidates = {}
            for name in variants.get(profile_id, ()):
                candidate = _new_parts(original, {**profile, "display_name": name})
                if candidate:
                    key = tuple(normalize_name(value) if value else None for value in candidate)
                    candidates.setdefault(key, (candidate, name))
            if len(candidates) == 1:
                (split, text), = candidates.values()
                source = "profile_alternate"
        if split:
            given, family = split
            changed = dict(original)
            if given:
                changed["given"] = given
            if family:
                changed["family"] = family
            updates[i] = changed
            evidence.append({"author_index": i, "author_id": raw_id if source == "raw_byline" else profile_id,
                             "source": source, "name": text})
    return updates, sorted(evidence, key=lambda item: item["author_index"])


def _wanted(path):
    wanted = set()
    with pq.ParquetFile(path) as f:
        for batch in f.iter_batches(columns=["authors", "raw_byline"]):
            mask = pc.and_(pc.is_valid(batch["raw_byline"]),
                          pc.or_kleene(pc.is_null(batch["authors"]), pc.equal(batch["authors"], "[]")))
            for row in batch.filter(mask)["raw_byline"].to_pylist():
                if row and all(item["author_id"] and _text(item["raw_author_name"]) for item in row):
                    wanted.update((f"A{item['author_id']}", normalize_name(item["raw_author_name"])) for item in row)
    return wanted


def _learn(paths, wanted):
    known = {}
    ids = pa.array(sorted({key for key, _ in wanted}), type=pa.string())
    if not len(ids):
        return known
    for path in paths:
        with pq.ParquetFile(path) as f:
            for batch in f.iter_batches(columns=["authors", "authors_original", "openalex_authors"]):
                bylines = batch["openalex_authors"]
                flat = pc.list_flatten(bylines).field("author_id")
                indices = pc.unique(pc.filter(pc.list_parent_indices(bylines), pc.is_in(flat, value_set=ids)))
                for row in batch.take(indices).to_pylist():
                    _, authors = decode_authors(row["authors_original"] if row["authors_original"] is not None else row["authors"])
                    profiles = row["openalex_authors"]
                    if len(authors) != len(profiles):
                        continue
                    for person, profile in zip(authors, profiles, strict=True):
                        _learn_split(person, profile, wanted, known)
    return known


def _run_part(path, output):
    counts = Counter()
    with pq.ParquetFile(path) as f, pq.ParquetWriter(output, _OUTPUT, compression="zstd") as writer:
        for batch in f.iter_batches(columns=["doi", "authors", "openalex_authors", "raw_byline"]):
            rows = []
            for row in batch.to_pylist():
                _, authors = decode_authors(row["authors"])
                changed, evidence = _apply(authors, row["openalex_authors"] or [], row["raw_byline"] or [], _VARIANTS, _KNOWN)
                counts["papers_examined"] += 1
                if not evidence:
                    continue
                complete = all(not _missing(author) for author in changed)
                counts["papers_changed"] += 1
                counts["newly_complete_dois"] += complete
                counts["positions_changed"] += len(evidence)
                counts["papers_with_new_byline"] += not authors
                counts.update(f"positions_from_{item['source']}" for item in evidence)
                rows.append({"doi": row["doi"], "authors": json.dumps(changed, ensure_ascii=True, separators=(",", ":")),
                             "authors_original": row["authors"], "round2_evidence": evidence, "complete_byline": complete})
            if rows:
                writer.write_table(pa.Table.from_pylist(rows, schema=_OUTPUT))
    return counts


def run(citations, targets, raw, variants, recovery, output, workers, pilot_groups=None):
    global _VARIANTS, _KNOWN
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    raw_files = sorted(raw.glob("part_*.parquet"))
    manifest = raw / "manifest.json"
    part_count = len(json.loads(manifest.read_text(encoding="utf-8-sig"))["batches"])
    if not part_count or [p.name for p in raw_files] != [f"part_{i:06d}.parquet" for i in range(part_count)]:
        raise ValueError("The work parts are incomplete or differ from the campus manifest.")
    paths = (citations, targets, variants, recovery, manifest, *raw_files)
    fingerprints = {p: _fingerprint(p) for p in paths}
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".round2-", dir=output.parent) as directory:
        scratch = Path(directory)
        print("Checking and joining the Round 2 inputs.", file=sys.stderr, flush=True)
        with ThreadPoolExecutor(2) as pool:
            stage, stats = _stage(citations, targets, raw, recovery, scratch, pilot_groups)
            hashes = (dict(zip(map(str, paths), pool.map(_sha256, paths), strict=True)) if not pilot_groups
                      else {str(manifest): _sha256(manifest)})
        batches = sorted(stage.glob("bucket=*/*.parquet"))
        if not batches:
            raise ValueError("No Round 2 target papers matched the citation export.")
        print("Finding Scite evidence for names on papers with empty bylines.", file=sys.stderr, flush=True)
        with ThreadPoolExecutor(4) as pool:
            wanted = set().union(*pool.map(_wanted, batches))
        _KNOWN = _learn(batches, wanted)
        _VARIANTS = _load_variants(variants)
        results = scratch / "result"
        results.mkdir(mode=0o700)
        parts = [results / f"part-{i:05d}.parquet" for i in range(len(batches))]
        print(f"Applying additional names in {len(batches):,} partitions.", file=sys.stderr, flush=True)
        counts = Counter(dict.fromkeys(("papers_examined", "papers_changed", "newly_complete_dois", "positions_changed"), 0))
        with ProcessPoolExecutor(workers, mp_context=multiprocessing.get_context("fork")) as pool:
            for i, audit in enumerate(pool.map(_run_part, batches, parts), 1):
                counts.update(audit)
                if i % 25 == 0:
                    print(f"Integrated {i:,}/{len(parts):,} partitions.", file=sys.stderr, flush=True)
        if not pilot_groups and counts["papers_examined"] != stats["target_dois"]:
            raise ValueError("The citation join did not preserve the Round 2 target count.")
        if any(_fingerprint(p) != original for p, original in fingerprints.items()):
            raise RuntimeError("An input changed during the merge.")
        audit = {**stats, "counts": dict(counts), "input_sha256": hashes, "pilot_groups": pilot_groups,
                 "workers": workers, "pyarrow_version": pa.__version__, "python_version": sys.version.split()[0],
                 "corroborated_splits": sum(value is not None for value in _KNOWN.values())}
        schema = _OUTPUT.with_metadata({"openalex_round2_audit": json.dumps(audit, sort_keys=True)})
        with pq.ParquetWriter(scratch / "round2.parquet", schema, compression="zstd") as writer:
            for part in parts:
                with pq.ParquetFile(part) as file:
                    for batch in file.iter_batches():
                        writer.write_batch(batch)
        output.hardlink_to(scratch / "round2.parquet")
        output.chmod(0o600)
    return audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("output/citations_with_openalex_authors.parquet"))
    parser.add_argument("--recovery", type=Path, default=Path("output/openalex_recovered_bylines.parquet"))
    parser.add_argument("--targets", type=Path, default=_ROUND2 / "unresolved_dois.parquet")
    parser.add_argument("--raw-parts", type=Path, default=_ROUND2 / "parts")
    parser.add_argument("--variants", type=Path, default=_ROUND2 / "author_name_variants.parquet")
    parser.add_argument("--output", type=Path, default=_ROUND2 / "byline_updates.parquet")
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--pilot-groups", type=int)
    args = parser.parse_args()
    if args.workers < 1 or args.pilot_groups is not None and args.pilot_groups < 1:
        parser.error("Worker and pilot group counts must be positive.")
    audit = run(args.citations, args.targets, args.raw_parts, args.variants, args.recovery,
                args.output, args.workers, args.pilot_groups)
    print(json.dumps(audit, sort_keys=True))


if __name__ == "__main__":
    main()
