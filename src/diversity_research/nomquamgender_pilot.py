"""Offline nomquamgender coverage on the matched enriched pilot."""
import argparse
from collections import defaultdict
from hashlib import file_digest
from importlib.metadata import version
import json
from pathlib import Path
import platform
from time import perf_counter
from zipfile import ZipFile

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from unidecode import unidecode

from .gender_evidence import CODES, pilot
from .lib import decode_authors, given_name_query, write_private_parquet
from .wgnd_ambiguity_pilot import _load_counts, consensus_label

RETAINED = frozenset(range(1, 25)) | {33, 34}
VARIANTS = (("packaged", 1), ("restricted", 1), ("restricted_two", 2))


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def restricted_entry(sources):
    shares = []
    for key in sorted(sources, key=int):
        if int(key) in RETAINED:
            f, m = sources[key]["f"], sources[key]["m"]
            if min(f, m) < 0 or not np.isfinite(f+m) or f+m == 0:
                raise ValueError("Invalid source mass")
            shares.append(f/(f+m))
    if shares:
        return len(shares), round(sum(shares)/len(shares), 3)


def dictionaries(folder, wanted=None):
    with ZipFile(folder/"nom.whl") as wheel:
        raw = json.loads(wheel.read("nomquamgender/name_data.json"))
        packaged = {k: (raw[k][0], raw[k][2]) for k in (raw if wanted is None else wanted) if k in raw}
    del raw
    data = json.loads((folder/"nom_sources.json").read_text())
    restricted = {k: entry for k in (data if wanted is None else wanted)
                  if k in data and (entry := restricted_entry(data[k]))}
    return packaged, restricted


def classify(query, lookup, minimum):
    for i, name in enumerate(query.candidates):
        entry = lookup.get(unidecode(name).lower().strip())
        if entry is None:
            continue
        count, score = entry
        label = None
        if count < minimum:
            status = "insufficient_sources"
        elif score >= .9 or score <= .1:
            status = "classified"
            label = "female" if score >= .9 else "male"
        else:
            status = "ambiguous"
        return label, status, ("exact" if i == 0 else "first_token"), count, score
    return None, query.unmatched_status or "unmatched", None, 0, None


def unanimous(votes):
    return (votes > 0).any(axis=1).astype(int) - (votes < 0).any(axis=1).astype(int)


def coverage(labels, owners, sizes, baseline):
    def masks(values):
        assigned = values != 0
        k = np.bincount(owners[assigned], minlength=len(sizes))
        return dict(positions=assigned, any_papers=k>0, complete=(sizes>0)&(sizes==k),
                    complete_multi=(sizes>=2)&(sizes==k), with_pair=k>=2)

    before = masks(baseline)
    return {key: dict(count=int(mask.sum()), gained=int((mask & ~before[key]).sum()),
                      lost=int((~mask & before[key]).sum()))
            for key, mask in masks(labels).items()}


def run(directory, folder, output=None):
    start = perf_counter()
    study = Path("research/gender")
    inputs = json.loads((study/"inputs.json").read_text())
    extra = json.loads((study/"extra.json").read_text())
    wgnd = Path("data/wgnd.parquet")
    paths = [directory/f"{k}.parquet" for k in ("citations", "wgnd", "authority")]
    paths += [wgnd, folder/"nom.whl", folder/"nom_sources.json"]
    hashes = {str(path): digest(path) for path in paths}
    expected = [inputs[str(path)] if path == wgnd else
                inputs["output/agreement/enriched_pilot/"+path.name] for path in paths[:4]]
    expected += [inputs["output/gender_study/inputs/nom.whl"], extra["nom_sources.json"]]
    for path, info in zip(paths, expected, strict=True):
        if hashes[str(path)] != info["sha256"]:
            raise ValueError(f"Unexpected study input {path}")

    citations = pq.read_table(paths[0], columns=["doi", "authors"]).to_pylist()
    keys, queries = [], []
    for row in citations:
        if not row["doi"] or not row["doi"].strip():
            raise ValueError("Empty DOI")
        for index, author in enumerate(decode_authors(row["authors"])[1]):
            keys.append((row["doi"], index))
            queries.append(given_name_query(author))
    result = pq.read_table(paths[1], columns=["doi", "author_index"])
    if list(zip(result["doi"].to_pylist(), result["author_index"].to_pylist())) != keys:
        raise ValueError("Citation positions differ from pilot")
    votes, owners, papers, mixed = pilot(directory)
    counts = defaultdict(dict)
    for (name, country), group in _load_counts(wgnd, set(), all_country_names=set(mixed)-{None}).items():
        counts[name][country] = group
    for i, name in enumerate(mixed):
        if name is not None:
            votes[i, 0] = CODES[consensus_label(counts[name], 20, .95, 3)[0]]
    baseline = unanimous(votes)
    sizes = np.bincount(owners, minlength=papers)
    metrics = {"four": coverage(baseline, owners, sizes, baseline)}
    wanted = {unidecode(k).lower().strip() for q in queries for k in q.candidates}
    packaged, restricted = dictionaries(folder, wanted)
    for tag, minimum in VARIANTS:
        lookup = packaged if tag == "packaged" else restricted
        cache = {q: classify(q, lookup, minimum) for q in set(queries)}
        values = [cache[q] for q in queries]
        columns = ("association", "status", "match_method", "source_count", "female_share")
        for key, column in zip(columns, zip(*values), strict=True):
            result = result.append_column(tag+"_"+key, pa.array(column))
        labels = np.array([CODES[v[0]] for v in values])
        combined = unanimous(np.column_stack([votes, labels]))
        metrics[tag] = coverage(labels, owners, sizes, baseline)
        metrics["four_plus_"+tag] = coverage(combined, owners, sizes, baseline)
    if output:
        write_private_parquet(output, result)
    return dict(papers=papers, multi=int((sizes>=2).sum()), positions=len(keys),
                empty=int((sizes==0).sum()), comparison="four", minimum_share=.9,
                restricted_ids=sorted(RETAINED), methods=metrics, sha256=hashes,
                python=platform.python_version(), versions={k:version(k) for k in ("numpy","pyarrow","Unidecode")},
                seconds=round(perf_counter()-start, 2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pilot", type=Path, default=Path("output/agreement/enriched_pilot"))
    parser.add_argument("--inputs", type=Path, default=Path("output/gender_study/inputs"))
    parser.add_argument("--output", type=Path, help="Optional new owner-only per-position Parquet file")
    args = parser.parse_args()
    print(json.dumps(run(args.pilot, args.inputs, args.output), indent=2))
