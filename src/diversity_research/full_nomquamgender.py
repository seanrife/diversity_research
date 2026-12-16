"""Classify enriched bylines with nomquamgender and compare four- and five-method coverage."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from functools import lru_cache
from importlib.metadata import version
import json
import multiprocessing
import os
from pathlib import Path
import platform
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .full_gender_evidence import AUTHORITY, CITATIONS, DICTIONARY, WGND, consensus_dictionary
from .full_wgnd import _fingerprint
from .lib import decode_authors, given_name_query
from .nomquamgender_pilot import (CODES, RETAINED, VARIANTS, classify, coverage,
                                 dictionaries, digest, unanimous)

INPUTS = Path("output/gender_study/inputs")
OUTPUT = Path("output/nomquamgender/full_enriched_by_doi")
KEYS = ["doi", "author_index"]
OTHER = ("genni", "sexmac", "ssngender")
EVIDENCE = [("association", pa.string()), ("status", pa.string()), ("match_method", pa.string()),
            ("source_count", pa.int64()), ("female_share", pa.float64())]
SCHEMA = pa.schema([("doi", pa.string()), ("author_index", pa.int64()),
                    ("four_association", pa.string())] + [
    (tag+"_"+key, dtype) for tag, _ in VARIANTS for key, dtype in EVIDENCE
] + [("four_plus_"+tag+"_association", pa.string()) for tag, _ in VARIANTS])
LABELS = pa.array([None, "female", "male"], type=pa.string())


def _init(citations, wgnd, authority, staging, inputs, consensus):
    global _papers, _wgnd, _authority, _staging, _consensus, _lookups
    _papers = pq.ParquetFile(citations)
    _wgnd, _authority, _staging, _consensus = wgnd, authority, staging, consensus
    _lookups = dictionaries(inputs)
    _classifications.cache_clear()


@lru_cache(maxsize=65536)
def _classifications(query):
    return tuple(classify(query, _lookups[int(tag != "packaged")], minimum)
                 for tag, minimum in VARIANTS)


def _column(labels):
    return pc.take(LABELS, labels % 3)


def _batch(papers, w, a, consensus, classify_all):
    queries, sizes, dois, indexes = [], [], [], []
    for doi, raw, count in zip(*(papers.column(i).to_pylist() for i in range(3)), strict=True):
        status, authors = decode_authors(raw)
        expected = len(authors) if status in ("authors_present", "empty_authors") else None
        if not doi or not doi.strip() or count != expected:
            raise ValueError("Invalid citation DOI or author count")
        sizes.append(len(authors))
        for index, author in enumerate(authors):
            queries.append(given_name_query(author))
            dois.append(doi)
            indexes.append(index)
    n = len(queries)
    for shard in (w, a):
        for key, values in zip(KEYS, (dois, indexes), strict=True):
            if not shard[key].slice(0, n).equals(pa.chunked_array([pa.array(values, type=shard[key].type)])):
                raise ValueError(f"Misaligned author positions in {key}")
    sizes = np.array(sizes, dtype=np.int64)
    owners = np.repeat(np.arange(len(sizes)), sizes)
    w, a = w.slice(0, n), a.slice(0, n)
    votes = np.empty((n, 4), dtype=np.int8)
    votes[:, 0] = [CODES[v] for v in w["association"].to_pylist()]
    for i, (status, method) in enumerate(zip(w["status"].to_pylist(), w["match_method"].to_pylist(), strict=True)):
        if status == "ambiguous":
            key = queries[i].candidates[{"exact": 0, "first_token": 1}[method]]
            votes[i, 0] = consensus.get(key, 0)
    for i, method in enumerate(OTHER, 1):
        votes[:, i] = [CODES[v] for v in pc.struct_field(a[method], "association").to_pylist()]
    baseline = unanimous(votes)
    columns = {"doi": dois, "author_index": indexes, "four_association": _column(baseline)}
    stats = {"four": coverage(baseline, owners, sizes, baseline)}
    results = [classify_all(query) for query in queries]
    for i, (tag, _) in enumerate(VARIANTS):
        values = [row[i] for row in results]
        for j, (key, _) in enumerate(EVIDENCE):
            columns[tag+"_"+key] = [row[j] for row in values]
        labels = np.array([CODES[row[0]] for row in values], dtype=np.int8)
        combined = unanimous(np.column_stack((votes, labels)))
        columns["four_plus_"+tag+"_association"] = _column(combined)
        stats[tag] = coverage(labels, owners, sizes, baseline)
        stats["four_plus_"+tag] = coverage(combined, owners, sizes, baseline)
    totals = Counter(papers=len(sizes), positions=n, multi=int((sizes>=2).sum()), empty=int((sizes==0).sum()))
    for tag, metrics in stats.items():
        for metric, changes in metrics.items():
            for kind, value in changes.items():
                totals[tag, metric, kind] = value
    return pa.Table.from_pydict(columns, schema=SCHEMA), totals


def _write_group(group):
    filename = f"part-{group:05d}.parquet"
    part = _staging / filename
    with pq.ParquetFile(_wgnd / filename) as source:
        w = source.read(columns=KEYS+["association", "status", "match_method"], use_threads=False)
    with pq.ParquetFile(_authority / filename) as source:
        a = source.read(columns=KEYS+[key+".association" for key in OTHER], use_threads=False)
    totals = Counter()
    with pq.ParquetWriter(part, SCHEMA, compression="zstd", compression_level=1) as writer:
        for batch in _papers.iter_batches(batch_size=8192, row_groups=[group],
                                          columns=["doi", "authors", "author_count"], use_threads=False):
            table, counts = _batch(batch, w, a, _consensus, _classifications)
            if len(table):
                writer.write_table(table)
            totals.update(counts)
            w, a = w.slice(len(table)), a.slice(len(table))
    part.chmod(0o600)
    if len(w) or len(a) or pq.read_metadata(part).num_rows != totals["positions"]:
        raise ValueError(f"Unreconciled author positions in group {group}")
    return totals


def _report(totals):
    report = {k:v for k,v in totals.items() if isinstance(k, str)}
    methods = defaultdict(lambda: defaultdict(dict))
    for key, value in totals.items():
        if isinstance(key, tuple):
            tag, metric, kind = key
            methods[tag][metric][kind] = value
    for metrics in methods.values():
        for key, counts in metrics.items():
            if counts["count"] != methods["four"][key]["count"] + counts["gained"] - counts["lost"]:
                raise ValueError(f"Unreconciled coverage for {key}")
    return dict(report, methods=methods)


def run(citations=CITATIONS, wgnd=WGND, authority=AUTHORITY, inputs=INPUTS, output=OUTPUT, workers=2):
    if workers < 1:
        raise ValueError("Workers must be positive")
    if os.path.lexists(output):
        raise FileExistsError(output)
    start = perf_counter()
    study = Path("research/gender")
    manifest = json.loads((study/"inputs.json").read_text())
    sources = {"nom.whl": manifest[str(INPUTS/"nom.whl")],
               "nom_sources.json": json.loads((study/"extra.json").read_text())["nom_sources.json"]}
    audits = [folder/"_audit.json" for folder in (wgnd, authority)]
    paths = [citations, DICTIONARY, *audits, *(inputs/name for name in sources)]
    groups = pq.read_metadata(citations).num_row_groups
    shards = [folder/f"part-{group:05d}.parquet" for group in range(groups) for folder in (wgnd, authority)]
    fingerprints = {p:_fingerprint(p) for p in paths+shards}
    for name, info in sources.items():
        if digest(inputs/name) != info["sha256"]:
            raise ValueError(f"Dictionary checksum mismatch for {name}")
    w, a = [json.loads(p.read_text()) for p in audits]
    print("Verifying enriched citation and classifier inputs.", file=sys.stderr, flush=True)
    checksum = digest(citations)
    if checksum != w["citations_sha256"] or checksum != a["citation_export_sha256"]:
        raise ValueError("Classifier exports use different citation inputs")
    if digest(DICTIONARY) != w["wgnd_sha256"]:
        raise ValueError("WGND dictionary mismatch")
    rows = pq.read_metadata(citations).num_rows
    for audit in (w, a):
        if (audit["unique_dois"] != rows or audit["citation_rows"] != rows
                or audit["source_row_groups"] != groups or audit["output_rows"] != audit["author_positions"]):
            raise ValueError("Invalid classifier audit counts")
    consensus = consensus_dictionary()
    output.parent.mkdir(parents=True, exist_ok=True)
    totals = Counter()
    with TemporaryDirectory(dir=output.parent, prefix=".nomquamgender-") as tmp:
        staging = Path(tmp)/"dataset"
        staging.mkdir(mode=0o700)
        with ProcessPoolExecutor(workers, mp_context=multiprocessing.get_context("spawn"),
                                 initializer=_init, initargs=(citations, wgnd, authority, staging,
                                                             inputs, consensus)) as pool:
            for done, result in enumerate(pool.map(_write_group, range(groups)), 1):
                totals.update(result)
                if done == 1 or done % 10 == 0 or done == groups:
                    print(f"Processed {done}/{groups} groups, {totals['positions']:,} positions.",
                          file=sys.stderr, flush=True)
        if totals["papers"] != rows or any(totals["positions"] != audit["author_positions"] for audit in (w,a)):
            raise ValueError("Full corpus totals differ from source audits")
        if any(_fingerprint(p) != stamp for p, stamp in fingerprints.items()):
            raise ValueError("Inputs changed during classification")
        report = dict(_report(totals), citations_sha256=checksum, wgnd_sha256=w["wgnd_sha256"],
                      classifier_audits={str(p):digest(p) for p in audits}, dictionaries=sources,
                      restricted_ids=sorted(RETAINED), minimum_share=.9, comparison="four",
                      source_row_groups=groups, workers=workers, python=platform.python_version(),
                      versions={k:version(k) for k in ("numpy","pyarrow","Unidecode")},
                      seconds=round(perf_counter()-start, 2))
        audit_file = staging/"_audit.json"
        audit_file.write_text(json.dumps(report, indent=2)+"\n")
        audit_file.chmod(0o600)
        if os.path.lexists(output):
            raise FileExistsError(output)
        staging.rename(output)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name, default in (("citations", CITATIONS), ("wgnd", WGND), ("authority", AUTHORITY),
                          ("inputs", INPUTS), ("output", OUTPUT)):
        parser.add_argument("--"+name, type=Path, default=default)
    parser.add_argument("--workers", type=int, default=2)
    print(json.dumps(run(**vars(parser.parse_args())), indent=2))
