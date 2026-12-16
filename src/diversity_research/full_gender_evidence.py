"""Measure full-corpus gender association coverage under strict and consensus WGND."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from functools import lru_cache
import json
import multiprocessing
from pathlib import Path
import sys

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .full_wgnd import _sha256
from .lib import decode_authors, load_wgnd_lookup, normalize_name
from .wgnd_ambiguity_pilot import _load_counts, consensus_label

CITATIONS = Path("output/citations_with_final_bylines.parquet")
WGND = Path("output/wgnd/full_enriched_by_doi")
AUTHORITY = Path("output/ethnea/full_authority_enriched_by_doi")
DICTIONARY = Path("data/wgnd.parquet")


def consensus_dictionary():
    baseline = load_wgnd_lookup(DICTIONARY)
    ambiguous = {name for name, codes in baseline.items() if len(codes) > 1}
    del baseline
    counts = _load_counts(DICTIONARY, set(), all_country_names=ambiguous)
    countries = defaultdict(dict)
    for (name, country), observations in counts.items():
        countries[name][country] = observations
    result = {}
    for name, group in countries.items():
        label, _, _ = consensus_label(group, 20, .95, 3)
        if label:
            result[name] = 1 if label == "female" else -1
    return result


def init_worker(labels):
    global _labels, _citations
    _labels = labels
    _citations = pq.ParquetFile(CITATIONS)
    lookup.cache_clear()


@lru_cache(maxsize=65536)
def lookup(given, first_token):
    key = normalize_name(given)
    if first_token:
        key = key.partition(" ")[0]
    return _labels.get(key, 0)


def flag(column, value):
    return pc.fill_null(pc.equal(column, value), False).to_numpy()


def measure_group(group):
    filename = f"part-{group:05d}.parquet"
    papers = _citations.read_row_group(group, columns=["doi", "authors", "author_count"], use_threads=False)
    w = pq.read_table(WGND / filename, columns=["doi", "author_index", "association", "status", "match_method"], use_threads=False)
    methods = ("genni", "ssngender", "sexmac")
    with pq.ParquetFile(AUTHORITY / filename) as shard:
        a = shard.read(columns=["doi", "author_index", *(m + ".association" for m in methods)], use_threads=False)
    for key in ("doi", "author_index"):
        if not w[key].equals(a[key]):
            raise ValueError(f"Different author keys in group {group}")
    counts = pc.fill_null(papers["author_count"], 0).to_numpy()
    if np.any(counts < 0) or counts.sum() != len(w):
        raise ValueError(f"Invalid author counts in group {group}")
    present = counts > 0
    starts = np.flatnonzero(w["author_index"].to_numpy() == 0)
    if (not np.array_equal(np.diff(starts, append=len(w)), counts[present])
            or not pc.take(w["doi"], starts).equals(pc.filter(papers["doi"], present))):
        raise ValueError(f"Bylines differ from citations in group {group}")
    result = Counter(papers=len(papers), positions=len(w), empty=int((~present).sum()))
    if not len(w):
        return result
    columns = [w["association"], *(pc.struct_field(a[m], "association") for m in methods)]
    female = np.logical_or.reduce([flag(col, "female") for col in columns])
    male = np.logical_or.reduce([flag(col, "male") for col in columns])
    baseline = female ^ male
    ambiguous = flag(w["status"], "ambiguous")
    first = flag(w["match_method"], "first_token")
    extra = np.zeros(len(w), dtype=np.int8)
    needs_lookup = np.logical_or.reduceat(ambiguous, starts)
    for pos, raw in zip(starts[needs_lookup], pc.filter(pc.filter(papers["authors"], present), needs_lookup).to_pylist(), strict=True):
        _, authors = decode_authors(raw)
        for i, author in enumerate(authors, start=int(pos)):
            if ambiguous[i]:
                extra[i] = lookup(author["given"], bool(first[i]))
    female |= extra == 1
    male |= extra == -1
    consensus = female ^ male
    full0 = np.logical_and.reduceat(baseline, starts)
    full1 = np.logical_and.reduceat(consensus, starts)
    result.update(baseline_covered=int(baseline.sum()), consensus_covered=int(consensus.sum()),
                  baseline_complete=int(full0.sum()), consensus_complete=int(full1.sum()),
                  gained=int((~baseline & consensus).sum()), lost=int((baseline & ~consensus).sum()),
                  gained_complete=int((~full0 & full1).sum()), lost_complete=int((full0 & ~full1).sum()),
                  baseline_any=int(np.logical_or.reduceat(baseline, starts).sum()),
                  consensus_any=int(np.logical_or.reduceat(consensus, starts).sum()),
                  wgnd_votes_added=int(np.count_nonzero(extra)))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    wgnd = json.loads((WGND / "_audit.json").read_text())
    authority = json.loads((AUTHORITY / "_audit.json").read_text())
    digest = _sha256(CITATIONS)
    if digest != wgnd["citations_sha256"] or digest != authority["citation_export_sha256"]:
        raise ValueError("Citation inputs differ")
    if _sha256(DICTIONARY) != wgnd["wgnd_sha256"]:
        raise ValueError("WGND dictionary differs")
    labels = consensus_dictionary()
    print(f"Loaded {len(labels):,} WGND consensus additions.", file=sys.stderr, flush=True)
    groups = pq.read_metadata(CITATIONS).num_row_groups
    totals = Counter()
    with ProcessPoolExecutor(args.workers, mp_context=multiprocessing.get_context("fork"),
                             initializer=init_worker, initargs=(labels,)) as pool:
        for i, counts in enumerate(pool.map(measure_group, range(groups)), 1):
            totals.update(counts)
            if i % 25 == 0:
                print(f"Verified {i}/{groups} groups.", file=sys.stderr, flush=True)
    if (totals["papers"] != wgnd["unique_dois"] or totals["positions"] != wgnd["author_positions"]
            or totals["consensus_covered"] - totals["baseline_covered"] != totals["gained"] - totals["lost"]
            or totals["consensus_complete"] - totals["baseline_complete"] != totals["gained_complete"] - totals["lost_complete"]):
        raise ValueError("Full counts failed to reconcile")
    print(json.dumps(dict(totals, citations_sha256=digest, wgnd_sha256=wgnd["wgnd_sha256"],
                          source_row_groups=groups, consensus_name_keys=len(labels)), indent=2))


if __name__ == "__main__":
    main()
